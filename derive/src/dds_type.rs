use quote::ToTokens;
use syn::{Data, DeriveInput, Fields};

use crate::codegen::type_config::{DdsTypeConfig, ExtensibilityKind};
use crate::codegen::utils::{
    bound_kind, is_c_style_enum, try_parse_field_attributes, try_parse_variant_attributes,
};
use crate::codegen::{
    derive_enum_impl, derive_struct_impl, derive_tuple_struct_impl, parse_dds_type_attributes,
};

pub fn derive_dds_type_impl(input: &DeriveInput) -> proc_macro2::TokenStream {
    let type_config = match parse_dds_type_attributes(input)
        .and_then(|config| validate_attributes(input, &config).map(|()| config))
    {
        Ok(config) => config,
        Err(err) => return err.to_compile_error(),
    };

    match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(fields) if type_config.bitset => {
                crate::codegen::type_bitset::derive_bitset_impl(
                    input,
                    &input.ident,
                    &fields.named,
                    &type_config,
                )
            }
            Fields::Named(fields) => {
                derive_struct_impl(input, &input.ident, &fields.named, &type_config)
            }
            Fields::Unnamed(fields) => {
                derive_tuple_struct_impl(input, &input.ident, &fields.unnamed, &type_config)
            }
            Fields::Unit => unreachable!("unit structs are rejected by validate_attributes"),
        },
        Data::Enum(data) if type_config.bitmask => {
            crate::codegen::type_bitmask::derive_bitmask_impl(
                input,
                &input.ident,
                &data.variants,
                &type_config,
            )
        }
        Data::Enum(data) => derive_enum_impl(input, &input.ident, &data.variants, &type_config),
        Data::Union(_) => unreachable!("Rust unions are rejected by validate_attributes"),
    }
}

#[derive(Default)]
struct Errors(Option<syn::Error>);

impl Errors {
    fn push(&mut self, tokens: impl ToTokens, message: impl std::fmt::Display) {
        self.add(syn::Error::new_spanned(tokens, message));
    }

    fn add(&mut self, err: syn::Error) {
        match &mut self.0 {
            Some(errors) => errors.combine(err),
            None => self.0 = Some(err),
        }
    }

    fn finish(self) -> syn::Result<()> {
        self.0.map_or(Ok(()), Err)
    }
}

fn find_key<'a>(keys: &'a [syn::Path], names: &[&str]) -> Option<&'a syn::Path> {
    keys.iter().find(|key| names.iter().any(|name| key.is_ident(name)))
}

fn key_name(key: &syn::Path) -> String {
    key.to_token_stream().to_string().replace(' ', "")
}

/// Rejects attributes the selected codegen path would ignore or cannot honor.
fn validate_attributes(input: &DeriveInput, config: &DdsTypeConfig) -> syn::Result<()> {
    let mut errors = Errors::default();

    for attr in input.attrs.iter().filter(|attr| attr.path().is_ident("dds")) {
        errors.push(attr, "`#[dds(...)]` applies to fields and variants; use `#[dds_type(...)]`");
    }

    let is_named_struct =
        matches!(&input.data, Data::Struct(d) if matches!(d.fields, Fields::Named(_)));
    let is_newtype = matches!(
        &input.data,
        Data::Struct(d) if matches!(&d.fields, Fields::Unnamed(f) if f.unnamed.len() == 1)
    );
    let is_enum = matches!(input.data, Data::Enum(_));
    if let Some(key) = find_key(&config.keys, &["bitset"]).filter(|_| !is_named_struct) {
        errors.push(key, "`bitset` requires a struct with named fields");
    }
    if let Some(key) = find_key(&config.keys, &["bitmask"]).filter(|_| !is_enum) {
        errors.push(key, "`bitmask` requires an enum");
    }
    if let Some(key) = find_key(&config.keys, &["bit_bound"]).filter(|_| !config.bitmask) {
        errors.push(key, "`bit_bound` requires `bitmask`");
    }
    if let Some(key) = find_key(&config.keys, &["alias"]).filter(|_| !is_newtype) {
        errors.push(key, "`alias` requires a tuple struct with exactly one field");
    }

    match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(fields) if config.bitset => {
                validate_bitset_fields(&input.ident, &fields.named, &mut errors)
            }
            Fields::Named(fields) => validate_struct_fields(&fields.named, config, &mut errors),
            Fields::Unnamed(fields) => {
                if config.extensibility == Some(ExtensibilityKind::Mutable) {
                    let key = find_key(&config.keys, &["extensibility", "mutable"]);
                    errors.add(syn::Error::new_spanned(
                        key.map_or_else(|| input.ident.to_token_stream(), ToTokens::to_token_stream),
                        "MUTABLE extensibility is not supported for tuple structs; use named fields",
                    ));
                }
                for field in &fields.unnamed {
                    reject_misplaced_type_attrs(&field.attrs, &mut errors);
                    for attr in field.attrs.iter().filter(|attr| attr.path().is_ident("dds")) {
                        errors.push(attr, "`#[dds(...)]` is not supported on tuple struct fields");
                    }
                }
            }
            Fields::Unit => errors.push(&input.ident, "DdsType cannot be derived for unit structs"),
        },
        Data::Enum(data) => validate_variants(&data.variants, config, &mut errors),
        Data::Union(data) => errors
            .push(data.union_token, "DdsType cannot be derived for Rust unions. Use enum instead."),
    }

    errors.finish()
}

fn reject_misplaced_type_attrs(attrs: &[syn::Attribute], errors: &mut Errors) {
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("dds_type")) {
        errors.push(attr, "`#[dds_type(...)]` applies to the type; use `#[dds(...)]` here");
    }
}

fn validate_struct_fields(
    fields: &syn::punctuated::Punctuated<syn::Field, syn::token::Comma>,
    config: &DdsTypeConfig,
    errors: &mut Errors,
) {
    for field in fields {
        reject_misplaced_type_attrs(&field.attrs, errors);
        let field_config = match try_parse_field_attributes(field) {
            Ok(field_config) => field_config,
            Err(err) => {
                errors.add(err);
                continue;
            }
        };
        if let Some(key) = find_key(&field_config.keys, &["bitfield"]) {
            errors.push(key, "`bitfield` requires `#[dds_type(bitset)]`");
        }
        if let Some(key) = find_key(&field_config.keys, &["bound"]) {
            if let Some(other) = find_key(&field_config.keys, &["non_serialized", "parent"]) {
                errors
                    .push(key, format!("`bound` is not supported on `{}` fields", key_name(other)));
            } else if bound_kind(&field.ty).is_none() {
                errors.push(
                    key,
                    "`bound` requires a String, WString, Vec, HashMap or BTreeMap member, \
                     optionally inside Option or Box",
                );
            }
        }
        if field_config.parent && config.extensibility == Some(ExtensibilityKind::Mutable) {
            errors.push(
                find_key(&field_config.keys, &["parent"]),
                "MUTABLE extensibility with #[dds(parent)] inheritance is not yet supported. \
                 Use APPENDABLE or FINAL extensibility for structs with parent inheritance.",
            );
        }
    }
}

fn validate_bitset_fields(
    name: &syn::Ident,
    fields: &syn::punctuated::Punctuated<syn::Field, syn::token::Comma>,
    errors: &mut Errors,
) {
    let mut total_bits: u32 = 0;
    for field in fields {
        reject_misplaced_type_attrs(&field.attrs, errors);
        let field_config = match try_parse_field_attributes(field) {
            Ok(field_config) => field_config,
            Err(err) => {
                errors.add(err);
                continue;
            }
        };
        for key in field_config.keys.iter().filter(|key| !key.is_ident("bitfield")) {
            errors.push(key, format!("`{}` is not supported on bitset fields", key_name(key)));
        }
        match field_config.bitfield {
            Some(width) => total_bits += u32::from(width),
            None => {
                errors.push(&field.ident, "Bitset field must have #[dds(bitfield = N)] attribute")
            }
        }
    }
    if total_bits > 64 {
        errors.push(name, format!("Bitset total bits {} exceeds maximum 64", total_bits));
    }
}

fn validate_variants(
    variants: &syn::punctuated::Punctuated<syn::Variant, syn::token::Comma>,
    config: &DdsTypeConfig,
    errors: &mut Errors,
) {
    let (kind, allowed): (&str, &[&str]) = if config.bitmask {
        ("bitmask", &["position"])
    } else if is_c_style_enum(variants) {
        ("enum", &["value", "default_literal"])
    } else {
        ("union", &["value", "default"])
    };
    let bit_bound = config.bit_bound.unwrap_or(32);
    let mut positions: Vec<u8> = Vec::new();
    let mut seen_default = false;

    for variant in variants {
        reject_misplaced_type_attrs(&variant.attrs, errors);
        for field in &variant.fields {
            for attr in field.attrs.iter().filter(|attr| attr.path().is_ident("dds")) {
                errors.push(attr, "`#[dds(...)]` is not supported on variant fields");
            }
        }
        let variant_config = match try_parse_variant_attributes(variant) {
            Ok(variant_config) => variant_config,
            Err(err) => {
                errors.add(err);
                continue;
            }
        };
        for key in variant_config.keys.iter().filter(|key| !allowed.iter().any(|a| key.is_ident(a)))
        {
            errors.push(key, format!("`{}` is not supported on {} variants", key_name(key), kind));
        }
        if variant_config.default_literal || variant_config.union_default {
            if seen_default {
                let key = find_key(&variant_config.keys, &["default_literal", "default"]);
                errors.push(key, format!("only one {} variant may be the default", kind));
            }
            seen_default = true;
        }
        if config.bitmask {
            match variant_config.position {
                None => errors.push(
                    &variant.ident,
                    "Bitmask variant must have #[dds(position = N)] attribute",
                ),
                Some(pos) if pos >= bit_bound => errors.push(
                    &variant.ident,
                    format!("Bitmask position {} exceeds bit_bound {}", pos, bit_bound),
                ),
                Some(pos) if positions.contains(&pos) => {
                    errors.push(&variant.ident, format!("Duplicate bitmask position {}", pos))
                }
                Some(pos) => positions.push(pos),
            }
        }
    }
}
