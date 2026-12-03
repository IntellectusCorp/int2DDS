use quote::quote;

use crate::codegen::utils::{
    default_value_tokens, get_serialization_method, is_map_type, is_option_type,
    parse_field_attributes, FieldConfig, SerializationMethod, TryConstructKind,
};

/// Emit the local binding for a `@non_serialized` field. Uses `@default` literal if present,
/// otherwise `Default::default()`.
pub fn non_serialized_binding(
    field_name: &syn::Ident,
    field_type: &syn::Type,
    field_config: &FieldConfig,
) -> proc_macro2::TokenStream {
    if let Some(default) = &field_config.default {
        let default_expr = default_value_tokens(default, field_type);
        quote! { let #field_name: #field_type = #default_expr; }
    } else {
        quote! { let #field_name: #field_type = Default::default(); }
    }
}

/// Value of a member the received sample did not carry (XTypes 1.3 §7.2.2.4.4.4.7, Table 9):
/// `None` for optional, the `@default` literal, else the type's `Default` (error when it has
/// none); arrays take it per element.
pub fn absent_member_value(
    field_name: &syn::Ident,
    field_type: &syn::Type,
    field_config: &FieldConfig,
    crate_path: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    if field_config.optional {
        quote! { None }
    } else if let Some(default) = &field_config.default {
        default_value_tokens(default, field_type)
    } else {
        let value = type_default_result(field_type, &field_name.to_string(), crate_path);
        quote! {{
            #[allow(unused_imports)]
            use #crate_path::serialize::{
                MemberDefaultFallback as _, MemberDefaultViaArray as _, MemberDefaultViaDefault as _,
            };
            #value?
        }}
    }
}

fn type_default_result(
    ty: &syn::Type,
    name: &str,
    crate_path: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    if let syn::Type::Array(arr) = ty {
        let elem_ty = &arr.elem;
        let len = &arr.len;
        let elem = type_default_result(elem_ty, name, crate_path);
        quote! { #crate_path::serialize::member_default_array::<#elem_ty, { #len }>(|| #elem) }
    } else {
        quote! {
            (&&&#crate_path::serialize::MemberDefault::<#ty>(core::marker::PhantomData))
                .member_default(#name)
        }
    }
}

/// Which Err(..) variant the generated bound-violation code should return.
#[derive(Debug, Clone, Copy)]
pub enum DeserErrorKind {
    /// CdrDeserialize / XcdrDeserialize trait path returning `SerializationResult`.
    Serialization,
}

/// Post-deserialize bound enforcement for the given field (applies @try_construct).
/// Emits nothing for types where bound is not applicable (primitives, arrays, maps, custom).
/// Expects `#field_name` to be a `mut` binding in scope.
pub fn gen_post_deserialize_bound_check(
    field_name: &syn::Ident,
    field_type: &syn::Type,
    bound: Option<usize>,
    try_construct: TryConstructKind,
    crate_path: &proc_macro2::TokenStream,
    err_kind: DeserErrorKind,
) -> proc_macro2::TokenStream {
    let Some(max_len) = bound else {
        return quote! {};
    };
    let method = get_serialization_method(field_type);

    match method {
        SerializationMethod::String => {
            let truncate = quote! {
                while #field_name.len() > #max_len {
                    #field_name.pop();
                }
            };
            let action = gen_bound_violation_action(
                field_name,
                "string field",
                quote! { #field_name.len() },
                quote! { #max_len },
                crate_path,
                try_construct,
                err_kind,
                truncate,
            );
            quote! {
                if #field_name.len() > #max_len {
                    #action
                }
            }
        }
        SerializationMethod::WString => {
            let truncate = quote! {
                let mut __inner = #field_name.as_str().to_string();
                while __inner.encode_utf16().count() > #max_len {
                    __inner.pop();
                }
                #field_name = #crate_path::serialize::core::bounded_types::WString::new(__inner);
            };
            let action = gen_bound_violation_action(
                field_name,
                "WString field",
                quote! { __utf16_len },
                quote! { #max_len },
                crate_path,
                try_construct,
                err_kind,
                truncate,
            );
            quote! {
                {
                    let __utf16_len = #field_name.as_str().encode_utf16().count();
                    if __utf16_len > #max_len {
                        #action
                    }
                }
            }
        }
        SerializationMethod::VecU8
        | SerializationMethod::VecU16
        | SerializationMethod::VecU32
        | SerializationMethod::VecU64
        | SerializationMethod::VecI8
        | SerializationMethod::VecI16
        | SerializationMethod::VecI32
        | SerializationMethod::VecI64
        | SerializationMethod::VecF32
        | SerializationMethod::VecF64
        | SerializationMethod::VecBool
        | SerializationMethod::VecChar
        | SerializationMethod::VecString => {
            let truncate = quote! { #field_name.truncate(#max_len); };
            let action = gen_bound_violation_action(
                field_name,
                "sequence field",
                quote! { #field_name.len() },
                quote! { #max_len },
                crate_path,
                try_construct,
                err_kind,
                truncate,
            );
            quote! {
                if #field_name.len() > #max_len {
                    #action
                }
            }
        }
        _ => quote! {},
    }
}

/// Emit the deserialize-side action for a bound violation according to @try_construct.
/// `truncate` is the type-specific truncation code (ignored for Discard/UseDefault).
#[allow(clippy::too_many_arguments)]
fn gen_bound_violation_action(
    field_name: &syn::Ident,
    field_kind: &str,
    len_expr: proc_macro2::TokenStream,
    max_len: proc_macro2::TokenStream,
    crate_path: &proc_macro2::TokenStream,
    try_construct: TryConstructKind,
    err_kind: DeserErrorKind,
    truncate: proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    match try_construct {
        TryConstructKind::Discard => {
            let msg = quote! {
                format!("Deserialized {} '{}' length {} exceeds maximum {}",
                    #field_kind, stringify!(#field_name), #len_expr, #max_len)
            };
            let err_ctor = match err_kind {
                DeserErrorKind::Serialization => quote! {
                    #crate_path::serialize::cdr::CdrError::DeserializationError(#msg)
                },
            };
            quote! { return Err(#err_ctor); }
        }
        TryConstructKind::UseDefault => quote! {
            #field_name = Default::default();
        },
        TryConstructKind::Trim => truncate,
    }
}

/// Helper function to generate serialize code for primitive types
fn gen_primitive_serialize(
    method: &str,
    field_name: &syn::Ident,
    crate_path: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let method_ident = syn::Ident::new(method, field_name.span());
    quote! {
        serializer.#method_ident(typed_data.#field_name)
            .map_err(|e| #crate_path::dcps::core::error::DdsError::Error(e.to_string()))?;
    }
}

/// Helper function to generate serialize code for variable length sequences
fn gen_sequence_serialize(
    method: &str,
    field_name: &syn::Ident,
    crate_path: &proc_macro2::TokenStream,
    bound: Option<usize>,
) -> proc_macro2::TokenStream {
    let method_ident = syn::Ident::new(method, field_name.span());

    if let Some(max_len) = bound {
        quote! {
            if typed_data.#field_name.len() > #max_len {
                return Err(#crate_path::dcps::core::error::DdsError::Error(
                    format!("Sequence field '{}' length {} exceeds maximum {}",
                        stringify!(#field_name), typed_data.#field_name.len(), #max_len)
                ));
            }
            serializer.#method_ident(&typed_data.#field_name)
                .map_err(|e| #crate_path::dcps::core::error::DdsError::Error(e.to_string()))?;
        }
    } else {
        quote! {
            serializer.#method_ident(&typed_data.#field_name)
                .map_err(|e| #crate_path::dcps::core::error::DdsError::Error(e.to_string()))?;
        }
    }
}

/// Helper function to generate serialize code for fixed-size arrays
fn gen_array_serialize(
    method: &str,
    field_name: &syn::Ident,
    crate_path: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let method_ident = syn::Ident::new(method, field_name.span());
    quote! {
        serializer.#method_ident(&typed_data.#field_name)
            .map_err(|e| #crate_path::dcps::core::error::DdsError::Error(e.to_string()))?;
    }
}

#[allow(clippy::unnecessary_unwrap)]
fn gen_serialize_code(
    method: SerializationMethod,
    field_name: &syn::Ident,
    field_type: &syn::Type,
    crate_path: &proc_macro2::TokenStream,
    xcdr: bool,
    bound: Option<usize>,
) -> proc_macro2::TokenStream {
    match method {
        SerializationMethod::U8 => gen_primitive_serialize("serialize_u8", field_name, crate_path),
        SerializationMethod::U16 => {
            gen_primitive_serialize("serialize_u16", field_name, crate_path)
        }
        SerializationMethod::U32 => {
            gen_primitive_serialize("serialize_u32", field_name, crate_path)
        }
        SerializationMethod::U64 => {
            gen_primitive_serialize("serialize_u64", field_name, crate_path)
        }
        SerializationMethod::I8 => gen_primitive_serialize("serialize_i8", field_name, crate_path),
        SerializationMethod::I16 => {
            gen_primitive_serialize("serialize_i16", field_name, crate_path)
        }
        SerializationMethod::I32 => {
            gen_primitive_serialize("serialize_i32", field_name, crate_path)
        }
        SerializationMethod::I64 => {
            gen_primitive_serialize("serialize_i64", field_name, crate_path)
        }
        SerializationMethod::F32 => {
            gen_primitive_serialize("serialize_f32", field_name, crate_path)
        }
        SerializationMethod::F64 => {
            gen_primitive_serialize("serialize_f64", field_name, crate_path)
        }
        SerializationMethod::Char => {
            gen_primitive_serialize("serialize_char", field_name, crate_path)
        }
        SerializationMethod::Bool => {
            gen_primitive_serialize("serialize_bool", field_name, crate_path)
        }
        SerializationMethod::String => {
            if let Some(max_len) = bound {
                quote! {
                    if typed_data.#field_name.len() > #max_len {
                        return Err(#crate_path::dcps::core::error::DdsError::Error(
                            format!("String field '{}' length {} exceeds maximum {}",
                                stringify!(#field_name), typed_data.#field_name.len(), #max_len)
                        ));
                    }
                    serializer.serialize_string(&typed_data.#field_name)
                        .map_err(|e| #crate_path::dcps::core::error::DdsError::Error(e.to_string()))?;
                }
            } else {
                quote! {
                    serializer.serialize_string(&typed_data.#field_name)
                        .map_err(|e| #crate_path::dcps::core::error::DdsError::Error(e.to_string()))?;
                }
            }
        }
        SerializationMethod::WString => {
            let trait_path = if xcdr {
                quote!(#crate_path::serialize::xcdr::XcdrSerialize::serialize_xcdr)
            } else {
                quote!(#crate_path::serialize::cdr::CdrSerialize::serialize_cdr)
            };

            if let Some(max_len) = bound {
                quote! {
                    {
                        let __utf16_len = typed_data.#field_name.as_str().encode_utf16().count();
                        if __utf16_len > #max_len {
                            return Err(#crate_path::dcps::core::error::DdsError::Error(
                                format!("WString field '{}' UTF-16 length {} exceeds bound {}",
                                    stringify!(#field_name), __utf16_len, #max_len)
                            ));
                        }
                    }
                    #trait_path(&typed_data.#field_name, &mut serializer)
                        .map_err(|e| #crate_path::dcps::core::error::DdsError::Error(e.to_string()))?;
                }
            } else {
                quote! {
                    #trait_path(&typed_data.#field_name, &mut serializer)
                        .map_err(|e| #crate_path::dcps::core::error::DdsError::Error(e.to_string()))?;
                }
            }
        }
        SerializationMethod::U8Array => {
            gen_array_serialize("serialize_byte_array", field_name, crate_path)
        }
        SerializationMethod::U16Array => {
            gen_array_serialize("serialize_u16_array", field_name, crate_path)
        }
        SerializationMethod::U32Array => {
            gen_array_serialize("serialize_u32_array", field_name, crate_path)
        }
        SerializationMethod::U64Array => {
            gen_array_serialize("serialize_u64_array", field_name, crate_path)
        }
        SerializationMethod::I8Array => {
            gen_array_serialize("serialize_i8_array", field_name, crate_path)
        }
        SerializationMethod::I16Array => {
            gen_array_serialize("serialize_i16_array", field_name, crate_path)
        }
        SerializationMethod::I32Array => {
            gen_array_serialize("serialize_i32_array", field_name, crate_path)
        }
        SerializationMethod::I64Array => {
            gen_array_serialize("serialize_i64_array", field_name, crate_path)
        }
        SerializationMethod::F32Array => {
            gen_array_serialize("serialize_f32_array", field_name, crate_path)
        }
        SerializationMethod::F64Array => {
            gen_array_serialize("serialize_f64_array", field_name, crate_path)
        }
        SerializationMethod::VecU8 => {
            gen_sequence_serialize("serialize_byte_sequence", field_name, crate_path, bound)
        }
        SerializationMethod::VecU16 => {
            gen_sequence_serialize("serialize_u16_sequence", field_name, crate_path, bound)
        }
        SerializationMethod::VecU32 => {
            gen_sequence_serialize("serialize_u32_sequence", field_name, crate_path, bound)
        }
        SerializationMethod::VecU64 => {
            gen_sequence_serialize("serialize_u64_sequence", field_name, crate_path, bound)
        }
        SerializationMethod::VecI8 => {
            gen_sequence_serialize("serialize_i8_sequence", field_name, crate_path, bound)
        }
        SerializationMethod::VecI16 => {
            gen_sequence_serialize("serialize_i16_sequence", field_name, crate_path, bound)
        }
        SerializationMethod::VecI32 => {
            gen_sequence_serialize("serialize_i32_sequence", field_name, crate_path, bound)
        }
        SerializationMethod::VecI64 => {
            gen_sequence_serialize("serialize_i64_sequence", field_name, crate_path, bound)
        }
        SerializationMethod::VecF32 => {
            gen_sequence_serialize("serialize_f32_sequence", field_name, crate_path, bound)
        }
        SerializationMethod::VecF64 => {
            gen_sequence_serialize("serialize_f64_sequence", field_name, crate_path, bound)
        }
        SerializationMethod::VecBool => {
            gen_sequence_serialize("serialize_bool_sequence", field_name, crate_path, bound)
        }
        SerializationMethod::VecChar => {
            gen_sequence_serialize("serialize_char_sequence", field_name, crate_path, bound)
        }
        SerializationMethod::VecString => {
            gen_sequence_serialize("serialize_string_sequence", field_name, crate_path, bound)
        }
        SerializationMethod::BoolArray => {
            gen_array_serialize("serialize_bool_array", field_name, crate_path)
        }
        SerializationMethod::CharArray => {
            gen_array_serialize("serialize_char_array_fixed", field_name, crate_path)
        }
        SerializationMethod::StringArray => {
            gen_array_serialize("serialize_string_array", field_name, crate_path)
        }
        SerializationMethod::Fallback => {
            if !xcdr && is_option_type(field_type) {
                return quote! {
                    match &typed_data.#field_name {
                        Some(__opt_val) => {
                            serializer.serialize_bool(true)
                                .map_err(|e| #crate_path::dcps::core::error::DdsError::Error(e.to_string()))?;
                            #crate_path::serialize::cdr::CdrSerialize::serialize_cdr(__opt_val, &mut serializer)
                                .map_err(|e| #crate_path::dcps::core::error::DdsError::Error(e.to_string()))?;
                        }
                        None => {
                            serializer.serialize_bool(false)
                                .map_err(|e| #crate_path::dcps::core::error::DdsError::Error(e.to_string()))?;
                        }
                    }
                };
            }
            let trait_path = if xcdr {
                quote!(#crate_path::serialize::xcdr::XcdrSerialize::serialize_xcdr)
            } else {
                quote!(#crate_path::serialize::cdr::CdrSerialize::serialize_cdr)
            };

            // Check if this is a map type with a bound
            if is_map_type(field_type) && bound.is_some() {
                let max_len = bound.unwrap();
                quote! {
                    if typed_data.#field_name.len() > #max_len {
                        return Err(#crate_path::dcps::core::error::DdsError::Error(
                            format!("Map field '{}' length {} exceeds maximum {}",
                                stringify!(#field_name), typed_data.#field_name.len(), #max_len)
                        ));
                    }
                    #trait_path(&typed_data.#field_name, &mut serializer)
                        .map_err(|e| #crate_path::dcps::core::error::DdsError::Error(e.to_string()))?;
                }
            } else {
                quote! {
                    #trait_path(&typed_data.#field_name, &mut serializer)
                        .map_err(|e| #crate_path::dcps::core::error::DdsError::Error(e.to_string()))?;
                }
            }
        }
    }
}

fn generate_field_serialization_internal(
    fields: &syn::punctuated::Punctuated<syn::Field, syn::token::Comma>,
    crate_path: &proc_macro2::TokenStream,
    include_key_fields: bool,
    xcdr: bool,
) -> proc_macro2::TokenStream {
    let field_serializations = fields.iter().filter_map(|field| {
        let field_config = parse_field_attributes(field);
        if field_config.non_serialized {
            return None;
        }
        if !include_key_fields && field_config.key {
            return None;
        }
        let field_name = field.ident.as_ref().unwrap();
        let method = get_serialization_method(&field.ty);
        Some(gen_serialize_code(
            method,
            field_name,
            &field.ty,
            crate_path,
            xcdr,
            field_config.bound,
        ))
    });

    quote! { #(#field_serializations)* }
}

fn generate_key_field_serialization_internal(
    fields: &syn::punctuated::Punctuated<syn::Field, syn::token::Comma>,
    crate_path: &proc_macro2::TokenStream,
    xcdr: bool,
) -> proc_macro2::TokenStream {
    let field_serializations = fields.iter().filter_map(|field| {
        let field_config = parse_field_attributes(field);
        if field_config.non_serialized {
            return None;
        }
        if !field_config.key {
            return None;
        }
        let field_name = field.ident.as_ref().unwrap();
        let method = get_serialization_method(&field.ty);
        Some(gen_serialize_code(
            method,
            field_name,
            &field.ty,
            crate_path,
            xcdr,
            field_config.bound,
        ))
    });

    quote! { #(#field_serializations)* }
}

pub fn generate_non_key_field_serialization(
    fields: &syn::punctuated::Punctuated<syn::Field, syn::token::Comma>,
    crate_path: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    generate_field_serialization_internal(fields, crate_path, false, false)
}

pub fn generate_non_key_field_serialization_xcdr(
    fields: &syn::punctuated::Punctuated<syn::Field, syn::token::Comma>,
    crate_path: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    generate_field_serialization_internal(fields, crate_path, false, true)
}

pub fn generate_key_field_serialization(
    fields: &syn::punctuated::Punctuated<syn::Field, syn::token::Comma>,
    crate_path: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    generate_key_field_serialization_internal(fields, crate_path, false)
}

pub fn generate_key_field_serialization_xcdr(
    fields: &syn::punctuated::Punctuated<syn::Field, syn::token::Comma>,
    crate_path: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    generate_key_field_serialization_internal(fields, crate_path, true)
}
