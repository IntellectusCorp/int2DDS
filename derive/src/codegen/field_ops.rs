use quote::quote;

use crate::codegen::utils::{
    bound_shape, default_value_tokens, parse_field_attributes, BoundKind, BoundShape, FieldConfig,
    TryConstructKind,
};

/// `Option<usize>` expression for the length `#[dds(bound)]` limits in `value`, a reference
/// to `ty`; `None` when an enclosing optional is absent. Also returns what the bound limits.
fn bounded_len(
    ty: &syn::Type,
    value: proc_macro2::TokenStream,
) -> Option<(BoundKind, proc_macro2::TokenStream)> {
    match bound_shape(ty)? {
        BoundShape::Option(inner) => {
            let (kind, len) = bounded_len(inner, quote! { __v })?;
            Some((kind, quote! { #value.as_ref().and_then(|__v| #len) }))
        }
        BoundShape::Box(inner) => bounded_len(inner, quote! { (&**#value) }),
        BoundShape::Leaf(BoundKind::WString) => {
            Some((BoundKind::WString, quote! { Some(#value.as_str().encode_utf16().count()) }))
        }
        BoundShape::Leaf(kind) => Some((kind, quote! { Some(#value.len()) })),
    }
}

/// Write-side `#[dds(bound)]` check of `receiver.field_name`. A value over its bound is an
/// error whatever `try_construct` says.
pub fn gen_bound_write_check(
    field_name: &syn::Ident,
    field_type: &syn::Type,
    bound: Option<usize>,
    receiver: &proc_macro2::TokenStream,
    crate_path: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let Some(bound) = bound.filter(|&b| b > 0) else {
        return quote! {};
    };
    let Some((kind, len)) = bounded_len(field_type, quote! { __value }) else {
        return quote! {};
    };
    let kind = kind.label();
    quote! {
        {
            let __value = &#receiver.#field_name;
            if let Some(__len) = #len {
                if __len > #bound {
                    return Err(#crate_path::serialize::cdr::CdrError::SerializationError(format!(
                        "{} field '{}' length {} exceeds bound {}",
                        #kind, stringify!(#field_name), __len, #bound
                    )));
                }
            }
        }
    }
}

/// `gen_bound_write_check` for every serialized field of `fields`.
pub fn gen_bound_write_checks<'a>(
    fields: impl IntoIterator<Item = &'a syn::Field>,
    receiver: proc_macro2::TokenStream,
    crate_path: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let checks = fields.into_iter().filter_map(|field| {
        let config = parse_field_attributes(field);
        let field_name = field.ident.as_ref()?;
        (!config.non_serialized).then(|| {
            gen_bound_write_check(field_name, &field.ty, config.bound, &receiver, crate_path)
        })
    });
    quote! { #(#checks)* }
}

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

/// Statements cutting `value`, a `&mut` to `ty`, down to `bound`; `None` for a map, where
/// which entries survive would depend on `HashMap` iteration order.
fn bounded_trim(
    ty: &syn::Type,
    value: proc_macro2::TokenStream,
    bound: usize,
    crate_path: &proc_macro2::TokenStream,
) -> Option<proc_macro2::TokenStream> {
    Some(match bound_shape(ty)? {
        BoundShape::Option(inner) => {
            let trim = bounded_trim(inner, quote! { __v }, bound, crate_path)?;
            quote! { if let Some(__v) = #value.as_mut() { #trim } }
        }
        BoundShape::Box(inner) => {
            bounded_trim(inner, quote! { (&mut **#value) }, bound, crate_path)?
        }
        BoundShape::Leaf(BoundKind::String) => quote! {
            while #value.len() > #bound {
                #value.pop();
            }
        },
        BoundShape::Leaf(BoundKind::WString) => quote! {
            let mut __s = #value.as_str().to_string();
            while __s.encode_utf16().count() > #bound {
                __s.pop();
            }
            *#value = #crate_path::serialize::core::WString::new(__s);
        },
        BoundShape::Leaf(BoundKind::Sequence) => quote! { #value.truncate(#bound); },
        BoundShape::Leaf(BoundKind::Map) => return None,
    })
}

/// Read-side `#[dds(bound)]` check of `receiver.field_name`, applying `try_construct`: `discard`
/// rejects the sample, `use_default` resets the member and `trim` cuts it to the bound (a map
/// is discarded instead). A bound of 0 is unbounded.
pub fn gen_bound_read_check(
    field_name: &syn::Ident,
    field_type: &syn::Type,
    bound: Option<usize>,
    try_construct: TryConstructKind,
    receiver: &proc_macro2::TokenStream,
    crate_path: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let Some(bound) = bound.filter(|&b| b > 0) else {
        return quote! {};
    };
    let Some((kind, len)) = bounded_len(field_type, quote! { __value }) else {
        return quote! {};
    };
    let label = kind.label();
    let discard = quote! {
        return Err(#crate_path::serialize::cdr::CdrError::DeserializationError(format!(
            "Deserialized {} field '{}' length {} exceeds maximum {}",
            #label, stringify!(#field_name), __len, #bound
        )));
    };
    let action = match try_construct {
        TryConstructKind::Discard => discard,
        TryConstructKind::UseDefault => quote! { #receiver.#field_name = Default::default(); },
        TryConstructKind::Trim => {
            bounded_trim(field_type, quote! { (&mut #receiver.#field_name) }, bound, crate_path)
                .unwrap_or(discard)
        }
    };
    quote! {
        {
            let __len: Option<usize> = {
                let __value = &#receiver.#field_name;
                #len
            };
            if let Some(__len) = __len {
                if __len > #bound {
                    #action
                }
            }
        }
    }
}

/// `gen_bound_read_check` for every serialized field of `fields`.
pub fn gen_bound_read_checks<'a>(
    fields: impl IntoIterator<Item = &'a syn::Field>,
    receiver: proc_macro2::TokenStream,
    crate_path: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let checks = fields.into_iter().filter_map(|field| {
        let config = parse_field_attributes(field);
        let field_name = field.ident.as_ref()?;
        (!config.non_serialized).then(|| {
            gen_bound_read_check(
                field_name,
                &field.ty,
                config.bound,
                config.try_construct,
                &receiver,
                crate_path,
            )
        })
    });
    quote! { #(#checks)* }
}
