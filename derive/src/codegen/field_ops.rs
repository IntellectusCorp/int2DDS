use quote::quote;

use crate::codegen::utils::{
    default_value_tokens, get_serialization_method, FieldConfig, SerializationMethod,
    TryConstructKind,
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
