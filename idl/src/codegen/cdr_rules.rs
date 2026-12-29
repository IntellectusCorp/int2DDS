//! Wire framing decisions shared by the generators that drive the CDR runtime, so their output stays byte-identical.

use crate::types::{ExtensibilityKind, IdlModel, ResolvedType};

/// XCDR2 frames a collection with a DHEADER iff its element type is not a
/// primitive (DDS-XTypes 7.4.3.5.3 rules 9/12). Enums and bitmasks count as
/// non-primitive here, matching the Rust `IS_PRIMITIVE` split.
pub(crate) fn element_needs_dheader(element: &ResolvedType) -> bool {
    matches!(
        element,
        ResolvedType::String { .. }
            | ResolvedType::WString { .. }
            | ResolvedType::Struct(_)
            | ResolvedType::Enum(_)
            | ResolvedType::Bitmask(_)
            | ResolvedType::Sequence { .. }
            | ResolvedType::Array { .. }
            | ResolvedType::Map { .. }
    )
}

/// Whether XCDR2 frames an array of `element` with a DHEADER. The dimensions of a
/// multi-dimensional array are nested `Array`s but form one array, so the innermost element
/// decides and only the outermost dimension carries the header.
pub(crate) fn array_needs_dheader(element: &ResolvedType) -> bool {
    match element {
        ResolvedType::Array { element, .. } => array_needs_dheader(element),
        _ => element_needs_dheader(element),
    }
}

/// Check if a type has variable-length serialized representation.
pub(crate) fn type_is_variable_length(model: &IdlModel, ty: &ResolvedType) -> bool {
    match ty {
        ResolvedType::String { .. }
        | ResolvedType::WString { .. }
        | ResolvedType::Sequence { .. }
        | ResolvedType::Map { .. } => true,
        ResolvedType::Array { element, .. } => type_is_variable_length(model, element),
        ResolvedType::Struct(name) => {
            if let Some(s) =
                model.structs.iter().find(|s| s.name == *name || s.qualified_name == *name)
            {
                s.members.iter().any(|m| type_is_variable_length(model, &m.resolved_type))
            } else {
                false
            }
        }
        _ => false,
    }
}

/// Check if a struct type needs a member-level DHEADER in XCDR2.
pub(crate) fn struct_needs_member_dheader(model: &IdlModel, type_name: &str) -> bool {
    if let Some(s) =
        model.structs.iter().find(|s| s.name == type_name || s.qualified_name == type_name)
    {
        s.extensibility == ExtensibilityKind::Final
            && s.members.iter().any(|m| type_is_variable_length(model, &m.resolved_type))
    } else {
        false
    }
}

/// Element kinds whose sequence/array bodies can be moved with one call.
/// See `bulk_element` for what qualifies and why.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BulkElem {
    /// Fixed-width primitive whose C memory bytes are its CDR wire bytes, plus that width.
    Prim(u32),
    /// `boolean` — one octet on the wire, but the copy needs a 0/1 normalization pass.
    Bool,
}

/// How a sequence or array of `element` can be moved in one call, if at all.
///
/// CDR lays same-width primitives out back to back — no inter-element padding, and no
/// per-element transform beyond byte order — so for these element types one aligned
/// bulk copy is byte-identical to the per-element loop. That matters for large
/// payloads: the loop costs a bounds check per element and its loop-carried error flag
/// blocks vectorization.
///
/// Deliberately excluded:
/// - `enum`, because the generated C type is a real `typedef enum` whose size is
///   implementation-defined, while the wire (and the Rust side) use int32.
/// - `struct`, `string`, `wstring`, `map` and nested sequences/arrays, because C
///   in-memory layout does not match CDR layout for aggregates and variable-length
///   elements. Nested arrays fall through to the loop, which then recurses per
///   dimension and reaches this fast path on the innermost one.
pub(crate) fn bulk_element(model: &IdlModel, element: &ResolvedType) -> Option<BulkElem> {
    match element {
        ResolvedType::Bool => Some(BulkElem::Bool),
        ResolvedType::U8 | ResolvedType::UInt8 | ResolvedType::I8 | ResolvedType::Char => {
            Some(BulkElem::Prim(1))
        }
        ResolvedType::I16 | ResolvedType::U16 | ResolvedType::WChar => Some(BulkElem::Prim(2)),
        ResolvedType::I32 | ResolvedType::U32 | ResolvedType::F32 => Some(BulkElem::Prim(4)),
        ResolvedType::I64 | ResolvedType::U64 | ResolvedType::F64 => Some(BulkElem::Prim(8)),
        ResolvedType::Bitmask(name) => {
            // emit_bitmask() declares a plain uintN_t typedef of exactly the wire width.
            let simple = name.rsplit("::").next().unwrap_or(name);
            let bits = model
                .bitmasks
                .iter()
                .chain(model.imported.bitmasks.iter())
                .find(|b| b.name == simple)
                .map(|b| b.bit_bound)
                .unwrap_or(32);
            Some(BulkElem::Prim(match bits {
                0..=8 => 1,
                9..=16 => 2,
                17..=32 => 4,
                _ => 8,
            }))
        }
        _ => None,
    }
}

/// Lower bound of one value's wire size under XCDR1 and XCDR2 (padding and XCDR2-only headers
/// left out). Deserializers divide the remaining input by it before allocating a collection;
/// it is at least 1 so that an empty struct cannot disable that check.
pub(crate) fn min_wire_size(model: &IdlModel, ty: &ResolvedType) -> usize {
    raw_min_wire_size(model, ty).max(1)
}

fn raw_min_wire_size(model: &IdlModel, ty: &ResolvedType) -> usize {
    fn width_of_bits(bits: u32) -> usize {
        match bits {
            0..=8 => 1,
            9..=16 => 2,
            17..=32 => 4,
            _ => 8,
        }
    }
    match ty {
        ResolvedType::Bool
        | ResolvedType::U8
        | ResolvedType::UInt8
        | ResolvedType::I8
        | ResolvedType::Char => 1,
        ResolvedType::I16 | ResolvedType::U16 | ResolvedType::WChar => 2,
        ResolvedType::I32 | ResolvedType::U32 | ResolvedType::F32 | ResolvedType::Enum(_) => 4,
        ResolvedType::I64 | ResolvedType::U64 | ResolvedType::F64 => 8,
        ResolvedType::F128 => 16,
        // The length prefix alone: the runtime reader accepts a zero length with no terminator.
        ResolvedType::String { .. } | ResolvedType::WString { .. } => 4,
        ResolvedType::Sequence { .. } | ResolvedType::Map { .. } => 4,
        ResolvedType::Array { element, size } => {
            raw_min_wire_size(model, element).saturating_mul(*size as usize)
        }
        ResolvedType::Bitmask(name) => {
            let simple = name.rsplit("::").next().unwrap_or(name);
            let bits = model
                .bitmasks
                .iter()
                .chain(model.imported.bitmasks.iter())
                .find(|b| b.name == simple)
                .map(|b| b.bit_bound)
                .unwrap_or(32);
            width_of_bits(bits)
        }
        ResolvedType::Struct(name) => {
            let simple = name.rsplit("::").next().unwrap_or(name);
            // A bare name may match types in several modules; the smallest keeps the bound safe.
            let structs = model
                .structs
                .iter()
                .chain(model.imported.structs.iter())
                .filter(|s| s.name == simple)
                .map(|s| {
                    let base = s
                        .base_type
                        .as_ref()
                        .map_or(0, |b| raw_min_wire_size(model, &ResolvedType::Struct(b.clone())));
                    // An optional member may be left out entirely (MUTABLE) or take one flag byte.
                    s.members
                        .iter()
                        .map(|m| {
                            if m.is_optional {
                                0
                            } else {
                                raw_min_wire_size(model, &m.resolved_type)
                            }
                        })
                        .fold(base, usize::saturating_add)
                });
            let unions = model
                .unions
                .iter()
                .filter(|u| u.name == simple)
                .map(|u| raw_min_wire_size(model, &u.discriminant_type));
            let bitsets = model
                .bitsets
                .iter()
                .filter(|b| b.name == simple)
                .map(|b| width_of_bits(b.total_bits));
            structs.chain(unions).chain(bitsets).min().unwrap_or(1)
        }
    }
}
