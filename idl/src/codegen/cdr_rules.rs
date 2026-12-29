//! Wire framing decisions shared by the generators that drive the CDR runtime, so their output stays byte-identical.

use crate::types::{
    ConstValue, ExtensibilityKind, IdlModel, ResolvedEnum, ResolvedEnumVariant, ResolvedMember,
    ResolvedType,
};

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

/// Member ids in declaration order: an explicit or hashed id as is, any other member its index.
pub(crate) fn member_ids(members: &[ResolvedMember]) -> Vec<u32> {
    members.iter().enumerate().map(|(i, m)| m.member_id.unwrap_or(i as u32)).collect()
}

/// A member's `@default` as a value of the member's own type: constants are resolved, an enum
/// value is the enumerator's leaf name. `None` without an annotation or when the value does not
/// fit the type.
pub(crate) fn member_default(model: &IdlModel, m: &ResolvedMember) -> Option<ConstValue> {
    let mut value = m.default_value.clone()?;
    if let ResolvedType::Enum(name) = &m.resolved_type {
        let ConstValue::Ident(literal) = &value else { return None };
        let literal = leaf_name(literal);
        return find_enum(model, name)?
            .variants
            .iter()
            .find(|v| v.name == literal)
            .map(|v| ConstValue::Ident(v.name.clone()));
    }
    if let ConstValue::Ident(name) = &value {
        let mut constants = model.constants.iter().chain(model.imported.constants.iter());
        let simple = leaf_name(name);
        value = constants.find(|c| c.qualified_name == *name || c.name == simple)?.value.clone();
    }
    let range = match &m.resolved_type {
        ResolvedType::I8 => i64::from(i8::MIN)..=i64::from(i8::MAX),
        ResolvedType::U8 | ResolvedType::UInt8 => 0..=i64::from(u8::MAX),
        ResolvedType::I16 => i64::from(i16::MIN)..=i64::from(i16::MAX),
        ResolvedType::U16 => 0..=i64::from(u16::MAX),
        ResolvedType::I32 => i64::from(i32::MIN)..=i64::from(i32::MAX),
        ResolvedType::U32 => 0..=i64::from(u32::MAX),
        ResolvedType::I64 => i64::MIN..=i64::MAX,
        ResolvedType::U64 => 0..=i64::MAX,
        _ => 1..=0,
    };
    match (&m.resolved_type, value) {
        (_, ConstValue::Int(v)) if range.contains(&v) => Some(ConstValue::Int(v)),
        (ResolvedType::F32 | ResolvedType::F64, ConstValue::Int(v)) => {
            Some(ConstValue::Float(v as f64))
        }
        (ResolvedType::F32, ConstValue::Float(v)) if (v as f32).is_finite() => {
            Some(ConstValue::Float(v))
        }
        (ResolvedType::F64, ConstValue::Float(v)) if v.is_finite() => Some(ConstValue::Float(v)),
        (ResolvedType::Bool, v @ ConstValue::Bool(_)) => Some(v),
        (ResolvedType::String { bound } | ResolvedType::WString { bound }, ConstValue::Str(s))
            if !s.contains('\0') && bound.is_none_or(|b| s.len() <= b as usize) =>
        {
            Some(ConstValue::Str(s))
        }
        _ => None,
    }
}

/// Whether a sample without this member is malformed instead of taking the member's default.
pub(crate) fn must_be_present(m: &ResolvedMember) -> bool {
    m.is_key || (m.must_understand && !m.is_optional)
}

pub(crate) fn find_enum<'m>(model: &'m IdlModel, name: &str) -> Option<&'m ResolvedEnum> {
    let enums = || model.enums.iter().chain(model.imported.enums.iter());
    enums()
        .find(|e| e.qualified_name == name)
        .or_else(|| enums().find(|e| e.name == leaf_name(name)))
}

fn leaf_name(name: &str) -> &str {
    name.rsplit("::").next().unwrap_or(name)
}

/// The enumerator an enum-typed member without a `@default` starts with.
pub(crate) fn default_enumerator<'m>(
    model: &'m IdlModel,
    name: &str,
) -> Option<&'m ResolvedEnumVariant> {
    let e = find_enum(model, name)?;
    e.variants.get(e.default_variant)
}

/// XCDR2 size of a MUTABLE member when it is known before the member is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MemberSize {
    Fixed(u64),
    /// The length prefix, the characters and the terminator.
    String,
    /// The count and `element` bytes per element. `lc` is the EMHEADER length code (6 or 7) that
    /// lets the count double as NEXTINT.
    Sequence {
        element: u64,
        lc: Option<u32>,
    },
}

/// `None` when only writing the member tells its size, which includes every collection framed by
/// its own DHEADER.
pub(crate) fn member_size(ty: &ResolvedType) -> Option<MemberSize> {
    fn fixed(ty: &ResolvedType) -> Option<u64> {
        match ty {
            ResolvedType::Bool
            | ResolvedType::U8
            | ResolvedType::UInt8
            | ResolvedType::I8
            | ResolvedType::Char => Some(1),
            ResolvedType::I16 | ResolvedType::U16 | ResolvedType::WChar => Some(2),
            ResolvedType::I32 | ResolvedType::U32 | ResolvedType::F32 | ResolvedType::Enum(_) => {
                Some(4)
            }
            ResolvedType::I64 | ResolvedType::U64 | ResolvedType::F64 => Some(8),
            ResolvedType::F128 => Some(16),
            ResolvedType::Array { element, size } if !array_needs_dheader(element) => {
                fixed(element).map(|e| e * u64::from(*size))
            }
            _ => None,
        }
    }
    match ty {
        ResolvedType::String { .. } => Some(MemberSize::String),
        ResolvedType::Sequence { element, .. } if !element_needs_dheader(element) => {
            let lc = match **element {
                ResolvedType::I32 | ResolvedType::U32 | ResolvedType::F32 => Some(6),
                ResolvedType::I64 | ResolvedType::U64 | ResolvedType::F64 => Some(7),
                _ => None,
            };
            Some(MemberSize::Sequence { element: fixed(element)?, lc })
        }
        _ => fixed(ty).map(MemberSize::Fixed),
    }
}
