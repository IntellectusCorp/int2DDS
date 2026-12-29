//! TypeObject builder calls shared by the generators that register types through the FFI, so
//! every one of them advertises an identical type. The calls are valid as both C and C++.

use crate::naming;
use crate::types::*;

/// Builds the expression that yields a freshly created `Int2DdsTypeInfo*` for a named type.
pub(crate) type NestedCall<'a> = &'a dyn Fn(&ResolvedType) -> String;

/// Statements that declare `ti` and fill it, without the closing `return ti;`, plus the members
/// the builders cannot express and that were therefore left out.
pub(crate) struct TypeInfoBody {
    pub text: String,
    pub unsupported: Vec<String>,
}

pub(crate) fn struct_type_info(
    model: &IdlModel,
    s: &ResolvedStruct,
    nested: NestedCall<'_>,
) -> TypeInfoBody {
    let mut g = Gen::new(model, nested);
    g.out.push_str("    Int2DdsTypeInfo *ti;\n");
    g.out.push_str(&format!(
        "    int2dds_type_info_create(\"{}\", {}, &ti);\n",
        s.qualified_name,
        super::extensibility_code(s.extensibility)
    ));
    for m in g.collect_all_members(s) {
        g.emit_field(&m, &member_flags_literal(&m), &s.name);
    }
    g.finish()
}

/// An enum builder: 32-bit, with PascalCase literal names, so that enum-typed members resolve by
/// content hash to the same TypeObject the Rust core registers.
pub(crate) fn enum_type_info(e: &ResolvedEnum) -> String {
    let mut out = String::from("    Int2DdsTypeInfo *ti;\n");
    out.push_str(&format!(
        "    int2dds_type_info_create_enum(\"{}\", 32, &ti);\n",
        e.qualified_name
    ));
    for v in &e.variants {
        out.push_str(&format!(
            "    int2dds_type_info_add_enum_literal(ti, \"{}\", {}, 0);\n",
            naming::to_pascal_case(&v.name),
            v.value
        ));
    }
    out
}

/// A bitmask builder with the bit bound and the flag positions under PascalCase names.
pub(crate) fn bitmask_type_info(b: &ResolvedBitmask) -> String {
    let mut out = String::from("    Int2DdsTypeInfo *ti;\n");
    out.push_str(&format!(
        "    int2dds_type_info_create_bitmask(\"{}\", {}, &ti);\n",
        b.qualified_name, b.bit_bound
    ));
    for flag in &b.flags {
        out.push_str(&format!(
            "    int2dds_type_info_add_bitmask_flag(ti, \"{}\", {});\n",
            naming::to_pascal_case(&flag.name),
            flag.position
        ));
    }
    out
}

/// A bitset builder whose bitfields carry their widths and holder kinds (`u8` up to 8 bits, then
/// `u16`/`u32`/`u64`), which the TypeObject must match byte for byte.
pub(crate) fn bitset_type_info(b: &ResolvedBitset) -> String {
    let mut out = String::from("    Int2DdsTypeInfo *ti;\n");
    out.push_str(&format!("    int2dds_type_info_create_bitset(\"{}\", &ti);\n", b.qualified_name));
    for f in &b.fields {
        out.push_str(&format!(
            "    int2dds_type_info_add_bitfield(ti, \"{}\", {}, {});\n",
            f.name,
            f.bit_width,
            field_constant(&super::bitfield_holder_kind(f.bit_width))
                .unwrap_or("INT2DDS_FIELD_UINT64")
        ));
    }
    out
}

/// A union builder: each case member added like a struct member and then given all its labels,
/// and the `default:` member flagged `INT2DDS_MEMBER_DEFAULT` under the implicit default
/// discriminator. Member order follows the IDL so the TypeObject stays byte-identical.
pub(crate) fn union_type_info(
    model: &IdlModel,
    u: &ResolvedUnion,
    nested: NestedCall<'_>,
) -> TypeInfoBody {
    let mut g = Gen::new(model, nested);
    g.out.push_str("    Int2DdsTypeInfo *ti;\n");
    let disc = super::discriminator_kind(&u.discriminant_type);
    g.out.push_str(&format!(
        "    int2dds_type_info_create_union(\"{}\", {}, {}, &ti);\n",
        u.qualified_name,
        super::extensibility_code(u.extensibility),
        field_constant(&disc).unwrap_or("INT2DDS_FIELD_INT32")
    ));
    for case in &u.cases {
        let m = super::union_case_member(&case.member);
        g.emit_field(&m, "0", &u.name);
        for label in &case.labels {
            if let Some(value) = super::union_label_value(model, label) {
                g.out.push_str(&format!(
                    "    int2dds_type_info_add_union_label(ti, \"{}\", {});\n",
                    m.name, value
                ));
            }
        }
    }
    if let Some(dc) = &u.default_case {
        let m = super::union_case_member(dc);
        g.emit_field(&m, "INT2DDS_MEMBER_DEFAULT", &u.name);
        g.out.push_str(&format!(
            "    int2dds_type_info_add_union_label(ti, \"{}\", {});\n",
            m.name,
            super::union_default_label(u)
        ));
    }
    g.finish()
}

fn field_constant(ty: &ResolvedType) -> Option<&'static str> {
    match ty {
        ResolvedType::Bool => Some("INT2DDS_FIELD_BOOL"),
        ResolvedType::U8 => Some("INT2DDS_FIELD_BYTE"),
        ResolvedType::UInt8 => Some("INT2DDS_FIELD_UINT8"),
        ResolvedType::Char => Some("INT2DDS_FIELD_CHAR8"),
        ResolvedType::WChar => Some("INT2DDS_FIELD_CHAR16"),
        ResolvedType::I8 => Some("INT2DDS_FIELD_INT8"),
        ResolvedType::I16 => Some("INT2DDS_FIELD_INT16"),
        ResolvedType::I32 => Some("INT2DDS_FIELD_INT32"),
        ResolvedType::I64 => Some("INT2DDS_FIELD_INT64"),
        ResolvedType::U16 => Some("INT2DDS_FIELD_UINT16"),
        ResolvedType::U32 => Some("INT2DDS_FIELD_UINT32"),
        ResolvedType::U64 => Some("INT2DDS_FIELD_UINT64"),
        ResolvedType::F32 => Some("INT2DDS_FIELD_FLOAT32"),
        ResolvedType::F64 => Some("INT2DDS_FIELD_FLOAT64"),
        ResolvedType::F128 => Some("INT2DDS_FIELD_FLOAT128"),
        ResolvedType::String { .. } => Some("INT2DDS_FIELD_STRING"),
        ResolvedType::WString { .. } => Some("INT2DDS_FIELD_WSTRING"),
        _ => None,
    }
}

fn rust_type_quote_str(ty: &ResolvedType) -> String {
    match ty {
        ResolvedType::Bool => "bool".to_string(),
        ResolvedType::U8 | ResolvedType::UInt8 => "u8".to_string(),
        ResolvedType::I8 => "i8".to_string(),
        ResolvedType::I16 => "i16".to_string(),
        ResolvedType::U16 => "u16".to_string(),
        ResolvedType::I32 => "i32".to_string(),
        ResolvedType::U32 => "u32".to_string(),
        ResolvedType::I64 => "i64".to_string(),
        ResolvedType::U64 => "u64".to_string(),
        ResolvedType::F32 => "f32".to_string(),
        ResolvedType::F64 => "f64".to_string(),
        ResolvedType::F128 => "Float128".to_string(),
        ResolvedType::Char => "char".to_string(),
        ResolvedType::WChar => "WChar".to_string(),
        ResolvedType::String { .. } => "String".to_string(),
        ResolvedType::WString { .. } => "WString".to_string(),
        ResolvedType::Sequence { element, .. } => {
            format!("Vec < {} >", rust_type_quote_str(element))
        }
        ResolvedType::Array { element, size } => {
            format!("[{} ; {}]", rust_type_quote_str(element), size)
        }
        ResolvedType::Map { key, value, .. } => {
            format!("HashMap < {} , {} >", rust_type_quote_str(key), rust_type_quote_str(value))
        }
        ResolvedType::Struct(name) | ResolvedType::Enum(name) => {
            let simple = name.rsplit("::").next().unwrap_or(name);
            naming::to_pascal_case(simple)
        }
        ResolvedType::Bitmask(name) => {
            let simple = name.rsplit("::").next().unwrap_or(name);
            format!("{}Value", naming::to_pascal_case(simple))
        }
    }
}

fn type_uses_fallback_hash(ty: &ResolvedType) -> bool {
    match ty {
        ResolvedType::Enum(_)
        | ResolvedType::Bitmask(_)
        | ResolvedType::Struct(_)
        | ResolvedType::Map { .. } => true,
        ResolvedType::Sequence { element, .. } | ResolvedType::Array { element, .. } => {
            type_uses_fallback_hash(element)
        }
        _ => false,
    }
}

fn member_flags_literal(m: &ResolvedMember) -> String {
    let mut bits: Vec<&str> = Vec::new();
    if m.is_key {
        bits.push("INT2DDS_MEMBER_KEY");
    }
    if m.is_optional {
        bits.push("INT2DDS_MEMBER_OPTIONAL");
    }
    if m.must_understand {
        bits.push("INT2DDS_MEMBER_MUST_UNDERSTAND");
    }
    if m.is_external {
        bits.push("INT2DDS_MEMBER_EXTERNAL");
    }
    if bits.is_empty() {
        "0".to_string()
    } else {
        bits.join(" | ")
    }
}

/// The nested in-model struct or union a member of type `ty` would reference via a
/// content-hash builder call, if any: the same edges `try_emit_nested` follows. Enums,
/// bitmasks and bitsets are leaves.
fn nested_target_type(ty: &ResolvedType) -> Option<&str> {
    match ty {
        ResolvedType::Struct(sname) => Some(sname.as_str()),
        ResolvedType::Sequence { element, .. }
        | ResolvedType::Array { element, .. }
        | ResolvedType::Map { value: element, .. } => match element.as_ref() {
            ResolvedType::Struct(ename) => Some(ename.as_str()),
            _ => None,
        },
        _ => None,
    }
}

fn is_collection(ty: &ResolvedType) -> bool {
    matches!(
        ty,
        ResolvedType::Sequence { .. } | ResolvedType::Array { .. } | ResolvedType::Map { .. }
    )
}

/// A collection that holds another collection directly, which no single-call builder expresses.
fn holds_collection(ty: &ResolvedType) -> bool {
    match ty {
        ResolvedType::Sequence { element, .. } | ResolvedType::Array { element, .. } => {
            is_collection(element)
        }
        ResolvedType::Map { key, value, .. } => is_collection(key) || is_collection(value),
        _ => false,
    }
}

/// Statements that build one composed member type, collected while walking it.
#[derive(Default)]
struct TypeIdBuild {
    builders: Vec<String>,
    steps: Vec<String>,
    count: usize,
}

struct Gen<'a> {
    model: &'a IdlModel,
    nested: NestedCall<'a>,
    out: String,
    unsupported: Vec<String>,
}

impl<'a> Gen<'a> {
    fn new(model: &'a IdlModel, nested: NestedCall<'a>) -> Self {
        Gen { model, nested, out: String::new(), unsupported: Vec::new() }
    }

    fn finish(self) -> TypeInfoBody {
        TypeInfoBody { text: self.out, unsupported: self.unsupported }
    }

    /// Resolve a struct by qualified or leaf name across the local model and imported
    /// (`#include`d) types.
    fn find_struct(&self, name: &str) -> Option<&'a ResolvedStruct> {
        let simple = name.rsplit("::").next().unwrap_or(name);
        self.model
            .structs
            .iter()
            .chain(self.model.imported.structs.iter())
            .find(|s| s.name == simple)
    }

    fn find_union(&self, name: &str) -> Option<&'a ResolvedUnion> {
        let simple = name.rsplit("::").next().unwrap_or(name);
        self.model.unions.iter().find(|u| u.name == simple)
    }

    fn has_bitset(&self, name: &str) -> bool {
        let simple = name.rsplit("::").next().unwrap_or(name);
        self.model.bitsets.iter().any(|b| b.name == simple)
    }

    fn has_enum(&self, name: &str) -> bool {
        let simple = name.rsplit("::").next().unwrap_or(name);
        self.model.enums.iter().chain(self.model.imported.enums.iter()).any(|e| e.name == simple)
    }

    fn has_bitmask(&self, name: &str) -> bool {
        let simple = name.rsplit("::").next().unwrap_or(name);
        self.model
            .bitmasks
            .iter()
            .chain(self.model.imported.bitmasks.iter())
            .any(|b| b.name == simple)
    }

    /// Leaf name of the named type behind `ty` when a builder exists for it: a struct, union or
    /// bitset (all `ResolvedType::Struct`), an enum, or a bitmask; `None` otherwise.
    fn nested_builder_name<'t>(&self, ty: &'t ResolvedType) -> Option<&'t str> {
        let name = match ty {
            ResolvedType::Struct(name)
                if self.find_struct(name).is_some()
                    || self.find_union(name).is_some()
                    || self.has_bitset(name) =>
            {
                name
            }
            ResolvedType::Enum(name) if self.has_enum(name) => name,
            ResolvedType::Bitmask(name) if self.has_bitmask(name) => name,
            _ => return None,
        };
        Some(name.rsplit("::").next().unwrap_or(name))
    }

    /// All members including inherited ones (ancestors first), so the type_info metadata (and
    /// thus KeyHash) covers base `@key` members.
    fn collect_all_members(&self, s: &ResolvedStruct) -> Vec<ResolvedMember> {
        let mut all = Vec::new();
        if let Some(base_name) = &s.base_type {
            if let Some(base) = self.find_struct(base_name) {
                all.extend(self.collect_all_members(base));
            }
        }
        all.extend(s.members.clone());
        all
    }

    /// The member types the content-hash walk follows out of the struct or union `name`.
    fn nested_member_types(&self, name: &str) -> Vec<ResolvedType> {
        if let Some(s) = self.find_struct(name) {
            self.collect_all_members(s).into_iter().map(|m| m.resolved_type).collect()
        } else if let Some(u) = self.find_union(name) {
            u.cases
                .iter()
                .map(|c| c.member.resolved_type.clone())
                .chain(u.default_case.iter().map(|d| d.resolved_type.clone()))
                .collect()
        } else {
            Vec::new()
        }
    }

    /// True when the content-hash nested edges out of `from` can reach `target` (including
    /// `from == target`). Carries its own `visited` set so this walk cannot itself loop forever
    /// on the very cyclic input it guards against.
    fn nested_reaches(
        &self,
        from: &str,
        target: &str,
        visited: &mut std::collections::HashSet<String>,
    ) -> bool {
        let from_simple = from.rsplit("::").next().unwrap_or(from);
        let target_simple = target.rsplit("::").next().unwrap_or(target);
        if from_simple == target_simple {
            return true;
        }
        if !visited.insert(from_simple.to_string()) {
            return false;
        }
        for ty in self.nested_member_types(from_simple) {
            if let Some(next) = nested_target_type(&ty) {
                if self.nested_reaches(next, target_simple, visited) {
                    return true;
                }
            }
        }
        false
    }

    /// Adds `m` by content hash when it is, or holds, a named type with a builder, so the runtime
    /// resolves the full definition and its @key members (an `@external` struct included, with
    /// its flag). Returns false to leave `m` to the name-hash and scalar paths.
    fn try_emit_nested(&mut self, m: &ResolvedMember, flags: &str, owner: &str) -> bool {
        let name = &m.name;
        let var = format!("_nti_{}", name);
        let (nested_ty, add_stmt) = match &m.resolved_type {
            ResolvedType::Sequence { element, bound } => match self.nested_builder_name(element) {
                Some(_) => (
                    element.as_ref(),
                    format!(
                        "int2dds_type_info_add_sequence_of_nested_field(ti, \"{}\", {}, {}, {});",
                        name,
                        var,
                        bound.unwrap_or(0),
                        flags
                    ),
                ),
                None => return false,
            },
            ResolvedType::Array { element, size } => match self.nested_builder_name(element) {
                Some(_) => (
                    element.as_ref(),
                    format!(
                        "int2dds_type_info_add_array_of_nested_field(ti, \"{}\", {}, {}, {});",
                        name, var, size, flags
                    ),
                ),
                None => return false,
            },
            ResolvedType::Map { key, value, bound } => {
                let Some(key_const) = field_constant(key) else {
                    return false;
                };
                match self.nested_builder_name(value) {
                    Some(_) => (
                        value.as_ref(),
                        format!(
                            "int2dds_type_info_add_map_of_nested_field(ti, \"{}\", {}, {}, {}, {}, {});",
                            name,
                            key_const,
                            super::scalar_string_bound(key),
                            var,
                            bound.unwrap_or(0),
                            flags
                        ),
                    ),
                    None => return false,
                }
            }
            other => match self.nested_builder_name(other) {
                Some(_) => (
                    other,
                    format!(
                        "int2dds_type_info_add_nested_field(ti, \"{}\", {}, {});",
                        name, var, flags
                    ),
                ),
                None => return false,
            },
        };
        // Cycle guard: building the nested type info inside the owner's builder must not close a
        // call-graph cycle (self- or mutual recursion), or the generated code recurses forever.
        // Fall back to the name-hash path for the cyclic edge.
        let nested_name = self.nested_builder_name(nested_ty).unwrap_or_default().to_string();
        let mut visited = std::collections::HashSet::new();
        if self.nested_reaches(&nested_name, owner, &mut visited) {
            return false;
        }
        self.out.push_str("    {\n");
        self.out.push_str(&format!(
            "        Int2DdsTypeInfo *{} = {};\n",
            var,
            (self.nested)(nested_ty)
        ));
        self.out.push_str(&format!("        {}\n", add_stmt));
        self.out.push_str(&format!("        int2dds_type_info_destroy({});\n", var));
        self.out.push_str("    }\n");
        true
    }

    /// Builds the member type out of composed type ids, innermost first. Only the outermost
    /// collection takes the member's bound, and strings inside a collection stay unbounded,
    /// because the Rust core advertises those inner levels without one.
    fn emit_type_id_field(&mut self, m: &ResolvedMember, flags: &str, owner: &str) {
        let mut build = TypeIdBuild::default();
        let root = self.type_id_steps(&m.resolved_type, true, &m.name, owner, &mut build);
        self.out.push_str("    {\n");
        for b in &build.builders {
            self.out.push_str(&format!("        {}\n", b));
        }
        let vars: Vec<String> =
            (0..build.count).map(|i| format!("*_tid_{}_{}", m.name, i)).collect();
        self.out.push_str(&format!("        Int2DdsTypeId {};\n", vars.join(", ")));
        for step in &build.steps {
            self.out.push_str(&format!("        {}\n", step));
        }
        self.out.push_str(&format!(
            "        int2dds_type_info_add_type_id_field(ti, \"{}\", {}, {});\n",
            m.name, root, flags
        ));
        self.out.push_str(&format!("        int2dds_type_id_destroy({});\n", root));
        for i in 0..build.builders.len() {
            self.out
                .push_str(&format!("        int2dds_type_info_destroy(_nti_{}_{});\n", m.name, i));
        }
        self.out.push_str("    }\n");
    }

    /// Appends the calls that create the type id of `ty` and returns the variable holding it.
    fn type_id_steps(
        &self,
        ty: &ResolvedType,
        outermost: bool,
        member: &str,
        owner: &str,
        build: &mut TypeIdBuild,
    ) -> String {
        let bound = |b: &Option<u32>| if outermost { b.unwrap_or(0) } else { 0 };
        let step = match ty {
            ResolvedType::Sequence { element, bound: b } => {
                let inner = self.type_id_steps(element, false, member, owner, build);
                format!("int2dds_type_id_create_sequence({}, {}, &{{}});", inner, bound(b))
            }
            ResolvedType::Array { element, size } => {
                let inner = self.type_id_steps(element, false, member, owner, build);
                format!("int2dds_type_id_create_array({}, {}, &{{}});", inner, size)
            }
            ResolvedType::Map { key, value, bound: b } => {
                let k = self.type_id_steps(key, false, member, owner, build);
                let v = self.type_id_steps(value, false, member, owner, build);
                format!("int2dds_type_id_create_map({}, {}, {}, &{{}});", k, v, bound(b))
            }
            leaf => match (field_constant(leaf), self.nested_builder_name(leaf)) {
                (Some(kind), _) => format!("int2dds_type_id_create_primitive({}, 0, &{{}});", kind),
                (None, Some(nested))
                    if !self.nested_reaches(
                        nested,
                        owner,
                        &mut std::collections::HashSet::new(),
                    ) =>
                {
                    let var = format!("_nti_{}_{}", member, build.builders.len());
                    build.builders.push(format!(
                        "Int2DdsTypeInfo *{} = {};",
                        var,
                        (self.nested)(leaf)
                    ));
                    format!("int2dds_type_id_create_nested({}, &{{}});", var)
                }
                _ => format!(
                    "int2dds_type_id_create_named(\"{}\", &{{}});",
                    rust_type_quote_str(leaf)
                ),
            },
        };
        let var = format!("_tid_{}_{}", member, build.count);
        build.count += 1;
        build.steps.push(step.replace("{}", &var));
        var
    }

    /// Emit the builder call for member `m` of `owner` with an explicit `INT2DDS_MEMBER_*` flags
    /// literal: nested named types by content hash, scalar maps by their key/value kinds, then
    /// the name-hash and scalar fallbacks. A member none of these can express is recorded.
    fn emit_field(&mut self, m: &ResolvedMember, flags: &str, owner: &str) {
        let name = &m.name;
        let ty = &m.resolved_type;

        if holds_collection(ty) {
            self.emit_type_id_field(m, flags, owner);
            return;
        }
        if self.try_emit_nested(m, flags, owner) {
            return;
        }

        if let ResolvedType::Map { key, value, bound } = ty {
            if let (Some(key_const), Some(value_const)) =
                (field_constant(key), field_constant(value))
            {
                self.out.push_str(&format!(
                    "    int2dds_type_info_add_map_field(ti, \"{}\", {}, {}, {}, {}, {}, {});\n",
                    name,
                    key_const,
                    super::scalar_string_bound(key),
                    value_const,
                    super::scalar_string_bound(value),
                    bound.unwrap_or(0),
                    flags
                ));
                return;
            }
        }

        match ty {
            ResolvedType::Sequence { element, bound }
                if matches!(
                    element.as_ref(),
                    ResolvedType::Struct(_) | ResolvedType::Enum(_) | ResolvedType::Bitmask(_)
                ) =>
            {
                self.out.push_str(&format!(
                    "    int2dds_type_info_add_sequence_of_named_field(ti, \"{}\", \"{}\", {}, {});\n",
                    name,
                    rust_type_quote_str(element),
                    bound.unwrap_or(0),
                    flags
                ));
                return;
            }
            ResolvedType::Array { element, size }
                if matches!(
                    element.as_ref(),
                    ResolvedType::Struct(_) | ResolvedType::Enum(_) | ResolvedType::Bitmask(_)
                ) =>
            {
                self.out.push_str(&format!(
                    "    int2dds_type_info_add_array_of_named_field(ti, \"{}\", \"{}\", {}, {});\n",
                    name,
                    rust_type_quote_str(element),
                    size,
                    flags
                ));
                return;
            }
            _ => {}
        }

        if type_uses_fallback_hash(ty) {
            self.out.push_str(&format!(
                "    int2dds_type_info_add_named_type_field(ti, \"{}\", \"{}\", {});\n",
                name,
                rust_type_quote_str(ty),
                flags
            ));
            return;
        }

        match ty {
            ResolvedType::Sequence { element, bound } => match field_constant(element) {
                Some(elem_const) => self.out.push_str(&format!(
                    "    int2dds_type_info_add_sequence_field(ti, \"{}\", {}, {}, {});\n",
                    name,
                    elem_const,
                    bound.unwrap_or(0),
                    flags
                )),
                None => self.unsupported.push(name.clone()),
            },
            ResolvedType::Array { element, size } => match field_constant(element) {
                Some(elem_const) => self.out.push_str(&format!(
                    "    int2dds_type_info_add_array_field(ti, \"{}\", {}, {}, {});\n",
                    name, elem_const, size, flags
                )),
                None => self.unsupported.push(name.clone()),
            },
            ResolvedType::String { bound } => self.out.push_str(&format!(
                "    int2dds_type_info_add_string_field(ti, \"{}\", {}, {});\n",
                name,
                bound.unwrap_or(0),
                flags
            )),
            ResolvedType::WString { bound } => self.out.push_str(&format!(
                "    int2dds_type_info_add_wstring_field(ti, \"{}\", {}, {});\n",
                name,
                bound.unwrap_or(0),
                flags
            )),
            _ => match field_constant(ty) {
                Some(field_const) => self.out.push_str(&format!(
                    "    int2dds_type_info_add_field(ti, \"{}\", {}, {});\n",
                    name, field_const, flags
                )),
                None => self.unsupported.push(name.clone()),
            },
        }
    }
}
