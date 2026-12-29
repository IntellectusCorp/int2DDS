//! Regression tests for the C++ backend: generated headers are compiled with the host C++
//! compiler and their bytes are checked against the Rust core. Tests that need a compiler skip
//! with a message when none is found.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

#[allow(unused_imports)]
use int2dds::serialize::cdr::*;
use int2dds::serialize::xcdr::ExtensibilityKind;
#[allow(unused_imports)]
use int2dds::serialize::DeserializerReader;
use int2dds::serialize::WChar;
use int2dds::topic::type_support::{SerializationFormat, TypeSupport};
use int2dds::DdsType;
use int2dds_idl::{codegen, parser, preprocess, resolver};

const WIRE_IDL: &str = r#"
module wire {
    enum Color { RED, GREEN, @value(7) BLUE };
    @extensibility(FINAL) struct Pair { long a; long b; };
    @extensibility(APPENDABLE) struct Plain {
        @key long id;
        boolean b; octet o; int8 i8v; uint8 u8v; char c;
        short s; unsigned short us; unsigned long ul; long long ll; unsigned long long ull;
        float f; double d;
        string str; string<8> bstr;
        Color color; Pair pair;
        sequence<float> fseq; sequence<boolean> bseq; sequence<octet, 4> oseq;
        sequence<string> sseq; sequence<Color> cseq; sequence<Pair> pseq;
        long arr[3]; boolean barr[2]; string sarr[2]; Pair parr[2];
        map<string, long> m1; map<long, Pair> m2;
    };
    @extensibility(MUTABLE) struct Inner { @id(10) long x; string y; };
    @extensibility(MUTABLE) struct Mut {
        @key long id; @must_understand string name;
        sequence<long> seq; sequence<double> dseq; sequence<short> sseq; sequence<string> names;
        Inner inner; Pair pair; Color c; boolean flag; octet o; short sh; double d;
        long arr[2]; string<8> abc; map<long, long> m;
    };
    @extensibility(FINAL) struct Strs { sequence<string> v; };
    @extensibility(FINAL) struct E1 { Color c; };
    @extensibility(FINAL) struct B8 { string<8> s; };
    @extensibility(MUTABLE) struct Small { long a; string b; };
    @extensibility(MUTABLE) struct SmallKeyed { long a; @key string b; };
    struct WTail { wstring s; };
};
"#;

const HARNESS: &str = r#"
#define INT2DDS_CDR_IMPLEMENTATION
#include "wire.hpp"
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <new>
#include <sstream>
#include <string>
using namespace wire;

// Records the largest single allocation so that a test can tell a rejected sample that was
// refused up front from one that was refused only after a large allocation.
static size_t g_largest_alloc = 0;
void* operator new(size_t n) {
    if (n > g_largest_alloc) g_largest_alloc = n;
    void* p = std::malloc(n ? n : 1);
    if (!p) throw std::bad_alloc();
    return p;
}
void operator delete(void* p) noexcept { std::free(p); }
void operator delete(void* p, size_t) noexcept { std::free(p); }

static std::string hex(const std::vector<uint8_t>& b) {
    std::string s; char t[4];
    for (size_t i = 0; i < b.size(); ++i) { snprintf(t, sizeof t, i ? " %02x" : "%02x", b[i]); s += t; }
    return s;
}
static std::vector<uint8_t> unhex(const std::string& text) {
    std::vector<uint8_t> v; std::istringstream in(text); std::string h;
    while (in >> h) v.push_back(static_cast<uint8_t>(std::strtoul(h.c_str(), nullptr, 16)));
    return v;
}
static Pair pair(int32_t a, int32_t b) { Pair p; p.a(a); p.b(b); return p; }
static Plain plain(int n) {
    Plain v; v.id(42); v.b(true); v.o(0xAB); v.i8v(-5); v.u8v(200); v.c('Z'); v.s(-1234); v.us(65000);
    v.ul(4000000000u); v.ll(-9000000000LL); v.ull(18000000000000000000ULL); v.f(1.5f); v.d(-2.25);
    v.str("hello"); v.bstr("12345678"); v.color(Color::BLUE); v.pair(pair(1, 2));
    for (int i = 0; i < n; ++i) {
        v.fseq().push_back(i + 0.5f); v.bseq().push_back(i % 2 == 0); v.sseq().push_back("s" + std::to_string(i));
        v.cseq().push_back(i % 2 ? Color::RED : Color::BLUE); v.pseq().push_back(pair(i, -i));
        if (i < 4) v.oseq().push_back(static_cast<uint8_t>(i));
    }
    v.arr({{1, 2, 3}}); v.barr({{true, false}}); v.sarr({{"x", "yy"}}); v.parr({{pair(5, 6), pair(5, 6)}});
    if (n > 0) { v.m1()["k"] = 5; v.m2()[3] = pair(9, 8); }
    return v;
}
static Mut mutv(int n) {
    Mut v; v.id(42); v.name("nm");
    for (int i = 0; i < n; ++i) {
        v.seq().push_back(i + 1); v.dseq().push_back(i + 0.5); v.sseq().push_back(static_cast<int16_t>(i));
        v.names().push_back("n" + std::to_string(i));
    }
    v.inner().x(3); v.inner().y("in"); v.pair(pair(1, 2)); v.c(Color::GREEN); v.flag(true); v.o(9); v.sh(-2);
    v.d(1.25); v.arr({{5, 6}}); v.abc("abc");
    if (n > 0) v.m()[1] = 10;
    return v;
}
template <class T> static std::vector<uint8_t> enc(const T& v, bool xcdr2) {
    std::vector<uint8_t> out;
    if (!serialize_cdr(v, out, xcdr2)) out.clear();
    return out;
}
template <class T> static bool rejects(const std::vector<uint8_t>& b) {
    T v; return !deserialize_cdr(b.data(), b.size(), v);
}
template <class T> static void truncations(const char* name, const std::vector<uint8_t>& b) {
    int accepted = 0;
    for (size_t n = 0; n < b.size(); ++n) { T v; accepted += deserialize_cdr(b.data(), n, v) ? 1 : 0; }
    printf("%s %s\n", name, accepted ? "accepted" : "rejected");
}
template <class T> static const char* roundtrip(const std::vector<uint8_t>& b, bool xcdr2) {
    T v; if (!deserialize_cdr(b.data(), b.size(), v)) return "undecodable";
    return enc(v, xcdr2) == b ? "ok" : "changed";
}

int main(int argc, char** argv) {
    std::string mode = argc > 1 ? argv[1] : "emit";
    if (mode == "emit") {
        for (int n = 0; n <= 2; ++n)
            for (int x = 1; x <= 2; ++x) {
                printf("Plain n%d xcdr%d %s\n", n, x, hex(enc(plain(n), x == 2)).c_str());
                printf("Mut n%d xcdr%d %s\n", n, x, hex(enc(mutv(n), x == 2)).c_str());
            }
    } else if (mode == "decode") {
        std::ifstream in(argv[2]); std::string type, tag, xcdr, rest;
        while (in >> type >> tag >> xcdr && std::getline(in, rest)) {
            bool x2 = xcdr == "xcdr2"; auto b = unhex(rest);
            const char* r = type == "Plain" ? roundtrip<Plain>(b, x2) : roundtrip<Mut>(b, x2);
            printf("%s %s %s %s\n", type.c_str(), tag.c_str(), xcdr.c_str(), r);
        }
    } else if (mode == "hostile") {
        // Plain under XCDR1 is left out: cut after a member, it reads as an older version.
        truncations<Plain>("plain_xcdr2_truncated", enc(plain(2), true));
        truncations<Mut>("mut_xcdr1_truncated", enc(mutv(2), false));
        truncations<Mut>("mut_xcdr2_truncated", enc(mutv(2), true));
        std::vector<uint8_t> huge(4 + 4 + (1u << 20), 0); huge[1] = 0x01; huge[4 + 2] = 0x10;
        g_largest_alloc = 0;
        bool refused = rejects<Strs>(huge);
        printf("huge_count %s\n", refused && g_largest_alloc < (2u << 20) ? "rejected" : "accepted");
        g_largest_alloc = 0;
        refused = rejects<WTail>(unhex("00 01 00 00 fe ff ff 7f 61 00 62 00"));
        printf("huge_wstring %s\n", refused && g_largest_alloc < (1u << 20) ? "rejected" : "accepted");
        printf("unknown_enum %s\n", rejects<E1>(unhex("00 01 00 00 05 00 00 00")) ? "rejected" : "accepted");
        printf("string_over_bound %s\n", rejects<B8>(unhex("00 01 00 00 0a 00 00 00 31 32 33 34 35 36 37 38 39 00")) ? "rejected" : "accepted");
        printf("mutable_key_missing %s\n", rejects<SmallKeyed>(unhex("00 0b 00 00 08 00 00 00 00 00 00 20 01 00 00 00")) ? "rejected" : "accepted");
        printf("mutable_member_overrun %s\n", rejects<Small>(unhex("00 0b 00 00 16 00 00 00 00 00 00 10 01 00 00 00 01 00 00 40 06 00 00 00 02 00 00 00 62 00")) ? "rejected" : "accepted");
        B8 over; over.s("123456789");
        printf("serialize_over_bound %s\n", enc(over, false).empty() ? "rejected" : "accepted");
    }
    return 0;
}
"#;

// Rust mirrors of the IDL above; the Rust core is the byte reference.
#[derive(DdsType)]
#[dds_type(type_name = "wire::Color")]
#[repr(i32)]
pub enum Color {
    Red = 0,
    Green = 1,
    Blue = 7,
}

#[derive(DdsType)]
#[dds_type(type_name = "wire::Pair", extensibility = "Final")]
pub struct Pair {
    pub a: i32,
    pub b: i32,
}

#[derive(DdsType)]
#[dds_type(type_name = "wire::Plain")]
pub struct Plain {
    #[dds(key)]
    pub id: i32,
    pub b: bool,
    pub o: u8,
    pub i8v: i8,
    #[dds(uint8)]
    pub u8v: u8,
    #[dds(char)]
    pub c: u8,
    pub s: i16,
    pub us: u16,
    pub ul: u32,
    pub ll: i64,
    pub ull: u64,
    pub f: f32,
    pub d: f64,
    pub str: String,
    #[dds(bound = 8)]
    pub bstr: String,
    pub color: Color,
    pub pair: Pair,
    pub fseq: Vec<f32>,
    pub bseq: Vec<bool>,
    #[dds(bound = 4)]
    pub oseq: Vec<u8>,
    pub sseq: Vec<String>,
    pub cseq: Vec<Color>,
    pub pseq: Vec<Pair>,
    pub arr: [i32; 3],
    pub barr: [bool; 2],
    pub sarr: [String; 2],
    pub parr: [Pair; 2],
    pub m1: HashMap<String, i32>,
    pub m2: HashMap<i32, Pair>,
}

#[derive(DdsType)]
#[dds_type(type_name = "wire::Inner", extensibility = "Mutable")]
pub struct Inner {
    #[dds(id = 10)]
    pub x: i32,
    pub y: String,
}

#[derive(DdsType)]
#[dds_type(type_name = "wire::Mut", extensibility = "Mutable")]
pub struct Mut {
    #[dds(key)]
    pub id: i32,
    #[dds(must_understand)]
    pub name: String,
    pub seq: Vec<i32>,
    pub dseq: Vec<f64>,
    pub sseq: Vec<i16>,
    pub names: Vec<String>,
    pub inner: Inner,
    pub pair: Pair,
    pub c: Color,
    pub flag: bool,
    pub o: u8,
    pub sh: i16,
    pub d: f64,
    pub arr: [i32; 2],
    #[dds(bound = 8)]
    pub abc: String,
    pub m: HashMap<i32, i32>,
}

fn plain(n: usize) -> Plain {
    let mut m1 = HashMap::new();
    let mut m2 = HashMap::new();
    if n > 0 {
        m1.insert("k".to_string(), 5);
        m2.insert(3, Pair { a: 9, b: 8 });
    }
    Plain {
        id: 42,
        b: true,
        o: 0xAB,
        i8v: -5,
        u8v: 200,
        c: b'Z',
        s: -1234,
        us: 65000,
        ul: 4_000_000_000,
        ll: -9_000_000_000,
        ull: 18_000_000_000_000_000_000,
        f: 1.5,
        d: -2.25,
        str: "hello".into(),
        bstr: "12345678".into(),
        color: Color::Blue,
        pair: Pair { a: 1, b: 2 },
        fseq: (0..n).map(|i| i as f32 + 0.5).collect(),
        bseq: (0..n).map(|i| i % 2 == 0).collect(),
        oseq: (0..n.min(4)).map(|i| i as u8).collect(),
        sseq: (0..n).map(|i| format!("s{}", i)).collect(),
        cseq: (0..n).map(|i| if i % 2 == 1 { Color::Red } else { Color::Blue }).collect(),
        pseq: (0..n as i32).map(|i| Pair { a: i, b: -i }).collect(),
        arr: [1, 2, 3],
        barr: [true, false],
        sarr: ["x".into(), "yy".into()],
        parr: [Pair { a: 5, b: 6 }, Pair { a: 5, b: 6 }],
        m1,
        m2,
    }
}

fn mutv(n: usize) -> Mut {
    let mut m = HashMap::new();
    if n > 0 {
        m.insert(1, 10);
    }
    Mut {
        id: 42,
        name: "nm".into(),
        seq: (1..=n as i32).collect(),
        dseq: (0..n).map(|i| i as f64 + 0.5).collect(),
        sseq: (0..n as i16).collect(),
        names: (0..n).map(|i| format!("n{}", i)).collect(),
        inner: Inner { x: 3, y: "in".into() },
        pair: Pair { a: 1, b: 2 },
        c: Color::Green,
        flag: true,
        o: 9,
        sh: -2,
        d: 1.25,
        arr: [5, 6],
        abc: "abc".into(),
        m,
    }
}

fn rust_bytes<T: DdsType>(v: &T, xcdr2: bool) -> Vec<u8> {
    let format = if xcdr2 {
        let ext = T::TypeSupport::default().get_extensibility_kind();
        let use_delimiters =
            matches!(ext, ExtensibilityKind::Appendable | ExtensibilityKind::Mutable);
        SerializationFormat::Xcdr { extensibility_kind: ext, use_delimiters }
    } else {
        SerializationFormat::Cdr
    };
    T::TypeSupport::default().serialize(v as &dyn std::any::Any, Some(&format)).unwrap().to_vec()
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{:02x}", x)).collect::<Vec<_>>().join(" ")
}

/// The same lines the harness prints in "emit" mode, computed by the Rust core.
fn rust_lines() -> Vec<String> {
    let mut lines = Vec::new();
    for n in 0..=2 {
        for xcdr2 in [false, true] {
            let x = if xcdr2 { 2 } else { 1 };
            lines.push(format!("Plain n{} xcdr{} {}", n, x, hex(&rust_bytes(&plain(n), xcdr2))));
            lines.push(format!("Mut n{} xcdr{} {}", n, x, hex(&rust_bytes(&mutv(n), xcdr2))));
        }
    }
    lines
}

fn generate(idl: &str) -> Result<String, String> {
    let defs = parser::parse_idl(idl).map_err(|e| e.to_string())?;
    let model = resolver::resolve(defs).map_err(|e| e.message)?;
    codegen::cpp::generate(&model, "wire.idl")
}

/// `idl` with every struct mapped to a class with accessors, which the harnesses below use.
fn with_accessors(idl: &str) -> String {
    idl.replace(
        "struct ",
        "@cpp_mapping(struct_mapping=CLASS_WITH_PUBLIC_ACCESSORS_AND_MODIFIERS) struct ",
    )
}

fn find_cxx() -> Option<String> {
    let candidates =
        std::env::var("CXX").into_iter().chain(["c++", "g++", "clang++"].map(String::from));
    candidates
        .into_iter()
        .find(|c| Command::new(c).arg("--version").output().is_ok_and(|o| o.status.success()))
}

fn ffi_include() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../ffi/include")
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("int2dds_idl_cpp_{}_{}", tag, std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn compile(
    cxx: &str,
    dir: &Path,
    source: &str,
    output: Option<&str>,
    extra: &[&str],
) -> Result<(), String> {
    let mut cmd = Command::new(cxx);
    cmd.args(["-Wall", "-Wextra", "-Werror", "-pedantic"])
        .args(extra)
        .arg("-I")
        .arg(dir)
        .arg("-I")
        .arg(ffi_include())
        .arg(dir.join(source));
    match output {
        Some(out) => cmd.arg("-o").arg(dir.join(out)),
        None => cmd.arg("-fsyntax-only"),
    };
    let result = cmd.output().map_err(|e| e.to_string())?;
    if result.status.success() {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&result.stderr).into_owned())
    }
}

/// Generates and builds the harness, returning its directory guard and executable path.
fn build_harness(cxx: &str, tag: &str) -> (TempDir, PathBuf) {
    let dir = TempDir::new(tag);
    fs::write(
        dir.0.join("wire.hpp"),
        generate(&with_accessors(WIRE_IDL)).expect("generate wire.hpp"),
    )
    .unwrap();
    fs::write(dir.0.join("harness.cpp"), HARNESS).unwrap();
    compile(cxx, &dir.0, "harness.cpp", Some("harness"), &["-std=c++11"]).expect("harness builds");
    let exe = dir.0.join("harness");
    (dir, exe)
}

fn run(exe: &Path, args: &[&str]) -> String {
    let out = Command::new(exe).args(args).output().expect("run harness");
    assert!(out.status.success(), "harness failed: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn corpus_headers_compile() {
    let Some(cxx) = find_cxx() else {
        eprintln!("skipped: no C++ compiler found");
        return;
    };
    let dir = TempDir::new("corpus");
    let input = Path::new(env!("CARGO_MANIFEST_DIR")).join("input");
    let mut files: Vec<PathBuf> = fs::read_dir(&input)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "idl"))
        .collect();
    files.push(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/sensor_data.idl"));
    files.sort();
    let mut variants: Vec<Vec<&str>> = Vec::new();
    for std in ["-std=c++11", "-std=c++14", "-std=c++17", "-std=c++20"] {
        variants.push(vec![std]);
        variants.push(vec![std, "-fno-exceptions", "-fno-rtti"]);
    }
    for file in &files {
        let src = fs::read_to_string(file).unwrap();
        let name = file.file_stem().unwrap().to_string_lossy().to_string();
        let header = generate(&src).unwrap_or_else(|e| panic!("{}: {}", name, e));
        fs::write(dir.0.join(format!("{}.hpp", name)), header).unwrap();
        let tu = format!("{}.cpp", name);
        fs::write(dir.0.join(&tu), format!("#include \"{}.hpp\"\n", name)).unwrap();
        for flags in &variants {
            if let Err(e) = compile(&cxx, &dir.0, &tu, None, flags) {
                panic!("{} with {:?} failed:\n{}", name, flags, e);
            }
        }
    }
}

#[test]
fn wire_bytes_match_rust_core() {
    let Some(cxx) = find_cxx() else {
        eprintln!("skipped: no C++ compiler found");
        return;
    };
    let (_dir, exe) = build_harness(&cxx, "bytes");
    let cpp: Vec<String> = run(&exe, &[]).lines().map(str::to_string).collect();
    let rust = rust_lines();
    assert_eq!(cpp.len(), rust.len());
    for (c, r) in cpp.iter().zip(&rust) {
        assert_eq!(c, r, "C++ bytes differ from the Rust core");
    }
}

#[test]
fn cpp_decodes_rust_samples() {
    let Some(cxx) = find_cxx() else {
        eprintln!("skipped: no C++ compiler found");
        return;
    };
    let (dir, exe) = build_harness(&cxx, "decode");
    let input = dir.0.join("rust_samples.txt");
    fs::write(&input, rust_lines().join("\n") + "\n").unwrap();
    let report = run(&exe, &["decode", input.to_str().unwrap()]);
    assert_eq!(report.lines().count(), 12);
    for line in report.lines() {
        assert!(line.ends_with(" ok"), "Rust sample not round-tripped by C++: {}", line);
    }
}

#[test]
fn malformed_input_is_rejected() {
    let Some(cxx) = find_cxx() else {
        eprintln!("skipped: no C++ compiler found");
        return;
    };
    let (_dir, exe) = build_harness(&cxx, "hostile");
    let report = run(&exe, &["hostile"]);
    assert_eq!(report.lines().count(), 10);
    for line in report.lines() {
        assert!(line.ends_with(" rejected"), "malformed input accepted: {}", line);
    }
}

#[test]
fn generator_rejects_unsupported() {
    let cases = [
        (
            "@extensibility(MUTABLE) struct S { @key long a; @id(2) long b; long c; long d; };",
            "share member id",
        ),
        (
            "@extensibility(MUTABLE) struct B { long x; }; @extensibility(MUTABLE) struct S : B { long y; };",
            "MUTABLE struct with a base type",
        ),
        ("@extensibility(MUTABLE) union U switch (long) { case 1: long a; };", "union 'U': MUTABLE"),
        ("union U switch (long) { case 1: long m_d; };", "collides with the class or its discriminator state"),
        ("struct S { @key @optional long x; };", "a key member cannot be @optional"),
        ("struct S { @external long x; };", "@external"),
        ("struct Speed { long Speed; };", "same C++ name as its class"),
        (
            "@cpp_mapping(struct_mapping=CLASS_WITH_PUBLIC_ACCESSORS_AND_MODIFIERS) struct S { long x; long m_x; };",
            "members 'x' and 'm_x' both use the C++ name 'm_x'",
        ),
        (
            "struct S { long new; long _new; };",
            "members 'new' and '_new' both use the C++ name '_new'",
        ),
        ("struct new { long a; }; struct _new { long b; };", "both become the C++ name '_new'"),
        ("struct serialize { long a; };", "reserved by the generated C++ code"),
        ("const long SIZE_MAX = 3;", "reserved by the generated C++ code"),
        ("struct size_t { long a; };", "reserved by the generated C++ code"),
        ("module std { struct S { long a; }; };", "module 'std'"),
        ("module a { module int2dds { struct S { long a; }; }; };", "module 'int2dds'"),
    ];
    for (idl, expected) in cases {
        let err = generate(idl).expect_err(idl);
        assert!(err.contains(expected), "{} -> {}", idl, err);
    }
}

#[test]
fn included_idl_headers_are_included() {
    let dir = TempDir::new("include");
    fs::write(
        dir.0.join("common.idl"),
        "module geo { enum Frame { WORLD, @value(5) BODY }; struct Point { double x; double y; }; };\n",
    )
    .unwrap();
    let robot = dir.0.join("robot.idl");
    fs::write(
        &robot,
        "#include \"common.idl\"\nmodule robot { struct Pose { @key long id; geo::Point pos; geo::Frame frame; \
         sequence<geo::Point> path; }; };\n",
    )
    .unwrap();

    // Each IDL file is generated on its own, with its #included types resolved but not emitted.
    let header_of = |file: &Path| {
        let (all_src, missing) = preprocess::load_with_includes(file, &[]).unwrap();
        assert!(missing.is_empty(), "unresolved includes: {:?}", missing);
        let all = parser::parse_idl(&all_src).unwrap();
        let root = parser::parse_idl(&fs::read_to_string(file).unwrap()).unwrap();
        let mut model = resolver::resolve_scoped(&root, all).unwrap();
        for name in ["geo::Point", "Point", "geo::Frame", "Frame"] {
            model.imported.modules.insert(name.to_string(), "common".to_string());
        }
        codegen::cpp::generate(&model, file.file_name().unwrap().to_str().unwrap()).unwrap()
    };
    let common = header_of(&dir.0.join("common.idl"));
    let pose = header_of(&robot);
    assert!(!common.contains("#include \"common.hpp\""));
    assert_eq!(pose.matches("#include \"common.hpp\"").count(), 1, "{}", pose);
    assert!(pose.contains("::geo::Point pos{}"));

    let Some(cxx) = find_cxx() else {
        eprintln!("skipped compiling: no C++ compiler found");
        return;
    };
    fs::write(dir.0.join("common.hpp"), common).unwrap();
    fs::write(dir.0.join("robot.hpp"), pose).unwrap();
    fs::write(dir.0.join("robot.cpp"), "#include \"robot.hpp\"\n").unwrap();
    compile(&cxx, &dir.0, "robot.cpp", None, &["-std=c++11"]).expect("robot.hpp compiles");
}

#[test]
fn union_uses_included_constants_and_types() {
    let dir = TempDir::new("union_include");
    fs::write(
        dir.0.join("common.idl"),
        "const long KIND_A = 7;\nmodule geo { struct Point { double x; double y; }; };\n",
    )
    .unwrap();
    let shape = dir.0.join("shape.idl");
    fs::write(
        &shape,
        "#include \"common.idl\"\nmodule app { union Shape switch (long) { case KIND_A: long a; \
         case 2: geo::Point p; }; };\n",
    )
    .unwrap();

    let header_of = |file: &Path| {
        let (all_src, missing) = preprocess::load_with_includes(file, &[]).unwrap();
        assert!(missing.is_empty(), "unresolved includes: {:?}", missing);
        let all = parser::parse_idl(&all_src).unwrap();
        let root = parser::parse_idl(&fs::read_to_string(file).unwrap()).unwrap();
        let mut model = resolver::resolve_scoped(&root, all).unwrap();
        for name in ["geo::Point", "Point", "KIND_A"] {
            model.imported.modules.insert(name.to_string(), "common".to_string());
        }
        codegen::cpp::generate(&model, file.file_name().unwrap().to_str().unwrap())
    };
    let common = header_of(&dir.0.join("common.idl")).unwrap();
    let header = header_of(&shape).expect("label from an included constant resolves");
    assert_eq!(header.matches("#include \"common.hpp\"").count(), 1, "{}", header);
    assert!(header.contains("int2dds_type_info_add_union_label(ti, \"A\", 7);"), "{}", header);

    let Some(cxx) = find_cxx() else {
        eprintln!("skipped compiling: no C++ compiler found");
        return;
    };
    fs::write(dir.0.join("common.hpp"), common).unwrap();
    fs::write(dir.0.join("shape.hpp"), header).unwrap();
    fs::write(dir.0.join("shape.cpp"), "#include \"shape.hpp\"\n").unwrap();
    compile(&cxx, &dir.0, "shape.cpp", None, &["-std=c++11"]).expect("shape.hpp compiles");
}

#[test]
fn included_idl_keeps_its_directory() {
    let dir = TempDir::new("include_dir");
    let idl = dir.0.join("idl");
    fs::create_dir_all(idl.join("dds")).unwrap();
    fs::write(
        idl.join("dds/dds_rpc.idl"),
        "module dds { module rpc { struct Header { long seq; }; }; };\n",
    )
    .unwrap();
    fs::write(
        idl.join("robot.idl"),
        "#include \"dds/dds_rpc.idl\"\nmodule app { struct Pose { dds::rpc::Header h; }; };\n",
    )
    .unwrap();

    let out = dir.0.join("out");
    let idl_gen = |input: &str, cpp_dir: &Path| {
        let result = Command::new(env!("CARGO_BIN_EXE_int2dds-idl"))
            .arg(idl.join(input))
            .arg("--cpp")
            .arg(cpp_dir)
            .output()
            .unwrap();
        assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    };
    idl_gen("dds/dds_rpc.idl", &out.join("dds"));
    idl_gen("robot.idl", &out);
    let robot = fs::read_to_string(out.join("robot.hpp")).unwrap();
    assert!(robot.contains("#include \"dds/dds_rpc.hpp\""), "{}", robot);

    let Some(cxx) = find_cxx() else {
        eprintln!("skipped compiling: no C++ compiler found");
        return;
    };
    fs::write(out.join("robot.cpp"), "#include \"robot.hpp\"\n").unwrap();
    compile(&cxx, &out, "robot.cpp", None, &["-std=c++11"]).expect("robot.hpp compiles");
}

#[test]
fn every_idl_include_is_carried_over() {
    let dir = TempDir::new("all_includes");
    let idl = dir.0.join("idl");
    fs::create_dir_all(idl.join("dds")).unwrap();
    fs::write(idl.join("dds/dds_base_types.idl"), "const long RETCODE_OK = 0;\n").unwrap();
    fs::write(
        idl.join("common.idl"),
        "const unsigned long Echo_Hash = 0x1234;\nmodule geo { struct Point { long x; }; };\n",
    )
    .unwrap();
    fs::write(
        idl.join("result.idl"),
        "#include \"dds/dds_base_types.idl\"\n#include \"common.idl\"\n\
         union EchoResult switch (unsigned long) { case Echo_Hash: long value; \
         case RETCODE_OK: geo::Point p; };\n",
    )
    .unwrap();

    let out = dir.0.join("out");
    let idl_gen = |input: &str, cpp_dir: &Path| {
        let result = Command::new(env!("CARGO_BIN_EXE_int2dds-idl"))
            .arg(idl.join(input))
            .arg("--cpp")
            .arg(cpp_dir)
            .output()
            .unwrap();
        assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    };
    idl_gen("dds/dds_base_types.idl", &out.join("dds"));
    idl_gen("common.idl", &out);
    idl_gen("result.idl", &out);
    let result = fs::read_to_string(out.join("result.hpp")).unwrap();
    let includes: Vec<&str> = result.lines().filter(|l| l.starts_with("#include \"")).collect();
    assert_eq!(
        includes,
        [
            "#include \"int2dds-ffi.h\"",
            "#include \"int2dds_cdr.h\"",
            "#include \"dds/dds_base_types.hpp\"",
            "#include \"common.hpp\"",
        ]
    );

    let Some(cxx) = find_cxx() else {
        eprintln!("skipped compiling: no C++ compiler found");
        return;
    };
    fs::write(
        out.join("user.cpp"),
        "#include \"result.hpp\"\nstatic_assert(RETCODE_OK == 0 && Echo_Hash == 0x1234, \"\");\n",
    )
    .unwrap();
    compile(&cxx, &out, "user.cpp", None, &["-std=c++11"]).expect("user.cpp compiles");
}

#[test]
fn cpp_keywords_are_escaped() {
    let idl = r#"
module namespace {
    enum template { this, new, delete };
    const long int = 3;
    const template mode = delete;
    struct class { @key long new; string delete; template this; };
    @extensibility(MUTABLE) struct operator { long virtual; sequence<class> friend; };
};
"#;
    let header = generate(idl).unwrap();
    for escaped in [
        "namespace _namespace {",
        "enum class _template : int32_t {",
        "constexpr int32_t _int = 3;",
        "constexpr ::_namespace::_template mode = ::_namespace::_template::_delete;",
        "struct _class {",
        "int32_t _new{};",
        "std::vector<::_namespace::_class> _friend{};",
    ] {
        assert!(header.contains(escaped), "missing `{}`", escaped);
    }
    // Registered names stay as written in IDL so other bindings still match.
    assert!(header.contains("int2dds_type_info_create(\"namespace::class\""));
    assert!(header.contains(
        "int2dds_type_info_add_field(ti, \"new\", INT2DDS_FIELD_INT32, INT2DDS_MEMBER_KEY);"
    ));

    let Some(cxx) = find_cxx() else {
        eprintln!("skipped compiling: no C++ compiler found");
        return;
    };
    let dir = TempDir::new("keywords");
    fs::write(dir.0.join("kw.hpp"), header).unwrap();
    fs::write(dir.0.join("kw.cpp"), "#include \"kw.hpp\"\n").unwrap();
    for std in ["-std=c++11", "-std=c++20"] {
        compile(&cxx, &dir.0, "kw.cpp", None, &[std]).unwrap_or_else(|e| panic!("{}: {}", std, e));
    }
}

const BB_IDL: &str = r#"
module bb {
    @bit_bound(16) bitmask Flags { F0, F1, @position(9) F9 };
    bitset Bits { bitfield<3> a; bitfield<12> b; bitfield<1> c; };
    @extensibility(APPENDABLE) struct Base { @key long id; string name; };
    @extensibility(APPENDABLE) struct Derived : Base { Flags f; Bits bits; sequence<Flags> fs; };
};
"#;

const BB_HARNESS: &str = r#"
#define INT2DDS_CDR_IMPLEMENTATION
#include "bb.hpp"
#include <cstdio>
#include <cstdlib>
#include <sstream>
#include <string>
using namespace bb;
static std::string hex(const std::vector<uint8_t>& b) {
    std::string s; char t[4];
    for (size_t i = 0; i < b.size(); ++i) { snprintf(t, sizeof t, i ? " %02x" : "%02x", b[i]); s += t; }
    return s;
}
static Derived mk(int n) {
    Derived d; d.id(42); d.name("nm"); d.f(Flags::F0 | Flags::F9); d.bits().a = 5; d.bits().b = 0xABC; d.bits().c = 1;
    for (int i = 0; i < n; ++i) d.fs().push_back(i == 0 ? Flags::F1 : (Flags::F0 | Flags::F1 | Flags::F9));
    return d;
}
int main(int argc, char** argv) {
    if (argc == 1) {
        for (int n = 0; n <= 2; ++n)
            for (int x = 1; x <= 2; ++x) {
                std::vector<uint8_t> o; serialize_cdr(mk(n), o, x == 2);
                printf("Derived n%d xcdr%d %s\n", n, x, hex(o).c_str());
            }
        printf("keyed %d\n", int2dds::TopicTraits<Derived>::is_keyed() ? 1 : 0);
        return 0;
    }
    std::vector<uint8_t> in; std::istringstream is(argv[2]); std::string h;
    while (is >> h) in.push_back(static_cast<uint8_t>(std::strtoul(h.c_str(), nullptr, 16)));
    Derived d; bool ok = deserialize_cdr(in.data(), in.size(), d);
    std::vector<uint8_t> re; serialize_cdr(d, re, std::string(argv[1]) == "2");
    printf("%s\n", ok && re == in ? "ok" : "bad");
    return 0;
}
"#;

mod bb {
    #[allow(unused_imports)]
    use int2dds::serialize::cdr::*;
    use int2dds::DdsType;

    #[derive(DdsType)]
    #[dds_type(bitmask, bit_bound = 16, type_name = "bb::Flags")]
    pub enum Flags {
        #[dds(position = 0)]
        F0,
        #[dds(position = 1)]
        F1,
        #[dds(position = 9)]
        F9,
    }

    #[derive(DdsType)]
    #[dds_type(bitset, type_name = "bb::Bits")]
    pub struct Bits {
        #[dds(bitfield = 3)]
        pub a: u8,
        #[dds(bitfield = 12)]
        pub b: u16,
        #[dds(bitfield = 1)]
        pub c: u8,
    }

    #[derive(DdsType)]
    #[dds_type(type_name = "bb::Base")]
    pub struct Base {
        #[dds(key)]
        pub id: i32,
        pub name: String,
    }

    #[derive(DdsType)]
    #[dds_type(type_name = "bb::Derived")]
    pub struct Derived {
        #[dds(parent)]
        pub base: Base,
        pub f: FlagsValue,
        pub bits: Bits,
        pub fs: Vec<FlagsValue>,
    }
}

#[test]
fn bitmask_bitset_inheritance_match_rust_core() {
    let mut rust = Vec::new();
    for n in 0..=2usize {
        let d = bb::Derived {
            base: bb::Base { id: 42, name: "nm".into() },
            f: bb::FlagsValue(0x0201),
            bits: bb::Bits { a: 5, b: 0xABC, c: 1 },
            fs: (0..n).map(|i| bb::FlagsValue(if i == 0 { 0x0002 } else { 0x0203 })).collect(),
        };
        for xcdr2 in [false, true] {
            let x = if xcdr2 { 2 } else { 1 };
            rust.push(format!("Derived n{} xcdr{} {}", n, x, hex(&rust_bytes(&d, xcdr2))));
        }
    }

    let Some(cxx) = find_cxx() else {
        eprintln!("skipped: no C++ compiler found");
        return;
    };
    let dir = TempDir::new("bb");
    fs::write(dir.0.join("bb.hpp"), generate(&with_accessors(BB_IDL)).expect("generate bb.hpp"))
        .unwrap();
    fs::write(dir.0.join("bb.cpp"), BB_HARNESS).unwrap();
    compile(&cxx, &dir.0, "bb.cpp", Some("bb"), &["-std=c++11"]).expect("bb harness builds");
    let exe = dir.0.join("bb");
    let out = run(&exe, &[]);
    let mut lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.pop(), Some("keyed 1"), "an inherited @key makes the derived topic keyed");
    assert_eq!(lines, rust.iter().map(String::as_str).collect::<Vec<_>>());
    for line in &rust {
        let mut parts = line.splitn(4, ' ');
        let (_, _, xcdr, bytes) =
            (parts.next(), parts.next(), parts.next().unwrap(), parts.next().unwrap());
        let x = if xcdr == "xcdr2" { "2" } else { "1" };
        assert_eq!(run(&exe, &[x, bytes]).trim(), "ok", "C++ did not round-trip {}", line);
    }
}

const UNION_IDL: &str = r#"
module un {
    enum Kind { CIRCLE, RECT, LABEL };
    @extensibility(FINAL) struct Pair { long a; long b; };
    union Shape switch (long) {
        case 1:
        case 3: long radius;
        case 2: string name;
        case 4: sequence<long> points;
        case 5: Pair pair;
        default: double weight;
    };
    union ByKind switch (Kind) {
        case CIRCLE: double r;
        case RECT: Pair wh;
    };
    @extensibility(APPENDABLE) struct Holder { @key long id; Shape s; ByKind k; sequence<Shape> many; };
};
"#;

const WIDE_IDL: &str = r#"
module wd {
    struct Wide { wchar c; wstring s; wstring<4> b; sequence<wstring> list; sequence<wchar> cs; };
    @extensibility(MUTABLE) struct WideM { wchar c; wstring s; };
    struct Tail { wstring s; };
    struct BoundedTail { wstring<2> s; };
};
"#;

const WIDE_HARNESS: &str = r#"
#define INT2DDS_CDR_IMPLEMENTATION
#include "wd.hpp"
#include <cstdio>
#include <cstdlib>
#include <sstream>
#include <string>
using namespace wd;
static std::string hex(const std::vector<uint8_t>& b) {
    std::string s; char t[4];
    for (size_t i = 0; i < b.size(); ++i) { snprintf(t, sizeof t, i ? " %02x" : "%02x", b[i]); s += t; }
    return s;
}
static std::vector<uint8_t> unhex(const std::string& x) {
    std::vector<uint8_t> v; std::istringstream is(x); std::string h;
    while (is >> h) v.push_back(static_cast<uint8_t>(std::strtoul(h.c_str(), nullptr, 16)));
    return v;
}
static Wide wide() {
    Wide w; w.c(L'한'); w.s(L"안녕 \U0001F600"); w.b(L"abcd");
    w.list({L"x", L"가나"}); w.cs({L'a', L'é'});
    return w;
}
static WideM wide_m() { WideM w; w.c(L'한'); w.s(L"안녕"); return w; }
template <class T> static bool round_trip(const std::vector<uint8_t>& in, bool xcdr2) {
    T v; bool ok = deserialize_cdr(in.data(), in.size(), v);
    std::vector<uint8_t> re; serialize_cdr(v, re, xcdr2);
    return ok && re == in;
}
int main(int argc, char** argv) {
    std::string mode = argc > 1 ? argv[1] : "emit";
    if (mode == "emit") {
        for (int x = 1; x <= 2; ++x) {
            std::vector<uint8_t> o; serialize_cdr(wide(), o, x == 2);
            printf("wide xcdr%d %s\n", x, hex(o).c_str());
        }
        for (int x = 1; x <= 2; ++x) {
            std::vector<uint8_t> o; serialize_cdr(wide_m(), o, x == 2);
            printf("wide_m xcdr%d %s\n", x, hex(o).c_str());
        }
    } else if (mode == "decode") {
        auto in = unhex(argv[4]); bool x2 = std::string(argv[3]) == "2";
        bool ok = std::string(argv[2]) == "wide" ? round_trip<Wide>(in, x2) : round_trip<WideM>(in, x2);
        printf("%s\n", ok ? "ok" : "bad");
    } else if (mode == "rules") {
        Wide w = wide(); w.b(L"abcde"); std::vector<uint8_t> o;
        printf("bound_on_write %s\n", serialize_cdr(w, o, false) ? "bad" : "ok");
        // XCDR1 layout of a Tail: header(4) | length(4) at 4 | code units at 8, nothing after them.
        Tail t; t.s(L"abc"); std::vector<uint8_t> to; serialize_cdr(t, to, false);
        Tail back;
        std::vector<uint8_t> odd = to; odd[4] = 5;
        printf("odd_length %s\n", deserialize_cdr(odd.data(), odd.size(), back) ? "bad" : "ok");
        BoundedTail bt;
        printf("bound_on_read %s\n", deserialize_cdr(to.data(), to.size(), bt) ? "bad" : "ok");
        t.s(L"ab"); to.clear(); serialize_cdr(t, to, false);
        printf("within_bound %s\n", deserialize_cdr(to.data(), to.size(), bt) && bt.s() == L"ab" ? "ok" : "bad");
    }
    return 0;
}
"#;

mod wd {
    #[allow(unused_imports)]
    use int2dds::serialize::cdr::*;
    #[allow(unused_imports)]
    use int2dds::serialize::DeserializerReader;
    use int2dds::serialize::{WChar, WString};
    use int2dds::DdsType;

    #[derive(DdsType)]
    #[dds_type(type_name = "wd::Wide")]
    pub struct Wide {
        pub c: WChar,
        pub s: WString,
        #[dds(bound = 4)]
        pub b: WString,
        pub list: Vec<WString>,
        pub cs: Vec<WChar>,
    }

    #[derive(DdsType)]
    #[dds_type(type_name = "wd::WideM", extensibility = "Mutable")]
    pub struct WideM {
        pub c: WChar,
        pub s: WString,
    }
}

#[test]
fn wide_strings_match_rust_core() {
    let wide = wd::Wide {
        c: WChar::new('\u{D55C}'),
        s: "\u{C548}\u{B155} \u{1F600}".into(),
        b: "abcd".into(),
        list: vec!["x".into(), "\u{AC00}\u{B098}".into()],
        cs: vec![WChar::new('a'), WChar::new('\u{E9}')],
    };
    let wide_m = wd::WideM { c: WChar::new('\u{D55C}'), s: "\u{C548}\u{B155}".into() };
    let mut rust = Vec::new();
    for xcdr2 in [false, true] {
        rust.push(format!(
            "wide xcdr{} {}",
            if xcdr2 { 2 } else { 1 },
            hex(&rust_bytes(&wide, xcdr2))
        ));
    }
    for xcdr2 in [false, true] {
        rust.push(format!(
            "wide_m xcdr{} {}",
            if xcdr2 { 2 } else { 1 },
            hex(&rust_bytes(&wide_m, xcdr2))
        ));
    }

    let Some(cxx) = find_cxx() else {
        eprintln!("skipped: no C++ compiler found");
        return;
    };
    let dir = TempDir::new("wide");
    fs::write(dir.0.join("wd.hpp"), generate(&with_accessors(WIDE_IDL)).expect("generate wd.hpp"))
        .unwrap();
    fs::write(dir.0.join("wd.cpp"), WIDE_HARNESS).unwrap();
    compile(&cxx, &dir.0, "wd.cpp", Some("wd"), &["-std=c++11"]).expect("wide harness builds");
    let exe = dir.0.join("wd");
    assert_eq!(
        run(&exe, &[]).lines().collect::<Vec<_>>(),
        rust.iter().map(String::as_str).collect::<Vec<_>>()
    );
    for line in &rust {
        let mut parts = line.splitn(3, ' ');
        let (tag, xcdr, bytes) =
            (parts.next().unwrap(), parts.next().unwrap(), parts.next().unwrap());
        let x = if xcdr == "xcdr2" { "2" } else { "1" };
        assert_eq!(
            run(&exe, &["decode", tag, x, bytes]).trim(),
            "ok",
            "C++ did not round-trip {}",
            line
        );
    }
    for line in run(&exe, &["rules"]).lines() {
        assert!(line.ends_with(" ok"), "wide string rule broken: {}", line);
    }
}

const UNION_HARNESS: &str = r#"
#define INT2DDS_CDR_IMPLEMENTATION
#include "un.hpp"
#include <cstdio>
#include <cstdlib>
#include <sstream>
#include <string>
using namespace un;
static std::string hex(const std::vector<uint8_t>& b) {
    std::string s; char t[4];
    for (size_t i = 0; i < b.size(); ++i) { snprintf(t, sizeof t, i ? " %02x" : "%02x", b[i]); s += t; }
    return s;
}
static std::vector<uint8_t> unhex(const std::string& x) {
    std::vector<uint8_t> v; std::istringstream is(x); std::string h;
    while (is >> h) v.push_back(static_cast<uint8_t>(std::strtoul(h.c_str(), nullptr, 16)));
    return v;
}
static Pair pr(int32_t a, int32_t b) { Pair p; p.a(a); p.b(b); return p; }
static Holder mk(const std::string& t) {
    Holder h; h.id(1);
    if (t == "radius") h.s().radius(7); else if (t == "name") h.s().name("ab"); else if (t == "points") h.s().points({1, 2});
    else if (t == "pair") h.s().pair(pr(3, 4)); else h.s().weight(0.5);
    h.k().wh(pr(5, 6));
    Shape a; a.radius(9); Shape b; b.name("x"); h.many({a, b});
    return h;
}
int main(int argc, char** argv) {
    std::string mode = argc > 1 ? argv[1] : "emit";
    if (mode == "emit") {
        for (const char* t : {"radius", "name", "points", "pair", "weight"})
            for (int x = 1; x <= 2; ++x) {
                std::vector<uint8_t> o; serialize_cdr(mk(t), o, x == 2);
                printf("%s xcdr%d %s\n", t, x, hex(o).c_str());
            }
    } else if (mode == "decode") {
        auto in = unhex(argv[3]); Holder h; bool ok = deserialize_cdr(in.data(), in.size(), h);
        std::vector<uint8_t> re; serialize_cdr(h, re, std::string(argv[2]) == "2");
        printf("%s\n", ok && re == in ? "ok" : "bad");
    } else if (mode == "rules") {
        Holder h = mk("radius"); std::vector<uint8_t> o; serialize_cdr(h, o, false);
        o[8] = 3;  // second label of `radius`
        Holder back; bool ok = deserialize_cdr(o.data(), o.size(), back);
        std::vector<uint8_t> re; serialize_cdr(back, re, false);
        printf("second_label %s\n", ok && back.s()._d() == 3 && back.s().radius() == 7 && re == o ? "ok" : "bad");
        ByKind k; k.r(1.0); std::vector<uint8_t> ko; serialize_cdr(k, ko, false); ko[4] = 2;
        ByKind kb; ok = deserialize_cdr(ko.data(), ko.size(), kb);
        printf("no_member_selected %s\n", ok && static_cast<int32_t>(kb._d()) == 2 ? "ok" : "bad");
        Shape s; printf("default_ctor %s\n", s._d() == -1 && s.weight() == 0.0 ? "ok" : "bad");
        for (int i = 0; i < 100; ++i) { s.name(std::string(100, 'x')); s.points(std::vector<int32_t>(50, 1)); s.pair(pr(1, 2)); s.radius(i); }
        Shape a; a.name(std::string(64, 'a')); Shape b(a); Shape c(std::move(b)); Shape d; d = c; Shape e; e = std::move(d);
        printf("copy_move %s\n", a.name() == c.name() && e.name().size() == 64 && s.radius() == 99 ? "ok" : "bad");
    }
    return 0;
}
"#;

mod un {
    #[allow(unused_imports)]
    use int2dds::serialize::cdr::*;
    use int2dds::DdsType;

    #[derive(DdsType)]
    #[dds_type(type_name = "un::Pair", extensibility = "Final")]
    pub struct Pair {
        pub a: i32,
        pub b: i32,
    }

    #[derive(DdsType)]
    #[dds_type(type_name = "un::Shape")]
    #[repr(i32)]
    pub enum Shape {
        Radius(i32) = 1,
        Name(String) = 2,
        Points(Vec<i32>) = 4,
        Pair(Pair) = 5,
        #[dds(default)]
        Weight(f64) = -1,
    }

    // Written with the numeric values of CIRCLE and RECT.
    #[derive(DdsType)]
    #[dds_type(type_name = "un::ByKind")]
    #[repr(i32)]
    pub enum ByKind {
        R(f64) = 0,
        Wh(Pair) = 1,
    }

    #[derive(DdsType)]
    #[dds_type(type_name = "un::Holder")]
    pub struct Holder {
        #[dds(key)]
        pub id: i32,
        pub s: Shape,
        pub k: ByKind,
        pub many: Vec<Shape>,
    }
}

#[test]
fn unions_match_rust_core() {
    let mut rust = Vec::new();
    let shapes: [(&str, fn() -> un::Shape); 5] = [
        ("radius", || un::Shape::Radius(7)),
        ("name", || un::Shape::Name("ab".into())),
        ("points", || un::Shape::Points(vec![1, 2])),
        ("pair", || un::Shape::Pair(un::Pair { a: 3, b: 4 })),
        ("weight", || un::Shape::Weight(0.5)),
    ];
    for (tag, shape) in shapes {
        let h = un::Holder {
            id: 1,
            s: shape(),
            k: un::ByKind::Wh(un::Pair { a: 5, b: 6 }),
            many: vec![un::Shape::Radius(9), un::Shape::Name("x".into())],
        };
        for xcdr2 in [false, true] {
            rust.push(format!(
                "{} xcdr{} {}",
                tag,
                if xcdr2 { 2 } else { 1 },
                hex(&rust_bytes(&h, xcdr2))
            ));
        }
    }

    let Some(cxx) = find_cxx() else {
        eprintln!("skipped: no C++ compiler found");
        return;
    };
    let dir = TempDir::new("union");
    fs::write(dir.0.join("un.hpp"), generate(&with_accessors(UNION_IDL)).expect("generate un.hpp"))
        .unwrap();
    fs::write(dir.0.join("un.cpp"), UNION_HARNESS).unwrap();
    compile(&cxx, &dir.0, "un.cpp", Some("un"), &["-std=c++11"]).expect("union harness builds");
    let exe = dir.0.join("un");
    assert_eq!(
        run(&exe, &[]).lines().collect::<Vec<_>>(),
        rust.iter().map(String::as_str).collect::<Vec<_>>()
    );
    for line in &rust {
        let mut parts = line.splitn(3, ' ');
        let (_, xcdr, bytes) = (parts.next(), parts.next().unwrap(), parts.next().unwrap());
        let x = if xcdr == "xcdr2" { "2" } else { "1" };
        assert_eq!(
            run(&exe, &["decode", x, bytes]).trim(),
            "ok",
            "C++ did not round-trip {}",
            line
        );
    }
    for line in run(&exe, &["rules"]).lines() {
        assert!(line.ends_with(" ok"), "union rule broken: {}", line);
    }
}

/// Structs with public members: @optional, nested collections and data from an older version.
const PUB_IDL: &str = r#"
module pb {
    enum Level { @value(3) LOW, @value(4) HIGH };
    @extensibility(APPENDABLE) struct Opt {
        @key long id; @optional long long num; @optional string text; sequence<sequence<long>> nested; octet last;
    };
    @extensibility(MUTABLE) struct OptM { @key long id; @optional long long num; @optional string text; Level level; };
    @extensibility(APPENDABLE) struct Item { long a; };
    @extensibility(APPENDABLE) struct ItemV2 {
        long a; @default(7) long b; @default("hi") string s; @default(HIGH) Level l; Level first; @optional long o;
    };
    @extensibility(APPENDABLE) struct Box { Item item; long tail; };
    @extensibility(APPENDABLE) struct BoxV2 { ItemV2 item; long tail; };
    @extensibility(MUTABLE) struct Mv { @id(1) long a; };
    @extensibility(MUTABLE) struct MvV2 { @id(1) long a; @id(2) @default(7) long b; @id(3) string s; };
};
"#;

const PUB_HARNESS: &str = r#"
#define INT2DDS_CDR_IMPLEMENTATION
#include "pb.hpp"
#include <cstdio>
#include <cstdlib>
#include <sstream>
#include <string>
using namespace pb;
static std::string hex(const std::vector<uint8_t>& b) {
    std::string s; char t[4];
    for (size_t i = 0; i < b.size(); ++i) { snprintf(t, sizeof t, i ? " %02x" : "%02x", b[i]); s += t; }
    return s;
}
static std::vector<uint8_t> unhex(const std::string& x) {
    std::vector<uint8_t> v; std::istringstream is(x); std::string h;
    while (is >> h) v.push_back(static_cast<uint8_t>(std::strtoul(h.c_str(), nullptr, 16)));
    return v;
}
template <class T> static std::string enc(const T& v, bool x2) {
    std::vector<uint8_t> o; return serialize_cdr(v, o, x2) ? hex(o) : "failed";
}
// Reads the bytes as T and writes the value back.
template <class T> static std::string reread(const std::string& bytes, bool x2) {
    auto in = unhex(bytes); T v; return deserialize_cdr(in.data(), in.size(), v) ? enc(v, x2) : "rejected";
}
int main(int argc, char** argv) {
    std::string mode = argv[1]; bool x2 = std::string(argv[2]) == "2";
    if (mode == "opt" || mode == "optm") {
        bool full = std::string(argv[3]) == "1";
        Opt o; o.id = 1; o.last = 9; o.nested = {{1, 2}, {}, {3}}; OptM m; m.id = 1; m.level = Level::HIGH;
        if (full) { o.num = 5; o.text = std::string("ab"); m.num = 5; m.text = std::string("ab"); }
        printf("%s\n", (mode == "opt" ? enc(o, x2) : enc(m, x2)).c_str());
    } else {
        std::string b = argc > 3 ? argv[3] : "", r;
        if (mode == "Opt") r = reread<Opt>(b, x2); else if (mode == "OptM") r = reread<OptM>(b, x2);
        else if (mode == "ItemV2") r = reread<ItemV2>(b, x2); else if (mode == "BoxV2") r = reread<BoxV2>(b, x2);
        else if (mode == "Item") r = reread<Item>(b, x2); else if (mode == "Box") r = reread<Box>(b, x2);
        else if (mode == "MvV2") r = reread<MvV2>(b, x2); else if (mode == "Mv") r = reread<Mv>(b, x2);
        printf("%s\n", r.c_str());
    }
    (void)argc;
    return 0;
}
"#;

mod pb {
    #[allow(unused_imports)]
    use int2dds::serialize::cdr::*;
    #[allow(unused_imports)]
    use int2dds::serialize::DeserializerReader;
    use int2dds::DdsType;

    #[derive(DdsType)]
    #[dds_type(type_name = "pb::Level")]
    #[repr(i32)]
    pub enum Level {
        Low = 3,
        High = 4,
    }

    #[derive(DdsType)]
    #[dds_type(type_name = "pb::Opt")]
    pub struct Opt {
        #[dds(key)]
        pub id: i32,
        #[dds(optional)]
        pub num: Option<i64>,
        #[dds(optional)]
        pub text: Option<String>,
        pub nested: Vec<Vec<i32>>,
        pub last: u8,
    }

    #[derive(DdsType)]
    #[dds_type(type_name = "pb::OptM", extensibility = "Mutable")]
    pub struct OptM {
        #[dds(key)]
        pub id: i32,
        #[dds(optional)]
        pub num: Option<i64>,
        #[dds(optional)]
        pub text: Option<String>,
        pub level: Level,
    }

    #[derive(DdsType)]
    #[dds_type(type_name = "pb::Item")]
    pub struct Item {
        pub a: i32,
    }

    #[derive(DdsType)]
    #[dds_type(type_name = "pb::ItemV2")]
    pub struct ItemV2 {
        pub a: i32,
        pub b: i32,
        pub s: String,
        pub l: Level,
        pub first: Level,
        #[dds(optional)]
        pub o: Option<i32>,
    }

    #[derive(DdsType)]
    #[dds_type(type_name = "pb::Box")]
    pub struct Outer {
        pub item: Item,
        pub tail: i32,
    }

    #[derive(DdsType)]
    #[dds_type(type_name = "pb::BoxV2")]
    pub struct OuterV2 {
        pub item: ItemV2,
        pub tail: i32,
    }

    #[derive(DdsType)]
    #[dds_type(type_name = "pb::Mv", extensibility = "Mutable")]
    pub struct Mv {
        #[dds(id = 1)]
        pub a: i32,
    }

    #[derive(DdsType)]
    #[dds_type(type_name = "pb::MvV2", extensibility = "Mutable")]
    pub struct MvV2 {
        #[dds(id = 1)]
        pub a: i32,
        #[dds(id = 2)]
        pub b: i32,
        #[dds(id = 3)]
        pub s: String,
    }

    /// What a reader of the new version makes of an `Item` with `a`.
    pub fn upgraded(a: i32) -> ItemV2 {
        ItemV2 { a, b: 7, s: "hi".into(), l: Level::High, first: Level::Low, o: None }
    }
}

fn build_pub(cxx: &str, tag: &str) -> (TempDir, PathBuf) {
    let dir = TempDir::new(tag);
    fs::write(dir.0.join("pb.hpp"), generate(PUB_IDL).expect("generate pb.hpp")).unwrap();
    fs::write(dir.0.join("pb.cpp"), PUB_HARNESS).unwrap();
    compile(cxx, &dir.0, "pb.cpp", Some("pb"), &["-std=c++11"]).expect("pb harness builds");
    let exe = dir.0.join("pb");
    (dir, exe)
}

#[test]
fn optional_and_nested_collections_match_rust_core() {
    let Some(cxx) = find_cxx() else {
        eprintln!("skipped: no C++ compiler found");
        return;
    };
    let (_dir, exe) = build_pub(&cxx, "optional");
    for full in [false, true] {
        let num = full.then_some(5);
        let text = || full.then(|| "ab".to_string());
        let opt = pb::Opt {
            id: 1,
            num,
            text: text(),
            nested: vec![vec![1, 2], vec![], vec![3]],
            last: 9,
        };
        let optm = pb::OptM { id: 1, num, text: text(), level: pb::Level::High };
        for (x, xcdr2) in [("1", false), ("2", true)] {
            let full = if full { "1" } else { "0" };
            let (opt, optm) = (hex(&rust_bytes(&opt, xcdr2)), hex(&rust_bytes(&optm, xcdr2)));
            assert_eq!(run(&exe, &["opt", x, full]).trim(), opt, "Opt, XCDR{x}");
            assert_eq!(run(&exe, &["optm", x, full]).trim(), optm, "OptM, XCDR{x}");
            assert_eq!(run(&exe, &["Opt", x, &opt]).trim(), opt, "Opt read back, XCDR{x}");
            assert_eq!(run(&exe, &["OptM", x, &optm]).trim(), optm, "OptM read back, XCDR{x}");
        }
    }
}

#[test]
fn data_from_another_version_is_read() {
    let Some(cxx) = find_cxx() else {
        eprintln!("skipped: no C++ compiler found");
        return;
    };
    let (_dir, exe) = build_pub(&cxx, "versions");
    let check = |reader: &str, xcdr2: bool, sent: Vec<u8>, expected: Vec<u8>| {
        let x = if xcdr2 { "2" } else { "1" };
        let read = run(&exe, &[reader, x, &hex(&sent)]);
        assert_eq!(read.trim(), hex(&expected), "read as {reader}, XCDR{x}");
    };
    for xcdr2 in [false, true] {
        let old = pb::Item { a: 1 };
        check("ItemV2", xcdr2, rust_bytes(&old, xcdr2), rust_bytes(&pb::upgraded(1), xcdr2));
        check("Item", xcdr2, rust_bytes(&pb::upgraded(1), xcdr2), rust_bytes(&old, xcdr2));

        let old = pb::Mv { a: 1 };
        let new = pb::MvV2 { a: 1, b: 7, s: String::new() };
        check("MvV2", xcdr2, rust_bytes(&old, xcdr2), rust_bytes(&new, xcdr2));
        check("Mv", xcdr2, rust_bytes(&new, xcdr2), rust_bytes(&old, xcdr2));
    }
    // XCDR1 has no DHEADER, so only XCDR2 lets a nested struct change.
    let old = pb::Outer { item: pb::Item { a: 1 }, tail: 99 };
    let new = pb::OuterV2 { item: pb::upgraded(1), tail: 99 };
    check("BoxV2", true, rust_bytes(&old, true), rust_bytes(&new, true));
    check("Box", true, rust_bytes(&new, true), rust_bytes(&old, true));
}
