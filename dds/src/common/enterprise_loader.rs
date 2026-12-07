//! Runtime loader for the optional enterprise library.

use libloading::{Library, Symbol};
use socket2::Socket;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use crate::dcps::core::error::{DdsError, DdsResult};
use crate::rtps::transport::quic::engine::abi::{LogFn, QuicEntries};

/// Must match `INT2DDS_EE_ABI_VERSION` in the enterprise library.
const EXPECTED_ABI_VERSION: u32 = 2;

#[cfg(windows)]
const LIBRARY_NAME: &str = "int2dds_enterprise.dll";
#[cfg(any(target_os = "linux", target_os = "android"))]
const LIBRARY_NAME: &str = "libint2dds_enterprise.so";
#[cfg(target_os = "macos")]
const LIBRARY_NAME: &str = "libint2dds_enterprise.dylib";

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct GateResult {
    code: i32,
    days: i32,
}

type AbiVersionFn = unsafe extern "C" fn() -> u32;
type GuardFn = unsafe extern "C" fn(*mut GateResult) -> i32;
type DiscoveryInitFn = unsafe extern "C" fn(usize) -> i32;
type DiscoverySendFn = unsafe extern "C" fn(usize, u16, *const u8, usize, u32) -> i32;
type HeartbeatPeriodFn = unsafe extern "C" fn(f64) -> f64;
type SetLoggerFn = unsafe extern "C" fn(Option<LogFn>, i32);

struct Entries {
    discovery_send: DiscoverySendFn,
    guard: GuardFn,
    discovery_init: DiscoveryInitFn,
    heartbeat_period: HeartbeatPeriodFn,
    quic: QuicEntries,
}

struct Enterprise {
    /// Keeps the library mapped for the process lifetime; never unloaded.
    _library: Library,
    entries: Entries,
}

// SAFETY: the function pointers stay valid as long as the library is mapped,
// and it is never unloaded.
unsafe impl Send for Enterprise {}
unsafe impl Sync for Enterprise {}

enum LoadState {
    Loaded(Enterprise),
    Absent,
    Failed(String),
}

static ENTERPRISE: OnceLock<LoadState> = OnceLock::new();

/// Where to look, and whether the caller asked explicitly.
///
/// A set `INT2DDS_ENTERPRISE_PATH` replaces the search entirely rather than going
/// in front of the default, which is what makes "set, and not there" a hard
/// failure instead of a silent fall-through to some other copy.
///
/// Every candidate is a complete path; never a bare file name.
fn candidate_paths() -> (Vec<PathBuf>, bool) {
    if let Ok(configured) = std::env::var("INT2DDS_ENTERPRISE_PATH") {
        let paths = std::env::split_paths(&configured)
            .filter(|p| !p.as_os_str().is_empty())
            // Accept either the library file itself or the directory holding it.
            .map(|p| if p.is_dir() { p.join(LIBRARY_NAME) } else { p })
            .map(|p| std::path::absolute(&p).unwrap_or(p))
            .collect();
        return (paths, true);
    }
    let mut out = Vec::new();
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            out.push(dir.join(LIBRARY_NAME));
        }
    }
    (out, false)
}

const LICENSE_VARS: [&str; 2] = ["INT2DDS_LICENSE", "INT2DDS_LICENSE_FILE"];

/// License variables holding a non-blank value; the license loader reads blank text as no license.
fn license_signals(get: impl Fn(&str) -> Option<OsString>) -> Vec<&'static str> {
    LICENSE_VARS
        .into_iter()
        .filter(|key| get(key).is_some_and(|v| !v.to_string_lossy().trim().is_empty()))
        .collect()
}

fn try_load() -> LoadState {
    let (paths, explicit) = candidate_paths();
    let signals = license_signals(|key| std::env::var_os(key));
    decide(&paths, explicit, &signals)
}

/// The loader contract, applied to an already computed candidate list.
fn decide(paths: &[PathBuf], explicit: bool, license_signals: &[&str]) -> LoadState {
    let mut failures: Vec<(&Path, String)> = Vec::new();
    for path in paths {
        // Default search only: no file (or a directory of that name) means no library.
        if !explicit && !path.is_file() {
            continue;
        }
        // SAFETY: loading runs the library's initialisers; every candidate is a full path.
        let outcome = unsafe { Library::new(path) }
            .map_err(|e| format!("{}: {e}", path.display()))
            .and_then(|library| resolve_entries(library, path));
        match outcome {
            Ok(e) => return LoadState::Loaded(e),
            Err(why) => failures.push((path, why)),
        }
    }
    if explicit {
        let tried: Vec<String> = failures.into_iter().map(|(_, why)| why).collect();
        LoadState::Failed(explicit_failure_message(&tried))
    } else if !failures.is_empty() {
        LoadState::Failed(unusable_library_message(&failures))
    } else if !license_signals.is_empty() {
        LoadState::Failed(license_without_library_message(paths, license_signals))
    } else {
        LoadState::Absent
    }
}

fn unusable_library_message(failures: &[(&Path, String)]) -> String {
    let mut m = String::from("An enterprise library was found but could not be used.\nTried:\n");
    for (_, why) in failures {
        m.push_str(&format!("  {why}\n"));
    }
    m.push_str(&format!(
        "Replace it with an enterprise library built for this core (ABI version \
         {EXPECTED_ABI_VERSION}), or remove it to run open-core behaviour:\n"
    ));
    for (path, _) in failures {
        #[cfg(windows)]
        {
            m.push_str(&format!("  PowerShell : Remove-Item '{}'\n", path.display()));
            m.push_str(&format!("  cmd.exe    : del \"{}\"\n", path.display()));
        }
        #[cfg(unix)]
        m.push_str(&format!("  bash/zsh   : rm '{}'\n", path.display()));
    }
    m
}

fn license_without_library_message(paths: &[PathBuf], signals: &[&str]) -> String {
    let mut m = format!(
        "{} is set, but no enterprise library was found.\nLooked for:\n",
        signals.join(" and ")
    );
    if paths.is_empty() {
        m.push_str("  (the executable's directory could not be determined)\n");
    }
    for p in paths {
        m.push_str(&format!("  {}\n", p.display()));
    }
    m.push_str(&format!(
        "Put {LIBRARY_NAME} next to the executable, or point INT2DDS_ENTERPRISE_PATH at it:\n"
    ));
    #[cfg(windows)]
    {
        m.push_str("  PowerShell : $env:INT2DDS_ENTERPRISE_PATH = 'C:\\path\\to\\dir'\n");
        m.push_str("  cmd.exe    : set INT2DDS_ENTERPRISE_PATH=C:\\path\\to\\dir\n");
    }
    #[cfg(unix)]
    m.push_str("  bash/zsh   : export INT2DDS_ENTERPRISE_PATH=/path/to/dir\n");
    m.push_str(
        "To run open-core behaviour without the library, clear the license variables as well:\n",
    );
    #[cfg(windows)]
    {
        m.push_str(
            "  PowerShell : Remove-Item Env:INT2DDS_LICENSE, Env:INT2DDS_LICENSE_FILE \
             -ErrorAction SilentlyContinue\n",
        );
        m.push_str("  cmd.exe    : set INT2DDS_LICENSE=\n");
        m.push_str("  cmd.exe    : set INT2DDS_LICENSE_FILE=\n");
    }
    #[cfg(unix)]
    m.push_str("  bash/zsh   : unset INT2DDS_LICENSE INT2DDS_LICENSE_FILE\n");
    m
}

fn explicit_failure_message(tried: &[String]) -> String {
    let mut m = String::from(
        "INT2DDS_ENTERPRISE_PATH is set, but no usable enterprise library was found.\nTried:\n",
    );
    if tried.is_empty() {
        m.push_str("  (no candidate path — the variable is set to an empty value)\n");
    }
    for t in tried {
        m.push_str("  ");
        m.push_str(t);
        m.push('\n');
    }
    m.push_str(&format!("Expected file name: {LIBRARY_NAME}\n"));
    m.push_str("Point it at the library file or the directory holding it:\n");
    // `\x20` keeps the two-space indent: a `\` before the newline eats the next
    // line's leading whitespace along with it.
    #[cfg(windows)]
    m.push_str(
        "  PowerShell : $env:INT2DDS_ENTERPRISE_PATH = 'C:\\path\\to\\dir'\n\
         \x20 cmd.exe    : set INT2DDS_ENTERPRISE_PATH=C:\\path\\to\\dir\n\
         Or clear it to go back to searching next to the executable:\n\
         \x20 PowerShell : Remove-Item Env:INT2DDS_ENTERPRISE_PATH\n\
         \x20 cmd.exe    : set INT2DDS_ENTERPRISE_PATH=\n",
    );
    // Spelling out `unset` matters: `export INT2DDS_ENTERPRISE_PATH=` is the
    // natural guess and lands right back on the empty-value failure above.
    #[cfg(unix)]
    m.push_str(
        "  bash/zsh   : export INT2DDS_ENTERPRISE_PATH=/path/to/dir\n\
         Or clear it to go back to searching next to the executable:\n\
         \x20 bash/zsh   : unset INT2DDS_ENTERPRISE_PATH\n\
         (`export INT2DDS_ENTERPRISE_PATH=` leaves it set to an empty value, \
         which still fails here.)\n",
    );
    m.push_str(
        "With it unset and no library next to the executable, the process runs \
         open-core behaviour.",
    );
    m
}

fn resolve_entries(library: Library, path: &Path) -> Result<Enterprise, String> {
    unsafe {
        let abi: Symbol<AbiVersionFn> = library
            .get(b"int2dds_ee_abi_version")
            .map_err(|e| format!("{}: int2dds_ee_abi_version missing: {e}", path.display()))?;
        let found = abi();
        if found != EXPECTED_ABI_VERSION {
            return Err(format!(
                "{}: ABI version {found}, this core expects {EXPECTED_ABI_VERSION}",
                path.display()
            ));
        }

        macro_rules! entry {
            ($ty:ty, $name:literal) => {{
                let s: Symbol<$ty> = library.get($name).map_err(|e| {
                    format!("{}: {} missing: {e}", path.display(), String::from_utf8_lossy($name))
                })?;
                *s
            }};
        }

        let set_logger = entry!(SetLoggerFn, b"int2dds_ee_set_logger");
        let entries = Entries {
            discovery_send: entry!(DiscoverySendFn, b"int2dds_ee_discovery_send"),
            guard: entry!(GuardFn, b"int2dds_ee_guard"),
            discovery_init: entry!(DiscoveryInitFn, b"int2dds_ee_discovery_init"),
            heartbeat_period: entry!(HeartbeatPeriodFn, b"int2dds_ee_heartbeat_period"),
            quic: QuicEntries {
                create: entry!(_, b"int2dds_ee_quic_create"),
                close: entry!(_, b"int2dds_ee_quic_close"),
                destroy: entry!(_, b"int2dds_ee_quic_destroy"),
                run: entry!(_, b"int2dds_ee_quic_run"),
                waker: entry!(_, b"int2dds_ee_quic_waker"),
                wake: entry!(_, b"int2dds_ee_quic_wake"),
                waker_release: entry!(_, b"int2dds_ee_quic_waker_release"),
                send_stream: entry!(_, b"int2dds_ee_quic_send_stream"),
                reply_stream: entry!(_, b"int2dds_ee_quic_reply_stream"),
                route: entry!(_, b"int2dds_ee_quic_route"),
                is_introduced: entry!(_, b"int2dds_ee_quic_is_introduced"),
                disconnect_peer: entry!(_, b"int2dds_ee_quic_disconnect_peer"),
                replace_credentials: entry!(_, b"int2dds_ee_quic_replace_credentials"),
                recheck_peers: entry!(_, b"int2dds_ee_quic_recheck_peers"),
                stats: entry!(_, b"int2dds_ee_quic_stats"),
                bridge_register: entry!(_, b"int2dds_ee_quic_bridge_register"),
            },
        };
        set_logger(Some(forward_log), log::max_level() as i32);
        log::info!("[enterprise] loaded {}", path.display());
        Ok(Enterprise { _library: library, entries })
    }
}

#[inline]
fn state() -> &'static LoadState {
    ENTERPRISE.get_or_init(|| {
        let s = try_load();
        match &s {
            LoadState::Loaded(_) => {}
            LoadState::Absent => log::info!(
                "[enterprise] no enterprise library next to the executable; \
                 running open-core behaviour"
            ),
            LoadState::Failed(why) => log::error!("[enterprise] {why}"),
        }
        s
    })
}

#[inline]
fn enterprise() -> Option<&'static Enterprise> {
    match state() {
        LoadState::Loaded(e) => Some(e),
        _ => None,
    }
}

/// The library's QUIC engine entry points; `None` without a usable library.
pub(crate) fn quic_entries() -> Option<&'static QuicEntries> {
    enterprise().map(|ee| &ee.entries.quic)
}

/// The library's log records, which its own `log` instance cannot hand to ours.
unsafe extern "C" fn forward_log(
    level: i32,
    target: *const std::os::raw::c_char,
    target_len: usize,
    message: *const std::os::raw::c_char,
    message_len: usize,
) {
    let level = match level {
        1 => log::Level::Error,
        2 => log::Level::Warn,
        3 => log::Level::Info,
        4 => log::Level::Debug,
        _ => log::Level::Trace,
    };
    let text = |ptr: *const std::os::raw::c_char, len| {
        String::from_utf8_lossy(std::slice::from_raw_parts(ptr.cast::<u8>(), len))
    };
    let (target, message) = (text(target, target_len), text(message, message_len));
    log::logger().log(
        &log::Record::builder()
            .level(level)
            .target(&target)
            .args(format_args!("{message}"))
            .build(),
    );
}

/// Fail-open only when no library is present (contract row 2); every load
/// failure refuses participant creation.
pub(crate) fn participant_gate() -> DdsResult<()> {
    let ee = match state() {
        LoadState::Loaded(e) => e,
        LoadState::Absent => return Ok(()),
        LoadState::Failed(why) => return Err(DdsError::Error(why.clone())),
    };
    let mut result = GateResult::default();
    // SAFETY: `result` is a live, correctly typed out-parameter and the pointer
    // came from the library whose ABI version we verified at load time.
    let code = unsafe { (ee.entries.guard)(&mut result) };
    if code != 0 {
        let m = refusal_message(code);
        log::error!("[enterprise] {m}");
        return Err(DdsError::Error(m));
    }
    if let Some((level, m)) = expiry_notice(result.days) {
        log::log!(level, "{m}");
    }
    Ok(())
}

/// Refusal text for a guard code; the table mirrors `guard_detailed_now` in the
/// enterprise library, which only hands back the number.
fn refusal_message(code: i32) -> String {
    let reason = match code {
        1 => "no license found (INT2DDS_LICENSE_FILE, INT2DDS_LICENSE or int2dds.lic)",
        2 => "license is malformed or its signature does not verify",
        3 => "license expired and its grace period is over",
        4 => "license is locked to a different machine",
        5 => "this machine's tier is below the license's (is the license state folder writable?)",
        6 => "clock rollback detected",
        7 => "license is not valid yet",
        _ => "unknown reason",
    };
    format!("participant creation refused (code {code}): {reason}")
}

/// Grace is logged as an error so release builds, which keep only error, still show it.
fn expiry_notice(days: i32) -> Option<(log::Level, String)> {
    match days {
        d if d > 0 => Some((log::Level::Warn, format!("int2DDS license expires in {d} day(s)"))),
        d if d < 0 => Some((
            log::Level::Error,
            format!("int2DDS license EXPIRED {} day(s) ago (grace period)", -d),
        )),
        _ => None,
    }
}

#[cfg(windows)]
#[inline]
fn socket_to_raw(socket: &Socket) -> usize {
    use std::os::windows::io::AsRawSocket;
    socket.as_raw_socket() as usize
}

#[cfg(unix)]
#[inline]
fn socket_to_raw(socket: &Socket) -> usize {
    use std::os::unix::io::AsRawFd;
    socket.as_raw_fd() as usize
}

/// No-op without the library.
pub(crate) fn extended_discovery_init(socket: &Socket) -> std::io::Result<()> {
    let Some(ee) = enterprise() else { return Ok(()) };
    // SAFETY: the handle is borrowed from a live socket the caller still owns;
    // the library documents that it does not close it.
    let ret = unsafe { (ee.entries.discovery_init)(socket_to_raw(socket)) };
    if ret != 0 {
        return Err(std::io::Error::other(format!(
            "enterprise discovery_init failed (code {ret})"
        )));
    }
    Ok(())
}

/// No-op without the library.
#[inline]
pub(crate) fn extended_discovery_send(
    socket: &Socket,
    port: u16,
    data: &[u8],
    domain_id: u32,
) -> std::io::Result<()> {
    let Some(ee) = enterprise() else { return Ok(()) };
    // SAFETY: the handle is borrowed from a live socket, and `data` is a live
    // slice of exactly `data.len()` bytes.
    let ret = unsafe {
        (ee.entries.discovery_send)(
            socket_to_raw(socket),
            port,
            data.as_ptr(),
            data.len(),
            domain_id,
        )
    };
    if ret != 0 {
        return Err(std::io::Error::other(format!(
            "enterprise discovery_send failed (code {ret})"
        )));
    }
    Ok(())
}

/// Returns `default_period` unchanged without the library.
#[inline]
pub(crate) fn heartbeat_period(default_period: f64) -> f64 {
    match enterprise() {
        // SAFETY: plain f64 in, f64 out; no pointers cross the boundary.
        Some(ee) => unsafe { (ee.entries.heartbeat_period)(default_period) },
        None => default_period,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The enterprise path and license variables may be exported in the shell `cargo test`
    /// runs from. Clear them before anything touches the loader, which caches its
    /// answer for the whole process.
    fn open_core_env() {
        static ONCE: std::sync::Once = std::sync::Once::new();
        ONCE.call_once(|| {
            for key in ["INT2DDS_ENTERPRISE_PATH"].into_iter().chain(LICENSE_VARS) {
                unsafe { std::env::remove_var(key) };
            }
        });
    }

    #[test]
    fn absent_library_allows_participant_creation() {
        open_core_env();
        assert!(participant_gate().is_ok());
    }

    #[test]
    fn absent_library_keeps_default_heartbeat() {
        open_core_env();
        assert_eq!(heartbeat_period(2.0), 2.0);
    }

    #[test]
    fn absent_library_discovery_is_noop() {
        open_core_env();
        use socket2::{Domain, Protocol, Type};
        let s = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP)).unwrap();
        assert!(extended_discovery_init(&s).is_ok());
        assert!(extended_discovery_send(&s, 7400, b"x", 0).is_ok());
    }

    #[test]
    fn an_unset_path_searches_only_next_to_the_executable() {
        open_core_env();
        let (paths, explicit) = candidate_paths();
        assert!(!explicit);
        assert!(
            paths.iter().all(|p| p.parent().is_some_and(|d| !d.as_os_str().is_empty())),
            "every candidate must be a complete path: {paths:?}"
        );
    }

    fn library_in(dir: &Path) -> PathBuf {
        dir.join(LIBRARY_NAME)
    }

    #[test]
    fn row2_empty_directory_is_absent() {
        let dir = tempfile::tempdir().unwrap();
        assert!(matches!(decide(&[library_in(dir.path())], false, &[]), LoadState::Absent));
    }

    #[test]
    fn row2_directory_with_the_library_name_is_absent() {
        let dir = tempfile::tempdir().unwrap();
        let path = library_in(dir.path());
        std::fs::create_dir(&path).unwrap();
        assert!(matches!(decide(&[path], false, &[]), LoadState::Absent));
    }

    #[test]
    fn row3_unusable_file_fails_with_replace_or_remove_guidance() {
        let dir = tempfile::tempdir().unwrap();
        let path = library_in(dir.path());
        std::fs::write(&path, b"not a shared library").unwrap();
        let LoadState::Failed(m) = decide(&[path.clone()], false, &[]) else {
            panic!("an unusable library file must be a hard failure");
        };
        assert!(m.contains(&path.display().to_string()), "path missing: {m}");
        assert!(m.contains("Replace it"), "replace guidance missing: {m}");
        assert!(m.contains("remove it"), "remove guidance missing: {m}");
    }

    #[test]
    fn row6_explicit_path_without_library_keeps_the_shell_guidance() {
        let dir = tempfile::tempdir().unwrap();
        let path = library_in(dir.path());
        let LoadState::Failed(m) = decide(&[path.clone()], true, &[]) else {
            panic!("an explicit path that loads nothing must be a hard failure");
        };
        assert!(m.contains("INT2DDS_ENTERPRISE_PATH is set"), "{m}");
        assert!(m.contains("Point it at the library file or the directory holding it"), "{m}");
        assert!(m.contains(&path.display().to_string()), "{m}");
        assert!(m.contains(LIBRARY_NAME), "{m}");
    }

    fn env_of<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<OsString> + 'a {
        move |key| pairs.iter().find(|(k, _)| *k == key).map(|(_, v)| OsString::from(v))
    }

    #[test]
    fn license_signal_names_each_non_blank_variable() {
        let env = [("INT2DDS_LICENSE_FILE", "/opt/int2dds.lic")];
        assert_eq!(license_signals(env_of(&env)), vec!["INT2DDS_LICENSE_FILE"]);
    }

    #[test]
    fn row2_blank_license_values_are_not_a_signal() {
        let env = [("INT2DDS_LICENSE", ""), ("INT2DDS_LICENSE_FILE", " \t ")];
        let signals = license_signals(env_of(&env));
        assert!(signals.is_empty(), "{signals:?}");
        let dir = tempfile::tempdir().unwrap();
        assert!(matches!(decide(&[library_in(dir.path())], false, &signals), LoadState::Absent));
    }

    #[test]
    fn refusal_message_names_code_and_reason() {
        let m = refusal_message(5);
        assert!(m.starts_with("participant creation refused (code 5): "), "{m}");
        assert!(m.contains("state folder"), "{m}");
        for code in 1..=7 {
            assert!(!refusal_message(code).ends_with(": "), "code {code} has no reason");
        }
        assert!(refusal_message(42).contains("unknown"), "{}", refusal_message(42));
    }

    #[test]
    fn grace_is_an_error_so_release_builds_still_show_it() {
        let (level, m) = expiry_notice(-3).unwrap();
        assert_eq!(level, log::Level::Error);
        assert!(m.contains("EXPIRED 3 day(s) ago"), "{m}");
        let (level, m) = expiry_notice(10).unwrap();
        assert_eq!(level, log::Level::Warn);
        assert!(m.contains("expires in 10 day(s)"), "{m}");
        assert!(expiry_notice(0).is_none());
    }

    #[test]
    fn row4_license_without_library_fails_with_license_guidance() {
        let dir = tempfile::tempdir().unwrap();
        let path = library_in(dir.path());
        let LoadState::Failed(m) = decide(&[path.clone()], false, &["INT2DDS_LICENSE"]) else {
            panic!("a license signal without a library must be a hard failure");
        };
        assert!(m.contains("INT2DDS_LICENSE is set"), "{m}");
        assert!(m.contains(&path.display().to_string()), "{m}");
        assert!(m.contains("INT2DDS_ENTERPRISE_PATH"), "{m}");
        assert!(m.contains("clear the license variables"), "{m}");
    }
}
