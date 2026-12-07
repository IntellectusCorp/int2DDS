//! The `int2dds_ee_quic_*` C ABI as the enterprise library exports it. Mirrors
//! its generated `int2dds_enterprise.h`; a change on either side needs both,
//! and a bump of the ABI version.

use std::os::raw::{c_char, c_void};

pub(crate) const IDENTITY_LEN: usize = 6;
pub(crate) const MESSAGE_CAP: usize = 512;

pub(crate) const OK: i32 = 0;
pub(crate) const ERR_IO: i32 = 1;
pub(crate) const ERR_LICENSE: i32 = 2;

pub(crate) const KIND_INVALID_INPUT: i32 = 1;
pub(crate) const KIND_ADDR_IN_USE: i32 = 2;
pub(crate) const KIND_CONNECTION_ABORTED: i32 = 3;
pub(crate) const KIND_UNSUPPORTED: i32 = 4;
pub(crate) const KIND_NOT_CONNECTED: i32 = 5;
pub(crate) const KIND_WOULD_BLOCK: i32 = 7;

pub(crate) const STREAM_DISCOVERY: i32 = 0;
pub(crate) const STREAM_CONTROL: i32 = 1;
pub(crate) const STREAM_WRITER: i32 = 2;

pub(crate) const KEY_PKCS1: i32 = 0;
pub(crate) const KEY_SEC1: i32 = 1;
pub(crate) const KEY_PKCS8: i32 = 2;

pub(crate) const PEER_ACCEPTED: i32 = 0;
pub(crate) const PEER_DIALED: i32 = 1;

#[repr(C)]
pub(crate) struct Error {
    pub kind: i32,
    pub message: [c_char; MESSAGE_CAP],
}

#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct Bytes {
    pub data: *const u8,
    pub len: usize,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct SockAddr {
    pub family: u8,
    pub port: u16,
    pub addr: [u8; 16],
}

#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct OptU64 {
    pub set: bool,
    pub value: u64,
}

#[repr(C)]
pub(crate) struct StreamKey {
    pub kind: i32,
    pub writer_id: [u8; 4],
}

#[repr(C)]
pub(crate) struct Config {
    pub socket: usize,
    pub idle_timeout_ms: OptU64,
    pub keepalive_interval_ms: OptU64,
    pub max_uni_streams: OptU64,
    pub send_window: OptU64,
    pub stream_receive_window: OptU64,
    pub receive_window: OptU64,
    pub initial_mtu: OptU64,
    pub ack_eliciting_threshold: u32,
    pub alpn: Bytes,
    pub server_name: *const c_char,
    pub connect_timeout_ms: u64,
    pub dial_retry_interval_ms: OptU64,
    pub send_queue_bytes: u64,
    pub accept_connections: bool,
    pub udp_gro: bool,
}

#[repr(C)]
pub(crate) struct Credentials {
    pub cert_chain: *const Bytes,
    pub cert_chain_len: usize,
    pub private_key: Bytes,
    pub key_kind: i32,
    pub root_hint_subjects: *const Bytes,
    pub root_hint_subjects_len: usize,
    pub generation: u64,
}

#[repr(C)]
pub(crate) struct Rejection {
    pub kind: i32,
    pub message: [c_char; MESSAGE_CAP],
}

#[repr(C)]
pub(crate) struct Closed {
    pub remote: SockAddr,
    pub outbound: bool,
    pub error_code: u64,
    pub detail: Bytes,
    pub sent_by_peer: bool,
}

pub(crate) type AddrVisitor = Option<unsafe extern "C" fn(*mut c_void, *const SockAddr)>;

#[repr(C)]
pub(crate) struct Host {
    pub ctx: *mut c_void,
    pub verify_peer: Option<
        unsafe extern "C" fn(
            *mut c_void,
            i32,
            *const Bytes,
            usize,
            *const c_char,
            *mut Rejection,
        ) -> i32,
    >,
    pub recheck_peer: Option<
        unsafe extern "C" fn(
            *mut c_void,
            *const SockAddr,
            i32,
            *const Bytes,
            usize,
            *const c_char,
        ) -> bool,
    >,
    pub policy_generation: Option<unsafe extern "C" fn(*mut c_void) -> u64>,
    pub take_forged_peers: Option<unsafe extern "C" fn(*mut c_void, AddrVisitor, *mut c_void)>,
    pub identity_of: Option<unsafe extern "C" fn(*mut c_void, *const u8, usize, *mut u8)>,
    pub report_tls_close: Option<unsafe extern "C" fn(*mut c_void, *const Closed) -> bool>,
    pub peer_introduced:
        Option<unsafe extern "C" fn(*mut c_void, *const u8, *const SockAddr, usize)>,
    pub peer_left: Option<unsafe extern "C" fn(*mut c_void, *const u8, *const SockAddr, usize)>,
    pub release: Option<unsafe extern "C" fn(*mut c_void)>,
}

#[repr(C)]
pub(crate) struct Bridge {
    pub addr: SockAddr,
    pub server_name: *const c_char,
    pub domain: u32,
    pub prefix: *const u8,
    pub advertised: *const SockAddr,
    pub advertised_len: usize,
    pub name: *const c_char,
    pub peers: *const *const c_char,
    pub peers_len: usize,
}

#[repr(C)]
pub(crate) struct Delivery {
    pub stream_kind: i32,
    pub locator_kind: i32,
    pub data: Bytes,
    pub source: SockAddr,
    pub has_peer_identity: bool,
    pub peer_identity: [u8; IDENTITY_LEN],
}

#[repr(C)]
pub(crate) struct Sink {
    pub ctx: *mut c_void,
    pub deliver: Option<unsafe extern "C" fn(*mut c_void, *const Delivery)>,
    pub keep_running: Option<unsafe extern "C" fn(*mut c_void) -> bool>,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub(crate) struct Stats {
    pub outbound_connections: u64,
    pub inbound_connections: u64,
    pub tracked_connections: u64,
    pub dial_attempts: u64,
    pub acks_sent: u64,
}

/// Opaque handles the library hands out.
#[repr(C)]
pub(crate) struct Engine {
    _opaque: [u8; 0],
}

#[repr(C)]
pub(crate) struct Waker {
    _opaque: [u8; 0],
}

pub(crate) type LogFn = unsafe extern "C" fn(i32, *const c_char, usize, *const c_char, usize);

/// The shape `send_stream` and `reply_stream` share: one framed message to a peer.
pub(crate) type StreamCall = unsafe extern "C" fn(
    *mut Engine,
    *const SockAddr,
    *const StreamKey,
    *const u8,
    usize,
    *mut Error,
) -> i32;

/// The library's QUIC entry points, resolved once at load.
#[derive(Clone, Copy)]
pub(crate) struct QuicEntries {
    pub create: unsafe extern "C" fn(
        *const Config,
        *const Credentials,
        *const Host,
        *mut *mut Engine,
        *mut Error,
    ) -> i32,
    pub close: unsafe extern "C" fn(*mut Engine),
    pub destroy: unsafe extern "C" fn(*mut Engine),
    pub run: unsafe extern "C" fn(*mut Engine, *const Sink, *mut Error) -> i32,
    pub waker: unsafe extern "C" fn(*mut Engine) -> *mut Waker,
    pub wake: unsafe extern "C" fn(*const Waker),
    pub waker_release: unsafe extern "C" fn(*mut Waker),
    pub send_stream: StreamCall,
    pub reply_stream: StreamCall,
    pub route: unsafe extern "C" fn(*mut Engine, *const u8, *const SockAddr, *mut SockAddr) -> bool,
    pub is_introduced: unsafe extern "C" fn(*mut Engine, *const u8) -> bool,
    pub disconnect_peer: unsafe extern "C" fn(*mut Engine, *const SockAddr),
    pub replace_credentials:
        unsafe extern "C" fn(*mut Engine, *const Credentials, *mut Error) -> i32,
    pub recheck_peers: unsafe extern "C" fn(*mut Engine),
    pub stats: unsafe extern "C" fn(*mut Engine, *mut Stats) -> i32,
    pub bridge_register: unsafe extern "C" fn(*mut Engine, *const Bridge, *mut Error) -> i32,
}
