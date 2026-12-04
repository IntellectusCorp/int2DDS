//! The QUIC engine, which lives in the enterprise library. This is its handle
//! on the core's side: plain values in, the `int2dds_ee_quic_*` C ABI out, and
//! [`QuicHost`] answering the engine's callbacks.

pub(crate) mod abi;

use std::ffi::CString;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::os::raw::{c_char, c_void};
use std::ptr::{self, NonNull};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;

use crate::common::enterprise_loader;
use crate::rtps::common::guid::GuidPrefix;

pub(crate) use abi::IDENTITY_LEN;

/// Limits every connection is made with.
#[derive(Debug, Clone)]
pub(crate) struct TransportSettings {
    pub idle_timeout: Option<Duration>,
    pub keepalive_interval: Option<Duration>,
    pub max_uni_streams: Option<u32>,
    pub send_window: Option<u64>,
    pub stream_receive_window: Option<u64>,
    pub receive_window: Option<u64>,
    pub initial_mtu: Option<u16>,
    pub ack_eliciting_threshold: u32,
    pub alpn: String,
}

/// Where and as whom to register with int2DDS-Bridge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BridgeTarget {
    pub addr: SocketAddr,
    pub server_name: String,
    pub domain: u32,
    pub prefix: GuidPrefix,
    /// The addresses this participant announces.
    pub advertised: Vec<SocketAddr>,
    pub name: Option<String>,
    pub peers: Vec<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct EngineSettings {
    pub transport: TransportSettings,
    /// Name a dialed peer's certificate is checked against. `None` sends the
    /// peer's address instead.
    pub server_name: Option<String>,
    pub connect_timeout: Duration,
    pub dial_retry_interval: Option<Duration>,
    pub send_queue_bytes: usize,
    /// `false` for a participant without a listener: incoming handshakes are refused.
    pub accept_connections: bool,
    /// `false` turns the socket's UDP GRO off.
    pub udp_gro: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrivateKeyKind {
    Pkcs1,
    Sec1,
    Pkcs8,
}

/// This participant's certificate and what the policy needs the handshake to
/// announce. Present exactly when the core holds a TLS policy.
pub(crate) struct Credentials {
    /// DER, leaf first.
    pub cert_chain: Vec<Vec<u8>>,
    pub private_key: Vec<u8>,
    pub key_kind: PrivateKeyKind,
    /// DER subjects a dialing peer is told its certificate may chain to.
    pub root_hint_subjects: Vec<Vec<u8>>,
    /// Generation of the policy these were taken from.
    pub generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeerSide {
    Accepted,
    Dialed,
}

/// Why the core refused a peer. The kind decides the TLS alert the engine
/// sends; the message is what the refusal reads as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub(crate) enum RejectionKind {
    NoCertificate = 0,
    BadEncoding = 1,
    Expired = 2,
    NotValidYet = 3,
    Revoked = 4,
    UnhandledCriticalExtension = 5,
    UnknownIssuer = 6,
    UnknownRevocationStatus = 7,
    ExpiredRevocationList = 8,
    BadSignature = 9,
    UnsupportedSignatureAlgorithm = 10,
    NotValidForName = 11,
    InvalidPurpose = 12,
    ApplicationVerificationFailure = 13,
    InvalidOcspResponse = 14,
    /// The core's own rule; `message` is that error's Debug form.
    Other = 15,
    /// Not about the certificate; `message` only reaches a log.
    General = 16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PeerRejection {
    pub kind: RejectionKind,
    pub message: String,
}

/// A connection that ended with a QUIC error code.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ClosedConnection<'a> {
    pub remote: SocketAddr,
    pub outbound: bool,
    pub error_code: u64,
    pub detail: &'a str,
    pub sent_by_peer: bool,
}

/// What the engine asks of the core, from any thread it runs on.
pub(crate) trait QuicHost: Send + Sync {
    fn verify_peer(
        &self,
        side: PeerSide,
        chain: &[&[u8]],
        server_name: Option<&str>,
    ) -> Result<(), PeerRejection>;

    /// After a policy change. Returns whether the peer is kept; a refusal is
    /// reported by the host itself.
    fn recheck_peer(
        &self,
        remote: SocketAddr,
        side: PeerSide,
        chain: &[&[u8]],
        server_name: Option<&str>,
    ) -> bool;

    fn policy_generation(&self) -> u64;

    fn take_forged_peers(&self) -> Vec<SocketAddr>;

    fn identity_of(&self, leaf: &[u8]) -> [u8; IDENTITY_LEN];

    /// Returns whether the close was a TLS refusal, which the host has reported.
    fn report_tls_close(&self, closed: &ClosedConnection<'_>) -> bool;

    /// The Bridge introduced `prefix`; the engine is dialing it at `targets`.
    /// Called with no engine lock held, and must not call back into the engine.
    fn peer_introduced(&self, prefix: &GuidPrefix, targets: &[SocketAddr]);

    /// The Bridge reported `prefix` gone; it was reached at `targets`.
    fn peer_left(&self, prefix: &GuidPrefix, targets: &[SocketAddr]);
}

/// What a received message carries, told by the stream it arrived on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MessageKind {
    Discovery,
    UserData,
}

/// The stream a frame goes on. Frames with the same key keep their order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum StreamKey {
    Discovery,
    Control,
    Writer([u8; 4]),
}

/// One message as received.
pub(crate) struct Delivery {
    pub stream_kind: MessageKind,
    /// RTPS locator kind of the source, as the library reports it.
    pub locator_kind: i32,
    pub data: Bytes,
    pub source: SocketAddr,
    pub peer_identity: Option<[u8; IDENTITY_LEN]>,
}

pub(crate) trait DeliverySink {
    fn deliver(&mut self, delivery: Delivery);
    fn keep_running(&self) -> bool;
}

/// Counts the engine keeps, for diagnostics and tests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct EngineStats {
    pub outbound_connections: u64,
    pub inbound_connections: u64,
    pub tracked_connections: u64,
    pub dial_attempts: u64,
    pub acks_sent: u64,
}

/// The library's engine, destroyed once the core's last handle on it goes. The
/// receive loop holds one too, so it never runs on a destroyed engine.
struct RawEngine {
    ptr: NonNull<abi::Engine>,
    entries: &'static abi::QuicEntries,
}

// SAFETY: the C contract makes every engine call safe from any thread.
unsafe impl Send for RawEngine {}
unsafe impl Sync for RawEngine {}

impl Drop for RawEngine {
    fn drop(&mut self) {
        unsafe { (self.entries.destroy)(self.ptr.as_ptr()) };
    }
}

pub(crate) struct QuicEngine {
    raw: Arc<RawEngine>,
    local_port: u16,
}

pub(crate) struct EngineLoop {
    raw: Arc<RawEngine>,
    waker: EngineWaker,
}

/// Wakes the engine's receive loop; harmless once the engine is gone.
#[derive(Clone)]
pub(crate) struct EngineWaker(Arc<RawWaker>);

struct RawWaker {
    ptr: NonNull<abi::Waker>,
    entries: &'static abi::QuicEntries,
}

unsafe impl Send for RawWaker {}
unsafe impl Sync for RawWaker {}

impl Drop for RawWaker {
    fn drop(&mut self) {
        unsafe { (self.entries.waker_release)(self.ptr.as_ptr()) };
    }
}

impl EngineWaker {
    pub(crate) fn wake(&self) -> io::Result<()> {
        unsafe { (self.0.entries.wake)(self.0.ptr.as_ptr()) };
        Ok(())
    }
}

fn quic_entries() -> io::Result<&'static abi::QuicEntries> {
    enterprise_loader::quic_entries().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::Unsupported,
            "the QUIC transport is part of the int2DDS enterprise library, which is not \
             loaded: put it next to the executable or point INT2DDS_ENTERPRISE_PATH at it",
        )
    })
}

/// Checked before any QUIC setting, so a missing library is the error reported.
pub(crate) fn require_enterprise() -> io::Result<()> {
    quic_entries().map(|_| ())
}

impl QuicEngine {
    /// Hands a bound, nonblocking socket to the engine, which owns it from here
    /// on whatever the outcome.
    pub(crate) fn open(
        socket: UdpSocket,
        settings: EngineSettings,
        credentials: Credentials,
        host: Arc<dyn QuicHost>,
    ) -> io::Result<(QuicEngine, EngineLoop)> {
        #[cfg(test)]
        pass_gate_for_tests();
        let entries = quic_entries()?;
        let local_port = socket.local_addr()?.port();
        let alpn = settings.transport.alpn.as_bytes();
        let server_name = settings
            .server_name
            .as_deref()
            .map(CString::new)
            .transpose()
            .map_err(|_| invalid("QUIC server name holds a NUL"))?;
        let config = abi::Config {
            socket: into_raw_socket(socket),
            idle_timeout_ms: millis(settings.transport.idle_timeout),
            keepalive_interval_ms: millis(settings.transport.keepalive_interval),
            max_uni_streams: optional(settings.transport.max_uni_streams.map(u64::from)),
            send_window: optional(settings.transport.send_window),
            stream_receive_window: optional(settings.transport.stream_receive_window),
            receive_window: optional(settings.transport.receive_window),
            initial_mtu: optional(settings.transport.initial_mtu.map(u64::from)),
            ack_eliciting_threshold: settings.transport.ack_eliciting_threshold,
            alpn: c_bytes(alpn),
            server_name: server_name.as_ref().map_or(ptr::null(), |name| name.as_ptr()),
            connect_timeout_ms: settings.connect_timeout.as_millis() as u64,
            dial_retry_interval_ms: millis(settings.dial_retry_interval),
            send_queue_bytes: settings.send_queue_bytes as u64,
            accept_connections: settings.accept_connections,
            udp_gro: settings.udp_gro,
        };
        let credentials = CCredentials::new(&credentials);
        let host = host_callbacks(host);
        let mut engine = ptr::null_mut();
        let mut error = no_error();
        let rc =
            unsafe { (entries.create)(&config, &credentials.raw, &host, &mut engine, &mut error) };
        let Some(engine) = NonNull::new(engine).filter(|_| rc == abi::OK) else {
            // The engine never took the host, so its context is still ours.
            unsafe { release_host(host.ctx) };
            return Err(failure(rc, &error));
        };
        let raw = Arc::new(RawEngine { ptr: engine, entries });
        let waker = NonNull::new(unsafe { (entries.waker)(engine.as_ptr()) })
            .map(|ptr| EngineWaker(Arc::new(RawWaker { ptr, entries })))
            .ok_or_else(|| io::Error::other("the QUIC engine gave no waker"))?;
        let engine_loop = EngineLoop { raw: Arc::clone(&raw), waker };
        Ok((QuicEngine { raw, local_port }, engine_loop))
    }

    pub(crate) fn local_port(&self) -> u16 {
        self.local_port
    }

    /// Never waits on the peer.
    pub(crate) fn send_stream(
        &self,
        addr: SocketAddr,
        key: StreamKey,
        data: &[u8],
    ) -> io::Result<()> {
        self.stream_call(self.raw.entries.send_stream, addr, key, data)
    }

    /// Never dials: answers over the connection the peer at `addr` opened,
    /// failing with `NotConnected` while there is none.
    pub(crate) fn reply_stream(
        &self,
        addr: SocketAddr,
        key: StreamKey,
        data: &[u8],
    ) -> io::Result<()> {
        self.stream_call(self.raw.entries.reply_stream, addr, key, data)
    }

    /// Where a send to `announced`, a locator the participant `prefix`
    /// announced, goes; `None` unless the Bridge introduced it.
    pub(crate) fn route(&self, prefix: &GuidPrefix, announced: SocketAddr) -> Option<SocketAddr> {
        // Family 0 reads back as no address should the library report a route without writing one.
        let mut out = abi::SockAddr { family: 0, port: 0, addr: [0; 16] };
        let routed = unsafe {
            (self.raw.entries.route)(
                self.raw.ptr.as_ptr(),
                prefix.as_ptr(),
                &c_addr(announced),
                &mut out,
            )
        };

        if routed {
            socket_addr(&out)
        } else {
            None
        }
    }

    pub(crate) fn is_introduced(&self, prefix: &GuidPrefix) -> bool {
        unsafe { (self.raw.entries.is_introduced)(self.raw.ptr.as_ptr(), prefix.as_ptr()) }
    }

    fn stream_call(
        &self,
        entry: abi::StreamCall,
        addr: SocketAddr,
        key: StreamKey,
        data: &[u8],
    ) -> io::Result<()> {
        let key = match key {
            StreamKey::Discovery => {
                abi::StreamKey { kind: abi::STREAM_DISCOVERY, writer_id: [0; 4] }
            }
            StreamKey::Control => abi::StreamKey { kind: abi::STREAM_CONTROL, writer_id: [0; 4] },
            StreamKey::Writer(id) => abi::StreamKey { kind: abi::STREAM_WRITER, writer_id: id },
        };
        let mut error = no_error();
        let rc = unsafe {
            entry(self.raw.ptr.as_ptr(), &c_addr(addr), &key, data.as_ptr(), data.len(), &mut error)
        };
        outcome(rc, &error)
    }

    /// Dials the Bridge and registers there, once; what it then says reaches
    /// the host through `peer_introduced` and `peer_left`.
    pub(crate) fn register_bridge(&self, target: &BridgeTarget) -> io::Result<()> {
        let c_text =
            |text: &str| CString::new(text).map_err(|_| invalid("Bridge setting holds a NUL"));
        let server_name = c_text(&target.server_name)?;
        let name = target.name.as_deref().map(c_text).transpose()?;
        let peers = target.peers.iter().map(|peer| c_text(peer)).collect::<io::Result<Vec<_>>>()?;
        let peer_ptrs: Vec<*const c_char> = peers.iter().map(|peer| peer.as_ptr()).collect();
        let advertised: Vec<abi::SockAddr> =
            target.advertised.iter().copied().map(c_addr).collect();
        let bridge = abi::Bridge {
            addr: c_addr(target.addr),
            server_name: server_name.as_ptr(),
            domain: target.domain,
            prefix: target.prefix.as_ptr(),
            advertised: advertised.as_ptr(),
            advertised_len: advertised.len(),
            name: name.as_ref().map_or(ptr::null(), |name| name.as_ptr()),
            peers: peer_ptrs.as_ptr(),
            peers_len: peer_ptrs.len(),
        };
        let mut error = no_error();
        let rc = unsafe {
            (self.raw.entries.bridge_register)(self.raw.ptr.as_ptr(), &bridge, &mut error)
        };
        outcome(rc, &error)
    }

    pub(crate) fn disconnect_peer(&self, addr: SocketAddr) {
        unsafe { (self.raw.entries.disconnect_peer)(self.raw.ptr.as_ptr(), &c_addr(addr)) };
    }

    /// New handshakes use these; connections already open keep theirs.
    pub(crate) fn replace_credentials(&self, credentials: Credentials) -> io::Result<()> {
        let credentials = CCredentials::new(&credentials);
        let mut error = no_error();
        let rc = unsafe {
            (self.raw.entries.replace_credentials)(
                self.raw.ptr.as_ptr(),
                &credentials.raw,
                &mut error,
            )
        };
        outcome(rc, &error)
    }

    /// Closes every established connection the host no longer accepts.
    pub(crate) fn recheck_peers(&self) {
        unsafe { (self.raw.entries.recheck_peers)(self.raw.ptr.as_ptr()) };
    }

    pub(crate) fn close(&self) {
        unsafe { (self.raw.entries.close)(self.raw.ptr.as_ptr()) };
    }

    pub(crate) fn stats(&self) -> EngineStats {
        let mut stats = abi::Stats::default();
        unsafe { (self.raw.entries.stats)(self.raw.ptr.as_ptr(), &mut stats) };
        EngineStats {
            outbound_connections: stats.outbound_connections,
            inbound_connections: stats.inbound_connections,
            tracked_connections: stats.tracked_connections,
            dial_attempts: stats.dial_attempts,
            acks_sent: stats.acks_sent,
        }
    }
}

impl Drop for QuicEngine {
    fn drop(&mut self) {
        self.close();
    }
}

impl EngineLoop {
    pub(crate) fn waker(&self) -> EngineWaker {
        self.waker.clone()
    }

    /// Runs until `sink` stops keeping it running or the loop fails.
    pub(crate) fn run(self, sink: &mut dyn DeliverySink) -> io::Result<()> {
        let mut sink: &mut dyn DeliverySink = sink;
        let c_sink = abi::Sink {
            ctx: (&mut sink as *mut &mut dyn DeliverySink).cast(),
            deliver: Some(deliver),
            keep_running: Some(keep_running),
        };
        let mut error = no_error();
        let rc = unsafe { (self.raw.entries.run)(self.raw.ptr.as_ptr(), &c_sink, &mut error) };
        outcome(rc, &error)
    }
}

/// The library refuses an engine until the license gate has allowed a
/// participant, which unit tests make no participant to do.
#[cfg(test)]
fn pass_gate_for_tests() {
    static GATE: std::sync::Once = std::sync::Once::new();
    GATE.call_once(|| {
        let _ = enterprise_loader::participant_gate();
    });
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.to_string())
}

fn no_error() -> abi::Error {
    abi::Error { kind: 0, message: [0; abi::MESSAGE_CAP] }
}

fn read_message(message: &[c_char; abi::MESSAGE_CAP]) -> String {
    let bytes: Vec<u8> = message.iter().take_while(|&&c| c != 0).map(|&c| c as u8).collect();
    String::from_utf8_lossy(&bytes).into_owned()
}

fn write_message(out: &mut [c_char; abi::MESSAGE_CAP], text: &str) {
    let mut end = text.len().min(abi::MESSAGE_CAP - 1);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    for (slot, byte) in out.iter_mut().zip(&text.as_bytes()[..end]) {
        *slot = *byte as c_char;
    }
    out[end] = 0;
}

fn failure(rc: i32, error: &abi::Error) -> io::Error {
    match rc {
        abi::ERR_IO => {
            let kind = match error.kind {
                abi::KIND_INVALID_INPUT => io::ErrorKind::InvalidInput,
                abi::KIND_ADDR_IN_USE => io::ErrorKind::AddrInUse,
                abi::KIND_CONNECTION_ABORTED => io::ErrorKind::ConnectionAborted,
                abi::KIND_UNSUPPORTED => io::ErrorKind::Unsupported,
                abi::KIND_NOT_CONNECTED => io::ErrorKind::NotConnected,
                abi::KIND_WOULD_BLOCK => io::ErrorKind::WouldBlock,
                _ => io::ErrorKind::Other,
            };
            io::Error::new(kind, read_message(&error.message))
        }
        abi::ERR_LICENSE => io::Error::new(
            io::ErrorKind::PermissionDenied,
            "the enterprise library refuses QUIC until the license gate has allowed a participant",
        ),
        rc => io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("QUIC engine call refused (code {rc})"),
        ),
    }
}

fn outcome(rc: i32, error: &abi::Error) -> io::Result<()> {
    match rc {
        abi::OK => Ok(()),
        rc => Err(failure(rc, error)),
    }
}

fn optional(value: Option<u64>) -> abi::OptU64 {
    abi::OptU64 { set: value.is_some(), value: value.unwrap_or(0) }
}

fn millis(value: Option<Duration>) -> abi::OptU64 {
    optional(value.map(|d| d.as_millis() as u64))
}

fn c_bytes(data: &[u8]) -> abi::Bytes {
    abi::Bytes { data: data.as_ptr(), len: data.len() }
}

/// `len` bytes at `data`, or none when the library passed no data.
unsafe fn slice<'a>(data: *const u8, len: usize) -> &'a [u8] {
    match data.is_null() {
        true => &[],
        false => std::slice::from_raw_parts(data, len),
    }
}

fn c_addr(addr: SocketAddr) -> abi::SockAddr {
    let mut bytes = [0u8; 16];
    let family = match addr.ip() {
        IpAddr::V4(v4) => {
            bytes[..4].copy_from_slice(&v4.octets());
            4
        }
        IpAddr::V6(v6) => {
            bytes.copy_from_slice(&v6.octets());
            6
        }
    };
    abi::SockAddr { family, port: addr.port(), addr: bytes }
}

fn socket_addr(addr: &abi::SockAddr) -> Option<SocketAddr> {
    let ip = match addr.family {
        4 => IpAddr::V4(Ipv4Addr::new(addr.addr[0], addr.addr[1], addr.addr[2], addr.addr[3])),
        6 => IpAddr::V6(Ipv6Addr::from(addr.addr)),
        _ => return None,
    };
    Some(SocketAddr::new(ip, addr.port))
}

#[cfg(unix)]
fn into_raw_socket(socket: UdpSocket) -> usize {
    use std::os::fd::IntoRawFd;
    socket.into_raw_fd() as usize
}

#[cfg(windows)]
fn into_raw_socket(socket: UdpSocket) -> usize {
    use std::os::windows::io::IntoRawSocket;
    socket.into_raw_socket() as usize
}

/// Credentials as the C ABI reads them, borrowing the buffers of `owned`.
struct CCredentials {
    raw: abi::Credentials,
    _chain: Vec<abi::Bytes>,
    _hints: Vec<abi::Bytes>,
}

impl CCredentials {
    fn new(owned: &Credentials) -> Self {
        let chain: Vec<abi::Bytes> = owned.cert_chain.iter().map(|der| c_bytes(der)).collect();
        let hints: Vec<abi::Bytes> =
            owned.root_hint_subjects.iter().map(|der| c_bytes(der)).collect();
        let raw = abi::Credentials {
            cert_chain: chain.as_ptr(),
            cert_chain_len: chain.len(),
            private_key: c_bytes(&owned.private_key),
            key_kind: match owned.key_kind {
                PrivateKeyKind::Pkcs1 => abi::KEY_PKCS1,
                PrivateKeyKind::Sec1 => abi::KEY_SEC1,
                PrivateKeyKind::Pkcs8 => abi::KEY_PKCS8,
            },
            root_hint_subjects: hints.as_ptr(),
            root_hint_subjects_len: hints.len(),
            generation: owned.generation,
        };
        CCredentials { raw, _chain: chain, _hints: hints }
    }
}

// ── Callbacks the library makes into the core ───────────────────────────────

/// `ctx` is a boxed `Arc<dyn QuicHost>`, freed by `release_host`.
fn host_callbacks(host: Arc<dyn QuicHost>) -> abi::Host {
    abi::Host {
        ctx: Box::into_raw(Box::new(host)).cast(),
        verify_peer: Some(verify_peer),
        recheck_peer: Some(recheck_peer),
        policy_generation: Some(policy_generation),
        take_forged_peers: Some(take_forged_peers),
        identity_of: Some(identity_of),
        report_tls_close: Some(report_tls_close),
        peer_introduced: Some(peer_introduced),
        peer_left: Some(peer_left),
        release: Some(release_host),
    }
}

unsafe fn host<'a>(ctx: *mut c_void) -> &'a dyn QuicHost {
    &**ctx.cast::<Arc<dyn QuicHost>>()
}

unsafe fn chain<'a>(chain: *const abi::Bytes, len: usize) -> Vec<&'a [u8]> {
    match chain.is_null() {
        true => Vec::new(),
        false => {
            std::slice::from_raw_parts(chain, len).iter().map(|c| slice(c.data, c.len)).collect()
        }
    }
}

unsafe fn side(side: i32) -> PeerSide {
    match side {
        abi::PEER_DIALED => PeerSide::Dialed,
        _ => PeerSide::Accepted,
    }
}

unsafe fn name<'a>(server_name: *const c_char) -> Option<&'a str> {
    match server_name.is_null() {
        true => None,
        false => std::ffi::CStr::from_ptr(server_name).to_str().ok(),
    }
}

unsafe extern "C" fn verify_peer(
    ctx: *mut c_void,
    peer_side: i32,
    peer_chain: *const abi::Bytes,
    chain_len: usize,
    server_name: *const c_char,
    out: *mut abi::Rejection,
) -> i32 {
    let chain = chain(peer_chain, chain_len);
    match host(ctx).verify_peer(side(peer_side), &chain, name(server_name)) {
        Ok(()) => 0,
        Err(rejection) => {
            if let Some(out) = out.as_mut() {
                out.kind = rejection.kind as i32;
                write_message(&mut out.message, &rejection.message);
            }
            1
        }
    }
}

unsafe extern "C" fn recheck_peer(
    ctx: *mut c_void,
    remote: *const abi::SockAddr,
    peer_side: i32,
    peer_chain: *const abi::Bytes,
    chain_len: usize,
    server_name: *const c_char,
) -> bool {
    let Some(remote) = remote.as_ref().and_then(socket_addr) else { return true };
    let chain = chain(peer_chain, chain_len);
    host(ctx).recheck_peer(remote, side(peer_side), &chain, name(server_name))
}

unsafe extern "C" fn policy_generation(ctx: *mut c_void) -> u64 {
    host(ctx).policy_generation()
}

unsafe extern "C" fn take_forged_peers(
    ctx: *mut c_void,
    visit: abi::AddrVisitor,
    visit_ctx: *mut c_void,
) {
    let Some(visit) = visit else { return };
    for addr in host(ctx).take_forged_peers() {
        visit(visit_ctx, &c_addr(addr));
    }
}

unsafe extern "C" fn identity_of(ctx: *mut c_void, leaf: *const u8, len: usize, out: *mut u8) {
    let identity = host(ctx).identity_of(slice(leaf, len));
    ptr::copy_nonoverlapping(identity.as_ptr(), out, IDENTITY_LEN);
}

unsafe extern "C" fn report_tls_close(ctx: *mut c_void, closed: *const abi::Closed) -> bool {
    let Some(closed) = closed.as_ref() else { return false };
    let Some(remote) = socket_addr(&closed.remote) else { return false };
    let detail = String::from_utf8_lossy(slice(closed.detail.data, closed.detail.len));
    host(ctx).report_tls_close(&ClosedConnection {
        remote,
        outbound: closed.outbound,
        error_code: closed.error_code,
        detail: &detail,
        sent_by_peer: closed.sent_by_peer,
    })
}

unsafe fn targets_of(targets: *const abi::SockAddr, len: usize) -> Vec<SocketAddr> {
    match targets.is_null() {
        true => Vec::new(),
        false => std::slice::from_raw_parts(targets, len).iter().filter_map(socket_addr).collect(),
    }
}

unsafe extern "C" fn peer_introduced(
    ctx: *mut c_void,
    prefix: *const u8,
    targets: *const abi::SockAddr,
    targets_len: usize,
) {
    host(ctx).peer_introduced(&*prefix.cast::<GuidPrefix>(), &targets_of(targets, targets_len));
}

unsafe extern "C" fn peer_left(
    ctx: *mut c_void,
    prefix: *const u8,
    targets: *const abi::SockAddr,
    targets_len: usize,
) {
    host(ctx).peer_left(&*prefix.cast::<GuidPrefix>(), &targets_of(targets, targets_len));
}

unsafe extern "C" fn release_host(ctx: *mut c_void) {
    drop(Box::from_raw(ctx.cast::<Arc<dyn QuicHost>>()));
}

/// `ctx` is the `&mut dyn DeliverySink` of a running `EngineLoop::run`.
unsafe fn sink<'a>(ctx: *mut c_void) -> &'a mut dyn DeliverySink {
    *ctx.cast::<&mut dyn DeliverySink>()
}

unsafe extern "C" fn deliver(ctx: *mut c_void, delivery: *const abi::Delivery) {
    let Some(delivery) = delivery.as_ref() else { return };
    let Some(source) = socket_addr(&delivery.source) else { return };
    let stream_kind = match delivery.stream_kind {
        0 => MessageKind::Discovery,
        _ => MessageKind::UserData,
    };
    sink(ctx).deliver(Delivery {
        stream_kind,
        locator_kind: delivery.locator_kind,
        data: Bytes::copy_from_slice(slice(delivery.data.data, delivery.data.len)),
        source,
        peer_identity: delivery.has_peer_identity.then_some(delivery.peer_identity),
    });
}

unsafe extern "C" fn keep_running(ctx: *mut c_void) -> bool {
    sink(ctx).keep_running()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_survives_the_trip_through_the_abi() {
        for addr in ["127.0.0.1:7410", "[::1]:7411"] {
            let addr: SocketAddr = addr.parse().unwrap();
            assert_eq!(socket_addr(&c_addr(addr)), Some(addr));
        }
    }

    #[test]
    fn a_message_is_cut_on_a_character_boundary() {
        let mut buffer = [0 as c_char; abi::MESSAGE_CAP];
        write_message(&mut buffer, &"가".repeat(abi::MESSAGE_CAP));
        let read = read_message(&buffer);
        assert!(read.len() < abi::MESSAGE_CAP && read.chars().all(|c| c == '가'));
    }

    /// A frame the library had no room for comes back as `WouldBlock`, as TCP's does,
    /// so a reliable writer sends it again instead of counting it lost.
    #[test]
    fn a_frame_the_library_had_no_room_for_comes_back_as_would_block() {
        let error = abi::Error { kind: abi::KIND_WOULD_BLOCK, message: [0; abi::MESSAGE_CAP] };

        assert_eq!(failure(abi::ERR_IO, &error).kind(), io::ErrorKind::WouldBlock);
    }

    #[test]
    fn rejection_kinds_carry_the_numbers_the_library_reads() {
        assert_eq!(RejectionKind::NoCertificate as i32, 0);
        assert_eq!(RejectionKind::Revoked as i32, 4);
        assert_eq!(RejectionKind::Other as i32, 15);
        assert_eq!(RejectionKind::General as i32, 16);
    }

    const B: GuidPrefix = [0x01, 0x19, 1, 1, 1, 1, 1, 1, 0, 0, 0, 1];

    type Calls = std::sync::Mutex<Vec<(GuidPrefix, Vec<SocketAddr>)>>;

    #[derive(Default)]
    struct RecordingHost {
        introduced: Calls,
        left: Calls,
    }

    impl QuicHost for RecordingHost {
        fn verify_peer(
            &self,
            _: PeerSide,
            _: &[&[u8]],
            _: Option<&str>,
        ) -> Result<(), PeerRejection> {
            Ok(())
        }
        fn recheck_peer(&self, _: SocketAddr, _: PeerSide, _: &[&[u8]], _: Option<&str>) -> bool {
            true
        }
        fn policy_generation(&self) -> u64 {
            0
        }
        fn take_forged_peers(&self) -> Vec<SocketAddr> {
            Vec::new()
        }
        fn identity_of(&self, _: &[u8]) -> [u8; IDENTITY_LEN] {
            [0; IDENTITY_LEN]
        }
        fn report_tls_close(&self, _: &ClosedConnection<'_>) -> bool {
            false
        }
        fn peer_introduced(&self, prefix: &GuidPrefix, targets: &[SocketAddr]) {
            self.introduced.lock().unwrap().push((*prefix, targets.to_vec()));
        }
        fn peer_left(&self, prefix: &GuidPrefix, targets: &[SocketAddr]) {
            self.left.lock().unwrap().push((*prefix, targets.to_vec()));
        }
    }

    fn targets() -> Vec<SocketAddr> {
        vec!["203.0.113.1:7410".parse().unwrap(), "10.0.2.2:7410".parse().unwrap()]
    }

    /// The library calls back through the table the core handed it; the
    /// callback must reach the host with the prefix and addresses intact.
    #[test]
    fn the_bridge_callbacks_reach_the_host_through_the_abi() {
        let host = Arc::new(RecordingHost::default());
        let callbacks = host_callbacks(host.clone());
        let c_targets: Vec<abi::SockAddr> = targets().into_iter().map(c_addr).collect();

        unsafe {
            let introduced = callbacks.peer_introduced.expect("set");
            introduced(callbacks.ctx, B.as_ptr(), c_targets.as_ptr(), c_targets.len());
            let left = callbacks.peer_left.expect("set");
            left(callbacks.ctx, B.as_ptr(), c_targets.as_ptr(), c_targets.len());
            callbacks.release.expect("set")(callbacks.ctx);
        }

        assert_eq!(*host.introduced.lock().unwrap(), vec![(B, targets())]);
        assert_eq!(*host.left.lock().unwrap(), vec![(B, targets())]);
    }

    #[test]
    fn an_introduction_without_addresses_reaches_the_host() {
        let host = Arc::new(RecordingHost::default());
        let callbacks = host_callbacks(host.clone());

        unsafe {
            callbacks.peer_introduced.expect("set")(callbacks.ctx, B.as_ptr(), ptr::null(), 0);
            callbacks.release.expect("set")(callbacks.ctx);
        }

        assert_eq!(*host.introduced.lock().unwrap(), vec![(B, Vec::new())]);
    }
}
