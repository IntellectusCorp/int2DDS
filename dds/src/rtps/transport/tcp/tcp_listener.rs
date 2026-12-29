use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use log::{error, log, warn};
use mio::Token;

use crate::rtps::transport::framing::{
    Frame, FrameBufferPool, FrameKind, FrameReadState, ReadOutcome,
};
use crate::rtps::transport::tcp::connection_registry::{ConnectionRegistry, TcpSocketTuning};
use crate::rtps::transport::tcp::sync_connection::OutboundConnection;
use crate::rtps::transport::tls::identity::{identity_from_cert, IDENTITY_LEN};
use crate::rtps::transport::tls::policy::{TlsPolicyHandle, VerifiedPeer};
use crate::rtps::transport::tls::rejection::{rejection_reason, TlsRejectionReason};
use crate::rtps::transport::tokens::ListenerToken;

const FIRST_CONNECTION_TOKEN: usize = 100_000;

pub(crate) struct IncomingTcpMessage {
    pub(crate) data: bytes::Bytes,
    pub(crate) source: SocketAddr,
    pub(crate) kind: FrameKind,
    pub(crate) peer_identity: Option<[u8; IDENTITY_LEN]>,
}

enum ConnectionIo {
    /// A TLS connection still in its handshake, on which nothing may be sent.
    Handshaking {
        stream: mio::net::TcpStream,
        tls: Box<rustls::ServerConnection>,
    },
    Open(Arc<OutboundConnection>),
}

struct TcpReadConnection {
    io: Option<ConnectionIo>,
    source: SocketAddr,
    frame_state: FrameReadState,
    /// Opened by this participant rather than accepted, so a close has to
    /// reach the sender that dials it again.
    opened_here: bool,
    /// Generation of the policy the handshake follows.
    tls_generation: u64,
    tls_handshake_deadline: Option<Instant>,
    first_frame_deadline: Option<Instant>,
    peer_identity: Option<[u8; IDENTITY_LEN]>,
    peer: Option<VerifiedPeer>,
}

impl TcpReadConnection {
    fn io_mut(&mut self) -> &mut ConnectionIo {
        self.io.as_mut().expect("connection io is only moved while it is replaced")
    }

    fn deregister(&mut self, registry: &mio::Registry) -> io::Result<()> {
        match self.io_mut() {
            ConnectionIo::Handshaking { stream, .. } => registry.deregister(stream),
            ConnectionIo::Open(connection) => connection.deregister(registry),
        }
    }

    fn shutdown(&mut self) {
        match self.io_mut() {
            ConnectionIo::Handshaking { stream, .. } => {
                let _ = stream.shutdown(std::net::Shutdown::Both);
            }
            ConnectionIo::Open(connection) => connection.close(),
        }
    }
}

/// A connection a peer opened becomes usable for replies.
fn open_accepted(
    shared: Option<&Arc<ConnectionRegistry>>,
    send_queue_bytes: usize,
    stream: mio::net::TcpStream,
    tls: Option<rustls::ServerConnection>,
    source: SocketAddr,
) -> Arc<OutboundConnection> {
    let connection = Arc::new(OutboundConnection::accepted(stream, tls, send_queue_bytes));
    if let Some(shared) = shared {
        shared.add_accepted(source, Arc::clone(&connection));
    }
    connection
}

pub(crate) struct TcpListener {
    port: u16,
    /// Absent on a participant that only dials out: it then reads just the
    /// connections it opened itself.
    socket: Option<mio::net::TcpListener>,
    shared: Option<Arc<ConnectionRegistry>>,
    connections: HashMap<Token, TcpReadConnection>,
    next_connection_token: usize,
    buffer_pool: Arc<FrameBufferPool>,
    ready_frames: Vec<Frame>,
    ready_messages: VecDeque<IncomingTcpMessage>,
    tuning: TcpSocketTuning,
    tls_policy: Option<Arc<TlsPolicyHandle>>,
    /// The policy generation the established connections were last judged by.
    checked_generation: u64,
    tls_handshake_timeout: Duration,
    first_frame_timeout: Duration,
}

impl TcpListener {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        port: u16,
        tuning: TcpSocketTuning,
        tls_policy: Option<Arc<TlsPolicyHandle>>,
        tls_handshake_timeout: Duration,
        first_frame_timeout: Duration,
    ) -> io::Result<Self> {
        let address = SocketAddr::from((Ipv4Addr::UNSPECIFIED, port));
        let socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None)?;
        #[cfg(unix)]
        socket.set_reuse_address(true)?;
        if let Some(size) = tuning.so_rcvbuf {
            socket.set_recv_buffer_size(size)?;
        }
        socket.set_nonblocking(true)?;
        socket.bind(&address.into())?;
        socket.listen(128)?;

        let std_listener = std::net::TcpListener::from(socket);
        let actual_port = std_listener.local_addr()?.port();
        let socket = mio::net::TcpListener::from_std(std_listener);

        Ok(Self {
            port: actual_port,
            socket: Some(socket),
            shared: None,
            connections: HashMap::new(),
            next_connection_token: FIRST_CONNECTION_TOKEN,
            buffer_pool: FrameBufferPool::new(),
            ready_frames: Vec::new(),
            ready_messages: VecDeque::new(),
            tuning,
            tls_policy,
            checked_generation: 0,
            tls_handshake_timeout,
            first_frame_timeout,
        })
    }

    /// A listener that accepts nothing and reads only the connections this
    /// participant opened and handed over.
    pub(crate) fn without_socket(
        tuning: TcpSocketTuning,
        tls_handshake_timeout: Duration,
        first_frame_timeout: Duration,
    ) -> Self {
        Self {
            port: 0,
            socket: None,
            shared: None,
            connections: HashMap::new(),
            next_connection_token: FIRST_CONNECTION_TOKEN,
            buffer_pool: FrameBufferPool::new(),
            ready_frames: Vec::new(),
            ready_messages: VecDeque::new(),
            tuning,
            tls_policy: None,
            checked_generation: 0,
            tls_handshake_timeout,
            first_frame_timeout,
        }
    }

    /// Share usable connections with the sender: accepted ones to reply on,
    /// and the handed-over ones it opened to be read here.
    pub(crate) fn share_connections_with(&mut self, shared: Arc<ConnectionRegistry>) {
        self.shared = Some(shared);
    }

    pub(crate) fn port(&self) -> u16 {
        self.port
    }

    pub(crate) fn connection_count(&self) -> usize {
        self.connections.len()
    }

    pub(crate) fn register(&mut self, registry: &mio::Registry) -> io::Result<Token> {
        let token = ListenerToken::Tcp(self.port).to_mio();
        if let Some(socket) = self.socket.as_mut() {
            registry.register(socket, token, mio::Interest::READABLE)?;
        }
        Ok(token)
    }

    /// Start reading the connections handed over since the last call, and
    /// report their tokens so what already arrived on them is read at once.
    pub(crate) fn take_handed_over(&mut self, registry: &mio::Registry) -> Vec<Token> {
        let Some(shared) = self.shared.as_ref() else {
            return Vec::new();
        };
        let mut tokens = Vec::new();
        for connection in shared.take_handed_over() {
            let source = match connection.peer_addr() {
                Ok(source) => source,
                Err(error) => {
                    warn!("TCP connection handed over without a peer: {error}");
                    connection.close();
                    continue;
                }
            };
            let token = Token(self.next_connection_token);
            self.next_connection_token += 1;
            if let Err(error) = connection.register(registry, token, mio::Interest::READABLE) {
                warn!("TCP connection to {source} could not be registered: {error}");
                connection.close();
                continue;
            }
            let peer_identity = connection
                .verified_peer()
                .and_then(|peer| peer.chain.first())
                .map(identity_from_cert);
            self.connections.insert(
                token,
                TcpReadConnection {
                    io: Some(ConnectionIo::Open(connection)),
                    source,
                    frame_state: FrameReadState::default(),
                    opened_here: true,
                    tls_generation: 0,
                    tls_handshake_deadline: None,
                    first_frame_deadline: None,
                    peer_identity,
                    peer: None,
                },
            );
            tokens.push(token);
        }
        tokens
    }

    /// Stop reading a connection and close it, so neither a reply nor the
    /// sender's next frame goes out on a stream nobody reads anymore.
    fn drop_connection(
        &mut self,
        token: &Token,
        registry: &mio::Registry,
    ) -> Option<TcpReadConnection> {
        let mut connection = self.connections.remove(token)?;
        let _ = connection.deregister(registry);
        connection.shutdown();
        if let (Some(shared), Some(ConnectionIo::Open(open))) = (&self.shared, &connection.io) {
            if !connection.opened_here {
                shared.remove_accepted(connection.source, open);
            }
        }
        Some(connection)
    }

    pub(crate) fn accept_ready(&mut self, registry: &mio::Registry) -> io::Result<usize> {
        let mut accepted_count = 0;
        loop {
            let Some(socket) = self.socket.as_ref() else {
                return Ok(accepted_count);
            };
            let (mut stream, source) = match socket.accept() {
                Ok(accepted) => accepted,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    return Ok(accepted_count);
                }
                Err(error) if error.kind() == io::ErrorKind::ConnectionAborted => {
                    warn!("TCP accept dropped a pending connection: {error}");
                    continue;
                }
                Err(error) => {
                    warn!("TCP accept failed: {error}");
                    return Ok(accepted_count);
                }
            };

            let _ = stream.set_nodelay(self.tuning.nodelay);
            if let Some(size) = self.tuning.so_rcvbuf {
                let _ = socket2::SockRef::from(&stream).set_recv_buffer_size(size);
            }
            if let Some(size) = self.tuning.so_sndbuf {
                let _ = socket2::SockRef::from(&stream).set_send_buffer_size(size);
            }
            if let Some(timeout) = self.tuning.unacked_timeout {
                #[cfg(any(target_os = "linux", target_os = "android"))]
                {
                    let _ = socket2::SockRef::from(&stream).set_tcp_user_timeout(Some(timeout));
                }
                #[cfg(target_os = "macos")]
                {
                    use std::os::unix::io::AsRawFd;

                    const TCP_RXT_CONNDROPTIME: libc::c_int = 0x80;
                    let seconds = timeout.as_secs().max(1) as libc::c_int;
                    unsafe {
                        libc::setsockopt(
                            stream.as_raw_fd(),
                            libc::IPPROTO_TCP,
                            TCP_RXT_CONNDROPTIME,
                            &seconds as *const _ as *const libc::c_void,
                            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                        );
                    }
                }
                #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
                {
                    let _ = timeout;
                }
            }
            if let Some(keepalive) = self.tuning.keepalive {
                #[cfg(any(
                    target_os = "linux",
                    target_os = "android",
                    target_os = "macos",
                    target_os = "windows"
                ))]
                {
                    let params = socket2::TcpKeepalive::new()
                        .with_time(keepalive.time)
                        .with_interval(keepalive.interval);
                    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
                    let params = params.with_retries(keepalive.retries);
                    let _ = socket2::SockRef::from(&stream).set_tcp_keepalive(&params);
                }
                #[cfg(not(any(
                    target_os = "linux",
                    target_os = "android",
                    target_os = "macos",
                    target_os = "windows"
                )))]
                {
                    let _ = keepalive;
                }
            }

            let now = Instant::now();
            let (tls, tls_generation) = match &self.tls_policy {
                Some(policy) => {
                    let policy = policy.current();
                    match rustls::ServerConnection::new(Arc::clone(&policy.server)) {
                        Ok(session) => (Some(session), policy.generation),
                        Err(error) => {
                            error!("TCP TLS session setup for {source} failed: {error}");
                            continue;
                        }
                    }
                }
                None => (None, 0),
            };
            let interest = if tls.is_some() {
                mio::Interest::READABLE.add(mio::Interest::WRITABLE)
            } else {
                mio::Interest::READABLE
            };
            let token = Token(self.next_connection_token);
            self.next_connection_token += 1;
            if let Err(error) = registry.register(&mut stream, token, interest) {
                warn!("TCP connection from {source} could not be registered: {error}");
                continue;
            }

            let tls_handshake_deadline = tls.as_ref().map(|_| now + self.tls_handshake_timeout);
            let first_frame_deadline = tls.is_none().then_some(now + self.first_frame_timeout);
            let io = match tls {
                Some(tls) => ConnectionIo::Handshaking { stream, tls: Box::new(tls) },
                None => ConnectionIo::Open(open_accepted(
                    self.shared.as_ref(),
                    self.tuning.send_queue_bytes,
                    stream,
                    None,
                    source,
                )),
            };
            self.connections.insert(
                token,
                TcpReadConnection {
                    io: Some(io),
                    source,
                    frame_state: FrameReadState::default(),
                    opened_here: false,
                    tls_generation,
                    tls_handshake_deadline,
                    first_frame_deadline,
                    peer_identity: None,
                    peer: None,
                },
            );
            accepted_count += 1;
        }
    }

    pub(crate) fn get_message(
        &mut self,
        token: Token,
        registry: &mio::Registry,
    ) -> io::Result<Option<IncomingTcpMessage>> {
        if let Some(message) = self.ready_messages.pop_front() {
            return Ok(Some(message));
        }

        self.ready_frames.clear();
        let now = Instant::now();
        let pool = Arc::clone(&self.buffer_pool);
        let first_frame_timeout = self.first_frame_timeout;
        let tls_policy = self.tls_policy.as_deref();
        let Some(connection) = self.connections.get_mut(&token) else {
            return Ok(None);
        };
        let source = connection.source;

        let mut handshake_done = false;
        let read_result = if connection
            .tls_handshake_deadline
            .is_some_and(|deadline| deadline <= now)
        {
            Err(io::Error::new(io::ErrorKind::TimedOut, "TLS handshake timed out"))
        } else if connection.first_frame_deadline.is_some_and(|deadline| deadline <= now) {
            Err(io::Error::new(io::ErrorKind::TimedOut, "first TCP frame timed out"))
        } else {
            let io =
                connection.io.as_mut().expect("connection io is only moved while it is replaced");
            match io {
                ConnectionIo::Handshaking { stream, tls } => {
                    let was_handshaking = tls.is_handshaking();
                    let result = {
                        let mut stream = rustls::Stream::new(&mut **tls, stream);
                        connection.frame_state.read_available(
                            &mut stream,
                            &pool,
                            &mut self.ready_frames,
                        )
                    };
                    if was_handshaking && !tls.is_handshaking() {
                        connection.peer_identity = tls
                            .peer_certificates()
                            .and_then(|chain| chain.first())
                            .map(identity_from_cert);
                        connection.peer = tls.peer_certificates().map(|chain| VerifiedPeer {
                            chain: chain.to_vec(),
                            generation: connection.tls_generation,
                        });
                        connection.tls_handshake_deadline = None;
                        connection.first_frame_deadline = Some(now + first_frame_timeout);
                        let interest = if tls.wants_write() {
                            mio::Interest::READABLE.add(mio::Interest::WRITABLE)
                        } else {
                            mio::Interest::READABLE
                        };
                        // A reload while the handshake ran was judged without this peer.
                        let refused = tls_policy
                            .map(|handle| handle.current())
                            .filter(|policy| policy.generation != connection.tls_generation)
                            .and_then(|policy| {
                                let chain = connection.peer.as_ref().map(|peer| &peer.chain[..]);
                                policy.check_accepted_peer(chain.unwrap_or_default()).err()
                            });
                        match refused {
                            Some(error) => {
                                // Frames decrypted alongside the last handshake
                                // message come from a peer that is now refused.
                                self.ready_frames.clear();
                                Err(io::Error::new(io::ErrorKind::InvalidData, error))
                            }
                            None => match registry.reregister(stream, token, interest) {
                                Ok(()) => {
                                    handshake_done = true;
                                    result
                                }
                                Err(error) => Err(error),
                            },
                        }
                    } else {
                        result
                    }
                }
                ConnectionIo::Open(open) => {
                    open.read_frames(&mut connection.frame_state, &pool, &mut self.ready_frames)
                }
            }
        };

        if handshake_done {
            if let Some(ConnectionIo::Handshaking { stream, tls }) = connection.io.take() {
                connection.io = Some(ConnectionIo::Open(open_accepted(
                    self.shared.as_ref(),
                    self.tuning.send_queue_bytes,
                    stream,
                    Some(*tls),
                    source,
                )));
            }
        }
        if !self.ready_frames.is_empty() {
            connection.first_frame_deadline = None;
        }
        if let Err(error) = &read_result {
            if let Some(reason) = rejection_reason(error) {
                log!(
                    reason.level_when_accepting(),
                    "TLS handshake from {source} rejected: {reason} ({error})"
                );
            }
        }
        let terminal = matches!(read_result, Ok(ReadOutcome::Closed) | Err(_));
        for frame in self.ready_frames.drain(..) {
            self.ready_messages.push_back(IncomingTcpMessage {
                data: frame.payload,
                source,
                kind: frame.kind,
                peer_identity: connection.peer_identity,
            });
        }
        if terminal {
            self.drop_connection(&token, registry);
        }

        if let Some(message) = self.ready_messages.pop_front() {
            return Ok(Some(message));
        }
        match read_result {
            // A frame limit is only reached on a frame, which went out above.
            Ok(ReadOutcome::WouldBlock | ReadOutcome::Closed | ReadOutcome::FrameLimit) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn expire_connections(&mut self, registry: &mio::Registry, now: Instant) -> usize {
        let expired_tokens: Vec<_> = self
            .connections
            .iter()
            .filter_map(|(token, connection)| {
                let expired =
                    connection.tls_handshake_deadline.is_some_and(|deadline| deadline <= now)
                        || connection.first_frame_deadline.is_some_and(|deadline| deadline <= now);
                expired.then_some(*token)
            })
            .collect();

        for token in &expired_tokens {
            if let Some(connection) = self.drop_connection(token, registry) {
                if connection.tls_handshake_deadline.is_some() {
                    warn!("TLS handshake from {} timed out", connection.source);
                }
            }
        }
        expired_tokens.len()
    }

    fn close_forged_peers(&mut self, registry: &mio::Registry) {
        let Some(policy) = &self.tls_policy else {
            return;
        };
        for address in policy.take_forged_peers() {
            let token = self
                .connections
                .iter()
                .find_map(|(token, connection)| (connection.source == address).then_some(*token));
            if let Some(token) = token {
                self.drop_connection(&token, registry);
            }
            self.ready_messages.retain(|message| message.source != address);
        }
    }

    /// Closes every established TLS connection caught forging its identity, or
    /// whose peer the policy in force no longer accepts. Cheap to call on every
    /// poll, since the connections are judged only once per reload.
    pub(crate) fn recheck_tls_peers(&mut self, registry: &mio::Registry) {
        self.close_forged_peers(registry);
        let Some(handle) = &self.tls_policy else {
            return;
        };
        let policy = handle.current();
        if policy.generation == self.checked_generation {
            return;
        }
        self.checked_generation = policy.generation;
        let refused: Vec<_> = self
            .connections
            .iter()
            .filter_map(|(token, connection)| {
                let chain = &connection.peer.as_ref()?.chain;
                policy.check_accepted_peer(chain).err().map(|error| (*token, error))
            })
            .collect();
        for (token, error) in refused {
            let Some(connection) = self.drop_connection(&token, registry) else {
                continue;
            };
            let error = io::Error::new(io::ErrorKind::InvalidData, error);
            let reason = rejection_reason(&error).unwrap_or(TlsRejectionReason::InvalidCertificate);
            log!(
                reason.level(),
                "TLS peer {} fails the reloaded policy: {reason} ({error})",
                connection.source
            );
        }
    }

    pub(crate) fn deregister_all(&mut self, registry: &mio::Registry) -> io::Result<()> {
        let mut first_error = None;
        let tokens: Vec<Token> = self.connections.keys().copied().collect();
        for token in tokens {
            if let Some(connection) = self.connections.get_mut(&token) {
                if let Err(error) = connection.deregister(registry) {
                    first_error.get_or_insert(error);
                }
            }
            self.drop_connection(&token, registry);
        }
        if let Some(socket) = self.socket.as_mut() {
            if let Err(error) = registry.deregister(socket) {
                first_error.get_or_insert(error);
            }
        }
        self.ready_frames.clear();
        self.ready_messages.clear();

        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::io::Write;
    use std::net::Shutdown;

    use mio::{Events, Poll};

    use crate::rtps::transport::framing::{test_framed, test_message};
    use crate::rtps::transport::tcp::sync_connection::{OutboundConnection, SendOutcome};
    use crate::rtps::transport::tls::client::TlsClient;
    use crate::rtps::transport::tls::TlsConfig;

    #[test]
    fn bind_creates_a_pollable_nonblocking_listener() {
        let mut listener = TcpListener::new(
            0,
            TcpSocketTuning::default(),
            None,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        assert_ne!(listener.port, 0);
        assert!(listener.connections.is_empty());
        assert!(listener.ready_frames.is_empty());
        assert!(listener.ready_messages.is_empty());

        let mut poll = Poll::new().unwrap();
        let token = listener.register(poll.registry()).unwrap();

        let client =
            std::net::TcpStream::connect(SocketAddr::from((Ipv4Addr::LOCALHOST, listener.port)))
                .unwrap();
        let mut events = Events::with_capacity(4);
        poll.poll(&mut events, Some(Duration::from_secs(1))).unwrap();
        assert!(events.iter().any(|event| event.token() == token && event.is_readable()));

        let (accepted, source) = listener.socket.as_ref().unwrap().accept().unwrap();
        assert_eq!(source.ip(), Ipv4Addr::LOCALHOST);

        listener.deregister_all(poll.registry()).unwrap();
        let _ = client.shutdown(Shutdown::Both);
        drop(accepted);
        drop(client);
        drop(listener);
        drop(poll);
    }

    #[test]
    fn accept_ready_drains_and_registers_each_connection() {
        let mut listener = TcpListener::new(
            0,
            TcpSocketTuning::default(),
            None,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        let mut poll = Poll::new().unwrap();
        let listener_token = listener.register(poll.registry()).unwrap();

        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, listener.port));
        let mut clients: Vec<_> =
            (0..3).map(|_| std::net::TcpStream::connect(address).unwrap()).collect();
        let mut events = Events::with_capacity(8);

        // A readable listening socket means at least one handshake has landed,
        // never that all three have, so the accepts are gathered until they are.
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut accepted = 0;
        while accepted < 3 {
            assert!(Instant::now() < deadline, "only {accepted} of 3 connections were accepted");
            events.clear();
            poll.poll(&mut events, Some(Duration::from_millis(10))).unwrap();
            if events.iter().any(|event| event.token() == listener_token) {
                accepted += listener.accept_ready(poll.registry()).unwrap();
            }
        }
        assert_eq!(listener.accept_ready(poll.registry()).unwrap(), 0);
        assert_eq!(listener.connections.len(), 3);
        assert_eq!(listener.next_connection_token, FIRST_CONNECTION_TOKEN + 3);

        let expected_tokens: HashSet<_> =
            (FIRST_CONNECTION_TOKEN..FIRST_CONNECTION_TOKEN + 3).map(Token).collect();
        let actual_tokens: HashSet<_> = listener.connections.keys().copied().collect();
        assert_eq!(actual_tokens, expected_tokens);
        for connection in listener.connections.values() {
            assert_eq!(connection.source.ip(), Ipv4Addr::LOCALHOST);
            let Some(ConnectionIo::Open(open)) = &connection.io else {
                panic!("a plain connection is usable as soon as it is accepted");
            };
            assert!(connection.tls_handshake_deadline.is_none());
            assert!(connection.first_frame_deadline.is_some());
            assert!(open.nodelay());
        }

        for client in &mut clients {
            client.write_all(b"x").unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut readable_tokens = HashSet::new();
        while readable_tokens != expected_tokens {
            assert!(Instant::now() < deadline, "timed out waiting for connection readiness");
            events.clear();
            poll.poll(&mut events, Some(Duration::from_millis(10))).unwrap();
            for event in &events {
                if event.is_readable() && expected_tokens.contains(&event.token()) {
                    readable_tokens.insert(event.token());
                }
            }
        }

        listener.deregister_all(poll.registry()).unwrap();
        for client in clients {
            let _ = client.shutdown(Shutdown::Both);
        }
        drop(listener);
        drop(poll);
    }

    #[test]
    fn get_message_resumes_a_partial_frame_and_drains_complete_frames() {
        const BUILTIN_WRITER: u8 = 0xC2;
        const USER_WRITER: u8 = 0x02;

        let mut listener = TcpListener::new(
            0,
            TcpSocketTuning::default(),
            None,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        let mut poll = Poll::new().unwrap();
        let listener_token = listener.register(poll.registry()).unwrap();

        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, listener.port));
        let mut client = std::net::TcpStream::connect(address).unwrap();
        let source = client.local_addr().unwrap();
        let mut events = Events::with_capacity(4);
        poll.poll(&mut events, Some(Duration::from_secs(1))).unwrap();
        assert_eq!(listener.accept_ready(poll.registry()).unwrap(), 1);
        let connection_token = Token(FIRST_CONNECTION_TOKEN);

        let discovery = test_framed(&test_message(BUILTIN_WRITER, b"discovery"));
        let user = test_framed(&test_message(USER_WRITER, b"user"));
        client.write_all(&discovery[..10]).unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        loop {
            assert!(Instant::now() < deadline, "timed out waiting for partial frame");
            events.clear();
            poll.poll(&mut events, Some(Duration::from_millis(10))).unwrap();
            if events.iter().any(|event| event.token() == connection_token && event.is_readable()) {
                break;
            }
        }
        assert!(listener.get_message(connection_token, poll.registry()).unwrap().is_none());

        client.write_all(&discovery[10..]).unwrap();
        client.write_all(&user).unwrap();
        // One write does not mean one read: each frame is waited for on its own,
        // since the bytes of the second need not arrive with those of the first.
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut next_message = |listener: &mut TcpListener, poll: &mut Poll, what: &str| loop {
            assert!(Instant::now() < deadline, "timed out waiting for the {what} frame");
            if let Some(message) = listener.get_message(connection_token, poll.registry()).unwrap()
            {
                break message;
            }
            events.clear();
            poll.poll(&mut events, Some(Duration::from_millis(10))).unwrap();
        };
        let first = next_message(&mut listener, &mut poll, "first");
        let second = next_message(&mut listener, &mut poll, "second");

        assert_eq!(first.source, source);
        assert_eq!(first.kind, FrameKind::Discovery);
        assert_eq!(first.data.as_ref(), discovery.as_slice());
        assert_eq!(second.source, source);
        assert_eq!(second.kind, FrameKind::UserData);
        assert_eq!(second.data.as_ref(), user.as_slice());
        assert!(listener.get_message(connection_token, poll.registry()).unwrap().is_none());

        listener.deregister_all(poll.registry()).unwrap();
        let _ = client.shutdown(Shutdown::Both);
        drop(client);
        drop(listener);
        drop(poll);
    }

    #[test]
    fn expire_connections_removes_a_silent_connection() {
        let mut listener = TcpListener::new(
            0,
            TcpSocketTuning::default(),
            None,
            Duration::from_secs(1),
            Duration::ZERO,
        )
        .unwrap();
        let mut poll = Poll::new().unwrap();
        let listener_token = listener.register(poll.registry()).unwrap();

        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, listener.port));
        let client = std::net::TcpStream::connect(address).unwrap();
        let mut events = Events::with_capacity(4);
        poll.poll(&mut events, Some(Duration::from_secs(1))).unwrap();
        assert!(events.iter().any(|event| event.token() == listener_token));
        assert_eq!(listener.accept_ready(poll.registry()).unwrap(), 1);
        assert_eq!(listener.connections.len(), 1);

        assert_eq!(listener.expire_connections(poll.registry(), Instant::now()), 1);
        assert!(listener.connections.is_empty());
        assert_eq!(listener.expire_connections(poll.registry(), Instant::now()), 0);

        listener.deregister_all(poll.registry()).unwrap();
        let _ = client.shutdown(Shutdown::Both);
        drop(client);
        drop(listener);
        drop(poll);
    }

    #[test]
    fn tls_roundtrip_from_a_sync_outbound_connection() {
        const BUILTIN_WRITER: u8 = 0xC2;

        let pem_dir = tempfile::tempdir().unwrap();
        let tls_config = Arc::new(self_signed_tls_config(pem_dir.path()));

        let mut listener = TcpListener::new(
            0,
            TcpSocketTuning::default(),
            Some(Arc::new(TlsPolicyHandle::new(&tls_config).unwrap())),
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .unwrap();
        let mut poll = Poll::new().unwrap();
        let listener_token = listener.register(poll.registry()).unwrap();
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, listener.port));

        let frame = test_framed(&test_message(BUILTIN_WRITER, b"tls-discovery"));
        let client_frame = frame.clone();
        let client_config = Arc::clone(&tls_config);
        // The server half of the handshake only advances while the poll loop
        // below runs, so the client cannot share this thread.
        let client = std::thread::spawn(move || {
            let connection = OutboundConnection::connect(
                address,
                &TcpSocketTuning::default(),
                Some(client_config.as_ref()),
                Duration::from_secs(5),
                Duration::from_secs(5),
            )
            .unwrap();
            assert_eq!(connection.send(&client_frame).unwrap(), SendOutcome::Sent);
            connection
        });

        let mut events = Events::with_capacity(8);
        let deadline = Instant::now() + Duration::from_secs(10);
        let received = loop {
            assert!(Instant::now() < deadline, "timed out waiting for the TLS frame");
            events.clear();
            poll.poll(&mut events, Some(Duration::from_millis(10))).unwrap();
            let mut message = None;
            for event in &events {
                if event.token() == listener_token {
                    listener.accept_ready(poll.registry()).unwrap();
                } else if let Some(ready) =
                    listener.get_message(event.token(), poll.registry()).unwrap()
                {
                    message = Some(ready);
                }
            }
            if let Some(message) = message {
                break message;
            }
        };

        assert_eq!(listener.connection_count(), 1);
        assert_eq!(received.kind, FrameKind::Discovery);
        assert_eq!(received.data.as_ref(), frame.as_slice());

        let connection = client.join().unwrap();
        assert!(!connection.is_failed());
        listener.deregister_all(poll.registry()).unwrap();
        drop(connection);
        drop(listener);
        drop(poll);
    }

    #[test]
    fn a_tls_frame_carries_the_identity_of_the_client_certificate() {
        const BUILTIN_WRITER: u8 = 0xC2;

        let pem_dir = tempfile::tempdir().unwrap();
        let mut config = self_signed_tls_config(pem_dir.path());
        config.verify_peer = true;
        let tls_config = Arc::new(config);

        let mut listener = TcpListener::new(
            0,
            TcpSocketTuning::default(),
            Some(Arc::new(TlsPolicyHandle::new(&tls_config).unwrap())),
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .unwrap();
        let mut poll = Poll::new().unwrap();
        let listener_token = listener.register(poll.registry()).unwrap();
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, listener.port));

        let frame = test_framed(&test_message(BUILTIN_WRITER, b"tls-identity"));
        let client_config = Arc::clone(&tls_config);
        let client = std::thread::spawn(move || {
            let connection = OutboundConnection::connect(
                address,
                &TcpSocketTuning::default(),
                Some(client_config.as_ref()),
                Duration::from_secs(5),
                Duration::from_secs(5),
            )
            .unwrap();
            assert_eq!(connection.send(&frame).unwrap(), SendOutcome::Sent);
            connection
        });

        let mut events = Events::with_capacity(8);
        let deadline = Instant::now() + Duration::from_secs(10);
        let received = loop {
            assert!(Instant::now() < deadline, "timed out waiting for the TLS frame");
            events.clear();
            poll.poll(&mut events, Some(Duration::from_millis(10))).unwrap();
            let mut message = None;
            for event in &events {
                if event.token() == listener_token {
                    listener.accept_ready(poll.registry()).unwrap();
                } else if let Some(ready) =
                    listener.get_message(event.token(), poll.registry()).unwrap()
                {
                    message = Some(ready);
                }
            }
            if let Some(message) = message {
                break message;
            }
        };

        let leaf = tls_config.load_cert_chain().unwrap().remove(0);
        assert_eq!(received.peer_identity, Some(identity_from_cert(&leaf)));
        let accepted = listener.connections.values().find_map(|c| c.peer.clone()).unwrap();
        assert_eq!(accepted.chain.first(), Some(&leaf));
        assert_eq!(accepted.generation, 0);

        let connection = client.join().unwrap();
        assert_eq!(connection.verified_peer().unwrap().chain.first(), Some(&leaf));
        listener.deregister_all(poll.registry()).unwrap();
        drop(connection);
        drop(listener);
        drop(poll);
    }

    /// A self-signed identity written to `dir`, trusting only itself.
    fn self_signed_tls_config(dir: &std::path::Path) -> TlsConfig {
        let cert_file = dir.join("cert.pem");
        let key_file = dir.join("key.pem");
        let generated = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        std::fs::write(&cert_file, generated.cert.pem()).unwrap();
        std::fs::write(&key_file, generated.key_pair.serialize_pem()).unwrap();
        TlsConfig {
            ca_file: cert_file.clone(),
            cert_file,
            key_file,
            server_name: Some("localhost".to_string()),
            verify_peer: false,
            revocation: None,
            allow_file: None,
            deny_file: None,
        }
    }

    #[test]
    fn a_handshake_accepted_before_a_reload_is_judged_by_the_new_policy() {
        use crate::rtps::transport::tls::test_pki::{with_crls, LeafSpec, TestCa};
        const BUILTIN_WRITER: u8 = 0xC2;

        let dir = tempfile::tempdir().unwrap();
        let ca = TestCa::root("ca");
        let peer = ca.issue(LeafSpec::named("peer"));
        let own = with_crls(
            ca.issue(LeafSpec::named("own")).config(dir.path(), &[&ca]),
            &[ca.crl(&[], 2999)],
        );
        let policy = Arc::new(TlsPolicyHandle::new(&own).unwrap());
        let mut listener = TcpListener::new(
            0,
            TcpSocketTuning::default(),
            Some(Arc::clone(&policy)),
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .unwrap();
        let mut poll = Poll::new().unwrap();
        let listener_token = listener.register(poll.registry()).unwrap();
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, listener.port));

        let frame = test_framed(&test_message(BUILTIN_WRITER, b"tls-in-flight"));
        let config = peer.config(dir.path(), &[&ca]);
        let client = std::thread::spawn(move || {
            let policy = Arc::new(TlsPolicyHandle::new(&config).unwrap());
            let (mut session, _) = TlsClient::new(policy).unwrap().connect(address.ip()).unwrap();
            let mut socket = std::net::TcpStream::connect(address).unwrap();
            while session.wants_write() {
                session.write_tls(&mut socket).unwrap();
            }
            while session.is_handshaking() {
                assert_ne!(session.read_tls(&mut socket).unwrap(), 0, "server hung up");
                session.process_new_packets().unwrap();
            }
            // Queued together, so the frame reaches the listener in the same
            // read as the last handshake message.
            session.writer().write_all(&frame).unwrap();
            while session.wants_write() {
                session.write_tls(&mut socket).unwrap();
            }
            socket
        });

        let mut events = Events::with_capacity(8);
        let deadline = Instant::now() + Duration::from_secs(10);
        while listener.connection_count() == 0 {
            assert!(Instant::now() < deadline, "timed out waiting for the connection");
            events.clear();
            poll.poll(&mut events, Some(Duration::from_millis(10))).unwrap();
            if events.iter().any(|event| event.token() == listener_token) {
                listener.accept_ready(poll.registry()).unwrap();
            }
        }

        let crl_file = &own.revocation.as_ref().unwrap().crl_file;
        std::fs::write(crl_file, ca.crl(&[peer.serial], 2999)).unwrap();
        policy.reload().unwrap();

        let mut delivered = 0;
        while listener.connection_count() > 0 {
            assert!(Instant::now() < deadline, "the refused handshake should end the connection");
            events.clear();
            poll.poll(&mut events, Some(Duration::from_millis(10))).unwrap();
            for event in &events {
                if event.token() != listener_token {
                    while let Ok(Some(_)) = listener.get_message(event.token(), poll.registry()) {
                        delivered += 1;
                    }
                }
            }
        }
        assert_eq!(delivered, 0);

        let connection = client.join().unwrap();
        listener.deregister_all(poll.registry()).unwrap();
        drop(connection);
        drop(listener);
        drop(poll);
    }

    #[test]
    fn a_reload_closes_only_the_accepted_connections_the_new_policy_refuses() {
        use crate::rtps::transport::tls::test_pki::{with_crls, LeafSpec, TestCa};
        const BUILTIN_WRITER: u8 = 0xC2;

        let dir = tempfile::tempdir().unwrap();
        let ca = TestCa::root("ca");
        let revoked = ca.issue(LeafSpec::named("revoked"));
        let kept = ca.issue(LeafSpec::named("kept"));
        let own = with_crls(
            ca.issue(LeafSpec::named("own")).config(dir.path(), &[&ca]),
            &[ca.crl(&[], 2999)],
        );
        let policy = Arc::new(TlsPolicyHandle::new(&own).unwrap());
        let mut listener = TcpListener::new(
            0,
            TcpSocketTuning::default(),
            Some(Arc::clone(&policy)),
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .unwrap();
        let mut poll = Poll::new().unwrap();
        let listener_token = listener.register(poll.registry()).unwrap();
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, listener.port));

        let frame = test_framed(&test_message(BUILTIN_WRITER, b"tls-recheck"));
        let clients: Vec<_> = [&revoked, &kept]
            .into_iter()
            .map(|leaf| {
                let config = leaf.config(dir.path(), &[&ca]);
                let frame = frame.clone();
                std::thread::spawn(move || {
                    let connection = OutboundConnection::connect(
                        address,
                        &TcpSocketTuning::default(),
                        Some(&config),
                        Duration::from_secs(5),
                        Duration::from_secs(5),
                    )
                    .unwrap();
                    assert_eq!(connection.send(&frame).unwrap(), SendOutcome::Sent);
                    connection
                })
            })
            .collect();

        let mut events = Events::with_capacity(8);
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut received = 0;
        while received < 2 {
            assert!(Instant::now() < deadline, "timed out waiting for both TLS frames");
            events.clear();
            poll.poll(&mut events, Some(Duration::from_millis(10))).unwrap();
            for event in &events {
                if event.token() == listener_token {
                    listener.accept_ready(poll.registry()).unwrap();
                } else {
                    while let Ok(Some(_)) = listener.get_message(event.token(), poll.registry()) {
                        received += 1;
                    }
                }
            }
        }
        let connections: Vec<_> =
            clients.into_iter().map(|client| client.join().unwrap()).collect();
        assert_eq!(listener.connection_count(), 2);

        let crl_file = &own.revocation.as_ref().unwrap().crl_file;
        std::fs::write(crl_file, ca.crl(&[revoked.serial], 2999)).unwrap();
        policy.reload().unwrap();
        listener.recheck_tls_peers(poll.registry());

        assert_eq!(listener.connection_count(), 1);
        let survivor = listener.connections.values().next().unwrap();
        assert_eq!(survivor.peer.as_ref().unwrap().chain[0].as_ref(), kept.der.as_slice());
        let deadline = Instant::now() + Duration::from_secs(3);
        while connections[0].send(&frame).is_ok() {
            assert!(Instant::now() < deadline, "the refused peer should see its connection close");
            std::thread::sleep(Duration::from_millis(10));
        }

        listener.deregister_all(poll.registry()).unwrap();
        drop(connections);
        drop(listener);
        drop(poll);
    }

    #[test]
    fn a_connection_that_forged_its_prefix_is_closed() {
        use crate::rtps::transport::tls::test_pki::{LeafSpec, TestCa};
        const BUILTIN_WRITER: u8 = 0xC2;

        let dir = tempfile::tempdir().unwrap();
        let ca = TestCa::root("ca");
        let forger = ca.issue(LeafSpec::named("forger"));
        let honest = ca.issue(LeafSpec::named("honest"));
        let own = ca.issue(LeafSpec::named("own")).config(dir.path(), &[&ca]);
        let policy = Arc::new(TlsPolicyHandle::new(&own).unwrap());
        let mut listener = TcpListener::new(
            0,
            TcpSocketTuning::default(),
            Some(Arc::clone(&policy)),
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .unwrap();
        let mut poll = Poll::new().unwrap();
        let listener_token = listener.register(poll.registry()).unwrap();
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, listener.port));

        let frame = test_framed(&test_message(BUILTIN_WRITER, b"tls-forged"));
        let clients: Vec<_> = [&forger, &honest]
            .into_iter()
            .map(|leaf| {
                let config = leaf.config(dir.path(), &[&ca]);
                let frame = frame.clone();
                std::thread::spawn(move || {
                    let connection = OutboundConnection::connect(
                        address,
                        &TcpSocketTuning::default(),
                        Some(&config),
                        Duration::from_secs(5),
                        Duration::from_secs(5),
                    )
                    .unwrap();
                    assert_eq!(connection.send(&frame).unwrap(), SendOutcome::Sent);
                    connection
                })
            })
            .collect();

        let mut events = Events::with_capacity(8);
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut received = 0;
        while received < 2 {
            assert!(Instant::now() < deadline, "timed out waiting for both TLS frames");
            events.clear();
            poll.poll(&mut events, Some(Duration::from_millis(10))).unwrap();
            for event in &events {
                if event.token() == listener_token {
                    listener.accept_ready(poll.registry()).unwrap();
                } else {
                    while let Ok(Some(_)) = listener.get_message(event.token(), poll.registry()) {
                        received += 1;
                    }
                }
            }
        }
        let connections: Vec<_> =
            clients.into_iter().map(|client| client.join().unwrap()).collect();

        let forged_identity = identity_from_cert(&forger.der.clone().into());
        let forged_source = listener
            .connections
            .values()
            .find(|connection| connection.peer_identity == Some(forged_identity))
            .unwrap()
            .source;
        policy.report_identity_mismatch(forged_source, Some(forged_identity), [9; 12]);
        listener.recheck_tls_peers(poll.registry());

        assert_eq!(listener.connection_count(), 1);
        let survivor = listener.connections.values().next().unwrap();
        assert_eq!(survivor.peer.as_ref().unwrap().chain[0].as_ref(), honest.der.as_slice());

        listener.deregister_all(poll.registry()).unwrap();
        drop(connections);
        drop(listener);
        drop(poll);
    }

    #[test]
    fn tls_connect_rejects_a_server_it_does_not_trust() {
        let server_dir = tempfile::tempdir().unwrap();
        let client_dir = tempfile::tempdir().unwrap();
        let server_config = Arc::new(self_signed_tls_config(server_dir.path()));
        // A different self-signed identity, so the server's certificate chains
        // to nothing this client trusts.
        let client_config = Arc::new(self_signed_tls_config(client_dir.path()));

        let mut listener = TcpListener::new(
            0,
            TcpSocketTuning::default(),
            Some(Arc::new(TlsPolicyHandle::new(&server_config).unwrap())),
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .unwrap();
        let mut poll = Poll::new().unwrap();
        let listener_token = listener.register(poll.registry()).unwrap();
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, listener.port));

        let client = std::thread::spawn(move || {
            OutboundConnection::connect(
                address,
                &TcpSocketTuning::default(),
                Some(client_config.as_ref()),
                Duration::from_secs(5),
                Duration::from_secs(5),
            )
            .err()
        });

        let mut events = Events::with_capacity(8);
        let deadline = Instant::now() + Duration::from_secs(10);
        while !client.is_finished() {
            assert!(Instant::now() < deadline, "timed out waiting for the handshake to fail");
            events.clear();
            poll.poll(&mut events, Some(Duration::from_millis(10))).unwrap();
            for event in &events {
                if event.token() == listener_token {
                    listener.accept_ready(poll.registry()).unwrap();
                } else {
                    // The rejected handshake surfaces here as a read error.
                    let _ = listener.get_message(event.token(), poll.registry());
                }
            }
        }

        let error = client.join().unwrap().expect("client must reject an untrusted server");
        assert_eq!(error.kind(), io::ErrorKind::ConnectionAborted);

        listener.deregister_all(poll.registry()).unwrap();
        drop(listener);
        drop(poll);
    }
}
