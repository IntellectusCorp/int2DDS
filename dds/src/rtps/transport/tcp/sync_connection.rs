//! One outbound TCP connection, written from the calling thread.
//!
//! The socket is non-blocking and never decides on its own that a frame is
//! expendable. Bytes the send queue will not take are held in order and go out
//! as room appears, so a peer that has fallen behind costs latency rather than
//! data. A frame is refused only once the peer owes more than the queue
//! budget, which bounds memory rather than answering congestion.

use std::io::{self, Read, Write};
#[cfg(test)]
use std::net::SocketAddr;
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use crate::rtps::transport::error::{transport_io_error, TransportErrorCode};
use crate::rtps::transport::tcp::connection_registry::{apply_socket_tuning, TcpSocketTuning};
use crate::rtps::transport::tls::policy::VerifiedPeer;
#[cfg(test)]
use crate::rtps::transport::tls::{client::TlsClient, TlsConfig};

/// Default for how much a peer may owe the stream before frames are refused.
/// It bounds memory, yet a lossy link can stall a live peer longer than this
/// many bytes take to send, so a fast writer may need a larger budget.
pub(crate) const SEND_QUEUE_BYTE_BUDGET: usize = 8 * 1024 * 1024;

/// How long a peer may take no bytes at all while it still owes the stream.
/// Progress of any size resets it, so only a peer that has stopped entirely
/// costs the connection.
const SEND_STALL_DEADLINE: Duration = Duration::from_secs(5);

/// How far the queue's read cursor may run before the unsent bytes are moved
/// to the front, so draining a long backlog does not memmove on every write.
const QUEUE_COMPACT_THRESHOLD: usize = 64 * 1024;

enum Wire {
    Plain(TcpStream),
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}

impl Wire {
    fn socket(&self) -> &TcpStream {
        match self {
            Wire::Plain(stream) => stream,
            Wire::Tls(stream) => &stream.sock,
        }
    }

    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        match self {
            Wire::Plain(stream) => stream.write(bytes),
            Wire::Tls(stream) => stream.write(bytes),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Wire::Plain(stream) => stream.flush(),
            Wire::Tls(stream) => stream.flush(),
        }
    }

    /// Whether the peer has closed or reset the stream. Nothing the peer sends
    /// on this connection is used, but bytes left unread would hide a close
    /// queued behind them, so they are read and discarded.
    fn peer_is_gone(&mut self) -> bool {
        let mut sink = [0u8; 512];
        match self {
            Wire::Plain(stream) => loop {
                match stream.read(&mut sink) {
                    Ok(0) => return true,
                    Ok(_) => continue,
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => return false,
                    Err(_) => return true,
                }
            },
            Wire::Tls(stream) => loop {
                match stream.conn.read_tls(&mut stream.sock) {
                    Ok(0) => return true,
                    Ok(_) => match stream.conn.process_new_packets() {
                        Ok(state) if state.peer_has_closed() => return true,
                        Ok(_) => {
                            while matches!(stream.conn.reader().read(&mut sink), Ok(read) if read > 0)
                            {
                            }
                        }
                        Err(_) => return true,
                    },
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => return false,
                    Err(_) => return true,
                }
            },
        }
    }
}

/// What one `send` did with the frame.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SendOutcome {
    /// The whole frame is on its way: whatever the socket would not take now
    /// is held in order and goes out as room appears.
    Sent,
    /// The peer already owes more than the queue budget. The frame never
    /// started, so nothing is half-written and the connection stays usable.
    Stalled,
}

pub(crate) struct OutboundConnection {
    state: Mutex<ConnectionState>,
    failed: AtomicBool,
    peer: Option<VerifiedPeer>,
    send_queue_bytes: usize,
}

struct ConnectionState {
    wire: Wire,
    /// Bytes already owed to the stream, in order. TLS keeps its own unsent
    /// bytes instead, so this stays empty there.
    pending: Vec<u8>,
    /// How much of `pending` has reached the socket.
    pending_start: usize,
    /// When the socket last took a byte, so a peer that is behind can be told
    /// apart from one that has stopped.
    last_progress: Instant,
}

impl OutboundConnection {
    /// Connect and complete the TLS handshake on the calling thread, for tests
    /// that need a connection to a peer rather than the dial loop.
    #[cfg(test)]
    pub(crate) fn connect(
        addr: SocketAddr,
        tuning: &TcpSocketTuning,
        tls_config: Option<&TlsConfig>,
        connect_timeout: Duration,
        tls_handshake_timeout: Duration,
    ) -> io::Result<Self> {
        let socket = TcpStream::connect_timeout(&addr, connect_timeout)?;
        match tls_config {
            None => Self::plain(socket, tuning),
            Some(config) => {
                let (tls, generation) = handshake(&socket, config, tls_handshake_timeout)?;
                Self::over_tls(socket, tls, generation, tuning)
            }
        }
    }

    /// A connected socket that carries frames as they are.
    pub(crate) fn plain(socket: TcpStream, tuning: &TcpSocketTuning) -> io::Result<Self> {
        apply_socket_tuning(&socket, tuning);
        socket.set_nonblocking(true)?;
        Ok(Self::over(Wire::Plain(socket), tuning.send_queue_bytes))
    }

    /// A connected socket whose TLS handshake has already completed.
    pub(crate) fn over_tls(
        socket: TcpStream,
        tls: rustls::ClientConnection,
        generation: u64,
        tuning: &TcpSocketTuning,
    ) -> io::Result<Self> {
        apply_socket_tuning(&socket, tuning);
        socket.set_nonblocking(true)?;
        let peer =
            tls.peer_certificates().map(|chain| VerifiedPeer { chain: chain.to_vec(), generation });
        let mut connection = Self::over(
            Wire::Tls(Box::new(rustls::StreamOwned::new(tls, socket))),
            tuning.send_queue_bytes,
        );
        connection.peer = peer;
        Ok(connection)
    }

    /// What the peer proved during the handshake; absent on a plain connection.
    pub(crate) fn verified_peer(&self) -> Option<&VerifiedPeer> {
        self.peer.as_ref()
    }

    fn over(wire: Wire, send_queue_bytes: usize) -> Self {
        Self {
            state: Mutex::new(ConnectionState {
                wire,
                pending: Vec::new(),
                pending_start: 0,
                last_progress: Instant::now(),
            }),
            failed: AtomicBool::new(false),
            peer: None,
            send_queue_bytes,
        }
    }

    pub(crate) fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    /// Write one already-framed message. Never waits on the peer: whatever the
    /// socket will not take now is queued in order and goes out as room
    /// appears. Nothing but a send drains the queue, so every call pushes the
    /// backlog before it looks at its own frame.
    pub(crate) fn send(&self, frame: &[u8]) -> io::Result<SendOutcome> {
        let mut state = self.lock();

        // A write into a stream the peer has already closed is accepted locally
        // and then lost, so the frame must not start on it.
        if state.wire.peer_is_gone() {
            let peer = state.peer();
            return Err(self.fail(io::Error::new(
                io::ErrorKind::ConnectionReset,
                format!("peer {peer} has closed the connection"),
            )));
        }
        if let Err(error) = state.drain_pending() {
            return Err(self.fail(error));
        }
        if state.has_stopped_taking_bytes() {
            let peer = state.peer();
            return Err(self.fail(transport_io_error(
                TransportErrorCode::TcpConnectionTimeout,
                format!("peer {peer} took no bytes for over {SEND_STALL_DEADLINE:?}"),
            )));
        }

        // Queued bytes own the stream position, so a frame may only go straight
        // to the socket once they are gone.
        let written = if state.queued() == 0 {
            match state.write_some(frame) {
                Ok(written) => written,
                Err(error) => return Err(self.fail(error)),
            }
        } else {
            0
        };

        let tail = &frame[written..];
        if !tail.is_empty() {
            if state.queued() + tail.len() > self.send_queue_bytes {
                return Ok(SendOutcome::Stalled);
            }
            state.pending.extend_from_slice(tail);
        }

        match state.wire.flush() {
            Ok(()) => Ok(SendOutcome::Sent),
            // TLS holds what it could not write; the next send retries it
            // before anything new goes out.
            Err(error) if retryable(&error) => Ok(SendOutcome::Sent),
            Err(error) => Err(self.fail(error)),
        }
    }

    /// Closes the connection at once instead of when the last holder lets go.
    pub(crate) fn close(&self) {
        self.failed.store(true, Ordering::Release);
        let _ = self.lock().wire.socket().shutdown(std::net::Shutdown::Both);
    }

    fn fail(&self, error: io::Error) -> io::Error {
        self.failed.store(true, Ordering::Release);
        error
    }

    fn lock(&self) -> MutexGuard<'_, ConnectionState> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Closes this side for writing while the peer stays open, so the next
    /// write fails without the peer having closed anything.
    #[cfg(test)]
    pub(crate) fn shutdown_write(&self) {
        let _ = self.lock().wire.socket().shutdown(std::net::Shutdown::Write);
    }
}

impl ConnectionState {
    fn queued(&self) -> usize {
        self.pending.len() - self.pending_start
    }

    /// Hand the socket as much of `bytes` as it will take, noting any progress.
    fn write_some(&mut self, bytes: &[u8]) -> io::Result<usize> {
        loop {
            match self.wire.write(bytes) {
                Ok(0) => return Ok(0),
                Ok(written) => {
                    self.last_progress = Instant::now();
                    return Ok(written);
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(0),
                Err(error) => return Err(error),
            }
        }
    }

    /// Push out what the peer is already owed. It holds the stream position, so
    /// nothing new may go out until it is gone.
    fn drain_pending(&mut self) -> io::Result<()> {
        while self.pending_start < self.pending.len() {
            match self.wire.write(&self.pending[self.pending_start..]) {
                Ok(0) => break,
                Ok(written) => {
                    self.pending_start += written;
                    self.last_progress = Instant::now();
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => return Err(error),
            }
        }

        if self.pending_start == self.pending.len() {
            self.pending.clear();
            self.pending_start = 0;
        } else if self.pending_start >= QUEUE_COMPACT_THRESHOLD {
            self.pending.drain(..self.pending_start);
            self.pending_start = 0;
        }
        Ok(())
    }

    fn has_stopped_taking_bytes(&self) -> bool {
        self.queued() > 0 && self.last_progress.elapsed() >= SEND_STALL_DEADLINE
    }

    fn peer(&self) -> String {
        match self.wire.socket().peer_addr() {
            Ok(addr) => addr.to_string(),
            Err(_) => "<disconnected>".to_string(),
        }
    }
}

/// The socket refused the bytes for now but the connection is intact.
fn retryable(error: &io::Error) -> bool {
    matches!(error.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted)
}

#[cfg(test)]
fn handshake(
    socket: &TcpStream,
    config: &TlsConfig,
    wait: Duration,
) -> io::Result<(rustls::ClientConnection, u64)> {
    let (mut tls, generation) = TlsClient::new(std::sync::Arc::new(
        crate::rtps::transport::tls::policy::TlsPolicyHandle::new(config)?,
    ))?
    .connect(socket.peer_addr()?.ip())?;
    socket.set_read_timeout(Some(wait))?;
    socket.set_write_timeout(Some(wait))?;
    let mut io = socket;
    while tls.is_handshaking() {
        tls.complete_io(&mut io).map_err(|error| {
            transport_io_error(
                TransportErrorCode::TlsHandshakeFailed,
                format!("TLS handshake failed: {error}"),
            )
        })?;
    }
    socket.set_read_timeout(None)?;
    socket.set_write_timeout(None)?;
    Ok((tls, generation))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rtps::transport::tcp::dial::{start_dial, wait_for_dial};
    use std::io::Read;
    use std::net::SocketAddr;
    use std::time::Instant;

    /// A peer that stops reading must cost latency, not data: its frames queue
    /// instead of being refused, no call waits on it, and every byte arrives
    /// once it reads again.
    #[test]
    fn a_peer_that_stops_reading_loses_no_bytes() {
        // The accepted socket inherits this receive buffer, so the peer cannot
        // absorb the traffic in kernel memory and the send queue really fills.
        let listener =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
        listener.set_recv_buffer_size(2 * 1024).unwrap();
        listener.bind(&"127.0.0.1:0".parse::<SocketAddr>().unwrap().into()).unwrap();
        listener.listen(8).unwrap();
        let listener = std::net::TcpListener::from(listener);
        let peer = listener.local_addr().unwrap();

        let tuning = TcpSocketTuning { so_sndbuf: Some(4 * 1024), ..TcpSocketTuning::default() };
        let connection = OutboundConnection::connect(
            peer,
            &tuning,
            None,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        let (mut accepted, _) = listener.accept().unwrap();

        const FRAMES: usize = 32;
        let frame = vec![0x5au8; 32 * 1024];
        for _ in 0..FRAMES {
            let call = Instant::now();
            assert_eq!(connection.send(&frame).unwrap(), SendOutcome::Sent);
            assert!(call.elapsed() < Duration::from_millis(500), "a send waited on the peer");
        }

        // Nothing but a send drains the queue, so each of the peer's reads is
        // paired with one.
        accepted.set_read_timeout(Some(Duration::from_millis(50))).unwrap();
        let expected = FRAMES * frame.len();
        let mut received = 0usize;
        let mut sink = vec![0u8; 64 * 1024];
        let deadline = Instant::now() + Duration::from_secs(60);
        while received < expected {
            assert!(Instant::now() < deadline, "only {received} of {expected} bytes arrived");
            match accepted.read(&mut sink) {
                Ok(0) => break,
                Ok(read) => received += read,
                Err(_) => {}
            }
            connection.send(&[]).unwrap();
        }
        assert_eq!(received, expected, "a peer that fell behind must lose no bytes");
        assert!(!connection.is_failed());

        drop(connection);
        drop(accepted);
        drop(listener);
    }

    /// Opens a connection to a peer that never reads, with kernel buffers small
    /// enough that the backlog lands in the connection's own queue.
    fn connect_to_a_silent_peer(
        send_queue_bytes: usize,
    ) -> (OutboundConnection, TcpStream, std::net::TcpListener) {
        let listener =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
        listener.set_recv_buffer_size(2 * 1024).unwrap();
        listener.bind(&"127.0.0.1:0".parse::<SocketAddr>().unwrap().into()).unwrap();
        listener.listen(8).unwrap();
        let listener = std::net::TcpListener::from(listener);
        let tuning = TcpSocketTuning {
            so_sndbuf: Some(4 * 1024),
            send_queue_bytes,
            ..TcpSocketTuning::default()
        };
        let connection = OutboundConnection::connect(
            listener.local_addr().unwrap(),
            &tuning,
            None,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        let (accepted, _) = listener.accept().unwrap();
        (connection, accepted, listener)
    }

    #[test]
    fn the_send_queue_budget_follows_the_tuning() {
        const FRAMES: usize = 10;
        let frame = vec![0x5au8; 32 * 1024];

        let (small, small_peer, small_listener) = connect_to_a_silent_peer(64 * 1024);
        let outcomes: Vec<_> = (0..FRAMES).map(|_| small.send(&frame).unwrap()).collect();
        assert!(
            outcomes.contains(&SendOutcome::Stalled),
            "a 64 KiB budget took {FRAMES} frames of 32 KiB: {outcomes:?}"
        );
        assert!(!small.is_failed(), "a refused frame must leave the connection usable");

        let (large, large_peer, large_listener) = connect_to_a_silent_peer(1024 * 1024);
        for i in 0..FRAMES {
            assert_eq!(
                large.send(&frame).unwrap(),
                SendOutcome::Sent,
                "frame {i} was refused under a 1 MiB budget"
            );
        }

        drop(small);
        drop(small_peer);
        drop(small_listener);
        drop(large);
        drop(large_peer);
        drop(large_listener);
    }

    /// A backlog on its own must never cost the connection. Only a peer that
    /// has stopped taking bytes altogether may.
    #[test]
    fn a_peer_that_takes_nothing_costs_the_connection() {
        let listener =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
        listener.set_recv_buffer_size(2 * 1024).unwrap();
        listener.bind(&"127.0.0.1:0".parse::<SocketAddr>().unwrap().into()).unwrap();
        listener.listen(8).unwrap();
        let listener = std::net::TcpListener::from(listener);
        let peer = listener.local_addr().unwrap();

        let tuning = TcpSocketTuning { so_sndbuf: Some(4 * 1024), ..TcpSocketTuning::default() };
        let connection = OutboundConnection::connect(
            peer,
            &tuning,
            None,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        let accepted = listener.accept().unwrap().0;

        let frame = vec![0u8; 32 * 1024];
        let mut backlogged = false;
        for _ in 0..64 {
            assert_eq!(connection.send(&frame).unwrap(), SendOutcome::Sent);
            if connection.state.lock().unwrap().queued() > 256 * 1024 {
                backlogged = true;
                break;
            }
        }
        assert!(backlogged, "the peer never stopped taking bytes");
        assert!(!connection.is_failed(), "a backlog alone must not cost the connection");

        connection.state.lock().unwrap().last_progress = Instant::now() - SEND_STALL_DEADLINE;
        let error = connection.send(&frame).expect_err("the connection must be given up");
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(connection.is_failed());

        drop(connection);
        drop(accepted);
        drop(listener);
    }

    /// The session tickets a TLS server sends after the handshake sit unread on
    /// this side, and they must not hide the close that arrives behind them.
    #[test]
    fn a_tls_peer_that_closed_behind_its_session_tickets_is_noticed_before_a_write() {
        let dir = tempfile::tempdir().unwrap();
        let cert_file = dir.path().join("cert.pem");
        let key_file = dir.path().join("key.pem");
        let generated = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        std::fs::write(&cert_file, generated.cert.pem()).unwrap();
        std::fs::write(&key_file, generated.key_pair.serialize_pem()).unwrap();
        let config = TlsConfig {
            ca_file: cert_file.clone(),
            cert_file,
            key_file,
            server_name: Some("localhost".to_string()),
            verify_peer: false,
            revocation: None,
            allow_file: None,
            deny_file: None,
        };

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let peer = listener.local_addr().unwrap();
        let server_config = config.build_server_config().unwrap();
        let frame = b"before the close".to_vec();
        let frame_len = frame.len();
        let (first_send_done, wait_for_first_send) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut connection = rustls::ServerConnection::new(server_config).unwrap();
            while !connection.wants_write() {
                connection.read_tls(&mut socket).unwrap();
                connection.process_new_packets().unwrap();
            }
            while connection.wants_write() {
                connection.write_tls(&mut socket).unwrap();
            }
            // The tickets follow the client's Finished, so leaving it unread here
            // keeps them from arriving before the first send has looked for a close.
            wait_for_first_send.recv().unwrap();
            let mut tls = rustls::StreamOwned::new(connection, socket);
            let mut received = vec![0u8; frame_len];
            tls.read_exact(&mut received).unwrap();
            while tls.conn.wants_write() {
                tls.conn.write_tls(&mut tls.sock).unwrap();
            }
            received
        });

        let connection = OutboundConnection::connect(
            peer,
            &TcpSocketTuning::default(),
            Some(&config),
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .unwrap();
        assert_eq!(connection.send(&frame).unwrap(), SendOutcome::Sent);
        first_send_done.send(()).unwrap();
        assert_eq!(server.join().unwrap(), frame);

        let mut probe = [0u8; 1];
        let deadline = Instant::now() + Duration::from_secs(2);
        while !matches!(connection.lock().wire.socket().peek(&mut probe), Ok(read) if read > 0) {
            assert!(Instant::now() < deadline, "the server's session tickets never arrived");
            std::thread::sleep(Duration::from_millis(10));
        }
        // Lets the FIN land behind the tickets.
        std::thread::sleep(Duration::from_millis(100));

        connection
            .send(b"after the close")
            .expect_err("a write into a stream the peer has closed must not count as sent");
        assert!(connection.is_failed());

        drop(connection);
    }

    /// A closed port must surface as a refusal within the default connect
    /// timeout, since only a refusal spares a discovery dial the backoff.
    #[test]
    fn a_refused_dial_is_reported_within_the_default_connect_timeout() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed = listener.local_addr().unwrap();
        drop(listener);

        let wait = crate::rtps::transport::TcpConfig::default().connect_timeout;
        let error = start_dial(closed, None, wait)
            .and_then(|stream| wait_for_dial(&stream, wait))
            .expect_err("nothing listens on a closed port");

        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
    }

    /// Only Linux routes all of 127.0.0.0/8 to loopback, so a second local
    /// address is available there without any setup.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_dial_leaves_from_the_given_bind_ip() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let bind_ip: std::net::IpAddr = "127.0.0.2".parse().unwrap();
        let wait = Duration::from_secs(1);

        let stream = start_dial(listener.local_addr().unwrap(), Some(bind_ip), wait).unwrap();
        wait_for_dial(&stream, wait).unwrap();
        let (_accepted, peer) = listener.accept().unwrap();

        assert_eq!(peer.ip(), bind_ip);
    }

    /// The bind IP is no address of this host, so the dial gets through only
    /// if a loopback peer skips the bind.
    #[test]
    fn a_dial_to_loopback_ignores_a_non_loopback_bind_ip() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let bind_ip: std::net::IpAddr = "192.0.2.1".parse().unwrap();
        let wait = Duration::from_secs(1);

        let stream = start_dial(listener.local_addr().unwrap(), Some(bind_ip), wait).unwrap();
        wait_for_dial(&stream, wait).unwrap();
        let (_accepted, peer) = listener.accept().unwrap();

        assert!(peer.ip().is_loopback());
    }
}
