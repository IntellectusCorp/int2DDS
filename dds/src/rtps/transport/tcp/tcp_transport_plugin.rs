//! Facade bundling the two halves of the TCP transport.
//!
//! Inbound is a synchronous `TcpListener` handed to the stream listening task,
//! which polls it and classifies every frame. Outbound is the `TcpSender`,
//! which writes from whichever thread called it. Neither half owns a task
//! runtime.

use std::collections::HashSet;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use dashmap::{DashMap, DashSet};
use log::{debug, info};

use crate::rtps::common::guid::GuidPrefix;
use crate::rtps::common::locator::{is_same_host, Locator};
use crate::rtps::transport::bind_port::BindPort;
use crate::rtps::transport::error::{transport_io_error, TransportErrorCode};
use crate::rtps::transport::framing::FrameKind;
use crate::rtps::transport::peer_candidates::{AnnounceTargets, PEER_PRUNE_DELAY};
use crate::rtps::transport::peer_gate::{candidates, resolve_peers, DialGate};
use crate::rtps::transport::plugin::{MessageSource, SendTarget, TransportPlugin};
use crate::rtps::transport::port_manager::PortManager;
use crate::rtps::transport::tcp::connection_registry::{
    ConnectionRegistry, KeepaliveParams, TcpSocketTuning,
};
use crate::rtps::transport::tcp::tcp_listener::TcpListener;
use crate::rtps::transport::tcp::tcp_sender::TcpSender;
use crate::rtps::transport::tls::identity::{identity_from_cert, IDENTITY_LEN};
use crate::rtps::transport::tls::{client::TlsClient, policy::TlsPolicyHandle, TlsConfig};
use crate::rtps::transport::TcpConfig;

// ── TcpTransportPlugin ──────────────────────────────────────────────────

/// Sync facade owning the runtime and forwarding trait calls to the async stack.
pub(crate) struct TcpTransportPlugin {
    domain_id: u32,
    participant_id: u32,
    working_ips: Vec<String>,
    listener_port: u16,
    dial_only: bool,

    dial_gate: DialGate,

    /// Where announcements go, and how that list settles as peers answer or
    /// fail to.
    announce_targets: Mutex<AnnounceTargets>,

    /// Public endpoint advertised in SPDP for WAN/NAT traversal (per participant).
    public_address: Option<SocketAddr>,

    /// Dial peers discovered at runtime that are not in `initial_peers`
    accept_undefined_peers: bool,

    /// Addresses already named by `report_unreachable_peer`, so one
    /// misconfigured peer is reported once instead of every announcement.
    reported_unreachable: Mutex<HashSet<SocketAddr>>,

    /// Shared with the sender, so the plugin can mark the transport shut down
    /// even when an outside `Arc` keeps the sender alive past it.
    shutdown: Arc<AtomicBool>,

    /// Outbound side. `Arc` because send paths and connect tasks hold clones.
    sender: Arc<TcpSender>,

    /// Inbound side, handed to the stream listening task by
    /// `take_stream_source()`.
    listener: Mutex<Option<TcpListener>>,

    /// Peers without a listener that were answered over their own connection,
    /// so announcements keep reaching them there.
    reply_peers: DashSet<SocketAddr>,

    /// Where each peer's discovery was last heard from: a reply locator holds
    /// the address its owner had then, which a reconnect leaves behind.
    reply_sources: DashMap<GuidPrefix, SocketAddr>,

    /// Connection bookkeeping and the self-delivery queue, shared with the
    /// sender and with the stream listening task.
    shared: Arc<ConnectionRegistry>,

    /// Derived from this participant's own certificate, so a peer can check the
    /// GUID prefix against the TLS connection it arrives on.
    identity: Option<[u8; IDENTITY_LEN]>,

    tls_policy: Option<Arc<TlsPolicyHandle>>,
}

/// What TCP reports as the traffic it can absorb: the largest an SPDP
/// announcement can carry, since a stream has no point at which it drops.
const STREAM_UNBOUNDED_RECEIVE_BYTES: usize = u32::MAX as usize;

impl TcpTransportPlugin {
    pub(crate) fn new(
        domain_id: u32,
        participant_id: u32,
        bind_ip: String,
        working_ips: Vec<String>,
        guid_prefix: GuidPrefix,
        tcp_config: TcpConfig,
    ) -> io::Result<Self> {
        Self::new_with_tls(
            domain_id,
            participant_id,
            bind_ip,
            working_ips,
            guid_prefix,
            None,
            tcp_config,
        )
    }

    /// Build the plugin: bind the listener and create the sender. Neither half
    /// owns a task runtime, so nothing is spawned here.
    pub(crate) fn new_with_tls(
        domain_id: u32,
        participant_id: u32,
        bind_ip: String,
        working_ips: Vec<String>,
        guid_prefix: GuidPrefix,
        tls_config: Option<Arc<TlsConfig>>,
        tcp_config: TcpConfig,
    ) -> io::Result<Self> {
        let bind_port = tcp_config
            .bind_port
            .clone()
            .map_err(|reason| io::Error::new(io::ErrorKind::InvalidInput, reason))?;
        let dial_only = bind_port == BindPort::DialOnly;
        let peers = resolve_peers(&tcp_config.initial_peers);

        // A participant without a listener is reached only over the connections
        // it opens itself, so with nobody to dial it could do nothing at all.
        if dial_only && !tcp_config.accept_undefined_peers && peers.is_empty() {
            log::error!(
                "[TcpTransportPlugin] int2dds.transport.TCPv4.bind_port=-1 runs no TCP listener \
                 but no peers are configured (domain={}): set the int2dds.initial_peers QoS \
                 property (or INT2DDS_INITIAL_PEERS) to the peers this participant connects to.",
                domain_id
            );
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "int2dds.transport.TCPv4.bind_port=-1 runs no TCP listener, so set \
                 int2dds.initial_peers to the peers this participant connects to",
            ));
        }
        if dial_only && tcp_config.public_address.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "int2dds.transport.TCPv4.bind_port=-1 runs no TCP listener, so it has no \
                 int2dds.transport.TCPv4.public_address to announce",
            ));
        }

        let port_manager = tcp_config.port_manager;
        let pinned = bind_ip.parse::<IpAddr>().ok().filter(|ip| !ip.is_unspecified());
        let dial_gate = DialGate::new(&peers, pinned, Self::domain_block(domain_id, &port_manager));
        let announce_targets = Mutex::new(AnnounceTargets::new(
            candidates(
                &peers,
                |index| port_manager.calculate_tcp_physical_port(domain_id, index).ok(),
                tcp_config.peer_search_slots,
            ),
            Some(PEER_PRUNE_DELAY),
            Instant::now(),
        ));

        let tuning = TcpSocketTuning {
            nodelay: tcp_config.nodelay,
            so_rcvbuf: tcp_config.so_rcvbuf,
            so_sndbuf: tcp_config.so_sndbuf,
            unacked_timeout: tcp_config.unacked_timeout,
            keepalive: Some(KeepaliveParams {
                time: tcp_config.keepalive_interval,
                interval: tcp_config.keepalive_timeout,
                retries: tcp_config.keepalive_max_misses,
            }),
            send_queue_bytes: tcp_config.send_queue_bytes,
        };

        let shutdown = Arc::new(AtomicBool::new(false));

        let tls_policy = tls_config.as_deref().map(TlsPolicyHandle::new).transpose()?.map(Arc::new);
        // The prefix is bound whatever this side's verify_peer says, since the
        // certificate goes to any peer that asks for it and that peer checks it.
        let identity = tls_policy.as_ref().map(|policy| identity_from_cert(policy.own_leaf()));
        let (listener, participant_id) = Self::bind_listener(
            domain_id,
            participant_id,
            tuning,
            tls_policy.clone(),
            &tcp_config,
            bind_port,
        )?;
        let listener_port = listener.as_ref().map_or(0, TcpListener::port);

        let shared =
            Arc::new(ConnectionRegistry::new(domain_id, participant_id, guid_prefix, tuning));
        let mut listener = listener.unwrap_or_else(|| {
            TcpListener::without_socket(
                tuning,
                tcp_config.tls_handshake_timeout,
                tcp_config.first_frame_timeout,
            )
        });
        listener.share_connections_with(Arc::clone(&shared));

        // Every address this participant answers on, so the sender can tell
        // a frame aimed at ourselves from one aimed at a peer.
        let mut local_ips = working_ips.clone();
        if !local_ips.contains(&bind_ip) {
            local_ips.push(bind_ip);
        }

        let sender = TcpSender::new(
            domain_id,
            participant_id,
            local_ips,
            listener_port,
            pinned,
            guid_prefix,
            tls_policy.clone().map(TlsClient::new).transpose()?,
            Arc::clone(&shared),
            &tcp_config,
            Arc::clone(&shutdown),
        );
        if dial_only {
            sender.hand_over_connections();
        }

        info!(
            "[TcpTransportPlugin] Created (domain={}, pid={}, port={})",
            domain_id, participant_id, listener_port
        );

        Ok(Self {
            domain_id,
            participant_id,
            working_ips,
            listener_port,
            dial_only,
            dial_gate,
            announce_targets,
            public_address: tcp_config.public_address,
            accept_undefined_peers: tcp_config.accept_undefined_peers,
            reported_unreachable: Mutex::new(HashSet::new()),
            shutdown,
            sender,
            listener: Mutex::new(Some(listener)),
            reply_peers: DashSet::new(),
            reply_sources: DashMap::new(),
            shared,
            identity,
            tls_policy,
        })
    }

    /// Bind the listener this participant answers on, if it runs one, and
    /// report which participant id it ended up owning.
    ///
    /// An explicit `bind_port` is taken as given and never searched around: the
    /// operator named that port, so a conflict has to surface rather than be
    /// worked around. Otherwise the domain formula is walked upwards until a free
    /// slot is found, which is what lets several participants share a host while
    /// every port stays computable by a peer. The walk stops at the end of this
    /// domain's own block — one step further would hand out the next domain's
    /// base port and break the isolation between domains.
    fn bind_listener(
        domain_id: u32,
        first_participant_id: u32,
        tuning: TcpSocketTuning,
        tls_policy: Option<Arc<TlsPolicyHandle>>,
        tcp_config: &TcpConfig,
        bind_port: BindPort,
    ) -> io::Result<(Option<TcpListener>, u32)> {
        let open = |port: u16, tls_policy: Option<Arc<TlsPolicyHandle>>| {
            TcpListener::new(
                port,
                tuning,
                tls_policy,
                tcp_config.tls_handshake_timeout,
                tcp_config.first_frame_timeout,
            )
        };

        let port_manager = tcp_config.port_manager;
        let max_participant_id = port_manager.max_tcp_participant_id();
        let (first_participant_id, last_participant_id) = match tcp_config.participant_id {
            Some(fixed_participant_id) => (fixed_participant_id, fixed_participant_id),
            None => (first_participant_id, max_participant_id),
        };

        let configured_port = match bind_port {
            BindPort::DialOnly => return Ok((None, first_participant_id)),
            BindPort::Ephemeral => Some(0),
            BindPort::Fixed(port) => Some(port),
            BindPort::Formula => None,
        };
        if let Some(port) = configured_port {
            return open(port, tls_policy)
                .map(|listener| (Some(listener), first_participant_id))
                .map_err(|e| {
                    log::error!(
                        "[TcpTransportPlugin] Failed to bind TCP listener on the configured \
                         port {} (domain={}): {}. int2dds.transport.TCPv4.bind_port is used \
                         as given, so give each participant its own port or drop the property \
                         to have one picked from the domain formula.",
                        port,
                        domain_id,
                        e
                    );
                    transport_io_error(
                        TransportErrorCode::TcpBindFailed,
                        format!(
                            "Failed to bind TCP listener on the configured port {} (domain={}): {}",
                            port, domain_id, e
                        ),
                    )
                });
        }

        if first_participant_id > max_participant_id {
            return Err(transport_io_error(
                TransportErrorCode::TcpBindFailed,
                format!(
                    "No TCP listening port left for domain {}: participant id {} is past the \
                     domain's last slot {}",
                    domain_id, first_participant_id, max_participant_id
                ),
            ));
        }

        let mut last_error = None;
        for participant_id in first_participant_id..=last_participant_id {
            let port = port_manager.calculate_tcp_physical_port(domain_id, participant_id)?;
            match open(port, tls_policy.clone()) {
                Ok(listener) => return Ok((Some(listener), participant_id)),
                Err(e)
                    if e.kind() == io::ErrorKind::AddrInUse
                        && tcp_config.participant_id.is_none() =>
                {
                    debug!(
                        "[TcpTransportPlugin] Port {} taken, trying participant id {}",
                        port,
                        participant_id + 1
                    );
                    last_error = Some(e);
                }
                Err(e) => {
                    log::error!(
                        "[TcpTransportPlugin] Failed to bind TCP listener on port {} for \
                         participant id {} (domain={}): {}",
                        port,
                        participant_id,
                        domain_id,
                        e
                    );
                    return Err(transport_io_error(
                        TransportErrorCode::TcpBindFailed,
                        format!(
                            "Failed to bind TCP listener on port {} for participant id {} \
                             (domain={}): {}",
                            port, participant_id, domain_id, e
                        ),
                    ));
                }
            }
        }

        let last_port = port_manager.calculate_tcp_physical_port(domain_id, last_participant_id)?;
        let first_port =
            port_manager.calculate_tcp_physical_port(domain_id, first_participant_id)?;
        log::error!(
            "[TcpTransportPlugin] No free TCP listening port for domain {}: ports {}..={} are \
             all in use. A domain holds at most {} participants per host; the next port belongs \
             to domain {}.",
            domain_id,
            first_port,
            last_port,
            max_participant_id + 1,
            domain_id + 1
        );
        Err(transport_io_error(
            TransportErrorCode::TcpBindFailed,
            format!(
                "No free TCP listening port for domain {} (tried {}..={}): {}",
                domain_id,
                first_port,
                last_port,
                last_error.map(|e| e.to_string()).unwrap_or_default()
            ),
        ))
    }

    /// Both discovery and user-data advertise the same standard TCP locator.
    /// Traffic separation is carried by frame kind, not by a logical port.
    fn advertised_tcp_locators(&self) -> Vec<Locator> {
        // Nothing listens here, so there is no address a peer could dial.
        if self.dial_only {
            return Vec::new();
        }

        // 1. Explicit WAN/NAT public endpoint takes precedence.
        if let Some(public_addr) = self.public_address {
            if let std::net::IpAddr::V4(v4) = public_addr.ip() {
                log::info!(
                    "[TcpTransportPlugin] WAN mode: advertising public address \
                     {} instead of :{}",
                    public_addr,
                    self.listener_port
                );
                return vec![Locator::from_tcp_v4(v4, public_addr.port() as u32)];
            }
            log::warn!(
                "[TcpTransportPlugin] Public address is not IPv4, \
                 falling back to LAN NICs"
            );
        }

        // 2. Generic IP override (carried over from develop's `init_locators`).
        if let Some(ext_ip) = crate::common::env::get_external_address() {
            return vec![Locator::from_tcp_v4(ext_ip, self.listener_port as u32)];
        }

        // 3. All local NICs.
        self.working_ips
            .iter()
            .filter_map(|ip_str| ip_str.parse::<Ipv4Addr>().ok())
            .map(|ip| Locator::from_tcp_v4(ip, self.listener_port as u32))
            .collect()
    }

    /// The ports this domain hands out to its TCP participants.
    fn domain_block(domain_id: u32, port_manager: &PortManager) -> std::ops::RangeInclusive<u16> {
        // No port at all for the domain's first slot leaves the block empty
        let Ok(first) = port_manager.calculate_tcp_physical_port(domain_id, 0) else {
            return std::ops::RangeInclusive::new(1, 0);
        };

        // Slots above 65535 have no port, so the block ends at u16::MAX
        let last = port_manager
            .calculate_tcp_physical_port(domain_id, port_manager.max_tcp_participant_id())
            .unwrap_or(u16::MAX);

        first..=last
    }

    /// Whether an outbound dial to `addr` is permitted. Restricted to what the
    /// dial gate admits unless `accept_undefined_peers` is set.
    ///
    /// Our own listener is exempt: nobody lists themselves as an initial peer,
    /// and what a Reader and a Writer of this participant exchange is not a dial
    /// — the sender keeps it in-process.
    fn should_dial(&self, addr: &SocketAddr) -> bool {
        self.sender.is_self_connection(addr)
            || self.accept_undefined_peers
            || self.dial_gate.permits(addr)
    }

    #[cfg(test)]
    pub(crate) fn reply_source_count(&self) -> usize {
        self.reply_sources.len()
    }

    /// Where a reply locator's owner was heard last, or the address the locator
    /// names when its owner was never heard.
    fn reply_destination(&self, locator: &Locator) -> SocketAddr {
        let named = SocketAddr::new(IpAddr::V4(locator.to_ip_v4_addr()), locator.port() as u16);
        locator
            .reply_owner()
            .and_then(|owner| self.reply_sources.get(&owner).map(|source| *source))
            .unwrap_or(named)
    }

    fn reply(&self, addr: SocketAddr, kind: FrameKind, data: &[u8]) -> io::Result<()> {
        match self.sender.reply_to(addr, kind, data) {
            Ok(()) => {
                // Checked first, so the samples to a known peer only ever read the set.
                if !self.reply_peers.contains(&addr) {
                    self.reply_peers.insert(addr);
                }
                Ok(())
            }
            Err(error) if error.kind() == io::ErrorKind::NotConnected => {
                self.reply_peers.remove(&addr);
                debug!("[TcpTransportPlugin] no connection from {addr} to reply on");
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// Report a peer this participant has discovered but is not allowed to
    /// answer, once per address.
    ///
    /// Record that a participant lives at `addr`, so announcements keep going
    /// there and the address is never given up on.
    fn note_participant_at(&self, addr: SocketAddr) {
        let first_sighting = match self.announce_targets.lock() {
            Ok(mut targets) => targets.confirm(addr),
            Err(poisoned) => poisoned.into_inner().confirm(addr),
        };
        if first_sighting {
            self.sender.forget_failures(addr);
        }
    }

    /// Only an address on a host this participant was meant to reach is
    /// reported — one already named in the configuration, or this host itself.
    /// A port outside the list there means a participant landed on a slot the
    /// list does not cover and the two will never match. A locator on any other
    /// host is the dial gate doing its job: a peer with several NICs advertises
    /// one locator per NIC, and skipping the ones not named is expected rather
    /// than a fault.
    fn report_unreachable_peer(&self, addr: &SocketAddr) {
        if !self.dial_gate.names_host(&addr.ip()) && !is_same_host(*addr) {
            return;
        }
        let first_report = match self.reported_unreachable.lock() {
            Ok(mut reported) => reported.insert(*addr),
            Err(_) => false,
        };
        if first_report {
            log::error!(
                "[TcpTransportPlugin] Discovered a participant at {} but it is not reachable \
                 through int2dds.initial_peers, so nothing will be sent to it and the two will \
                 not match. That host was meant to be reachable, so a participant landed on a \
                 port the list does not cover: add {} to the list.",
                addr,
                addr
            );
        }
    }
}

impl TransportPlugin for TcpTransportPlugin {
    fn identity_bytes(&self) -> Option<[u8; IDENTITY_LEN]> {
        self.identity
    }

    fn tls_policy(&self) -> Option<Arc<TlsPolicyHandle>> {
        self.tls_policy.clone()
    }

    fn reload_tls_policy(&self) -> io::Result<()> {
        match &self.tls_policy {
            Some(policy) => {
                policy.reload().inspect_err(|error| {
                    log::error!("TLS policy reload failed, the policy in force is kept: {error}");
                })?;
                self.sender.recheck_tls_peers(&policy.current());
                Ok(())
            }
            None => Err(io::Error::new(io::ErrorKind::Unsupported, "TCP runs without TLS")),
        }
    }

    /// A frame the socket will not take is queued rather than dropped, so no
    /// amount of traffic has to be held back to keep the peer from losing it.
    /// Reporting the largest value the announcement can carry is how that is
    /// said: a sender then never withholds bytes on this transport's account.
    ///
    /// The send queue's own budget still bounds memory, but exceeding it
    /// surfaces as an error the reliable path repairs, not as the silent loss
    /// a send window exists to avoid.
    fn advertised_receive_buffer_size(&self) -> Option<usize> {
        Some(STREAM_UNBOUNDED_RECEIVE_BYTES)
    }

    /// Every address a discovery or user-data send reaches is confirmed into the announcement
    /// list, and a confirmed address is announced to on every round.
    fn announces_to_each_known_peer(&self) -> bool {
        true
    }

    fn send(&self, data: &[u8], target: &SendTarget) -> io::Result<()> {
        match target {
            SendTarget::SPDPDiscovery { .. } => {
                // The list announcements go to is this transport's own: it
                // starts from the configuration and narrows to the peers that
                // answer, which the caller has no way to track.
                let targets = match self.announce_targets.lock() {
                    Ok(mut targets) => targets.due(Instant::now()),
                    Err(poisoned) => poisoned.into_inner().due(Instant::now()),
                };
                // Best-effort: a peer that fails must not abort the broadcast.
                for peer_addr in &targets {
                    let _ = self.sender.send_to_discovery(peer_addr, data);
                }
                let reply_peers: Vec<SocketAddr> =
                    self.reply_peers.iter().map(|peer| *peer).collect();
                for peer_addr in reply_peers {
                    let _ = self.reply(peer_addr, FrameKind::Discovery, data);
                }
                Ok(())
            }
            SendTarget::SEDPDiscovery(locator) | SendTarget::UserData(locator) => {
                if !locator.is_tcp() {
                    return Err(io::Error::new(io::ErrorKind::Unsupported, locator.kind_name()));
                }
                let kind = match target {
                    SendTarget::SEDPDiscovery(_) => FrameKind::Discovery,
                    SendTarget::UserData(_) => FrameKind::UserData,
                    SendTarget::SPDPDiscovery { .. } => unreachable!(),
                };
                // Nothing listens behind a reply locator: it is never dialed, nor
                // held to the dial gate, since the peer opened the connection.
                if locator.is_tcp_reply() {
                    return self.reply(self.reply_destination(locator), kind, data);
                }
                let addr = SocketAddr::new(
                    std::net::IpAddr::V4(locator.to_ip_v4_addr()),
                    locator.port() as u16,
                );
                if !self.should_dial(&addr) {
                    debug!("[TcpTransportPlugin] skip non-initial-peer locator {}", addr);
                    self.report_unreachable_peer(&addr);
                    return Ok(());
                }
                // Reaching this point means a participant was discovered there,
                // which is the only evidence that settles a guessed address.
                self.note_participant_at(addr);
                self.sender.send_to(addr, kind, data)
            }
        }
    }

    fn can_handle(&self, locator: &Locator) -> bool {
        locator.is_tcp()
    }

    fn advertised_metatraffic_unicast_locators(&self) -> Vec<Locator> {
        self.advertised_tcp_locators()
    }

    fn advertised_default_unicast_locators(&self) -> Vec<Locator> {
        self.advertised_tcp_locators()
    }

    fn advertised_default_multicast_locators(&self, _groups: Vec<Ipv4Addr>) -> Vec<Locator> {
        // TCP has no multicast — discovery uses unicast fan-out via SPDP.
        Vec::new()
    }

    fn ensure_user_multicast_listener(&self, _group: Ipv4Addr) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "TCP cannot receive user data over multicast",
        ))
    }

    fn take_discovery_multicast_source(&self) -> Option<MessageSource> {
        // TCP has no multicast — discovery uses unicast fan-out via SPDP.
        None
    }

    fn take_discovery_unicast_source(&self) -> Option<MessageSource> {
        None
    }

    fn take_user_data_unicast_source(&self) -> Option<MessageSource> {
        None
    }

    fn take_stream_source(&self) -> Option<MessageSource> {
        let listener = self.listener.lock().expect("tcp listener lock").take()?;
        Some(MessageSource::Tcp { listener, shared: Arc::clone(&self.shared) })
    }

    fn port(&self) -> u16 {
        self.listener_port
    }

    fn tcp_listener_port(&self) -> Option<u16> {
        (!self.dial_only).then_some(self.listener_port)
    }

    fn participant_id(&self) -> u32 {
        self.participant_id
    }

    fn close(&self) {
        // 1. One flag covers both halves, so neither side can be taken for
        //    live once close() has started.
        self.shutdown.store(true, Ordering::Release);

        // 2. The stream listening task owns the listener once it has taken it,
        //    and has already stopped by the time close() runs. Anything still
        //    in the slot never reached a task and is simply dropped.
        if let Ok(mut guard) = self.listener.lock() {
            drop(guard.take());
        }

        // 3. Drop every outbound connection.
        self.sender.shutdown();

        debug!("[TcpTransportPlugin] Closed");
    }

    fn note_tcp_source(&self, owner: GuidPrefix, source: SocketAddr) {
        let previous = self.reply_sources.insert(owner, source);
        if let Some(previous) = previous.filter(|previous| *previous != source) {
            self.reply_peers.remove(&previous);
        }
    }

    fn forget_reply_source(&self, owner: GuidPrefix) {
        if let Some((_, source)) = self.reply_sources.remove(&owner) {
            self.reply_peers.remove(&source);
        }
    }

    fn disconnect_peer(&self, locators: &[Locator]) {
        let mut seen: Vec<SocketAddr> = Vec::new();
        for locator in locators {
            if locator.is_tcp_reply() {
                let addr = self.reply_destination(locator);
                self.reply_peers.remove(&addr);
                self.sender.close_accepted(addr);
                continue;
            }
            if !locator.is_tcp() {
                continue;
            }
            let addr = SocketAddr::new(
                std::net::IpAddr::V4(locator.to_ip_v4_addr()),
                locator.port() as u16,
            );
            if !seen.contains(&addr) {
                seen.push(addr);
                let now = Instant::now();
                match self.announce_targets.lock() {
                    Ok(mut targets) => targets.revoke(addr, now),
                    Err(poisoned) => poisoned.into_inner().revoke(addr, now),
                }
                self.sender.disconnect_peer(addr);
            }
        }
    }
}

impl Drop for TcpTransportPlugin {
    fn drop(&mut self) {
        // Best-effort fallback when close() was not called explicitly. The
        // shared flag reaches the sender without depending on the last sender
        // Arc dying here.
        self.shutdown.store(true, Ordering::Release);

        if let Ok(mut guard) = self.listener.lock() {
            drop(guard.take());
        }
    }
}

// ── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rtps::transport::TransportType;
    use std::net::IpAddr;
    use std::sync::atomic::AtomicU32;

    use crate::rtps::transport::framing::{test_framed, test_message};
    use crate::rtps::transport::peer_spec::{PeerSpec, DEFAULT_PARTICIPANTS_PER_HOST};

    fn take_listener(plugin: &TcpTransportPlugin) -> TcpListener {
        match plugin.take_stream_source().expect("stream source") {
            MessageSource::Tcp { listener, .. } => listener,
            _ => panic!("expected a stream source"),
        }
    }

    fn pump(listener: &mut TcpListener, count: usize) -> Vec<(FrameKind, bytes::Bytes)> {
        let mut poll = mio::Poll::new().expect("poll");
        let mut events = mio::Events::with_capacity(64);
        let listener_token = listener.register(poll.registry()).expect("register");
        let mut collected = Vec::new();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);

        while collected.len() < count && std::time::Instant::now() < deadline {
            poll.poll(&mut events, Some(std::time::Duration::from_millis(50))).expect("poll");
            for event in &events {
                let token = event.token();
                if token == listener_token {
                    listener.accept_ready(poll.registry()).expect("accept");
                    continue;
                }
                while let Ok(Some(message)) = listener.get_message(token, poll.registry()) {
                    collected.push((message.kind, message.data));
                }
            }
        }
        collected
    }

    const BUILTIN_WRITER: u8 = 0xC2;
    const USER_WRITER: u8 = 0x02;

    /// The last domain whose whole TCP port block stays below 32768, where the
    /// ephemeral port range of every supported OS starts at the earliest.
    const LAST_TEST_DOMAIN: u32 = 100;

    /// Hands consecutive tests different domains, so parallel runs never share a
    /// port block.
    fn next_test_domain() -> u32 {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        NEXT.fetch_add(1, Ordering::SeqCst) % (LAST_TEST_DOMAIN + 1)
    }

    /// A test port inside the ephemeral range can already be held by an outgoing
    /// connection on the CI runner, which pushes a scanning participant to the next slot.
    #[test]
    fn a_test_domain_keeps_its_tcp_ports_below_the_ephemeral_range() {
        const EPHEMERAL_RANGE_START: u32 = 32768;
        let ports = PortManager::default();
        let port = |domain, participant_id| {
            u32::from(ports.calculate_tcp_physical_port(domain, participant_id).unwrap())
        };
        let base = port(0, 0);
        let domain = next_test_domain();
        let last_port = base
            + (port(1, 0) - base) * domain
            + (port(0, 1) - base) * ports.max_tcp_participant_id();

        assert!(
            last_port < EPHEMERAL_RANGE_START,
            "domain {domain} reaches TCP port {last_port}, inside the ephemeral range"
        );
    }

    fn make_plugin(domain: u32) -> TcpTransportPlugin {
        // These tests exercise the listener/runtime mechanics, not discovery, so
        // satisfy the pure-TCP initial-peers requirement with a dummy peer.
        let cfg = TcpConfig {
            initial_peers: vec!["127.0.0.1:7400".parse().unwrap()],
            bind_port: Ok(BindPort::Ephemeral),
            ..TcpConfig::default()
        };
        // Bind an ephemeral port rather than the domain-derived fixed port: the
        // latter lingers in TIME_WAIT and makes back-to-back suite runs fail with
        // AddrInUse. The tests below check against the *actual* listener port, so
        // the ephemeral choice is transparent to them.
        TcpTransportPlugin::new(
            domain,
            0,
            "127.0.0.1".to_string(),
            vec!["127.0.0.1".to_string()],
            [0u8; 12],
            cfg,
        )
        .expect("plugin creation")
    }

    fn make_scanning_plugin(domain: u32, bind_port: BindPort) -> io::Result<TcpTransportPlugin> {
        let cfg = TcpConfig {
            initial_peers: vec!["127.0.0.1:7400".parse().unwrap()],
            bind_port: Ok(bind_port),
            ..TcpConfig::default()
        };
        TcpTransportPlugin::new(
            domain,
            0,
            "127.0.0.1".to_string(),
            vec!["127.0.0.1".to_string()],
            [0u8; 12],
            cfg,
        )
    }

    /// A peer named by an address this host owns is also reachable at the
    /// loopback address discovery substitutes for it.
    #[test]
    fn a_same_host_peer_is_also_allowed_at_its_loopback_form() {
        let configured: SocketAddr = "127.0.0.2:8650".parse().unwrap();

        let gate = DialGate::new(
            &[configured.into()],
            None,
            TcpTransportPlugin::domain_block(0, &PortManager::default()),
        );

        assert!(gate.permits(&configured));
        assert!(gate.permits(&"127.0.0.1:8650".parse().unwrap()));
    }

    /// A host named with a port stands for that address alone.
    #[test]
    fn a_host_named_with_a_port_is_one_address() {
        let declared: PeerSpec = "192.168.0.5:7400".parse().unwrap();

        let peers = resolve_peers(&[declared]);

        assert_eq!(peers, vec![declared]);
        assert_eq!(
            candidates(
                &peers,
                |index| PortManager::default().calculate_tcp_physical_port(0, index).ok(),
                DEFAULT_PARTICIPANTS_PER_HOST
            ),
            vec![("192.168.0.5:7400".parse().unwrap(), true)]
        );
    }

    /// A host given the wildcard port stands for every slot of the domain.
    #[test]
    fn a_host_given_the_wildcard_is_the_whole_domain_range() {
        let named: PeerSpec = "192.168.0.5:0".parse().unwrap();

        let candidates = candidates(
            &resolve_peers(&[named]),
            |index| PortManager::default().calculate_tcp_physical_port(0, index).ok(),
            DEFAULT_PARTICIPANTS_PER_HOST,
        );

        assert_eq!(candidates.len(), DEFAULT_PARTICIPANTS_PER_HOST as usize);
        assert!(candidates.iter().all(|(_, declared)| !declared), "a guess is not declared");
        assert_eq!(
            candidates[0].0,
            format!(
                "192.168.0.5:{}",
                PortManager::default().calculate_tcp_physical_port(0, 0).unwrap()
            )
            .parse()
            .unwrap()
        );
    }

    #[test]
    fn the_wildcard_leaves_out_slots_whose_port_exceeds_65535() {
        let named: PeerSpec = "192.168.0.5:0".parse().unwrap();

        // Domain 232: slot 67 is 65534, slot 68 would be 65536
        let candidates = candidates(
            &resolve_peers(&[named]),
            |index| PortManager::default().calculate_tcp_physical_port(232, index).ok(),
            PortManager::default().max_tcp_participant_id() + 1,
        );
        let ports: Vec<u16> = candidates.iter().map(|(addr, _)| addr.port()).collect();

        assert_eq!(ports.len(), 68);
        assert_eq!(ports.first(), Some(&65400));
        assert_eq!(ports.last(), Some(&65534));
    }

    #[test]
    fn configured_search_width_preserves_valid_and_explicit_candidates() {
        use crate::dcps::infrastructure::qos_policy::PropertyQosPolicy;
        use crate::rtps::transport::TransportConfig;

        let wildcard: PeerSpec = "192.168.0.5:0".parse().unwrap();
        let explicit: PeerSpec = "192.168.0.6:7400".parse().unwrap();
        for (domain, base, requested, expected) in [
            (0, 40000, u32::MAX, 8512),
            (0, 40000, 2, 2),
            (0, 65535, u32::MAX, 1),
            (0, 65536, u32::MAX, 0),
            (1, 40000, u32::MAX, 0),
        ] {
            let mut property = PropertyQosPolicy::default();
            for (name, value) in [
                ("int2dds.transport.port_base", base.to_string()),
                ("int2dds.transport.domain_id_gain", u32::MAX.to_string()),
                ("int2dds.transport.participant_id_gain", "3".to_string()),
                ("int2dds.transport.TCPv4.peer_search_slots", requested.to_string()),
            ] {
                property.add_property(name, value, false);
            }
            let config = TcpConfig::from_property(&property, domain);
            assert_eq!(config.peer_search_slots, expected);
            let candidates = candidates(
                &[wildcard, explicit],
                |index| config.port_manager.calculate_tcp_physical_port(domain, index).ok(),
                config.peer_search_slots,
            );
            assert_eq!(candidates.len(), expected as usize + 1);
            for (id, (addr, declared)) in candidates[..expected as usize].iter().enumerate() {
                assert_eq!(addr.port() as u32, base + 3 * id as u32);
                assert!(!declared);
            }
            assert_eq!(candidates.last(), Some(&("192.168.0.6:7400".parse().unwrap(), true)));
        }
    }

    #[test]
    fn a_fixed_participant_id_is_not_searched_around() {
        let domain_id = next_test_domain();
        let searched = TcpConfig::default();
        let fixed = TcpConfig { participant_id: Some(0), ..TcpConfig::default() };

        let (first_listener, first_id) = TcpTransportPlugin::bind_listener(
            domain_id,
            0,
            TcpSocketTuning::default(),
            None,
            &searched,
            BindPort::Formula,
        )
        .expect("first listener");
        assert_eq!(first_id, 0);

        let error = match TcpTransportPlugin::bind_listener(
            domain_id,
            0,
            TcpSocketTuning::default(),
            None,
            &fixed,
            BindPort::Formula,
        ) {
            Ok(_) => panic!("a fixed participant id whose port is taken must fail"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("participant id 0"), "{error}");

        let (_, second_id) = TcpTransportPlugin::bind_listener(
            domain_id,
            0,
            TcpSocketTuning::default(),
            None,
            &searched,
            BindPort::Formula,
        )
        .expect("second listener");
        assert_eq!(second_id, 1);

        drop(first_listener);
    }

    /// Naming one host both ways is a contradiction, and the search wins.
    #[test]
    fn a_host_named_both_ways_is_searched_in_full() {
        let named: PeerSpec = "192.168.0.5:0".parse().unwrap();
        let declared: PeerSpec = "192.168.0.5:7400".parse().unwrap();
        let elsewhere: PeerSpec = "192.168.0.6:7400".parse().unwrap();

        let peers = resolve_peers(&[declared, named, elsewhere]);

        assert_eq!(peers, vec![named, elsewhere], "the port beside the searched host is dropped");
    }

    /// Nothing is added behind the operator's back: the list is what they wrote.
    #[test]
    fn no_host_is_taken_in_that_was_not_named() {
        let named: PeerSpec = "192.168.0.5:0".parse().unwrap();

        assert_eq!(resolve_peers(&[named]), vec![named]);
        assert!(resolve_peers(&[]).is_empty());
    }

    fn plugin_with(
        bind_port: Result<BindPort, String>,
        peers: Vec<PeerSpec>,
    ) -> io::Result<TcpTransportPlugin> {
        let cfg = TcpConfig {
            bind_port,
            transport_type: TransportType::TCP,
            accept_undefined_peers: false,
            initial_peers: peers,
            ..TcpConfig::default()
        };
        TcpTransportPlugin::new(
            next_test_domain(),
            0,
            "127.0.0.1".to_string(),
            vec!["127.0.0.1".to_string()],
            [0u8; 12],
            cfg,
        )
    }

    fn a_peer() -> Vec<PeerSpec> {
        vec!["127.0.0.1:1".parse().unwrap()]
    }

    #[test]
    fn a_listening_tcp_participant_without_peers_waits_for_peers_to_connect() {
        let plugin = plugin_with(Ok(BindPort::Ephemeral), Vec::new()).expect("plugin");
        let port = plugin.tcp_listener_port().expect("a listener");
        std::net::TcpStream::connect(("127.0.0.1", port)).expect("connect to the listener");
        plugin.close();
    }

    #[test]
    fn a_dial_only_tcp_participant_without_peers_is_refused() {
        let error = plugin_with(Ok(BindPort::DialOnly), Vec::new()).err().expect("refused");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("bind_port=-1"), "{error}");
    }

    #[test]
    fn a_dial_only_tcp_participant_with_a_public_address_is_refused() {
        let cfg = TcpConfig {
            bind_port: Ok(BindPort::DialOnly),
            initial_peers: a_peer(),
            public_address: Some("203.0.113.5:7400".parse().unwrap()),
            ..TcpConfig::default()
        };
        let error = TcpTransportPlugin::new(
            next_test_domain(),
            0,
            "127.0.0.1".to_string(),
            vec!["127.0.0.1".to_string()],
            [0u8; 12],
            cfg,
        )
        .err()
        .expect("refused");
        assert!(error.to_string().contains("public_address"), "{error}");
    }

    #[test]
    fn an_invalid_tcp_bind_port_is_refused_with_its_reason() {
        let reason = "invalid int2dds.transport.TCPv4.bind_port value 'abc'".to_string();
        let error = plugin_with(Err(reason.clone()), a_peer()).err().expect("refused");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), reason);
    }

    #[test]
    fn a_dial_only_tcp_participant_runs_no_listener_and_announces_nothing() {
        let plugin = plugin_with(Ok(BindPort::DialOnly), a_peer()).expect("plugin");
        assert_eq!(plugin.tcp_listener_port(), None);
        let Some(MessageSource::Tcp { listener, .. }) = plugin.take_stream_source() else {
            panic!("the connections it opens are still read");
        };
        assert_eq!(listener.port(), 0);
        assert!(plugin.advertised_metatraffic_unicast_locators().is_empty());
        assert!(plugin.advertised_default_unicast_locators().is_empty());
        plugin.close();
    }

    /// One side's stream source, read under a poll that lasts across reads.
    struct Reader {
        listener: TcpListener,
        poll: mio::Poll,
        token: mio::Token,
    }

    impl Reader {
        fn of(plugin: &TcpTransportPlugin) -> Self {
            let mut listener = take_listener(plugin);
            let poll = mio::Poll::new().expect("poll");
            let token = listener.register(poll.registry()).expect("register");
            Self { listener, poll, token }
        }

        fn read(&mut self, count: usize, wait: std::time::Duration) -> Vec<IncomingTcpMessage> {
            let mut events = mio::Events::with_capacity(64);
            let mut collected = Vec::new();
            let deadline = std::time::Instant::now() + wait;
            while collected.len() < count && std::time::Instant::now() < deadline {
                let mut tokens = self.listener.take_handed_over(self.poll.registry());
                self.poll
                    .poll(&mut events, Some(std::time::Duration::from_millis(20)))
                    .expect("poll");
                for event in &events {
                    if event.token() == self.token {
                        self.listener.accept_ready(self.poll.registry()).expect("accept");
                    } else {
                        tokens.push(event.token());
                    }
                }
                for token in tokens {
                    while let Ok(Some(message)) =
                        self.listener.get_message(token, self.poll.registry())
                    {
                        collected.push(message);
                    }
                }
            }
            collected
        }
    }

    use crate::rtps::transport::tcp::tcp_listener::IncomingTcpMessage;

    const REPLY_OWNER: GuidPrefix = [0x01, 0x19, 7, 7, 7, 7, 7, 7, 0, 0, 0, 1];

    /// A server without peers and a client behind NAT that only dials it, with
    /// the client's first announcement received, so its connection is up.
    struct ReplyPair {
        server: TcpTransportPlugin,
        server_reader: Reader,
        client: TcpTransportPlugin,
        client_reader: Reader,
        /// Where the server hears the client, which announces no locator.
        client_source: SocketAddr,
    }

    impl ReplyPair {
        fn connected() -> Self {
            let server = plugin_with(Ok(BindPort::Ephemeral), Vec::new()).expect("server");
            let server_port = server.tcp_listener_port().expect("server listener");
            let peer = format!("127.0.0.1:{server_port}").parse().unwrap();
            let client = plugin_with(Ok(BindPort::DialOnly), vec![peer]).expect("client");
            let mut server_reader = Reader::of(&server);
            let client_reader = Reader::of(&client);

            let hello = test_message(BUILTIN_WRITER, b"spdp from behind NAT");
            client.send(&hello, &SendTarget::SPDPDiscovery { initial_peers: &[] }).unwrap();
            let heard = server_reader.read(1, std::time::Duration::from_secs(5));
            assert_eq!(heard.len(), 1, "the server never heard the client");
            let client_source = heard[0].source;
            Self { server, server_reader, client, client_reader, client_source }
        }

        fn reply_locator(&self) -> Locator {
            let SocketAddr::V4(source) = self.client_source else { panic!("IPv4") };
            Locator::from_tcp_v4_reply(REPLY_OWNER, *source.ip(), u32::from(source.port()))
        }

        fn stop(self) {
            self.client.close();
            self.server.close();
        }
    }

    #[test]
    fn a_peer_without_a_listener_is_answered_over_its_own_connection() {
        let mut pair = ReplyPair::connected();
        let reply = test_message(USER_WRITER, b"user data back through NAT");

        pair.server.send(&reply, &SendTarget::UserData(&pair.reply_locator())).expect("reply");

        let received = pair.client_reader.read(1, std::time::Duration::from_secs(5));
        assert_eq!(received.len(), 1, "the reply never reached the client");
        assert_eq!(received[0].data.as_ref(), test_framed(&reply).as_slice());
        assert_eq!(pair.server.sender.connection_count(), 0, "a reply never dials");
        pair.stop();
    }

    /// The server's announcements have to keep reaching the client, or the
    /// client lets the server's lease run out.
    #[test]
    fn announcements_reach_a_peer_answered_by_reply() {
        let mut pair = ReplyPair::connected();
        let sedp = test_message(BUILTIN_WRITER, b"sedp");
        pair.server.send(&sedp, &SendTarget::SEDPDiscovery(&pair.reply_locator())).expect("reply");
        assert_eq!(pair.client_reader.read(1, std::time::Duration::from_secs(5)).len(), 1);

        let spdp = test_message(BUILTIN_WRITER, b"spdp");
        pair.server.send(&spdp, &SendTarget::SPDPDiscovery { initial_peers: &[] }).unwrap();

        let received = pair.client_reader.read(1, std::time::Duration::from_secs(5));
        assert_eq!(received.len(), 1, "the announcement never reached the client");
        assert_eq!(received[0].kind, FrameKind::Discovery);
        assert_eq!(received[0].data.as_ref(), test_framed(&spdp).as_slice());
        pair.stop();
    }

    #[test]
    fn a_peer_answered_where_it_was_heard_last() {
        let mut pair = ReplyPair::connected();
        let stale = Locator::from_tcp_v4_reply(REPLY_OWNER, Ipv4Addr::LOCALHOST, 9);
        pair.server.note_tcp_source(REPLY_OWNER, pair.client_source);

        let reply = test_message(USER_WRITER, b"to the address heard last");
        pair.server.send(&reply, &SendTarget::UserData(&stale)).expect("reply");

        assert_eq!(pair.client_reader.read(1, std::time::Duration::from_secs(5)).len(), 1);
        pair.stop();
    }

    #[test]
    fn disconnecting_a_reply_peer_closes_its_connection_and_stops_announcements() {
        let mut pair = ReplyPair::connected();
        let reply = pair.reply_locator();
        let sedp = test_message(BUILTIN_WRITER, b"sedp");
        pair.server.send(&sedp, &SendTarget::SEDPDiscovery(&reply)).expect("reply");
        assert_eq!(pair.client_reader.read(1, std::time::Duration::from_secs(5)).len(), 1);

        pair.server.disconnect_peer(std::slice::from_ref(&reply));

        assert!(pair.server.reply_peers.is_empty());
        assert!(pair.server.shared.accepted_from(&pair.client_source).is_none());
        pair.server.send(&sedp, &SendTarget::SEDPDiscovery(&reply)).expect("nothing to reply on");
        assert!(pair.client_reader.read(1, std::time::Duration::from_millis(300)).is_empty());
        pair.stop();
    }

    /// Nothing listens behind a reply locator, so a send to it without a
    /// connection to answer on dials nothing and is not an error.
    #[test]
    fn a_reply_locator_without_a_connection_is_never_dialed() {
        let plugin = plugin_with(Ok(BindPort::Ephemeral), Vec::new()).expect("plugin");
        let nowhere = Locator::from_tcp_v4_reply(REPLY_OWNER, Ipv4Addr::LOCALHOST, 9);

        let data = test_message(USER_WRITER, b"to nobody");
        plugin.send(&data, &SendTarget::UserData(&nowhere)).expect("no error");

        assert_eq!(plugin.sender.connection_count(), 0);
        assert!(plugin.reply_peers.is_empty());
        plugin.close();
    }

    /// A configured host is reachable at any slot of this domain's block, so a
    /// participant that shifted by a slot is still spoken to.
    #[test]
    fn a_configured_host_is_dialable_across_the_whole_domain_block() {
        const DOMAIN: u32 = 3;
        let first_slot = PortManager::default().calculate_tcp_physical_port(DOMAIN, 0).unwrap();
        let cfg = TcpConfig {
            bind_port: Ok(BindPort::Ephemeral),
            initial_peers: vec![format!("127.0.0.1:{first_slot}").parse().unwrap()],
            ..TcpConfig::default()
        };
        let plugin = TcpTransportPlugin::new(
            DOMAIN,
            0,
            "127.0.0.1".to_string(),
            vec!["127.0.0.1".to_string()],
            [0u8; 12],
            cfg,
        )
        .expect("plugin creation");

        let other_slot = PortManager::default().calculate_tcp_physical_port(DOMAIN, 7).unwrap();
        assert!(plugin.should_dial(&format!("127.0.0.1:{other_slot}").parse().unwrap()));

        let next_domain_slot =
            PortManager::default().calculate_tcp_physical_port(DOMAIN + 1, 0).unwrap();
        assert!(
            !plugin.should_dial(&format!("127.0.0.1:{next_domain_slot}").parse().unwrap()),
            "a port of the next domain is not this domain's to dial"
        );
        assert!(
            !plugin.should_dial(&format!("203.0.113.7:{other_slot}").parse().unwrap()),
            "an unconfigured host stays out regardless of the port"
        );

        plugin.close();
    }

    /// A configuration written only with the wildcard port carries no address at
    /// all, and the gate has to read that as a host list rather than as nothing
    /// configured.
    #[test]
    fn a_host_named_only_by_the_wildcard_still_closes_the_gate() {
        const DOMAIN: u32 = 4;
        let cfg = TcpConfig {
            bind_port: Ok(BindPort::Ephemeral),
            initial_peers: vec!["127.0.0.1:0".parse().unwrap()],
            ..TcpConfig::default()
        };
        let plugin = TcpTransportPlugin::new(
            DOMAIN,
            0,
            "127.0.0.1".to_string(),
            vec!["127.0.0.1".to_string()],
            [0u8; 12],
            cfg,
        )
        .expect("plugin creation");

        let slot = PortManager::default().calculate_tcp_physical_port(DOMAIN, 5).unwrap();
        assert!(plugin.should_dial(&format!("127.0.0.1:{slot}").parse().unwrap()));
        assert!(
            !plugin.should_dial(&format!("203.0.113.7:{slot}").parse().unwrap()),
            "a host nobody named stays out"
        );

        plugin.close();
    }

    /// A host given the wildcard carries no port, so the gate has to admit it by
    /// host alone — including under the loopback address its locators are
    /// rewritten to once the peer turns out to live here.
    #[test]
    fn a_same_host_peer_named_by_the_wildcard_is_dialable_at_its_loopback_form() {
        const DOMAIN: u32 = 9;
        let own_ip: IpAddr = "127.0.0.2".parse().unwrap();
        let cfg = TcpConfig {
            bind_port: Ok(BindPort::Ephemeral),
            initial_peers: vec![PeerSpec::searched(own_ip)],
            ..TcpConfig::default()
        };
        let plugin = TcpTransportPlugin::new(
            DOMAIN,
            0,
            "127.0.0.1".to_string(),
            vec!["127.0.0.1".to_string()],
            [0u8; 12],
            cfg,
        )
        .expect("plugin creation");

        let slot = PortManager::default().calculate_tcp_physical_port(DOMAIN, 5).unwrap();
        assert!(plugin.should_dial(&SocketAddr::new(own_ip, slot)), "the declared form");
        assert!(
            plugin.should_dial(&format!("127.0.0.1:{slot}").parse().unwrap()),
            "the loopback form discovery substitutes for it"
        );
        assert!(
            !plugin.should_dial(&format!("203.0.113.7:{slot}").parse().unwrap()),
            "a host nobody named stays out"
        );

        plugin.close();
    }

    /// With egress pinned, discovery reaches a same-host peer at the pinned
    /// address, so a peer named by loopback has to be dialable there too.
    #[test]
    fn a_same_host_peer_named_by_loopback_is_dialable_at_the_pinned_address() {
        let Some(pinned) = if_addrs::get_if_addrs()
            .unwrap_or_default()
            .into_iter()
            .map(|iface| iface.ip())
            .find(|ip| ip.is_ipv4() && !ip.is_loopback())
        else {
            return;
        };
        let domain = next_test_domain();
        let cfg = TcpConfig {
            bind_port: Ok(BindPort::Ephemeral),
            initial_peers: vec![PeerSpec::searched(IpAddr::V4(Ipv4Addr::LOCALHOST))],
            ..TcpConfig::default()
        };
        let plugin = TcpTransportPlugin::new(
            domain,
            0,
            pinned.to_string(),
            vec![pinned.to_string()],
            [0u8; 12],
            cfg,
        )
        .expect("plugin creation");

        let slot = PortManager::default().calculate_tcp_physical_port(domain, 1).unwrap();
        assert!(
            plugin.should_dial(&SocketAddr::new(pinned, slot)),
            "a same-host peer at the pinned address {pinned}:{slot} is refused"
        );

        plugin.close();
    }

    /// A pinned address is only checked for its form, so one this host does not
    /// own must not open the gate to whoever holds it.
    #[test]
    fn a_pinned_address_this_host_does_not_own_is_not_allowed() {
        let not_owned: IpAddr = "192.0.2.10".parse().unwrap();
        let loopback = PeerSpec::searched(IpAddr::V4(Ipv4Addr::LOCALHOST));

        let gate = DialGate::new(
            &[loopback],
            Some(not_owned),
            TcpTransportPlugin::domain_block(0, &PortManager::default()),
        );

        assert!(!gate.names_host(&not_owned));
    }

    /// A peer on another host is never rewritten, so the gate stays exactly as
    /// the operator declared it.
    #[test]
    fn a_peer_on_another_host_is_left_as_configured() {
        let configured: SocketAddr = "203.0.113.7:8650".parse().unwrap();

        let gate = DialGate::new(
            &[configured.into()],
            None,
            TcpTransportPlugin::domain_block(0, &PortManager::default()),
        );

        assert!(gate.permits(&configured));
        assert!(!gate.permits(&"127.0.0.1:8650".parse().unwrap()));
    }

    /// Two participants on one host and domain both come up, on adjacent slots
    /// of the same domain block.
    #[test]
    fn a_second_participant_takes_the_next_slot_in_the_domain_block() {
        let domain = next_test_domain();
        let first = make_scanning_plugin(domain, BindPort::Formula).expect("first plugin");
        let second = make_scanning_plugin(domain, BindPort::Formula).expect("second plugin");

        assert_eq!(first.participant_id(), 0);
        assert_eq!(second.participant_id(), 1);
        assert_eq!(
            second.tcp_listener_port().expect("second port"),
            first.tcp_listener_port().expect("first port") + 2
        );

        first.close();
        second.close();
    }

    /// A pinned port is used as given: the walk that finds a free slot must not
    /// silently move a participant off the port an operator named.
    #[test]
    fn a_pinned_bind_port_is_never_searched_around() {
        let occupied = std::net::TcpListener::bind("0.0.0.0:0").expect("occupy a port");
        let port = occupied.local_addr().expect("local addr").port();

        let result = make_scanning_plugin(next_test_domain(), BindPort::Fixed(port));

        assert!(result.is_err());
        drop(occupied);
    }

    /// Plugin construction succeeds and the OS accepts TCP connections on
    /// the reported listener port.
    #[test]
    fn plugin_creates_and_listens() {
        let plugin = make_plugin(next_test_domain());
        let port = plugin.tcp_listener_port().expect("listener port");
        assert!(port != 0);

        let _stream = std::net::TcpStream::connect(format!("127.0.0.1:{}", port))
            .expect("connect to listener");

        plugin.close();
    }

    /// One stream source carries both kinds, and it is handed out exactly once.
    #[test]
    fn take_sources_are_one_shot() {
        let plugin = make_plugin(next_test_domain());

        assert!(plugin.take_discovery_unicast_source().is_none());
        assert!(plugin.take_user_data_unicast_source().is_none());

        assert!(plugin.take_stream_source().is_some());
        assert!(plugin.take_stream_source().is_none());

        plugin.close();
    }

    /// Dropping the plugin marks the outbound side shut down even when the
    /// sender's own `Drop` cannot: an outside `Arc` keeps the sender alive
    /// past the plugin.
    #[test]
    fn drop_shuts_down_the_outbound_side_through_the_shared_flag() {
        let plugin = make_plugin(next_test_domain());
        let port = plugin.tcp_listener_port().expect("listener port");

        let client =
            std::net::TcpStream::connect(format!("127.0.0.1:{}", port)).expect("client connect");

        let sender = Arc::clone(&plugin.sender);
        assert!(!sender.is_shut_down());

        drop(plugin);

        assert!(
            sender.is_shut_down(),
            "plugin Drop must shut the outbound side down via the shared flag"
        );

        drop(client);
    }

    /// `close()` is idempotent and does not hang on the second call.
    #[test]
    fn close_is_idempotent() {
        let plugin = make_plugin(next_test_domain());
        plugin.close();
        plugin.close();
    }

    /// Discovery and user-data advertise the same standard physical locator.
    #[test]
    fn advertised_locators_share_the_physical_port() {
        let plugin = make_plugin(next_test_domain());
        let port = plugin.tcp_listener_port().expect("listener port");

        let meta = plugin.advertised_metatraffic_unicast_locators();
        assert!(!meta.is_empty(), "expected at least one advertised locator");
        for loc in &meta {
            assert!(loc.is_tcp());
            assert_eq!(loc.port(), port as u32);
        }

        let def = plugin.advertised_default_unicast_locators();
        for loc in &def {
            assert_eq!(loc.port(), port as u32);
        }
        assert_eq!(meta, def);

        plugin.close();
    }

    /// A sender at participant_id 0 reaches a listener at participant_id 1
    /// through the shared physical locator.
    #[test]
    fn send_reaches_listener_with_mismatched_participant_id() {
        let domain = next_test_domain();

        // Receiver at participant_id 1.
        let recv_cfg = TcpConfig {
            bind_port: Ok(BindPort::Ephemeral),
            initial_peers: vec!["127.0.0.1:1".parse().unwrap()],
            ..TcpConfig::default()
        };
        let receiver = TcpTransportPlugin::new(
            domain,
            1,
            "127.0.0.1".to_string(),
            vec!["127.0.0.1".to_string()],
            [0x11u8; 12],
            recv_cfg,
        )
        .expect("receiver");
        let recv_port = receiver.listener_port;

        // Sender at participant_id 0, allowed to dial the receiver.
        let send_cfg = TcpConfig {
            bind_port: Ok(BindPort::Ephemeral),
            initial_peers: vec![format!("127.0.0.1:{recv_port}").parse().unwrap()],
            ..TcpConfig::default()
        };
        let sender = TcpTransportPlugin::new(
            domain,
            0,
            "127.0.0.1".to_string(),
            vec!["127.0.0.1".to_string()],
            [0x00u8; 12],
            send_cfg,
        )
        .expect("sender");

        let mut listener = take_listener(&receiver);

        // Participant ids do not affect the shared physical TCP locator.
        let loc =
            receiver.advertised_default_unicast_locators().into_iter().next().expect("locator");
        assert_eq!(loc.port(), recv_port as u32);

        let rtps = test_message(USER_WRITER, b"payload");
        sender.send(&rtps, &SendTarget::UserData(&loc)).expect("send");

        let received = pump(&mut listener, 1);
        assert_eq!(received.len(), 1, "receiver got no frame despite pid mismatch");
        assert_eq!(received[0].0, FrameKind::UserData);
        assert_eq!(received[0].1.as_ref(), test_framed(&rtps).as_slice());

        sender.close();
        receiver.close();
    }

    #[test]
    fn discovery_and_user_data_open_two_role_connections() {
        let domain = next_test_domain();
        let recv_cfg = TcpConfig {
            bind_port: Ok(BindPort::Ephemeral),
            initial_peers: vec!["127.0.0.1:1".parse().unwrap()],
            ..TcpConfig::default()
        };
        let receiver = TcpTransportPlugin::new(
            domain,
            1,
            "127.0.0.1".to_string(),
            vec!["127.0.0.1".to_string()],
            [0x22; 12],
            recv_cfg,
        )
        .unwrap();
        let receiver_addr: SocketAddr =
            format!("127.0.0.1:{}", receiver.listener_port).parse().unwrap();

        let send_cfg = TcpConfig {
            bind_port: Ok(BindPort::Ephemeral),
            initial_peers: vec![receiver_addr.into()],
            ..TcpConfig::default()
        };
        let sender = TcpTransportPlugin::new(
            domain,
            0,
            "127.0.0.1".to_string(),
            vec!["127.0.0.1".to_string()],
            [0x11; 12],
            send_cfg,
        )
        .unwrap();

        let mut listener = take_listener(&receiver);
        let locator = Locator::from_tcp_v4(Ipv4Addr::LOCALHOST, receiver.listener_port as u32);

        let discovery = test_message(BUILTIN_WRITER, b"discovery");
        let user = test_message(USER_WRITER, b"user");
        sender.send(&discovery, &SendTarget::SEDPDiscovery(&locator)).unwrap();
        sender.send(&user, &SendTarget::UserData(&locator)).unwrap();
        let received = pump(&mut listener, 2);
        assert_eq!(received.len(), 2, "both frames must arrive");
        let discovery_frame = received
            .iter()
            .find(|(kind, _)| *kind == FrameKind::Discovery)
            .expect("discovery frame");
        let user_frame =
            received.iter().find(|(kind, _)| *kind == FrameKind::UserData).expect("user frame");
        assert_eq!(discovery_frame.1.as_ref(), test_framed(&discovery).as_slice());
        assert_eq!(user_frame.1.as_ref(), test_framed(&user).as_slice());
        assert_eq!(sender.sender.connection_count(), 2);
        assert_eq!(listener.connection_count(), 2);

        sender.close();
        receiver.close();
    }

    /// The fan-out hands its dials to a worker, so the announcement that
    /// triggered one still has to reach the peer, and a peer nobody answers must
    /// not hold up the peers that follow it in the list.
    #[test]
    fn an_announcement_survives_the_handoff_to_the_dial_worker() {
        let domain = next_test_domain();
        let recv_cfg = TcpConfig {
            bind_port: Ok(BindPort::Ephemeral),
            initial_peers: vec!["127.0.0.1:1".parse().unwrap()],
            ..TcpConfig::default()
        };
        let receiver = TcpTransportPlugin::new(
            domain,
            1,
            "127.0.0.1".to_string(),
            vec!["127.0.0.1".to_string()],
            [0x44; 12],
            recv_cfg,
        )
        .unwrap();
        let receiver_addr: SocketAddr =
            format!("127.0.0.1:{}", receiver.listener_port).parse().unwrap();

        let dead: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let send_cfg = TcpConfig {
            bind_port: Ok(BindPort::Ephemeral),
            initial_peers: vec![dead.into(), receiver_addr.into()],
            ..TcpConfig::default()
        };
        let sender = TcpTransportPlugin::new(
            domain,
            0,
            "127.0.0.1".to_string(),
            vec!["127.0.0.1".to_string()],
            [0x33; 12],
            send_cfg,
        )
        .unwrap();

        let mut listener = take_listener(&receiver);
        let announcement = test_message(BUILTIN_WRITER, b"spdp");
        sender.send(&announcement, &SendTarget::SPDPDiscovery { initial_peers: &[] }).unwrap();

        let received = pump(&mut listener, 1);
        assert_eq!(received.len(), 1, "the announcement must reach the peer that answers");
        assert_eq!(received[0].0, FrameKind::Discovery);
        assert_eq!(received[0].1.as_ref(), test_framed(&announcement).as_slice());

        sender.close();
        receiver.close();
    }

    /// The announcement is all that keeps a discovered peer from expiring this participant, so a
    /// guessed address must be announced to on every round once a discovery send has reached it.
    #[test]
    fn a_peer_reached_by_a_discovery_send_is_announced_to_every_round() {
        let domain = next_test_domain();
        let receiver = make_scanning_plugin(domain, BindPort::Formula).expect("receiver");
        // The receiver is the only slot guessed, so the first round reaches it at
        // once on a host where an empty port takes a connect timeout to fail.
        let send_cfg = TcpConfig {
            bind_port: Ok(BindPort::Ephemeral),
            initial_peers: vec!["127.0.0.1:0".parse().unwrap()],
            peer_search_slots: 1,
            ..TcpConfig::default()
        };
        let sender = TcpTransportPlugin::new(
            domain,
            1,
            "127.0.0.1".to_string(),
            vec!["127.0.0.1".to_string()],
            [0x55; 12],
            send_cfg,
        )
        .unwrap();

        let mut listener = take_listener(&receiver);
        let locator = Locator::from_tcp_v4(Ipv4Addr::LOCALHOST, receiver.listener_port as u32);
        let announce = |payload: &[u8]| {
            let announcement = test_message(BUILTIN_WRITER, payload);
            sender.send(&announcement, &SendTarget::SPDPDiscovery { initial_peers: &[] }).unwrap();
            announcement
        };

        let guessed_first = announce(b"guessed-1");
        // A connection opened by the discovery send below would make the dial worker drop the
        // queued first announcement.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while sender.sender.connection_count() == 0 && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let guessed_second = announce(b"guessed-2");
        let discovery = test_message(BUILTIN_WRITER, b"sedp");
        sender.send(&discovery, &SendTarget::SEDPDiscovery(&locator)).unwrap();
        let reached_first = announce(b"reached-1");
        let reached_second = announce(b"reached-2");

        let received: Vec<Vec<u8>> =
            pump(&mut listener, 4).into_iter().map(|(_, data)| data.to_vec()).collect();
        let arrived = |message: &[u8]| received.contains(&test_framed(message));
        assert!(arrived(&guessed_first), "the first round tries every guess");
        assert!(!arrived(&guessed_second), "an unanswered guess is not asked again at once");
        assert!(arrived(&discovery));
        assert!(arrived(&reached_first), "a reached peer is announced to");
        assert!(arrived(&reached_second), "and on every round, not on the aging schedule");

        sender.close();
        receiver.close();
    }

    fn make_tls_plugin(domain: u32, tls: Option<Arc<TlsConfig>>) -> TcpTransportPlugin {
        let cfg = TcpConfig {
            initial_peers: vec!["127.0.0.1:7400".parse().unwrap()],
            bind_port: Ok(BindPort::Ephemeral),
            ..TcpConfig::default()
        };
        TcpTransportPlugin::new_with_tls(
            domain,
            0,
            "127.0.0.1".to_string(),
            vec!["127.0.0.1".to_string()],
            [0u8; 12],
            tls,
            cfg,
        )
        .expect("plugin creation")
    }

    fn self_signed_tls(dir: &std::path::Path) -> Arc<TlsConfig> {
        let generated = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let cert_file = dir.join("cert.pem");
        let key_file = dir.join("key.pem");
        std::fs::write(&cert_file, generated.cert.pem()).unwrap();
        std::fs::write(&key_file, generated.key_pair.serialize_pem()).unwrap();
        Arc::new(TlsConfig {
            ca_file: cert_file.clone(),
            cert_file,
            key_file,
            server_name: Some("localhost".to_string()),
            verify_peer: true,
            revocation: None,
            allow_file: None,
            deny_file: None,
        })
    }

    #[test]
    fn identity_bytes_come_from_the_configured_leaf_certificate() {
        let first_dir = tempfile::tempdir().unwrap();
        let second_dir = tempfile::tempdir().unwrap();
        let first_tls = self_signed_tls(first_dir.path());

        let first = make_tls_plugin(next_test_domain(), Some(Arc::clone(&first_tls)));
        let second = make_tls_plugin(next_test_domain(), Some(self_signed_tls(second_dir.path())));
        let plain = make_tls_plugin(next_test_domain(), None);
        let unverified_dir = tempfile::tempdir().unwrap();
        let mut unverified_tls = (*self_signed_tls(unverified_dir.path())).clone();
        unverified_tls.verify_peer = false;
        let unverified_leaf = unverified_tls.load_cert_chain().unwrap().remove(0);
        let unverified = make_tls_plugin(next_test_domain(), Some(Arc::new(unverified_tls)));

        let leaf = first_tls.load_cert_chain().unwrap().remove(0);
        assert_eq!(first.identity_bytes(), Some(identity_from_cert(&leaf)));
        assert_ne!(first.identity_bytes(), second.identity_bytes());
        assert_eq!(plain.identity_bytes(), None);
        assert_eq!(unverified.identity_bytes(), Some(identity_from_cert(&unverified_leaf)));

        first.close();
        second.close();
        plain.close();
        unverified.close();
    }

    #[test]
    fn identity_matches_the_certificate_presented_while_the_file_changes() {
        let dir = tempfile::tempdir().unwrap();
        let key = rcgen::KeyPair::generate().unwrap();
        let cert_for = |name: &str| {
            rcgen::CertificateParams::new(vec![name.to_string()])
                .unwrap()
                .self_signed(&key)
                .unwrap()
                .pem()
        };
        let cert_file = dir.path().join("cert.pem");
        let key_file = dir.path().join("key.pem");
        let (first, second) = (cert_for("first"), cert_for("second"));
        std::fs::write(&cert_file, &first).unwrap();
        std::fs::write(&key_file, key.serialize_pem()).unwrap();
        let tls = Arc::new(TlsConfig {
            ca_file: cert_file.clone(),
            cert_file: cert_file.clone(),
            key_file,
            server_name: None,
            verify_peer: true,
            revocation: None,
            allow_file: None,
            deny_file: None,
        });

        let finished = Arc::new(AtomicBool::new(false));
        let rotation = {
            let finished = Arc::clone(&finished);
            let staged = dir.path().join("staged.pem");
            std::thread::spawn(move || {
                while !finished.load(Ordering::Relaxed) {
                    for pem in [&first, &second] {
                        std::fs::write(&staged, pem).unwrap();
                        std::fs::rename(&staged, &cert_file).unwrap();
                    }
                }
            })
        };

        let mut mismatches = 0;
        for _ in 0..200 {
            let plugin = make_tls_plugin(next_test_domain(), Some(Arc::clone(&tls)));
            let presented = plugin.tls_policy.as_ref().unwrap().own_leaf();
            if plugin.identity_bytes() != Some(identity_from_cert(presented)) {
                mismatches += 1;
            }
            plugin.close();
        }
        finished.store(true, Ordering::Relaxed);
        rotation.join().unwrap();

        assert_eq!(mismatches, 0);
    }

    #[test]
    fn only_a_tls_participant_can_reload_its_policy() {
        let dir = tempfile::tempdir().unwrap();
        let tls = make_tls_plugin(next_test_domain(), Some(self_signed_tls(dir.path())));
        let plain = make_tls_plugin(next_test_domain(), None);

        assert!(tls.reload_tls_policy().is_ok());
        let error = plain.reload_tls_policy().unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);

        tls.close();
        plain.close();
    }
}
