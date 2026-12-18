//! QUIC transport plugin: the core's side of the QUIC engine. It decides who
//! is dialed and what each message is, binds the endpoint and holds the TLS
//! policy; the engine carries the connections.

use std::collections::{HashMap, HashSet};
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4, ToSocketAddrs, UdpSocket};
use std::ops::RangeInclusive;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use log::{debug, info};
use socket2::{Domain, Protocol, SockAddr, Socket, Type};

use crate::rtps::common::guid::GuidPrefix;
use crate::rtps::common::locator::{is_same_host, routed_quic_locators, Locator};
use crate::rtps::messages::submessage_id::SubmessageId;
use crate::rtps::messages::traffic_class::first_endpoint_submessage;
use crate::rtps::transport::bind_port::BindPort;
use crate::rtps::transport::peer_candidates::{AnnounceTargets, PEER_PRUNE_DELAY};
use crate::rtps::transport::peer_gate::{candidates, resolve_peers, DialGate};
use crate::rtps::transport::plugin::{
    DeliveryKind, IncomingMessage, ListenLoop, ListenLoopHandler, LoopWaker, MessageSource,
    SendTarget, TransportPlugin,
};
use crate::rtps::transport::port_manager::PortManager;
use crate::rtps::transport::quic::engine::{
    BridgeTarget, Delivery, DeliverySink, EngineLoop, EngineSettings, EngineWaker, MessageKind,
    QuicEngine, StreamKey, TransportSettings,
};
use crate::rtps::transport::quic::quic_config::QuicConfig;
use crate::rtps::transport::quic::quic_host::{credentials_from, CoreQuicHost};
use crate::rtps::transport::quic::quic_properties::{
    PROP_QUIC_BRIDGE, PROP_QUIC_BRIDGE_SERVER_NAME, PROP_QUIC_PUBLIC_ADDRESS,
};
use crate::rtps::transport::tls::identity::{identity_from_cert, IDENTITY_LEN};
use crate::rtps::transport::tls::policy::TlsPolicyHandle;
use crate::rtps::transport::tls::TlsConfig;

/// Largest value the receive-buffer announcement can carry.
const UNBOUNDED_RECEIVE_BYTES: usize = u32::MAX as usize;

pub(crate) struct QuicTransportPlugin {
    domain_id: u32,
    participant_id: u32,
    working_ips: Vec<String>,
    listener_port: u16,

    dial_gate: DialGate,

    /// Where announcements go, and how that list settles as peers answer or
    /// fail to.
    announce_targets: Arc<Mutex<AnnounceTargets>>,

    /// Addresses already named by `report_unreachable_peer`, so one
    /// misconfigured peer is reported once instead of every announcement.
    reported_unreachable: Mutex<HashSet<SocketAddr>>,

    /// Advertised in place of the per-NIC addresses when the participant sits
    /// behind NAT and its peers cannot reach those.
    public_address: Option<PublicAddress>,

    accept_undefined_peers: bool,

    /// No listener: nothing is announced, and every connection is one this participant opened.
    dial_only: bool,

    /// Peers without a listener this participant has answered over their own
    /// connection, which the announcements reach the same way.
    reply_peers: Mutex<HashSet<SocketAddr>>,

    /// Where each peer was last heard from over QUIC: a reply locator holds
    /// the address of the connection it was made from, which a reconnect leaves.
    reply_sources: Mutex<HashMap<GuidPrefix, SocketAddr>>,

    /// Send every message as a QUIC DATAGRAM rather than on a stream.
    engine: QuicEngine,

    /// Take-once: the DDS layer runs the receive loop after the first call.
    listener: Mutex<Option<EngineLoop>>,

    /// Bytes of our own leaf certificate that the participant's GUID prefix
    /// carries, so peers can tie every message back to the connection it
    /// authenticated on.
    identity: Option<[u8; IDENTITY_LEN]>,

    tls_policy: Arc<TlsPolicyHandle>,

    /// Registered with once the participant's GUID prefix is known.
    bridge: Option<ResolvedBridge>,

    quic_config: QuicConfig,
}

impl QuicTransportPlugin {
    /// The listener, taken once. Kept separate from `take_stream_source` so the
    /// concrete listener is reachable without the boxed trait object.
    pub(crate) fn take_listener(&self) -> Option<EngineLoop> {
        self.listener.lock().ok()?.take()
    }

    pub(crate) fn new(
        domain_id: u32,
        participant_id: u32,
        working_ips: Vec<String>,
        tls_config: Option<Arc<TlsConfig>>,
        quic_config: QuicConfig,
    ) -> io::Result<Self> {
        let bind_port = quic_config
            .bind_port
            .clone()
            .map_err(|reason| io::Error::new(io::ErrorKind::InvalidInput, reason))?;
        let peers = resolve_peers(&quic_config.initial_peers);
        let connect_timeout = quic_config.connect_timeout;
        let dial_retry_interval = quic_config.dial_retry_interval;

        // bind_port=-1 is a participant behind NAT that only dials out. Without
        // peers to dial it could do nothing at all, and with no listener it has
        // no address to publish, so both are refused before anything is bound.
        let dial_only = bind_port == BindPort::DialOnly;
        // A punch opens only when each side takes the other's dial.
        if dial_only && quic_config.bridge.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "int2dds.transport.QUICv4.bind_port=-1 runs no QUIC listener, so it cannot take \
                 the dials a Bridge introduction punches through: drop bind_port=-1 to use \
                 int2dds.transport.QUICv4.bridge",
            ));
        }
        if dial_only && peers.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "int2dds.transport.QUICv4.bind_port=-1 runs no QUIC listener, so set \
                 int2dds.initial_peers to the peers this participant connects to",
            ));
        }
        if dial_only && quic_config.public_address.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "int2dds.transport.QUICv4.bind_port=-1 runs no QUIC listener, so it has no \
                 int2dds.transport.QUICv4.public_address to announce",
            ));
        }
        let public_address = resolve_public_address(quic_config.public_address.as_deref())?;
        if peers.is_empty() && quic_config.bridge.is_none() {
            info!(
                "[QuicTransportPlugin] No QUIC initial peers (domain={domain_id}): this \
                 participant answers the peers that connect to it. Set int2dds.initial_peers \
                 to reach a peer itself."
            );
        }

        let port_manager = quic_config.port_manager;
        let dial_gate = DialGate::new(&peers, None, Self::domain_block(domain_id, &port_manager));
        let announce_targets = Arc::new(Mutex::new(AnnounceTargets::new(
            candidates(
                &peers,
                |index| port_manager.calculate_quic_physical_port(domain_id, index).ok(),
                quic_config.peer_search_slots,
            ),
            Some(PEER_PRUNE_DELAY),
            Instant::now(),
        )));

        let Some(tls_config) = tls_config else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "QUIC transport requires TLS certificates \
                 (int2dds.tls.ca_file/cert_file/key_file)",
            ));
        };
        let server_name = tls_config.server_name.clone();
        let bridge = resolve_bridge(&quic_config, server_name.as_deref())?;
        let identity = tls_config.load_cert_chain()?.first().map(identity_from_cert);

        if !tls_config.verify_peer {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "QUIC always uses mutual TLS, so {}=false is not supported on it",
                    crate::rtps::transport::tls::config::keys::VERIFY_PEER
                ),
            ));
        }
        let tls_policy = Arc::new(TlsPolicyHandle::new(&tls_config)?);
        let credentials = credentials_from(&tls_policy)?;

        let (socket, participant_id) =
            Self::bind_endpoint(domain_id, participant_id, &quic_config, bind_port)?;
        let (engine, listener) = QuicEngine::open(
            socket,
            EngineSettings {
                transport: transport_settings(&quic_config),
                server_name,
                connect_timeout,
                dial_retry_interval,
                send_queue_bytes: quic_config.send_queue_bytes,
                accept_connections: !dial_only,
                udp_gro: quic_config.udp_gro,
            },
            credentials,
            Arc::new(CoreQuicHost::new(Arc::clone(&tls_policy), Arc::clone(&announce_targets))),
        )?;
        let listener_port = engine.local_port();

        info!(
            "[QuicTransportPlugin] Created (domain={}, pid={}, port={})",
            domain_id, participant_id, listener_port
        );

        Ok(Self {
            domain_id,
            participant_id,
            working_ips,
            listener_port,
            dial_gate,
            announce_targets,
            reported_unreachable: Mutex::new(HashSet::new()),
            public_address,
            accept_undefined_peers: quic_config.accept_undefined_peers,
            dial_only,
            reply_peers: Mutex::new(HashSet::new()),
            reply_sources: Mutex::new(HashMap::new()),
            engine,
            listener: Mutex::new(Some(listener)),
            identity,
            tls_policy,
            bridge,
            quic_config,
        })
    }

    /// Both discovery and user-data advertise the same locator. Traffic kind
    /// is recovered from each message, not from a port.
    fn advertised_quic_locators(&self) -> Vec<Locator> {
        if self.dial_only {
            return Vec::new();
        }

        if let Some(public) = self.public_address {
            let port = public.port.unwrap_or(self.listener_port);
            return vec![Locator::from_quic_v4(public.ip, port as u32)];
        }

        if let Some(ext_ip) = crate::common::env::get_external_address() {
            return vec![Locator::from_quic_v4(ext_ip, self.listener_port as u32)];
        }

        self.working_ips
            .iter()
            .filter_map(|ip_str| ip_str.parse::<Ipv4Addr>().ok())
            .map(|ip| Locator::from_quic_v4(ip, self.listener_port as u32))
            .collect()
    }

    /// Bind the socket this participant answers on, and report which
    /// participant id it ended up owning.
    ///
    /// An explicit `bind_port` is taken as given and never searched around: the
    /// operator named that port, so a conflict has to surface rather than be
    /// worked around. Otherwise the domain formula is walked upwards until a free
    /// slot is found, which is what lets several participants share a host while
    /// every port stays computable by a peer. The walk stops at the end of this
    /// domain's own block — one step further would hand out the next domain's
    /// base port and break the isolation between domains.
    fn bind_endpoint(
        domain_id: u32,
        first_participant_id: u32,
        quic_config: &QuicConfig,
        bind_port: BindPort,
    ) -> io::Result<(UdpSocket, u32)> {
        // One socket serves both directions, so a peer dialing back reaches the advertised port.
        // The port is never shared, so a bind on a held port fails and the walk below moves on.
        let open = |port: u16| -> io::Result<UdpSocket> {
            let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
            if let Some(size) = quic_config.so_rcvbuf {
                socket.set_recv_buffer_size(size)?;
            }
            if let Some(size) = quic_config.so_sndbuf {
                socket.set_send_buffer_size(size)?;
            }
            let bind_addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port));
            socket.bind(&SockAddr::from(bind_addr))?;

            let std_sock: UdpSocket = socket.into();
            std_sock.set_nonblocking(true)?;
            Ok(std_sock)
        };

        let port_manager = quic_config.port_manager;
        let max_participant_id = port_manager.max_quic_participant_id()?;
        let (first_participant_id, last_participant_id) = match quic_config.participant_id {
            Some(fixed_participant_id) => (fixed_participant_id, fixed_participant_id),
            None => (first_participant_id, max_participant_id),
        };

        // A participant without a listener still needs a socket to dial from.
        let configured_port = match bind_port {
            BindPort::DialOnly | BindPort::Ephemeral => Some(0),
            BindPort::Fixed(port) => Some(port),
            BindPort::Formula => None,
        };
        if let Some(port) = configured_port {
            return open(port).map(|socket| (socket, first_participant_id)).map_err(|e| {
                log::error!(
                    "[QuicTransportPlugin] Failed to bind QUIC endpoint on the configured port {} \
                     (domain={}): {}. int2dds.transport.QUICv4.bind_port is used as given, so \
                     give each participant its own port or drop the property to have one picked \
                     from the domain formula.",
                    port,
                    domain_id,
                    e
                );
                io::Error::new(
                    e.kind(),
                    format!(
                        "Failed to bind QUIC endpoint on the configured port {} (domain={}): {}",
                        port, domain_id, e
                    ),
                )
            });
        }

        if first_participant_id > max_participant_id {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                format!(
                    "No QUIC port left for domain {}: participant id {} is past the domain's \
                     last slot {}",
                    domain_id, first_participant_id, max_participant_id
                ),
            ));
        }

        let mut last_error = None;
        for participant_id in first_participant_id..=last_participant_id {
            let port = port_manager.calculate_quic_physical_port(domain_id, participant_id)?;
            match open(port) {
                Ok(socket) => return Ok((socket, participant_id)),
                Err(e)
                    if e.kind() == io::ErrorKind::AddrInUse
                        && quic_config.participant_id.is_none() =>
                {
                    debug!(
                        "[QuicTransportPlugin] Port {} taken, trying participant id {}",
                        port,
                        participant_id + 1
                    );
                    last_error = Some(e);
                }
                Err(e) => {
                    log::error!(
                        "[QuicTransportPlugin] Failed to bind QUIC endpoint on port {} for \
                         participant id {} (domain={}): {}",
                        port,
                        participant_id,
                        domain_id,
                        e
                    );
                    return Err(io::Error::new(
                        e.kind(),
                        format!(
                            "Failed to bind QUIC endpoint on port {} for participant id {} \
                             (domain={}): {}",
                            port, participant_id, domain_id, e
                        ),
                    ));
                }
            }
        }

        let first_port =
            port_manager.calculate_quic_physical_port(domain_id, first_participant_id)?;
        let last_port =
            port_manager.calculate_quic_physical_port(domain_id, last_participant_id)?;
        log::error!(
            "[QuicTransportPlugin] No free QUIC port for domain {}: ports {}..={} are all in use. \
             A domain holds at most {} participants per host; the next port belongs to domain {}.",
            domain_id,
            first_port,
            last_port,
            max_participant_id + 1,
            domain_id + 1
        );
        Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            format!(
                "No free QUIC port for domain {} (tried {}..={}): {}",
                domain_id,
                first_port,
                last_port,
                last_error.map(|e| e.to_string()).unwrap_or_default()
            ),
        ))
    }

    /// The ports this domain hands out to its QUIC participants.
    fn domain_block(domain_id: u32, port_manager: &PortManager) -> RangeInclusive<u16> {
        // No port at all for the domain's first slot leaves the block empty
        let Ok(first) = port_manager.calculate_quic_physical_port(domain_id, 0) else {
            return RangeInclusive::new(1, 0);
        };

        // Slots above 65535 have no port, so the block ends at u16::MAX
        let last = port_manager
            .max_quic_participant_id()
            .and_then(|last_id| port_manager.calculate_quic_physical_port(domain_id, last_id))
            .unwrap_or(u16::MAX);

        first..=last
    }

    /// Whether an outbound dial to `addr` is permitted. Restricted to what the
    /// dial gate admits unless `accept_undefined_peers` is set.
    fn should_dial(&self, addr: &SocketAddr) -> bool {
        self.accept_undefined_peers || self.dial_gate.permits(addr)
    }

    fn reply_peers(&self) -> MutexGuard<'_, HashSet<SocketAddr>> {
        self.reply_peers.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Sends over the connection `owner` opened to this participant, if one is
    /// up where `owner` was heard last; announcements then follow it there.
    fn send_over_own_connection(&self, owner: GuidPrefix, key: StreamKey, data: &[u8]) -> bool {
        let Some(source) = lock(&self.reply_sources).get(&owner).copied() else {
            return false;
        };
        match self.engine.reply_stream(source, key, data) {
            Ok(()) => {
                self.reply_peers().insert(source);
                true
            }
            Err(error) => {
                if error.kind() != io::ErrorKind::NotConnected {
                    debug!(
                        "[QuicTransportPlugin] {source} cannot be sent to over its own connection: {error}"
                    );
                }
                false
            }
        }
    }

    /// Answer `addr` over the connection it opened. A peer whose connection is
    /// gone is skipped until it opens a new one, as nothing can be dialed.
    fn reply(&self, addr: SocketAddr, key: StreamKey, data: &[u8]) -> io::Result<()> {
        match self.engine.reply_stream(addr, key, data) {
            Ok(()) => {
                self.reply_peers().insert(addr);
                Ok(())
            }
            Err(error) if error.kind() == io::ErrorKind::NotConnected => {
                debug!("[QuicTransportPlugin] no connection from {addr} to reply on yet");
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// Record that a participant lives at `addr`, so announcements keep going
    /// there and the address is never given up on.
    fn destination(&self, locator: &Locator) -> Option<SocketAddr> {
        let reply_sources = lock(&self.reply_sources);
        if let Some(latest) = reply_destination(locator, |owner| reply_sources.get(&owner).copied())
        {
            return Some(latest);
        }
        drop(reply_sources);
        quic_destination(locator, |owner, announced| self.engine.route(&owner, announced))
    }

    fn note_participant_at(&self, addr: SocketAddr) {
        match self.announce_targets.lock() {
            Ok(mut targets) => targets.confirm(addr),
            Err(poisoned) => poisoned.into_inner().confirm(addr),
        };
    }

    /// Report a peer this participant has discovered but is not allowed to
    /// answer, once per address.
    ///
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
                "[QuicTransportPlugin] Discovered a participant at {} but it is not reachable \
                 through int2dds.initial_peers, so nothing will be sent to it and the two will \
                 not match. That host was meant to be reachable, so a participant landed on a \
                 port the list does not cover: add {} to the list.",
                addr,
                addr
            );
        }
    }
}

impl TransportPlugin for QuicTransportPlugin {
    fn identity_bytes(&self) -> Option<[u8; IDENTITY_LEN]> {
        self.identity
    }

    fn tls_policy(&self) -> Option<Arc<TlsPolicyHandle>> {
        Some(Arc::clone(&self.tls_policy))
    }

    fn reload_tls_policy(&self) -> io::Result<()> {
        let policy = &self.tls_policy;
        policy.reload().inspect_err(|error| {
            log::error!("TLS policy reload failed, the policy in force is kept: {error}");
        })?;
        let rebuilt = credentials_from(policy)
            .and_then(|credentials| self.engine.replace_credentials(credentials));
        self.engine.recheck_peers();
        rebuilt.inspect_err(|error| {
            log::error!("QUIC kept its handshake settings after the TLS policy reload: {error}");
        })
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
                for peer in &targets {
                    let _ = self.engine.send_stream(*peer, StreamKey::Discovery, data);
                }
                // Copied out, so the lock is not held across the engine calls.
                let reply_peers: Vec<SocketAddr> = self.reply_peers().iter().copied().collect();
                for peer in reply_peers {
                    let _ = self.engine.reply_stream(peer, StreamKey::Discovery, data);
                }
                Ok(())
            }
            SendTarget::SEDPDiscovery(locator) | SendTarget::UserData(locator) => {
                if !locator.is_quic() {
                    return Err(io::Error::new(io::ErrorKind::Unsupported, locator.kind_name()));
                }
                let key = match target {
                    SendTarget::UserData(_) => user_stream_key(data),
                    _ => StreamKey::Discovery,
                };
                if let Some(owner) = locator.routed_owner() {
                    if self.send_over_own_connection(owner, key, data) {
                        return Ok(());
                    }
                }
                let Some(addr) = self.destination(locator) else {
                    debug!("[QuicTransportPlugin] skip {locator}: its owner has no route");
                    return Ok(());
                };
                // Nothing listens behind a reply locator: it is never dialed, nor
                // confirmed into the announcements, which dial.
                if locator.is_quic_reply() {
                    return self.reply(addr, key, data);
                }
                // A route is the Bridge's word for the address, so it needs no gate.
                if !locator.is_quic_routed() && !self.should_dial(&addr) {
                    debug!("[QuicTransportPlugin] skip non-initial-peer locator {}", addr);
                    self.report_unreachable_peer(&addr);
                    return Ok(());
                }
                // Reaching this point means a participant was discovered there,
                // which is the only evidence that settles a guessed address.
                self.note_participant_at(addr);
                self.engine.send_stream(addr, key, data)
            }
        }
    }

    fn can_handle(&self, locator: &Locator) -> bool {
        locator.is_quic()
    }

    fn advertised_receive_buffer_size(&self) -> Option<usize> {
        Some(UNBOUNDED_RECEIVE_BYTES)
    }

    /// Every address a discovery or user-data send reaches is confirmed into the announcement
    /// list, and a confirmed address is announced to on every round.
    fn announces_to_each_known_peer(&self) -> bool {
        true
    }

    /// Only a peer the Bridge introduced is routed; initial and reply peers keep
    /// what they announced.
    fn routed_locators(&self, owner: GuidPrefix, locators: Vec<Locator>) -> Vec<Locator> {
        if !self.engine.is_introduced(&owner) {
            return locators;
        }
        routed_quic_locators(owner, &locators, |announced| self.engine.route(&owner, announced))
    }

    fn advertised_metatraffic_unicast_locators(&self) -> Vec<Locator> {
        self.advertised_quic_locators()
    }

    /// Announces this participant's own QUIC addresses, as SPDP does. A refusal
    /// is logged: the participant runs on, reaching only the peers it names.
    fn register_bridge(&self, prefix: GuidPrefix) {
        let Some(bridge) = &self.bridge else { return };
        let advertised = self
            .advertised_quic_locators()
            .iter()
            .map(|l| SocketAddr::new(IpAddr::V4(l.to_ip_v4_addr()), l.port() as u16))
            .collect();
        let target = BridgeTarget {
            addr: bridge.addr,
            server_name: bridge.server_name.clone(),
            domain: self.domain_id,
            prefix,
            advertised,
            name: bridge.name.clone(),
            peers: bridge.peers.clone(),
        };
        if let Err(error) = self.engine.register_bridge(&target) {
            log::error!(
                "[QuicTransportPlugin] cannot register with the Bridge at {} \
                 (domain={}): {error}",
                bridge.addr,
                self.domain_id
            );
        }
    }

    fn advertised_default_unicast_locators(&self) -> Vec<Locator> {
        self.advertised_quic_locators()
    }

    fn advertised_default_multicast_locators(&self, _groups: Vec<Ipv4Addr>) -> Vec<Locator> {
        Vec::new()
    }

    fn ensure_user_multicast_listener(&self, _group: Ipv4Addr) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "QUIC cannot receive user data over multicast",
        ))
    }

    fn take_discovery_multicast_source(&self) -> Option<MessageSource> {
        None
    }

    fn take_discovery_unicast_source(&self) -> Option<MessageSource> {
        None
    }

    fn take_user_data_unicast_source(&self) -> Option<MessageSource> {
        None
    }

    fn take_stream_source(&self) -> Option<MessageSource> {
        Some(MessageSource::Loop(Box::new(QuicLoop(self.take_listener()?))))
    }

    fn port(&self) -> u16 {
        self.listener_port
    }

    fn tcp_listener_port(&self) -> Option<u16> {
        // This hook builds TCP locators only; QUIC advertises its own.
        None
    }

    fn participant_id(&self) -> u32 {
        self.participant_id
    }

    fn close(&self) {
        self.engine.close();
        debug!("[QuicTransportPlugin] Closed");
    }

    /// A peer that moved leaves its old address behind, so announcements stop going there.
    fn note_quic_source(&self, owner: GuidPrefix, source: SocketAddr) {
        let previous = lock(&self.reply_sources).insert(owner, source);
        if let Some(previous) = previous.filter(|&previous| previous != source) {
            self.reply_peers().remove(&previous);
        }
    }

    fn forget_reply_source(&self, owner: GuidPrefix) {
        let source = lock(&self.reply_sources).remove(&owner);
        if let Some(source) = source {
            self.reply_peers().remove(&source);
        }
    }

    fn disconnect_peer(&self, locators: &[Locator]) {
        let mut seen: Vec<SocketAddr> = Vec::new();
        for locator in locators {
            if !locator.is_quic() {
                continue;
            }
            let Some(addr) = self.destination(locator) else {
                continue;
            };
            if !seen.contains(&addr) {
                seen.push(addr);
                let now = Instant::now();
                match self.announce_targets.lock() {
                    Ok(mut targets) => targets.revoke(addr, now),
                    Err(poisoned) => poisoned.into_inner().revoke(addr, now),
                }
                self.reply_peers().remove(&addr);
                self.engine.disconnect_peer(addr);
            }
        }
    }
}

fn transport_settings(config: &QuicConfig) -> TransportSettings {
    TransportSettings {
        idle_timeout: config.idle_timeout,
        keepalive_interval: config.keepalive_interval,
        max_uni_streams: config.max_uni_streams,
        send_window: config.send_window,
        stream_receive_window: config.stream_receive_window,
        receive_window: config.receive_window,
        initial_mtu: config.initial_mtu,
        ack_eliciting_threshold: config.ack_eliciting_threshold,
        alpn: config.alpn.clone(),
    }
}

/// The engine's receive loop, run by the DDS listening task.
struct QuicLoop(EngineLoop);

impl LoopWaker for EngineWaker {
    fn wake(&self) -> io::Result<()> {
        EngineWaker::wake(self)
    }
}

impl ListenLoop for QuicLoop {
    fn shutdown_waker(&self) -> Arc<dyn LoopWaker> {
        Arc::new(self.0.waker())
    }

    fn run(self: Box<Self>, handler: &mut dyn ListenLoopHandler) -> io::Result<()> {
        self.0.run(&mut HandlerSink(handler))
    }
}

struct HandlerSink<'a>(&'a mut dyn ListenLoopHandler);

impl DeliverySink for HandlerSink<'_> {
    fn deliver(&mut self, delivery: Delivery) {
        let locator_kind = delivery.locator_kind;
        let (kind, message) = classify(delivery);
        self.0.deliver(kind, locator_kind, message);
    }

    fn keep_running(&self) -> bool {
        self.0.keep_running()
    }
}

/// The stream a message came on tells its kind.
fn classify(delivery: Delivery) -> (DeliveryKind, IncomingMessage) {
    let kind = match delivery.stream_kind {
        MessageKind::Discovery => DeliveryKind::Discovery,
        MessageKind::UserData => DeliveryKind::UserData,
    };
    let message = IncomingMessage {
        data: delivery.data,
        source: delivery.source,
        peer_identity: delivery.peer_identity,
    };
    (kind, message)
}

/// ACKNACK and NACK_FRAG go to one shared stream: one message may answer several writers,
/// and the id it names belongs to the peer, where it could equal a local writer's.
fn user_stream_key(data: &[u8]) -> StreamKey {
    match first_endpoint_submessage(data) {
        Some((SubmessageId::ACKNACK | SubmessageId::NACK_FRAG, _)) | None => StreamKey::Control,
        Some((_, writer_id)) => StreamKey::Writer(writer_id),
    }
}

/// Where peers reach this participant from outside its NAT.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PublicAddress {
    pub ip: Ipv4Addr,
    /// `None` announces the bound port, as a 1:1 NAT keeps it.
    pub port: Option<u16>,
}

/// `None` when unset. Takes `IP` or `IP:port` in IPv4; anything else fails
/// with InvalidInput, so a typo cannot quietly announce the private address.
fn resolve_public_address(setting: Option<&str>) -> io::Result<Option<PublicAddress>> {
    let Some(setting) = setting else { return Ok(None) };
    let invalid = |why: &str| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{PROP_QUIC_PUBLIC_ADDRESS} = {setting:?}: {why}"),
        )
    };

    if let Ok(ip) = setting.parse::<Ipv4Addr>() {
        return Ok(Some(PublicAddress { ip, port: None }));
    }
    match setting.parse::<SocketAddr>() {
        Ok(SocketAddr::V4(addr)) if addr.port() != 0 => {
            Ok(Some(PublicAddress { ip: *addr.ip(), port: Some(addr.port()) }))
        }
        Ok(SocketAddr::V4(_)) => Err(invalid("port 0 cannot be reached")),
        Ok(SocketAddr::V6(_)) => Err(invalid("QUIC announces IPv4 addresses only")),
        Err(_) if setting.parse::<IpAddr>().is_ok() => {
            Err(invalid("QUIC announces IPv4 addresses only"))
        }
        Err(_) => Err(invalid(
            "expected an IPv4 address with an optional port, such as 203.0.113.5 or \
             203.0.113.5:7410",
        )),
    }
}

/// The Bridge settings, resolved once when the participant is created.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedBridge {
    pub addr: SocketAddr,
    /// What the Bridge's certificate is checked against.
    pub server_name: String,
    pub name: Option<String>,
    pub peers: Vec<String>,
}

/// The Bridge's port when `int2dds.transport.QUICv4.bridge` names none.
pub(crate) const DEFAULT_BRIDGE_PORT: u16 = 7470;

/// `None` without a Bridge. Fails with InvalidInput on an address that does
/// not resolve to IPv4, or with no name to check the Bridge's certificate by.
fn resolve_bridge(
    config: &QuicConfig,
    tls_server_name: Option<&str>,
) -> io::Result<Option<ResolvedBridge>> {
    let Some(setting) = config.bridge.as_deref() else { return Ok(None) };
    let invalid = |why: &str| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{PROP_QUIC_BRIDGE} = {setting:?}: {why}"),
        )
    };

    // An address parses as one; anything else is a host name, its port after the last ':'.
    let (host, port, by_name) = if let Ok(addr) = setting.parse::<SocketAddr>() {
        (addr.ip().to_string(), addr.port(), false)
    } else if let Ok(ip) = setting.parse::<IpAddr>() {
        (ip.to_string(), DEFAULT_BRIDGE_PORT, false)
    } else {
        match setting.rsplit_once(':') {
            Some((host, port)) => {
                let port = port.parse().map_err(|_| invalid("the port is not a number"))?;
                (host.to_string(), port, true)
            }
            None => (setting.to_string(), DEFAULT_BRIDGE_PORT, true),
        }
    };
    if host.is_empty() {
        return Err(invalid("no host"));
    }
    let addr = (host.as_str(), port)
        .to_socket_addrs()
        .map_err(|e| invalid(&e.to_string()))?
        .find(SocketAddr::is_ipv4)
        .ok_or_else(|| invalid("no IPv4 address"))?;

    let server_name = match (&config.bridge_server_name, by_name, tls_server_name) {
        (Some(name), _, _) => name.clone(),
        (None, true, _) => host,
        (None, false, Some(name)) => name.to_string(),
        (None, false, None) => {
            return Err(invalid(&format!(
                "set {PROP_QUIC_BRIDGE_SERVER_NAME} to the name on the Bridge's certificate"
            )))
        }
    };
    Ok(Some(ResolvedBridge {
        addr,
        server_name,
        name: config.bridge_name.clone(),
        peers: config.bridge_peers.clone(),
    }))
}

/// Where a reply locator's owner was heard last, when that is known; `None`
/// leaves the locator to `quic_destination`.
fn reply_destination(
    locator: &Locator,
    latest: impl FnOnce(GuidPrefix) -> Option<SocketAddr>,
) -> Option<SocketAddr> {
    locator.reply_owner().and_then(latest)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Where a QUIC locator is reached: its own address, or for a routed one
/// wherever `route` sends its owner; `None` when the owner has no route.
fn quic_destination(
    locator: &Locator,
    route: impl FnOnce(GuidPrefix, SocketAddr) -> Option<SocketAddr>,
) -> Option<SocketAddr> {
    let announced = SocketAddr::new(IpAddr::V4(locator.to_ip_v4_addr()), locator.port() as u16);
    match locator.routed_owner() {
        Some(owner) => route(owner, announced),
        None => Some(announced),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use std::thread::JoinHandle;
    use std::time::{Duration, Instant};

    use crate::rtps::transport::framing::{test_framed, test_message};
    use crate::rtps::transport::tls::test_pki::{
        with_crls, with_lists, LeafSpec, TestCa, TestLeaf,
    };
    use crate::rtps::transport::TransportType;

    const BUILTIN_WRITER_KIND: u8 = 0xC2;
    const USER_WRITER_KIND: u8 = 0x02;

    /// The RTPS header, the length submessage and the DATA submessage header
    /// come before the payload in what the receive loop hands out.
    const PAYLOAD_OFFSET: usize = 52;

    fn next_test_domain() -> u32 {
        crate::test_utils::unique_domain_id() as u32
    }

    struct CertFiles {
        ca: PathBuf,
        cert: PathBuf,
        key: PathBuf,
        /// A second leaf under the same CA, for the case of a peer that passes
        /// mTLS yet is not the participant it claims to be.
        other_cert: PathBuf,
        other_key: PathBuf,
    }

    impl CertFiles {
        fn remove(&self) {
            for path in [&self.ca, &self.cert, &self.key, &self.other_cert, &self.other_key] {
                let _ = std::fs::remove_file(path);
            }
        }
    }

    /// Every call gets its own file names, so tests running side by side never
    /// share a certificate on disk.
    fn generate_certs() -> CertFiles {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let tag = format!("{}_{}", std::process::id(), NEXT.fetch_add(1, Ordering::SeqCst));

        let ca_key = rcgen::KeyPair::generate().expect("ca key");
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("ca params");
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_cert = ca_params.self_signed(&ca_key).expect("ca self-sign");

        let leaf = || {
            let leaf_key = rcgen::KeyPair::generate().expect("leaf key");
            let mut leaf_params =
                rcgen::CertificateParams::new(vec!["localhost".to_string()]).expect("leaf params");
            leaf_params.extended_key_usages = vec![
                rcgen::ExtendedKeyUsagePurpose::ServerAuth,
                rcgen::ExtendedKeyUsagePurpose::ClientAuth,
            ];
            let leaf_cert = leaf_params.signed_by(&leaf_key, &ca_cert, &ca_key).expect("leaf sign");
            (leaf_cert.pem(), leaf_key.serialize_pem())
        };
        let (leaf_pem, leaf_key_pem) = leaf();
        let (other_pem, other_key_pem) = leaf();

        let dir = std::env::temp_dir();
        let ca = dir.join(format!("int2dds_quic_ca_{tag}.pem"));
        let cert = dir.join(format!("int2dds_quic_cert_{tag}.pem"));
        let key = dir.join(format!("int2dds_quic_key_{tag}.pem"));
        let other_cert = dir.join(format!("int2dds_quic_cert2_{tag}.pem"));
        let other_key = dir.join(format!("int2dds_quic_key2_{tag}.pem"));
        std::fs::write(&ca, ca_cert.pem()).expect("write ca");
        std::fs::write(&cert, leaf_pem).expect("write cert");
        std::fs::write(&key, leaf_key_pem).expect("write key");
        std::fs::write(&other_cert, other_pem).expect("write other cert");
        std::fs::write(&other_key, other_key_pem).expect("write other key");

        CertFiles { ca, cert, key, other_cert, other_key }
    }

    fn tls_from(files: &CertFiles) -> Arc<TlsConfig> {
        Arc::new(TlsConfig {
            ca_file: files.ca.clone(),
            cert_file: files.cert.clone(),
            key_file: files.key.clone(),
            server_name: Some("localhost".to_string()),
            verify_peer: true,
            revocation: None,
            allow_file: None,
            deny_file: None,
        })
    }

    /// The same CA, a different leaf: a peer the handshake accepts and whose
    /// identity bytes differ from the first one's.
    fn other_tls_from(files: &CertFiles) -> Arc<TlsConfig> {
        Arc::new(TlsConfig {
            ca_file: files.ca.clone(),
            cert_file: files.other_cert.clone(),
            key_file: files.other_key.clone(),
            server_name: Some("localhost".to_string()),
            verify_peer: true,
            revocation: None,
            allow_file: None,
            deny_file: None,
        })
    }

    /// Writes `identity` into the header's GUID prefix, where a participant
    /// carries the bytes derived from its certificate.
    fn with_prefix_identity(mut message: Vec<u8>, identity: [u8; IDENTITY_LEN]) -> Vec<u8> {
        message[10..10 + IDENTITY_LEN].copy_from_slice(&identity);
        message
    }

    fn quic_config(bind_port: BindPort, peer: SocketAddr) -> QuicConfig {
        QuicConfig {
            transport_type: TransportType::Quic,
            bind_port: Ok(bind_port),
            initial_peers: vec![peer.into()],
            ..QuicConfig::default()
        }
    }

    fn make_plugin(
        domain: u32,
        participant_id: u32,
        tls: &Arc<TlsConfig>,
        cfg: QuicConfig,
    ) -> QuicTransportPlugin {
        QuicTransportPlugin::new(
            domain,
            participant_id,
            vec!["127.0.0.1".to_string()],
            Some(tls.clone()),
            cfg,
        )
        .expect("plugin")
    }

    /// The library's answer reaches the core through the route ABI: a peer
    /// nobody introduced has no route and is not introduced.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn the_engine_reports_no_route_for_a_peer_nobody_introduced() {
        let tls = tls_from(&generate_certs());
        let plugin = make_plugin(
            91,
            3,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );
        let nobody = [0x01, 0x19, 9, 9, 9, 9, 9, 9, 0, 0, 0, 1];

        assert!(!plugin.engine.is_introduced(&nobody));
        assert_eq!(plugin.engine.route(&nobody, "10.0.2.2:7410".parse().unwrap()), None);
    }

    /// Only a peer the Bridge introduced is routed; any other keeps what it
    /// announced, so initial peers and reply peers take their usual paths.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn the_locators_of_a_peer_nobody_introduced_are_left_as_announced() {
        let tls = tls_from(&generate_certs());
        let plugin = make_plugin(
            91,
            4,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );
        let nobody = [0x01, 0x19, 9, 9, 9, 9, 9, 9, 0, 0, 0, 1];
        let announced = vec![
            Locator::from_quic_v4(Ipv4Addr::new(10, 0, 2, 2), 7410),
            Locator::from_quic_v4(Ipv4Addr::new(172, 16, 0, 5), 7410),
        ];

        assert_eq!(plugin.routed_locators(nobody, announced.clone()), announced);
    }

    const ROUTED_OWNER: GuidPrefix = [0x01, 0x19, 8, 8, 8, 8, 8, 8, 0, 0, 0, 1];

    fn announced_addr() -> SocketAddr {
        "10.0.2.2:7410".parse().unwrap()
    }

    fn public_addr() -> SocketAddr {
        "203.0.113.1:7410".parse().unwrap()
    }

    fn routed_locator(owner: GuidPrefix, addr: SocketAddr) -> Locator {
        let SocketAddr::V4(addr) = addr else { panic!("an IPv4 address") };
        Locator::from_quic_v4_routed(owner, *addr.ip(), u32::from(addr.port()))
    }

    use crate::rtps::transport::quic::engine::QuicHost as _;

    fn bridge_host() -> (CoreQuicHost, Arc<Mutex<AnnounceTargets>>) {
        let tls = tls_from(&generate_certs());
        let policy = Arc::new(TlsPolicyHandle::new(&tls).expect("policy"));
        // No delay, so a target that is only a guess again is dropped at once.
        let targets = Arc::new(Mutex::new(AnnounceTargets::new(
            Vec::new(),
            Some(Duration::ZERO),
            Instant::now(),
        )));
        (CoreQuicHost::new(policy, Arc::clone(&targets)), targets)
    }

    fn bridge_host_pruning_after(delay: Duration) -> (CoreQuicHost, Arc<Mutex<AnnounceTargets>>) {
        let tls = tls_from(&generate_certs());
        let policy = Arc::new(TlsPolicyHandle::new(&tls).expect("policy"));
        let targets =
            Arc::new(Mutex::new(AnnounceTargets::new(Vec::new(), Some(delay), Instant::now())));
        (CoreQuicHost::new(policy, Arc::clone(&targets)), targets)
    }

    /// An introduced address is announced to like a guess: one that never
    /// answers, as behind a router without hairpinning, is asked less and less
    /// and then dropped, instead of being dialed for as long as the peer lives.
    #[test]
    fn an_introduced_address_is_announced_to_as_a_guess() {
        let prune = Duration::from_secs(30);
        let (host, targets) = bridge_host_pruning_after(prune);

        host.peer_introduced(&ROUTED_OWNER, &[public_addr()]);

        let now = Instant::now();
        assert_eq!(targets.lock().unwrap().due(now), vec![public_addr()]);
        assert!(targets.lock().unwrap().due(now).is_empty(), "asked less often");
        assert!(targets.lock().unwrap().due(now + prune).is_empty(), "then dropped");
    }

    /// The answer settles it: a participant found there keeps it announced to.
    #[test]
    fn an_introduced_address_a_participant_answers_at_is_announced_to_every_round() {
        let (host, targets) = bridge_host_pruning_after(Duration::from_secs(30));
        host.peer_introduced(&ROUTED_OWNER, &[public_addr()]);

        targets.lock().unwrap().confirm(public_addr());

        let now = Instant::now();
        assert_eq!(targets.lock().unwrap().due(now), vec![public_addr()]);
        assert_eq!(targets.lock().unwrap().due(now), vec![public_addr()], "every round");
    }

    #[test]
    fn a_peer_that_left_is_no_longer_announced_to() {
        let (host, targets) = bridge_host();
        host.peer_introduced(&ROUTED_OWNER, &[public_addr()]);

        host.peer_left(&ROUTED_OWNER, &[public_addr()]);

        assert!(targets.lock().unwrap().due(Instant::now()).is_empty());
    }

    #[test]
    fn every_address_of_an_introduced_peer_is_announced_to() {
        let (host, targets) = bridge_host_pruning_after(Duration::from_secs(30));
        let hosts = [announced_addr(), "172.16.0.5:7410".parse().unwrap()];

        host.peer_introduced(&ROUTED_OWNER, &hosts);

        let mut due = targets.lock().unwrap().due(Instant::now());
        due.sort();
        let mut expected = hosts.to_vec();
        expected.sort();
        assert_eq!(due, expected);
    }

    #[test]
    fn a_quic_locator_is_reached_at_its_own_address() {
        let locator = Locator::from_quic_v4(Ipv4Addr::new(10, 0, 2, 2), 7410);

        assert_eq!(
            quic_destination(&locator, |_, _| panic!("no route is asked for")),
            Some(announced_addr())
        );
    }

    #[test]
    fn a_reply_locator_is_reached_at_its_own_address() {
        let locator = reply_locator_to(announced_addr());

        assert_eq!(
            quic_destination(&locator, |_, _| panic!("no route is asked for")),
            Some(announced_addr())
        );
    }

    #[test]
    fn a_routed_locator_is_reached_where_its_owner_is_routed() {
        let locator = routed_locator(ROUTED_OWNER, announced_addr());
        let mut asked = None;

        let destination = quic_destination(&locator, |owner, announced| {
            asked = Some((owner, announced));
            Some(public_addr())
        });

        assert_eq!(destination, Some(public_addr()));
        assert_eq!(asked, Some((ROUTED_OWNER, announced_addr())), "asked with what was announced");
    }

    #[test]
    fn a_routed_locator_without_a_route_has_no_destination() {
        let locator = routed_locator(ROUTED_OWNER, announced_addr());

        assert_eq!(quic_destination(&locator, |_, _| None), None);
    }

    /// A routed locator whose owner has no route left is skipped, not dialed at
    /// what it announced: that private address is not reachable from here.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_send_to_a_routed_locator_without_a_route_dials_nothing() {
        let tls = tls_from(&generate_certs());
        let plugin = make_plugin(
            91,
            5,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );
        let routed = routed_locator(ROUTED_OWNER, "127.0.0.1:7410".parse().unwrap());

        plugin.send(&numbered(&plugin, 1, 64), &SendTarget::UserData(&routed)).expect("skipped");

        assert_eq!(plugin.engine.stats().dial_attempts, 0);
    }

    /// Disconnecting a routed locator never touches a connection at the address
    /// it announced, which may belong to another participant.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn disconnecting_a_routed_locator_without_a_route_keeps_other_connections() {
        let pair = ReplyPair::connected();
        assert_eq!(pair.client.engine.stats().outbound_connections, 1);

        pair.client.disconnect_peer(&[routed_locator(ROUTED_OWNER, addr_of(&pair.server))]);

        assert_eq!(pair.client.engine.stats().outbound_connections, 1);
        pair.stop();
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn identity_bytes_come_from_the_configured_leaf_certificate() {
        let files = generate_certs();
        let tls = tls_from(&files);
        let plugin = make_plugin(
            91,
            0,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );

        let leaf = tls.load_cert_chain().expect("chain").remove(0);
        assert_eq!(plugin.identity_bytes(), Some(identity_from_cert(&leaf)));

        let other = tls_from(&generate_certs());
        let second = make_plugin(
            91,
            1,
            &other,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );
        assert_ne!(plugin.identity_bytes(), second.identity_bytes());
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn discovery_does_not_repeat_spdp_to_a_peer_the_announcement_already_reaches() {
        use crate::rtps::entities::entity::Entity as _;
        use crate::rtps::entities::participant::Participant;
        use crate::rtps::logic::sedp_logic::SedpLogic;
        use crate::utils::timer::timer_handler::TimerHandler;

        let tls = tls_from(&generate_certs());
        let plugin = Arc::new(make_plugin(
            91,
            2,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        ));
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let sedp_logic = SedpLogic::new(participant.clone(), plugin.clone());

        let repeats = sedp_logic.repeats_spdp_to_each_peer();

        plugin.close();
        TimerHandler::get_instance(participant.guid().prefix())
            .lock()
            .expect("timer handler")
            .terminate();
        assert!(
            !repeats,
            "every confirmed peer already gets the periodic announcement, so a per-peer SPDP \
             timer only doubles the discovery traffic"
        );
    }

    fn locator_of(plugin: &QuicTransportPlugin) -> Locator {
        plugin.advertised_default_unicast_locators().into_iter().next().expect("locator")
    }

    fn addr_of(plugin: &QuicTransportPlugin) -> SocketAddr {
        format!("127.0.0.1:{}", locator_of(plugin).port()).parse().unwrap()
    }

    /// A user DATA message whose payload starts with `counter`.
    fn numbered(sender: &QuicTransportPlugin, counter: u32, payload_len: usize) -> Vec<u8> {
        let mut payload = vec![0u8; payload_len];
        payload[..4].copy_from_slice(&counter.to_be_bytes());
        sent_by(sender, test_message(USER_WRITER_KIND, &payload))
    }

    /// A message as a participant sends it: the header prefix carries the
    /// sender's own identity, which the receiver checks the connection against.
    fn sent_by(sender: &QuicTransportPlugin, message: Vec<u8>) -> Vec<u8> {
        with_prefix_identity(message, sender.identity_bytes().expect("identity"))
    }

    fn counter_of(message: &IncomingMessage) -> u32 {
        let bytes = &message.data[PAYLOAD_OFFSET..PAYLOAD_OFFSET + 4];
        u32::from_be_bytes(bytes.try_into().expect("counter"))
    }

    /// Runs a plugin's receive loop on its own thread, as the listening task
    /// does, and hands every message it delivers to the test.
    struct ReceiveLoop {
        rx: flume::Receiver<(DeliveryKind, IncomingMessage)>,
        stop: Arc<AtomicBool>,
        waker: Arc<dyn LoopWaker>,
        thread: Option<JoinHandle<()>>,
    }

    struct ChannelHandler {
        tx: flume::Sender<(DeliveryKind, IncomingMessage)>,
        stop: Arc<AtomicBool>,
    }

    impl ListenLoopHandler for ChannelHandler {
        fn deliver(&mut self, kind: DeliveryKind, _locator_kind: i32, message: IncomingMessage) {
            let _ = self.tx.send((kind, message));
        }

        fn keep_running(&self) -> bool {
            !self.stop.load(Ordering::Acquire)
        }
    }

    impl ReceiveLoop {
        fn start(plugin: &QuicTransportPlugin) -> Self {
            let Some(MessageSource::Loop(listen_loop)) = plugin.take_stream_source() else {
                panic!("expected a QUIC listener");
            };
            let (tx, rx) = flume::unbounded();
            let stop = Arc::new(AtomicBool::new(false));
            let waker = listen_loop.shutdown_waker();
            let mut handler = ChannelHandler { tx, stop: Arc::clone(&stop) };
            let thread = std::thread::spawn(move || {
                listen_loop.run(&mut handler).expect("receive loop");
            });
            Self { rx, stop, waker, thread: Some(thread) }
        }

        /// `None` once nothing has arrived for `wait`, for asserting that a
        /// message was dropped rather than merely slow.
        fn recv_within(&self, wait: Duration) -> Option<(DeliveryKind, IncomingMessage)> {
            self.rx.recv_timeout(wait).ok()
        }

        fn recv(&self) -> (DeliveryKind, IncomingMessage) {
            self.rx.recv_timeout(Duration::from_secs(10)).expect("a message from the receive loop")
        }

        fn recv_user(&self) -> IncomingMessage {
            let (kind, message) = self.recv();
            assert_eq!(kind, DeliveryKind::UserData);
            message
        }

        fn stop(mut self) {
            self.stop.store(true, Ordering::Release);
            let _ = self.waker.wake();
            if let Some(thread) = self.thread.take() {
                thread.join().expect("receive loop");
            }
        }
    }

    #[test]
    fn a_writer_keeps_its_own_stream_and_readers_share_one() {
        let data = test_message(USER_WRITER_KIND, b"sample");
        let mut heartbeat = data.clone();
        heartbeat[20] = SubmessageId::HEARTBEAT.as_u8();
        heartbeat[28..32].copy_from_slice(&[0, 1, 0, USER_WRITER_KIND]);
        let mut acknack = heartbeat.clone();
        acknack[20] = SubmessageId::ACKNACK.as_u8();

        let writer = StreamKey::Writer([0, 1, 0, USER_WRITER_KIND]);
        assert_eq!(user_stream_key(&data), writer);
        assert_eq!(user_stream_key(&heartbeat), writer);
        assert_eq!(user_stream_key(&acknack), StreamKey::Control);
        assert_eq!(user_stream_key(&data[..20]), StreamKey::Control);
    }

    /// Past the peer's stream limit a writer shares the control stream, so its
    /// frames still arrive, each writer's in order.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn writers_past_the_stream_limit_share_the_control_stream() {
        const WRITERS: u8 = 4;
        const PER_WRITER: u32 = 20;
        const WRITER_KEY_BYTE: usize = 34;
        const DELIVERED_WRITER_KEY_BYTE: usize = WRITER_KEY_BYTE + 8;

        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        // Room for discovery, control and a single writer stream.
        let mut receiver_cfg = quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap());
        receiver_cfg.max_uni_streams = Some(3);
        let receiver = make_plugin(domain, 1, &tls, receiver_cfg);
        let receiver_loop = ReceiveLoop::start(&receiver);
        let loc = locator_of(&receiver);

        let sender =
            make_plugin(domain, 0, &tls, quic_config(BindPort::Formula, addr_of(&receiver)));
        let sender_loop = ReceiveLoop::start(&sender);

        sender.send(&numbered(&sender, u32::MAX, 64), &SendTarget::UserData(&loc)).expect("prime");
        assert_eq!(counter_of(&receiver_loop.recv_user()), u32::MAX);

        for i in 0..PER_WRITER {
            for writer in 0..WRITERS {
                let mut message = numbered(&sender, i, 64);
                message[WRITER_KEY_BYTE] = writer;
                sender.send(&message, &SendTarget::UserData(&loc)).expect("send");
            }
        }

        let mut next = [0u32; WRITERS as usize];
        for _ in 0..PER_WRITER * WRITERS as u32 {
            let message = receiver_loop.recv_user();
            let writer = message.data[DELIVERED_WRITER_KEY_BYTE] as usize;
            assert_eq!(counter_of(&message), next[writer], "writer {writer} out of order");
            next[writer] += 1;
        }

        sender.close();
        receiver.close();
        sender_loop.stop();
        receiver_loop.stop();
        certs.remove();
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn user_data_round_trips_over_mtls_quic() {
        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let receiver = make_plugin(
            domain,
            1,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );
        let receiver_loop = ReceiveLoop::start(&receiver);
        let loc = locator_of(&receiver);
        assert!(loc.is_quic());

        let sender =
            make_plugin(domain, 0, &tls, quic_config(BindPort::Formula, addr_of(&receiver)));
        let sender_loop = ReceiveLoop::start(&sender);

        let rtps = sent_by(&sender, test_message(USER_WRITER_KIND, b"payload"));
        sender.send(&rtps, &SendTarget::UserData(&loc)).expect("send");

        let msg = receiver_loop.recv_user();
        assert_eq!(msg.data.as_ref(), test_framed(&rtps).as_slice());
        assert_eq!(msg.source, addr_of(&sender));

        sender.close();
        receiver.close();
        sender_loop.stop();
        receiver_loop.stop();
        certs.remove();
    }

    /// The receive side judges a frame's prefix against the certificate of the
    /// connection it came on, so the frame has to arrive with that identity
    /// rather than the one its header claims.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_delivered_frame_carries_the_identity_of_its_connection() {
        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let receiver = make_plugin(
            domain,
            1,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );
        let receiver_loop = ReceiveLoop::start(&receiver);
        let loc = locator_of(&receiver);

        let impostor_tls = other_tls_from(&certs);
        let impostor = make_plugin(
            domain,
            0,
            &impostor_tls,
            quic_config(BindPort::Formula, addr_of(&receiver)),
        );
        let impostor_loop = ReceiveLoop::start(&impostor);

        let victim = receiver.identity_bytes().expect("identity");
        assert_ne!(impostor.identity_bytes(), Some(victim));

        let forged = with_prefix_identity(test_message(USER_WRITER_KIND, b"forged"), victim);
        impostor.send(&forged, &SendTarget::UserData(&loc)).expect("send");

        let delivered = receiver_loop.recv_user();
        assert_eq!(delivered.peer_identity, impostor.identity_bytes());

        impostor.close();
        receiver.close();
        impostor_loop.stop();
        receiver_loop.stop();
        certs.remove();
    }

    /// Content never decides the kind: a message sent as discovery arrives as
    /// discovery whatever writer it names, the way a separate port would keep it.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn the_stream_a_message_travels_on_decides_its_kind() {
        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let receiver = make_plugin(
            domain,
            1,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );
        let receiver_loop = ReceiveLoop::start(&receiver);
        let loc = locator_of(&receiver);

        let sender =
            make_plugin(domain, 0, &tls, quic_config(BindPort::Formula, addr_of(&receiver)));
        let sender_loop = ReceiveLoop::start(&sender);

        let user_writer_as_discovery =
            sent_by(&sender, test_message(USER_WRITER_KIND, b"discovery"));
        let builtin_writer_as_user = sent_by(&sender, test_message(BUILTIN_WRITER_KIND, b"user"));
        sender.send(&user_writer_as_discovery, &SendTarget::SEDPDiscovery(&loc)).expect("send");
        sender.send(&builtin_writer_as_user, &SendTarget::UserData(&loc)).expect("send");

        let mut seen = [receiver_loop.recv(), receiver_loop.recv()];
        seen.sort_by_key(|(kind, _)| *kind as u8);
        assert_eq!(seen[0].0, DeliveryKind::Discovery);
        assert_eq!(seen[0].1.data.as_ref(), test_framed(&user_writer_as_discovery).as_slice());
        assert_eq!(seen[1].0, DeliveryKind::UserData);
        assert_eq!(seen[1].1.data.as_ref(), test_framed(&builtin_writer_as_user).as_slice());

        sender.close();
        receiver.close();
        sender_loop.stop();
        receiver_loop.stop();
        certs.remove();
    }

    /// A large message followed by a small one is the case that breaks: with a
    /// stream per message the connection schedules the two round-robin, the
    /// small one finishes first, and a BestEffort reader then discards the
    /// earlier sample as stale.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn messages_arrive_in_send_order() {
        const TOTAL: u32 = 80;
        const LARGE_LEN: usize = 60 * 1024;
        const SMALL_LEN: usize = 64;

        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let receiver = make_plugin(
            domain,
            1,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );
        let receiver_loop = ReceiveLoop::start(&receiver);
        let loc = locator_of(&receiver);

        let sender =
            make_plugin(domain, 0, &tls, quic_config(BindPort::Formula, addr_of(&receiver)));
        let sender_loop = ReceiveLoop::start(&sender);

        // Establish the connection before the run below. Sends made while the
        // dial is in flight land in the bounded dial window, which these frames
        // would overflow — a different case, covered by its own test.
        sender
            .send(&numbered(&sender, u32::MAX, SMALL_LEN), &SendTarget::UserData(&loc))
            .expect("prime");
        assert_eq!(counter_of(&receiver_loop.recv_user()), u32::MAX);

        for i in 0..TOTAL {
            let len = if i % 2 == 0 { LARGE_LEN } else { SMALL_LEN };
            sender.send(&numbered(&sender, i, len), &SendTarget::UserData(&loc)).expect("send");
        }

        let seen: Vec<u32> = (0..TOTAL).map(|_| counter_of(&receiver_loop.recv_user())).collect();
        let expected: Vec<u32> = (0..TOTAL).collect();
        assert_eq!(seen, expected, "messages were delivered out of send order");

        sender.close();
        receiver.close();
        sender_loop.stop();
        receiver_loop.stop();
        certs.remove();
    }

    /// A large sample reaches the transport as one burst of fragments, many times
    /// the default queue. With a user stream budget sized for it, none may be lost.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_burst_within_the_configured_send_queue_reaches_the_reader_whole() {
        const TOTAL: u32 = 800;
        const LEN: usize = 60 * 1024;
        const SMALL_LEN: usize = 64;

        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let receiver = make_plugin(
            domain,
            1,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );
        let receiver_loop = ReceiveLoop::start(&receiver);
        let loc = locator_of(&receiver);

        let mut sender_cfg = quic_config(BindPort::Formula, addr_of(&receiver));
        sender_cfg.send_queue_bytes = 64 * 1024 * 1024;
        let sender = make_plugin(domain, 0, &tls, sender_cfg);
        let sender_loop = ReceiveLoop::start(&sender);

        sender
            .send(&numbered(&sender, u32::MAX, SMALL_LEN), &SendTarget::UserData(&loc))
            .expect("prime");
        assert_eq!(counter_of(&receiver_loop.recv_user()), u32::MAX);

        for i in 0..TOTAL {
            sender.send(&numbered(&sender, i, LEN), &SendTarget::UserData(&loc)).expect("send");
        }

        let mut seen = Vec::new();
        while let Some((_, message)) = receiver_loop.recv_within(Duration::from_secs(3)) {
            seen.push(counter_of(&message));
        }
        let expected: Vec<u32> = (0..TOTAL).collect();
        let first_missing = expected.iter().find(|i| !seen.contains(i));

        sender.close();
        receiver.close();
        sender_loop.stop();
        receiver_loop.stop();
        certs.remove();

        assert_eq!(
            seen.len(),
            expected.len(),
            "{} of {} messages ({} MiB) arrived, first missing {:?}",
            seen.len(),
            TOTAL,
            TOTAL as usize * LEN / (1024 * 1024),
            first_missing
        );
        assert_eq!(seen, expected);
    }

    /// A frame larger than the room left in the send window is taken only in
    /// part. The rest has to go out once acknowledgements free the window,
    /// even though the stream itself still has credit to spare.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_frame_cut_by_the_send_window_is_finished_later() {
        const SEND_WINDOW: u64 = 16 * 1024;
        const LARGE_LEN: usize = 60 * 1024;
        const SMALL_LEN: usize = 64;
        const TRAILING: u32 = 4;

        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let receiver = make_plugin(
            domain,
            1,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );
        let receiver_loop = ReceiveLoop::start(&receiver);
        let loc = locator_of(&receiver);

        let mut sender_cfg = quic_config(BindPort::Formula, addr_of(&receiver));
        sender_cfg.send_window = Some(SEND_WINDOW);
        let sender = make_plugin(domain, 0, &tls, sender_cfg);
        let sender_loop = ReceiveLoop::start(&sender);

        sender
            .send(&numbered(&sender, u32::MAX, SMALL_LEN), &SendTarget::UserData(&loc))
            .expect("prime");
        assert_eq!(counter_of(&receiver_loop.recv_user()), u32::MAX);

        sender.send(&numbered(&sender, 0, LARGE_LEN), &SendTarget::UserData(&loc)).expect("send");
        for i in 1..=TRAILING {
            sender
                .send(&numbered(&sender, i, SMALL_LEN), &SendTarget::UserData(&loc))
                .expect("send");
        }

        let seen: Vec<u32> =
            (0..=TRAILING).map(|_| counter_of(&receiver_loop.recv_user())).collect();
        let expected: Vec<u32> = (0..=TRAILING).collect();
        assert_eq!(seen, expected);

        sender.close();
        receiver.close();
        sender_loop.stop();
        receiver_loop.stop();
        certs.remove();
    }

    /// Closing only the outbound half leaves the inbound one delivering data
    /// until the idle timeout.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn disconnect_peer_closes_the_inbound_connection() {
        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let receiver = make_plugin(
            domain,
            1,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );
        let receiver_loop = ReceiveLoop::start(&receiver);
        let recv_loc = locator_of(&receiver);

        let sender =
            make_plugin(domain, 0, &tls, quic_config(BindPort::Formula, addr_of(&receiver)));
        let sender_loop = ReceiveLoop::start(&sender);

        // The delivered frame proves the inbound connection is up and registered.
        sender.send(&numbered(&sender, 0, 64), &SendTarget::UserData(&recv_loc)).expect("send");
        receiver_loop.recv_user();
        assert_eq!(receiver.engine.stats().inbound_connections, 1);

        receiver.disconnect_peer(&[locator_of(&sender)]);

        let deadline = Instant::now() + Duration::from_secs(5);
        while receiver.engine.stats().inbound_connections > 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(
            receiver.engine.stats().inbound_connections,
            0,
            "inbound connection outlived disconnect_peer"
        );

        sender.close();
        receiver.close();
        sender_loop.stop();
        receiver_loop.stop();
        certs.remove();
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_connection_that_forged_its_prefix_is_closed() {
        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let receiver = make_plugin(
            domain,
            2,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );
        let receiver_loop = ReceiveLoop::start(&receiver);
        let recv_loc = locator_of(&receiver);

        let forger_tls = other_tls_from(&certs);
        let forger =
            make_plugin(domain, 0, &forger_tls, quic_config(BindPort::Formula, addr_of(&receiver)));
        let forger_loop = ReceiveLoop::start(&forger);
        let honest =
            make_plugin(domain, 1, &tls, quic_config(BindPort::Formula, addr_of(&receiver)));
        let honest_loop = ReceiveLoop::start(&honest);

        for peer in [&forger, &honest] {
            peer.send(&numbered(peer, 0, 64), &SendTarget::UserData(&recv_loc)).expect("send");
            receiver_loop.recv_user();
        }
        assert_eq!(receiver.engine.stats().inbound_connections, 2);

        let policy = receiver.tls_policy().expect("a TLS policy");
        policy.report_identity_mismatch(addr_of(&forger), forger.identity_bytes(), [9; 12]);
        // The receive loop closes a reported connection on its next pass.

        let deadline = Instant::now() + Duration::from_secs(5);
        while receiver.engine.stats().inbound_connections > 1 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(receiver.engine.stats().inbound_connections, 1);

        honest.send(&numbered(&honest, 1, 64), &SendTarget::UserData(&recv_loc)).expect("send");
        let survivor = receiver_loop.recv_user();
        assert_eq!(survivor.source, addr_of(&honest));
        assert_eq!(counter_of(&survivor), 1);

        forger.close();
        honest.close();
        receiver.close();
        forger_loop.stop();
        honest_loop.stop();
        receiver_loop.stop();
        certs.remove();
    }

    fn policy_plugin(
        domain: u32,
        participant_id: u32,
        config: TlsConfig,
        peer: SocketAddr,
    ) -> QuicTransportPlugin {
        make_plugin(domain, participant_id, &Arc::new(config), quic_config(BindPort::Formula, peer))
    }

    /// Sends one numbered message from each of `senders` to `receiver` and
    /// returns which counters arrived.
    fn counters_delivered(
        receiver: &QuicTransportPlugin,
        receiver_loop: &ReceiveLoop,
        senders: &[(&QuicTransportPlugin, u32)],
    ) -> Vec<u32> {
        let loc = locator_of(receiver);
        for (sender, counter) in senders {
            sender
                .send(&numbered(sender, *counter, 64), &SendTarget::UserData(&loc))
                .expect("send");
        }
        let mut arrived = Vec::new();
        while let Some((_, message)) = receiver_loop.recv_within(Duration::from_secs(3)) {
            arrived.push(counter_of(&message));
        }
        arrived.sort();
        arrived
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_peer_without_a_server_name_connects_whatever_its_certificate_names() {
        let domain = next_test_domain();
        let dir = tempfile::tempdir().unwrap();
        let ca = TestCa::root("ca");
        let receiver_config = ca.issue(LeafSpec::named("receiver")).config(dir.path(), &[&ca]);
        let sender_config = ca.issue(LeafSpec::named("sender")).config(dir.path(), &[&ca]);
        assert!(receiver_config.server_name.is_none() && sender_config.server_name.is_none());

        let receiver = policy_plugin(domain, 2, receiver_config, "127.0.0.1:1".parse().unwrap());
        let receiver_loop = ReceiveLoop::start(&receiver);
        let sender = policy_plugin(domain, 0, sender_config, addr_of(&receiver));
        let sender_loop = ReceiveLoop::start(&sender);

        assert_eq!(counters_delivered(&receiver, &receiver_loop, &[(&sender, 7)]), [7]);

        sender.close();
        receiver.close();
        sender_loop.stop();
        receiver_loop.stop();
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_peer_on_the_deny_list_is_refused() {
        let domain = next_test_domain();
        let dir = tempfile::tempdir().unwrap();
        let ca = TestCa::root("ca");
        let denied = ca.issue(LeafSpec::named("denied"));
        let allowed = ca.issue(LeafSpec::named("allowed"));
        let receiver_config = with_lists(
            ca.issue(LeafSpec::named("receiver")).config(dir.path(), &[&ca]),
            &[],
            &[&denied],
        );

        let receiver = policy_plugin(domain, 2, receiver_config, "127.0.0.1:1".parse().unwrap());
        let receiver_loop = ReceiveLoop::start(&receiver);
        let denied =
            policy_plugin(domain, 0, denied.config(dir.path(), &[&ca]), addr_of(&receiver));
        let denied_loop = ReceiveLoop::start(&denied);
        let allowed =
            policy_plugin(domain, 1, allowed.config(dir.path(), &[&ca]), addr_of(&receiver));
        let allowed_loop = ReceiveLoop::start(&allowed);

        let arrived = counters_delivered(&receiver, &receiver_loop, &[(&denied, 1), (&allowed, 2)]);
        assert_eq!(arrived, [2]);

        denied.close();
        allowed.close();
        receiver.close();
        denied_loop.stop();
        allowed_loop.stop();
        receiver_loop.stop();
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_revoked_peer_is_refused() {
        let domain = next_test_domain();
        let dir = tempfile::tempdir().unwrap();
        let ca = TestCa::root("ca");
        let revoked = ca.issue(LeafSpec::named("revoked"));
        let valid = ca.issue(LeafSpec::named("valid"));
        let receiver_config = with_crls(
            ca.issue(LeafSpec::named("receiver")).config(dir.path(), &[&ca]),
            &[ca.crl(&[revoked.serial], 2999)],
        );

        let receiver = policy_plugin(domain, 2, receiver_config, "127.0.0.1:1".parse().unwrap());
        let receiver_loop = ReceiveLoop::start(&receiver);
        let revoked =
            policy_plugin(domain, 0, revoked.config(dir.path(), &[&ca]), addr_of(&receiver));
        let revoked_loop = ReceiveLoop::start(&revoked);
        let valid = policy_plugin(domain, 1, valid.config(dir.path(), &[&ca]), addr_of(&receiver));
        let valid_loop = ReceiveLoop::start(&valid);

        let arrived = counters_delivered(&receiver, &receiver_loop, &[(&revoked, 1), (&valid, 2)]);
        assert_eq!(arrived, [2]);

        revoked.close();
        valid.close();
        receiver.close();
        revoked_loop.stop();
        valid_loop.stop();
        receiver_loop.stop();
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_reload_closes_the_peers_it_denies_and_refuses_them_from_then_on() {
        let domain = next_test_domain();
        let dir = tempfile::tempdir().unwrap();
        let ca = TestCa::root("ca");
        let nobody = ca.issue(LeafSpec::named("nobody"));
        let denied_leaf = ca.issue(LeafSpec::named("denied"));
        let late_leaf = ca.issue(LeafSpec::named("late"));
        let kept_leaf = ca.issue(LeafSpec::named("kept"));
        let receiver_config = with_lists(
            ca.issue(LeafSpec::named("receiver")).config(dir.path(), &[&ca]),
            &[],
            &[&nobody],
        );

        let receiver =
            policy_plugin(domain, 3, receiver_config.clone(), "127.0.0.1:1".parse().unwrap());
        let receiver_loop = ReceiveLoop::start(&receiver);
        let peer = |id, leaf: &TestLeaf| {
            policy_plugin(domain, id, leaf.config(dir.path(), &[&ca]), addr_of(&receiver))
        };
        let (denied, kept, late) =
            (peer(0, &denied_leaf), peer(1, &kept_leaf), peer(2, &late_leaf));
        let loops = [&denied, &kept, &late].map(ReceiveLoop::start);

        let arrived = counters_delivered(&receiver, &receiver_loop, &[(&denied, 1), (&kept, 2)]);
        assert_eq!(arrived, [1, 2]);
        assert_eq!(receiver.engine.stats().inbound_connections, 2);

        with_lists(receiver_config, &[], &[&denied_leaf, &late_leaf]);
        receiver.reload_tls_policy().expect("reload");

        let deadline = Instant::now() + Duration::from_secs(5);
        while receiver.engine.stats().inbound_connections > 1 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(receiver.engine.stats().inbound_connections, 1);

        let arrived =
            counters_delivered(&receiver, &receiver_loop, &[(&denied, 3), (&kept, 4), (&late, 5)]);
        assert_eq!(arrived, [4]);

        for plugin in [&denied, &kept, &late, &receiver] {
            plugin.close();
        }
        loops.into_iter().for_each(ReceiveLoop::stop);
        receiver_loop.stop();
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_handshake_begun_before_a_reload_is_judged_by_the_new_policy() {
        let domain = next_test_domain();
        let dir = tempfile::tempdir().unwrap();
        let ca = TestCa::root("ca");
        let nobody = ca.issue(LeafSpec::named("nobody"));
        let sender_leaf = ca.issue(LeafSpec::named("sender"));
        let receiver_config = with_lists(
            ca.issue(LeafSpec::named("receiver")).config(dir.path(), &[&ca]),
            &[],
            &[&nobody],
        );

        let receiver =
            policy_plugin(domain, 1, receiver_config.clone(), "127.0.0.1:1".parse().unwrap());
        let receiver_loop = ReceiveLoop::start(&receiver);
        let sender =
            policy_plugin(domain, 0, sender_leaf.config(dir.path(), &[&ca]), addr_of(&receiver));
        let sender_loop = ReceiveLoop::start(&sender);

        // The policy moves on while the handshake settings stay those of the
        // policy before it, as they do between the two steps of a reload.
        with_lists(receiver_config, &[], &[&sender_leaf]);
        receiver.tls_policy().expect("a TLS policy").reload().expect("reload");

        assert!(counters_delivered(&receiver, &receiver_loop, &[(&sender, 1)]).is_empty());

        sender.close();
        receiver.close();
        sender_loop.stop();
        receiver_loop.stop();
    }

    #[test]
    fn turning_off_peer_verification_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let ca = TestCa::root("ca");
        let config = TlsConfig {
            verify_peer: false,
            ..ca.issue(LeafSpec::named("own")).config(dir.path(), &[&ca])
        };

        let result = QuicTransportPlugin::new(
            next_test_domain(),
            0,
            vec!["127.0.0.1".to_string()],
            Some(Arc::new(config)),
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );

        let error = result.err().expect("verify_peer=false must be refused");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("int2dds.tls.verify_peer"), "{error}");
    }

    /// Nobody calls `disconnect_peer` here: the connection has to leave the
    /// table on its own once the peer closes it.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn outbound_connection_is_reaped_when_the_peer_goes_away() {
        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let receiver = make_plugin(
            domain,
            1,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );
        let receiver_loop = ReceiveLoop::start(&receiver);
        let recv_loc = locator_of(&receiver);

        let sender =
            make_plugin(domain, 0, &tls, quic_config(BindPort::Formula, addr_of(&receiver)));
        let sender_loop = ReceiveLoop::start(&sender);

        // The delivered frame proves the outbound connection is up and cached.
        sender.send(&numbered(&sender, 0, 64), &SendTarget::UserData(&recv_loc)).expect("send");
        receiver_loop.recv_user();
        assert_eq!(sender.engine.stats().outbound_connections, 1);

        receiver.close();

        let deadline = Instant::now() + Duration::from_secs(5);
        while sender.engine.stats().outbound_connections > 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(
            sender.engine.stats().outbound_connections,
            0,
            "dead outbound connection stayed cached until the next send"
        );

        sender.close();
        sender_loop.stop();
        receiver_loop.stop();
        certs.remove();
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn racing_sends_dial_the_peer_once() {
        const RACERS: usize = 8;

        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let receiver = make_plugin(
            domain,
            1,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );
        let receiver_loop = ReceiveLoop::start(&receiver);
        let recv_loc = Arc::new(
            receiver.advertised_metatraffic_unicast_locators().into_iter().next().expect("locator"),
        );

        let sender = Arc::new(make_plugin(
            domain,
            0,
            &tls,
            quic_config(BindPort::Formula, addr_of(&receiver)),
        ));
        let sender_loop = ReceiveLoop::start(&sender);

        let barrier = Arc::new(std::sync::Barrier::new(RACERS));
        let racers: Vec<_> = (0..RACERS)
            .map(|_| {
                let sender = Arc::clone(&sender);
                let barrier = Arc::clone(&barrier);
                let loc = Arc::clone(&recv_loc);
                std::thread::spawn(move || {
                    let rtps = sent_by(&sender, test_message(BUILTIN_WRITER_KIND, b"discovery"));
                    barrier.wait();
                    let _ = sender.send(&rtps, &SendTarget::SEDPDiscovery(&loc));
                })
            })
            .collect();
        for racer in racers {
            racer.join().expect("racer");
        }

        // A delivered frame proves the surviving connection is the working one.
        assert_eq!(receiver_loop.recv().0, DeliveryKind::Discovery);
        assert_eq!(sender.engine.stats().outbound_connections, 1);

        // A duplicate handshake completes on the far side slightly after the
        // dialer's, so let the inbound count settle before reading it.
        std::thread::sleep(Duration::from_millis(500));
        assert_eq!(
            receiver.engine.stats().inbound_connections,
            1,
            "the racing sends opened more than one connection to the peer"
        );

        sender.close();
        receiver.close();
        sender_loop.stop();
        receiver_loop.stop();
        certs.remove();
    }

    /// The caller is a DDS thread — during shutdown the one closing the
    /// transport — so it must never wait on a handshake with nobody answering.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn send_to_an_unreachable_peer_returns_without_waiting_for_the_dial() {
        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        // Nothing listens here, so the dial can only end at the deadline. Both
        // timeouts keep their defaults: an inline dial would show up as a call
        // measured in seconds rather than one that returns straight away.
        let dead_addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let cfg = quic_config(BindPort::Formula, dead_addr);
        assert_eq!(cfg.connect_timeout, Duration::from_millis(5_000));
        assert_eq!(cfg.idle_timeout, Some(Duration::from_millis(30_000)));
        let sender = make_plugin(domain, 0, &tls, cfg);

        let dead_loc = Locator::from_quic_v4(Ipv4Addr::new(127, 0, 0, 1), dead_addr.port() as u32);

        let started = Instant::now();
        sender
            .send(&numbered(&sender, 0, 64), &SendTarget::UserData(&dead_loc))
            .expect("send must not fail");
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_millis(200),
            "send blocked {elapsed:?} on an unreachable peer — the dial ran on the caller"
        );

        // Closing while that dial is still in flight must be just as quick.
        let started = Instant::now();
        sender.close();
        let elapsed = started.elapsed();
        assert!(elapsed < Duration::from_millis(200), "close blocked {elapsed:?} on a live dial");

        certs.remove();
    }

    /// The first send of a peer's life is the one that starts the dial, so
    /// dropping what follows it would lose the start of every stream.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn frames_sent_during_the_dial_are_delivered_in_order() {
        const TOTAL: u32 = 16;

        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let receiver = make_plugin(
            domain,
            1,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );
        let receiver_loop = ReceiveLoop::start(&receiver);
        let loc = locator_of(&receiver);

        let sender =
            make_plugin(domain, 0, &tls, quic_config(BindPort::Formula, addr_of(&receiver)));
        let sender_loop = ReceiveLoop::start(&sender);

        // No prior send, so every frame here is handed over inside the dial
        // window. They are small enough that the window keeps all of them.
        let started = Instant::now();
        for i in 0..TOTAL {
            sender.send(&numbered(&sender, i, 64), &SendTarget::UserData(&loc)).expect("send");
        }
        let elapsed = started.elapsed();
        assert!(elapsed < Duration::from_millis(200), "sends blocked {elapsed:?} on the dial");

        let seen: Vec<u32> = (0..TOTAL).map(|_| counter_of(&receiver_loop.recv_user())).collect();
        let expected: Vec<u32> = (0..TOTAL).collect();
        assert_eq!(seen, expected, "dial-window frames were lost or reordered");

        sender.close();
        receiver.close();
        sender_loop.stop();
        receiver_loop.stop();
        certs.remove();
    }

    /// A dial whose first packet arrives before the peer has bound its socket is
    /// dropped with nothing to report it, so the handshake goes quiet until its
    /// probe timeout. A handshake accepted from that same address says the peer
    /// is up now, and restarting on it is what releases the queued frames.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn an_inbound_handshake_restarts_a_stalled_dial() {
        const TOTAL: u32 = 8;

        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        // Reserved and released again, so the address can be dialed while
        // nothing is bound to it — the window this test is about.
        let late_port = std::net::UdpSocket::bind("127.0.0.1:0")
            .expect("probe socket")
            .local_addr()
            .expect("probe addr")
            .port();
        let late_addr: SocketAddr = format!("127.0.0.1:{late_port}").parse().unwrap();

        let mut early_cfg = quic_config(BindPort::Formula, late_addr);
        // Disabled so the interval cannot reach the peer on its own: the inbound
        // handshake has to be what restarts this dial.
        early_cfg.dial_retry_interval = None;
        let early = make_plugin(domain, 0, &tls, early_cfg);
        let early_loop = ReceiveLoop::start(&early);
        let early_loc = locator_of(&early);

        let late_loc = Locator::from_quic_v4(Ipv4Addr::new(127, 0, 0, 1), late_port as u32);
        for i in 0..TOTAL {
            early.send(&numbered(&early, i, 64), &SendTarget::UserData(&late_loc)).expect("send");
        }

        let late =
            make_plugin(domain, 1, &tls, quic_config(BindPort::Fixed(late_port), addr_of(&early)));
        let late_loop = ReceiveLoop::start(&late);

        let started = Instant::now();
        late.send(&numbered(&late, u32::MAX, 64), &SendTarget::UserData(&early_loc)).expect("send");

        let seen: Vec<u32> = (0..TOTAL).map(|_| counter_of(&late_loop.recv_user())).collect();
        let elapsed = started.elapsed();

        let expected: Vec<u32> = (0..TOTAL).collect();
        assert_eq!(seen, expected, "the queued frames were lost or reordered");
        assert!(
            elapsed < Duration::from_millis(600),
            "queued frames took {elapsed:?} — the dial waited out its probe timeout \
             instead of restarting on the inbound handshake"
        );

        early.close();
        late.close();
        early_loop.stop();
        late_loop.stop();
        certs.remove();
    }

    /// Nothing answers a dead address and nothing reports it either, so a single
    /// handshake would sit idle for the whole budget.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_dial_restarts_the_handshake_until_the_connect_timeout_expires() {
        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let dead_addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let mut cfg = quic_config(BindPort::Formula, dead_addr);
        cfg.connect_timeout = Duration::from_millis(900);
        cfg.dial_retry_interval = Some(Duration::from_millis(150));
        let sender = make_plugin(domain, 0, &tls, cfg);
        let sender_loop = ReceiveLoop::start(&sender);

        let dead_loc = Locator::from_quic_v4(Ipv4Addr::new(127, 0, 0, 1), dead_addr.port() as u32);

        let started = Instant::now();
        sender.send(&numbered(&sender, 0, 64), &SendTarget::UserData(&dead_loc)).expect("send");
        assert_eq!(sender.engine.stats().outbound_connections, 1);

        let deadline = Instant::now() + Duration::from_secs(5);
        while sender.engine.stats().outbound_connections > 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        let elapsed = started.elapsed();

        assert_eq!(
            sender.engine.stats().outbound_connections,
            0,
            "the retries outlived the dial deadline"
        );
        assert!(
            sender.engine.stats().dial_attempts > 1,
            "the dial spent its whole budget on a single handshake"
        );
        assert!(
            elapsed >= Duration::from_millis(800),
            "the dial gave up after {elapsed:?} — a restart was counted as a failure"
        );

        sender.close();
        sender_loop.stop();
        certs.remove();
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_restarted_dial_reaches_a_peer_that_binds_late() {
        const TOTAL: u32 = 4;

        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let late_port = std::net::UdpSocket::bind("127.0.0.1:0")
            .expect("probe socket")
            .local_addr()
            .expect("probe addr")
            .port();
        let late_addr: SocketAddr = format!("127.0.0.1:{late_port}").parse().unwrap();

        let mut early_cfg = quic_config(BindPort::Formula, late_addr);
        early_cfg.connect_timeout = Duration::from_secs(3);
        early_cfg.dial_retry_interval = Some(Duration::from_millis(150));
        let early = make_plugin(domain, 0, &tls, early_cfg);
        let early_loop = ReceiveLoop::start(&early);

        let late_loc = Locator::from_quic_v4(Ipv4Addr::new(127, 0, 0, 1), late_port as u32);
        for i in 0..TOTAL {
            early.send(&numbered(&early, i, 64), &SendTarget::UserData(&late_loc)).expect("send");
        }
        std::thread::sleep(Duration::from_millis(200));

        // The late peer never sends, so only the dial's own restarts can reach it.
        let late =
            make_plugin(domain, 1, &tls, quic_config(BindPort::Fixed(late_port), addr_of(&early)));
        let late_loop = ReceiveLoop::start(&late);
        let started = Instant::now();

        let seen: Vec<u32> = (0..TOTAL).map(|_| counter_of(&late_loop.recv_user())).collect();
        let elapsed = started.elapsed();

        assert_eq!(
            seen,
            (0..TOTAL).collect::<Vec<_>>(),
            "the queued frames were lost or reordered"
        );
        assert!(
            elapsed < Duration::from_millis(500),
            "queued frames took {elapsed:?} — the dial waited out its probe timeout"
        );
        // Each restart is a new connection; the ones it replaced linger until they drain.
        assert_eq!(early.engine.stats().outbound_connections, 1);

        early.close();
        late.close();
        early_loop.stop();
        late_loop.stop();
        certs.remove();
    }

    fn make_scanning_plugin(
        domain: u32,
        bind_port: BindPort,
        tls: &Arc<TlsConfig>,
    ) -> io::Result<QuicTransportPlugin> {
        QuicTransportPlugin::new(
            domain,
            0,
            vec!["127.0.0.1".to_string()],
            Some(tls.clone()),
            quic_config(bind_port, "127.0.0.1:1".parse().unwrap()),
        )
    }

    /// Two participants on one host and domain both come up, the second on a
    /// later slot of the same domain block.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_second_participant_takes_the_next_slot_in_the_domain_block() {
        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let first = make_scanning_plugin(domain, BindPort::Formula, &tls).expect("first plugin");
        let second = make_scanning_plugin(domain, BindPort::Formula, &tls).expect("second plugin");

        assert!(second.participant_id() > first.participant_id());
        for plugin in [&first, &second] {
            let slot_port = PortManager::default()
                .calculate_quic_physical_port(domain, plugin.participant_id());
            assert_eq!(plugin.port(), slot_port.unwrap());
        }

        first.close();
        second.close();
        certs.remove();
    }

    /// A UDP socket already holding a slot is not shared, so the endpoint moves
    /// on instead of binding alongside it.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_slot_held_by_another_udp_socket_is_skipped() {
        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let held = std::net::UdpSocket::bind((
            Ipv4Addr::UNSPECIFIED,
            PortManager::default().calculate_quic_physical_port(domain, 0).unwrap(),
        ))
        .expect("hold the first slot");

        let plugin = make_scanning_plugin(domain, BindPort::Formula, &tls).expect("plugin");

        assert_ne!(plugin.participant_id(), 0);
        let slot_port =
            PortManager::default().calculate_quic_physical_port(domain, plugin.participant_id());
        assert_eq!(plugin.port(), slot_port.unwrap());

        plugin.close();
        drop(held);
        certs.remove();
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn the_port_parameters_of_the_participant_place_the_endpoint() {
        use crate::dcps::infrastructure::qos_policy::{PropertyQosPolicy, PROP_PORT_BASE};
        use crate::rtps::transport::TransportConfig;

        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let mut property = PropertyQosPolicy::default();
        property.add_property(PROP_PORT_BASE, "7000", false);
        let cfg = QuicConfig {
            transport_type: TransportType::Quic,
            initial_peers: vec!["127.0.0.1:1".parse::<SocketAddr>().unwrap().into()],
            ..QuicConfig::from_property(&property, domain)
        };

        let plugin = make_plugin(domain, 0, &tls, cfg);

        // 7000 + 250 * domain + 10 + 2 * participant_id
        let expected = 7000 + 250 * domain + 10 + 2 * plugin.participant_id();
        assert_eq!(u32::from(plugin.port()), expected);

        plugin.close();
        certs.remove();
    }

    #[test]
    fn a_fixed_participant_id_is_not_searched_around() {
        use crate::dcps::infrastructure::qos_policy::{PropertyQosPolicy, PROP_PARTICIPANT_ID};
        use crate::rtps::transport::TransportConfig;

        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let mut property = PropertyQosPolicy::default();
        property.add_property(PROP_PARTICIPANT_ID, "0", false);
        let cfg = QuicConfig {
            transport_type: TransportType::Quic,
            initial_peers: vec!["127.0.0.1:1".parse::<SocketAddr>().unwrap().into()],
            ..QuicConfig::from_property(&property, domain)
        };
        let held =
            std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 7400 + 250 * domain as u16 + 10))
                .expect("hold the slot of participant id 0");

        let result = QuicTransportPlugin::new(
            domain,
            0,
            vec!["127.0.0.1".to_string()],
            Some(tls.clone()),
            cfg,
        );

        match result {
            Ok(plugin) => {
                let participant_id = plugin.participant_id();
                plugin.close();
                panic!(
                    "a fixed participant id whose port is taken must fail, got {participant_id}"
                );
            }
            Err(error) => assert!(error.to_string().contains("participant id 0"), "{error}"),
        }

        drop(held);
        certs.remove();
    }

    fn server_config() -> QuicConfig {
        QuicConfig { transport_type: TransportType::Quic, ..QuicConfig::default() }
    }

    fn dial_only_config(peer: SocketAddr) -> QuicConfig {
        quic_config(BindPort::DialOnly, peer)
    }

    const REPLY_OWNER: GuidPrefix = [0x01, 0x19, 7, 7, 7, 7, 7, 7, 0, 0, 0, 1];

    fn reply_locator_to(addr: SocketAddr) -> Locator {
        let SocketAddr::V4(addr) = addr else { panic!("an IPv4 address") };
        Locator::from_quic_v4_reply(REPLY_OWNER, *addr.ip(), u32::from(addr.port()))
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_reconnected_peer_is_answered_and_announced_to_where_it_is_now() {
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let plugin = make_plugin(next_test_domain(), 0, &tls, server_config());
        let old: SocketAddr = "203.0.113.5:40001".parse().unwrap();
        let now: SocketAddr = "203.0.113.5:50002".parse().unwrap();
        plugin.note_quic_source(REPLY_OWNER, old);
        plugin.reply_peers().insert(old);

        plugin.note_quic_source(REPLY_OWNER, now);

        assert_eq!(plugin.destination(&reply_locator_to(old)), Some(now));
        assert!(!plugin.reply_peers().contains(&old), "announcements leave the old address");
        certs.remove();
    }

    /// A participant that restarts comes back under a new prefix, so what was
    /// kept for the old one is released rather than left to pile up.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_forgotten_peer_leaves_no_reply_source_or_announcement() {
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let plugin = make_plugin(next_test_domain(), 0, &tls, server_config());
        let heard: SocketAddr = "203.0.113.5:40001".parse().unwrap();
        plugin.note_quic_source(REPLY_OWNER, heard);
        plugin.reply_peers().insert(heard);

        plugin.forget_reply_source(REPLY_OWNER);

        assert!(lock(&plugin.reply_sources).is_empty(), "the gone peer's source is kept");
        assert!(plugin.reply_peers().is_empty(), "the gone peer is still announced to");
        plugin.close();
        certs.remove();
    }

    /// A peer that lost its connection and opened a new one from another address
    /// is answered over the new one, though its reply locator was made earlier.
    #[test]
    fn a_reply_goes_where_its_owner_was_heard_last() {
        let made_at: SocketAddr = "203.0.113.5:40001".parse().unwrap();
        let heard_last: SocketAddr = "203.0.113.5:50002".parse().unwrap();
        let reply = reply_locator_to(made_at);

        assert_eq!(reply_destination(&reply, |_| Some(heard_last)), Some(heard_last));
        assert_eq!(reply_destination(&reply, |_| None), None, "unknown: as the locator says");
        let dialed = Locator::from_quic_v4(Ipv4Addr::new(203, 0, 113, 5), 7410);
        assert_eq!(reply_destination(&dialed, |_| Some(heard_last)), None, "only reply locators");
    }

    /// Refused before anything is bound, so no library is needed to see it.
    #[test]
    fn a_dial_only_participant_without_initial_peers_is_refused() {
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let cfg = QuicConfig { bind_port: Ok(BindPort::DialOnly), ..server_config() };

        let error = QuicTransportPlugin::new(next_test_domain(), 0, Vec::new(), Some(tls), cfg)
            .err()
            .expect("a participant that can neither dial nor be dialed is refused");

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("bind_port=-1"), "{error}");
        certs.remove();
    }

    #[test]
    fn an_invalid_bind_port_is_refused_with_its_reason() {
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let reason = "invalid int2dds.transport.QUICv4.bind_port value '70000'".to_string();
        let cfg = QuicConfig { bind_port: Err(reason.clone()), ..server_config() };

        let error = QuicTransportPlugin::new(next_test_domain(), 0, Vec::new(), Some(tls), cfg)
            .err()
            .expect("refused");

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), reason);
        certs.remove();
    }

    #[test]
    fn a_dial_only_participant_with_a_public_address_is_refused() {
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let cfg = QuicConfig {
            public_address: Some("203.0.113.5:7410".to_string()),
            ..dial_only_config("127.0.0.1:1".parse().unwrap())
        };

        let error = QuicTransportPlugin::new(next_test_domain(), 0, Vec::new(), Some(tls), cfg)
            .err()
            .expect("a participant without a listener has no address to publish");

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("public_address"), "{error}");
        certs.remove();
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_participant_without_initial_peers_waits_for_peers_to_connect() {
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let server = make_plugin(next_test_domain(), 0, &tls, server_config());

        assert!(!server.advertised_default_unicast_locators().is_empty());
        server.close();
        certs.remove();
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_dial_only_participant_announces_no_quic_locator() {
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let client = make_plugin(
            next_test_domain(),
            0,
            &tls,
            dial_only_config("127.0.0.1:1".parse().unwrap()),
        );

        assert!(client.advertised_default_unicast_locators().is_empty());
        assert!(client.advertised_metatraffic_unicast_locators().is_empty());
        client.close();
        certs.remove();
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn quic_handles_a_reply_locator() {
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let server = make_plugin(next_test_domain(), 0, &tls, server_config());

        assert!(server.can_handle(&reply_locator_to("203.0.113.5:40001".parse().unwrap())));
        server.close();
        certs.remove();
    }

    /// Nothing listens behind a reply locator, so neither a send to it nor the
    /// announcements that follow may dial it.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_reply_locator_is_never_dialed() {
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let server = make_plugin(next_test_domain(), 0, &tls, server_config());
        let reply = reply_locator_to("127.0.0.1:9".parse().unwrap());

        server
            .send(
                &sent_by(&server, test_message(USER_WRITER_KIND, b"sedp")),
                &SendTarget::SEDPDiscovery(&reply),
            )
            .expect("send");
        server.send(&numbered(&server, 0, 64), &SendTarget::UserData(&reply)).expect("send");
        server
            .send(
                &sent_by(&server, test_message(BUILTIN_WRITER_KIND, b"spdp")),
                &SendTarget::SPDPDiscovery { initial_peers: &[] },
            )
            .expect("send");

        assert_eq!(server.engine.stats().dial_attempts, 0);
        server.close();
        certs.remove();
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn disconnecting_a_reply_locator_closes_the_connection_behind_it() {
        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let server = make_plugin(domain, 1, &tls, server_config());
        let server_loop = ReceiveLoop::start(&server);
        let client = make_plugin(domain, 0, &tls, quic_config(BindPort::Formula, addr_of(&server)));
        let client_loop = ReceiveLoop::start(&client);
        client
            .send(&numbered(&client, 0, 64), &SendTarget::UserData(&locator_of(&server)))
            .expect("send");
        server_loop.recv_user();

        server.disconnect_peer(&[reply_locator_to(addr_of(&client))]);

        let deadline = Instant::now() + Duration::from_secs(5);
        while server.engine.stats().inbound_connections > 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(server.engine.stats().inbound_connections, 0);
        client.close();
        server.close();
        client_loop.stop();
        server_loop.stop();
        certs.remove();
    }

    /// A server without initial peers and a client behind NAT that only dials
    /// it, with the client's first message received, so its connection is up.
    struct ReplyPair {
        server: QuicTransportPlugin,
        server_loop: ReceiveLoop,
        client: QuicTransportPlugin,
        client_loop: ReceiveLoop,
        certs: CertFiles,
    }

    impl ReplyPair {
        fn connected() -> Self {
            let domain = next_test_domain();
            let certs = generate_certs();
            let tls = tls_from(&certs);
            let server = make_plugin(domain, 1, &tls, server_config());
            let server_loop = ReceiveLoop::start(&server);
            let client = make_plugin(domain, 0, &tls, dial_only_config(addr_of(&server)));
            let client_loop = ReceiveLoop::start(&client);
            client
                .send(&numbered(&client, 1, 64), &SendTarget::UserData(&locator_of(&server)))
                .expect("send");
            assert_eq!(counter_of(&server_loop.recv_user()), 1);
            Self { server, server_loop, client, client_loop, certs }
        }

        /// Where the server sees the client, which announces no locator.
        fn client_reply_locator(&self) -> Locator {
            reply_locator_to(SocketAddr::from((Ipv4Addr::LOCALHOST, self.client.port())))
        }

        fn stop(self) {
            self.client.close();
            self.server.close();
            self.client_loop.stop();
            self.server_loop.stop();
            self.certs.remove();
        }
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_peer_without_a_listener_is_answered_over_its_own_connection() {
        let pair = ReplyPair::connected();

        pair.server
            .send(
                &numbered(&pair.server, 7, 64),
                &SendTarget::UserData(&pair.client_reply_locator()),
            )
            .expect("reply");

        assert_eq!(counter_of(&pair.client_loop.recv_user()), 7);
        let stats = pair.server.engine.stats();
        assert_eq!(
            (stats.outbound_connections, stats.dial_attempts),
            (0, 0),
            "a reply never dials"
        );
        pair.stop();
    }

    /// The server's announcements have to keep reaching the client, or the
    /// client lets the server's lease run out.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn announcements_reach_a_peer_answered_by_reply() {
        let pair = ReplyPair::connected();
        let spdp = sent_by(&pair.server, test_message(BUILTIN_WRITER_KIND, b"spdp"));
        pair.server
            .send(
                &sent_by(&pair.server, test_message(USER_WRITER_KIND, b"sedp")),
                &SendTarget::SEDPDiscovery(&pair.client_reply_locator()),
            )
            .expect("reply");
        assert_eq!(pair.client_loop.recv().0, DeliveryKind::Discovery);

        pair.server.send(&spdp, &SendTarget::SPDPDiscovery { initial_peers: &[] }).expect("send");

        let (kind, message) = pair.client_loop.recv();
        assert_eq!(kind, DeliveryKind::Discovery);
        assert_eq!(message.data.as_ref(), test_framed(&spdp).as_slice());
        assert_eq!(pair.server.engine.stats().dial_attempts, 0);
        pair.stop();
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn disconnecting_a_reply_peer_stops_its_announcements() {
        let pair = ReplyPair::connected();
        let reply = pair.client_reply_locator();
        pair.server
            .send(&numbered(&pair.server, 2, 64), &SendTarget::UserData(&reply))
            .expect("reply");
        pair.client_loop.recv_user();

        pair.server.disconnect_peer(&[reply]);

        assert!(pair.server.reply_peers().is_empty());
        pair.stop();
    }

    /// Where the server hears the client, whose connection is the only way there.
    fn client_addr(pair: &ReplyPair) -> SocketAddr {
        SocketAddr::from((Ipv4Addr::LOCALHOST, pair.client.port()))
    }

    /// What a Bridge-introduced peer announced but cannot be reached at.
    fn unreachable_routed() -> Locator {
        routed_locator(ROUTED_OWNER, "127.0.0.1:9".parse().unwrap())
    }

    /// A Bridge-introduced peer that connected here is sent to over that
    /// connection, as a router inside this network lets it reach in but
    /// nothing reach out to it.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_routed_peer_that_connected_here_is_sent_to_over_its_own_connection() {
        let pair = ReplyPair::connected();
        pair.server.note_quic_source(ROUTED_OWNER, client_addr(&pair));

        pair.server
            .send(&numbered(&pair.server, 5, 64), &SendTarget::UserData(&unreachable_routed()))
            .expect("send");

        let delivered = pair.client_loop.recv_within(Duration::from_secs(3));
        let (_, message) = delivered.expect("the client is reached over its own connection");
        assert_eq!(counter_of(&message), 5);
        assert_eq!(pair.server.engine.stats().dial_attempts, 0, "nothing is dialed");
        pair.stop();
    }

    /// Once sent to over its own connection, the peer is announced to there as
    /// well, or it would let this participant's lease run out.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn announcements_follow_a_routed_peer_sent_to_over_its_own_connection() {
        let pair = ReplyPair::connected();
        pair.server.note_quic_source(ROUTED_OWNER, client_addr(&pair));
        let sedp = sent_by(&pair.server, test_message(USER_WRITER_KIND, b"sedp"));
        pair.server.send(&sedp, &SendTarget::SEDPDiscovery(&unreachable_routed())).expect("send");
        assert_eq!(pair.client_loop.recv().0, DeliveryKind::Discovery);
        let spdp = sent_by(&pair.server, test_message(BUILTIN_WRITER_KIND, b"spdp"));

        pair.server.send(&spdp, &SendTarget::SPDPDiscovery { initial_peers: &[] }).expect("send");

        let (kind, message) = pair.client_loop.recv();
        assert_eq!(kind, DeliveryKind::Discovery);
        assert_eq!(message.data.as_ref(), test_framed(&spdp).as_slice());
        pair.stop();
    }

    /// Heard at an address no connection came from, the peer is reached where
    /// it is routed, as before; with no route nothing is dialed.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_routed_peer_with_no_connection_here_is_reached_where_it_is_routed() {
        let pair = ReplyPair::connected();
        pair.server.note_quic_source(ROUTED_OWNER, "127.0.0.1:9".parse().unwrap());

        pair.server
            .send(&numbered(&pair.server, 6, 64), &SendTarget::UserData(&unreachable_routed()))
            .expect("send");

        assert!(pair.client_loop.recv_within(Duration::from_millis(500)).is_none());
        assert_eq!(pair.server.engine.stats().dial_attempts, 0);
        assert!(pair.server.reply_peers().is_empty());
        pair.stop();
    }

    /// Only a routed locator names its owner, so only it looks for the owner's
    /// own connection; any other is dialed as it says.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_locator_that_names_no_owner_is_dialed_as_before() {
        let pair = ReplyPair::connected();
        pair.server.note_quic_source(ROUTED_OWNER, client_addr(&pair));
        let SocketAddr::V4(at) = client_addr(&pair) else { unreachable!() };
        let plain = Locator::from_quic_v4(*at.ip(), u32::from(at.port()));

        pair.server
            .send(&numbered(&pair.server, 7, 64), &SendTarget::UserData(&plain))
            .expect("send");

        assert_eq!(pair.server.engine.stats().dial_attempts, 1);
        pair.stop();
    }

    /// A participant run with bind_port=-1 has no listener: a dial towards it
    /// is turned away at once rather than left to time out.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_dial_only_participant_turns_handshakes_away() {
        let pair = ReplyPair::connected();
        let client_addr = SocketAddr::from((Ipv4Addr::LOCALHOST, pair.client.port()));
        let dialed = Locator::from_quic_v4(Ipv4Addr::LOCALHOST, u32::from(client_addr.port()));

        pair.server
            .send(&numbered(&pair.server, 3, 64), &SendTarget::UserData(&dialed))
            .expect("send");

        let deadline = Instant::now() + Duration::from_secs(2);
        while pair.server.engine.stats().outbound_connections > 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(pair.server.engine.stats().outbound_connections, 0);
        assert_eq!(pair.client.engine.stats().inbound_connections, 0);
        pair.stop();
    }

    /// A pinned port is used as given: the walk that finds a free slot must not
    /// silently move a participant off the port an operator named.
    #[test]
    fn a_pinned_bind_port_is_never_searched_around() {
        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let occupied = std::net::UdpSocket::bind("0.0.0.0:0").expect("occupy a port");
        let port = occupied.local_addr().expect("local addr").port();

        let result = make_scanning_plugin(domain, BindPort::Fixed(port), &tls);

        assert!(result.is_err());
        drop(occupied);
        certs.remove();
    }

    /// Every QUIC path must carry 1200 bytes, so a smaller initial MTU is refused as a
    /// configuration error.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn an_initial_mtu_below_the_quic_floor_is_refused() {
        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let build = |mtu| {
            let mut cfg = quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap());
            cfg.initial_mtu = Some(mtu);
            QuicTransportPlugin::new(
                domain,
                0,
                vec!["127.0.0.1".to_string()],
                Some(tls.clone()),
                cfg,
            )
        };

        let refused = match build(1199) {
            Err(err) => err,
            Ok(plugin) => {
                plugin.close();
                panic!("an initial MTU of 1199 was accepted");
            }
        };
        assert!(refused.to_string().contains("at least 1200"), "{refused}");
        build(1200).expect("1200 is the floor itself").close();

        certs.remove();
    }

    /// The payload of a delivered message is nowhere in the traffic that carried it.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn quic_never_puts_the_payload_on_the_wire_in_the_clear() {
        const MARKER: &[u8] = b"PLAINTEXT-CANARY-0123456789";
        let carry_marker = |datagrams: &[Vec<u8>]| {
            datagrams.iter().filter(|d| d.windows(MARKER.len()).any(|w| w == MARKER)).count()
        };

        let protected = relayed_datagrams(MARKER);
        assert!(!protected.is_empty(), "the relay passed nothing on");
        assert_eq!(
            carry_marker(&protected),
            0,
            "the payload was readable in protected traffic ({} datagrams)",
            protected.len()
        );
    }

    #[test]
    fn quic_without_certificates_is_refused() {
        let cfg = quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap());
        let refused = QuicTransportPlugin::new(
            next_test_domain(),
            0,
            vec!["127.0.0.1".to_string()],
            None,
            cfg,
        );
        let error = refused.err().expect("a participant without certificates is refused");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("requires TLS certificates"), "{error}");
    }

    /// Sends `payload` from one participant to another through a UDP relay and returns every
    /// datagram the relay passed on, in both directions.
    fn relayed_datagrams(payload: &[u8]) -> Vec<Vec<u8>> {
        let domain = next_test_domain();
        let certs = generate_certs();
        let tls = tls_from(&certs);

        let receiver_cfg = quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap());
        let receiver = make_plugin(domain, 1, &tls, receiver_cfg);
        let receiver_loop = ReceiveLoop::start(&receiver);

        let relay = UdpSocket::bind("127.0.0.1:0").expect("relay socket");
        relay.set_read_timeout(Some(Duration::from_millis(20))).expect("relay timeout");
        let relay_addr = relay.local_addr().expect("relay address");
        let receiver_addr = addr_of(&receiver);
        let stop = Arc::new(AtomicBool::new(false));
        let relaying = {
            let stop = stop.clone();
            std::thread::spawn(move || {
                let mut seen = Vec::new();
                let mut buf = vec![0u8; 65536];
                let mut sender_addr = None;
                while !stop.load(Ordering::Relaxed) {
                    let Ok((len, from)) = relay.recv_from(&mut buf) else { continue };
                    seen.push(buf[..len].to_vec());
                    let to = match from == receiver_addr {
                        true => match sender_addr {
                            Some(addr) => addr,
                            None => continue,
                        },
                        false => {
                            sender_addr = Some(from);
                            receiver_addr
                        }
                    };
                    let _ = relay.send_to(&buf[..len], to);
                }
                seen
            })
        };

        let sender_cfg = quic_config(BindPort::Formula, relay_addr);
        let sender = make_plugin(domain, 0, &tls, sender_cfg);
        let sender_loop = ReceiveLoop::start(&sender);

        let rtps = sent_by(&sender, test_message(USER_WRITER_KIND, payload));
        sender.engine.send_stream(relay_addr, user_stream_key(&rtps), &rtps).expect("send");
        let msg = receiver_loop.recv_user();
        assert_eq!(msg.data.as_ref(), test_framed(&rtps).as_slice());

        sender.close();
        receiver.close();
        sender_loop.stop();
        receiver_loop.stop();
        stop.store(true, Ordering::Relaxed);
        let seen = relaying.join().expect("relay thread");
        certs.remove();
        seen
    }

    fn bridge_config(bridge: &str) -> QuicConfig {
        QuicConfig { bridge: Some(bridge.to_string()), ..QuicConfig::default() }
    }

    fn resolved(config: &QuicConfig, tls_server_name: Option<&str>) -> ResolvedBridge {
        resolve_bridge(config, tls_server_name).expect("resolves").expect("a Bridge")
    }

    #[test]
    fn without_a_public_address_setting_there_is_none() {
        assert_eq!(resolve_public_address(None).unwrap(), None);
    }

    #[test]
    fn a_public_address_keeps_the_port_it_names() {
        assert_eq!(
            resolve_public_address(Some("203.0.113.5:9000")).unwrap(),
            Some(PublicAddress { ip: Ipv4Addr::new(203, 0, 113, 5), port: Some(9000) })
        );
    }

    /// The same rule as `INT2DDS_EXTERNAL_ADDRESS`: a bare IP announces the bound port.
    #[test]
    fn a_public_address_without_a_port_leaves_the_port_to_the_listener() {
        assert_eq!(
            resolve_public_address(Some("203.0.113.5")).unwrap(),
            Some(PublicAddress { ip: Ipv4Addr::new(203, 0, 113, 5), port: None })
        );
    }

    #[test]
    fn a_public_address_that_is_not_ipv4_is_refused() {
        for setting in [
            "203.0.113",
            "203.0.113.5:port",
            "203.0.113.5:0",
            "public.example",
            "public.example:7410",
            "::1",
            "[2001:db8::5]:7410",
        ] {
            let error = resolve_public_address(Some(setting)).expect_err(setting);
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{setting}");
            assert!(error.to_string().contains(PROP_QUIC_PUBLIC_ADDRESS), "{error}");
            assert!(error.to_string().contains(setting), "names the setting: {error}");
        }
    }

    /// Refused before anything is bound, so no library is needed to see it.
    #[test]
    fn a_participant_with_an_unreadable_public_address_is_refused() {
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let cfg = QuicConfig { public_address: Some("203.0.113".to_string()), ..server_config() };

        let error = QuicTransportPlugin::new(next_test_domain(), 0, Vec::new(), Some(tls), cfg)
            .err()
            .expect("a public address that cannot be read is refused");

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("public_address"), "{error}");
        certs.remove();
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn a_public_address_is_announced_with_the_bound_port_unless_it_names_one() {
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let peer = "127.0.0.1:1".parse().unwrap();
        let announced = |setting: &str| {
            let cfg = QuicConfig {
                public_address: Some(setting.to_string()),
                ..quic_config(BindPort::Formula, peer)
            };
            let plugin = make_plugin(next_test_domain(), 0, &tls, cfg);
            let locators = plugin.advertised_default_unicast_locators();
            assert_eq!(locators, plugin.advertised_metatraffic_unicast_locators());
            (locators, plugin.listener_port)
        };

        let (bare, bound) = announced("203.0.113.5");
        assert_eq!(bare, [Locator::from_quic_v4(Ipv4Addr::new(203, 0, 113, 5), bound as u32)]);
        let (named, _) = announced("203.0.113.5:9000");
        assert_eq!(named, [Locator::from_quic_v4(Ipv4Addr::new(203, 0, 113, 5), 9000)]);
        certs.remove();
    }

    #[test]
    fn without_a_bridge_setting_there_is_no_bridge() {
        assert_eq!(resolve_bridge(&QuicConfig::default(), Some("localhost")).unwrap(), None);
    }

    /// An address names no certificate, so the one the participant checks
    /// its peers by stands in.
    #[test]
    fn a_bridge_at_an_address_is_checked_by_the_tls_server_name() {
        let bridge = resolved(&bridge_config("203.0.113.9:7000"), Some("dds.example"));
        assert_eq!(bridge.addr, "203.0.113.9:7000".parse().unwrap());
        assert_eq!(bridge.server_name, "dds.example");
    }

    #[test]
    fn a_bridge_named_without_a_port_is_on_7470() {
        let at_address = resolved(&bridge_config("203.0.113.9"), Some("dds.example"));
        assert_eq!(at_address.addr, SocketAddr::from(([203, 0, 113, 9], DEFAULT_BRIDGE_PORT)));
        let by_name = resolved(&bridge_config("localhost"), None);
        assert_eq!(by_name.addr, SocketAddr::from(([127, 0, 0, 1], DEFAULT_BRIDGE_PORT)));
    }

    #[test]
    fn a_bridge_by_name_is_resolved_once_and_checked_by_that_name() {
        let bridge = resolved(&bridge_config("localhost:7000"), Some("dds.example"));
        assert_eq!(bridge.addr, "127.0.0.1:7000".parse().unwrap());
        assert_eq!(bridge.server_name, "localhost");
    }

    #[test]
    fn an_explicit_bridge_server_name_wins() {
        for setting in ["203.0.113.9:7000", "localhost:7000"] {
            let config = QuicConfig {
                bridge_server_name: Some("bridge.example".to_string()),
                ..bridge_config(setting)
            };
            assert_eq!(resolved(&config, Some("dds.example")).server_name, "bridge.example");
        }
    }

    #[test]
    fn a_bridge_at_an_address_with_no_name_to_check_is_refused() {
        let error = resolve_bridge(&bridge_config("203.0.113.9:7000"), None).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("bridge_server_name"), "{error}");
    }

    #[test]
    fn a_bridge_that_does_not_resolve_to_ipv4_is_refused() {
        for setting in ["no-such-host.invalid:7470", "203.0.113.9:port", "[::1]:7470", ":7470"] {
            let error =
                resolve_bridge(&bridge_config(setting), Some("dds.example")).expect_err(setting);
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{setting}");
            assert!(error.to_string().contains(setting), "names the setting: {error}");
        }
    }

    #[test]
    fn the_bridge_name_and_peers_pass_through() {
        let config = QuicConfig {
            bridge_name: Some("robot-07".to_string()),
            bridge_peers: vec!["control-*".to_string()],
            ..bridge_config("203.0.113.9:7000")
        };
        let bridge = resolved(&config, Some("dds.example"));
        assert_eq!(bridge.name.as_deref(), Some("robot-07"));
        assert_eq!(bridge.peers, ["control-*"]);
    }

    /// Refused before anything is bound, so no library is needed to see it.
    #[test]
    fn a_dial_only_participant_with_a_bridge_is_refused() {
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let cfg = QuicConfig {
            bridge: Some("127.0.0.1:7470".to_string()),
            ..dial_only_config("127.0.0.1:1".parse().unwrap())
        };

        let error = QuicTransportPlugin::new(next_test_domain(), 0, Vec::new(), Some(tls), cfg)
            .err()
            .expect("a participant that cannot take a punched dial is refused");

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("bridge"), "{error}");
        certs.remove();
    }

    #[test]
    fn a_participant_with_an_unusable_bridge_setting_is_refused() {
        let certs = generate_certs();
        let tls = tls_from(&certs);
        let cfg = QuicConfig {
            bridge: Some("no-such-host.invalid".to_string()),
            ..quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap())
        };

        let error = QuicTransportPlugin::new(next_test_domain(), 0, Vec::new(), Some(tls), cfg)
            .err()
            .expect("a Bridge that cannot be found fails the participant");

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        certs.remove();
    }

    const OURS: GuidPrefix = [0x01, 0x19, 7, 7, 7, 7, 7, 7, 0, 0, 0, 1];

    /// The core reaches the engine's Bridge client through the ABI: one dial,
    /// which is no DDS connection. A silent socket stands in for the Bridge.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn registering_dials_the_bridge_through_the_engine() {
        let tls = tls_from(&generate_certs());
        let silent = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let cfg = QuicConfig {
            bridge: Some(silent.local_addr().unwrap().to_string()),
            ..quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap())
        };
        let plugin = make_plugin(91, 5, &tls, cfg);

        plugin.register_bridge(OURS);

        let stats = plugin.engine.stats();
        assert_eq!(stats.dial_attempts, 1);
        assert_eq!(stats.tracked_connections, 1);
        assert_eq!(stats.outbound_connections, 0, "the Bridge's connection carries no DDS");
    }

    /// The engine refuses a second registration; the plugin logs it and runs on.
    #[test]
    #[ignore = "needs the enterprise library"]
    fn registering_again_leaves_the_first_registration() {
        let tls = tls_from(&generate_certs());
        let silent = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let cfg = QuicConfig {
            bridge: Some(silent.local_addr().unwrap().to_string()),
            ..quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap())
        };
        let plugin = make_plugin(91, 6, &tls, cfg);

        plugin.register_bridge(OURS);
        plugin.register_bridge(OURS);

        assert_eq!(plugin.engine.stats().dial_attempts, 1);
    }

    #[test]
    #[ignore = "needs the enterprise library"]
    fn without_a_bridge_registering_does_nothing() {
        let tls = tls_from(&generate_certs());
        let plugin = make_plugin(
            91,
            7,
            &tls,
            quic_config(BindPort::Formula, "127.0.0.1:1".parse().unwrap()),
        );

        plugin.register_bridge(OURS);

        assert_eq!(plugin.engine.stats().dial_attempts, 0);
    }
}
