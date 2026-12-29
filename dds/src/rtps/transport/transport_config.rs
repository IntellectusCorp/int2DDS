//! Per-mode transport configuration derived from `PropertyQosPolicy`.
//!
//! Each transport mode (`UdpConfig`, `TcpConfig`, `HybridConfig`) resolves its
//! own parameters from a participant's `PropertyQosPolicy` via the
//! [`TransportConfig`] trait, so participants in one process are tuned
//! independently.
//!
//! Transport-tunable property keys (e.g. [`PROP_MULTICAST_TTL`]) live in the
//! `dcps::infrastructure::qos_policy` module so they form the public API surface
//! alongside the property setter helpers; this file just consumes them.

use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use crate::dcps::infrastructure::qos_policy::{
    PropertyQosPolicy, PROP_ACCEPT_UNDEFINED_PEERS, PROP_DISCOVERY_MULTICAST_OFFSET,
    PROP_DISCOVERY_UNICAST_OFFSET, PROP_DOMAIN_ID_GAIN, PROP_INITIAL_PEERS,
    PROP_INITIAL_PEERS_MULTICAST, PROP_MULTICAST_ENABLED, PROP_MULTICAST_INTERFACE,
    PROP_MULTICAST_TTL, PROP_PARTICIPANT_ID, PROP_PARTICIPANT_ID_GAIN, PROP_PORT_BASE,
    PROP_TCP_BIND_PORT, PROP_TCP_CONNECT_TIMEOUT_MS, PROP_TCP_KEEPALIVE_INTERVAL_MS,
    PROP_TCP_KEEPALIVE_MAX_MISSES, PROP_TCP_KEEPALIVE_TIMEOUT_MS, PROP_TCP_NODELAY,
    PROP_TCP_PEER_HANDSHAKE_TIMEOUT_MS, PROP_TCP_PEER_SEARCH_SLOTS, PROP_TCP_PUBLIC_ADDRESS,
    PROP_TCP_SEND_QUEUE_BYTES, PROP_TCP_SO_RCVBUF, PROP_TCP_SO_SNDBUF,
    PROP_TCP_TLS_HANDSHAKE_TIMEOUT_MS, PROP_TCP_UNACKED_TIMEOUT_MS, PROP_TRANSPORT,
    PROP_USER_MULTICAST_OFFSET, PROP_USER_UNICAST_OFFSET,
};
use crate::rtps::transport::bind_port::{bind_port_from_property, BindPort};
use crate::rtps::transport::peer_spec::{PeerSpec, DEFAULT_PARTICIPANTS_PER_HOST};
use crate::rtps::transport::port_manager::PortManager;
use crate::rtps::transport::tcp::sync_connection::SEND_QUEUE_BYTE_BUDGET;
use crate::rtps::transport::TransportType;

/// IPv4 multicast TTL fallback. Matches RFC 1112 / `IP_MULTICAST_TTL` defaults
/// on Linux and Windows (`1` — link-local only).
pub(crate) const DEFAULT_MULTICAST_TTL: u8 = 1;

pub(crate) trait TransportConfig {
    /// Resolve this mode's config from a participant's `PropertyQosPolicy`,
    /// applying property → env → default precedence per field.
    fn from_property(property: &PropertyQosPolicy, domain_id: u32) -> Self
    where
        Self: Sized;
}

/// UDP transport parameters.
#[derive(Debug, Clone, Copy)]
pub(crate) struct UdpConfig {
    pub multicast_ttl: u8,
    pub multicast_interface: Option<Ipv4Addr>,
    pub port_manager: PortManager,
    pub participant_id: Option<u32>,
    pub multicast_enabled: bool,
    pub spdp_multicast_enabled: bool,
}

impl TransportConfig for UdpConfig {
    fn from_property(property: &PropertyQosPolicy, _domain_id: u32) -> Self {
        let port_manager = port_manager_from_property(property);
        let participant_id = participant_id_from_property(property);

        // Multicast TTL: property → env → default. A per-key typo logs a warning
        // and falls back rather than aborting `DomainParticipant` creation.
        let multicast_ttl = property
            .find_property(PROP_MULTICAST_TTL)
            .and_then(|v| match v.parse::<u8>() {
                Ok(ttl) => Some(ttl),
                Err(e) => {
                    log::warn!(
                        "invalid {} property value '{}': {}. Falling back to env/default.",
                        PROP_MULTICAST_TTL,
                        v,
                        e
                    );
                    None
                }
            })
            .or_else(crate::common::env::get_multicast_ttl_override)
            .unwrap_or(DEFAULT_MULTICAST_TTL);

        // The socket option takes an interface address, not an interface name,
        // so anything that is not an IPv4 address falls back to auto selection.
        let multicast_interface = property.find_property(PROP_MULTICAST_INTERFACE).and_then(|v| {
            match v.parse::<Ipv4Addr>() {
                Ok(ip) => Some(ip),
                Err(e) => {
                    log::warn!(
                        "invalid {} property value '{}': {}. Falling back to automatic \
                             interface selection.",
                        PROP_MULTICAST_INTERFACE,
                        v,
                        e
                    );
                    None
                }
            }
        });

        let multicast_enabled =
            resolve_transport_multicast_enabled(property, crate::common::env::get_initial_peers());
        let spdp_multicast_enabled = multicast_enabled
            && resolve_multicast_enabled(
                property,
                crate::common::env::get_initial_peers_multicast(),
                crate::common::env::get_initial_peers(),
            );
        Self {
            multicast_ttl,
            multicast_interface,
            port_manager,
            participant_id,
            multicast_enabled,
            spdp_multicast_enabled,
        }
    }
}

/// Multicast on/off for the whole UDP transport from the property, default `true`. Turning
/// it off is honoured even with no unicast initial peer, with a warning that discovery has no
/// path left.
fn resolve_transport_multicast_enabled(
    property: &PropertyQosPolicy,
    env_peers: Vec<SocketAddr>,
) -> bool {
    let enabled = prop_parse::<bool>(property, PROP_MULTICAST_ENABLED).unwrap_or(true);
    if !enabled && !has_unicast_ipv4_initial_peer(property, env_peers) {
        log::warn!(
            "{} is false and no unicast IPv4 initial peer is configured, so this participant \
             cannot discover any other participant.",
            PROP_MULTICAST_ENABLED
        );
    }
    enabled
}

/// SPDP multicast on/off: property → env → `true`. Turning it off needs at
/// least one unicast IPv4 initial peer (property list, else the env list),
/// otherwise nothing could be discovered.
fn resolve_multicast_enabled(
    property: &PropertyQosPolicy,
    env_flag: Option<bool>,
    env_peers: Vec<SocketAddr>,
) -> bool {
    let property_flag = prop_parse::<bool>(property, PROP_INITIAL_PEERS_MULTICAST);
    if property_flag.or(env_flag).unwrap_or(true) {
        return true;
    }
    let has_peers = has_unicast_ipv4_initial_peer(property, env_peers);
    if !has_peers {
        log::warn!(
            "{} is false but no unicast IPv4 initial peer is configured. Keeping SPDP multicast on.",
            PROP_INITIAL_PEERS_MULTICAST
        );
    }
    !has_peers
}

/// The initial peers come from the property list, else the env list.
fn has_unicast_ipv4_initial_peer(property: &PropertyQosPolicy, env_peers: Vec<SocketAddr>) -> bool {
    let peers = match property.find_property(PROP_INITIAL_PEERS) {
        Some(list) => crate::common::env::parse_initial_peers(list),
        None => env_peers,
    };
    // The UDP sender is IPv4-only, and a group address is no peer once the group is left.
    peers.iter().any(|peer| matches!(peer, SocketAddr::V4(v4) if !v4.ip().is_multicast()))
}

/// TCP transport parameters — all resolved per participant.
#[derive(Debug, Clone)]
pub(crate) struct TcpConfig {
    pub transport_type: TransportType,
    pub bind_port: Result<BindPort, String>,
    pub public_address: Option<SocketAddr>,
    pub initial_peers: Vec<PeerSpec>,
    pub peer_search_slots: u32,
    pub accept_undefined_peers: bool,
    pub nodelay: bool,
    pub connect_timeout: Duration,
    pub first_frame_timeout: Duration,
    pub tls_handshake_timeout: Duration,
    pub unacked_timeout: Option<Duration>,
    pub keepalive_interval: Duration,
    pub keepalive_timeout: Duration,
    pub keepalive_max_misses: u32,
    pub so_rcvbuf: Option<usize>,
    pub so_sndbuf: Option<usize>,
    pub send_queue_bytes: usize,
    pub port_manager: PortManager,
    pub participant_id: Option<u32>,
}

impl TransportConfig for TcpConfig {
    fn from_property(property: &PropertyQosPolicy, domain_id: u32) -> Self {
        let ms = |key, default| {
            Duration::from_millis(prop_parse::<u64>(property, key).unwrap_or(default))
        };
        let port_manager = port_manager_from_property(property);
        let participant_id = participant_id_from_property(property);

        Self {
            transport_type: property
                .find_property(PROP_TRANSPORT)
                .and_then(|v| v.parse().ok())
                .unwrap_or_else(crate::rtps::transport::get_transport_type),
            bind_port: bind_port_from_property(property, PROP_TCP_BIND_PORT),
            public_address: prop_parse::<SocketAddr>(property, PROP_TCP_PUBLIC_ADDRESS),
            initial_peers: property
                .find_property(PROP_INITIAL_PEERS)
                .map(crate::rtps::transport::peer_spec::parse_peer_specs)
                .unwrap_or_else(|| {
                    std::env::var("INT2DDS_INITIAL_PEERS")
                        .map(|peers| crate::rtps::transport::peer_spec::parse_peer_specs(&peers))
                        .unwrap_or_default()
                }),
            peer_search_slots: peer_search_slots(
                property,
                PROP_TCP_PEER_SEARCH_SLOTS,
                tcp_peer_search_slot_limit(domain_id, &port_manager),
            ),
            accept_undefined_peers: prop_parse::<bool>(property, PROP_ACCEPT_UNDEFINED_PEERS)
                .unwrap_or(false),
            nodelay: prop_parse::<bool>(property, PROP_TCP_NODELAY).unwrap_or(true),
            connect_timeout: ms(PROP_TCP_CONNECT_TIMEOUT_MS, 1_000),
            first_frame_timeout: ms(PROP_TCP_PEER_HANDSHAKE_TIMEOUT_MS, 20_000),
            tls_handshake_timeout: ms(PROP_TCP_TLS_HANDSHAKE_TIMEOUT_MS, 5_000),
            unacked_timeout: match prop_parse::<u64>(property, PROP_TCP_UNACKED_TIMEOUT_MS) {
                Some(0) => None,
                Some(v) => Some(Duration::from_millis(v)),
                None => Some(Duration::from_millis(25_000)),
            },
            keepalive_interval: ms(PROP_TCP_KEEPALIVE_INTERVAL_MS, 10_000),
            keepalive_timeout: ms(PROP_TCP_KEEPALIVE_TIMEOUT_MS, 5_000),
            keepalive_max_misses: match prop_parse::<u32>(property, PROP_TCP_KEEPALIVE_MAX_MISSES) {
                Some(0) => {
                    log::warn!("{PROP_TCP_KEEPALIVE_MAX_MISSES} = 0 is invalid (min 1); using 1");
                    1
                }
                Some(v) => v,
                None => 3,
            },
            so_rcvbuf: prop_parse::<usize>(property, PROP_TCP_SO_RCVBUF),
            so_sndbuf: prop_parse::<usize>(property, PROP_TCP_SO_SNDBUF),
            send_queue_bytes: prop_parse::<usize>(property, PROP_TCP_SEND_QUEUE_BYTES)
                .filter(|&bytes| bytes > 0)
                .unwrap_or(SEND_QUEUE_BYTE_BUDGET),
            port_manager,
            participant_id,
        }
    }
}

impl Default for TcpConfig {
    fn default() -> Self {
        Self::from_property(&PropertyQosPolicy::default(), 0)
    }
}

/// Hybrid composes both sides: UDP multicast discovery + TCP/UDP unicast.
#[derive(Debug, Clone)]
pub(crate) struct HybridConfig {
    pub udp: UdpConfig,
    pub tcp: TcpConfig,
}

impl TransportConfig for HybridConfig {
    fn from_property(property: &PropertyQosPolicy, domain_id: u32) -> Self {
        let udp = UdpConfig::from_property(property, domain_id);
        if !udp.multicast_enabled {
            log::warn!(
                "{} is ignored on the hybrid transport: it discovers peers only over UDP multicast.",
                PROP_MULTICAST_ENABLED
            );
        } else if !udp.spdp_multicast_enabled {
            log::warn!(
                "{} is ignored on the hybrid transport: it discovers peers only over UDP multicast.",
                PROP_INITIAL_PEERS_MULTICAST
            );
        }
        Self { udp, tcp: TcpConfig::from_property(property, domain_id) }
    }
}

/// The search width is bounded by `max_slots`, the slots one domain's port
/// block holds for the transport reading it.
pub(crate) fn peer_search_slots(property: &PropertyQosPolicy, key: &str, max_slots: u32) -> u32 {
    if max_slots == 0 {
        log::warn!("No search ports available for {key}; using 0 search slots");
        return 0;
    }

    let configured = match prop_parse::<u32>(property, key) {
        Some(slots) => Some((key, slots)),
        None => crate::common::env::get_peer_search_slots()
            .map(|slots| ("INT2DDS_PEER_SEARCH_SLOTS", slots)),
    };

    match configured {
        // Keep the default search within both the domain block and the port range.
        None => DEFAULT_PARTICIPANTS_PER_HOST.min(max_slots),
        Some((_, slots)) if (1..=max_slots).contains(&slots) => slots,
        Some((source, slots)) => {
            let clamped = slots.clamp(1, max_slots);
            log::warn!(
                "{source} = {slots} is outside the valid search range 1..={max_slots}; using \
                 {clamped}"
            );
            clamped
        }
    }
}

// TCP slots of one domain block, cut short where the port range ends.
fn tcp_peer_search_slot_limit(domain_id: u32, port_manager: &PortManager) -> u32 {
    let port_slots = port_manager
        .calculate_tcp_physical_port(domain_id, 0)
        .map(|first_port| {
            (u32::from(u16::MAX) - u32::from(first_port)) / port_manager.participant_id_gain.max(1)
                + 1
        })
        .unwrap_or(0);
    (port_manager.max_tcp_participant_id() + 1).min(port_slots)
}

// PB, DG, PG, d0..d3 from the participant properties. A value that does not parse,
// or DG or PG = 0, logs a warning and keeps the default.
pub(crate) fn port_manager_from_property(property: &PropertyQosPolicy) -> PortManager {
    let defaults = PortManager::default();
    let parameter = |key: &str, default: u32| match property.find_property(key) {
        None => default,
        Some(raw) => match raw.trim().parse::<u32>() {
            Ok(value) => value,
            Err(error) => {
                log::warn!("invalid {key} property value '{raw}': {error}. Using {default}");
                default
            }
        },
    };

    let domain_id_gain = match parameter(PROP_DOMAIN_ID_GAIN, defaults.domain_id_gain) {
        0 => {
            log::warn!(
                "{PROP_DOMAIN_ID_GAIN} = 0 is invalid (min 1); using {}",
                defaults.domain_id_gain
            );
            defaults.domain_id_gain
        }
        gain => gain,
    };

    let participant_id_gain =
        match parameter(PROP_PARTICIPANT_ID_GAIN, defaults.participant_id_gain) {
            0 => {
                log::warn!(
                    "{PROP_PARTICIPANT_ID_GAIN} = 0 is invalid (min 1); using {}",
                    defaults.participant_id_gain
                );
                defaults.participant_id_gain
            }
            gain => gain,
        };

    PortManager {
        port_base: parameter(PROP_PORT_BASE, defaults.port_base),
        domain_id_gain,
        participant_id_gain,
        discovery_multicast_offset: parameter(
            PROP_DISCOVERY_MULTICAST_OFFSET,
            defaults.discovery_multicast_offset,
        ),
        discovery_unicast_offset: parameter(
            PROP_DISCOVERY_UNICAST_OFFSET,
            defaults.discovery_unicast_offset,
        ),
        user_multicast_offset: parameter(
            PROP_USER_MULTICAST_OFFSET,
            defaults.user_multicast_offset,
        ),
        user_unicast_offset: parameter(PROP_USER_UNICAST_OFFSET, defaults.user_unicast_offset),
    }
}

// The fixed participant id, or None when the id is to be searched from 0.
// A value that does not parse logs a warning and is treated as absent.
pub(crate) fn participant_id_from_property(property: &PropertyQosPolicy) -> Option<u32> {
    let raw = property.find_property(PROP_PARTICIPANT_ID)?;

    match raw.trim().parse::<u32>() {
        Ok(participant_id) => Some(participant_id),
        Err(error) => {
            log::warn!("invalid {PROP_PARTICIPANT_ID} property value '{raw}': {error}. Ignoring");
            None
        }
    }
}

/// Parse a single text property into `T`, ignoring absent/invalid values.
pub(crate) fn prop_parse<T: std::str::FromStr>(
    property: &PropertyQosPolicy,
    key: &str,
) -> Option<T> {
    property.find_property(key).and_then(|v| v.trim().parse::<T>().ok())
}

#[cfg(test)]
static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// The env is process-wide, so a test that reads or sets it holds the returned
/// guard for its whole run.
#[cfg(test)]
pub(crate) fn clear_env() -> std::sync::MutexGuard<'static, ()> {
    let guard = ENV_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    unsafe { std::env::remove_var("INT2DDS_MULTICAST_TTL") };
    unsafe { std::env::remove_var("INT2DDS_PEER_SEARCH_SLOTS") };
    guard
}

#[cfg(test)]
mod tests {
    use super::*;

    fn props(pairs: &[(&str, &str)]) -> PropertyQosPolicy {
        let mut p = PropertyQosPolicy::default();
        for (name, value) in pairs {
            p.add_property(*name, *value, false);
        }
        p
    }

    fn peer() -> Vec<SocketAddr> {
        vec!["127.0.0.1:7410".parse().unwrap()]
    }

    const PEERS: (&str, &str) = (PROP_INITIAL_PEERS, "127.0.0.1:7410");

    #[test]
    fn multicast_enabled_by_default() {
        assert!(resolve_multicast_enabled(&PropertyQosPolicy::default(), None, Vec::new()));
        assert!(resolve_multicast_enabled(&props(&[PEERS]), None, Vec::new()));
    }

    #[test]
    fn false_without_peers_keeps_multicast() {
        let p = props(&[(PROP_INITIAL_PEERS_MULTICAST, "false")]);
        assert!(resolve_multicast_enabled(&p, None, Vec::new()));
        assert!(resolve_multicast_enabled(&PropertyQosPolicy::default(), Some(false), Vec::new()));
    }

    #[test]
    fn env_false_with_env_peers_disables_multicast() {
        assert!(!resolve_multicast_enabled(&PropertyQosPolicy::default(), Some(false), peer()));
    }

    #[test]
    fn env_peers_count_as_peers() {
        let p = props(&[(PROP_INITIAL_PEERS_MULTICAST, "false")]);
        assert!(!resolve_multicast_enabled(&p, None, peer()));
    }

    #[test]
    fn property_peers_replace_env_peers() {
        // An empty property list overrides the env list, as participant init does.
        let p = props(&[(PROP_INITIAL_PEERS, ""), (PROP_INITIAL_PEERS_MULTICAST, "false")]);
        assert!(resolve_multicast_enabled(&p, None, peer()));
    }

    #[test]
    fn property_overrides_env() {
        let p = props(&[PEERS, (PROP_INITIAL_PEERS_MULTICAST, "true")]);
        assert!(resolve_multicast_enabled(&p, Some(false), Vec::new()));
    }

    #[test]
    fn property_value_parses_like_other_bool_properties() {
        let p = props(&[PEERS, (PROP_INITIAL_PEERS_MULTICAST, " false ")]);
        assert!(!resolve_multicast_enabled(&p, None, Vec::new()));
        for value in ["FALSE", "0"] {
            let p = props(&[PEERS, (PROP_INITIAL_PEERS_MULTICAST, value)]);
            assert!(resolve_multicast_enabled(&p, None, Vec::new()), "{value}");
        }
    }

    #[test]
    fn invalid_value_falls_back_to_env_then_default() {
        let p = props(&[PEERS, (PROP_INITIAL_PEERS_MULTICAST, "nope")]);
        assert!(resolve_multicast_enabled(&p, None, Vec::new()));
        assert!(!resolve_multicast_enabled(&p, Some(false), Vec::new()));
    }

    #[test]
    fn only_unicast_ipv4_peers_count() {
        for peers in ["239.255.0.1:7400", "[fe80::1]:7410", "239.255.0.1:7400,[::1]:7410"] {
            let p = props(&[(PROP_INITIAL_PEERS, peers), (PROP_INITIAL_PEERS_MULTICAST, "false")]);
            assert!(resolve_multicast_enabled(&p, None, Vec::new()), "{peers}");
        }

        let p = props(&[
            (PROP_INITIAL_PEERS, "239.255.0.1:7400,127.0.0.1:7410"),
            (PROP_INITIAL_PEERS_MULTICAST, "false"),
        ]);
        assert!(!resolve_multicast_enabled(&p, None, Vec::new()));
    }

    #[test]
    fn udp_config_resolves_multicast_from_property() {
        let _env = clear_env();
        let p = props(&[PEERS, (PROP_INITIAL_PEERS_MULTICAST, "false")]);
        assert!(!UdpConfig::from_property(&p, 0).spdp_multicast_enabled);
    }

    #[test]
    fn transport_multicast_is_on_by_default() {
        assert!(resolve_transport_multicast_enabled(&PropertyQosPolicy::default(), peer()));
    }

    #[test]
    fn transport_multicast_follows_the_property() {
        let off = props(&[(PROP_MULTICAST_ENABLED, "false")]);
        assert!(!resolve_transport_multicast_enabled(&off, peer()));

        let on = props(&[(PROP_MULTICAST_ENABLED, "true")]);
        assert!(resolve_transport_multicast_enabled(&on, peer()));
    }

    #[test]
    fn transport_multicast_off_is_honoured_without_peers() {
        let p = props(&[(PROP_MULTICAST_ENABLED, "false")]);
        assert!(
            !resolve_transport_multicast_enabled(&p, Vec::new()),
            "Turning multicast off is a statement about the network, so a missing peer list \
             only warns and does not turn it back on"
        );
    }

    #[test]
    fn transport_multicast_off_turns_spdp_multicast_off_too() {
        let _env = clear_env();
        let config = UdpConfig::from_property(&props(&[(PROP_MULTICAST_ENABLED, "false")]), 0);
        assert!(!config.multicast_enabled);
        assert!(!config.spdp_multicast_enabled);
    }

    #[test]
    fn spdp_multicast_off_leaves_transport_multicast_on() {
        let _env = clear_env();
        let config =
            UdpConfig::from_property(&props(&[PEERS, (PROP_INITIAL_PEERS_MULTICAST, "false")]), 0);
        assert!(config.multicast_enabled);
        assert!(!config.spdp_multicast_enabled);
    }

    #[test]
    fn default_when_property_missing() {
        let _env = clear_env();
        assert_eq!(
            UdpConfig::from_property(&PropertyQosPolicy::default(), 0).multicast_ttl,
            DEFAULT_MULTICAST_TTL
        );
    }

    #[test]
    fn the_search_width_is_configurable_and_bounded_by_the_domain_block() {
        let _env = clear_env();
        assert_eq!(
            TcpConfig::from_property(&PropertyQosPolicy::default(), 0).peer_search_slots,
            DEFAULT_PARTICIPANTS_PER_HOST
        );

        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_TCP_PEER_SEARCH_SLOTS, "40", false);
        assert_eq!(TcpConfig::from_property(&p, 0).peer_search_slots, 40);

        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_TCP_PEER_SEARCH_SLOTS, "0", false);
        assert_eq!(TcpConfig::from_property(&p, 0).peer_search_slots, 1, "a search of nothing");

        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_TCP_PEER_SEARCH_SLOTS, "100000", false);
        assert_eq!(
            TcpConfig::from_property(&p, 0).peer_search_slots,
            PortManager::default().max_tcp_participant_id() + 1,
            "a slot past the block belongs to the next domain"
        );

        // The env var carries the width where no QoS property can be set, and
        // the property still wins wherever one is.
        unsafe { std::env::set_var("INT2DDS_PEER_SEARCH_SLOTS", "40") };
        assert_eq!(
            TcpConfig::from_property(&PropertyQosPolicy::default(), 0).peer_search_slots,
            40
        );

        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_TCP_PEER_SEARCH_SLOTS, "8", false);
        assert_eq!(TcpConfig::from_property(&p, 0).peer_search_slots, 8);

        unsafe { std::env::set_var("INT2DDS_PEER_SEARCH_SLOTS", "100000") };
        assert_eq!(
            TcpConfig::from_property(&PropertyQosPolicy::default(), 0).peer_search_slots,
            PortManager::default().max_tcp_participant_id() + 1,
            "the ceiling holds whichever way the width arrives"
        );

        unsafe { std::env::remove_var("INT2DDS_PEER_SEARCH_SLOTS") };
    }

    #[test]
    fn port_parameters_default_to_the_rtps_values() {
        assert_eq!(
            UdpConfig::from_property(&PropertyQosPolicy::default(), 0).port_manager,
            PortManager::default()
        );
        assert_eq!(
            TcpConfig::from_property(&PropertyQosPolicy::default(), 0).port_manager,
            PortManager::default()
        );
    }

    #[test]
    fn port_parameters_are_read_from_properties_for_udp_and_tcp_alike() {
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_PORT_BASE, "10000", false);
        p.add_property(PROP_DOMAIN_ID_GAIN, "100", false);
        p.add_property(PROP_PARTICIPANT_ID_GAIN, "4", false);
        p.add_property(PROP_DISCOVERY_MULTICAST_OFFSET, "1", false);
        p.add_property(PROP_DISCOVERY_UNICAST_OFFSET, "2", false);
        p.add_property(PROP_USER_MULTICAST_OFFSET, "3", false);
        p.add_property(PROP_USER_UNICAST_OFFSET, " 5 ", false);
        let expected = PortManager {
            port_base: 10000,
            domain_id_gain: 100,
            participant_id_gain: 4,
            discovery_multicast_offset: 1,
            discovery_unicast_offset: 2,
            user_multicast_offset: 3,
            user_unicast_offset: 5,
        };

        assert_eq!(UdpConfig::from_property(&p, 0).port_manager, expected);
        assert_eq!(TcpConfig::from_property(&p, 0).port_manager, expected);
        assert_eq!(HybridConfig::from_property(&p, 0).tcp.port_manager, expected);
    }

    #[test]
    fn invalid_port_parameters_keep_their_default() {
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_PORT_BASE, "abc", false);
        p.add_property(PROP_DOMAIN_ID_GAIN, "0", false);
        p.add_property(PROP_PARTICIPANT_ID_GAIN, "0", false);
        p.add_property(PROP_USER_UNICAST_OFFSET, "", false);

        assert_eq!(UdpConfig::from_property(&p, 0).port_manager, PortManager::default());
    }

    #[test]
    fn participant_id_is_absent_unless_a_valid_property_names_one() {
        // No property at all: the id is searched from 0
        assert_eq!(UdpConfig::from_property(&PropertyQosPolicy::default(), 0).participant_id, None);

        // A valid value, with surrounding whitespace, reaches both transports
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_PARTICIPANT_ID, " 7 ", false);
        assert_eq!(UdpConfig::from_property(&p, 0).participant_id, Some(7));
        assert_eq!(TcpConfig::from_property(&p, 0).participant_id, Some(7));

        // A value that does not parse as u32 is ignored, as if the property were absent
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_PARTICIPANT_ID, "-1", false);
        assert_eq!(UdpConfig::from_property(&p, 0).participant_id, None);
    }

    #[test]
    fn peer_search_slots_follow_a_smaller_domain_block() {
        let _env = clear_env();
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_DOMAIN_ID_GAIN, "20", false);
        p.add_property(PROP_PARTICIPANT_ID_GAIN, "2", false);

        // 20 / 2 = 10 slots per domain, below the default width of 16
        assert_eq!(TcpConfig::from_property(&p, 0).peer_search_slots, 10);

        p.add_property(PROP_TCP_PEER_SEARCH_SLOTS, "100", false);
        assert_eq!(TcpConfig::from_property(&p, 0).peer_search_slots, 10);
    }

    #[test]
    fn parses_valid_u8_values_including_boundaries() {
        let _env = clear_env();
        for raw in ["0", "1", "32", "255"] {
            let mut p = PropertyQosPolicy::default();
            p.add_property(PROP_MULTICAST_TTL, raw, false);
            assert_eq!(
                UdpConfig::from_property(&p, 0).multicast_ttl,
                raw.parse::<u8>().unwrap(),
                "parse {raw}"
            );
        }
    }

    #[test]
    fn invalid_values_fall_back_to_default() {
        let _env = clear_env();
        for bad in ["abc", "256", "-1", ""] {
            let mut p = PropertyQosPolicy::default();
            p.add_property(PROP_MULTICAST_TTL, bad, false);
            assert_eq!(
                UdpConfig::from_property(&p, 0).multicast_ttl,
                DEFAULT_MULTICAST_TTL,
                "{bad} should fall back"
            );
        }
    }

    // TcpConfig reads only properties for its TCP-specific fields (no env), so
    // these defaults are independent of any INT2DDS_TCP_* env var.
    #[test]
    fn tcp_config_defaults_when_property_missing() {
        let cfg = TcpConfig::from_property(&PropertyQosPolicy::default(), 0);
        assert_eq!(cfg.bind_port, Ok(BindPort::Formula));
        assert_eq!(cfg.public_address, None);
        assert!(cfg.nodelay);
        assert_eq!(cfg.connect_timeout, Duration::from_millis(1_000));
        assert_eq!(cfg.first_frame_timeout, Duration::from_millis(20_000));
        assert_eq!(cfg.tls_handshake_timeout, Duration::from_millis(5_000));
        assert_eq!(cfg.unacked_timeout, Some(Duration::from_millis(25_000)));
        assert_eq!(cfg.keepalive_interval, Duration::from_millis(10_000));
        assert_eq!(cfg.keepalive_timeout, Duration::from_millis(5_000));
        assert_eq!(cfg.keepalive_max_misses, 3);
        assert_eq!(cfg.so_rcvbuf, None);
        assert_eq!(cfg.so_sndbuf, None);
        assert_eq!(cfg.send_queue_bytes, 8 * 1024 * 1024);
    }

    #[test]
    fn tcp_config_reads_the_send_queue_bytes_and_ignores_zero() {
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_TCP_SEND_QUEUE_BYTES, "67108864", false);
        assert_eq!(TcpConfig::from_property(&p, 0).send_queue_bytes, 64 * 1024 * 1024);

        let mut zero = PropertyQosPolicy::default();
        zero.add_property(PROP_TCP_SEND_QUEUE_BYTES, "0", false);
        assert_eq!(TcpConfig::from_property(&zero, 0).send_queue_bytes, 8 * 1024 * 1024);

        let mut invalid = PropertyQosPolicy::default();
        invalid.add_property(PROP_TCP_SEND_QUEUE_BYTES, "lots", false);
        assert_eq!(TcpConfig::from_property(&invalid, 0).send_queue_bytes, 8 * 1024 * 1024);
    }

    #[test]
    fn tcp_config_reads_properties_and_ignores_invalid() {
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_TCP_BIND_PORT, "17400", false);
        p.add_property(PROP_TCP_NODELAY, "false", false);
        p.add_property(PROP_TCP_CONNECT_TIMEOUT_MS, "1111", false);
        p.add_property(PROP_TCP_PEER_HANDSHAKE_TIMEOUT_MS, "2222", false);
        p.add_property(PROP_TCP_TLS_HANDSHAKE_TIMEOUT_MS, "3333", false);
        p.add_property(PROP_TCP_KEEPALIVE_MAX_MISSES, "7", false);
        p.add_property(PROP_TCP_PUBLIC_ADDRESS, "203.0.113.5:7400", false);
        // Invalid value must be ignored (falls back to default), not panic.
        p.add_property(PROP_TCP_SO_RCVBUF, "not-a-number", false);

        let cfg = TcpConfig::from_property(&p, 0);
        assert_eq!(cfg.bind_port, Ok(BindPort::Fixed(17400)));
        assert!(!cfg.nodelay);
        assert_eq!(cfg.connect_timeout, Duration::from_millis(1111));
        assert_eq!(cfg.first_frame_timeout, Duration::from_millis(2222));
        assert_eq!(cfg.tls_handshake_timeout, Duration::from_millis(3333));
        assert_eq!(cfg.keepalive_max_misses, 7);
        assert_eq!(cfg.public_address, Some("203.0.113.5:7400".parse().unwrap()));
        assert_eq!(cfg.so_rcvbuf, None);
    }

    #[test]
    fn keepalive_max_misses_zero_is_clamped_to_one() {
        // TCP_KEEPCNT must be >= 1; a 0 property is clamped rather than passed
        // through to the OS where it would be rejected.
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_TCP_KEEPALIVE_MAX_MISSES, "0", false);
        assert_eq!(TcpConfig::from_property(&p, 0).keepalive_max_misses, 1);
    }
}
