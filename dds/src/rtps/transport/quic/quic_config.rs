//! QUIC transport parameters resolved from a participant's `PropertyQosPolicy`.

use std::time::Duration;

use crate::dcps::infrastructure::qos_policy::{
    PropertyQosPolicy, PROP_ACCEPT_UNDEFINED_PEERS, PROP_INITIAL_PEERS, PROP_TRANSPORT,
};
use crate::rtps::transport::bind_port::{bind_port_from_property, BindPort};
use crate::rtps::transport::peer_spec::PeerSpec;
use crate::rtps::transport::port_manager::PortManager;
use crate::rtps::transport::quic::quic_properties::*;
use crate::rtps::transport::transport_config::{
    participant_id_from_property, peer_search_slots, port_manager_from_property, prop_parse,
    TransportConfig,
};
use crate::rtps::transport::TransportType;

/// QUIC transport parameters — all resolved per participant.
#[derive(Debug, Clone)]
pub(crate) struct QuicConfig {
    pub transport_type: TransportType,
    pub bind_port: Result<BindPort, String>,
    /// As written; `QuicTransportPlugin` resolves it.
    pub public_address: Option<String>,
    pub initial_peers: Vec<PeerSpec>,

    /// How many participant slots a host named by the wildcard port stands for.
    pub peer_search_slots: u32,
    pub accept_undefined_peers: bool,
    pub connect_timeout: Duration,

    /// `None` leaves a dial as a single attempt bounded by `connect_timeout`.
    pub dial_retry_interval: Option<Duration>,
    pub idle_timeout: Option<Duration>,
    pub keepalive_interval: Option<Duration>,
    pub so_rcvbuf: Option<usize>,
    pub so_sndbuf: Option<usize>,
    pub max_uni_streams: Option<u32>,
    pub send_window: Option<u64>,
    pub stream_receive_window: Option<u64>,
    pub receive_window: Option<u64>,
    pub send_queue_bytes: usize,
    pub initial_mtu: Option<u16>,
    pub ack_eliciting_threshold: u32,
    pub udp_gro: bool,
    pub alpn: String,
    pub port_manager: PortManager,
    pub participant_id: Option<u32>,

    /// The Bridge settings as written; `QuicTransportPlugin` resolves them.
    pub bridge: Option<String>,
    pub bridge_server_name: Option<String>,
    pub bridge_name: Option<String>,
    pub bridge_peers: Vec<String>,
}

impl TransportConfig for QuicConfig {
    fn from_property(property: &PropertyQosPolicy, domain_id: u32) -> Self {
        // The deadline is the only thing that ends a dial nobody answers and
        // releases the frames it holds, so `0` is rejected.
        const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 5_000;
        let connect_timeout_ms = match prop_parse::<u64>(property, PROP_QUIC_CONNECT_TIMEOUT_MS) {
            Some(0) => {
                log::warn!(
                    "{PROP_QUIC_CONNECT_TIMEOUT_MS} = 0 is invalid (min 1); \
                     using {DEFAULT_CONNECT_TIMEOUT_MS}"
                );
                DEFAULT_CONNECT_TIMEOUT_MS
            }
            Some(v) => v,
            None => DEFAULT_CONNECT_TIMEOUT_MS,
        };
        let port_manager = port_manager_from_property(property);
        let participant_id = participant_id_from_property(property);

        Self {
            transport_type: property
                .find_property(PROP_TRANSPORT)
                .and_then(|v| v.parse().ok())
                .unwrap_or_else(crate::rtps::transport::get_transport_type),
            bind_port: bind_port_from_property(property, PROP_QUIC_BIND_PORT),
            public_address: text(property, PROP_QUIC_PUBLIC_ADDRESS),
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
                PROP_QUIC_PEER_SEARCH_SLOTS,
                quic_peer_search_slot_limit(domain_id, &port_manager),
            ),
            accept_undefined_peers: prop_parse::<bool>(property, PROP_ACCEPT_UNDEFINED_PEERS)
                .unwrap_or(false),
            connect_timeout: Duration::from_millis(connect_timeout_ms),
            dial_retry_interval: Some(Duration::from_millis(300)),
            idle_timeout: Some(Duration::from_millis(30_000)),
            keepalive_interval: Some(Duration::from_millis(15_000)),
            so_rcvbuf: prop_parse::<usize>(property, PROP_QUIC_SO_RCVBUF),
            so_sndbuf: prop_parse::<usize>(property, PROP_QUIC_SO_SNDBUF),
            max_uni_streams: None,
            send_window: None,
            stream_receive_window: None,
            receive_window: None,
            send_queue_bytes: prop_parse::<usize>(property, PROP_QUIC_SEND_QUEUE_BYTES)
                .filter(|&bytes| bytes > 0)
                .unwrap_or(8 * 1024 * 1024),
            initial_mtu: None,
            ack_eliciting_threshold: prop_parse::<u32>(property, PROP_QUIC_ACK_ELICITING_THRESHOLD)
                .unwrap_or(1),
            udp_gro: prop_parse::<bool>(property, PROP_QUIC_UDP_GRO).unwrap_or(true),
            alpn: "int2dds-rtps".to_string(),
            port_manager,
            participant_id,
            bridge: text(property, PROP_QUIC_BRIDGE),
            bridge_server_name: text(property, PROP_QUIC_BRIDGE_SERVER_NAME),
            bridge_name: text(property, PROP_QUIC_BRIDGE_NAME),
            bridge_peers: property
                .find_property(PROP_QUIC_BRIDGE_PEERS)
                .map(|peers| {
                    peers
                        .split(',')
                        .map(str::trim)
                        .filter(|p| !p.is_empty())
                        .map(String::from)
                        .collect()
                })
                .unwrap_or_default(),
        }
    }
}

/// A property's value, trimmed; `None` when absent or blank.
fn text(property: &PropertyQosPolicy, name: &str) -> Option<String> {
    property.find_property(name).map(|v| v.trim().to_string()).filter(|v| !v.is_empty())
}

impl Default for QuicConfig {
    fn default() -> Self {
        Self::from_property(&PropertyQosPolicy::default(), 0)
    }
}

/// QUIC slots of one domain block, cut short where the port range ends.
fn quic_peer_search_slot_limit(domain_id: u32, port_manager: &PortManager) -> u32 {
    let Ok(max_participant_id) = port_manager.max_quic_participant_id() else {
        return 0;
    };
    let port_slots = port_manager
        .calculate_quic_physical_port(domain_id, 0)
        .map(|first_port| {
            (u32::from(u16::MAX) - u32::from(first_port)) / port_manager.participant_id_gain.max(1)
                + 1
        })
        .unwrap_or(0);
    (max_participant_id + 1).min(port_slots)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rtps::transport::peer_spec::DEFAULT_PARTICIPANTS_PER_HOST;
    use crate::rtps::transport::transport_config::{clear_env, TcpConfig};

    #[test]
    fn quic_reads_the_search_width_env_var_shared_with_tcp() {
        let _env = clear_env();
        unsafe { std::env::set_var("INT2DDS_PEER_SEARCH_SLOTS", "40") };
        assert_eq!(QuicConfig::default().peer_search_slots, 40);

        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_QUIC_PEER_SEARCH_SLOTS, "8", false);
        assert_eq!(QuicConfig::from_property(&p, 0).peer_search_slots, 8);

        // One value fits TCP's block but not QUIC's smaller one.
        let tcp_block = PortManager::default().max_tcp_participant_id() + 1;
        unsafe { std::env::set_var("INT2DDS_PEER_SEARCH_SLOTS", tcp_block.to_string()) };
        assert_eq!(TcpConfig::default().peer_search_slots, tcp_block);
        assert_eq!(
            QuicConfig::default().peer_search_slots,
            PortManager::default().max_quic_participant_id().unwrap() + 1
        );

        unsafe { std::env::remove_var("INT2DDS_PEER_SEARCH_SLOTS") };
    }

    #[test]
    fn quic_config_defaults_when_property_missing() {
        let _env = clear_env();
        let cfg = QuicConfig::from_property(&PropertyQosPolicy::default(), 0);
        assert_eq!(cfg.bind_port, Ok(BindPort::Formula));
        assert_eq!(cfg.public_address, None);
        assert_eq!(cfg.connect_timeout, Duration::from_millis(5_000));
        assert_eq!(cfg.dial_retry_interval, Some(Duration::from_millis(300)));
        assert_eq!(cfg.idle_timeout, Some(Duration::from_millis(30_000)));
        assert_eq!(cfg.keepalive_interval, Some(Duration::from_millis(15_000)));
        assert_eq!(cfg.so_rcvbuf, None);
        assert_eq!(cfg.so_sndbuf, None);
        assert_eq!(cfg.max_uni_streams, None);
        assert_eq!(cfg.alpn, "int2dds-rtps");
        assert!(!cfg.accept_undefined_peers);
        assert_eq!(cfg.peer_search_slots, DEFAULT_PARTICIPANTS_PER_HOST);
        assert_eq!(cfg.initial_mtu, None);
        assert_eq!(cfg.ack_eliciting_threshold, 1);
        assert!(cfg.udp_gro);
        assert_eq!(cfg.send_queue_bytes, 8 * 1024 * 1024);
    }

    #[test]
    fn quic_config_reads_the_send_queue_bytes_and_ignores_zero() {
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_QUIC_SEND_QUEUE_BYTES, "268435456", false);
        assert_eq!(QuicConfig::from_property(&p, 0).send_queue_bytes, 256 * 1024 * 1024);

        let mut zero = PropertyQosPolicy::default();
        zero.add_property(PROP_QUIC_SEND_QUEUE_BYTES, "0", false);
        assert_eq!(QuicConfig::from_property(&zero, 0).send_queue_bytes, 8 * 1024 * 1024);
    }

    #[test]
    fn quic_peer_search_slots_is_bounded_by_the_quic_domain_block() {
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_QUIC_PEER_SEARCH_SLOTS, "500", false);
        assert_eq!(
            QuicConfig::from_property(&p, 0).peer_search_slots,
            PortManager::default().max_quic_participant_id().unwrap() + 1
        );
    }

    #[test]
    fn an_offset_past_the_domain_block_leaves_no_search_slot() {
        let ports = PortManager { discovery_unicast_offset: 250, ..PortManager::default() };

        assert_eq!(quic_peer_search_slot_limit(0, &ports), 0);
    }

    #[test]
    fn quic_peer_search_slots_stop_where_the_port_range_ends() {
        let _env = clear_env();
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_QUIC_PEER_SEARCH_SLOTS, u32::MAX.to_string(), false);

        // Domain 232: slot 62 is 7400 + 250*232 + 10 + 2*62 = 65534, slot 63 would be 65536
        assert_eq!(QuicConfig::from_property(&p, 232).peer_search_slots, 63);
    }

    #[test]
    fn quic_config_reads_properties() {
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_QUIC_BIND_PORT, "17400", false);
        p.add_property(PROP_QUIC_CONNECT_TIMEOUT_MS, "1500", false);
        p.add_property(PROP_QUIC_ACK_ELICITING_THRESHOLD, "0", false);
        p.add_property(PROP_QUIC_UDP_GRO, "false", false);

        let cfg = QuicConfig::from_property(&p, 0);
        assert_eq!(cfg.bind_port, Ok(BindPort::Fixed(17400)));
        assert_eq!(cfg.connect_timeout, Duration::from_millis(1500));
        assert_eq!(cfg.ack_eliciting_threshold, 0);
        assert!(!cfg.udp_gro);
    }

    /// `0` disables the idle timer but must not disable the dial deadline: an
    /// unbounded dial blocks the calling thread with nothing to release it.
    #[test]
    fn quic_config_connect_timeout_zero_falls_back_to_default() {
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_QUIC_CONNECT_TIMEOUT_MS, "0", false);
        assert_eq!(QuicConfig::from_property(&p, 0).connect_timeout, Duration::from_millis(5_000));
    }

    #[test]
    fn quic_config_invalid_rcvbuf_ignored() {
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_QUIC_SO_RCVBUF, "not-a-number", false);
        assert_eq!(QuicConfig::from_property(&p, 0).so_rcvbuf, None);
    }

    #[test]
    fn the_bridge_settings_are_read_as_written() {
        let _env = clear_env();
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_QUIC_BRIDGE, " bridge.example:7470 ", false);
        p.add_property(PROP_QUIC_BRIDGE_SERVER_NAME, "bridge.example", false);
        p.add_property(PROP_QUIC_BRIDGE_NAME, "robot-07", false);
        p.add_property(PROP_QUIC_BRIDGE_PEERS, " control-*, ,camera-1 ", false);

        let cfg = QuicConfig::from_property(&p, 0);
        assert_eq!(cfg.bridge.as_deref(), Some("bridge.example:7470"));
        assert_eq!(cfg.bridge_server_name.as_deref(), Some("bridge.example"));
        assert_eq!(cfg.bridge_name.as_deref(), Some("robot-07"));
        assert_eq!(cfg.bridge_peers, ["control-*", "camera-1"], "blank entries are dropped");
    }

    #[test]
    fn the_public_address_is_read_as_written() {
        let _env = clear_env();
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_QUIC_PUBLIC_ADDRESS, " 203.0.113.5 ", false);
        assert_eq!(QuicConfig::from_property(&p, 0).public_address.as_deref(), Some("203.0.113.5"));

        let mut blank = PropertyQosPolicy::default();
        blank.add_property(PROP_QUIC_PUBLIC_ADDRESS, "  ", false);
        assert_eq!(QuicConfig::from_property(&blank, 0).public_address, None);
    }

    #[test]
    fn without_bridge_settings_there_is_no_bridge() {
        let _env = clear_env();
        let mut p = PropertyQosPolicy::default();
        p.add_property(PROP_QUIC_BRIDGE, "  ", false);

        let cfg = QuicConfig::from_property(&p, 0);
        assert_eq!(cfg.bridge, None, "a blank value counts as absent");
        assert!(cfg.bridge_peers.is_empty());
    }
}
