#![allow(dead_code)]
#![allow(unused_variables)]

use std::collections::{HashMap, HashSet};
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Mutex;

use crate::dcps::infrastructure::qos_policy::PROP_MULTICAST_ENABLED;
use crate::rtps::common::locator::{Locator, LOCATOR_KIND_UDP_V4};
use crate::rtps::transport::plugin::{MessageSource, SendTarget, TransportPlugin};
use crate::rtps::transport::port_manager::PortManager;
use crate::rtps::transport::udp::udp_listener::UdpListener;
use crate::rtps::transport::udp::udp_sender::UdpSender;
use crate::rtps::transport::UdpConfig;

/// UDP implementation of the TransportPlugin trait.
///
/// Owns one UdpSender (for all outgoing traffic) and four UdpListeners
/// (discovery multicast/unicast, user multicast/unicast).
/// Each listener is handed out exactly once via `take_*_source()`,
/// wrapped in `MessageSource::Udp` for zero-channel-overhead polling.
pub(crate) struct UdpTransportPlugin {
    sender: UdpSender,
    domain_id: u32,
    participant_id: u32,
    working_ips: Vec<String>,
    multicast_if_ip: Ipv4Addr,
    multicast_if_netmask: Option<Ipv4Addr>,
    multicast_ttl: u8,
    multicast_enabled: bool,
    spdp_multicast_enabled: bool,
    port_manager: PortManager,

    // Listeners created during construction, taken once during init.
    discovery_multicast_listener: Mutex<Option<UdpListener>>,
    discovery_unicast_listener: Mutex<Option<UdpListener>>,
    user_unicast_listener: Mutex<Option<UdpListener>>,
    discovery_unicast_port: u16,
    user_unicast_port: u16,

    // One listener per joined group, created on demand and handed out once.
    // `joined_user_multicast_groups` outlives the handout, so a group that
    // already has a listening thread is not opened a second time.
    user_multicast_listeners: Mutex<HashMap<Ipv4Addr, UdpListener>>,
    joined_user_multicast_groups: Mutex<HashSet<Ipv4Addr>>,

    // Captured before the unicast listeners are taken (see advertised_receive_buffer_size).
    advertised_receive_buffer_size: Option<usize>,
}

impl UdpTransportPlugin {
    /// Create a new UDP transport plugin.
    ///
    /// Creates one sender and four listeners (discovery mc/uc, user mc/uc).
    /// Listeners are created with ports calculated from domain_id and participant_id.
    pub(crate) fn new(
        domain_id: u32,
        participant_id: u32,
        bind_ip: String,
        multicast_if_ip: String,
        working_ips: Vec<String>,
        udp_config: UdpConfig,
    ) -> io::Result<Self> {
        let egress_if: Ipv4Addr = multicast_if_ip.parse().map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid multicast interface address '{multicast_if_ip}': {e}"),
            )
        })?;
        let sender = UdpSender::new(bind_ip, multicast_if_ip, udp_config)?;
        let port_manager = udp_config.port_manager;

        let multicast_if_netmask = interface_netmask(egress_if);
        if multicast_if_netmask.is_none() {
            log::warn!(
                "[UdpTransportPlugin] No netmask found for multicast interface {egress_if}; \
                 user data multicast reaches only readers on this host"
            );
        }

        // Discovery multicast uses a shared port, so there is no per-participant collision.
        let spdp_multicast_enabled = udp_config.spdp_multicast_enabled;
        let discovery_mc = if spdp_multicast_enabled {
            let discovery_mc_port =
                port_manager.calculate_discovery_traffic_multicast_port(domain_id)?;
            Some(UdpListener::new_discovery_multicast(
                discovery_mc_port,
                &working_ips,
                Some(egress_if),
            )?)
        } else {
            log::info!(
                "SPDP multicast off (domain={}): announcing to initial peers only, multicast group not joined",
                domain_id
            );
            None
        };

        // Create unicast listeners — both discovery_uc and user_uc must bind at
        // the same participant_id (matches develop's Socket contract).
        // Listener stays bound (no probe-and-release race).
        let (first_participant_id, is_participant_id_fixed) = match udp_config.participant_id {
            // int2dds.participant_id property: only this id is tried
            Some(fixed_participant_id) => (fixed_participant_id, true),
            // No property: search upwards from the id the caller passed in (0 from Socket)
            None => (participant_id, false),
        };
        let (discovery_uc, user_uc, participant_id) =
            UdpListener::bind_discovery_and_user_unicast_listeners(
                &port_manager,
                domain_id,
                first_participant_id,
                is_participant_id_fixed,
            )?;
        let discovery_unicast_port = discovery_uc.port();
        let user_unicast_port = user_uc.port();

        // The two unicast sockets are bound moments apart under the same sysctl,
        // so they normally agree; take the minimum in case a port-conflict retry
        // left them different.
        let advertised_receive_buffer_size =
            [&discovery_uc, &user_uc].into_iter().filter_map(UdpListener::recv_buffer_size).min();

        log::info!(
            "[UdpTransportPlugin] Created (domain={}, pid={}, discovery_port={}, user_port={})",
            domain_id,
            participant_id,
            discovery_unicast_port,
            user_unicast_port
        );

        Ok(Self {
            sender,
            domain_id,
            participant_id,
            working_ips,
            multicast_if_ip: egress_if,
            multicast_if_netmask,
            multicast_ttl: udp_config.multicast_ttl,
            multicast_enabled: udp_config.multicast_enabled,
            spdp_multicast_enabled,
            port_manager,
            discovery_multicast_listener: Mutex::new(discovery_mc),
            discovery_unicast_listener: Mutex::new(Some(discovery_uc)),
            user_unicast_listener: Mutex::new(Some(user_uc)),
            discovery_unicast_port,
            user_unicast_port,
            user_multicast_listeners: Mutex::new(HashMap::new()),
            joined_user_multicast_groups: Mutex::new(HashSet::new()),
            advertised_receive_buffer_size,
        })
    }

    /// Expand a single UDP port into per-NIC IPv4 locators using the
    /// plugin's `working_ips`.
    ///
    /// `INT2DDS_EXTERNAL_ADDRESS` (when set) replaces every NIC IP with a
    /// single advertised IP. Matches develop's `init_locators` behavior so
    /// the env override remains effective in UDP mode.
    fn udp_locators(&self, port: u32) -> Vec<Locator> {
        let mut locators = Vec::new();
        if let Some(ext_ip) = crate::common::env::get_external_address() {
            locators.push(Locator::from_ip_v4_addr_and_port(&ext_ip, port));
            return locators;
        }
        for ip_str in &self.working_ips {
            if let Ok(ip) = ip_str.parse::<Ipv4Addr>() {
                locators.push(Locator::from_ip_v4_addr_and_port(&ip, port));
            }
        }
        locators
    }
}

fn interface_netmask(interface_ip: Ipv4Addr) -> Option<Ipv4Addr> {
    if_addrs::get_if_addrs().ok()?.into_iter().find_map(|interface| match interface.addr {
        if_addrs::IfAddr::V4(v4) if v4.ip == interface_ip => Some(v4.netmask),
        _ => None,
    })
}

fn is_same_subnet(a: Ipv4Addr, b: Ipv4Addr, netmask: Ipv4Addr) -> bool {
    let mask = u32::from(netmask);
    u32::from(a) & mask == u32::from(b) & mask
}

impl TransportPlugin for UdpTransportPlugin {
    fn send(&self, data: &[u8], target: &SendTarget) -> io::Result<()> {
        match target {
            SendTarget::SPDPDiscovery { initial_peers } => {
                // UDP multicast unless turned off, plus fan-out to initial_peers.
                if self.spdp_multicast_enabled {
                    let _ = self.sender.send_multicast(self.domain_id, data);
                }
                for peer_addr in *initial_peers {
                    let _ = self.sender.send(peer_addr, data);
                }
                Ok(())
            }
            SendTarget::SEDPDiscovery(locator) | SendTarget::UserData(locator) => {
                // Encode the rejected locator's kind in the error message so
                // the RTPS layer can format "X locator found but no X sender
                // available" without needing to branch on the kind itself.
                if !locator.is_udp() {
                    return Err(io::Error::new(io::ErrorKind::Unsupported, locator.kind_name()));
                }
                let ip = locator.to_ip_v4_addr();
                let port = locator.port() as u16;
                let addr = SocketAddr::new(IpAddr::V4(ip), port);
                self.sender.send(&addr, data)?;
                Ok(())
            }
        }
    }

    fn accepts_vectored(&self, target: &SendTarget) -> bool {
        matches!(target, SendTarget::SEDPDiscovery(locator) | SendTarget::UserData(locator)
            if locator.is_udp())
    }

    fn send_vectored(&self, parts: &[io::IoSlice<'_>], target: &SendTarget) -> io::Result<()> {
        match target {
            SendTarget::SEDPDiscovery(locator) | SendTarget::UserData(locator)
                if locator.is_udp() =>
            {
                let addr =
                    SocketAddr::new(IpAddr::V4(locator.to_ip_v4_addr()), locator.port() as u16);
                self.sender.send_to_vectored(&addr, parts)?;
                Ok(())
            }
            // Everything else keeps the contiguous path and its own error reporting.
            _ => {
                let mut joined = Vec::with_capacity(parts.iter().map(|part| part.len()).sum());
                for part in parts {
                    joined.extend_from_slice(part);
                }
                self.send(&joined, target)
            }
        }
    }

    fn can_handle(&self, locator: &Locator) -> bool {
        locator.is_udp()
    }

    fn can_reach_group(&self, group: &Locator, reader_unicast_locators: &[Locator]) -> bool {
        if !self.multicast_enabled || !self.can_handle(group) {
            return false;
        }
        // TTL 1 keeps a group datagram on the link it leaves through; a higher TTL is taken as
        // the deployment routing multicast on purpose.
        if self.multicast_ttl > 1 {
            return true;
        }

        reader_unicast_locators
            .iter()
            .filter(|locator| locator.kind() == LOCATOR_KIND_UDP_V4)
            .map(Locator::to_ip_v4_addr)
            .any(|reader_ip| {
                reader_ip.is_loopback()
                    || self.multicast_if_netmask.is_some_and(|netmask| {
                        is_same_subnet(reader_ip, self.multicast_if_ip, netmask)
                    })
            })
    }

    fn advertised_metatraffic_unicast_locators(&self) -> Vec<Locator> {
        self.udp_locators(self.discovery_unicast_port as u32)
    }

    fn advertised_default_unicast_locators(&self) -> Vec<Locator> {
        self.udp_locators(self.user_unicast_port as u32)
    }

    fn advertised_default_multicast_locators(&self, groups: Vec<Ipv4Addr>) -> Vec<Locator> {
        if !self.multicast_enabled {
            return Vec::new();
        }
        let Ok(port) = self.port_manager.calculate_user_traffic_multicast_port(self.domain_id)
        else {
            return Vec::new();
        };
        let port = port as u32;
        groups.iter().map(|group| Locator::from_ip_v4_addr_and_port(group, port)).collect()
    }

    fn advertised_receive_buffer_size(&self) -> Option<usize> {
        self.advertised_receive_buffer_size
    }

    fn take_discovery_multicast_source(&self) -> Option<MessageSource> {
        let listener = self.discovery_multicast_listener.lock().expect("lock poisoned").take()?;
        Some(MessageSource::Udp { listener })
    }

    fn take_discovery_unicast_source(&self) -> Option<MessageSource> {
        let listener = self.discovery_unicast_listener.lock().expect("lock poisoned").take()?;
        Some(MessageSource::Udp { listener })
    }

    fn take_user_data_unicast_source(&self) -> Option<MessageSource> {
        let listener = self.user_unicast_listener.lock().expect("lock poisoned").take()?;
        Some(MessageSource::Udp { listener })
    }

    fn take_user_data_multicast_source(&self) -> Option<(Locator, MessageSource)> {
        let mut listeners = self.user_multicast_listeners.lock().expect("lock poisoned");
        let group = *listeners.keys().next()?;
        let listener = listeners.remove(&group)?;
        let port = listener.port() as u32;
        Some((Locator::from_ip_v4_addr_and_port(&group, port), MessageSource::Udp { listener }))
    }

    fn ensure_user_multicast_listener(&self, group: Ipv4Addr) -> io::Result<()> {
        if !self.multicast_enabled {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("{PROP_MULTICAST_ENABLED} is false"),
            ));
        }
        let mut joined = self.joined_user_multicast_groups.lock().expect("lock poisoned");
        if joined.contains(&group) {
            return Ok(());
        }

        // A group nobody can receive on is worse than a refused DataReader, so a
        // failed join on the sending interface is fatal here.
        let user_mc_port =
            self.port_manager.calculate_user_traffic_multicast_port(self.domain_id)?;
        let listener = UdpListener::new_user_multicast(
            user_mc_port,
            &group,
            &self.working_ips,
            self.multicast_if_ip,
        )?;

        self.user_multicast_listeners.lock().expect("lock poisoned").insert(group, listener);
        joined.insert(group);

        log::info!(
            "[UdpTransportPlugin] user data multicast group {group} listening on port {user_mc_port}"
        );
        Ok(())
    }

    fn release_user_multicast_listener(&self, group: Ipv4Addr) {
        let mut joined = self.joined_user_multicast_groups.lock().expect("lock poisoned");
        if !joined.remove(&group) {
            return;
        }

        // Only a group refused before its source was ever taken still has a
        // listener here; the rest live in their listening task.
        if let Ok(mut listeners) = self.user_multicast_listeners.lock() {
            if let Some(mut listener) = listeners.remove(&group) {
                listener.close();
            }
        }

        log::info!("[UdpTransportPlugin] user data multicast group {group} released");
    }

    fn port(&self) -> u16 {
        self.sender.port()
    }

    fn participant_id(&self) -> u32 {
        self.participant_id
    }

    fn close(&self) {
        self.sender.force_close();

        if let Ok(mut guard) = self.discovery_multicast_listener.lock() {
            if let Some(mut listener) = guard.take() {
                listener.close();
            }
        }
        if let Ok(mut guard) = self.discovery_unicast_listener.lock() {
            if let Some(mut listener) = guard.take() {
                listener.close();
            }
        }
        if let Ok(mut guard) = self.user_multicast_listeners.lock() {
            for (_, mut listener) in guard.drain() {
                listener.close();
            }
        }
        if let Ok(mut guard) = self.user_unicast_listener.lock() {
            if let Some(mut listener) = guard.take() {
                listener.close();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dcps::infrastructure::qos_policy::PropertyQosPolicy;
    use crate::rtps::transport::socket::Socket;
    use crate::rtps::transport::transport_config::TransportConfig;
    use crate::test_utils::unique_domain_id;

    const DOMAIN: u32 = 229;

    fn config(spdp_multicast_enabled: bool) -> UdpConfig {
        let mut config = UdpConfig::from_property(&PropertyQosPolicy::default(), DOMAIN);
        config.spdp_multicast_enabled = spdp_multicast_enabled;
        config
    }

    fn create(config: UdpConfig) -> io::Result<UdpTransportPlugin> {
        UdpTransportPlugin::new(
            DOMAIN,
            0,
            "0.0.0.0".into(),
            "0.0.0.0".into(),
            vec!["127.0.0.1".into()],
            config,
        )
    }

    fn plugin(spdp_multicast_enabled: bool) -> UdpTransportPlugin {
        create(config(spdp_multicast_enabled)).expect("udp plugin")
    }

    fn plugin_on_host_interfaces(domain_id: u32) -> UdpTransportPlugin {
        let socket = Socket::new(domain_id);
        UdpTransportPlugin::new(
            domain_id,
            socket.participant_id(),
            socket.get_sender_bind_addr(),
            socket.get_sender_multicast_if_addr(None),
            socket.working_ips(),
            UdpConfig::from_property(&PropertyQosPolicy::default(), domain_id),
        )
        .unwrap()
    }

    fn receiver() -> (std::net::UdpSocket, Locator) {
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").expect("bind receiver");
        socket.set_read_timeout(Some(std::time::Duration::from_secs(2))).unwrap();
        let port = socket.local_addr().unwrap().port() as u32;
        (socket, Locator::from_ip_v4_addr_and_port(&Ipv4Addr::LOCALHOST, port))
    }

    /// A DATA_FRAG of the measured size, sent in three parts, must arrive as one datagram holding
    /// exactly the concatenation.
    #[test]
    fn udp_vectored_send_arrives_as_one_identical_datagram() {
        let plugin = plugin(false);
        let (socket, locator) = receiver();
        let head: Vec<u8> = (0..84u8).collect();
        let payload: Vec<u8> = (0..65_000u32).map(|i| (i % 253) as u8).collect();
        let tail = vec![0u8, 0, 0, 9, 9, 9, 9];
        let parts = [
            std::io::IoSlice::new(&head),
            std::io::IoSlice::new(&payload),
            std::io::IoSlice::new(&tail),
        ];

        plugin.send_vectored(&parts, &SendTarget::UserData(&locator)).expect("vectored send");

        let mut received = vec![0u8; 70_000];
        let (len, _) = socket.recv_from(&mut received).expect("datagram");
        let expected: Vec<u8> = [head.as_slice(), &payload, &tail].concat();
        assert_eq!(len, expected.len());
        assert_eq!(&received[..len], expected.as_slice());
        plugin.close();
    }

    /// Past the UDP datagram limit the send must fail, not arrive truncated.
    #[test]
    fn an_oversized_vectored_send_is_an_error() {
        let plugin = plugin(false);
        let (_socket, locator) = receiver();
        let big = vec![1u8; 40_000];
        let parts = [std::io::IoSlice::new(&big), std::io::IoSlice::new(&big)];
        assert!(plugin.send_vectored(&parts, &SendTarget::UserData(&locator)).is_err());
        plugin.close();
    }

    #[test]
    fn udp_accepts_vectored_only_for_udp_user_and_sedp_targets() {
        let plugin = plugin(false);
        let udp = Locator::from_ip_v4_addr_and_port(&Ipv4Addr::LOCALHOST, 7411);
        let tcp = Locator::from_tcp_v4(Ipv4Addr::LOCALHOST, 7411);
        let shm = Locator::from_shm(&Ipv4Addr::LOCALHOST, 7411);
        assert!(plugin.accepts_vectored(&SendTarget::UserData(&udp)));
        assert!(plugin.accepts_vectored(&SendTarget::SEDPDiscovery(&udp)));
        assert!(!plugin.accepts_vectored(&SendTarget::UserData(&tcp)));
        assert!(!plugin.accepts_vectored(&SendTarget::UserData(&shm)));
        assert!(!plugin.accepts_vectored(&SendTarget::SPDPDiscovery { initial_peers: &[] }));
        plugin.close();
    }

    #[test]
    fn discovery_multicast_listener_exists_by_default() {
        let plugin = plugin(true);
        assert!(plugin.take_discovery_multicast_source().is_some());
        plugin.close();
    }

    #[test]
    fn disabling_multicast_skips_the_discovery_multicast_listener() {
        let plugin = plugin(false);
        assert!(plugin.take_discovery_multicast_source().is_none());
        assert!(plugin.take_discovery_unicast_source().is_some());
        plugin.close();
    }

    #[test]
    fn multicast_ports_are_not_computed_when_multicast_is_off() {
        let mut off = config(false);
        off.port_manager.discovery_multicast_offset = 70_000;
        off.port_manager.user_multicast_offset = 70_000;
        create(off).expect("multicast ports are unused when multicast is off").close();

        let mut on = off;
        on.spdp_multicast_enabled = true;
        assert!(create(on).is_err());
    }

    #[test]
    fn each_group_gets_its_own_labelled_listener() {
        let domain_id = unique_domain_id() as u32;
        let plugin = plugin_on_host_interfaces(domain_id);
        let port =
            plugin.port_manager.calculate_user_traffic_multicast_port(domain_id).unwrap() as u32;
        let first = Ipv4Addr::new(239, 255, 13, 1);
        let second = Ipv4Addr::new(239, 255, 13, 2);

        plugin.ensure_user_multicast_listener(first).unwrap();
        plugin.ensure_user_multicast_listener(second).unwrap();

        let mut handed_out: Vec<Locator> = Vec::new();
        while let Some((locator, _source)) = plugin.take_user_data_multicast_source() {
            handed_out.push(locator);
        }
        handed_out.sort_by_key(|locator| locator.to_ip_v4_addr().octets());

        assert_eq!(
            handed_out,
            vec![
                Locator::from_ip_v4_addr_and_port(&first, port),
                Locator::from_ip_v4_addr_and_port(&second, port),
            ],
            "Every group must come back as its own source, labelled with the group it receives"
        );

        plugin.close();
    }

    #[test]
    fn readers_sharing_a_group_share_one_listener() {
        let domain_id = unique_domain_id() as u32;
        let plugin = plugin_on_host_interfaces(domain_id);
        let group = Ipv4Addr::new(239, 255, 13, 3);

        plugin.ensure_user_multicast_listener(group).unwrap();
        assert!(plugin.take_user_data_multicast_source().is_some());

        // Two sockets on one group would each read the same datagram, so a
        // second reader on a group already served must open nothing.
        plugin.ensure_user_multicast_listener(group).unwrap();
        assert!(
            plugin.take_user_data_multicast_source().is_none(),
            "A group that is already listened to must not open a second socket"
        );

        plugin.close();
    }

    #[test]
    fn a_group_that_cannot_be_joined_is_refused() {
        let domain_id = unique_domain_id() as u32;
        let plugin = plugin_on_host_interfaces(domain_id);
        let not_a_group = Ipv4Addr::new(10, 0, 0, 1);

        assert!(plugin.ensure_user_multicast_listener(not_a_group).is_err());
        assert!(
            plugin.take_user_data_multicast_source().is_none(),
            "A refused group must leave no listener behind"
        );

        plugin.close();
    }

    fn plugin_on_host_interfaces_with_ttl(domain_id: u32, multicast_ttl: u8) -> UdpTransportPlugin {
        let socket = Socket::new(domain_id);
        let mut config = UdpConfig::from_property(&PropertyQosPolicy::default(), domain_id);
        config.multicast_ttl = multicast_ttl;
        UdpTransportPlugin::new(
            domain_id,
            socket.participant_id(),
            socket.get_sender_bind_addr(),
            socket.get_sender_multicast_if_addr(None),
            socket.working_ips(),
            config,
        )
        .unwrap()
    }

    fn test_group() -> Locator {
        Locator::from_ip_v4_addr_and_port(&Ipv4Addr::new(239, 255, 13, 9), 7401)
    }

    fn reader_at(ips: &[Ipv4Addr]) -> Vec<Locator> {
        ips.iter().map(|ip| Locator::from_ip_v4_addr_and_port(ip, 7411)).collect()
    }

    // TEST-NET-3 (RFC 5737) is never assigned to a host, so it is off every local subnet.
    const OFF_SUBNET_READER: Ipv4Addr = Ipv4Addr::new(203, 0, 113, 7);

    #[test]
    fn a_reader_off_the_sending_subnet_is_not_reached_over_the_group() {
        let plugin = plugin_on_host_interfaces_with_ttl(unique_domain_id() as u32, 1);

        assert!(
            !plugin.can_reach_group(&test_group(), &reader_at(&[OFF_SUBNET_READER])),
            "With TTL 1 a group datagram stays on the sending link, so a reader off that \
             subnet must be served over unicast"
        );

        plugin.close();
    }

    #[test]
    fn a_reader_with_an_address_on_the_sending_subnet_is_reached_over_the_group() {
        let plugin = plugin_on_host_interfaces_with_ttl(unique_domain_id() as u32, 1);
        let sending_interface = plugin.multicast_if_ip;

        assert!(
            plugin.can_reach_group(
                &test_group(),
                &reader_at(&[OFF_SUBNET_READER, sending_interface])
            ),
            "One address on the sending subnet is enough for the group to reach the reader"
        );

        plugin.close();
    }

    #[test]
    fn a_reader_on_this_host_is_reached_over_the_group() {
        let plugin = plugin_on_host_interfaces_with_ttl(unique_domain_id() as u32, 1);

        assert!(
            plugin.can_reach_group(&test_group(), &reader_at(&[Ipv4Addr::LOCALHOST])),
            "A group datagram loops back to readers on the sending host"
        );

        plugin.close();
    }

    #[test]
    fn a_routable_ttl_reaches_a_reader_off_the_sending_subnet() {
        let plugin = plugin_on_host_interfaces_with_ttl(unique_domain_id() as u32, 2);

        assert!(
            plugin.can_reach_group(&test_group(), &reader_at(&[OFF_SUBNET_READER])),
            "A TTL above 1 means the deployment routes multicast, so the subnet is not checked"
        );

        plugin.close();
    }

    fn plugin_with_multicast_off(domain_id: u32) -> UdpTransportPlugin {
        let socket = Socket::new(domain_id);
        let mut property = PropertyQosPolicy::default();
        property.add_property(PROP_MULTICAST_ENABLED, "false", false);
        UdpTransportPlugin::new(
            domain_id,
            socket.participant_id(),
            socket.get_sender_bind_addr(),
            socket.get_sender_multicast_if_addr(None),
            socket.working_ips(),
            UdpConfig::from_property(&property, domain_id),
        )
        .unwrap()
    }

    #[test]
    fn multicast_off_serves_even_a_same_host_reader_over_unicast() {
        let plugin = plugin_with_multicast_off(unique_domain_id() as u32);

        assert!(
            !plugin.can_reach_group(&test_group(), &reader_at(&[Ipv4Addr::LOCALHOST])),
            "With multicast off no user data may be sent to a group"
        );

        plugin.close();
    }

    #[test]
    fn multicast_off_refuses_to_join_a_user_group() {
        let plugin = plugin_with_multicast_off(unique_domain_id() as u32);

        let joined = plugin.ensure_user_multicast_listener(Ipv4Addr::new(239, 255, 13, 10));
        assert_eq!(
            joined.map_err(|e| e.kind()),
            Err(io::ErrorKind::Unsupported),
            "Unsupported is what leaves the reader on unicast instead of failing its creation"
        );
        assert!(
            plugin.take_user_data_multicast_source().is_none(),
            "With multicast off no group socket may be opened"
        );

        plugin.close();
    }

    #[test]
    fn multicast_off_advertises_no_group() {
        let plugin = plugin_with_multicast_off(unique_domain_id() as u32);

        assert!(
            plugin
                .advertised_default_multicast_locators(vec![Ipv4Addr::new(239, 255, 13, 11)])
                .is_empty(),
            "A group advertised without a socket joined to it would draw traffic nobody reads"
        );

        plugin.close();
    }
}
