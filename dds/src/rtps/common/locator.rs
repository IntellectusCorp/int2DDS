//! Network locator types for RTPS endpoint addressing.
//!
//! This module defines `Locator` for identifying network endpoints in RTPS communication.
//! Supports UDP and TCP transports with IPv4/IPv6 addressing, and shared memory. Locators specify both the
//! transport type and network address for sending and receiving RTPS messages.
use crate::{dcps::topic::type_support::DdsType, rtps::common::guid::GuidPrefix};

use std::{
    collections::HashSet,
    fmt::Debug,
    net::{IpAddr, SocketAddr},
    sync::OnceLock,
};

use network_interface::Addr;
use speedy::{Endianness, Readable, Writable};
use std::net::Ipv4Addr;

pub const MULTICAST_IP: Ipv4Addr = Ipv4Addr::new(239, 255, 0, 1);

pub const LOCATOR_KIND_INVALID: i32 = -1;
pub const LOCATOR_KIND_RESERVED: i32 = 0;
pub const LOCATOR_KIND_UDP_V4: i32 = 1; // LOCATOR_KIND_UDPv4
pub const LOCATOR_KIND_UDP_V6: i32 = 2; // LOCATOR_KIND_UDPv6
pub const LOCATOR_KIND_TCP_V4: i32 = 4; // LOCATOR_KIND_TCPv4 (RTPS standard)
pub const LOCATOR_KIND_TCP_V6: i32 = 8; // LOCATOR_KIND_TCPv6 (RTPS standard)
pub const LOCATOR_KIND_SHM: i32 = 16; // LOCATOR_KIND_SHM (Shared Memory)
pub const LOCATOR_KIND_QUIC_V4: i32 = 32; // vendor-specific QUIC over IPv4
pub const LOCATOR_KIND_QUIC_V4_REPLY: i32 = -32; // core-internal, never on the wire: answered over the peer's own connection
pub const LOCATOR_KIND_QUIC_V4_ROUTED: i32 = -33; // core-internal, never on the wire: sent where the engine routes its owner
pub const LOCATOR_KIND_TCP_V4_REPLY: i32 = -4; // core-internal, never on the wire: answered over the connection the peer opened
pub const LOCATOR_PORT_INVALID: u32 = 0;

pub const LOCATOR_ADDRESS_INVALID: [u8; 16] = [0; 16];
pub const LOCATOR_INVALID: Locator = Locator {
    kind: LOCATOR_KIND_INVALID,
    port: LOCATOR_PORT_INVALID,
    address: LOCATOR_ADDRESS_INVALID,
};

#[derive(DdsType, Eq, Hash)]
#[dds_type(crate_path = "crate", no_default)]
pub struct Locator {
    kind: i32, // -1: invalid, 1: UDPv4, 2: UDPv6
    port: u32,
    pub(crate) address: [u8; 16], // IPv4 uses upper 12 bytes as 0
}
impl Locator {
    pub fn new(kind: i32, port: u32, address: [u8; 16]) -> Self {
        Self { kind, port, address }
    }
    // By 9.3.2.4 Locator_t
    pub fn from_ip<I: Into<std::net::IpAddr>>(ip_addr: I, port: u32) -> Self {
        let ip_addr = ip_addr.into();

        match ip_addr {
            std::net::IpAddr::V4(ipv4) => {
                let mut address = [0u8; 16];
                address[12..16].copy_from_slice(&ipv4.octets());
                Self::new(LOCATOR_KIND_UDP_V4, port, address)
            }
            std::net::IpAddr::V6(ipv6) => Self::new(LOCATOR_KIND_UDP_V6, port, ipv6.octets()),
        }
    }
    pub fn to_ip_v4_addr(&self) -> std::net::Ipv4Addr {
        std::net::Ipv4Addr::new(
            self.address[12],
            self.address[13],
            self.address[14],
            self.address[15],
        )
    }

    pub fn to_ip_v4_addr_string(&self) -> String {
        let ip_addr = self.to_ip_v4_addr();

        ip_addr.to_string()
    }

    pub fn from_ip_v4_addr_and_port(ip_addr: &Ipv4Addr, port: u32) -> Self {
        Self {
            kind: LOCATOR_KIND_UDP_V4,
            port,
            address: [
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                ip_addr.octets()[0],
                ip_addr.octets()[1],
                ip_addr.octets()[2],
                ip_addr.octets()[3],
            ],
        }
    }

    /// Create a SHM locator from IP address and port
    /// Uses LOCATOR_KIND_SHM to indicate shared memory transport
    pub fn from_shm(ip_addr: &Ipv4Addr, port: u32) -> Self {
        Self {
            kind: LOCATOR_KIND_SHM,
            port,
            address: [
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                ip_addr.octets()[0],
                ip_addr.octets()[1],
                ip_addr.octets()[2],
                ip_addr.octets()[3],
            ],
        }
    }

    pub fn from_ip_and_port(ip_addr: &Addr, port: u32) -> Self {
        match ip_addr.ip() {
            IpAddr::V4(a) => Self {
                kind: LOCATOR_KIND_UDP_V4,
                port,
                address: [
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    a.octets()[0],
                    a.octets()[1],
                    a.octets()[2],
                    a.octets()[3],
                ],
            },
            IpAddr::V6(a) => Self { kind: LOCATOR_KIND_UDP_V6, port, address: a.octets() },
        }
    }

    pub fn kind(&self) -> i32 {
        self.kind
    }

    pub fn port(&self) -> u32 {
        self.port
    }

    /// Create a TCP locator from IPv4 address and port
    ///
    /// # Arguments
    /// * `ip_addr` - IPv4 address
    /// * `port` - Port number
    ///
    /// # Returns
    /// A new Locator with TCP_V4 kind
    ///
    /// # Example
    /// ```ignore
    /// let locator = Locator::from_tcp_v4(Ipv4Addr::new(192, 168, 1, 100), 7400);
    /// assert!(locator.is_tcp());
    /// ```
    pub fn from_tcp_v4(ip_addr: Ipv4Addr, port: u32) -> Self {
        let mut address = [0u8; 16];
        address[12..16].copy_from_slice(&ip_addr.octets());
        Self::new(LOCATOR_KIND_TCP_V4, port, address)
    }

    /// Create a TCP locator for a peer without a listener, answered over the
    /// connection it opened from `ip_addr:port`.
    pub fn from_tcp_v4_reply(owner: GuidPrefix, ip_addr: Ipv4Addr, port: u32) -> Self {
        let mut address = [0u8; 16];
        address[0..12].copy_from_slice(&owner);
        address[12..16].copy_from_slice(&ip_addr.octets());
        Self::new(LOCATOR_KIND_TCP_V4_REPLY, port, address)
    }

    /// Create a QUIC locator from IPv4 address and the UDP port its endpoint
    /// answers on.
    pub fn from_quic_v4(ip_addr: Ipv4Addr, port: u32) -> Self {
        let mut address = [0u8; 16];
        address[12..16].copy_from_slice(&ip_addr.octets());
        Self::new(LOCATOR_KIND_QUIC_V4, port, address)
    }

    /// Create a QUIC locator for a peer without a listener
    pub fn from_quic_v4_reply(owner: GuidPrefix, ip_addr: Ipv4Addr, port: u32) -> Self {
        let mut address = [0u8; 16];
        address[0..12].copy_from_slice(&owner);
        address[12..16].copy_from_slice(&ip_addr.octets());
        Self::new(LOCATOR_KIND_QUIC_V4_REPLY, port, address)
    }

    /// Create a QUIC locator of a Bridge-introduced peer: `owner` in the first
    /// 12 address bytes and the announced address after them, so the engine can
    /// route it while `to_ip_v4_addr` and `port` still read what was announced.
    pub fn from_quic_v4_routed(owner: GuidPrefix, ip_addr: Ipv4Addr, port: u32) -> Self {
        let mut address = [0u8; 16];
        address[0..12].copy_from_slice(&owner);
        address[12..16].copy_from_slice(&ip_addr.octets());
        Self::new(LOCATOR_KIND_QUIC_V4_ROUTED, port, address)
    }

    /// Create a TCP locator from IPv6 address and port
    ///
    /// # Arguments
    /// * `ip_addr` - IPv6 address
    /// * `port` - Port number
    ///
    /// # Returns
    /// A new Locator with TCP_V6 kind
    pub fn from_tcp_v6(ip_addr: std::net::Ipv6Addr, port: u32) -> Self {
        Self::new(LOCATOR_KIND_TCP_V6, port, ip_addr.octets())
    }

    /// Check if this locator is a TCP locator
    ///
    /// # Returns
    /// `true` if kind is TCP_V4, TCP_V4_REPLY or TCP_V6, `false` otherwise
    ///
    /// # Example
    /// ```ignore
    /// let tcp_locator = Locator::from_tcp_v4(Ipv4Addr::new(127, 0, 0, 1), 7400);
    /// assert!(tcp_locator.is_tcp());
    ///
    /// let udp_locator = Locator::from_ip_v4_addr_and_port(&Ipv4Addr::new(127, 0, 0, 1), 7400);
    /// assert!(!udp_locator.is_tcp());
    /// ```
    pub fn is_tcp(&self) -> bool {
        matches!(self.kind, LOCATOR_KIND_TCP_V4 | LOCATOR_KIND_TCP_V4_REPLY | LOCATOR_KIND_TCP_V6)
    }

    /// Whether this TCP locator is answered over the peer's connection rather than dialed.
    pub fn is_tcp_reply(&self) -> bool {
        self.kind == LOCATOR_KIND_TCP_V4_REPLY
    }

    /// Check if this locator is a UDP locator
    ///
    /// # Returns
    /// `true` if kind is UDP_V4 or UDP_V6, `false` otherwise
    ///
    /// # Example
    /// ```ignore
    /// let udp_locator = Locator::from_ip_v4_addr_and_port(&Ipv4Addr::new(127, 0, 0, 1), 7400);
    /// assert!(udp_locator.is_udp());
    ///
    /// let tcp_locator = Locator::from_tcp_v4(Ipv4Addr::new(127, 0, 0, 1), 7400);
    /// assert!(!tcp_locator.is_udp());
    /// ```
    pub fn is_udp(&self) -> bool {
        self.kind == LOCATOR_KIND_UDP_V4 || self.kind == LOCATOR_KIND_UDP_V6
    }

    /// Check if this locator is a Shared Memory locator
    ///
    /// # Returns
    /// `true` if kind is SHM, `false` otherwise
    pub fn is_shm(&self) -> bool {
        self.kind == LOCATOR_KIND_SHM
    }

    /// Check if this locator is a QUIC locator
    ///
    /// # Returns
    /// `true` if kind is QUIC_V4, QUIC_V4_REPLY or QUIC_V4_ROUTED, `false` otherwise
    pub fn is_quic(&self) -> bool {
        matches!(
            self.kind,
            LOCATOR_KIND_QUIC_V4 | LOCATOR_KIND_QUIC_V4_REPLY | LOCATOR_KIND_QUIC_V4_ROUTED
        )
    }

    /// Whether this QUIC locator is answered over the peer's connection rather than dialed.
    pub fn is_quic_reply(&self) -> bool {
        self.kind == LOCATOR_KIND_QUIC_V4_REPLY
    }

    /// Whether this QUIC locator is sent where the engine routes its owner.
    pub fn is_quic_routed(&self) -> bool {
        self.kind == LOCATOR_KIND_QUIC_V4_ROUTED
    }

    /// The participant a reply locator answers, so a reconnected peer is answered
    /// where it was heard last; `None` for any other kind.
    pub fn reply_owner(&self) -> Option<GuidPrefix> {
        (self.is_quic_reply() || self.is_tcp_reply())
            .then(|| self.address[..12].try_into().expect("12 bytes"))
    }

    /// The participant a routed locator belongs to; `None` for any other kind.
    pub fn routed_owner(&self) -> Option<GuidPrefix> {
        self.is_quic_routed().then(|| self.address[..12].try_into().expect("12 bytes"))
    }

    /// Whether this locator names a transport address at all, as opposed to
    /// the invalid and reserved kinds that carry no route.
    pub fn is_routable_kind(&self) -> bool {
        self.is_udp() || self.is_tcp() || self.is_shm() || self.is_quic()
    }

    /// Short human-readable name of this locator's kind (e.g. "UDP", "TCP",
    /// "SHM", "UNKNOWN"). Used by transport plugins when reporting an
    /// "unsupported locator kind" error so RTPS-layer logs can format the
    /// rejected kind dynamically without per-kind branching.
    pub fn kind_name(&self) -> &'static str {
        if self.is_shm() {
            "SHM"
        } else if self.is_tcp_reply() {
            "TCP-REPLY"
        } else if self.is_tcp() {
            "TCP"
        } else if self.is_quic_reply() {
            "QUIC-REPLY"
        } else if self.is_quic_routed() {
            "QUIC-ROUTED"
        } else if self.is_quic() {
            "QUIC"
        } else if self.is_udp() {
            "UDP"
        } else {
            "UNKNOWN"
        }
    }

    /// Check if this locator is valid (not INVALID or RESERVED)
    ///
    /// # Returns
    /// `true` if the locator has a valid kind, `false` otherwise
    pub fn is_valid(&self) -> bool {
        self.kind != LOCATOR_KIND_INVALID && self.kind != LOCATOR_KIND_RESERVED
    }

    // A port a datagram or stream transport can bind: not LOCATOR_PORT_INVALID and within 16 bits
    pub fn is_port_valid(&self) -> bool {
        self.port != LOCATOR_PORT_INVALID && self.port <= u32::from(u16::MAX)
    }
}

// Locator kind of a UDP transport at this address
pub fn udp_locator_kind(ip_addr: &IpAddr) -> i32 {
    match ip_addr {
        IpAddr::V4(_) => LOCATOR_KIND_UDP_V4,
        IpAddr::V6(_) => LOCATOR_KIND_UDP_V6,
    }
}

// Locator kind of a TCP transport at this address
pub fn tcp_locator_kind(ip_addr: &IpAddr) -> i32 {
    match ip_addr {
        IpAddr::V4(_) => LOCATOR_KIND_TCP_V4,
        IpAddr::V6(_) => LOCATOR_KIND_TCP_V6,
    }
}

fn interface_addresses() -> HashSet<IpAddr> {
    if_addrs::get_if_addrs()
        .map(|interfaces| interfaces.iter().map(|interface| interface.ip()).collect())
        .unwrap_or_default()
}

/// Every address this host answers on, fixed at the first time.
fn host_addresses() -> &'static HashSet<IpAddr> {
    static HOST_ADDRESSES: OnceLock<HashSet<IpAddr>> = OnceLock::new();
    HOST_ADDRESSES.get_or_init(interface_addresses)
}

/// Whether the peer that sent `from_addr` runs on this host. Every address of
/// the host counts, not just the ones this participant sends through: the
/// interface chosen for egress says nothing about where a peer runs.
pub(crate) fn is_same_host(from_addr: std::net::SocketAddr) -> bool {
    let sender_ip = from_addr.ip();
    sender_ip.is_loopback() || host_addresses().contains(&sender_ip)
}

/// Every locator whose address this host owns, rewritten to one destination and
/// the duplicates that collapses into removed: `ipv4_destination` for IPv4 and
/// the IPv6 loopback otherwise. Such an address never reached the peer anyway,
/// so the rest are left as announced and stay reachable.
pub(crate) fn same_host_locators(locators: &[Locator], ipv4_destination: Ipv4Addr) -> Vec<Locator> {
    let host_addresses = host_addresses();

    let mut redirected: Vec<Locator> = Vec::with_capacity(locators.len());

    for locator in locators {
        let announced = match locator.kind {
            LOCATOR_KIND_UDP_V4 | LOCATOR_KIND_TCP_V4 | LOCATOR_KIND_QUIC_V4 => {
                Some(IpAddr::V4(locator.to_ip_v4_addr()))
            }
            LOCATOR_KIND_UDP_V6 | LOCATOR_KIND_TCP_V6 => {
                Some(IpAddr::V6(std::net::Ipv6Addr::from(locator.address)))
            }
            _ => None,
        };
        let owned_by_this_host = announced
            .is_some_and(|address| address.is_loopback() || host_addresses.contains(&address));

        let resolved = match locator.kind {
            LOCATOR_KIND_UDP_V4 if owned_by_this_host => {
                Locator::from_ip_v4_addr_and_port(&ipv4_destination, locator.port)
            }
            LOCATOR_KIND_TCP_V4 if owned_by_this_host => {
                Locator::from_tcp_v4(ipv4_destination, locator.port)
            }
            LOCATOR_KIND_QUIC_V4 if owned_by_this_host => {
                Locator::from_quic_v4(Ipv4Addr::LOCALHOST, locator.port)
            }
            LOCATOR_KIND_UDP_V6 if owned_by_this_host => {
                Locator::from_ip(std::net::Ipv6Addr::LOCALHOST, locator.port)
            }
            LOCATOR_KIND_TCP_V6 if owned_by_this_host => {
                Locator::from_tcp_v6(std::net::Ipv6Addr::LOCALHOST, locator.port)
            }
            _ => locator.clone(),
        };
        if !redirected.contains(&resolved) {
            redirected.push(resolved);
        }
    }

    redirected
}

/// A peer heard over QUIC that announces no QUIC locator runs no listener, so a
/// reply locator to the address its connection came from is appended. A list
/// with a QUIC locator is the peer's word that it listens there, and is kept.
pub(crate) fn observed_quic_locators(
    owner: GuidPrefix,
    locators: &[Locator],
    source: SocketAddr,
) -> Vec<Locator> {
    let SocketAddr::V4(source) = source else {
        return locators.to_vec();
    };
    if locators.iter().any(Locator::is_quic) {
        return locators.to_vec();
    }

    let mut redirected = locators.to_vec();
    redirected.push(Locator::from_quic_v4_reply(owner, *source.ip(), u32::from(source.port())));
    redirected
}

/// A peer heard over TCP that announces no TCP locator runs no listener, so a
/// reply locator to the address its connection came from is appended. A list
/// with a TCP locator is the peer's word that it listens there, and is kept.
pub(crate) fn observed_tcp_locators(
    owner: GuidPrefix,
    locators: &[Locator],
    source: SocketAddr,
) -> Vec<Locator> {
    let SocketAddr::V4(source) = source else {
        return locators.to_vec();
    };
    if locators.iter().any(Locator::is_tcp) {
        return locators.to_vec();
    }

    let mut redirected = locators.to_vec();
    redirected.push(Locator::from_tcp_v4_reply(owner, *source.ip(), u32::from(source.port())));
    redirected
}

/// Tag the QUIC locators of a Bridge-introduced peer with their owner. Those
/// that `route` sends to an address already reached are dropped, since they
/// would only send twice; other kinds stay where they were.
pub(crate) fn routed_quic_locators(
    owner: GuidPrefix,
    locators: &[Locator],
    route: impl Fn(SocketAddr) -> Option<SocketAddr>,
) -> Vec<Locator> {
    let mut routed_locators = Vec::new();
    let mut seen: Vec<SocketAddr> = Vec::new();

    for locator in locators {
        let quic_routed = if locator.kind() == LOCATOR_KIND_QUIC_V4 {
            Locator::from_quic_v4_routed(owner, locator.to_ip_v4_addr(), locator.port())
        } else if locator.is_quic_routed() {
            locator.clone()
        } else {
            routed_locators.push(locator.clone());
            continue;
        };

        let announced = SocketAddr::from((quic_routed.to_ip_v4_addr(), quic_routed.port() as u16));
        match route(announced) {
            Some(addr) if seen.contains(&addr) => {}
            Some(addr) => {
                seen.push(addr);
                routed_locators.push(quic_routed);
            }
            None => routed_locators.push(quic_routed),
        }
    }
    routed_locators
}

impl std::fmt::Display for Locator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}:{}", self.kind_name(), self.to_ip_v4_addr_string(), self.port)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Readable, Writable)]
pub struct LocatorUDPv4 {
    address: u32,
    port: u32,
}

impl LocatorUDPv4 {
    pub fn new(address: u32, port: u32) -> Self {
        Self { address, port }
    }

    pub fn to_locator(&self, endianness: Endianness) -> Locator {
        let mut address = [0u8; 16];

        match endianness {
            Endianness::BigEndian => {
                // Store the IPv4 address in big-endian (network byte order)
                address[12..16].copy_from_slice(&self.address.to_be_bytes());
            }
            Endianness::LittleEndian => {
                // Store the IPv4 address in little-endian order
                address[12..16].copy_from_slice(&self.address.to_le_bytes());
            }
        }

        Locator { kind: LOCATOR_KIND_UDP_V4, port: self.port, address }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;

    #[test]
    fn quic_round_trips_port_and_ip() {
        let ip = Ipv4Addr::new(192, 168, 1, 100);
        let loc = Locator::from_quic_v4(ip, 7410);
        assert_eq!(loc.kind(), LOCATOR_KIND_QUIC_V4);
        assert_eq!(loc.port(), 7410);
        assert_eq!(loc.to_ip_v4_addr(), ip);
    }

    #[test]
    fn routable_kinds_are_the_transport_ones_only() {
        let ip = Ipv4Addr::new(10, 0, 0, 1);
        for routable in [
            Locator::from_ip_v4_addr_and_port(&ip, 7400),
            Locator::from_tcp_v4(ip, 7400),
            Locator::from_shm(&ip, 7400),
            Locator::from_quic_v4(ip, 7400),
        ] {
            assert!(routable.is_routable_kind(), "{routable:?}");
        }

        assert!(!Locator::new(LOCATOR_KIND_INVALID, 0, [0; 16]).is_routable_kind());
        assert!(!Locator::new(LOCATOR_KIND_RESERVED, 0, [0; 16]).is_routable_kind());
    }

    #[test]
    fn is_quic_distinguishes_kinds() {
        let quic = Locator::from_quic_v4(Ipv4Addr::new(127, 0, 0, 1), 7400);
        let tcp = Locator::from_tcp_v4(Ipv4Addr::new(127, 0, 0, 1), 7400);
        let udp = Locator::from_ip_v4_addr_and_port(&Ipv4Addr::new(127, 0, 0, 1), 7400);
        assert!(quic.is_quic());
        assert!(!tcp.is_quic());
        assert!(!udp.is_quic());
    }

    #[test]
    fn kind_name_reports_quic() {
        let loc = Locator::from_quic_v4(Ipv4Addr::new(10, 0, 0, 1), 7410);
        assert_eq!(loc.kind_name(), "QUIC");
    }

    #[test]
    fn port_is_valid_only_inside_the_16_bit_range_and_not_zero() {
        let locator_with_port =
            |port: u32| Locator::new(LOCATOR_KIND_UDP_V4, port, LOCATOR_ADDRESS_INVALID);

        assert!(!locator_with_port(LOCATOR_PORT_INVALID).is_port_valid());
        assert!(locator_with_port(1).is_port_valid());
        assert!(locator_with_port(7400).is_port_valid());
        assert!(locator_with_port(65535).is_port_valid());
        assert!(!locator_with_port(65536).is_port_valid());
    }

    #[test]
    fn locator_kind_follows_the_transport_and_the_ip_version() {
        let v4: IpAddr = "127.0.0.1".parse().unwrap();
        let v6: IpAddr = "::1".parse().unwrap();

        assert_eq!(udp_locator_kind(&v4), LOCATOR_KIND_UDP_V4);
        assert_eq!(udp_locator_kind(&v6), LOCATOR_KIND_UDP_V6);
        assert_eq!(tcp_locator_kind(&v4), LOCATOR_KIND_TCP_V4);
        assert_eq!(tcp_locator_kind(&v6), LOCATOR_KIND_TCP_V6);
    }

    /// Reserved for documentation by RFC 5737 and therefore never assigned to
    /// an interface, which is what makes it a peer address this host cannot own.
    const OFF_HOST_ADDRESS: Ipv4Addr = Ipv4Addr::new(203, 0, 113, 1);

    fn interface_address_of_this_host() -> Option<Ipv4Addr> {
        if_addrs::get_if_addrs().ok()?.into_iter().find_map(|interface| match interface.ip() {
            IpAddr::V4(address) if !address.is_loopback() => Some(address),
            _ => None,
        })
    }

    #[test]
    fn a_peer_reaching_us_from_any_address_of_this_host_is_co_located() {
        assert!(is_same_host(SocketAddr::from((Ipv4Addr::LOCALHOST, 7410))));

        // The address a peer sends from need not be the one this participant
        // sends through, so every interface of the host has to count.
        let Some(address) = interface_address_of_this_host() else {
            return;
        };
        assert!(is_same_host(SocketAddr::from((address, 7410))));
    }

    #[test]
    fn a_peer_reaching_us_from_elsewhere_is_not_co_located() {
        assert!(!is_same_host(SocketAddr::from((OFF_HOST_ADDRESS, 7410))));
    }

    #[test]
    fn addresses_of_this_host_collapse_into_one_destination() {
        let announced = vec![
            Locator::from_ip_v4_addr_and_port(&Ipv4Addr::new(127, 0, 0, 1), 7410),
            Locator::from_ip_v4_addr_and_port(&Ipv4Addr::new(127, 0, 0, 5), 7410),
        ];

        assert_eq!(
            same_host_locators(&announced, Ipv4Addr::LOCALHOST),
            vec![Locator::from_ip_v4_addr_and_port(&Ipv4Addr::LOCALHOST, 7410)]
        );
    }

    #[test]
    fn addresses_of_this_host_collapse_into_the_given_ipv4_destination() {
        let Some(address) = interface_address_of_this_host() else {
            return;
        };
        let announced = vec![
            Locator::from_ip_v4_addr_and_port(&Ipv4Addr::LOCALHOST, 7410),
            Locator::from_ip_v4_addr_and_port(&address, 7410),
            Locator::from_tcp_v4(address, 7410),
            Locator::from_ip_v4_addr_and_port(&OFF_HOST_ADDRESS, 7410),
        ];

        assert_eq!(
            same_host_locators(&announced, address),
            vec![
                Locator::from_ip_v4_addr_and_port(&address, 7410),
                Locator::from_tcp_v4(address, 7410),
                Locator::from_ip_v4_addr_and_port(&OFF_HOST_ADDRESS, 7410),
            ]
        );
    }

    #[test]
    fn an_interface_address_of_this_host_is_narrowed() {
        // Nothing to narrow on a host whose only address is the loopback one.
        let Some(address) = interface_address_of_this_host() else {
            return;
        };
        let announced = vec![
            Locator::from_ip_v4_addr_and_port(&address, 7410),
            Locator::from_tcp_v4(address, 7410),
        ];

        assert_eq!(
            same_host_locators(&announced, Ipv4Addr::LOCALHOST),
            vec![
                Locator::from_ip_v4_addr_and_port(&Ipv4Addr::LOCALHOST, 7410),
                Locator::from_tcp_v4(Ipv4Addr::LOCALHOST, 7410),
            ]
        );
    }

    #[test]
    fn a_quic_address_of_this_host_stays_on_loopback_under_a_pinned_destination() {
        let Some(address) = interface_address_of_this_host() else {
            return;
        };
        let announced = vec![Locator::from_quic_v4(address, 7410)];

        assert_eq!(
            same_host_locators(&announced, address),
            vec![Locator::from_quic_v4(Ipv4Addr::LOCALHOST, 7410)]
        );
    }

    #[test]
    fn an_address_this_host_does_not_own_is_left_as_announced() {
        let announced = vec![
            Locator::from_ip_v4_addr_and_port(&OFF_HOST_ADDRESS, 7410),
            Locator::from_tcp_v4(OFF_HOST_ADDRESS, 7410),
        ];

        assert_eq!(same_host_locators(&announced, Ipv4Addr::LOCALHOST), announced);
    }

    /// The point of narrowing one locator at a time: a peer wrongly taken for a
    /// co-located one keeps every address that can still reach it.
    #[test]
    fn an_unreachable_address_is_narrowed_without_costing_the_reachable_one() {
        let announced = vec![
            Locator::from_ip_v4_addr_and_port(&OFF_HOST_ADDRESS, 7410),
            Locator::from_ip_v4_addr_and_port(&Ipv4Addr::new(127, 0, 0, 1), 7410),
        ];

        assert_eq!(
            same_host_locators(&announced, Ipv4Addr::LOCALHOST),
            vec![
                Locator::from_ip_v4_addr_and_port(&OFF_HOST_ADDRESS, 7410),
                Locator::from_ip_v4_addr_and_port(&Ipv4Addr::LOCALHOST, 7410),
            ]
        );
    }

    #[test]
    fn a_locator_without_a_routable_address_is_left_alone() {
        let announced = vec![Locator::from_shm(&Ipv4Addr::LOCALHOST, 7410)];

        assert_eq!(same_host_locators(&announced, Ipv4Addr::LOCALHOST), announced);
    }

    const PRIVATE_ADDRESS: Ipv4Addr = Ipv4Addr::new(192, 168, 1, 10);
    const NAT_MAPPING: Ipv4Addr = Ipv4Addr::new(203, 0, 113, 5);

    fn reply_to_nat_mapping() -> Locator {
        Locator::from_quic_v4_reply(OWNER, NAT_MAPPING, 40001)
    }

    #[test]
    fn a_reply_locator_is_a_quic_locator_of_its_own_kind() {
        let reply = Locator::from_quic_v4_reply(OWNER, NAT_MAPPING, 40001);
        let dialed = Locator::from_quic_v4(NAT_MAPPING, 40001);

        assert!(reply.is_quic());
        assert!(reply.is_quic_reply());
        assert!(!dialed.is_quic_reply());
        assert_ne!(reply, dialed);
        assert_eq!(reply.to_ip_v4_addr(), NAT_MAPPING);
        assert_eq!(reply.port(), 40001);
        assert_eq!(reply.reply_owner(), Some(OWNER));
        assert_eq!(dialed.reply_owner(), None);
        assert_eq!(Locator::from_quic_v4_routed(OWNER, NAT_MAPPING, 7410).reply_owner(), None);
    }

    /// An announced QUIC locator is the peer's own word that it listens there,
    /// so it is kept even when the peer happened to send from elsewhere.
    #[test]
    fn announced_quic_locators_are_kept_whatever_address_the_peer_sent_from() {
        let announced = vec![
            Locator::from_ip_v4_addr_and_port(&PRIVATE_ADDRESS, 7400),
            Locator::from_quic_v4(PRIVATE_ADDRESS, 7410),
            Locator::from_quic_v4(Ipv4Addr::new(10, 0, 0, 7), 7410),
        ];
        let source = SocketAddr::from((NAT_MAPPING, 40001));

        assert_eq!(observed_quic_locators(OWNER, &announced, source), announced);
    }

    #[test]
    fn a_peer_that_sent_from_its_announced_quic_locator_is_left_as_announced() {
        let announced = vec![Locator::from_quic_v4(NAT_MAPPING, 7410)];
        let source = SocketAddr::from((NAT_MAPPING, 7410));

        assert_eq!(observed_quic_locators(OWNER, &announced, source), announced);
    }

    /// A peer without a QUIC listener announces no QUIC locator, yet it reached
    /// this participant over QUIC: the connection it opened is the way back.
    #[test]
    fn a_list_without_a_quic_locator_gains_a_reply_locator_at_its_end() {
        let announced = vec![
            Locator::from_ip_v4_addr_and_port(&PRIVATE_ADDRESS, 7400),
            Locator::from_tcp_v4(PRIVATE_ADDRESS, 7420),
        ];
        let source = SocketAddr::from((NAT_MAPPING, 40001));

        assert_eq!(
            observed_quic_locators(OWNER, &announced, source),
            vec![
                Locator::from_ip_v4_addr_and_port(&PRIVATE_ADDRESS, 7400),
                Locator::from_tcp_v4(PRIVATE_ADDRESS, 7420),
                reply_to_nat_mapping(),
            ]
        );
    }

    #[test]
    fn an_empty_list_gains_a_reply_locator() {
        let source = SocketAddr::from((NAT_MAPPING, 40001));

        assert_eq!(observed_quic_locators(OWNER, &[], source), vec![reply_to_nat_mapping()]);
    }

    #[test]
    fn redirecting_a_reply_locator_again_changes_nothing() {
        let source = SocketAddr::from((NAT_MAPPING, 40001));

        assert_eq!(
            observed_quic_locators(OWNER, &[reply_to_nat_mapping()], source),
            vec![reply_to_nat_mapping()]
        );
    }

    #[test]
    fn an_ipv6_source_gains_no_reply_locator() {
        let announced = vec![Locator::from_ip_v4_addr_and_port(&PRIVATE_ADDRESS, 7400)];
        let source: SocketAddr = "[2001:db8::5]:40001".parse().unwrap();

        assert_eq!(observed_quic_locators(OWNER, &announced, source), announced);
    }

    fn tcp_reply_to_nat_mapping() -> Locator {
        Locator::from_tcp_v4_reply(OWNER, NAT_MAPPING, 40001)
    }

    #[test]
    fn a_tcp_peer_without_a_tcp_locator_gains_a_reply_locator() {
        let announced = vec![Locator::from_ip_v4_addr_and_port(&PRIVATE_ADDRESS, 7400)];
        let source = SocketAddr::from((NAT_MAPPING, 40001));

        assert_eq!(
            observed_tcp_locators(OWNER, &announced, source),
            vec![
                Locator::from_ip_v4_addr_and_port(&PRIVATE_ADDRESS, 7400),
                tcp_reply_to_nat_mapping()
            ]
        );
        assert_eq!(observed_tcp_locators(OWNER, &[], source), vec![tcp_reply_to_nat_mapping()]);
    }

    #[test]
    fn a_tcp_peer_that_announces_a_tcp_locator_is_left_as_announced() {
        let announced = vec![Locator::from_tcp_v4(PRIVATE_ADDRESS, 7420)];
        let source = SocketAddr::from((NAT_MAPPING, 40001));

        assert_eq!(observed_tcp_locators(OWNER, &announced, source), announced);
        let replied = vec![tcp_reply_to_nat_mapping()];
        assert_eq!(observed_tcp_locators(OWNER, &replied, source), replied);
    }

    #[test]
    fn a_tcp_reply_locator_is_tcp_and_names_its_owner() {
        let reply = tcp_reply_to_nat_mapping();

        assert!(reply.is_tcp() && reply.is_tcp_reply() && !reply.is_quic());
        assert_eq!(reply.reply_owner(), Some(OWNER));
        assert_eq!(reply.to_ip_v4_addr(), NAT_MAPPING);
        assert_eq!(reply.port(), 40001);
        assert_eq!(reply.kind_name(), "TCP-REPLY");
    }

    const OWNER: crate::rtps::common::guid::GuidPrefix = [0x01, 0x19, 1, 1, 1, 1, 1, 1, 0, 0, 0, 1];
    const B_PUBLIC: Ipv4Addr = Ipv4Addr::new(203, 0, 113, 1);

    fn b_lan() -> Locator {
        Locator::from_quic_v4(Ipv4Addr::new(10, 0, 2, 2), 7410)
    }

    fn b_second_nic() -> Locator {
        Locator::from_quic_v4(Ipv4Addr::new(172, 16, 0, 5), 7410)
    }

    fn routed(locator: &Locator) -> Locator {
        Locator::from_quic_v4_routed(OWNER, locator.to_ip_v4_addr(), locator.port())
    }

    fn across_nats(_: SocketAddr) -> Option<SocketAddr> {
        Some(SocketAddr::from((B_PUBLIC, 7410)))
    }

    fn same_nat(announced: SocketAddr) -> Option<SocketAddr> {
        Some(announced)
    }

    #[test]
    fn a_routed_locator_carries_its_owner_and_the_announced_address() {
        let routed = Locator::from_quic_v4_routed(OWNER, Ipv4Addr::new(10, 0, 2, 2), 7410);

        assert!(routed.is_quic());
        assert!(routed.is_quic_routed());
        assert!(!routed.is_quic_reply());
        assert_eq!(routed.routed_owner(), Some(OWNER));
        assert_eq!(routed.to_ip_v4_addr(), Ipv4Addr::new(10, 0, 2, 2));
        assert_eq!(routed.port(), 7410);
        assert_eq!(routed.kind_name(), "QUIC-ROUTED");
        assert_ne!(routed, b_lan());
    }

    #[test]
    fn only_a_routed_locator_has_an_owner() {
        assert_eq!(b_lan().routed_owner(), None);
        assert_eq!(reply_to_nat_mapping().routed_owner(), None);
        assert!(!b_lan().is_quic_routed());
        assert!(!reply_to_nat_mapping().is_quic_routed());
    }

    /// Behind another NAT every announced locator leads to the same public
    /// mapping, so one locator is kept and the rest would only send twice.
    #[test]
    fn locators_that_route_to_one_address_collapse_to_the_first() {
        let announced = vec![b_lan(), b_second_nic()];

        assert_eq!(routed_quic_locators(OWNER, &announced, across_nats), vec![routed(&b_lan())]);
    }

    #[test]
    fn locators_that_route_apart_are_all_kept() {
        let announced = vec![b_lan(), b_second_nic()];

        assert_eq!(
            routed_quic_locators(OWNER, &announced, same_nat),
            vec![routed(&b_lan()), routed(&b_second_nic())]
        );
    }

    #[test]
    fn locators_of_other_kinds_stay_where_they_were() {
        let udp = Locator::from_ip_v4_addr_and_port(&Ipv4Addr::new(10, 0, 2, 2), 7400);
        let tcp = Locator::from_tcp_v4(Ipv4Addr::new(10, 0, 2, 2), 7420);
        let announced = vec![udp.clone(), b_lan(), tcp.clone(), b_second_nic()];

        assert_eq!(
            routed_quic_locators(OWNER, &announced, across_nats),
            vec![udp, routed(&b_lan()), tcp]
        );
    }

    #[test]
    fn a_reply_locator_is_left_alone() {
        let announced = vec![reply_to_nat_mapping()];

        assert_eq!(routed_quic_locators(OWNER, &announced, across_nats), announced);
    }

    #[test]
    fn routing_routed_locators_again_changes_nothing() {
        let announced = vec![b_lan(), b_second_nic()];
        let once = routed_quic_locators(OWNER, &announced, across_nats);

        assert_eq!(routed_quic_locators(OWNER, &once, across_nats), once);
    }

    /// No route yet says nothing about where they lead, so none is dropped;
    /// sending to them is skipped until the peer is introduced again.
    #[test]
    fn locators_without_a_route_are_kept_and_not_collapsed() {
        let announced = vec![b_lan(), b_second_nic()];

        assert_eq!(
            routed_quic_locators(OWNER, &announced, |_| None),
            vec![routed(&b_lan()), routed(&b_second_nic())]
        );
    }

    #[test]
    fn an_empty_list_stays_empty() {
        assert!(routed_quic_locators(OWNER, &[], across_nats).is_empty());
    }
}
