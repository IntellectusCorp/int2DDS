//! Which peers a connection-oriented transport may reach, derived from the
//! configured peer list.

use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::ops::RangeInclusive;

use crate::rtps::common::locator::is_same_host;
use crate::rtps::transport::peer_spec::PeerSpec;

/// The addresses discovery may rewrite a peer on this host to: loopback, and
/// the pinned egress address when this host owns it. Empty for a peer anywhere
/// else.
pub(crate) fn same_host_forms(ip: IpAddr, pinned: Option<IpAddr>) -> Vec<IpAddr> {
    if !is_same_host(SocketAddr::new(ip, 0)) {
        return Vec::new();
    }
    let loopback = match ip {
        IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST),
    };
    std::iter::once(loopback)
        .chain(pinned.filter(|pinned| {
            pinned.is_ipv4() == ip.is_ipv4() && is_same_host(SocketAddr::new(*pinned, 0))
        }))
        .collect()
}

/// Settle the configured list into the peers this participant announces to.
///
/// A host given the wildcard port says its ports are unknown and stands for
/// every participant slot of the domain. A host given a real port says the
/// opposite and stands for that one address. Naming the same host both ways
/// is a contradiction, and the wider reading wins: the wildcard is what the
/// operator meant to search, and the ports written beside it would only
/// narrow what they already asked to be searched in full.
pub(crate) fn resolve_peers(initial_peers: &[PeerSpec]) -> Vec<PeerSpec> {
    let searched: HashSet<IpAddr> =
        initial_peers.iter().filter(|peer| peer.port.is_none()).map(|peer| peer.ip).collect();

    let mut peers: Vec<PeerSpec> = Vec::with_capacity(initial_peers.len());
    for peer in initial_peers {
        if peer.port.is_some() && searched.contains(&peer.ip) {
            log::debug!(
                "{} also carries the wildcard port, searching its \
                 whole domain range instead",
                peer.ip
            );
            continue;
        }
        if !peers.contains(peer) {
            peers.push(*peer);
        }
    }
    peers
}

/// The addresses announcements start out going to.
///
/// A peer declared with a port is one address and is marked as such, so the
/// list keeps it whatever happens. A peer named by host alone becomes one
/// address per participant slot the configuration says a host may hold,
/// which is guesswork the list is free to narrow down.
pub(crate) fn candidates(
    peers: &[PeerSpec],
    slot: impl Fn(u32) -> Option<u16> + Copy,
    slots: u32,
) -> Vec<(SocketAddr, bool)> {
    peers
        .iter()
        .flat_map(|peer| {
            let declared = peer.port.is_some();
            peer.expand(slot, slots).into_iter().map(move |addr| (addr, declared))
        })
        .collect()
}

/// Which addresses an outbound dial may reach.
pub(crate) struct DialGate {
    /// Peers declared with a port may sit anywhere, so they are named exactly.
    addresses: Vec<SocketAddr>,

    /// A participant on one of these hosts is reachable anywhere in the
    /// domain block, whatever slot it settled on.
    hosts: HashSet<IpAddr>,

    /// The ports this domain hands out to its own participants. The block ends
    /// where the next domain's begins, so a port inside it can only ever
    /// belong to a participant of this domain.
    domain_block: RangeInclusive<u16>,
}

impl DialGate {
    /// Each configured peer is admitted both as written and in the forms
    /// discovery substitutes for a peer living on this host.
    pub(crate) fn new(
        peers: &[PeerSpec],
        pinned: Option<IpAddr>,
        domain_block: RangeInclusive<u16>,
    ) -> Self {
        let mut addresses = Vec::new();
        for peer in peers {
            let Some(port) = peer.port else {
                continue;
            };
            let forms = std::iter::once(peer.ip).chain(same_host_forms(peer.ip, pinned));
            for addr in forms.map(|ip| SocketAddr::new(ip, port)) {
                if !addresses.contains(&addr) {
                    addresses.push(addr);
                }
            }
        }
        let hosts = peers
            .iter()
            .flat_map(|peer| std::iter::once(peer.ip).chain(same_host_forms(peer.ip, pinned)))
            .collect();
        Self { addresses, hosts, domain_block }
    }

    /// A configured host is trusted at any port of the domain block, not only
    /// at the ports that were written down. Which slot a participant settles on
    /// depends on what else was running when it started, so pinning the gate to
    /// the listed ports would leave a peer that shifted by one slot discovered
    /// but unreachable. Narrowing inside a host buys nothing anyway — a host is
    /// one trust boundary, and separating them is what TLS is for.
    ///
    /// With nothing configured at all, every address is admitted.
    pub(crate) fn permits(&self, addr: &SocketAddr) -> bool {
        (self.addresses.is_empty() && self.hosts.is_empty())
            || self.addresses.contains(addr)
            || (self.hosts.contains(&addr.ip()) && self.domain_block.contains(&addr.port()))
    }

    /// Whether the configuration names `ip`, in either of its forms.
    pub(crate) fn names_host(&self, ip: &IpAddr) -> bool {
        self.hosts.contains(ip)
    }
}
