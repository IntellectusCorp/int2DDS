//! Property names the QUIC transport reads from a Participant's
//! `PropertyQosPolicy`.

/// QUIC listen (UDP bind) port. Used exactly as given, so a port already taken
/// fails participant creation rather than being searched around. When absent,
/// the formula `PB + DG * domain_id + D1 + PG * participant_id` is walked
/// upwards until a free slot within the domain's own port block is found.
pub(crate) const PROP_QUIC_BIND_PORT: &str = "int2dds.transport.QUICv4.bind_port";
/// Public `ip:port` advertised in SPDP for WAN/NAT traversal.
pub(crate) const PROP_QUIC_PUBLIC_ADDRESS: &str = "int2dds.transport.QUICv4.public_address";
/// How many participant slots a host named in `int2dds.initial_peers` with the
/// wildcard port stands for. Default `16`, and `1..=120` — the number of slots
/// one domain's port block holds for QUIC — with anything outside that range
/// pulled back to it. Falls back to the `INT2DDS_PEER_SEARCH_SLOTS` env var, which
/// the TCP transport shares, when absent.
pub(crate) const PROP_QUIC_PEER_SEARCH_SLOTS: &str = "int2dds.transport.QUICv4.peer_search_slots";
/// Deadline (ms) for a dial to a peer, handshake included. Bounds how long a
/// send may block before the frame is dropped. Min 1. Default `5000`.
pub(crate) const PROP_QUIC_CONNECT_TIMEOUT_MS: &str = "int2dds.transport.QUICv4.connect_timeout_ms";
/// Forced `SO_RCVBUF` in bytes. Default OS-managed (absent).
pub(crate) const PROP_QUIC_SO_RCVBUF: &str = "int2dds.transport.QUICv4.so_rcvbuf";
/// Forced `SO_SNDBUF` in bytes. Default OS-managed (absent).
pub(crate) const PROP_QUIC_SO_SNDBUF: &str = "int2dds.transport.QUICv4.so_sndbuf";
/// Bytes each user stream may queue toward a peer before its oldest frames are dropped. A
/// sample sent whole has to fit here. Default `8388608` (8 MiB).
pub(crate) const PROP_QUIC_SEND_QUEUE_BYTES: &str = "int2dds.transport.QUICv4.send_queue_bytes";
/// Packets the peer may receive from this endpoint before it must send an ACK
/// at once; one ACK then covers them all. Default `1`.
pub(crate) const PROP_QUIC_ACK_ELICITING_THRESHOLD: &str =
    "int2dds.transport.QUICv4.ack_eliciting_threshold";
/// Lets the kernel hand a peer's packets up several at a time (UDP GRO, Linux). Saves
/// receive CPU on large samples; `false` cuts small-sample latency. Default `true`.
pub(crate) const PROP_QUIC_UDP_GRO: &str = "int2dds.transport.QUICv4.udp_gro";
/// int2DDS-Bridge to register with, `host:port` or `host` for port 7470. A
/// name is resolved once, when the participant is created.
pub(crate) const PROP_QUIC_BRIDGE: &str = "int2dds.transport.QUICv4.bridge";
/// Name the Bridge's certificate is checked against. Defaults to the host in
/// `bridge` when that is a name, else to `int2dds.tls.server_name`.
pub(crate) const PROP_QUIC_BRIDGE_SERVER_NAME: &str = "int2dds.transport.QUICv4.bridge_server_name";
/// What other participants' `bridge_peers` match this one by. Not unique.
pub(crate) const PROP_QUIC_BRIDGE_NAME: &str = "int2dds.transport.QUICv4.bridge_name";
/// Comma-separated names this participant meets through the Bridge; a trailing
/// `*` matches any rest. Absent meets everyone in the domain who meets it back.
pub(crate) const PROP_QUIC_BRIDGE_PEERS: &str = "int2dds.transport.QUICv4.bridge_peers";
