//! Configuration loading for a Route Gateway.
//!
//! Loads a JSON file describing the LocalNode (LAN side) and RemoteNode
//! (WAN side) participants and the topic filter applied by AutoRelay.

use std::{fs, path::Path};

use serde::{Deserialize, Serialize};

use crate::{
    config::json::QosProvider,
    core::error::{DdsError, DdsResult},
    domain::qos::DomainParticipantQos,
    infrastructure::qos_policy::PropertyQosPolicy,
};

/// TLS settings for one side of a Route Gateway.
///
/// All three PEM file paths (`ca_file`, `cert_file`, `key_file`) must be
/// provided together; omitting the entire block disables TLS for that node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TlsNodeConfig {
    /// Path to a PEM file containing one or more trusted CA certificates.
    pub ca_file: String,
    /// Path to a PEM file containing this peer's certificate chain.
    pub cert_file: String,
    /// Path to a PEM file containing this peer's private key.
    pub key_file: String,
    /// Name every server certificate must carry. When omitted, the server
    /// certificate is verified in full except for its name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_name: Option<String>,
    /// Require a connecting peer to present a certificate (mutual TLS) and
    /// refuse its messages unless their GUID prefix belongs to that
    /// certificate. Defaults to `true`.
    #[serde(default = "default_verify_peer")]
    pub verify_peer: bool,
    /// Path to a PEM file holding one CRL per issuing CA. When omitted,
    /// certificates are not checked for revocation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crl_file: Option<String>,
    /// `"allow"` accepts a certificate whose issuer has no CRL in `crl_file`;
    /// anything else, including omitting it, rejects it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crl_unknown_status: Option<String>,
    /// Reject a certificate when its issuer's CRL is past its next update.
    #[serde(default)]
    pub crl_enforce_expiry: bool,
    /// Path to a file of SHA-256 certificate fingerprints, one per line; when
    /// set, only peers presenting one of them may connect.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_file: Option<String>,
    /// Path to a file of SHA-256 certificate fingerprints refused even when
    /// they are also allowed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deny_file: Option<String>,
}

fn default_verify_peer() -> bool {
    true
}

/// Configuration for one side of a Route Gateway.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeConfig {
    pub domain_id: i32,
    /// Transport for this participant. Accepted values: "udp", "tcp", "hybrid", "shm".
    ///
    /// **Supported WAN transport: TCP only.**
    /// LocalNode (LAN side) typically uses "udp"; RemoteNode (WAN side) must use "tcp"
    /// in the current implementation. Other values are accepted for completeness but
    /// are not validated against the WAN scenario.
    pub transport: String,
    /// Optional list of initial peers (used by TCP transport to reach the remote gateway).
    /// Format per entry: `"<ip>:<port>"`. The peer's TCP listen port is its
    /// `bind_port` (else the domain formula
    /// `7400 + 250 * domain_id + 2 * participant_id`).
    #[serde(default)]
    pub initial_peers: Vec<String>,
    /// Optional TCP listen (bind) port for this participant. When omitted, the
    /// formula `7400 + 250 * domain_id + 2 * participant_id` is walked upwards
    /// until a free port is found. `-1` runs no listener for a gateway that can
    /// only dial out, and `0` lets the OS pick the port. Pin a value only when
    /// the port has to be known in advance, since a pinned port is used as
    /// given and never searched around.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bind_port: Option<i32>,
    /// Optional TLS configuration. When present, TCP connections are wrapped
    /// in TLS. When absent, plain TCP is used.
    #[serde(default)]
    pub tls: Option<TlsNodeConfig>,
}

impl NodeConfig {
    pub fn to_participant_qos(&self) -> DomainParticipantQos {
        let mut property = PropertyQosPolicy::default();
        property.add_property("int2dds.transport", &self.transport, false);
        if !self.initial_peers.is_empty() {
            property.add_property("int2dds.initial_peers", self.initial_peers.join(","), false);
        }
        if let Some(port) = self.bind_port {
            property.set_tcp_bind_port(port);
        }
        if let Some(tls) = &self.tls {
            property.add_property("int2dds.tls.ca_file", &tls.ca_file, false);
            property.add_property("int2dds.tls.cert_file", &tls.cert_file, false);
            property.add_property("int2dds.tls.key_file", &tls.key_file, false);
            if let Some(server_name) = &tls.server_name {
                property.add_property("int2dds.tls.server_name", server_name, false);
            }
            property.add_property(
                "int2dds.tls.verify_peer",
                if tls.verify_peer { "true" } else { "false" },
                false,
            );
            if let Some(crl_file) = &tls.crl_file {
                property.add_property("int2dds.tls.crl_file", crl_file, false);
                if let Some(status) = &tls.crl_unknown_status {
                    property.add_property("int2dds.tls.crl_unknown_status", status, false);
                }
                if tls.crl_enforce_expiry {
                    property.add_property("int2dds.tls.crl_enforce_expiry", "true", false);
                }
            }
            if let Some(allow_file) = &tls.allow_file {
                property.add_property("int2dds.tls.allow_file", allow_file, false);
            }
            if let Some(deny_file) = &tls.deny_file {
                property.add_property("int2dds.tls.deny_file", deny_file, false);
            }
        }
        DomainParticipantQos { property, ..Default::default() }
    }
}

/// AutoRelay configuration.
///
/// `filter` restricts which topic names are relayed (default: "*").
///
/// The remaining fields configure QoS for the DataReader/DataWriter pairs
/// that each [`super::topic_relay::TopicRelay`] creates on the LAN and WAN
/// participants. Without these, the gateway falls back to library defaults
/// (History = KEEP_ALL on both sides, all other policies are
/// `Default::default()`). Mismatched policies (e.g. a local publisher using
/// RELIABLE + TRANSIENT_LOCAL while the gateway reader stays on the defaults)
/// cause SEDP to reject the match, silently dropping samples. These fields
/// let operators align the relay's endpoints with the local pub/sub.
///
/// QoS values are profile path strings (e.g. `"Lib::Profile"` or
/// `"Lib::Profile::QosName"`) resolved through [`QosProvider`]. Profiles can
/// be supplied inline via `qos_profiles` or loaded from an external file via
/// `qos_profiles_file`; both may be used together.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AutoRelayConfig {
    #[serde(default = "default_filter")]
    pub filter: String,

    /// Path to an external QoS profile file, JSON or XML (same format as
    /// [`QosProvider`] accepts). Loaded before `qos_profiles`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub qos_profiles_file: Option<String>,

    /// Inline QoS profile definitions. Accepts the same shape as a JSON file
    /// passed to `QosProvider::load_json` — either a single `QosLibrary`
    /// object or a `{ "libraries": { ... } }` wrapper.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub qos_profiles: Option<serde_json::Value>,

    /// Default QoS profile path applied to the LAN-side DataReader of every
    /// auto-discovered relay. Overridden by matching `topic_relays` rules.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_local_reader_qos: Option<String>,

    /// Default QoS profile path applied to the LAN-side DataWriter of every
    /// auto-discovered relay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_local_writer_qos: Option<String>,

    /// Default QoS profile path applied to the WAN-side DataReader of every
    /// auto-discovered relay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_remote_reader_qos: Option<String>,

    /// Default QoS profile path applied to the WAN-side DataWriter of every
    /// auto-discovered relay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_remote_writer_qos: Option<String>,
}

fn default_filter() -> String {
    "*".to_string()
}

impl Default for AutoRelayConfig {
    fn default() -> Self {
        Self {
            filter: default_filter(),
            qos_profiles_file: None,
            qos_profiles: None,
            default_local_reader_qos: None,
            default_local_writer_qos: None,
            default_remote_reader_qos: None,
            default_remote_writer_qos: None,
        }
    }
}

impl AutoRelayConfig {
    /// Build a [`QosProvider`] from `qos_profiles_file` and `qos_profiles`.
    /// External file is loaded first, then the inline block is merged on top
    /// (inline wins on library-name collisions).
    pub fn build_qos_provider(&self) -> DdsResult<QosProvider> {
        let mut provider = QosProvider::new();
        if let Some(path) = &self.qos_profiles_file {
            provider.load_file(Path::new(path))?;
        }
        if let Some(value) = &self.qos_profiles {
            let raw = serde_json::to_string(value).map_err(|e| {
                DdsError::Error(format!("failed to re-serialize qos_profiles: {e}"))
            })?;
            provider.load_json(&raw)?;
        }
        Ok(provider)
    }
}

/// Per-topic QoS override rule.
///
/// The first rule whose `topic_pattern` matches a newly discovered topic is
/// applied. Each of the four QoS fields is optional: when unset, the matching
/// `default_*_qos` from [`AutoRelayConfig`] is used, and when that is also
/// unset, the built-in fallback applies. Patterns follow the same glob syntax
/// as [`super::auto_relay::TopicFilter`]: `"*"` matches all, a single trailing
/// `*` is a prefix match (e.g. `"sensor/*"`), anything else is exact.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TopicRelayRule {
    pub topic_pattern: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_reader_qos: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_writer_qos: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_reader_qos: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_writer_qos: Option<String>,
}

/// Top-level Route Gateway configuration file format.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteGatewayConfig {
    pub local: NodeConfig,
    pub remote: NodeConfig,
    #[serde(default)]
    pub auto_relay: AutoRelayConfig,
    /// Per-topic QoS override rules. Evaluated in order; the first match wins.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub topic_relays: Vec<TopicRelayRule>,
    /// Polling period in milliseconds. Default: 50ms.
    #[serde(default = "default_poll_period_ms")]
    pub poll_period_ms: u64,
}

fn default_poll_period_ms() -> u64 {
    50
}

impl RouteGatewayConfig {
    pub fn from_file(path: impl AsRef<Path>) -> DdsResult<Self> {
        let raw = fs::read_to_string(path.as_ref())
            .map_err(|e| DdsError::Error(format!("failed to read config: {e}")))?;
        Self::from_json(&raw)
    }

    /// Parse a Route Gateway config file. The settings are wrapped in a
    /// top-level `route_gateway` object so the file is self-describing and its
    /// transport keys stay separable from a plain participant's QoS.
    pub fn from_json(raw: &str) -> DdsResult<Self> {
        #[derive(Deserialize)]
        struct Wrapper {
            route_gateway: RouteGatewayConfig,
        }
        serde_json::from_str::<Wrapper>(raw)
            .map(|w| w.route_gateway)
            .map_err(|e| DdsError::Error(format!("invalid config JSON: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_minimal_config() {
        let json = r#"{ "route_gateway": {
            "local":  { "domain_id": 0, "transport": "udp" },
            "remote": { "domain_id": 1, "transport": "tcp", "initial_peers": ["1.2.3.4:7400"] }
        }}"#;
        let cfg = RouteGatewayConfig::from_json(json).unwrap();
        assert_eq!(cfg.local.domain_id, 0);
        assert_eq!(cfg.local.transport, "udp");
        assert_eq!(cfg.remote.domain_id, 1);
        assert_eq!(cfg.remote.initial_peers, vec!["1.2.3.4:7400"]);
        assert_eq!(cfg.auto_relay.filter, "*");
        assert_eq!(cfg.poll_period_ms, 50);
    }

    #[test]
    fn parses_full_config() {
        let json = r#"{ "route_gateway": {
            "local":  { "domain_id": 0, "transport": "udp", "initial_peers": [] },
            "remote": { "domain_id": 1, "transport": "tcp", "initial_peers": ["10.0.0.1:7400"] },
            "auto_relay": { "filter": "sensor/*" },
            "poll_period_ms": 100
        }}"#;
        let cfg = RouteGatewayConfig::from_json(json).unwrap();
        assert_eq!(cfg.auto_relay.filter, "sensor/*");
        assert_eq!(cfg.poll_period_ms, 100);
    }

    #[test]
    fn node_config_to_qos_carries_property() {
        let node = NodeConfig {
            domain_id: 1,
            transport: "tcp".to_string(),
            initial_peers: vec!["1.2.3.4:7400".to_string()],
            bind_port: None,
            tls: None,
        };
        let qos = node.to_participant_qos();
        assert_eq!(qos.property.find_property("int2dds.transport"), Some("tcp"));
        assert_eq!(qos.property.find_property("int2dds.initial_peers"), Some("1.2.3.4:7400"));
        assert!(qos.property.find_property("int2dds.tls.ca_file").is_none());
    }

    #[test]
    fn parses_tls_config() {
        let json = r#"{ "route_gateway": {
            "local":  { "domain_id": 0, "transport": "udp" },
            "remote": {
                "domain_id": 1,
                "transport": "tcp",
                "initial_peers": ["10.0.0.1:7650"],
                "tls": {
                    "ca_file":   "/etc/ssl/ca.pem",
                    "cert_file": "/etc/ssl/cert.pem",
                    "key_file":  "/etc/ssl/key.pem",
                    "server_name": "gateway.example.com",
                    "verify_peer": true
                }
            }
        }}"#;
        let cfg = RouteGatewayConfig::from_json(json).unwrap();
        let tls = cfg.remote.tls.expect("tls present");
        assert_eq!(tls.ca_file, "/etc/ssl/ca.pem");
        assert_eq!(tls.server_name.as_deref(), Some("gateway.example.com"));
        assert!(tls.verify_peer);
    }

    #[test]
    fn tls_config_mapped_to_qos_properties() {
        let node = NodeConfig {
            domain_id: 1,
            transport: "tcp".to_string(),
            initial_peers: vec![],
            bind_port: None,
            tls: Some(TlsNodeConfig {
                ca_file: "/etc/ssl/ca.pem".to_string(),
                cert_file: "/etc/ssl/cert.pem".to_string(),
                key_file: "/etc/ssl/key.pem".to_string(),
                server_name: Some("gw.example.com".to_string()),
                verify_peer: true,
                crl_file: None,
                crl_unknown_status: None,
                crl_enforce_expiry: false,
                allow_file: None,
                deny_file: None,
            }),
        };
        let qos = node.to_participant_qos();
        assert_eq!(qos.property.find_property("int2dds.tls.ca_file"), Some("/etc/ssl/ca.pem"));
        assert_eq!(qos.property.find_property("int2dds.tls.cert_file"), Some("/etc/ssl/cert.pem"));
        assert_eq!(qos.property.find_property("int2dds.tls.key_file"), Some("/etc/ssl/key.pem"));
        assert_eq!(qos.property.find_property("int2dds.tls.server_name"), Some("gw.example.com"));
        assert_eq!(qos.property.find_property("int2dds.tls.verify_peer"), Some("true"));
    }

    #[test]
    fn parses_qos_override_fields() {
        let json = r#"{ "route_gateway": {
            "local":  { "domain_id": 0, "transport": "udp" },
            "remote": { "domain_id": 1, "transport": "tcp", "initial_peers": ["1.2.3.4:7400"] },
            "auto_relay": {
                "filter": "*",
                "qos_profiles": {
                    "name": "GwLib",
                    "qos_profiles": [
                        {
                            "name": "Reliable",
                            "datareader_qos": { "reliability": { "kind": "RELIABLE_RELIABILITY_QOS" } },
                            "datawriter_qos": { "reliability": { "kind": "RELIABLE_RELIABILITY_QOS" } }
                        }
                    ]
                },
                "default_local_reader_qos":  "GwLib::Reliable",
                "default_local_writer_qos":  "GwLib::Reliable",
                "default_remote_reader_qos": "GwLib::Reliable",
                "default_remote_writer_qos": "GwLib::Reliable"
            },
            "topic_relays": [
                {
                    "topic_pattern": "sensor/*",
                    "local_reader_qos":  "GwLib::Reliable",
                    "remote_writer_qos": "GwLib::Reliable"
                }
            ]
        }}"#;
        let cfg = RouteGatewayConfig::from_json(json).unwrap();
        assert_eq!(cfg.auto_relay.default_local_reader_qos.as_deref(), Some("GwLib::Reliable"));
        assert_eq!(cfg.topic_relays.len(), 1);
        assert_eq!(cfg.topic_relays[0].topic_pattern, "sensor/*");
        assert!(cfg.topic_relays[0].local_writer_qos.is_none());
    }

    #[test]
    fn qos_provider_resolves_inline_profile() {
        let json = r#"{ "route_gateway": {
            "local":  { "domain_id": 0, "transport": "udp" },
            "remote": { "domain_id": 1, "transport": "tcp" },
            "auto_relay": {
                "qos_profiles": {
                    "name": "GwLib",
                    "qos_profiles": [{
                        "name": "KeepAll",
                        "datareader_qos": { "history": { "kind": "KEEP_ALL_HISTORY_QOS" } }
                    }]
                }
            }
        }}"#;
        let cfg = RouteGatewayConfig::from_json(json).unwrap();
        let provider = cfg.auto_relay.build_qos_provider().unwrap();
        let qos = provider.get_datareader_qos("GwLib::KeepAll").expect("profile resolves");
        matches!(
            qos.history.kind,
            crate::infrastructure::qos_policy::HistoryQosPolicyKind::KeepAll
        );
    }

    #[test]
    fn defaults_empty_when_not_specified() {
        let json = r#"{ "route_gateway": {
            "local":  { "domain_id": 0, "transport": "udp" },
            "remote": { "domain_id": 1, "transport": "tcp" }
        }}"#;
        let cfg = RouteGatewayConfig::from_json(json).unwrap();
        assert!(cfg.auto_relay.default_local_reader_qos.is_none());
        assert!(cfg.auto_relay.qos_profiles.is_none());
        assert!(cfg.topic_relays.is_empty());
    }

    #[test]
    fn crl_settings_reach_the_participant_only_with_a_crl_file() {
        let parse = |tls: &str| {
            let json = format!(
                r#"{{ "route_gateway": {{
                    "local":  {{ "domain_id": 0, "transport": "udp" }},
                    "remote": {{ "domain_id": 1, "transport": "tcp", "tls": {tls} }}
                }}}}"#
            );
            RouteGatewayConfig::from_json(&json).unwrap().remote.to_participant_qos().property
        };

        let property = parse(
            r#"{ "ca_file": "/a", "cert_file": "/b", "key_file": "/c",
                 "crl_unknown_status": "allow", "crl_enforce_expiry": true }"#,
        );
        assert!(property.find_property("int2dds.tls.crl_file").is_none());
        assert!(property.find_property("int2dds.tls.crl_unknown_status").is_none());
        assert!(property.find_property("int2dds.tls.crl_enforce_expiry").is_none());

        let property = parse(
            r#"{ "ca_file": "/a", "cert_file": "/b", "key_file": "/c", "crl_file": "/crl.pem",
                 "crl_unknown_status": "allow", "crl_enforce_expiry": true }"#,
        );
        assert_eq!(property.find_property("int2dds.tls.crl_file"), Some("/crl.pem"));
        assert_eq!(property.find_property("int2dds.tls.crl_unknown_status"), Some("allow"));
        assert_eq!(property.find_property("int2dds.tls.crl_enforce_expiry"), Some("true"));
    }

    #[test]
    fn peer_lists_reach_the_participant_when_set() {
        let json = r#"{ "route_gateway": {
            "local":  { "domain_id": 0, "transport": "udp" },
            "remote": {
                "domain_id": 1, "transport": "tcp",
                "tls": { "ca_file": "/a", "cert_file": "/b", "key_file": "/c",
                         "allow_file": "/allow.txt", "deny_file": "/deny.txt" }
            }
        }}"#;
        let property =
            RouteGatewayConfig::from_json(json).unwrap().remote.to_participant_qos().property;
        assert_eq!(property.find_property("int2dds.tls.allow_file"), Some("/allow.txt"));
        assert_eq!(property.find_property("int2dds.tls.deny_file"), Some("/deny.txt"));

        let property = RouteGatewayConfig::from_json(&json.replace(
            r#",
                         "allow_file": "/allow.txt", "deny_file": "/deny.txt""#,
            "",
        ))
        .unwrap()
        .remote
        .to_participant_qos()
        .property;
        assert!(property.find_property("int2dds.tls.allow_file").is_none());
        assert!(property.find_property("int2dds.tls.deny_file").is_none());
    }

    #[test]
    fn tls_defaults_to_mutual_tls_without_a_server_name() {
        let json = r#"{ "route_gateway": {
            "local":  { "domain_id": 0, "transport": "udp" },
            "remote": {
                "domain_id": 1, "transport": "tcp",
                "tls": { "ca_file": "/a", "cert_file": "/b", "key_file": "/c" }
            }
        }}"#;
        let cfg = RouteGatewayConfig::from_json(json).unwrap();
        let tls = cfg.remote.tls.as_ref().unwrap();
        assert_eq!(tls.server_name, None);
        assert!(tls.verify_peer);

        let qos = cfg.remote.to_participant_qos();
        assert!(qos.property.find_property("int2dds.tls.server_name").is_none());
        assert_eq!(qos.property.find_property("int2dds.tls.verify_peer"), Some("true"));
    }

    #[test]
    fn bind_port_maps_to_tcp_property() {
        let node = NodeConfig {
            domain_id: 1,
            transport: "tcp".to_string(),
            initial_peers: vec!["1.2.3.4:7400".to_string()],
            bind_port: Some(17400),
            tls: None,
        };
        let qos = node.to_participant_qos();
        assert_eq!(qos.property.find_property("int2dds.transport.TCPv4.bind_port"), Some("17400"));
    }

    #[test]
    fn a_gateway_that_only_dials_out_is_read_from_the_config() {
        let json = r#"{ "route_gateway": {
            "local":  { "domain_id": 0, "transport": "udp" },
            "remote": { "domain_id": 1, "transport": "tcp", "initial_peers": ["1.2.3.4:7400"],
                        "bind_port": -1 }
        }}"#;
        let cfg = RouteGatewayConfig::from_json(json).unwrap();
        let qos = cfg.remote.to_participant_qos();
        assert_eq!(qos.property.find_property("int2dds.transport.TCPv4.bind_port"), Some("-1"));
    }

    #[test]
    fn unwrapped_config_is_rejected() {
        // Settings must sit under the top-level `route_gateway` key.
        let json = r#"{
            "local":  { "domain_id": 0, "transport": "udp" },
            "remote": { "domain_id": 1, "transport": "tcp" }
        }"#;
        assert!(RouteGatewayConfig::from_json(json).is_err());
    }
}
