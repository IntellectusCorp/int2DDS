// TCP transport integration tests (dial-only participant, sender-side TLS, listen-port collision, TLS reload).

#[path = "../common/mod.rs"]
mod common;

mod dial_only;
mod port_collision;
mod sender_tls;
mod tls_reload;
mod tls_verify_peer;
