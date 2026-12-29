//! UDP socket buffer sizing shared by the listener and sender sockets.
//!
//! `INT2DDS_UDP_SOCKET_BUFFER` sets both directions; `INT2DDS_UDP_RECV_BUFFER` and
//! `INT2DDS_UDP_SEND_BUFFER` override it for their own direction. Without any of them, the OS
//! default is kept unless below a floor, which is then requested: 1 MiB receive, 64 KiB send
//! (still capped by the OS).

use std::sync::atomic::{AtomicBool, Ordering};

use socket2::Socket;

use crate::common::env::{
    get_udp_recv_buffer_size_override, get_udp_send_buffer_size_override,
    get_udp_socket_buffer_size_override,
};

pub(crate) const DEFAULT_MIN_RECV_BUFFER_BYTES: usize = 1024 * 1024;
pub(crate) const DEFAULT_MIN_SEND_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BufferRequest {
    /// Configured by the user: always requested.
    Exact(usize),
    /// Default policy: requested only when the OS default is smaller.
    AtLeast(usize),
}

impl BufferRequest {
    /// `direction` is the direction-specific override; it wins over the both-directions `both`.
    fn from_overrides(direction: Option<usize>, both: Option<usize>, floor: usize) -> Self {
        direction.or(both).map_or(Self::AtLeast(floor), Self::Exact)
    }

    /// Size to pass to setsockopt given what the socket reports now, or `None` to leave it.
    pub(crate) fn size_to_request(self, current: usize) -> Option<usize> {
        match self {
            Self::Exact(size) => Some(size),
            Self::AtLeast(floor) => (current < floor).then_some(floor),
        }
    }
}

pub(crate) fn recv_buffer_request() -> BufferRequest {
    BufferRequest::from_overrides(
        get_udp_recv_buffer_size_override(),
        get_udp_socket_buffer_size_override(),
        DEFAULT_MIN_RECV_BUFFER_BYTES,
    )
}

pub(crate) fn send_buffer_request() -> BufferRequest {
    BufferRequest::from_overrides(
        get_udp_send_buffer_size_override(),
        get_udp_socket_buffer_size_override(),
        DEFAULT_MIN_SEND_BUFFER_BYTES,
    )
}

/// Linux and Android report a socket buffer as twice the size it holds; other systems report it
/// as is.
const KERNEL_DOUBLES: bool = cfg!(any(target_os = "linux", target_os = "android"));

// The cap is a host-wide setting, so one line per direction says all there is to say. Never reset.
static RECV_CAP_REPORTED: AtomicBool = AtomicBool::new(false);
static SEND_CAP_REPORTED: AtomicBool = AtomicBool::new(false);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Direction {
    Receive,
    Send,
}

impl Direction {
    fn label(self) -> &'static str {
        match self {
            Self::Receive => "receive",
            Self::Send => "send",
        }
    }

    /// The OS limit to raise, for the platforms that have one worth naming.
    fn limit_hint(self, requested: usize) -> String {
        if cfg!(any(target_os = "linux", target_os = "android")) {
            let knob = match self {
                Self::Receive => "net.core.rmem_max",
                Self::Send => "net.core.wmem_max",
            };
            format!(" Raise {knob} (e.g. sysctl -w {knob}={requested}).")
        } else if cfg!(any(target_os = "macos", target_os = "ios", target_os = "freebsd")) {
            " Raise kern.ipc.maxsockbuf.".to_string()
        } else {
            String::new()
        }
    }
}

/// The size the socket actually holds, if smaller than `requested`. `reported` is what
/// getsockopt returns, halved first where the kernel doubles it.
pub(crate) fn capped_size(
    requested: usize,
    reported: usize,
    kernel_doubles: bool,
) -> Option<usize> {
    let effective = if kernel_doubles { reported / 2 } else { reported };
    (effective < requested).then_some(effective)
}

/// `(requested, granted)` when a size the user configured came back smaller. The default floor is
/// left out: a stock Linux kernel caps it on every socket, and an error on every start teaches
/// people to ignore it.
pub(crate) fn cap_to_report(
    request: BufferRequest,
    reported: usize,
    kernel_doubles: bool,
) -> Option<(usize, usize)> {
    match request {
        BufferRequest::Exact(requested) => {
            capped_size(requested, reported, kernel_doubles).map(|granted| (requested, granted))
        }
        BufferRequest::AtLeast(_) => None,
    }
}

/// Logs the cap the first time `flag` sees one and returns whether it did. `error!` because the
/// crate builds `log` with `release_max_level_error`: anything lower never reaches a release user.
pub(crate) fn report_cap(
    flag: &AtomicBool,
    direction: Direction,
    requested: usize,
    granted: usize,
) -> bool {
    if flag.swap(true, Ordering::Relaxed) {
        return false;
    }
    log::error!(
        "UDP {} buffer capped by the OS: requested {} bytes, granted {}. Large samples may be \
         dropped.{} Further sockets are not reported.",
        direction.label(),
        requested,
        granted,
        direction.limit_hint(requested)
    );
    true
}

/// Apply the receive policy and return what the kernel granted, read back after the set.
/// A refused set is not an error: the OS may cap the size silently anyway, and a configured
/// size that came back smaller is reported once.
pub(crate) fn configure_recv_buffer(socket: &Socket) -> Option<usize> {
    let request = recv_buffer_request();
    let current = socket.recv_buffer_size().unwrap_or(0);
    if let Some(size) = request.size_to_request(current) {
        if let Err(e) = socket.set_recv_buffer_size(size) {
            log::debug!(
                "Failed to set UDP receive buffer to {} bytes: {}. Keeping {}.",
                size,
                e,
                current
            );
        }
    }
    let granted = socket.recv_buffer_size().ok();
    if let Some((requested, effective)) =
        granted.and_then(|reported| cap_to_report(request, reported, KERNEL_DOUBLES))
    {
        report_cap(&RECV_CAP_REPORTED, Direction::Receive, requested, effective);
    }
    granted
}

/// Apply the send policy and return what the kernel granted, read back after the set.
/// A refused set is not an error: the OS may cap the size silently anyway, and a configured
/// size that came back smaller is reported once.
pub(crate) fn configure_send_buffer(socket: &Socket) -> Option<usize> {
    let request = send_buffer_request();
    let current = socket.send_buffer_size().unwrap_or(0);
    if let Some(size) = request.size_to_request(current) {
        if let Err(e) = socket.set_send_buffer_size(size) {
            log::debug!(
                "Failed to set UDP send buffer to {} bytes: {}. Keeping {}.",
                size,
                e,
                current
            );
        }
    }
    let granted = socket.send_buffer_size().ok();
    if let Some((requested, effective)) =
        granted.and_then(|reported| cap_to_report(request, reported, KERNEL_DOUBLES))
    {
        report_cap(&SEND_CAP_REPORTED, Direction::Send, requested, effective);
    }
    granted
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_policy_only_raises_a_smaller_os_default() {
        let floor = BufferRequest::AtLeast(DEFAULT_MIN_RECV_BUFFER_BYTES);
        assert_eq!(floor.size_to_request(212_992), Some(DEFAULT_MIN_RECV_BUFFER_BYTES));
        assert_eq!(floor.size_to_request(8 * 1024 * 1024), None, "a larger default is kept");
        assert_eq!(floor.size_to_request(DEFAULT_MIN_RECV_BUFFER_BYTES), None);
    }

    #[test]
    fn a_configured_size_is_always_requested() {
        let exact = BufferRequest::Exact(4096);
        assert_eq!(exact.size_to_request(8 * 1024 * 1024), Some(4096), "even below the default");
        assert_eq!(exact.size_to_request(0), Some(4096));
    }

    #[test]
    fn no_override_falls_back_to_the_floor() {
        assert_eq!(BufferRequest::from_overrides(None, None, 64), BufferRequest::AtLeast(64));
    }

    #[test]
    fn the_shared_override_applies_to_a_direction_left_unset() {
        assert_eq!(BufferRequest::from_overrides(None, Some(8), 64), BufferRequest::Exact(8));
    }

    #[test]
    fn a_direction_override_wins_over_the_shared_one() {
        assert_eq!(BufferRequest::from_overrides(Some(16), Some(8), 64), BufferRequest::Exact(16));
        assert_eq!(BufferRequest::from_overrides(Some(16), None, 64), BufferRequest::Exact(16));
    }

    const MIB: usize = 1024 * 1024;

    #[test]
    fn a_doubled_reading_below_twice_the_request_is_a_cap() {
        // rmem_max 212992: an 8 MiB request reads back as 425984.
        assert_eq!(capped_size(8 * MIB, 425_984, true), Some(212_992));
        // Comparing the raw reading would call 425984 >= 400 KiB uncapped.
        assert_eq!(capped_size(400 * 1024, 425_984, true), Some(212_992));
    }

    #[test]
    fn a_doubled_reading_that_covers_the_request_is_not_a_cap() {
        assert_eq!(capped_size(MIB, 2 * MIB, true), None);
        // A tiny request rounded up to the kernel minimum is not a cap either.
        assert_eq!(capped_size(1024, 4608, true), None);
    }

    #[test]
    fn a_reading_taken_as_is_is_compared_directly() {
        assert_eq!(capped_size(8 * MIB, 8 * MIB, false), None);
        // macOS refusing the set keeps the old size.
        assert_eq!(capped_size(8 * MIB, 786_896, false), Some(786_896));
    }

    #[test]
    fn only_a_configured_size_is_reported_as_capped() {
        let reading = 425_984;
        assert_eq!(cap_to_report(BufferRequest::AtLeast(MIB), reading, true), None);
        assert_eq!(
            cap_to_report(BufferRequest::Exact(8 * MIB), reading, true),
            Some((8 * MIB, 212_992))
        );
        assert_eq!(cap_to_report(BufferRequest::Exact(MIB), 2 * MIB, true), None);
    }

    #[test]
    fn a_cap_is_reported_once_per_flag() {
        let recv = AtomicBool::new(false);
        let send = AtomicBool::new(false);
        assert!(report_cap(&recv, Direction::Receive, 8 * MIB, 212_992));
        assert!(!report_cap(&recv, Direction::Receive, 8 * MIB, 212_992), "second socket");
        assert!(
            report_cap(&send, Direction::Send, 8 * MIB, 212_992),
            "send is reported on its own"
        );
    }
}
