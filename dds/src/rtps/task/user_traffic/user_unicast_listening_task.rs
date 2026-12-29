use bytes::Bytes;

use crate::rtps::common::guid::GuidPrefix;
use crate::rtps::common::locator::{udp_locator_kind, LOCATOR_KIND_SHM};
use crate::rtps::common::rtps_error_code::RtpsErrorCode;
use crate::rtps::entities::entity::Entity;
use crate::rtps::entities::participant::Participant;
use crate::rtps::logic::message_processor::unicast_message_processor::UnicastMessageProcessor as _;
use crate::rtps::logic::user_logic::UserLogic;
use crate::rtps::messages::message_receiver::MessageReceiver;
use crate::rtps::transport::plugin::LoopWaker;
use crate::rtps::transport::plugin::MessageSource;
use crate::rtps::transport::shm::shm_listener::ShmListener;
use crate::rtps::transport::socket::MAX_EVENTS;
use crate::rtps::transport::tls::identity::IDENTITY_LEN;
use crate::rtps::transport::tls::policy::TlsPolicyHandle;
use crate::rtps::transport::tokens::ListenerToken;
use log::{debug, error, info, warn};
use mio::{Events, Interest, Poll, Waker};
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

pub(crate) struct UserUnicastListeningTask {
    guid_prefix: GuidPrefix,
    participant: Weak<Participant>,
    user_logic: Arc<Option<UserLogic>>,
    shutdown_waker: Arc<OnceLock<Arc<dyn LoopWaker>>>,
    identity_required: bool,
    tls_policy: Option<Arc<TlsPolicyHandle>>,
}

impl UserUnicastListeningTask {
    pub(crate) fn new(participant: Arc<Participant>) -> Self {
        let (_, _, user_logic) = participant.get_logics();
        let guid_prefix = participant.guid().prefix();
        let tls_policy = participant.tls_policy();
        let identity_required =
            tls_policy.as_ref().is_some_and(|policy| policy.config().verify_peer);
        Self {
            guid_prefix,
            participant: Arc::downgrade(&participant),
            user_logic,
            shutdown_waker: Arc::new(OnceLock::new()),
            identity_required,
            tls_policy,
        }
    }

    pub(crate) fn set_shutdown_waker(&mut self, handle: Arc<OnceLock<Arc<dyn LoopWaker>>>) {
        self.shutdown_waker = handle;
    }

    pub(crate) fn unicast_listening(&mut self, source: MessageSource) -> std::io::Result<()> {
        match source {
            MessageSource::Udp { mut listener } => self.listen_mio_poll(&mut listener),
            MessageSource::Shm { mut listener, mut shm } => {
                self.listen_mio_poll_with_shm(&mut listener, &mut shm)
            }
            MessageSource::Tcp { .. } => {
                unreachable!("TCP is handled by the stream unicast listening task")
            }
            MessageSource::Loop(..) => {
                unreachable!(
                    "a transport-owned loop is handled by the stream unicast listening task"
                )
            }
        }
    }

    fn listen_mio_poll(
        &mut self,
        listener: &mut crate::rtps::transport::udp::udp_listener::UdpListener,
    ) -> std::io::Result<()> {
        info!("start user unicast listening (Udp)");
        let mut poll = Poll::new()?;
        let mut events = Events::with_capacity(MAX_EVENTS);

        let waker = Arc::new(Waker::new(poll.registry(), ListenerToken::Shutdown.to_mio())?);
        let _ = self.shutdown_waker.set(waker);

        let port = listener.socket().local_addr().unwrap().port();
        let token = ListenerToken::Udp(port).to_mio();
        poll.registry().register(listener.socket(), token, Interest::READABLE)?;
        info!("[UserUnicast] UDP listener registered on port {}", port);

        let participant = self
            .participant
            .upgrade()
            .ok_or_else(|| std::io::Error::other("Participant already dropped"))?;

        loop {
            match poll.poll(&mut events, Some(Duration::from_millis(100))) {
                Ok(()) => {}
                Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => {
                    warn!("Poll interrupted in user unicast listening task, continuing: {}", e);
                    continue;
                }
                Err(e) => return Err(e),
            }

            if participant.is_terminated() {
                debug!("Detected global termination flag, user traffic unicast listening loop is terminating...");
                let _ = poll.registry().deregister(listener.socket());
                return Ok(());
            }

            for event in events.iter() {
                if event.token() == token && event.is_readable() {
                    while let Some((buffer, from_addr)) = listener.get_message() {
                        if participant.is_terminated() {
                            debug!("Detected global termination flag during UDP processing");
                            let _ = poll.registry().deregister(listener.socket());
                            return Ok(());
                        }
                        self.process_rtps_message(
                            buffer,
                            from_addr,
                            udp_locator_kind(&from_addr.ip()),
                            None,
                        );
                    }
                }
            }
        }
    }

    fn listen_mio_poll_with_shm(
        &mut self,
        listener: &mut crate::rtps::transport::udp::udp_listener::UdpListener,
        shm: &mut ShmListener,
    ) -> std::io::Result<()> {
        info!("start user unicast listening (Udp + SHM)");
        let mut poll = Poll::new()?;
        let mut events = Events::with_capacity(MAX_EVENTS);

        let waker = Arc::new(Waker::new(poll.registry(), ListenerToken::Shutdown.to_mio())?);
        let _ = self.shutdown_waker.set(waker);

        let port = listener.socket().local_addr().unwrap().port();
        let token = ListenerToken::Udp(port).to_mio();
        poll.registry().register(listener.socket(), token, Interest::READABLE)?;
        info!("[UserUnicast] UDP listener registered on port {} (SHM enabled)", port);

        let participant = self
            .participant
            .upgrade()
            .ok_or_else(|| std::io::Error::other("Participant already dropped"))?;

        // Zero-timeout poll so SHM ring-buffer polling proceeds without waiting
        // on UDP events. Yield the CPU briefly when both sources are idle.
        let poll_timeout = Duration::from_nanos(0);

        loop {
            match poll.poll(&mut events, Some(poll_timeout)) {
                Ok(()) => {}
                Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => {
                    warn!("Poll interrupted in user unicast listening task, continuing: {}", e);
                    continue;
                }
                Err(e) => return Err(e),
            }

            if participant.is_terminated() {
                debug!("Detected global termination flag, user unicast (SHM) loop terminating...");
                let _ = poll.registry().deregister(listener.socket());
                return Ok(());
            }

            // Drain UDP unicast
            for event in events.iter() {
                if event.token() == token && event.is_readable() {
                    while let Some((buffer, from_addr)) = listener.get_message() {
                        if participant.is_terminated() {
                            let _ = poll.registry().deregister(listener.socket());
                            return Ok(());
                        }
                        self.process_rtps_message(
                            buffer,
                            from_addr,
                            udp_locator_kind(&from_addr.ip()),
                            None,
                        );
                    }
                }
            }

            // Drain SHM (no fd, polled directly)
            let mut shm_had_data = false;
            while let Some((buffer, from_addr)) = shm.get_message() {
                if participant.is_terminated() {
                    let _ = poll.registry().deregister(listener.socket());
                    return Ok(());
                }
                self.process_rtps_message(buffer, from_addr, LOCATOR_KIND_SHM, None);
                shm_had_data = true;
            }

            // Yield CPU briefly when both sources are idle to avoid 100% CPU.
            if !shm_had_data && events.is_empty() {
                std::thread::sleep(Duration::from_micros(10));
            }
        }
    }

    pub(crate) fn process_rtps_message(
        &mut self,
        bytes: Bytes,
        from_addr: SocketAddr,
        locator_kind: i32,
        peer_identity: Option<[u8; IDENTITY_LEN]>,
    ) {
        let mut message_receiver =
            MessageReceiver::new_with_locator_kind(self.guid_prefix, &from_addr, locator_kind);
        message_receiver.authenticate(
            self.identity_required,
            peer_identity,
            self.tls_policy.clone(),
        );
        if let Err(error) = message_receiver.init(&bytes) {
            if error.code != RtpsErrorCode::UnauthenticatedSource {
                error!("Failed to parse RTPS message from {:?}: {}", from_addr, error);
            }
            return;
        }
        let mut user_logic =
            self.user_logic.as_ref().as_ref().expect("UserLogic is not initialized").clone();

        if let Err(e) = user_logic.handle_rtps_message(message_receiver) {
            debug!("Failed to handle user RTPS message from {:?}: {:?}", from_addr, e);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::rtps::common::types::DomainId;
    use crate::rtps::entities::participant::Participant;
    use crate::rtps::transport::socket::Socket;

    #[test]
    #[ignore]
    fn test_user_unicast_receive() {
        let domain_id: DomainId = 17;
        let _socket = Socket::new(domain_id);
        let _participant = Arc::new(Participant::new(
            domain_id,
            _socket.participant_id(),
            _socket.working_ips(),
            Vec::new(),
            Vec::new(),
        ));

        // TODO: create transport and take_user_data_source() to get MessageSource
        // let source = transport.take_user_data_source();
        // let mut task = UserUnicastListeningTask::new(participant);
        // let _ = task.unicast_listening(source);
    }
}
