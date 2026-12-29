use bytes::Bytes;

use crate::common::instance_handle::InstanceHandle;
use crate::rtps::common::guid::{Guid, GuidPrefix};
use crate::rtps::common::locator::{udp_locator_kind, LOCATOR_KIND_QUIC_V4, LOCATOR_KIND_TCP_V4};
use crate::rtps::common::rtps_error_code::{RtpsError, RtpsErrorCode, RtpsResult};
use crate::rtps::common::types::DomainId;
use crate::rtps::entities::entity::Entity;
use crate::rtps::entities::participant::Participant;
use crate::rtps::logic::message_processor::participant_message_processor::ParticipantMessageProcessor as _;
use crate::rtps::logic::message_processor::unicast_message_processor::UnicastMessageProcessor as _;
use crate::rtps::logic::sedp_logic::SedpLogic;
use crate::rtps::logic::spdp_logic::SpdpLogic;
use crate::rtps::messages::message_receiver::MessageReceiver;
use crate::rtps::transport::plugin::LoopWaker;
use crate::rtps::transport::plugin::MessageSource;
use crate::rtps::transport::socket::MAX_EVENTS;
use crate::rtps::transport::tls::identity::IDENTITY_LEN;
use crate::rtps::transport::tls::policy::TlsPolicyHandle;
use crate::rtps::transport::tokens::ListenerToken;
use crate::serialize::pl_cdr::InlineQosParameters;
use log::{debug, error, info, warn};
use mio::{Events, Interest, Poll, Waker};
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

pub(crate) struct DiscoveryUnicastListeningTask {
    guid_prefix: GuidPrefix,
    domain_id: DomainId,
    participant: Weak<Participant>,
    spdp_logic: Arc<Option<SpdpLogic>>,
    sedp_logic: Arc<Option<SedpLogic>>,
    shutdown_waker: Arc<OnceLock<Arc<dyn LoopWaker>>>,
    identity_required: bool,
    tls_policy: Option<Arc<TlsPolicyHandle>>,
}

impl DiscoveryUnicastListeningTask {
    pub(crate) fn new(participant: Arc<Participant>) -> Self {
        let (spdp_logic, sedp_logic, _) = participant.get_logics();
        let guid_prefix = participant.guid().prefix();
        let tls_policy = participant.tls_policy();
        let identity_required =
            tls_policy.as_ref().is_some_and(|policy| policy.config().verify_peer);
        let domain_id = participant.domain_id();
        Self {
            guid_prefix,
            domain_id,
            participant: Arc::downgrade(&participant),
            spdp_logic,
            sedp_logic,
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
            MessageSource::Shm { .. } => {
                unreachable!("Shm is only used by user-data unicast")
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
        info!("start discovery unicast listening (Udp)");
        let mut poll = Poll::new()?;
        let mut events = Events::with_capacity(MAX_EVENTS);

        let waker = Arc::new(Waker::new(poll.registry(), ListenerToken::Shutdown.to_mio())?);
        let _ = self.shutdown_waker.set(waker);

        let port = listener.socket().local_addr().unwrap().port();
        let token = ListenerToken::Udp(port).to_mio();
        poll.registry().register(listener.socket(), token, Interest::READABLE)?;
        info!("[DiscoveryUnicast] UDP listener registered on port {}", port);

        let participant = self
            .participant
            .upgrade()
            .ok_or_else(|| std::io::Error::other("Participant already dropped"))?;

        loop {
            match poll.poll(&mut events, Some(Duration::from_millis(100))) {
                Ok(()) => {}
                Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => {
                    warn!(
                        "Poll interrupted in discovery unicast listening task, continuing: {}",
                        e
                    );
                    continue;
                }
                Err(e) => return Err(e),
            }

            if participant.is_terminated() {
                debug!("Detected global termination flag, discovery unicast listening loop is terminating...");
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
                        let _ = self.process_rtps_message(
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

    pub(crate) fn process_rtps_message(
        &mut self,
        bytes: Bytes,
        from_addr: SocketAddr,
        locator_kind: i32,
        peer_identity: Option<[u8; IDENTITY_LEN]>,
    ) -> RtpsResult<()> {
        let mut message_receiver =
            MessageReceiver::new_with_locator_kind(self.guid_prefix, &from_addr, locator_kind);
        message_receiver.authenticate(
            self.identity_required,
            peer_identity,
            self.tls_policy.clone(),
        );
        let rtps_message = message_receiver.init(&bytes)?;

        // Ignore messages sent by myself
        if rtps_message.header.guid_prefix() == self.guid_prefix {
            debug!(
                "[DiscoveryUnicast] Filtering out self-sent message - guid_prefix: {}",
                Guid::guid_prefix_to_string(&self.guid_prefix)
            );
            return Ok(());
        }

        // Settle where the peer runs from its first datagram, whichever
        // announcement that one carries: a SEDP can arrive before any SPDP, and
        // what is derived from it is never revisited.
        if let Some(participant) = self.participant.upgrade() {
            let remote_prefix = rtps_message.header.guid_prefix();
            participant.remote_is_same_host(remote_prefix, Some(from_addr));
            if locator_kind == LOCATOR_KIND_QUIC_V4 {
                participant.note_quic_source(remote_prefix, from_addr);
            } else if locator_kind == LOCATOR_KIND_TCP_V4 {
                participant.note_tcp_source(remote_prefix, from_addr);
            }
        }

        // Check if this is an SPDP message (TCP mode sends SPDP via unicast)
        if self.is_spdp_message(&message_receiver) {
            let participant_proxy_data =
                message_receiver.extract_participant_proxy_data(self.domain_id);
            if let Some((participant_proxy_data, inline_qos_params)) = participant_proxy_data {
                let spdp_logic = self.spdp_logic.as_ref().as_ref().ok_or_else(|| {
                    RtpsError::new(RtpsErrorCode::DataNotSet, "SpdpLogic is not initialized")
                })?;

                let is_termination = inline_qos_params
                    .as_ref()
                    .and_then(|qos| qos.get_status_info())
                    .is_some_and(|status| status.disposed() || status.unregistered());

                let named_guid = if is_termination {
                    inline_qos_params
                        .as_ref()
                        .and_then(|qos| qos.get_key_hash())
                        .map(|key_hash| key_hash.to_guid())
                        .unwrap_or_else(|| participant_proxy_data.participant_guid())
                } else {
                    participant_proxy_data.participant_guid()
                };
                if !message_receiver.sender_owns(named_guid) {
                    return Err(message_receiver.unauthenticated(named_guid.prefix()));
                }

                if is_termination {
                    let terminated_participant_guid = InstanceHandle::from_guid(&named_guid);

                    if let Err(e) = spdp_logic.handle_participant_termination_message(
                        &terminated_participant_guid.to_guid(),
                    ) {
                        error!("Failed to handle participant termination message: {:?}", e);
                    }
                } else if let Err(e) =
                    spdp_logic.handle_discovered_participant_data(participant_proxy_data, from_addr)
                {
                    error!("[DiscoveryUnicast] Failed to handle SPDP data: {:?}", e);
                }
            }
            return Ok(());
        }

        // SEDP processing
        let participant = self.participant.upgrade().ok_or_else(|| {
            RtpsError::new(RtpsErrorCode::ArcUpgradeError, "Participant already dropped")
        })?;
        let mut sedp_logic = self
            .sedp_logic
            .as_ref()
            .as_ref()
            .ok_or_else(|| {
                RtpsError::new(RtpsErrorCode::DataNotSet, "SedpLogic is not initialized")
            })?
            .clone();

        sedp_logic.handle_rtps_message(message_receiver.clone())?;
        if let Some(mut wlp_logic) = participant.wlp_logic() {
            wlp_logic.handle_rtps_message(message_receiver)?;
        }
        Ok(())
    }

    /// Check if the RTPS message contains SPDP data (writer_id == SPDP_BUILTIN_PARTICIPANT_WRITER)
    fn is_spdp_message(&self, message_receiver: &MessageReceiver) -> bool {
        use crate::rtps::common::entity_id::EntityId;
        use crate::rtps::messages::message_receiver::TypedSubmessage;

        for submessage in message_receiver.parse_submessages() {
            if let TypedSubmessage::Data(_, data, _) = submessage {
                if data.writer_id == EntityId::SPDP_BUILTIN_PARTICIPANT_WRITER {
                    return true;
                }
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Arc;

    use bytes::Bytes;

    use super::DiscoveryUnicastListeningTask;
    use crate::rtps::common::guid::Guid;
    use crate::rtps::common::locator::{Locator, LOCATOR_KIND_TCP_V4};
    use crate::rtps::common::rtps_error_code::RtpsErrorCode;
    use crate::rtps::common::types::DomainId;
    use crate::rtps::entities::entity::Entity;
    use crate::rtps::entities::participant::Participant;
    use crate::rtps::logic::spdp_logic::SpdpLogic;
    use crate::rtps::task::sending_handler::SendingHandler;
    use crate::rtps::transport::plugin::{MessageSource, SendTarget, TransportPlugin};
    use crate::rtps::transport::socket::Socket;
    use crate::rtps::transport::tls::identity::IDENTITY_LEN;
    use crate::rtps::transport::tls::policy::TlsPolicyHandle;
    use crate::rtps::transport::tls::test_pki::{LeafSpec, TestCa};

    #[test]
    #[ignore]
    fn test_discovery_unicast_receive() {
        let domain_id: DomainId = 17;
        let _socket = Socket::new(domain_id);
        let _participant = Arc::new(Participant::new(
            domain_id,
            _socket.participant_id(),
            _socket.working_ips(),
            Vec::new(),
            Vec::new(),
        ));

        // TODO: create transport and take_discovery_source() to get MessageSource
        // let source = transport.take_discovery_source();
        // let mut task = DiscoveryUnicastListeningTask::new(participant);
        // let _ = task.unicast_listening(source);
    }

    struct NullTransport;

    impl TransportPlugin for NullTransport {
        fn send(&self, _data: &[u8], _target: &SendTarget) -> std::io::Result<()> {
            Ok(())
        }
        fn advertised_default_multicast_locators(
            &self,
            _groups: Vec<std::net::Ipv4Addr>,
        ) -> Vec<Locator> {
            Vec::new()
        }
        fn ensure_user_multicast_listener(
            &self,
            _group: std::net::Ipv4Addr,
        ) -> std::io::Result<()> {
            Ok(())
        }
        fn can_handle(&self, _locator: &Locator) -> bool {
            true
        }
        fn advertised_metatraffic_unicast_locators(&self) -> Vec<Locator> {
            Vec::new()
        }
        fn advertised_default_unicast_locators(&self) -> Vec<Locator> {
            Vec::new()
        }
        fn take_discovery_multicast_source(&self) -> Option<MessageSource> {
            None
        }
        fn take_discovery_unicast_source(&self) -> Option<MessageSource> {
            None
        }
        fn take_user_data_unicast_source(&self) -> Option<MessageSource> {
            None
        }
        fn port(&self) -> u16 {
            0
        }
        fn participant_id(&self) -> u32 {
            0
        }
        fn close(&self) {}
    }

    fn with_spdp_logic(participant: Participant) -> Arc<Participant> {
        let participant = Arc::new(participant);
        let transport: Arc<dyn TransportPlugin> = Arc::new(NullTransport);
        participant.set_spdp_logic(Arc::new(Some(SpdpLogic::new(
            participant.clone(),
            transport,
            Vec::new(),
        ))));
        participant.set_sedp_logic(Arc::new(None));
        participant.set_user_logic(Arc::new(None));
        participant
    }

    fn spdp_of(participant: &Arc<Participant>) -> Vec<u8> {
        let (spdp_logic, _, _) = participant.get_logics();
        let spdp_logic = spdp_logic.as_ref().as_ref().unwrap();
        spdp_logic.create_spdp_message().unwrap().unwrap().as_ref().clone()
    }

    #[test]
    fn an_spdp_announcing_another_participant_is_refused_and_reported() {
        const SENDER_IDENTITY: [u8; IDENTITY_LEN] = [1, 2, 3, 4, 5, 6];
        let dir = tempfile::tempdir().unwrap();
        let ca = TestCa::root("ca");
        let config = ca.issue(LeafSpec::named("receiver")).config(dir.path(), &[&ca]);
        let policy = Arc::new(TlsPolicyHandle::new(&config).unwrap());
        let from_addr: SocketAddr = "127.0.0.1:7410".parse().unwrap();

        let receiver = with_spdp_logic(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        receiver.set_tls_policy(Arc::clone(&policy));
        let mut task = DiscoveryUnicastListeningTask::new(receiver.clone());

        let sender_prefix = Guid::guid_prefix_from_identity(SENDER_IDENTITY);
        let sender = with_spdp_logic(Participant::with_guid_prefix(
            0,
            1,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            sender_prefix,
        ));
        let victim = with_spdp_logic(Participant::new(0, 2, Vec::new(), Vec::new(), Vec::new()));

        let mut forged = spdp_of(&victim);
        forged[8..20].copy_from_slice(&sender_prefix);
        let error = task
            .process_rtps_message(
                Bytes::from(forged),
                from_addr,
                LOCATOR_KIND_TCP_V4,
                Some(SENDER_IDENTITY),
            )
            .unwrap_err();
        assert_eq!(error.code, RtpsErrorCode::UnauthenticatedSource);
        assert_eq!(policy.take_forged_peers(), [from_addr]);

        SendingHandler::get_instance(receiver.clone(), Some(0));
        let honest = spdp_of(&sender);
        task.process_rtps_message(
            Bytes::from(honest),
            from_addr,
            LOCATOR_KIND_TCP_V4,
            Some(SENDER_IDENTITY),
        )
        .unwrap();
        assert!(policy.take_forged_peers().is_empty());

        SendingHandler::remove_map_guard(&receiver.guid());
    }
}
