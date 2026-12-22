use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use log::{debug, info, warn};
use mio::{Events, Poll, Waker};

use crate::rtps::common::locator::tcp_locator_kind;
use crate::rtps::entities::participant::Participant;
use crate::rtps::task::discovery_traffic::discovery_unicast_listening_task::DiscoveryUnicastListeningTask;
use crate::rtps::task::user_traffic::user_unicast_listening_task::UserUnicastListeningTask;
use crate::rtps::transport::framing::FrameKind;
use crate::rtps::transport::plugin::{
    DeliveryKind, IncomingMessage, ListenLoopHandler, LoopWaker, MessageSource,
};
use crate::rtps::transport::socket::MAX_EVENTS;
use crate::rtps::transport::tcp::connection_registry::ConnectionRegistry;
use crate::rtps::transport::tcp::tcp_listener::TcpListener;
use crate::rtps::transport::tokens::ListenerToken;

pub(crate) struct StreamUnicastListeningTask {
    participant: Weak<Participant>,
    discovery_task: DiscoveryUnicastListeningTask,
    user_task: UserUnicastListeningTask,
    shutdown_waker: Arc<OnceLock<Arc<dyn LoopWaker>>>,
}

impl StreamUnicastListeningTask {
    pub(crate) fn new(participant: Arc<Participant>) -> Self {
        Self {
            participant: Arc::downgrade(&participant),
            discovery_task: DiscoveryUnicastListeningTask::new(Arc::clone(&participant)),
            user_task: UserUnicastListeningTask::new(participant),
            shutdown_waker: Arc::new(OnceLock::new()),
        }
    }

    pub(crate) fn set_shutdown_waker(&mut self, handle: Arc<OnceLock<Arc<dyn LoopWaker>>>) {
        self.shutdown_waker = handle;
    }

    pub(crate) fn stream_listening(&mut self, source: MessageSource) -> std::io::Result<()> {
        match source {
            MessageSource::Tcp { listener, shared } => self.listen_tcp(listener, shared),
            MessageSource::Loop(listen_loop) => {
                let _ = self.shutdown_waker.set(listen_loop.shutdown_waker());
                listen_loop.run(self)
            }
            MessageSource::Udp { .. } | MessageSource::Shm { .. } => {
                unreachable!("stream listening requires a stream message source")
            }
        }
    }

    fn listen_tcp(
        &mut self,
        mut listener: TcpListener,
        shared: Arc<ConnectionRegistry>,
    ) -> std::io::Result<()> {
        let participant = self
            .participant
            .upgrade()
            .ok_or_else(|| std::io::Error::other("Participant already dropped"))?;
        let mut poll = Poll::new()?;
        let mut events = Events::with_capacity(MAX_EVENTS);
        let waker = Arc::new(Waker::new(poll.registry(), ListenerToken::Shutdown.to_mio())?);
        let _ = self.shutdown_waker.set(Arc::clone(&waker) as Arc<dyn LoopWaker>);
        shared.set_self_delivery_waker(waker);
        let listener_token = match listener.register(poll.registry()) {
            Ok(token) => token,
            Err(error) => {
                shared.clear_self_delivery_waker();
                return Err(error);
            }
        };
        let poll_timeout = Duration::from_millis(100);

        info!("start stream unicast listening");
        loop {
            match poll.poll(&mut events, Some(poll_timeout)) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    shared.clear_self_delivery_waker();
                    let _ = listener.deregister_all(poll.registry());
                    return Err(error);
                }
            }

            if participant.is_terminated() {
                debug!("stream unicast listening loop is terminating");
                shared.clear_self_delivery_waker();
                let _ = listener.deregister_all(poll.registry());
                return Ok(());
            }

            listener.expire_connections(poll.registry(), Instant::now());
            listener.recheck_tls_peers(poll.registry());
            while let Some(message) = shared.try_receive_self_delivery() {
                if participant.is_terminated() {
                    shared.clear_self_delivery_waker();
                    let _ = listener.deregister_all(poll.registry());
                    return Ok(());
                }
                self.user_task.process_rtps_message(
                    message.data,
                    message.source,
                    tcp_locator_kind(&message.source.ip()),
                    participant.identity(),
                );
            }
            for token in listener.take_handed_over(poll.registry()) {
                self.read_connection(&mut listener, token, poll.registry());
            }
            for event in &events {
                let token = event.token();
                if token == listener_token {
                    if event.is_readable() {
                        if let Err(error) = listener.accept_ready(poll.registry()) {
                            shared.clear_self_delivery_waker();
                            let _ = listener.deregister_all(poll.registry());
                            return Err(error);
                        }
                    }
                    continue;
                }
                if token == ListenerToken::Shutdown.to_mio()
                    || !(event.is_readable() || event.is_writable())
                {
                    continue;
                }
                self.read_connection(&mut listener, token, poll.registry());
            }
        }
    }

    fn read_connection(
        &mut self,
        listener: &mut TcpListener,
        token: mio::Token,
        registry: &mio::Registry,
    ) {
        loop {
            match listener.get_message(token, registry) {
                Ok(Some(message)) => {
                    let locator_kind = tcp_locator_kind(&message.source.ip());

                    match message.kind {
                        FrameKind::Discovery => {
                            let _ = self.discovery_task.process_rtps_message(
                                message.data,
                                message.source,
                                locator_kind,
                                message.peer_identity,
                            );
                        }
                        FrameKind::UserData => {
                            self.user_task.process_rtps_message(
                                message.data,
                                message.source,
                                locator_kind,
                                message.peer_identity,
                            );
                        }
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    warn!("TCP connection read failed: {error}");
                    break;
                }
            }
        }
    }
}

impl ListenLoopHandler for StreamUnicastListeningTask {
    fn deliver(&mut self, kind: DeliveryKind, locator_kind: i32, message: IncomingMessage) {
        match kind {
            DeliveryKind::Discovery => {
                let _ = self.discovery_task.process_rtps_message(
                    message.data,
                    message.source,
                    locator_kind,
                    message.peer_identity,
                );
            }
            DeliveryKind::UserData => {
                self.user_task.process_rtps_message(
                    message.data,
                    message.source,
                    locator_kind,
                    message.peer_identity,
                );
            }
        }
    }

    fn keep_running(&self) -> bool {
        self.participant.upgrade().is_some_and(|participant| !participant.is_terminated())
    }
}
