//! SEDP (Simple Endpoint Discovery Protocol) logic implementation.
//!
//! This module implements the SEDP protocol for discovering DataReaders and DataWriters.
//! SEDP announces local endpoints and processes endpoint announcements from remote
//! participants to enable reader-writer matching.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, Weak},
    thread::{self, JoinHandle},
    time::{Duration as StdDuration, Instant},
};

use log::{debug, error, warn};
use speedy::{Endianness, Writable};

use crate::rtps::transport::plugin::LoopWaker;
use crate::{
    common::{
        builtin::topic::{
            publication_builtin_topic_data::PublicationBuiltinTopicData,
            subscription_builtin_topic_data::SubscriptionBuiltinTopicData,
        },
        instance_handle::InstanceHandle,
    },
    dcps::infrastructure::status::StatusKind,
    infrastructure::qos_policy::{DurabilityQosPolicyKind, QosPolicyId, ReliabilityQosPolicyKind},
    rtps::{
        builtin::{
            builtin_endpoints::BuiltinEndpoints,
            data::{
                content_filtered_topic::ContentFilterProperty,
                discovered_data::{DiscoveredReaderData, DiscoveredWriterData},
                spdp_discovered_participant_data::SPDPDiscoveredParticipantData,
            },
        },
        common::{
            count_filter::should_accept_count,
            entity_id::EntityId,
            guid::{Guid, GuidPrefix},
            locator::{observed_quic_locators, observed_tcp_locators, same_host_locators, Locator},
            parameters::ParameterList,
            rtps_error_code::{RtpsError, RtpsErrorCode, RtpsResult},
            sequence::SequenceNumber,
            time::RtpsTime,
            types::ChangeKind,
        },
        entities::{
            entity::Entity,
            history::{
                cache_change::CacheChange, cache_change_pool::acquired_mut,
                history_cache::HistoryCache,
            },
            participant::Participant,
            qos::{check_qos_compatibility, check_qos_compatibility_with_policy_id},
            reader::{Reader, RemoteWriterInfo, StatefulReader, StatelessReader, WriterProxy},
            writer::{
                reader_locator::ReaderLocator, reader_proxy::ReaderProxy, StatefulWriter,
                StatelessWriter, Writer,
            },
        },
        logic::{
            common::{
                impl_multicast_thread_handler, impl_participant_accessor,
                impl_unicast_thread_handler, JoinAllThread, MulticastThreadHandler,
                ParticipantAccessor, UnicastThreadHandler,
            },
            data::builtin_endpoint_pair::BuiltinEndpointPair,
            message_processor::{
                participant_message_processor::ParticipantMessageProcessor,
                unicast_message_processor::UnicastMessageProcessor,
            },
        },
        messages::{
            header::Header,
            message_creator::MessageCreator,
            message_receiver::MessageReceiver,
            sedp_message::SEDPMessage,
            submessage_header::SubmessageHeader,
            submessages::{ack_nack::AckNack, data::Data, gap::Gap, heartbeat::Heartbeat},
        },
        task::{
            discovery_traffic::{
                discovery_multicast_listening_task::DiscoveryMulticastListeningTask,
                discovery_unicast_listening_task::DiscoveryUnicastListeningTask,
            },
            sending_handler::{MessageType, SendingHandler},
            stream_unicast_listening_task::StreamUnicastListeningTask,
        },
        transport::plugin::{MessageSource, SendTarget, TransportPlugin},
    },
    serialize::pl_cdr::InlineQosParameters,
    utils::timer::{timer_handler::TimerHandler, timer_id::TimerId},
    xtypes::{
        evaluate_structural_compatibility, SampleIdentity, TypeCompatibility, TypeIdentifier,
        TypeObject,
    },
};

enum MatchType {
    ReaderPublication,
    WriterSubscription,
}

enum BuiltinTopicData {
    Publication(PublicationBuiltinTopicData),
    Subscription(SubscriptionBuiltinTopicData),
}

/// Outcome of endpoint compatibility validation.
enum MatchDecision {
    Match,
    Reject(RtpsError),
    Defer,
}

const TYPE_LOOKUP_MATCH_TIMEOUT: StdDuration = StdDuration::from_secs(5);

/// First interval of the SEDP heartbeat to a remote; it backs off to `BUILTIN_SEDP_HB_PERIOD_MAX`.
pub(crate) const BUILTIN_SEDP_HB_PERIOD: StdDuration = StdDuration::from_millis(100);
const BUILTIN_SEDP_HB_PERIOD_MAX: StdDuration = StdDuration::from_millis(2000);
const BUILTIN_SEDP_HB_KEEPALIVE_PERIOD: StdDuration = StdDuration::from_secs(10);

/// `sedp_hb_attempts` value of a settled remote whose timer runs on the keepalive period.
const SEDP_HB_KEEPALIVE: u32 = 0;

/// How many of the first heartbeats to a silent remote also carry our SPDP announcement.
const SPDP_REPEAT_LIMIT: u32 = 4;

/// Heartbeat interval after `attempts` heartbeats: 100ms for the first five, then doubling
/// every second heartbeat up to 2s.
pub(crate) fn sedp_hb_interval(attempts: u32) -> StdDuration {
    let doublings = attempts.saturating_sub(5) / 2;
    BUILTIN_SEDP_HB_PERIOD.saturating_mul(1 << doublings.min(5)).min(BUILTIN_SEDP_HB_PERIOD_MAX)
}

#[derive(Clone)]
#[allow(dead_code)]
pub(crate) struct SedpLogic {
    participant: Weak<Participant>,
    builtin_endpoints: Arc<BuiltinEndpoints>,
    spdp_message: Option<Arc<Vec<u8>>>,
    transport: Arc<dyn TransportPlugin>,
    multicast_listening_handle: Arc<Mutex<Option<JoinHandle<()>>>>,
    unicast_listening_handle: Arc<Mutex<Option<JoinHandle<()>>>>,
    multicast_listening_waker: Arc<std::sync::OnceLock<Arc<dyn LoopWaker>>>,
    unicast_listening_waker: Arc<std::sync::OnceLock<Arc<dyn LoopWaker>>>,
    timer_handler: Arc<Mutex<TimerHandler>>,
    pub(crate) type_lookup_pending:
        Arc<Mutex<HashMap<SampleIdentity, (GuidPrefix, TypeIdentifier)>>>,
    deferred_type_matches: Arc<Mutex<HashMap<Guid, Instant>>>,
    /// (writer, reader) pairs already reported as type-inconsistent; re-matching must not
    /// count them again.
    reported_type_rejections: Arc<Mutex<HashSet<(Guid, Guid)>>>,
    /// (remote endpoint, topic name) already counted in the local Topic's INCONSISTENT_TOPIC.
    reported_inconsistent_topics: Arc<Mutex<HashSet<(Guid, String)>>>,
    /// Heartbeats sent per (remote, builtin writer) since it was armed.
    sedp_hb_attempts: Arc<dashmap::DashMap<(GuidPrefix, EntityId), u32>>,
}

impl SedpLogic {
    #[allow(clippy::too_many_arguments)]
    fn validate_endpoint_compatibility<L>(
        &self,
        local: &L,
        remote_guid: Guid,
        requested: &SubscriptionBuiltinTopicData,
        offered: &PublicationBuiltinTopicData,
        update_incompatible_qos: impl Fn(&L, QosPolicyId),
        update_incompatible_type: impl Fn(&L),
        update_inconsistent_topic: impl Fn(&L),
        who: &'static str, // for log
    ) -> MatchDecision {
        // TopicKind - reject if writer and reader disagree on keyed vs keyless
        let writer_keyed = offered.endpoint_guid().entity_kind().is_with_key();
        let reader_keyed = requested.endpoint_guid().entity_kind().is_with_key();
        if writer_keyed != reader_keyed {
            if self.first_inconsistent_topic(remote_guid, offered.topic_name()) {
                update_inconsistent_topic(local);
            }
            debug!(
                "[{}] TopicKind mismatch: writer keyed={}, reader keyed={}",
                who, writer_keyed, reader_keyed
            );
            return MatchDecision::Reject(RtpsError::new(
                RtpsErrorCode::TopicKindIncompatible,
                format!(
                    "[TopicKind mismatch: writer keyed={}, reader keyed={} :{}]",
                    writer_keyed, reader_keyed, who
                ),
            ));
        }

        // QoS
        if !check_qos_compatibility(requested, offered) {
            if let Some(pid) = check_qos_compatibility_with_policy_id(requested, offered) {
                update_incompatible_qos(local, pid);
            }
            return MatchDecision::Reject(RtpsError::new(
                RtpsErrorCode::QosIncompatible,
                format!("[QoS failed :{}]", who),
            ));
        }

        // Partition
        if !is_partition_compatible(&requested.partition().name, &offered.partition().name) {
            return MatchDecision::Reject(RtpsError::new(
                RtpsErrorCode::PartitionIncompatible,
                format!("[Partition failed :{}]", who),
            ));
        }

        // Type Compatibility (DDS-XTypes 7.6.3.4.2): resolve via registry, defer if unknown.
        // A failed check is an inconsistent topic on this side; both sides evaluate on their own.
        match self.evaluate_type_match(offered, requested, remote_guid) {
            MatchDecision::Reject(e) => {
                debug!(
                    "[{}] Type compatibility check failed: writer={:?}, reader={:?}",
                    who,
                    offered.type_identifier(),
                    requested.type_identifier()
                );
                if self.first_type_rejection(offered.endpoint_guid(), requested.endpoint_guid()) {
                    update_incompatible_type(local);
                }
                if self.first_inconsistent_topic(remote_guid, offered.topic_name()) {
                    update_inconsistent_topic(local);
                }
                MatchDecision::Reject(e)
            }
            decision => decision,
        }
    }

    /// True on the first rejection of a (writer, reader) pair. Re-matching after a TypeLookup
    /// reply or the deferred-match timer evaluates the pair again and must not report twice.
    fn first_type_rejection(&self, writer_guid: Guid, reader_guid: Guid) -> bool {
        self.reported_type_rejections
            .lock()
            .map(|mut set| set.insert((writer_guid, reader_guid)))
            .unwrap_or(true)
    }

    /// True on the first inconsistency of a remote endpoint on a topic, so several local
    /// endpoints of the same Topic count it once.
    fn first_inconsistent_topic(&self, remote_guid: Guid, topic_name: String) -> bool {
        self.reported_inconsistent_topics
            .lock()
            .map(|mut set| set.insert((remote_guid, topic_name)))
            .unwrap_or(true)
    }

    /// Drop the rejection records of an endpoint that is gone.
    pub(crate) fn forget_type_rejections(&self, endpoint_guid: Guid) {
        if let Ok(mut set) = self.reported_type_rejections.lock() {
            set.retain(|(w, r)| *w != endpoint_guid && *r != endpoint_guid);
        }
        if let Ok(mut set) = self.reported_inconsistent_topics.lock() {
            set.retain(|(remote, _)| *remote != endpoint_guid);
        }
    }

    fn evaluate_type_match(
        &self,
        offered: &PublicationBuiltinTopicData,
        requested: &SubscriptionBuiltinTopicData,
        remote_guid: Guid,
    ) -> MatchDecision {
        let w_id = offered.type_identifier();
        let r_id = requested.type_identifier();
        let tce = requested.type_consistency_enforcement();
        let names_equal = offered.type_name() == requested.type_name();

        // Without TypeInformation on both sides the type names decide.
        if (w_id.is_none() || r_id.is_none()) && !names_equal {
            return MatchDecision::Reject(RtpsError::new(
                RtpsErrorCode::QosIncompatible,
                "[Type name mismatch]",
            ));
        }

        let participant = match self.get_upgraded_participant() {
            Ok(p) => p,
            Err(_) => return MatchDecision::Defer,
        };
        let type_registry = participant.type_registry();
        let compat = match type_registry.read() {
            Ok(registry) => evaluate_structural_compatibility(
                w_id,
                r_id,
                offered.type_object(),
                requested.type_object(),
                tce,
                &*registry,
            ),
            Err(_) => return MatchDecision::Defer,
        };

        match compat {
            TypeCompatibility::Compatible => {
                self.clear_deferred(remote_guid);
                MatchDecision::Match
            }
            TypeCompatibility::Incompatible(e) => {
                self.clear_deferred(remote_guid);
                MatchDecision::Reject(RtpsError::new(
                    RtpsErrorCode::QosIncompatible,
                    format!("[Type compatibility failed: {e}]"),
                ))
            }
            TypeCompatibility::Indeterminate => {
                self.decide_deferred(remote_guid, tce.force_type_validation, names_equal)
            }
        }
    }

    fn decide_deferred(
        &self,
        remote_guid: Guid,
        force_validation: bool,
        names_equal: bool,
    ) -> MatchDecision {
        let now = Instant::now();
        let mut map = match self.deferred_type_matches.lock() {
            Ok(m) => m,
            Err(_) => return MatchDecision::Defer,
        };
        match map.get(&remote_guid).copied() {
            Some(started) => {
                if now.duration_since(started) < TYPE_LOOKUP_MATCH_TIMEOUT {
                    return MatchDecision::Defer;
                }
                map.remove(&remote_guid);
                drop(map);
                // The TypeObject never arrived: fall back to the type-name rule.
                if force_validation {
                    MatchDecision::Reject(RtpsError::new(
                        RtpsErrorCode::QosIncompatible,
                        "[Type resolution timed out with force_type_validation]",
                    ))
                } else if !names_equal {
                    MatchDecision::Reject(RtpsError::new(
                        RtpsErrorCode::QosIncompatible,
                        "[Type resolution timed out with different type names]",
                    ))
                } else {
                    MatchDecision::Match
                }
            }
            None => {
                map.insert(remote_guid, now);
                drop(map);
                self.register_deferred_match_timer(remote_guid);
                MatchDecision::Defer
            }
        }
    }

    fn clear_deferred(&self, remote_guid: Guid) {
        if let Ok(mut map) = self.deferred_type_matches.lock() {
            map.remove(&remote_guid);
        }
    }

    fn register_deferred_match_timer(&self, remote_guid: Guid) {
        let timer_id = TimerId::DeferredTypeMatch { remote_guid };
        let this = self.clone();
        let callback = move || this.re_match_resolved_types(remote_guid.prefix());
        if let Ok(timer_handler) = self.timer_handler.lock() {
            timer_handler.add_timer(timer_id, TYPE_LOOKUP_MATCH_TIMEOUT, false, callback);
        }
    }

    pub(crate) fn re_match_resolved_types(&self, remote_prefix: GuidPrefix) {
        let participant = match self.get_upgraded_participant() {
            Ok(p) => p,
            Err(_) => return,
        };

        // Snapshot first to avoid holding DashMap shard locks during matching.
        let pubs: Vec<(String, PublicationBuiltinTopicData)> = participant
            .remote_publications()
            .iter()
            .flat_map(|e| {
                e.value()
                    .iter()
                    .filter(|(g, _)| g.prefix() == remote_prefix)
                    .map(|(_, d)| (e.key().clone(), d.clone()))
                    .collect::<Vec<_>>()
            })
            .collect();
        for (topic, data) in pubs {
            for reader in participant.find_readers_from_topic_name(&topic) {
                let Some(lease) = participant
                    .find_reader_callback_lease_from_entity_id(reader.guid().entity_id())
                else {
                    continue;
                };
                self.match_reader_with_publication((*lease).clone(), data.clone());
            }
        }

        let subs: Vec<(String, SubscriptionBuiltinTopicData)> = participant
            .remote_subscriptions()
            .iter()
            .flat_map(|e| {
                e.value()
                    .iter()
                    .filter(|(g, _)| g.prefix() == remote_prefix)
                    .map(|(_, d)| (e.key().clone(), d.clone()))
                    .collect::<Vec<_>>()
            })
            .collect();
        for (topic, data) in subs {
            for writer in participant.find_writers_from_topic_name(&topic) {
                let Some(lease) = participant
                    .find_writer_callback_lease_from_entity_id(writer.guid().entity_id())
                else {
                    continue;
                };
                let _ = self.match_writer_with_subscription((*lease).clone(), data.clone());
            }
        }
    }
}

// DDS 1.4 2.2.3.13: an empty list is the default "" partition; either side may use fnmatch
// patterns, but two names that both contain wildcards never match.
fn is_partition_compatible(requested: &[String], offered: &[String]) -> bool {
    let default = [String::new()];
    let requested = if requested.is_empty() { &default[..] } else { requested };
    let offered = if offered.is_empty() { &default[..] } else { offered };
    requested.iter().any(|r| offered.iter().any(|o| partition_names_match(r, o)))
}

fn partition_names_match(a: &str, b: &str) -> bool {
    match (has_wildcard(a), has_wildcard(b)) {
        (false, false) => a == b,
        (true, false) => fnmatch(a, b),
        (false, true) => fnmatch(b, a),
        (true, true) => false,
    }
}

fn has_wildcard(name: &str) -> bool {
    let p: Vec<char> = name.chars().collect();
    let mut i = 0;
    while i < p.len() {
        match p[i] {
            '\\' => i += 1,
            '*' | '?' => return true,
            '[' if bracket_match(&p, i, '\0').is_some() => return true,
            _ => {}
        }
        i += 1;
    }
    false
}

// POSIX fnmatch with no flags: `*`, `?`, `[...]` (`!`/`^` negation, ranges) and `\` escapes.
fn fnmatch(pattern: &str, name: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let n: Vec<char> = name.chars().collect();
    let (mut pi, mut ni) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while ni < n.len() {
        if pi < p.len() {
            let step = match p[pi] {
                '*' => {
                    star = Some((pi + 1, ni));
                    pi += 1;
                    continue;
                }
                '?' => Some(1),
                '[' => match bracket_match(&p, pi, n[ni]) {
                    Some((true, next)) => Some(next - pi),
                    Some((false, _)) => None,
                    None => (n[ni] == '[').then_some(1),
                },
                '\\' if pi + 1 < p.len() => (p[pi + 1] == n[ni]).then_some(2),
                c => (c == n[ni]).then_some(1),
            };
            if let Some(len) = step {
                pi += len;
                ni += 1;
                continue;
            }
        }
        match star {
            Some((sp, sn)) => {
                pi = sp;
                ni = sn + 1;
                star = Some((sp, sn + 1));
            }
            None => return false,
        }
    }
    p[pi..].iter().all(|&c| c == '*')
}

// Matches `ch` against the bracket expression opening at `p[start]`.
// Returns (matched, index past `]`), or None when the bracket is not closed.
fn bracket_match(p: &[char], start: usize, ch: char) -> Option<(bool, usize)> {
    let mut i = start + 1;
    let negated = matches!(p.get(i), Some('!' | '^'));
    if negated {
        i += 1;
    }
    let mut matched = false;
    let mut first = true;
    loop {
        let mut lo = *p.get(i)?;
        if lo == ']' && !first {
            return Some((matched != negated, i + 1));
        }
        first = false;
        if lo == '\\' {
            i += 1;
            lo = *p.get(i)?;
        }
        if p.get(i + 1) == Some(&'-') && p.get(i + 2).is_some_and(|&c| c != ']') {
            let mut hi = p[i + 2];
            i += 3;
            if hi == '\\' {
                hi = *p.get(i)?;
                i += 1;
            }
            matched |= lo <= ch && ch <= hi;
        } else {
            matched |= lo == ch;
            i += 1;
        }
    }
}

/// Initialization
impl SedpLogic {
    pub(crate) fn new(participant: Arc<Participant>, transport: Arc<dyn TransportPlugin>) -> Self {
        let builtin_endpoints = participant.builtin_endpoints();
        let timer_handler = TimerHandler::get_instance(participant.guid().prefix());
        Self {
            participant: Arc::downgrade(&participant),
            builtin_endpoints,
            spdp_message: None,
            transport,
            multicast_listening_handle: Arc::new(Mutex::new(None)),
            unicast_listening_handle: Arc::new(Mutex::new(None)),
            multicast_listening_waker: Arc::new(std::sync::OnceLock::new()),
            unicast_listening_waker: Arc::new(std::sync::OnceLock::new()),
            timer_handler,
            type_lookup_pending: Arc::new(Mutex::new(HashMap::new())),
            deferred_type_matches: Arc::new(Mutex::new(HashMap::new())),
            reported_type_rejections: Arc::new(Mutex::new(HashSet::new())),
            reported_inconsistent_topics: Arc::new(Mutex::new(HashSet::new())),
            sedp_hb_attempts: Arc::new(dashmap::DashMap::new()),
        }
    }

    /// Whether each discovered peer needs our SPDP on its own timer, besides the periodic
    /// announcement.
    pub(crate) fn repeats_spdp_to_each_peer(&self) -> bool {
        !self.transport.announces_to_each_known_peer()
    }

    pub(crate) fn wake_listening_threads(&self) {
        if let Some(waker) = self.multicast_listening_waker.get() {
            let _ = waker.wake();
        }
        if let Some(waker) = self.unicast_listening_waker.get() {
            let _ = waker.wake();
        }
    }

    #[allow(clippy::clone_on_copy)]
    pub(crate) fn start_sedp(
        &self,
        discovery_multicast_source: Option<MessageSource>,
        discovery_unicast_source: Option<MessageSource>,
        stream_source: Option<MessageSource>,
    ) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;

        let participant_guid = participant.guid().clone();

        // multicast listening (only if transport provides a multicast source)
        if let Some(multicast_source) = discovery_multicast_source {
            let mut discovery_multicast_listening_task =
                DiscoveryMulticastListeningTask::new(participant.clone());
            discovery_multicast_listening_task
                .set_shutdown_waker(self.multicast_listening_waker.clone());

            let mc_guid = participant_guid;
            let multicast_handle = thread::Builder::new()
                .name("int2-rx-disc-mc".to_string())
                .spawn(move || {
                    {
                        use crate::rtps::task::thread_monitor::ThreadMonitor;
                        ThreadMonitor::register_current_thread_name_with_guid_prefix(
                            "int2-rx-disc-mc",
                            mc_guid.prefix(),
                        );
                    }

                    let _ =
                        discovery_multicast_listening_task.multicast_listening(multicast_source);
                    {
                        use crate::rtps::task::thread_monitor::ThreadMonitor;
                        ThreadMonitor::remove_map_guard();
                    }
                    debug!("discovery multicast listening thread finished");
                })
                .expect("Failed to create discovery multicast listening thread");

            if let Ok(mut handle_guard) = self.multicast_listening_handle.lock() {
                *handle_guard = Some(multicast_handle);
            }
        }

        if let Some(stream_source) = stream_source {
            let mut stream_unicast_listening_task =
                StreamUnicastListeningTask::new(participant.clone());
            stream_unicast_listening_task.set_shutdown_waker(self.unicast_listening_waker.clone());

            let stream_guid = participant_guid;
            let stream_handle = thread::Builder::new()
                .name("int2-rx-stream".to_string())
                .spawn(move || {
                    {
                        use crate::rtps::task::thread_monitor::ThreadMonitor;
                        ThreadMonitor::register_current_thread_name_with_guid_prefix(
                            "int2-rx-stream",
                            stream_guid.prefix(),
                        );
                    }

                    let _ = stream_unicast_listening_task.stream_listening(stream_source);
                    {
                        use crate::rtps::task::thread_monitor::ThreadMonitor;
                        ThreadMonitor::remove_map_guard();
                    }
                    debug!("stream unicast listening thread finished");
                })
                .expect("Failed to create stream unicast listening thread");

            if let Ok(mut handle_guard) = self.unicast_listening_handle.lock() {
                *handle_guard = Some(stream_handle);
            }
        } else if let Some(unicast_source) = discovery_unicast_source {
            let mut discovery_unicast_listening_task =
                DiscoveryUnicastListeningTask::new(participant.clone());
            discovery_unicast_listening_task
                .set_shutdown_waker(self.unicast_listening_waker.clone());

            let unicast_guid = participant_guid;
            let unicast_handle = thread::Builder::new()
                .name("int2-rx-disc-uc".to_string())
                .spawn(move || {
                    {
                        use crate::rtps::task::thread_monitor::ThreadMonitor;
                        ThreadMonitor::register_current_thread_name_with_guid_prefix(
                            "int2-rx-disc-uc",
                            unicast_guid.prefix(),
                        );
                    }

                    let _ = discovery_unicast_listening_task.unicast_listening(unicast_source);
                    {
                        use crate::rtps::task::thread_monitor::ThreadMonitor;
                        ThreadMonitor::remove_map_guard();
                    }
                    debug!("discovery unicast listening thread finished");
                })
                .expect("Failed to create discovery unicast listening thread");

            if let Ok(mut handle_guard) = self.unicast_listening_handle.lock() {
                *handle_guard = Some(unicast_handle);
            }
        }

        Ok(())
    }
}

/// Endpoint Matching
impl SedpLogic {
    pub(crate) fn match_writer_with_subscription(
        &self,
        writer: Arc<dyn Writer + Send + Sync>,
        subscription_builtin_topic_data: SubscriptionBuiltinTopicData,
    ) -> RtpsResult<()> {
        let reader_guid = subscription_builtin_topic_data.endpoint_guid();

        let match_result = self.match_endpoint(
            MatchType::WriterSubscription,
            writer.as_any(),
            BuiltinTopicData::Subscription(subscription_builtin_topic_data),
            false,
        );

        // An ignore_subscription concurrent with this match finds nothing to unmatch.
        let participant = self.get_upgraded_participant()?;
        if participant.is_subscription_ignored(reader_guid) {
            debug!("SEDP Logic: unmatching ignored subscription {}", reader_guid);
            participant.cleanup_remote_reader_by_guid(reader_guid)?;
        }

        match_result
    }

    pub(crate) fn match_reader_with_publication(
        &self,
        reader: Arc<dyn Reader + Send + Sync>,
        publication_builtin_topic_data: PublicationBuiltinTopicData,
    ) {
        let writer_guid = publication_builtin_topic_data.endpoint_guid();

        let _ = self.match_endpoint(
            MatchType::ReaderPublication,
            reader.as_any(),
            BuiltinTopicData::Publication(publication_builtin_topic_data),
            false,
        );

        // An ignore_publication concurrent with this match finds nothing to unmatch.
        let Ok(participant) = self.get_upgraded_participant() else {
            return;
        };

        if participant.is_publication_ignored(writer_guid) {
            debug!("SEDP Logic: unmatching ignored publication {}", writer_guid);
            let _ = participant.cleanup_remote_writer_by_guid(writer_guid);
        }
    }

    fn match_endpoint(
        &self,
        match_type: MatchType,
        endpoint: &dyn std::any::Any,
        builtin_topic_data: BuiltinTopicData,
        skip_cross_match: bool, // To prevent infinite recursion during cross-matching
    ) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;

        match (match_type, builtin_topic_data) {
            (MatchType::ReaderPublication, BuiltinTopicData::Publication(mut publication_data)) => {
                if let Some(stateful_reader) = endpoint.downcast_ref::<StatefulReader>() {
                    self.handle_empty_locator_lists_for_publication(
                        &mut publication_data,
                        &participant,
                    );

                    if let Err(e) = self.handle_stateful_reader_publication(
                        stateful_reader,
                        publication_data.clone(),
                    ) {
                        debug!("match_endpoint failed: {:?}", e);
                    }

                    // Match for local endpoints only if not skipped
                    if !skip_cross_match {
                        self.check_if_local_and_cross_match(
                            publication_data.endpoint_guid(),
                            BuiltinTopicData::Subscription(
                                stateful_reader.subscription_builtin_topic_data()?,
                            ),
                        )?;
                    }
                } else if let Some(stateless_reader) = endpoint.downcast_ref::<StatelessReader>() {
                    self.handle_empty_locator_lists_for_publication(
                        &mut publication_data,
                        &participant,
                    );

                    if let Err(e) = self.handle_stateless_reader_publication(
                        stateless_reader,
                        publication_data.clone(),
                    ) {
                        debug!("match_endpoint failed: {:?}", e);
                    }

                    // Match for local endpoints only if not skipped
                    if !skip_cross_match {
                        self.check_if_local_and_cross_match(
                            publication_data.endpoint_guid(),
                            BuiltinTopicData::Subscription(
                                stateless_reader.subscription_builtin_topic_data()?,
                            ),
                        )?;
                    }
                } else {
                    warn!("SEDP Logic: reader is not StatefulReader or StatelessReader");
                    return Err(RtpsError::new(
                        RtpsErrorCode::DowncastError,
                        "Unknown reader type",
                    ));
                }

                Ok(())
            }
            (
                MatchType::WriterSubscription,
                BuiltinTopicData::Subscription(mut subscription_data),
            ) => {
                if let Some(stateful_writer) = endpoint.downcast_ref::<StatefulWriter>() {
                    self.handle_empty_locator_lists(&mut subscription_data, &participant);

                    if let Err(e) = self.handle_stateful_writer_subscription(
                        stateful_writer,
                        subscription_data.clone(),
                    ) {
                        debug!("match_endpoint failed: {:?}", e);
                    }

                    // Match for local endpoints only if not skipped
                    if !skip_cross_match {
                        self.check_if_local_and_cross_match(
                            subscription_data.endpoint_guid(),
                            BuiltinTopicData::Publication(
                                stateful_writer.publication_builtin_topic_data()?,
                            ),
                        )?;
                    }
                } else if let Some(stateless_writer) = endpoint.downcast_ref::<StatelessWriter>() {
                    self.handle_empty_locator_lists(&mut subscription_data, &participant);

                    if let Err(e) = self.handle_stateless_writer_subscription(
                        stateless_writer,
                        subscription_data.clone(),
                    ) {
                        debug!("match_endpoint failed: {:?}", e);
                    }

                    // Match for local endpoints only if not skipped
                    if !skip_cross_match {
                        self.check_if_local_and_cross_match(
                            subscription_data.endpoint_guid(),
                            BuiltinTopicData::Publication(
                                stateless_writer.publication_builtin_topic_data()?,
                            ),
                        )?;
                    }
                } else {
                    warn!(
                        "SEDP Logic: Unknown writer type, cannot determine subscription handling"
                    );
                    return Err(RtpsError::new(
                        RtpsErrorCode::DowncastError,
                        "Unknown writer type",
                    ));
                }
                Ok(())
            }
            _ => Err(RtpsError::new(
                RtpsErrorCode::DowncastError,
                "Mismatched direction and data type",
            )),
        }
    }

    fn check_if_local_and_cross_match(
        &self,
        endpoint_guid: Guid,
        builtin_topic_data: BuiltinTopicData,
    ) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;

        if participant.guid().prefix() != endpoint_guid.prefix() {
            debug!("Not local endpoint, skipping matching for GUID: {}", endpoint_guid);
            return Ok(());
        }

        debug!("Local endpoint detected, proceeding to match for GUID: {}", endpoint_guid);
        if let BuiltinTopicData::Publication(publication_builtin_topic_data) = builtin_topic_data {
            let local_reader_lease = participant
                .find_reader_callback_lease_from_entity_id(endpoint_guid.entity_id())
                .ok_or_else(|| {
                    RtpsError::new(
                        RtpsErrorCode::RtpsEntityNotFound,
                        "Local reader should exist since it was found on remote_subscriptions()",
                    )
                })?;

            self.match_endpoint(
                MatchType::ReaderPublication,
                local_reader_lease.as_any(),
                BuiltinTopicData::Publication(publication_builtin_topic_data),
                true,
            )?;
        } else if let BuiltinTopicData::Subscription(subscription_builtin_topic_data) =
            builtin_topic_data
        {
            let local_writer_lease = participant
                .find_writer_callback_lease_from_entity_id(endpoint_guid.entity_id())
                .ok_or_else(|| {
                    RtpsError::new(
                        RtpsErrorCode::RtpsEntityNotFound,
                        "Local writer should exist since it was found on remote_subscriptions()",
                    )
                })?;

            self.match_endpoint(
                MatchType::WriterSubscription,
                local_writer_lease.as_any(),
                BuiltinTopicData::Subscription(subscription_builtin_topic_data),
                true,
            )?;
        }

        Ok(())
    }
}

/// Subscription Handling (Local Writer <-> Remote Reader)
impl SedpLogic {
    fn handle_subscription_builtin_topic_data(
        &self,
        subscription_builtin_topic_data: SubscriptionBuiltinTopicData,
        inline_qos_params: Option<ParameterList>,
        content_filter: Option<ContentFilterProperty>,
    ) -> RtpsResult<()> {
        let topic_name = subscription_builtin_topic_data.topic_name();
        let endpoint_guid = subscription_builtin_topic_data.endpoint_guid();

        let participant = self.get_upgraded_participant()?;

        // If STATUS_INFO indicates disposed or unregistered, remove remote reader and return early
        if let Some(inline_qos_params) = inline_qos_params {
            if let Some(status_info) = inline_qos_params.get_status_info() {
                if status_info.disposed() || status_info.unregistered() {
                    debug!("Received Data(r[UD])");

                    // Terminating endpoint provides GUID via KeyHash, but sometimes sends DATA message without SerializedData payload
                    let terminated_reader_guid =
                        if let Some(key_hash) = inline_qos_params.get_key_hash() {
                            key_hash.to_guid()
                        } else {
                            endpoint_guid
                        };

                    participant.fire_endpoint_discovery(
                        &crate::rtps::entities::participant::EndpointDiscoveryEvent::ReaderDisposed(
                            terminated_reader_guid,
                        ),
                    );
                    participant
                        .cleanup_resources_for_remote_reader(terminated_reader_guid, &topic_name)?;
                    return Ok(());
                }
            } else {
                debug!("ALIVE SubscriptionBuiltinTopicData, no STATUS_INFO parameter found");
            }
        }

        // Publish the announcement before looking for local writers.
        //
        // `DcpsBridge::create_rtps_writer` registers the new writer in the
        // participant store and only then scans `remote_subscriptions()` for the
        // topic. Both paths therefore publish their own fact before reading the
        // other's, which guarantees at least one of them sees the other and the
        // pair gets matched. Looking up local writers *before* storing would
        // break that guarantee: a writer registered after the lookup below would
        // scan `remote_subscriptions()` before this entry lands, and neither side
        // would match. SEDP announces an endpoint once, so nothing repairs it.
        participant
            .remote_subscriptions()
            .entry(topic_name.clone())
            .or_default()
            .insert(endpoint_guid, subscription_builtin_topic_data.clone());

        participant.fire_endpoint_discovery(
            &crate::rtps::entities::participant::EndpointDiscoveryEvent::ReaderAlive(
                subscription_builtin_topic_data.clone(),
            ),
        );

        // First try to find local writer using exact match (find_writer_from_entry)
        // If no exact match, try finding writer using domain ID and topic name only
        let writers = participant.find_writers_from_topic_name(&topic_name);

        if !writers.is_empty() {
            for writer in writers {
                let Some(writer_lease) = participant
                    .find_writer_callback_lease_from_entity_id(writer.guid().entity_id())
                else {
                    continue;
                };
                let writer = &*writer_lease;

                let subscription_result = self.match_writer_with_subscription(
                    writer.clone(),
                    subscription_builtin_topic_data.clone(),
                );

                // Apply content filter if present (only for stateful writer and if subscription handling succeeded)
                if let Ok(()) = subscription_result {
                    if let Some(ref filter) = content_filter {
                        if let Some(_stateful_writer) =
                            writer.as_any().downcast_ref::<StatefulWriter>()
                        {
                            self.apply_content_filter_to_reader_proxy(
                                _stateful_writer,
                                endpoint_guid,
                                filter,
                            );
                        }
                    }
                }
            }
        } else {
            debug!(
                "SEDP Logic: No local writer found for topic '{}', buffering remote reader",
                topic_name
            );
        }

        Self::register_discovered_type(
            &participant,
            subscription_builtin_topic_data.type_identifier(),
            subscription_builtin_topic_data.type_object(),
        );
        self.maybe_request_discovered_type(
            endpoint_guid.prefix(),
            subscription_builtin_topic_data.type_identifier(),
            subscription_builtin_topic_data.type_object().is_some(),
        );

        Ok(())
    }

    #[allow(clippy::option_map_unit_fn)]
    pub(crate) fn handle_stateful_writer_subscription(
        &self,
        writer: &StatefulWriter,
        subscription_builtin_topic_data: SubscriptionBuiltinTopicData,
    ) -> RtpsResult<()> {
        let endpoint_guid = subscription_builtin_topic_data.endpoint_guid();

        if writer.matched_reader_is_matched(endpoint_guid) {
            // Check QoS compatibility in case of QoS change of writer itself or remote reader
            if let MatchDecision::Reject(e) = self.validate_endpoint_compatibility(
                writer,
                endpoint_guid,
                &subscription_builtin_topic_data,
                &writer.publication_builtin_topic_data()?,
                |w, pid| w.update_offered_incompatible_qos_status(pid),
                |w| w.update_offered_incompatible_type_status(),
                |w| w.update_status(StatusKind::INCONSISTENT_TOPIC, None),
                "writer->reader",
            ) {
                // Incompatible - remove matching
                debug!(
                    "QoS changed for remote reader {}, now incompatible - removing matching",
                    endpoint_guid
                );
                writer
                    .reader_proxies()
                    .lock()
                    .map_err(|lock_err| {
                        RtpsError::new(
                            RtpsErrorCode::LockError,
                            format!("Failed to lock ReaderProxies: {}", lock_err),
                        )
                    })?
                    .retain(|reader_proxy| reader_proxy.remote_reader_guid() != endpoint_guid);

                writer.update_publication_matched_status(
                    -1,
                    InstanceHandle::from_guid(&endpoint_guid),
                );
                return Err(e);
            }

            // Still compatible - update builtin_topic_data just in case QoS has changed
            // it is idempotent behavior
            if !writer
                .matched_reader_lookup(endpoint_guid)
                .ok_or(RtpsError::new(
                    RtpsErrorCode::MatchedEntityNotFound,
                    "There is no reader proxy for writer",
                ))?
                .subscription_builtin_topic_data()
                .changeable_qos_equals(&subscription_builtin_topic_data)
            {
                debug!(
                    "Syncing subscription_builtin_topic_data for compatible remote reader {}",
                    endpoint_guid
                );
                writer
                    .reader_proxies()
                    .lock()
                    .map_err(|e| {
                        RtpsError::new(
                            RtpsErrorCode::LockError,
                            format!("Failed to lock ReaderProxies: {}", e),
                        )
                    })?
                    .iter_mut()
                    .find(|proxy| proxy.remote_reader_guid() == endpoint_guid)
                    .map(|proxy| {
                        proxy.set_subscription_builtin_topic_data(subscription_builtin_topic_data)
                    });
            }

            return Ok(());
        }

        match self.validate_endpoint_compatibility(
            writer,
            endpoint_guid,
            &subscription_builtin_topic_data,
            &writer.publication_builtin_topic_data()?,
            |w, pid| w.update_offered_incompatible_qos_status(pid),
            |w| w.update_offered_incompatible_type_status(),
            |w| w.update_status(StatusKind::INCONSISTENT_TOPIC, None),
            "writer->reader",
        ) {
            MatchDecision::Match => {}
            MatchDecision::Defer => return Ok(()),
            MatchDecision::Reject(e) => return Err(e),
        }

        let is_volatile =
            subscription_builtin_topic_data.durability().kind == DurabilityQosPolicyKind::Volatile;
        let is_best_effort = subscription_builtin_topic_data.reliability().kind
            == ReliabilityQosPolicyKind::BestEffort;

        // For reliable volatile readers, last irrelevant SN is last change SN to avoid resending old changes
        let last_irrelevant_sn = if is_volatile {
            writer.last_change_sequence_number()
        } else {
            SequenceNumber::new(0, 0)
        };

        // For best-effort volatile readers, simply use hightest sent change SN to avoid resending old changes
        let highest_sent_change_sn = if is_volatile && is_best_effort {
            writer.last_change_sequence_number()
        } else {
            SequenceNumber::UNKNOWN
        };

        let reader_proxy = ReaderProxy::new(
            subscription_builtin_topic_data.endpoint_guid(),
            subscription_builtin_topic_data.endpoint_guid().entity_id(),
            self.endpoint_unicast_locators(
                subscription_builtin_topic_data.unicast_locator_list(),
                endpoint_guid.prefix(),
            ),
            subscription_builtin_topic_data.multicast_locator_list(),
            highest_sent_change_sn,
            SequenceNumber::UNKNOWN,
            false,
            true,
            subscription_builtin_topic_data.clone(),
            last_irrelevant_sn,
        );

        // A concurrent caller may have matched this reader between the
        // `matched_reader_is_matched` check above and here; if so the proxy is
        // already in place and the match must not be applied a second time.
        if !writer.matched_reader_add(reader_proxy) {
            return Ok(());
        }

        let writer_guid = writer.guid();
        if writer_guid.entity_id().entity_kind().is_user_defined() {
            let participant = self.get_upgraded_participant()?;
            if let Some(wlp_logic) = participant.wlp_logic() {
                let _ = wlp_logic.register_asserting_writer(writer_guid, writer.liveliness()?);
            }
        }

        writer.update_publication_matched_status(
            1,
            InstanceHandle::from_guid(&subscription_builtin_topic_data.endpoint_guid()),
        );

        if subscription_builtin_topic_data.reliability().kind == ReliabilityQosPolicyKind::Reliable
        {
            self.register_preemptive_heartbeat_timer(
                writer,
                subscription_builtin_topic_data.endpoint_guid(),
            )?;

            // Restart the stopped periodic heartbeat so the new reader can recover history
            if !writer.heartbeat_timer_running()
                && writer.last_change_sequence_number() > SequenceNumber::new(0, 0)
            {
                debug!(
                    "Restarting periodic heartbeat of writer {} for late-joining reader {}",
                    writer.guid(),
                    subscription_builtin_topic_data.endpoint_guid()
                );
                writer.register_periodic_heartbeat_timer_after_delay(writer.heartbeat_period())?;
            }
        }

        Ok(())
    }

    #[allow(clippy::option_map_unit_fn)]
    pub(crate) fn handle_stateless_writer_subscription(
        &self,
        writer: &StatelessWriter,
        subscription_builtin_topic_data: SubscriptionBuiltinTopicData,
    ) -> RtpsResult<()> {
        debug!("SEDP Logic: SubscriptionBuiltinTopicData is not reliable");
        let endpoint_guid = subscription_builtin_topic_data.endpoint_guid();

        if writer.matched_reader_is_matched(endpoint_guid) {
            // Check QoS compatibility in case of QoS change of writer itself or remote reader
            if let MatchDecision::Reject(e) = self.validate_endpoint_compatibility(
                writer,
                endpoint_guid,
                &subscription_builtin_topic_data,
                &writer.publication_builtin_topic_data()?,
                |w, pid| w.update_offered_incompatible_qos_status(pid),
                |w| w.update_offered_incompatible_type_status(),
                |w| w.update_status(StatusKind::INCONSISTENT_TOPIC, None),
                "writer->reader",
            ) {
                // Incompatible - remove matching
                debug!(
                    "QoS changed for remote reader {}, now incompatible - removing matching",
                    endpoint_guid
                );
                writer
                    .reader_locator()
                    .lock()
                    .map_err(|lock_err| {
                        RtpsError::new(
                            RtpsErrorCode::LockError,
                            format!("Failed to lock ReaderLocator: {}", lock_err),
                        )
                    })?
                    .retain(|reader_locator| reader_locator.remote_reader_guid() != endpoint_guid);

                writer.update_publication_matched_status(
                    -1,
                    InstanceHandle::from_guid(&endpoint_guid),
                );
                error!("StatelessWriter compatibility error -> {}", e);
                return Err(e);
            }

            // Still compatible - update builtin_topic_data just in case QoS has changed
            // it is idempotent behavior
            if !writer
                .matched_reader_lookup(endpoint_guid)
                .ok_or(RtpsError::new(
                    RtpsErrorCode::MatchedEntityNotFound,
                    "There is no reader proxy for writer",
                ))?
                .subscription_builtin_topic_data()
                .changeable_qos_equals(&subscription_builtin_topic_data)
            {
                debug!(
                    "Syncing subscription_builtin_topic_data for compatible remote reader {}",
                    endpoint_guid
                );
                writer
                    .reader_locator()
                    .lock()
                    .map_err(|e| {
                        RtpsError::new(
                            RtpsErrorCode::LockError,
                            format!("Failed to lock ReaderLocator: {}", e),
                        )
                    })?
                    .iter_mut()
                    .find(|locator| locator.remote_reader_guid() == endpoint_guid)
                    .map(|locator| {
                        locator.set_subscription_builtin_topic_data(subscription_builtin_topic_data)
                    });
            }

            return Ok(());
        }

        match self.validate_endpoint_compatibility(
            writer,
            endpoint_guid,
            &subscription_builtin_topic_data,
            &writer.publication_builtin_topic_data()?,
            |w, pid| w.update_offered_incompatible_qos_status(pid),
            |w| w.update_offered_incompatible_type_status(),
            |w| w.update_status(StatusKind::INCONSISTENT_TOPIC, None),
            "writer->reader",
        ) {
            MatchDecision::Match => {}
            MatchDecision::Defer => return Ok(()),
            MatchDecision::Reject(e) => {
                error!("StatelessWriter compatibility error -> {}", e);
                return Err(e);
            }
        }

        let mut highest_sent_change_sn = None;

        // For Volatile, assume CacheChanges before matching were already sent, so don't resend
        if subscription_builtin_topic_data.durability().kind == DurabilityQosPolicyKind::Volatile {
            highest_sent_change_sn = Some(writer.last_change_sequence_number());
        }

        // A concurrent caller may have matched this reader between the
        // `matched_reader_is_matched` check above and the adds below. Every
        // usable locator already being present is how that shows up here, and
        // the match must not then be counted a second time.
        let mut attempted_locators = 0usize;
        let mut added_locators = 0usize;

        let unicast_locator_list = self.endpoint_unicast_locators(
            subscription_builtin_topic_data.unicast_locator_list(),
            subscription_builtin_topic_data.endpoint_guid().prefix(),
        );
        for locator in unicast_locator_list {
            if !locator.is_routable_kind() {
                continue;
            }
            attempted_locators += 1;
            if writer.reader_locator_add(ReaderLocator::new(
                locator.clone(),
                highest_sent_change_sn,
                false,
                subscription_builtin_topic_data.endpoint_guid().prefix(),
                subscription_builtin_topic_data.endpoint_guid().entity_id(),
                subscription_builtin_topic_data.clone(),
            )) {
                added_locators += 1;
            }
        }
        for locator in subscription_builtin_topic_data.multicast_locator_list() {
            // Note: Currently, builtin_topic_data is sent via unicast only.
            // Multicast support for builtin topics may be added in the future if needed.
            // The following code is kept for reference:
            // if !writer.multicast_locator_list().contains(&locator) {
            //     writer.add_multicast_locator(locator.clone());
            // }
            if !locator.is_routable_kind() {
                continue;
            }

            let reader_locator = ReaderLocator::new(
                locator.clone(),
                highest_sent_change_sn,
                false,
                subscription_builtin_topic_data.endpoint_guid().prefix(),
                subscription_builtin_topic_data.endpoint_guid().entity_id(),
                subscription_builtin_topic_data.clone(),
            );
            attempted_locators += 1;
            if writer.reader_locator_add(reader_locator) {
                added_locators += 1;
            }
        }

        if attempted_locators > 0 && added_locators == 0 {
            return Ok(());
        }

        writer.update_publication_matched_status(
            1,
            InstanceHandle::from_guid(&subscription_builtin_topic_data.endpoint_guid()),
        );

        Ok(())
    }

    /// Locator list a proxy for `remote_prefix` should send to. The announced
    /// list is left as the peer published it in the builtin topic data; only
    /// the routing decision kept in the proxy is redirected.
    ///
    /// A SEDP announcement carries one locator per interface exactly as SPDP
    /// does, and no source address reaches this path. It does not have to:
    /// co-location was proven once from the participant's own announcement and
    /// holds for every endpoint behind it. The QUIC source seen from the
    /// participant stands in the same way for a peer without a QUIC listener,
    /// and the transport routes the locators of a peer the Bridge introduced.
    fn endpoint_unicast_locators(
        &self,
        announced: Vec<Locator>,
        remote_prefix: GuidPrefix,
    ) -> Vec<Locator> {
        let Ok(participant) = self.get_upgraded_participant() else {
            return announced;
        };
        let same_host = participant.remote_is_same_host(remote_prefix, None)
            && !crate::common::env::get_disable_same_host_loopback();

        let locators = if same_host {
            let redirected =
                same_host_locators(&announced, participant.same_host_ipv4_destination());
            debug!(
                "Redirected same-host endpoint locators of {} to [{}]",
                Guid::guid_prefix_to_string(&remote_prefix),
                redirected.iter().map(|l| l.to_string()).collect::<Vec<_>>().join(", ")
            );
            redirected
        } else {
            announced
        };

        let observed = match participant.quic_source(remote_prefix) {
            Some(source) => observed_quic_locators(remote_prefix, &locators, source),
            None => locators,
        };
        let observed = match participant.tcp_source(remote_prefix) {
            Some(source) => observed_tcp_locators(remote_prefix, &observed, source),
            None => observed,
        };
        participant.routed_locators(remote_prefix, observed)
    }

    fn handle_empty_locator_lists(
        &self,
        subscription_builtin_topic_data: &mut SubscriptionBuiltinTopicData,
        participant_guard: &Participant,
    ) {
        if subscription_builtin_topic_data.unicast_locator_list().is_empty()
        // || subscription_builtin_topic_data.multicast_locator_list().is_empty()
        {
            let remote_participant_data = participant_guard.find_remote_participant_proxy_data(
                subscription_builtin_topic_data.endpoint_guid().prefix(),
            );

            if let Some(remote_participant_data) = remote_participant_data {
                for locator in remote_participant_data.default_unicast_locator_list() {
                    if !subscription_builtin_topic_data.unicast_locator_list().contains(locator) {
                        subscription_builtin_topic_data.add_unicast_locator(locator.clone());
                    }
                }
            }
        }
    }
}

/// Publication Handling (Local Reader <-> Remote Writer)
impl SedpLogic {
    fn register_discovered_type(
        participant: &Participant,
        type_identifier: Option<&TypeIdentifier>,
        type_object: Option<&TypeObject>,
    ) {
        if let Some(type_object) = type_object {
            if let Ok(mut registry) = participant.type_registry().write() {
                match type_identifier {
                    Some(id) => registry.register_type_object_with_id(id, type_object.clone()),
                    None => registry.register_type_object(type_object.clone()),
                }
            }
        }
    }

    fn handle_publication_builtin_topic_data(
        &self,
        publication_builtin_topic_data: PublicationBuiltinTopicData,
        inline_qos_params: Option<ParameterList>,
    ) -> RtpsResult<()> {
        let topic_name = publication_builtin_topic_data.topic_name().to_string();
        let endpoint_guid = publication_builtin_topic_data.endpoint_guid();

        let participant = self.get_upgraded_participant()?;

        if let Some(inline_qos_params) = inline_qos_params {
            if let Some(status_info) = inline_qos_params.get_status_info() {
                // According to RTPS spec, entity termination requires both
                // DISPOSED and UNREGISTERED status flags to be set
                if status_info.disposed() || status_info.unregistered() {
                    debug!("Received Data(w[UD])");

                    // Terminating endpoint provides GUID via KeyHash, but sometimes sends DATA message without SerializedData payload
                    let terminated_writer_guid =
                        if let Some(key_hash) = inline_qos_params.get_key_hash() {
                            InstanceHandle::to_guid(&key_hash)
                        } else {
                            endpoint_guid
                        };

                    participant.fire_endpoint_discovery(
                        &crate::rtps::entities::participant::EndpointDiscoveryEvent::WriterDisposed(
                            terminated_writer_guid,
                        ),
                    );
                    participant
                        .cleanup_resources_for_remote_writer(terminated_writer_guid, &topic_name)?;
                    return Ok(());
                }
            } else {
                debug!("ALIVE SubscriptionBuiltinTopicData, no STATUS_INFO parameter found");
            }
        }

        // Publish the announcement before looking for local readers.
        //
        // `DcpsBridge::create_rtps_reader` registers the new reader in the
        // participant store and only then scans `remote_publications()` for the
        // topic. Both paths therefore publish their own fact before reading the
        // other's, which guarantees at least one of them sees the other and the
        // pair gets matched. Looking up local readers *before* storing would
        // break that guarantee: a reader registered after the lookup below would
        // scan `remote_publications()` before this entry lands, and neither side
        // would match. SEDP announces an endpoint once, so nothing repairs it.
        participant
            .remote_publications()
            .entry(topic_name.clone())
            .or_default()
            .insert(endpoint_guid, publication_builtin_topic_data.clone());

        participant.fire_endpoint_discovery(
            &crate::rtps::entities::participant::EndpointDiscoveryEvent::WriterAlive(
                publication_builtin_topic_data.clone(),
            ),
        );

        // First try to find local reader using exact match (find_reader_from_entry)
        let readers = participant.find_readers_from_topic_name(&topic_name);

        if !readers.is_empty() {
            for reader in readers {
                let Some(lease) = participant
                    .find_reader_callback_lease_from_entity_id(reader.guid().entity_id())
                else {
                    continue;
                };
                self.match_reader_with_publication(
                    (*lease).clone(),
                    publication_builtin_topic_data.clone(),
                );
            }
        } else {
            // add to pending remote publications
            debug!(
                "SEDP Logic: No local reader found for topic '{}', buffering remote writer",
                topic_name
            );
        }

        // The discovered writers of a Publisher are what an announced writerSet is compared
        // against, and this one counts even for a Subscriber that never matches it.
        participant.flush_subscriber_history_caches()?;

        Self::register_discovered_type(
            &participant,
            publication_builtin_topic_data.type_identifier(),
            publication_builtin_topic_data.type_object(),
        );
        self.maybe_request_discovered_type(
            endpoint_guid.prefix(),
            publication_builtin_topic_data.type_identifier(),
            publication_builtin_topic_data.type_object().is_some(),
        );

        Ok(())
    }

    #[allow(clippy::option_map_unit_fn)]
    pub(crate) fn handle_stateful_reader_publication(
        &self,
        reader: &StatefulReader,
        publication_builtin_topic_data: PublicationBuiltinTopicData,
    ) -> RtpsResult<()> {
        let endpoint_guid = publication_builtin_topic_data.endpoint_guid();

        // Check if writer is already matched to avoid duplicates
        if reader.matched_writer_is_matched(endpoint_guid) {
            // Check QoS compatibility in case of QoS change of writer itself or remote reader
            if let MatchDecision::Reject(e) = self.validate_endpoint_compatibility(
                reader,
                endpoint_guid,
                &reader.subscription_builtin_topic_data()?,
                &publication_builtin_topic_data,
                |r, pid| r.update_requested_incompatible_qos_status(pid),
                |r| r.update_requested_incompatible_type_status(),
                |r| r.update_status(StatusKind::INCONSISTENT_TOPIC, None),
                "reader->writer",
            ) {
                // Incompatible - remove matching
                debug!(
                    "QoS changed for remote writer {}, now incompatible - removing matching",
                    endpoint_guid
                );

                // Fire LIVELINESS_CHANGED first; needs reader's matched list intact.
                if endpoint_guid.entity_id().entity_kind().is_user_defined() {
                    if let Some(wlp_logic) = self.get_upgraded_participant()?.wlp_logic() {
                        let _ = wlp_logic.deregister_monitored_writer(endpoint_guid);
                    }
                }

                reader
                    .writer_proxies()
                    .lock()
                    .map_err(|lock_err| {
                        RtpsError::new(
                            RtpsErrorCode::LockError,
                            format!("Failed to lock WriterProxies: {}", lock_err),
                        )
                    })?
                    .retain(|writer_proxy| writer_proxy.remote_writer_guid() != endpoint_guid);

                reader.update_subscription_matched_status(
                    -1,
                    InstanceHandle::from_guid(&endpoint_guid),
                );
                return Err(e);
            }

            if !reader
                .matched_writer_lookup(endpoint_guid)
                .ok_or(RtpsError::new(
                    RtpsErrorCode::MatchedEntityNotFound,
                    "There is no writer locator for reader",
                ))?
                .publication_builtin_topic_data()
                .changeable_qos_equals(&publication_builtin_topic_data)
            {
                // Still compatible with changed QoS - update builtin_topic_data
                debug!(
                    "Syncing publication_builtin_topic_data for compatible remote writer {}",
                    endpoint_guid
                );
                reader
                    .writer_proxies()
                    .lock()
                    .map_err(|e| {
                        RtpsError::new(
                            RtpsErrorCode::LockError,
                            format!("Failed to lock WriterProxies: {}", e),
                        )
                    })?
                    .iter_mut()
                    .find(|proxy| proxy.remote_writer_guid() == endpoint_guid)
                    .map(|proxy| {
                        proxy.set_publication_builtin_topic_data(publication_builtin_topic_data)
                    });
            }

            return Ok(());
        }

        // Check QoS and Partition compatibility
        match self.validate_endpoint_compatibility(
            reader,
            endpoint_guid,
            &reader.subscription_builtin_topic_data()?,
            &publication_builtin_topic_data,
            |r, pid| r.update_requested_incompatible_qos_status(pid),
            |r| r.update_requested_incompatible_type_status(),
            |r| r.update_status(StatusKind::INCONSISTENT_TOPIC, None),
            "reader->writer",
        ) {
            MatchDecision::Match => {}
            MatchDecision::Defer => return Ok(()),
            MatchDecision::Reject(e) => return Err(e),
        }

        let remote_group_entity_id = publication_builtin_topic_data
            .group_guid()
            .map(|group_guid| group_guid.entity_id())
            .unwrap_or(EntityId::UNKNOWN);
        let writer_proxy = WriterProxy::new(
            publication_builtin_topic_data.endpoint_guid(),
            remote_group_entity_id,
            self.endpoint_unicast_locators(
                publication_builtin_topic_data.unicast_locator_list(),
                endpoint_guid.prefix(),
            ),
            publication_builtin_topic_data.multicast_locator_list(),
            0, // data_max_size_serialized
            publication_builtin_topic_data.clone(),
            reader.get_update_status_callback(),
        );

        // A concurrent caller may have matched this writer between the
        // `matched_writer_is_matched` check above and here; if so the proxy is
        // already in place and the match must not be applied a second time.
        if !reader.matched_writer_add(writer_proxy) {
            return Ok(());
        }

        // A GROUP access scope reader also registers the writer under its Publisher for the
        // group gate. An unregistered writer has every sample of it dropped by the gate.
        if let Some(subscriber_history_cache) = reader.subscriber_history_cache() {
            let publisher_guid =
                publication_builtin_topic_data.group_guid().unwrap_or(Guid::UNKNOWN);
            if let Ok(mut cache) = subscriber_history_cache.lock() {
                if let Err(error) = cache.add_matched_writer(
                    reader.guid().entity_id(),
                    endpoint_guid,
                    publisher_guid,
                ) {
                    log::warn!(
                        "Reader {} takes no sample of writer {} under the group order: {}",
                        reader.guid(),
                        endpoint_guid,
                        error
                    );
                }
            }
        }

        let writer_guid = endpoint_guid;
        if writer_guid.entity_id().entity_kind().is_user_defined() {
            if let Some(wlp_logic) = self.get_upgraded_participant()?.wlp_logic() {
                let _ = wlp_logic.register_monitored_writer(
                    writer_guid,
                    *publication_builtin_topic_data.liveliness(),
                );
            }
        }

        self.register_preemptive_acknack_timer(
            reader,
            publication_builtin_topic_data.endpoint_guid(),
        )?;

        reader.update_subscription_matched_status(1, InstanceHandle::from_guid(&endpoint_guid));

        Ok(())
    }

    #[allow(clippy::option_map_unit_fn)]
    pub(crate) fn handle_stateless_reader_publication(
        &self,
        reader: &StatelessReader,
        publication_builtin_topic_data: PublicationBuiltinTopicData,
    ) -> RtpsResult<()> {
        let endpoint_guid = publication_builtin_topic_data.endpoint_guid();

        // Check if writer is already matched to avoid duplicates
        if reader.matched_writer_is_matched(endpoint_guid) {
            // Check QoS compatibility in case of QoS change of writer itself or remote reader
            if let MatchDecision::Reject(e) = self.validate_endpoint_compatibility(
                reader,
                endpoint_guid,
                &reader.subscription_builtin_topic_data()?,
                &publication_builtin_topic_data,
                |r, pid| r.update_requested_incompatible_qos_status(pid),
                |r| r.update_requested_incompatible_type_status(),
                |r| r.update_status(StatusKind::INCONSISTENT_TOPIC, None),
                "reader->writer",
            ) {
                // Incompatible - remove matching
                debug!(
                    "QoS changed for remote writer {}, now incompatible - removing matching",
                    endpoint_guid
                );

                // Fire LIVELINESS_CHANGED first; needs reader's matched list intact.
                if endpoint_guid.entity_id().entity_kind().is_user_defined() {
                    if let Some(wlp_logic) = self.get_upgraded_participant()?.wlp_logic() {
                        let _ = wlp_logic.deregister_monitored_writer(endpoint_guid);
                    }
                }

                reader
                    .remote_writer_infos()
                    .lock()
                    .map_err(|lock_err| {
                        RtpsError::new(
                            RtpsErrorCode::LockError,
                            format!("Failed to lock WriterLocators: {}", lock_err),
                        )
                    })?
                    .retain(|remote_writer_info| {
                        remote_writer_info.remote_writer_guid() != endpoint_guid
                    });

                reader.update_subscription_matched_status(
                    -1,
                    InstanceHandle::from_guid(&endpoint_guid),
                );
                return Err(e);
            }

            // Still compatible - just update builtin_topic_data
            if !reader
                .matched_writer_lookup(endpoint_guid)
                .ok_or(RtpsError::new(
                    RtpsErrorCode::MatchedEntityNotFound,
                    "There is no writer locator for reader",
                ))?
                .publication_builtin_topic_data()
                .changeable_qos_equals(&publication_builtin_topic_data)
            {
                debug!(
                    "Syncing publication_builtin_topic_data for compatible remote writer {}",
                    endpoint_guid
                );

                reader
                    .remote_writer_infos()
                    .lock()
                    .map_err(|e| {
                        RtpsError::new(
                            RtpsErrorCode::LockError,
                            format!("Failed to lock WriterLocators: {}", e),
                        )
                    })?
                    .iter_mut()
                    .find(|locator| locator.remote_writer_guid() == endpoint_guid)
                    .map(|locator| {
                        locator.set_publication_builtin_topic_data(publication_builtin_topic_data)
                    });
            }

            return Ok(());
        }

        match self.validate_endpoint_compatibility(
            reader,
            endpoint_guid,
            &reader.subscription_builtin_topic_data()?,
            &publication_builtin_topic_data,
            |r, pid| r.update_requested_incompatible_qos_status(pid),
            |r| r.update_requested_incompatible_type_status(),
            |r| r.update_status(StatusKind::INCONSISTENT_TOPIC, None),
            "reader->writer",
        ) {
            MatchDecision::Match => {}
            MatchDecision::Defer => return Ok(()),
            MatchDecision::Reject(e) => return Err(e),
        }

        let remote_writer_info =
            RemoteWriterInfo::new(endpoint_guid, publication_builtin_topic_data.clone());
        // A concurrent caller may have matched this writer between the
        // `matched_writer_is_matched` check above and here; if so the entry is
        // already in place and the match must not be applied a second time.
        if !reader.matched_writer_add(remote_writer_info) {
            return Ok(());
        }

        let writer_guid = endpoint_guid;
        if writer_guid.entity_id().entity_kind().is_user_defined() {
            let participant = self.get_upgraded_participant()?;
            if let Some(wlp_logic) = participant.wlp_logic() {
                let _ = wlp_logic.register_monitored_writer(
                    writer_guid,
                    *publication_builtin_topic_data.liveliness(),
                );
            }
        }

        reader.update_subscription_matched_status(1, InstanceHandle::from_guid(&endpoint_guid));

        Ok(())
    }

    fn handle_empty_locator_lists_for_publication(
        &self,
        publication_builtin_topic_data: &mut PublicationBuiltinTopicData,
        participant_guard: &Participant,
    ) {
        if publication_builtin_topic_data.unicast_locator_list().is_empty()
        // || publication_builtin_topic_data.multicast_locator_list().is_empty()
        {
            let remote_participant_data = participant_guard.find_remote_participant_proxy_data(
                publication_builtin_topic_data.endpoint_guid().prefix(),
            );

            if let Some(remote_participant_data) = remote_participant_data {
                for locator in remote_participant_data.default_unicast_locator_list() {
                    if !publication_builtin_topic_data.unicast_locator_list().contains(locator) {
                        publication_builtin_topic_data.add_unicast_locator(locator.clone());
                    }
                }
            }
        }
    }
}

/// Periodic Message Sending
impl SedpLogic {
    // Sends periodic SPDP Data & SEDP Heartbeat
    #[allow(unused_variables)]
    pub(crate) fn send_periodic_participant_data_unicast(
        &self,
        start_time: Option<Instant>,
        duration: StdDuration,
        spdp_discovered_participant_data: Arc<SPDPDiscoveredParticipantData>,
    ) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;
        let remote_prefix = spdp_discovered_participant_data.guid_prefix();

        let mut filtered_list: Vec<SPDPDiscoveredParticipantData> = Vec::new();
        match participant.remote_participant_proxy_datas().lock() {
            Ok(remote_participant_datas) => {
                // Filter to the target remote participant
                for remote_participant_data in remote_participant_datas.iter() {
                    if remote_prefix != remote_participant_data.guid_prefix() {
                        continue;
                    }
                    filtered_list.push(remote_participant_data.clone());
                }
            }
            Err(e) => {
                return Err(RtpsError::new(
                    RtpsErrorCode::LockError,
                    format!("Failed to lock remote_participant_datas: {:?}", e),
                ));
            }
        }

        // In case timer had not been removed after remote participant was unmatched
        if filtered_list.is_empty() {
            if let Ok(handler) = self.timer_handler.lock() {
                handler.remove_timer(TimerId::SedpScheduledMessage {
                    remote_prefix,
                    writer_entity_id: EntityId::SPDP_BUILTIN_PARTICIPANT_WRITER,
                });
            }
            return Ok(());
        }

        let data = self
            .create_spdp_message()?
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::DataNotSet, "Data is not set"))?;

        for remote_participant_data in filtered_list.iter() {
            if let Err(e) = self.send_to_participant_metatraffic_locators(
                &data,
                remote_participant_data.participant_guid(),
                "spdp",
            ) {
                warn!("Failed to send SPDP discovery message: {:?}", e);
            }
        }
        Ok(())
    }

    /// Sends periodic SEDP HEARTBEAT messages to reader proxies
    /// and checks for unsent changes in the writer cache.
    #[allow(unused_variables)]
    pub(crate) fn send_sedp_periodic_heartbeat_message(
        &self,
        start_time: Option<Instant>,
        duration: StdDuration,
        // spdp_discovered_participant_data: Arc<SPDPDiscoveredParticipantData>,
        guid_prefix: Arc<GuidPrefix>,
        entity_id: EntityId,
    ) -> RtpsResult<bool> {
        // Get reader and writer corresponding to entity
        let participant = self.get_upgraded_participant()?;

        let builtin_endpoint_pair =
            BuiltinEndpointPair::reader_writer_from_entity_id(entity_id, participant.clone())?;
        let (reader, writer) = match builtin_endpoint_pair {
            Some(builtin_endpoint_pair) => {
                (builtin_endpoint_pair.reader(), builtin_endpoint_pair.writer())
            }
            None => {
                return Err(RtpsError::new(
                    RtpsErrorCode::BuiltinEndpointNotFound,
                    "Failed to get reader and writer proxy",
                ))
            }
        };

        let reader_entity_id = reader.guid().entity_id();
        let writer_entity_id = writer.guid().entity_id();

        let (first_sn, last_sn, heartbeat_count, has_changes) = {
            let last_change_sn = writer.last_change_sequence_number();
            match writer.writer_cache().lock() {
                Ok(writer_cache) => (
                    writer_cache.get_seq_num_min().unwrap_or(last_change_sn + 1),
                    writer_cache.get_seq_num_max().unwrap_or(last_change_sn),
                    writer.next_heartbeat_count(),
                    writer_cache.get_seq_num_max().is_some(),
                ),
                Err(e) => {
                    return Err(RtpsError::new(
                        RtpsErrorCode::WriterCacheNotSet,
                        format!("Failed to get writer cache: {}", e),
                    ));
                }
            }
        };

        let participant_guid = {
            let local_participant_data = participant.local_participant_proxy_data();
            local_participant_data.participant_guid()
        };

        let reader_proxies = writer.reader_proxies();
        let reader_proxies = reader_proxies.lock().map_err(|e| {
            RtpsError::new(RtpsErrorCode::LockError, format!("Failed to get reader proxies: {}", e))
        })?;

        // Decide before sending: deciding afterwards only disarmed the next firing, so every
        // remote still got one heartbeat -- and the ACKNACK answering it -- once it had acked.
        let (matched_any, is_all_reliable_acked) =
            reader_backlog_for_remote(&reader_proxies, *guid_prefix, last_sn);

        // An empty writer has nothing a remote could have lost; a new change re-arms the timer.
        // The timer handler is a separate lock; do not hold the proxies while taking it.
        if !matched_any || !has_changes {
            debug!("Stopping SEDP heartbeat to {:?} for writer {}", *guid_prefix, entity_id);
            drop(reader_proxies);
            self.sedp_hb_attempts.remove(&(*guid_prefix, entity_id));
            self.disarm_sedp_periodic_heartbeat(*guid_prefix, entity_id);
            return Ok(false);
        }

        // A settled remote may still have dropped us on its side only, and only a heartbeat
        // makes it ask again. Settling stays silent; each keepalive firing then sends one
        // final-flag heartbeat, which a reader missing nothing does not answer.
        let keepalive = is_all_reliable_acked;
        if keepalive
            && self.sedp_hb_attempts.get(&(*guid_prefix, entity_id)).map(|attempts| *attempts)
                != Some(SEDP_HB_KEEPALIVE)
        {
            debug!(
                "Settling SEDP heartbeat to {:?} for writer {} on the keepalive period",
                *guid_prefix, entity_id
            );
            drop(reader_proxies);
            self.settle_sedp_periodic_heartbeat(*guid_prefix, entity_id);
            return Ok(false);
        }

        // A remote that has not answered may not know us yet; it ignores our SEDP heartbeats until it
        // has our SPDP.
        let unanswered = reader_proxies
            .iter()
            .filter(|p| p.remote_reader_guid().prefix() == *guid_prefix && p.is_active())
            .all(|p| p.last_acknack_count().is_none());

        let mut is_sent = false;
        for reader_proxy in reader_proxies
            .iter()
            .filter(|p| p.remote_reader_guid().prefix() == *guid_prefix && p.is_active())
        {
            let buffer = MessageCreator::create_heartbeat_message(
                participant_guid.prefix(),
                reader_proxy.remote_reader_guid().prefix(),
                heartbeat_count,
                reader_entity_id,
                writer_entity_id,
                first_sn,
                last_sn,
                keepalive,
                false,
                None,
            );
            match buffer {
                Ok(buffer) => {
                    for locator in reader_proxy.unicast_locator_list() {
                        // The SEDP heartbeat never rides the shared-memory path.
                        if !locator.is_routable_kind() || locator.is_shm() {
                            continue;
                        }
                        if !self.transport.can_handle(locator) {
                            continue;
                        }
                        match self.transport.send(&buffer, &SendTarget::SEDPDiscovery(locator)) {
                            Ok(_) => {
                                is_sent = true;
                            }
                            Err(e) => {
                                warn!("Failed to send SEDP heartbeat: {:?}", e);
                            }
                        }
                    }
                }
                Err(e) => {
                    warn!("Failed to create SEDP heartbeat message: {:?}", e);
                }
            }
        }

        if !is_sent {
            return Ok(false);
        }
        if keepalive {
            return Ok(true);
        }
        let attempts = {
            let mut entry = self.sedp_hb_attempts.entry((*guid_prefix, entity_id)).or_insert(0);
            *entry += 1;
            *entry
        };
        let next = sedp_hb_interval(attempts);
        // `duration` is the period the timer was registered with, not the one it runs on now,
        // so a backoff restarted from the keepalive period has to retime it explicitly.
        if next != duration || attempts == 1 {
            if let Ok(handler) = self.timer_handler.lock() {
                let timer_id = TimerId::SedpScheduledMessage {
                    remote_prefix: *guid_prefix,
                    writer_entity_id: entity_id,
                };
                handler.modify_timer(timer_id, next);
            }
        }
        if unanswered
            && entity_id == EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER
            && attempts <= SPDP_REPEAT_LIMIT
        {
            drop(reader_proxies);
            self.resend_spdp_to(*guid_prefix);
        }
        Ok(true)
    }

    /// Send our SPDP announcement to one remote again; it ignores our SEDP heartbeats until it
    /// knows us.
    fn resend_spdp_to(&self, remote_prefix: GuidPrefix) {
        let destination = Guid::new(remote_prefix, EntityId::PARTICIPANT);
        if let Ok(Some(spdp)) = self.create_spdp_message() {
            if let Err(e) =
                self.send_to_participant_metatraffic_locators(&spdp, destination, "spdp")
            {
                debug!("Failed to repeat SPDP to {:?}: {:?}", remote_prefix, e);
            }
        }
    }

    /// Drop the heartbeat backoff state kept for a remote participant that is gone.
    pub(crate) fn forget_sedp_hb_attempts(&self, remote_prefix: GuidPrefix) {
        self.sedp_hb_attempts.retain(|(prefix, _), _| *prefix != remote_prefix);
    }

    /// Cancel the periodic heartbeat towards `remote_prefix` for one builtin writer. A later
    /// `register_periodic_send_timer` re-arms it. Hold neither cache nor proxies when calling.
    fn disarm_sedp_periodic_heartbeat(
        &self,
        remote_prefix: GuidPrefix,
        writer_entity_id: EntityId,
    ) {
        if let Ok(handler) = self.timer_handler.lock() {
            handler.remove_timer(TimerId::SedpScheduledMessage { remote_prefix, writer_entity_id });
        }
    }

    /// Slow the periodic heartbeat towards a settled `remote_prefix` to the keepalive period for
    /// one builtin writer. Hold neither cache nor proxies when calling.
    fn settle_sedp_periodic_heartbeat(
        &self,
        remote_prefix: GuidPrefix,
        writer_entity_id: EntityId,
    ) {
        self.sedp_hb_attempts.insert((remote_prefix, writer_entity_id), SEDP_HB_KEEPALIVE);
        if let Ok(handler) = self.timer_handler.lock() {
            handler.modify_timer(
                TimerId::SedpScheduledMessage { remote_prefix, writer_entity_id },
                BUILTIN_SEDP_HB_KEEPALIVE_PERIOD,
            );
        }
    }

    // Register a repeating timer that pushes `message` to the sending queue every `duration`.
    // Keyed by (remote_prefix, writer_entity_id) so each (remote, builtin writer) pair has at
    // most one active periodic schedule. Cleanup happens in unmatch_with_remote_participant.
    pub(crate) fn register_periodic_send_timer(
        &self,
        remote_prefix: GuidPrefix,
        writer_entity_id: EntityId,
        duration: StdDuration,
        message: MessageType,
    ) -> RtpsResult<()> {
        let participant_weak = self.participant.clone();
        let timer_id = TimerId::SedpScheduledMessage { remote_prefix, writer_entity_id };

        // A settled timer is still registered, so `add_timer` skips it; it has to be pulled back
        // from the keepalive period explicitly.
        let was_settled = self
            .sedp_hb_attempts
            .remove_if(&(remote_prefix, writer_entity_id), |_, attempts| {
                *attempts == SEDP_HB_KEEPALIVE
            })
            .is_some();

        let message = Arc::new(message);
        if let Ok(timer_handler) = self.timer_handler.lock() {
            timer_handler.add_timer(timer_id, duration, true, {
                let message = message.clone();
                move || {
                    if let Some(participant) = participant_weak.upgrade() {
                        if !participant.is_terminated() {
                            let sending_handler = SendingHandler::get_instance(participant, None);
                            sending_handler.push_message_and_wake((*message).clone());
                        }
                    }
                }
            });
            if was_settled {
                timer_handler.modify_timer(timer_id, duration);
            }
        } else {
            error!("Failed to acquire timer handler lock for SEDP message sending");
        }

        Ok(())
    }
}

/// `(matched_any, is_all_reliable_acked)` for the readers `remote_prefix` owns. Shared by the
/// periodic pass and the ACKNACK path so the two cannot drift on what counts as settled.
fn reader_backlog_for_remote(
    reader_proxies: &[ReaderProxy],
    remote_prefix: GuidPrefix,
    last_sn: SequenceNumber,
) -> (bool, bool) {
    let mut matched_any = false;
    let mut is_all_reliable_acked = true;

    for reader_proxy in reader_proxies
        .iter()
        .filter(|p| p.remote_reader_guid().prefix() == remote_prefix && p.is_active())
    {
        matched_any = true;
        if reader_proxy.is_reliable() && reader_proxy.max_acked_sn() < last_sn {
            is_all_reliable_acked = false;
        }
    }

    (matched_any, is_all_reliable_acked)
}

/// General Message Sending
impl SedpLogic {
    pub(crate) fn send_sedp_data_message(
        &self,
        cache_change: Arc<CacheChange>,
        remote_guid: Guid,
        reader_entity_id: EntityId,
        writer_entity_id: EntityId,
    ) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;
        let mut send_buffer = participant
            .wire_buffer_pool()
            .lock()
            .map_err(|_| {
                RtpsError::new(RtpsErrorCode::LockError, "Failed to lock wire buffer pool")
            })?
            .acquire();
        let result = MessageCreator::create_data_msg(
            &cache_change,
            remote_guid,
            reader_entity_id,
            writer_entity_id,
            None, // No heartbeat
            true, // Use inline QoS (default)
            None, // No content filter for SEDP messages
            &mut send_buffer,
        );

        match result {
            Ok(()) => {
                self.send_to_participant_metatraffic_locators(&send_buffer, remote_guid, "data")?
            }
            Err(e) => {
                participant
                    .wire_buffer_pool()
                    .lock()
                    .map_err(|_| {
                        RtpsError::new(RtpsErrorCode::LockError, "Failed to lock wire buffer pool")
                    })?
                    .release(send_buffer);
                return Err(RtpsError::new(
                    RtpsErrorCode::SerializationError,
                    format!("Failed to create SEDP DATA message: {}", e),
                ));
            }
        };
        participant
            .wire_buffer_pool()
            .lock()
            .map_err(|_| {
                RtpsError::new(RtpsErrorCode::LockError, "Failed to lock wire buffer pool")
            })?
            .release(send_buffer);

        Ok(())
    }

    /// Send the endpoint announcements this participant already holds to a newly discovered peer.
    ///
    /// Discovery only arms heartbeats, and nothing pumps a builtin writer's unsent changes, so
    /// without this the peer is told a range exists and is never sent any of it.
    pub(crate) fn push_sedp_history_to_participant(
        &self,
        remote_prefix: GuidPrefix,
    ) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;

        for (writer, reader_entity_id) in [
            (
                participant.sedp_builtin_publications_writer(),
                EntityId::SEDP_BUILTIN_PUBLICATIONS_READER,
            ),
            (
                participant.sedp_builtin_subscriptions_writer(),
                EntityId::SEDP_BUILTIN_SUBSCRIPTIONS_READER,
            ),
        ] {
            // Copy the list out and drop the guard: the sends below go to the wire.
            let changes = match writer.writer_cache().lock() {
                Ok(cache) => cache.get_changes(),
                Err(e) => {
                    warn!("[SEDP] cannot read {} history to push: {}", reader_entity_id, e);
                    continue;
                }
            };

            let remote_reader_guid = Guid::new(remote_prefix, reader_entity_id);
            let writer_entity_id = writer.guid().entity_id();

            let datagrams = match MessageCreator::create_multiple_data_msgs(
                writer.guid(),
                remote_reader_guid,
                reader_entity_id,
                writer_entity_id,
                &changes,
                true,
            ) {
                Ok(datagrams) => datagrams,
                Err(e) => {
                    warn!("[SEDP] failed to build announcements to {}: {}", remote_reader_guid, e);
                    continue;
                }
            };

            for datagram in &datagrams {
                if let Err(e) = self.send_to_participant_metatraffic_locators(
                    &datagram[..],
                    remote_reader_guid,
                    "data",
                ) {
                    warn!("[SEDP] failed to push an announcement to {}: {}", remote_reader_guid, e);
                }
            }
        }

        Ok(())
    }

    /// Ask a newly discovered peer for its endpoint announcements with a preemptive ACKNACK from
    /// each SEDP reader. A peer that never dropped us still holds them as acked by us and would
    /// otherwise send them again only on its keepalive heartbeat.
    pub(crate) fn send_sedp_preemptive_acknacks(
        &self,
        remote_prefix: GuidPrefix,
    ) -> RtpsResult<()> {
        if crate::common::env::get_disable_preemptive() {
            return Ok(());
        }
        let participant = self.get_upgraded_participant()?;

        for (reader, writer_entity_id) in [
            (
                participant.sedp_builtin_publications_reader(),
                EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER,
            ),
            (
                participant.sedp_builtin_subscriptions_reader(),
                EntityId::SEDP_BUILTIN_SUBSCRIPTIONS_WRITER,
            ),
        ] {
            let remote_writer_guid = Guid::new(remote_prefix, writer_entity_id);
            let acknack_count = {
                let writer_proxies = reader.writer_proxies();
                let mut writer_proxies = writer_proxies
                    .lock()
                    .map_err(|_| RtpsError::new(RtpsErrorCode::LockError, None))?;
                match writer_proxies
                    .iter_mut()
                    .find(|proxy| proxy.remote_writer_guid() == remote_writer_guid)
                {
                    Some(writer_proxy) => {
                        writer_proxy.increase_acknack_count();
                        writer_proxy.acknack_count()
                    }
                    None => continue,
                }
            };

            match MessageCreator::create_acknack_message(
                participant.guid(),
                remote_writer_guid,
                reader.guid().entity_id(),
                writer_entity_id,
                Vec::new(),
                acknack_count,
                SequenceNumber::new(0, 1),
                true,
            ) {
                Ok(buffer) => {
                    if let Err(e) = self.send_to_participant_metatraffic_locators(
                        &buffer,
                        remote_writer_guid,
                        "preemptive AckNack",
                    ) {
                        warn!("Failed to send SEDP preemptive AckNack: {:?}", e);
                    }
                }
                Err(e) => warn!("Failed to create SEDP preemptive AckNack: {:?}", e),
            }
        }

        Ok(())
    }

    fn send_sedp_acknack_message(
        &self,
        remote_guid: Guid,
        reader_entity_id: EntityId,
        writer_entity_id: EntityId,
        missing_changes: Vec<SequenceNumber>,
        acknack_count: u32,
        bitmap_base: SequenceNumber,
    ) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;

        let buffer = MessageCreator::create_acknack_message(
            participant.guid(),
            remote_guid,
            reader_entity_id,
            writer_entity_id,
            missing_changes,
            acknack_count,
            bitmap_base,
            false,
        );

        match buffer {
            Ok(buffer) => {
                if let Err(e) =
                    self.send_to_participant_metatraffic_locators(&buffer, remote_guid, "AckNack")
                {
                    warn!("Failed to send SEDP AckNack message: {:?}", e);
                }
            }
            Err(e) => {
                warn!("Failed to create SEDP AckNack message: {:?}", e);
            }
        }

        Ok(())
    }

    fn send_sedp_gap_for_vec(
        &self,
        remote_guid: Guid,
        reader_entity_id: EntityId,
        writer_entity_id: EntityId,
        mut gap_list: Vec<SequenceNumber>,
    ) -> RtpsResult<()> {
        if gap_list.is_empty() {
            return Ok(());
        }

        let participant = self.get_upgraded_participant()?;

        let buffer_list = MessageCreator::create_multiple_gap_msgs(
            participant.guid(),
            remote_guid,
            reader_entity_id,
            writer_entity_id,
            &mut gap_list,
            None,
        )
        .map_err(|e| RtpsError::new(RtpsErrorCode::Io, e.to_string()))?;

        for buf in buffer_list {
            if let Err(e) = self.send_to_participant_metatraffic_locators(&buf, remote_guid, "GAP")
            {
                warn!("Failed to send SEDP GAP message: {:?}", e);
            }
        }

        Ok(())
    }

    pub(crate) fn send_endpoint_termination_message(
        &self,
        builtin_writer_guid: Guid,
        cache_change: Arc<CacheChange>,
    ) -> RtpsResult<()> {
        // Get remote builtin reader for corresponding builtin writer
        let mut remote_guid_list = Vec::new();

        let participant = self.get_upgraded_participant()?;

        if builtin_writer_guid.entity_id() == EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER {
            if let Ok(reader_proxies) = participant
                .builtin_endpoints()
                .sedp_builtin_publications_writer
                .reader_proxies()
                .lock()
            {
                remote_guid_list.extend(
                    reader_proxies
                        .iter()
                        .filter(|proxy| {
                            proxy.remote_reader_guid().entity_id()
                                == EntityId::SEDP_BUILTIN_PUBLICATIONS_READER
                        })
                        .map(|proxy| proxy.remote_reader_guid()),
                );
            }
        } else if builtin_writer_guid.entity_id() == EntityId::SEDP_BUILTIN_SUBSCRIPTIONS_WRITER {
            if let Ok(reader_proxies) = participant
                .builtin_endpoints()
                .sedp_builtin_subscriptions_writer
                .reader_proxies()
                .lock()
            {
                remote_guid_list.extend(
                    reader_proxies
                        .iter()
                        .filter(|proxy| {
                            proxy.remote_reader_guid().entity_id()
                                == EntityId::SEDP_BUILTIN_SUBSCRIPTIONS_READER
                        })
                        .map(|proxy| proxy.remote_reader_guid()),
                );
            }
        } else {
            error!("Invalid sender for SEDP termination: {}", builtin_writer_guid.entity_id());
        }

        for remote_guid in remote_guid_list {
            let mut send_buffer = participant
                .wire_buffer_pool()
                .lock()
                .map_err(|_| {
                    RtpsError::new(RtpsErrorCode::LockError, "Failed to lock wire buffer pool")
                })?
                .acquire();
            let result = MessageCreator::create_data_msg(
                &cache_change,
                remote_guid,
                remote_guid.entity_id(),
                builtin_writer_guid.entity_id(),
                None, // No heartbeat
                true, // Use inline QoS (default)
                None, // No content filter for termination messages
                &mut send_buffer,
            );

            match result {
                Ok(()) => {
                    if let Err(e) = self.send_to_participant_metatraffic_locators(
                        &send_buffer,
                        remote_guid,
                        "termination",
                    ) {
                        warn!("Failed to send SEDP termination message: {:?}", e);
                    }
                }
                Err(e) => {
                    warn!("Failed to create SEDP DATA (termination) message: {:?}", e);
                }
            };
            participant
                .wire_buffer_pool()
                .lock()
                .map_err(|_| {
                    RtpsError::new(RtpsErrorCode::LockError, "Failed to lock wire buffer pool")
                })?
                .release(send_buffer);
        }
        Ok(())
    }

    pub(crate) fn send_participant_termination_message_unicast(&self) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;
        let rtps_message = MessageCreator::create_spdp_msg_with_inline_qos(participant.clone())?;
        let buffer = rtps_message.write_to_vec_with_ctx(Endianness::LittleEndian).map_err(|e| {
            RtpsError::new(
                RtpsErrorCode::SerializationError,
                format!("Failed to serialize SPDP message: {:?}", e),
            )
        })?;

        self.send_to_all_participants_metatraffic_locators(&buffer, "SPDP Termination")?;

        Ok(())
    }

    fn send_to_participant_metatraffic_locators(
        &self,
        buffer: &[u8],
        remote_guid: Guid,
        message_type: &str,
    ) -> RtpsResult<bool> {
        let participant = self.get_upgraded_participant()?;

        let Some(remote_participant_data) =
            participant.find_remote_participant_proxy_data(remote_guid.prefix())
        else {
            debug!(
                "[{}] SEDP Logic: Remote participant data not found for GUID prefix: {}",
                message_type,
                Guid::guid_prefix_to_string(&remote_guid.prefix())
            );
            return Ok(false);
        };
        for locator in remote_participant_data.metatraffic_unicast_locator_list() {
            if let Err(e) = self.send_to_single_locator(buffer, locator.clone(), message_type) {
                debug!("[{}] send to {:?} skipped: {}", message_type, locator, e);
            }
        }
        Ok(true)
    }

    fn send_to_all_participants_metatraffic_locators(
        &self,
        buffer: &[u8],
        message_type: &str,
    ) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;

        let remote_participant_datas = participant.remote_participant_proxy_datas();
        let remote_participant_datas_guard = remote_participant_datas
            .lock()
            .map_err(|_| RtpsError::new(RtpsErrorCode::LockError, None))?;

        for remote_participant_data in remote_participant_datas_guard.iter() {
            for locator in remote_participant_data.metatraffic_unicast_locator_list() {
                if let Err(e) = self.send_to_single_locator(buffer, locator.clone(), message_type) {
                    debug!("[{}] fan-out to {:?} skipped: {}", message_type, locator, e);
                }
            }
        }
        drop(remote_participant_datas_guard);

        Ok(())
    }

    fn send_to_single_locator(
        &self,
        buffer: &[u8],
        locator: Locator,
        message_type: &str,
    ) -> RtpsResult<()> {
        self.transport.send(buffer, &SendTarget::SEDPDiscovery(&locator)).map_err(|e| {
            RtpsError::new(
                RtpsErrorCode::NotSent,
                format!("[{}] SEDP Logic: Failed to send message: {}", message_type, e),
            )
        })?;
        debug!("[{}] SEDP Logic: message sent via transport plugin", message_type);
        Ok(())
    }
}

/// Utilities
impl SedpLogic {
    fn register_preemptive_acknack_timer(
        &self,
        stateful_reader: &StatefulReader,
        remote_writer_guid: Guid,
    ) -> RtpsResult<()> {
        // Gated at registration, not at send: no timer is armed at all when disabled.
        if crate::common::env::get_disable_preemptive() {
            return Ok(());
        }

        let stateful_reader_id = stateful_reader.guid().entity_id();
        let timer_id =
            TimerId::PreemptiveAcknack { entity_id: stateful_reader_id, remote_writer_guid };

        let participant = self.get_upgraded_participant()?;

        let callback = move || {
            if let Some(sending_handler) =
                SendingHandler::get_instance_by_participant_guid(participant.guid())
            {
                sending_handler.push_message_and_wake(MessageType::UserAcknack(
                    stateful_reader_id,
                    remote_writer_guid,
                    false, // final_flag
                    true,  // is_preemptive
                ));
            }
        };

        if let Ok(timer_handler) = self.timer_handler.lock() {
            timer_handler.add_timer(
                timer_id,
                stateful_reader.preemptive_acknack_delay().to_std_duration(),
                false,
                callback,
            );
        }

        Ok(())
    }

    fn register_preemptive_heartbeat_timer(
        &self,
        stateful_writer: &StatefulWriter,
        remote_reader_guid: Guid,
    ) -> RtpsResult<()> {
        // Periodic heartbeats still cover the reader; only the one-shot initial burst is skipped.
        if crate::common::env::get_disable_preemptive() {
            return Ok(());
        }

        let stateful_writer_id = stateful_writer.guid().entity_id();
        let timer_id =
            TimerId::PreemptiveHeartbeat { entity_id: stateful_writer_id, remote_reader_guid };

        let participant = self.get_upgraded_participant()?;

        let callback = move || {
            if let Some(sending_handler) =
                SendingHandler::get_instance_by_participant_guid(participant.guid())
            {
                sending_handler.push_message_and_wake(MessageType::UserHeartbeatToOne(
                    stateful_writer_id,
                    remote_reader_guid,
                    true,
                ));
            }
        };

        if let Ok(timer_handler) = self.timer_handler.lock() {
            timer_handler.add_timer(
                timer_id,
                stateful_writer.initial_heartbeat_delay().to_std_duration(),
                false,
                callback,
            );
        }

        Ok(())
    }

    /// Apply content filter signature to the most recently added ReaderProxy
    ///
    /// This is a helper function to keep the main logic clean.
    /// It finds the ReaderProxy for the given reader_guid and sets its content filter signatures.
    fn apply_content_filter_to_reader_proxy(
        &self,
        writer: &StatefulWriter,
        reader_guid: Guid,
        content_filter: &ContentFilterProperty,
    ) {
        use crate::rtps::builtin::data::content_filtered_topic::calculate_filter_signature;

        let signature = calculate_filter_signature(&content_filter.filter_expression);

        if let Ok(mut reader_proxies) = writer.reader_proxies().lock() {
            if let Some(reader_proxy) =
                reader_proxies.iter_mut().find(|rp| rp.remote_reader_guid() == reader_guid)
            {
                reader_proxy.set_content_filter_signatures(Some(vec![signature]));
                // debug!("Applied content filter signature to ReaderProxy: {:?}", reader_guid);
            }
        }
    }

    /// Reject an announcement missing `PID_ENDPOINT_GUID` or `PID_TOPIC_NAME`: nothing can match
    /// it, and storing it files a phantom under the empty topic name.
    fn reject_announcement_without_an_endpoint(
        endpoint_guid: Guid,
        topic_name: &str,
        what: &str,
    ) -> RtpsResult<()> {
        if endpoint_guid == Guid::UNKNOWN || topic_name.is_empty() {
            return Err(RtpsError::new(
                RtpsErrorCode::DeserializationError,
                format!(
                    "{} carries no usable endpoint (guid={}, topic_name={:?}); discarding so it \
                     can be requested again",
                    what, endpoint_guid, topic_name
                ),
            ));
        }
        Ok(())
    }

    /// Check if the message is a SEDP Publication message.
    fn is_sedp_publication_data(&self, data: &Data) -> bool {
        (data.reader_id == EntityId::SEDP_BUILTIN_PUBLICATIONS_READER
            || data.reader_id == EntityId::UNKNOWN)
            && data.writer_id == EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER
    }

    /// Check if the message is a SEDP Subscription message.
    fn is_sedp_subscription_data(&self, data: &Data) -> bool {
        (data.reader_id == EntityId::SEDP_BUILTIN_SUBSCRIPTIONS_READER
            || data.reader_id == EntityId::UNKNOWN)
            && data.writer_id == EntityId::SEDP_BUILTIN_SUBSCRIPTIONS_WRITER
    }

    fn is_participant_data(&self, data: &Data) -> bool {
        (data.reader_id == EntityId::SPDP_BUILTIN_PARTICIPANT_READER
            || data.reader_id == EntityId::UNKNOWN)
            && data.writer_id == EntityId::SPDP_BUILTIN_PARTICIPANT_WRITER
    }

    /// Updates the writer proxy when data is received from a matched writer.
    /// Marks the change as received and increments the expected sequence number.
    pub(crate) fn mark_as_received_in_writer_proxy(
        &self,
        reader: &Arc<StatefulReader>,
        writer_guid: Guid,
        seq_num: SequenceNumber,
    ) -> RtpsResult<()> {
        let writer_proxies = reader.writer_proxies();
        let mut matched_writers = writer_proxies.lock().map_err(|e| {
            RtpsError::new(
                RtpsErrorCode::LockError,
                format!("[data] Failed to acquire matched_writers lock: {}", e),
            )
        })?;

        let writer_proxy = matched_writers
            .iter_mut()
            .find(|proxy| proxy.remote_writer_guid() == writer_guid)
            .ok_or_else(|| {
                RtpsError::new(
                    RtpsErrorCode::BuiltinEndpointNotFound,
                    format!(
                        "[data] SPDP Message may have not been received, cause builtin reader not matched with remote guid: {}",
                        writer_guid
                    ),
                )
            })?;

        writer_proxy.mark_change_received(seq_num, None);
        // Move the cursor only over announcements already settled. The heartbeat answer is clamped
        // at the cursor, so stepping past one still owed would stop it from ever being requested.
        writer_proxy.advance_expected_sn_over_settled();
        Ok(())
    }
}

impl_participant_accessor!(SedpLogic);
impl_unicast_thread_handler!(SedpLogic);
impl_multicast_thread_handler!(SedpLogic);

impl ParticipantMessageProcessor for SedpLogic {}
impl JoinAllThread for SedpLogic {}

impl UnicastMessageProcessor for SedpLogic {
    fn handle_data_message(
        &mut self,
        rtps_header: &Header,
        submessage_header: &SubmessageHeader,
        data: &Data,
        source_timestamp: Option<RtpsTime>,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;

        if data.writer_id == EntityId::P2P_BUILTIN_PARTICIPANT_MESSAGE_WRITER {
            debug!("[SedpLogic] P2P data, skipping in sedp_logic");
            return Ok(());
        }

        if Self::is_type_lookup_data(data) {
            return self.handle_type_lookup_data(rtps_header, data);
        }

        debug!("[data] entity id - reader: {}, writer: {}", data.reader_id, data.writer_id);

        let is_big_endian = submessage_header
            .endianness_flag()
            .is_some_and(|endianness| endianness == Endianness::BigEndian);

        let inline_qos_params = data.inline_qos();

        if self.is_sedp_publication_data(data) || self.is_sedp_subscription_data(data) {
            debug!("SEDP endpoint data received");

            let builtin_endpoint_pair = BuiltinEndpointPair::reader_writer_from_entity_id(
                data.writer_id,
                participant.clone(),
            )?;

            // Check if the builtin reader is matched with the remote writer GUID
            let builtin_endpoint_pair = builtin_endpoint_pair.ok_or_else(|| {
                RtpsError::new(
                    RtpsErrorCode::BuiltinEndpointNotFound,
                    "[data] Failed to get builtin endpoint pair",
                )
            })?;

            let writer_guid = Guid::new(rtps_header.guid_prefix(), data.writer_id);

            let payload = data.serialized_data();

            // The change kind has to travel with the announcement: a termination recorded as Alive
            // leaves the builtin reader claiming a departed endpoint is still there.
            let store_wire_in_cache = |endpoint_guid: Guid, change_kind: ChangeKind| {
                let instance_handle = InstanceHandle::from_guid(&endpoint_guid);
                let reader = builtin_endpoint_pair.reader();
                if let Ok(mut cache_guard) = reader.reader_cache().lock() {
                    let mut cache_change = cache_guard.acquire_change();
                    // SAFETY: just acquired from the pool above and not cloned since.
                    let change_mut = unsafe { acquired_mut(&mut cache_change) };
                    change_mut.reset(
                        change_kind,
                        writer_guid,
                        instance_handle,
                        data.writer_sn,
                        source_timestamp,
                    );
                    change_mut.set_owned_payload(payload.as_ref().to_vec());
                    let _ = cache_guard.add_change(cache_change, false);
                }
            };

            let foreign_key = inline_qos_params
                .as_ref()
                .and_then(|qos| qos.get_key_hash())
                .map(|key_hash| InstanceHandle::to_guid(&key_hash))
                .filter(|guid| !message_receiver.sender_owns(*guid));

            let outcome = if let Some(foreign_key) = foreign_key {
                Err(message_receiver.unauthenticated(foreign_key.prefix()))
            } else if data.writer_id == EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER {
                let is_termination = inline_qos_params
                    .as_ref()
                    .and_then(|qos| qos.get_status_info())
                    .is_some_and(|status| status.disposed() || status.unregistered());
                let terminated_writer_guid = if is_termination && payload.is_empty() {
                    inline_qos_params.as_ref().and_then(|qos| qos.get_key_hash())
                } else {
                    None
                };

                if let Some(terminated_writer_guid) = terminated_writer_guid {
                    // A dispose arrives as a key with no payload, so this is the branch a
                    // termination takes; without recording it the builtin reader never hears of it.
                    store_wire_in_cache(
                        InstanceHandle::to_guid(&terminated_writer_guid),
                        ChangeKind::NotAliveDisposed,
                    );
                    participant.fire_endpoint_discovery(
                        &crate::rtps::entities::participant::EndpointDiscoveryEvent::WriterDisposed(
                            InstanceHandle::to_guid(&terminated_writer_guid),
                        ),
                    );
                    participant
                        .cleanup_remote_writer_by_guid(InstanceHandle::to_guid(
                            &terminated_writer_guid,
                        ))
                        .map(|_| ())
                } else {
                    SEDPMessage::<DiscoveredWriterData>::from_serialized_payload(
                        payload.as_ref(),
                        is_big_endian,
                    )
                    .map_err(|e| {
                        RtpsError::new(
                            RtpsErrorCode::DeserializationError,
                            format!("Failed to parse DiscoveredWriterData: {}", e),
                        )
                    })
                    .and_then(|writer_data| {
                        let endpoint_guid =
                            writer_data.publication_builtin_topic_data.endpoint_guid();
                        // PL_CDR stops at the first unreadable parameter and reports success,
                        // so a truncated payload arrives here fully defaulted.
                        Self::reject_announcement_without_an_endpoint(
                            endpoint_guid,
                            &writer_data.publication_builtin_topic_data.topic_name(),
                            "DiscoveredWriterData",
                        )?;
                        if !message_receiver.sender_owns(endpoint_guid) {
                            return Err(message_receiver.unauthenticated(endpoint_guid.prefix()));
                        }

                        if participant.is_publication_ignored(endpoint_guid) {
                            debug!("SEDP Logic: discarding ignored publication {}", endpoint_guid);
                            return Ok(());
                        }

                        store_wire_in_cache(
                            endpoint_guid,
                            if is_termination {
                                ChangeKind::NotAliveDisposed
                            } else {
                                ChangeKind::Alive
                            },
                        );

                        debug!("SEDP Logic: DiscoveredWriterData: {:?}", writer_data);
                        self.handle_publication_builtin_topic_data(
                            writer_data.publication_builtin_topic_data,
                            inline_qos_params,
                        )
                    })
                }
            } else if data.writer_id == EntityId::SEDP_BUILTIN_SUBSCRIPTIONS_WRITER {
                let is_termination = inline_qos_params
                    .as_ref()
                    .and_then(|qos| qos.get_status_info())
                    .is_some_and(|status| status.disposed() || status.unregistered());
                let terminated_reader_guid = if is_termination && payload.is_empty() {
                    inline_qos_params.as_ref().and_then(|qos| qos.get_key_hash())
                } else {
                    None
                };

                if let Some(terminated_reader_guid) = terminated_reader_guid {
                    // See the publications branch: a payload-less dispose has to be recorded here
                    // or the departure never reaches the builtin reader.
                    store_wire_in_cache(
                        InstanceHandle::to_guid(&terminated_reader_guid),
                        ChangeKind::NotAliveDisposed,
                    );
                    participant.fire_endpoint_discovery(
                        &crate::rtps::entities::participant::EndpointDiscoveryEvent::ReaderDisposed(
                            InstanceHandle::to_guid(&terminated_reader_guid),
                        ),
                    );
                    participant
                        .cleanup_remote_reader_by_guid(InstanceHandle::to_guid(
                            &terminated_reader_guid,
                        ))
                        .map(|_| ())
                } else {
                    SEDPMessage::<DiscoveredReaderData>::from_serialized_payload(
                        payload.as_ref(),
                        is_big_endian,
                    )
                    .map_err(|e| {
                        RtpsError::new(
                            RtpsErrorCode::DeserializationError,
                            format!("Failed to parse DiscoveredReaderData: {}", e),
                        )
                    })
                    .and_then(|reader_data| {
                        let endpoint_guid =
                            reader_data.subscription_builtin_topic_data.endpoint_guid();
                        Self::reject_announcement_without_an_endpoint(
                            endpoint_guid,
                            &reader_data.subscription_builtin_topic_data.topic_name(),
                            "DiscoveredReaderData",
                        )?;
                        if !message_receiver.sender_owns(endpoint_guid) {
                            return Err(message_receiver.unauthenticated(endpoint_guid.prefix()));
                        }

                        if participant.is_subscription_ignored(endpoint_guid) {
                            debug!("SEDP Logic: discarding ignored subscription {}", endpoint_guid);
                            return Ok(());
                        }

                        store_wire_in_cache(
                            endpoint_guid,
                            if is_termination {
                                ChangeKind::NotAliveDisposed
                            } else {
                                ChangeKind::Alive
                            },
                        );

                        debug!("SEDP Logic: DiscoveredReaderData: {:?}", reader_data);
                        self.handle_subscription_builtin_topic_data(
                            reader_data.subscription_builtin_topic_data,
                            inline_qos_params,
                            reader_data.content_filter,
                        )
                    })
                }
            } else {
                Ok(())
            };

            // The bytes arrived, so the sample is received (RTPS 8.4.12); re-requesting them
            // cannot make an endpoint of them. Returning would drop the submessages behind it.
            if let Err(e) = outcome {
                if matches!(
                    e.code,
                    RtpsErrorCode::DeserializationError | RtpsErrorCode::UnauthenticatedSource
                ) {
                    warn!("[SEDP] discarding an unusable announcement from {}: {}", writer_guid, e);
                } else {
                    return Err(e);
                }
            }

            self.mark_as_received_in_writer_proxy(
                &builtin_endpoint_pair.reader(),
                writer_guid,
                data.writer_sn,
            )?;

            return Ok(());
        } else if self.is_participant_data(data) {
            let (participant_proxy_data, inline_qos_params) = message_receiver
                .extract_participant_proxy_data(participant.domain_id())
                .ok_or_else(|| {
                    RtpsError::new(
                        RtpsErrorCode::DeserializationError,
                        "Failed to parse RTPS message",
                    )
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
                let _ = participant.unmatch_with_remote_participant(&named_guid);
            } else {
                return self.handle_discovered_participant_data(
                    participant_proxy_data.clone(),
                    message_receiver.sender_addr(),
                );
            }
        }

        Ok(())
    }

    fn handle_heartbeat_message(
        &mut self,
        rtps_header: &Header,
        submessage_header: &SubmessageHeader,
        heartbeat: &Heartbeat,
    ) -> RtpsResult<()> {
        // ManualByTopic liveliness: user writer sends HEARTBEAT with liveliness_flag
        // via metatraffic channel. Delegate to WLP logic for liveliness renewal.
        let is_liveliness_heartbeat = submessage_header.liveliness_flag().unwrap_or(false);
        if is_liveliness_heartbeat && !heartbeat.writer_id.entity_kind().is_built_in() {
            let participant = self.get_upgraded_participant()?;
            if let Some(wlp) = participant.wlp_logic() {
                let _ = wlp.handle_heartbeat_message_inner(
                    heartbeat,
                    Guid::new(rtps_header.guid_prefix(), heartbeat.writer_id),
                    submessage_header.final_flag().unwrap_or(false),
                    true,
                );
            }
            return Ok(());
        }

        if heartbeat.writer_id == EntityId::P2P_BUILTIN_PARTICIPANT_MESSAGE_WRITER {
            debug!("[heartbeat] P2P heartbeat, skipping in sedp_logic");
            return Ok(());
        }

        debug!(
            "[heartbeat] entity id - reader: {}, writer: {}",
            heartbeat.reader_id, heartbeat.writer_id
        );

        let participant = self.get_upgraded_participant()?;

        let builtin_endpoint_pair = match BuiltinEndpointPair::reader_writer_from_entity_id(
            heartbeat.writer_id,
            participant.clone(),
        )? {
            Some(proxy) => proxy,
            None => {
                return Err(RtpsError::new(
                    RtpsErrorCode::BuiltinEndpointNotFound,
                    format!(
                    "[heartbeat] No matching SEDP builtin reader found for writer entity ID: {:?}",
                    heartbeat.writer_id
                ),
                ));
            }
        };

        let local_reader = builtin_endpoint_pair.reader();
        let remote_writer_guid = Guid::new(rtps_header.guid_prefix(), heartbeat.writer_id);
        let final_flag = submessage_header.final_flag().unwrap_or(false);

        if !local_reader.matched_writer_is_matched(remote_writer_guid) {
            debug!("[heartbeat] SPDP Message may have not been received, cause builtin reader not matched with remote guid: {}", remote_writer_guid);
            return Ok(());
        }

        let writer_proxies = local_reader.writer_proxies();
        let mut writer_proxies_guard =
            writer_proxies.lock().map_err(|_| RtpsError::new(RtpsErrorCode::LockError, None))?;

        let writer_proxy = writer_proxies_guard
            .iter_mut()
            .find(|proxy| proxy.remote_writer_guid() == remote_writer_guid)
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::RtpsEntityNotFound, None))?;

        // Check for duplicate Heartbeat. A non-increasing count is accepted
        // once enough time has passed (peer assumed to have reset).
        let now = Instant::now();
        if !should_accept_count(
            "[SEDP] [Heartbeat]",
            heartbeat.count,
            writer_proxy.last_heartbeat_count(),
            writer_proxy.last_heartbeat_at(),
            false,
            now,
        ) {
            return Ok(());
        }
        writer_proxy.set_last_heartbeat_count(heartbeat.count);
        writer_proxy.set_last_heartbeat_at(now);

        let (bitmap_base, missing_changes) =
            writer_proxy.process_heartbeat(heartbeat.first_sn, heartbeat.last_sn);

        // Check Heartbeat's final flag
        let requires_response = !final_flag;

        // Send AckNack if there are missing changes or if response is required
        if !missing_changes.is_empty() || requires_response {
            debug!(
                "Sending AckNack - missing changes: [{}], requires response: {}",
                missing_changes.iter().map(|s| s.to_string()).collect::<Vec<_>>().join(", "),
                requires_response
            );

            writer_proxy.increase_acknack_count();
            let acknack_count = writer_proxy.acknack_count();
            self.send_sedp_acknack_message(
                remote_writer_guid,
                local_reader.guid().entity_id(),
                heartbeat.writer_id,
                missing_changes,
                acknack_count,
                bitmap_base,
            )
        } else {
            Ok(())
        }
    }

    fn handle_acknack_message(
        &mut self,
        rtps_header: &Header,
        submessage_header: &SubmessageHeader,
        acknack: &AckNack,
    ) -> RtpsResult<()> {
        if acknack.writer_id == EntityId::P2P_BUILTIN_PARTICIPANT_MESSAGE_WRITER {
            debug!("[AckNack] P2P acknack, skipping in sedp_logic");
            return Ok(());
        }

        debug!(
            "[acknack] entity id - reader: {}, writer: {}",
            acknack.reader_id, acknack.writer_id
        );

        let participant = self.get_upgraded_participant()?;
        let remote_reader_guid = Guid::new(rtps_header.guid_prefix(), acknack.reader_id);

        let builtin_endpoint_pair = match BuiltinEndpointPair::reader_writer_from_entity_id(
            acknack.writer_id,
            participant.clone(),
        )? {
            Some(proxy) => proxy,
            None => {
                return Err(RtpsError::new(
                    RtpsErrorCode::BuiltinEndpointNotFound,
                    format!(
                    "[acknack] No matching SEDP builtin reader found for reader entity ID: {:?}",
                    acknack.reader_id
                ),
                ));
            }
        };

        let local_writer = builtin_endpoint_pair.writer();

        if !local_writer.matched_reader_is_matched(remote_reader_guid) {
            return Err(RtpsError::new(
                RtpsErrorCode::RtpsEntityNotFound,
                "Failed to find matched SEDP reader for AckNack",
            ));
        }

        // Check for duplicate AckNack
        let stateful_writer =
            local_writer.as_any().downcast_ref::<StatefulWriter>().ok_or_else(|| {
                RtpsError::new(RtpsErrorCode::DowncastError, "Failed to downcast to StatefulWriter")
            })?;
        let reader_proxies = stateful_writer.reader_proxies();
        let mut reader_proxies_guard =
            reader_proxies.lock().map_err(|_| RtpsError::new(RtpsErrorCode::LockError, None))?;
        let reader_proxy = reader_proxies_guard
            .iter_mut()
            .find(|rp| rp.remote_reader_guid() == remote_reader_guid)
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::MatchedEntityNotFound, None))?;

        // A preemptive ACKNACK reports nothing and bypasses the count/debounce check. Some stacks
        // mark it with the invalid base 0; the valid form is base 1 without the final flag, which
        // every plain ack reporting nothing carries.
        let is_preemptive = acknack.reader_sn_state.num_bits() == 0
            && match acknack.reader_sn_state.bitmap_base().to_i64() {
                base if base < 1 => true,
                1 => !submessage_header.final_flag().unwrap_or(false),
                _ => false,
            };
        let now = Instant::now();
        if !should_accept_count(
            "[SEDP] [AckNack]",
            acknack.count,
            reader_proxy.last_acknack_count(),
            reader_proxy.last_acknack_at(),
            is_preemptive,
            now,
        ) {
            return Ok(());
        }
        reader_proxy.set_last_acknack_count(acknack.count);
        reader_proxy.set_last_acknack_at(now);

        // A reader sends a preemptive ACKNACK when it discovers us, so one that had acked
        // something has dropped us on its side and lost those announcements with it.
        let restart = is_preemptive && reader_proxy.max_acked_sn() > SequenceNumber::new(0, 0);
        if restart {
            reader_proxy.reset_acked_changes();
        }

        // RTPS 2.5 8.3.8.1.2: everything below readerSNState.base is confirmed received. Without
        // this, max_acked_sn never moves and send_sedp_periodic_heartbeat_message never stops.
        reader_proxy.acked_changes_set(SequenceNumber::from_i64(
            acknack.reader_sn_state.bitmap_base().to_i64() - 1,
        ));

        drop(reader_proxies_guard);

        // This ACKNACK may settle the remote; settle now instead of waiting out another period.
        // Lock order is writer cache then reader proxies, matching the builtin history pump.
        let (last_sn, has_changes) = {
            let last_change_sn = local_writer.last_change_sequence_number();
            match local_writer.writer_cache().lock() {
                Ok(writer_cache) => (
                    writer_cache.get_seq_num_max().unwrap_or(last_change_sn),
                    writer_cache.get_seq_num_max().is_some(),
                ),
                Err(e) => {
                    return Err(RtpsError::new(
                        RtpsErrorCode::WriterCacheNotSet,
                        format!("Failed to get writer cache: {}", e),
                    ));
                }
            }
        };
        let (matched_any, is_all_reliable_acked) = match reader_proxies.lock() {
            Ok(guard) => reader_backlog_for_remote(&guard, remote_reader_guid.prefix(), last_sn),
            Err(e) => {
                return Err(RtpsError::new(
                    RtpsErrorCode::LockError,
                    format!("Failed to get reader proxies: {}", e),
                ));
            }
        };
        if !matched_any || !has_changes {
            debug!(
                "Stopping SEDP heartbeat to {:?} for writer {} on acknack",
                remote_reader_guid.prefix(),
                acknack.writer_id
            );
            self.disarm_sedp_periodic_heartbeat(remote_reader_guid.prefix(), acknack.writer_id);
        } else if is_all_reliable_acked {
            debug!(
                "Settling SEDP heartbeat to {:?} for writer {} on acknack",
                remote_reader_guid.prefix(),
                acknack.writer_id
            );
            self.settle_sedp_periodic_heartbeat(remote_reader_guid.prefix(), acknack.writer_id);
        } else if restart {
            debug!(
                "Restarting SEDP heartbeat to {:?} for writer {} on preemptive acknack",
                remote_reader_guid.prefix(),
                acknack.writer_id
            );
            self.sedp_hb_attempts.remove(&(remote_reader_guid.prefix(), acknack.writer_id));
            if let Ok(handler) = self.timer_handler.lock() {
                handler.modify_timer(
                    TimerId::SedpScheduledMessage {
                        remote_prefix: remote_reader_guid.prefix(),
                        writer_entity_id: acknack.writer_id,
                    },
                    BUILTIN_SEDP_HB_PERIOD,
                );
            }
        }

        let missing_sequence_numbers = acknack.reader_sn_state.extract_numbers();

        debug!(
            "Missing sequence numbers [{}] from remote: {}",
            missing_sequence_numbers.iter().map(|s| s.to_string()).collect::<Vec<_>>().join(", "),
            remote_reader_guid
        );

        if missing_sequence_numbers.is_empty() {
            return Ok(());
        }

        let mut missing_changes = Vec::new();
        let mut gap_sns: Vec<SequenceNumber> = Vec::new();
        let writer_cache = local_writer.writer_cache();

        {
            let cache_guard = writer_cache.lock().unwrap();
            for seq_num in missing_sequence_numbers {
                match cache_guard.get_change(seq_num) {
                    // Directed at another reader (TypeLookup): irrelevant to this one.
                    Some(change)
                        if change.directed_to().is_some_and(|t| t != remote_reader_guid) =>
                    {
                        gap_sns.push(seq_num)
                    }
                    Some(change) => missing_changes.push(change),
                    None => gap_sns.push(seq_num),
                }
            }

            // A full window may be all other readers' TypeLookup samples, with this reader's
            // past it; answer the directed run beyond the window too, or each further 256
            // sequence numbers costs a heartbeat round.
            let state = &acknack.reader_sn_state;
            if state.num_bits() == 256 {
                let mut cursor = SequenceNumber::from_i64(state.bitmap_base().to_i64() + 255);
                while let Some(change) = cache_guard.next_change_after(cursor) {
                    let Some(target) = change.directed_to() else { break };
                    cursor = change.sequence_number();
                    if target == remote_reader_guid {
                        missing_changes.push(change);
                    } else {
                        gap_sns.push(cursor);
                    }
                }
            }
        }

        if !gap_sns.is_empty() {
            debug!(
                "[SEDP] GAP for {} missing SN(s) not in cache, remote: {}",
                gap_sns.len(),
                remote_reader_guid
            );
            self.send_sedp_gap_for_vec(
                remote_reader_guid,
                acknack.reader_id,
                acknack.writer_id,
                gap_sns,
            )?;
        }

        if !missing_changes.is_empty() {
            debug!(
                "Retransmitting {} missing changes from remote: {}",
                missing_changes.len(),
                remote_reader_guid
            );

            let datagrams = MessageCreator::create_multiple_data_msgs(
                local_writer.guid(),
                remote_reader_guid,
                acknack.reader_id,
                acknack.writer_id,
                &missing_changes,
                true,
            )
            .map_err(|e| {
                RtpsError::new(
                    RtpsErrorCode::SerializationError,
                    format!("Failed to create SEDP DATA messages: {}", e),
                )
            })?;

            for datagram in &datagrams {
                self.send_to_participant_metatraffic_locators(
                    &datagram[..],
                    remote_reader_guid,
                    "data",
                )?;
            }
        }

        Ok(())
    }

    fn handle_gap_message(&mut self, rtps_header: &Header, gap: &Gap) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;

        let builtin_endpoint_pair =
            BuiltinEndpointPair::reader_writer_from_entity_id(gap.writer_id, participant.clone())?
                .ok_or_else(|| RtpsError::new(RtpsErrorCode::MatchedEntityNotFound, None))?;

        let local_reader = builtin_endpoint_pair.reader();
        let remote_writer_guid = Guid::new(rtps_header.guid_prefix(), gap.writer_id);

        let stateful_reader =
            local_reader.as_any().downcast_ref::<StatefulReader>().ok_or_else(|| {
                RtpsError::new(
                    RtpsErrorCode::DowncastError,
                    "Failed to downcast Builtin SEDP reader",
                )
            })?;

        let writer_proxies_arc = stateful_reader.writer_proxies();
        let mut writer_proxies = writer_proxies_arc.lock().map_err(|_| {
            RtpsError::new(RtpsErrorCode::LockError, "Failed to acquire writer proxies lock")
        })?;

        let writer_proxy = writer_proxies
            .iter_mut()
            .find(|proxy| proxy.remote_writer_guid() == remote_writer_guid)
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::MatchedEntityNotFound, None))?;

        debug!(
            "[SEDP GAP] Marking changes as irrelevant from SN {}, list {}",
            gap.gap_start, gap.gap_list
        );

        writer_proxy
            .mark_change_range_irrelevant(gap.gap_start, gap.gap_list.bitmap_base().previous());

        for seq_num in gap.gap_list.extract_numbers() {
            writer_proxy.mark_change_irrelevant(seq_num);
        }

        // Step over the settled run at the cursor only. Jumping to the end of the GAP would carry
        // the cursor over announcements between its entries that may still be owed.
        writer_proxy.advance_expected_sn_over_settled();

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    // TODO: The pre-existing tests need updating to use TransportPlugin + MessageSource pattern.
    // Previous tests used removed Socket methods (create_socket, sender, discovery_multicast_listener, etc.)
    // These will be updated when DcpsBridge migration (Phase 5+) is complete.

    use super::*;
    use crate::rtps::common::sequence::SequenceNumberSet;
    use crate::rtps::common::types::SubmessagePayload;
    use crate::rtps::entities::reader::WriterProxy;
    use crate::rtps::messages::message_receiver::TypedSubmessage;
    use crate::rtps::messages::submessage_header_flag::{SubmessageFlagType, SubmessageHeaderFlag};
    use crate::rtps::messages::submessage_id::SubmessageId;
    use crate::rtps::messages::submessages::data::Data;
    use crate::rtps::transport::plugin::MessageSource;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    /// Counts what was handed to the wire and keeps each datagram; nothing leaves the process.
    #[derive(Default)]
    struct CountingTransport {
        sends: Arc<Mutex<usize>>,
        buffers: Arc<Mutex<Vec<Vec<u8>>>>,
    }

    impl TransportPlugin for CountingTransport {
        fn send(&self, data: &[u8], _target: &SendTarget) -> std::io::Result<()> {
            *self.sends.lock().expect("send counter") += 1;
            self.buffers.lock().expect("send buffers").push(data.to_vec());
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

    /// The SEDP publications reader already knows the remote writer, so its announcement reaches
    /// the ledger instead of being rejected as unmatched.
    fn sedp_logic_with_matched_writer() -> (SedpLogic, Arc<Participant>, Guid) {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let sedp_logic =
            SedpLogic::new(participant.clone(), Arc::new(CountingTransport::default()));

        let remote_writer_guid = Guid::new([9u8; 12], EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER);
        let reader = participant.sedp_builtin_publications_reader();
        let pub_data = PublicationBuiltinTopicData::default();
        reader.matched_writer_add(WriterProxy::new(
            remote_writer_guid,
            remote_writer_guid.entity_id(),
            Vec::new(),
            Vec::new(),
            0,
            pub_data,
            reader.get_update_status_callback(),
        ));

        (sedp_logic, participant, remote_writer_guid)
    }

    fn sequence_number_is_outstanding(
        participant: &Participant,
        remote_writer_guid: Guid,
        seq_num: SequenceNumber,
    ) -> bool {
        let reader = participant.sedp_builtin_publications_reader();
        let proxies = reader.writer_proxies();
        let guard = proxies.lock().expect("writer proxies lock");
        let proxy = guard
            .iter()
            .find(|proxy| proxy.remote_writer_guid() == remote_writer_guid)
            .expect("the proxy was added above");
        proxy
            .missing_changes_for_heartbeat(proxy.calculate_bitmap_base(), seq_num, seq_num)
            .contains(&seq_num)
    }

    fn proxy_heartbeat(
        participant: &Participant,
        remote_writer_guid: Guid,
        first: i64,
        last: i64,
    ) -> (SequenceNumber, Vec<SequenceNumber>) {
        let reader = participant.sedp_builtin_publications_reader();
        let proxies = reader.writer_proxies();
        let mut guard = proxies.lock().expect("writer proxies lock");
        let proxy = guard
            .iter_mut()
            .find(|proxy| proxy.remote_writer_guid() == remote_writer_guid)
            .expect("the proxy was added above");
        proxy.process_heartbeat(SequenceNumber::from_i64(first), SequenceNumber::from_i64(last))
    }

    /// Announcement 5 is lost and 6 arrives twice. The cursor must stay on 5, or the clamped
    /// heartbeat answer stops requesting 5 and the endpoint behind it is never discovered.
    #[test]
    fn a_duplicate_announcement_does_not_push_the_cursor_past_a_lost_one() {
        let (sedp_logic, participant, remote_writer_guid) = sedp_logic_with_matched_writer();
        let reader = participant.sedp_builtin_publications_reader();
        proxy_heartbeat(&participant, remote_writer_guid, 1, 6);
        for sn in [1, 2, 3, 4, 6, 6] {
            sedp_logic
                .mark_as_received_in_writer_proxy(
                    &reader,
                    remote_writer_guid,
                    SequenceNumber::from_i64(sn),
                )
                .expect("mark received");
        }
        let (base, missing) = proxy_heartbeat(&participant, remote_writer_guid, 1, 6);
        assert_eq!(base, SequenceNumber::from_i64(5));
        assert_eq!(missing, vec![SequenceNumber::from_i64(5)]);
    }

    /// Announcement 5 is lost and the writer answers a later request with GAP(7). The GAP starts
    /// beyond the hole, so it must not carry the cursor over 5.
    #[test]
    fn a_gap_beyond_a_lost_announcement_does_not_hide_it_from_the_heartbeat_answer() {
        let (mut sedp_logic, participant, remote_writer_guid) = sedp_logic_with_matched_writer();
        let reader = participant.sedp_builtin_publications_reader();
        proxy_heartbeat(&participant, remote_writer_guid, 1, 7);
        for sn in [1, 2, 3, 4, 6] {
            sedp_logic
                .mark_as_received_in_writer_proxy(
                    &reader,
                    remote_writer_guid,
                    SequenceNumber::from_i64(sn),
                )
                .expect("mark received");
        }
        let gap = Gap::new(
            EntityId::SEDP_BUILTIN_PUBLICATIONS_READER,
            EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER,
            SequenceNumber::from_i64(7),
            SequenceNumberSet::new_empty_with_base(SequenceNumber::from_i64(8)),
            None,
            None,
        );
        sedp_logic
            .handle_gap_message(&Header::new(remote_writer_guid.prefix()), &gap)
            .expect("gap handled");
        let (base, missing) = proxy_heartbeat(&participant, remote_writer_guid, 1, 7);
        assert_eq!(base, SequenceNumber::from_i64(5));
        assert_eq!(missing, vec![SequenceNumber::from_i64(5)]);
    }

    /// The cursor waits on 2 and the writer's GAP names 2, 3 and 6. Announcement 4 arrives, 5 is
    /// lost, 7 arrives. The heartbeat answer must still request 5.
    #[test]
    fn a_sparse_gap_does_not_hide_an_announcement_between_its_entries() {
        let (mut sedp_logic, participant, remote_writer_guid) = sedp_logic_with_matched_writer();
        let reader = participant.sedp_builtin_publications_reader();
        proxy_heartbeat(&participant, remote_writer_guid, 1, 7);
        sedp_logic
            .mark_as_received_in_writer_proxy(
                &reader,
                remote_writer_guid,
                SequenceNumber::from_i64(1),
            )
            .expect("mark received");
        let gap = Gap::new(
            EntityId::SEDP_BUILTIN_PUBLICATIONS_READER,
            EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER,
            SequenceNumber::from_i64(2),
            SequenceNumberSet::from_vec(
                SequenceNumber::from_i64(4),
                vec![SequenceNumber::from_i64(6)],
            ),
            None,
            None,
        );
        sedp_logic
            .handle_gap_message(&Header::new(remote_writer_guid.prefix()), &gap)
            .expect("gap handled");
        for sn in [4, 7] {
            sedp_logic
                .mark_as_received_in_writer_proxy(
                    &reader,
                    remote_writer_guid,
                    SequenceNumber::from_i64(sn),
                )
                .expect("mark received");
        }
        let (_, missing) = proxy_heartbeat(&participant, remote_writer_guid, 1, 7);
        assert_eq!(missing, vec![SequenceNumber::from_i64(5)]);
    }

    /// Sample 1 is not received and the GAP covers every later sample. The ACKNACK requests only
    /// sample 1.
    #[test]
    fn a_gap_range_too_wide_to_enumerate_keeps_an_earlier_announcement_requested() {
        let (mut sedp_logic, participant, remote_writer_guid) = sedp_logic_with_matched_writer();
        proxy_heartbeat(&participant, remote_writer_guid, 1, 3);
        let gap = Gap::new(
            EntityId::SEDP_BUILTIN_PUBLICATIONS_READER,
            EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER,
            SequenceNumber::from_i64(2),
            SequenceNumberSet::new_empty_with_base(SequenceNumber::from_i64((1i64 << 61) + 2)),
            None,
            None,
        );

        sedp_logic
            .handle_gap_message(&Header::new(remote_writer_guid.prefix()), &gap)
            .expect("gap handled");

        let (base, missing) = proxy_heartbeat(&participant, remote_writer_guid, 1, 3);
        assert_eq!(base, SequenceNumber::from_i64(1));
        assert_eq!(missing, vec![SequenceNumber::from_i64(1)]);
    }

    /// Announcement 5 arrives before 4. While 4 is owed the answer requests it; once it arrives
    /// nothing is requested.
    #[test]
    fn an_out_of_order_announcement_is_requested_until_it_arrives() {
        let (sedp_logic, participant, remote_writer_guid) = sedp_logic_with_matched_writer();
        let reader = participant.sedp_builtin_publications_reader();
        proxy_heartbeat(&participant, remote_writer_guid, 1, 5);
        for sn in [1, 2, 3, 5] {
            sedp_logic
                .mark_as_received_in_writer_proxy(
                    &reader,
                    remote_writer_guid,
                    SequenceNumber::from_i64(sn),
                )
                .expect("mark received");
        }
        let (_, missing) = proxy_heartbeat(&participant, remote_writer_guid, 1, 5);
        assert_eq!(missing, vec![SequenceNumber::from_i64(4)]);
        sedp_logic
            .mark_as_received_in_writer_proxy(
                &reader,
                remote_writer_guid,
                SequenceNumber::from_i64(4),
            )
            .expect("mark received");
        let (_, missing) = proxy_heartbeat(&participant, remote_writer_guid, 1, 5);
        assert!(missing.is_empty());
    }

    /// Announcement 1 is lost and 2 to 5 arrive before any heartbeat has named the range.
    /// The first heartbeat answer must request 1.
    #[test]
    fn an_announcement_lost_before_the_first_heartbeat_is_requested() {
        let (sedp_logic, participant, remote_writer_guid) = sedp_logic_with_matched_writer();
        let reader = participant.sedp_builtin_publications_reader();
        for sn in [2, 3, 4, 5] {
            sedp_logic
                .mark_as_received_in_writer_proxy(
                    &reader,
                    remote_writer_guid,
                    SequenceNumber::from_i64(sn),
                )
                .expect("mark received");
        }
        let (_, missing) = proxy_heartbeat(&participant, remote_writer_guid, 1, 5);
        assert_eq!(missing, vec![SequenceNumber::from_i64(1)]);
    }

    /// A truncated payload reaches the handler fully defaulted, and storing it files a phantom
    /// under the empty topic name. It is still marked received, and the datagram carries on.
    #[test]
    fn an_announcement_that_names_no_endpoint_is_discarded_rather_than_stored() {
        let (mut sedp_logic, participant, remote_writer_guid) = sedp_logic_with_matched_writer();
        let seq_num = SequenceNumber::new(0, 1);

        let mut data = Data::new(
            EntityId::SEDP_BUILTIN_PUBLICATIONS_READER,
            EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER,
            seq_num,
        );
        // Not a DiscoveredWriterData -- too short to even carry an encapsulation header.
        data.add_serialized_data(SubmessagePayload::Owned(bytes::Bytes::from_static(&[
            0xAA, 0xBB,
        ])));

        let mut flag = SubmessageHeaderFlag::new();
        flag.add_flag(SubmessageFlagType::EndiannessFlag, SubmessageId::DATA);
        let submessage_header = SubmessageHeader::new(SubmessageId::DATA, flag.flag, 0);
        let rtps_header = Header::new(remote_writer_guid.prefix());
        let from_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
        let message_receiver = MessageReceiver::new(participant.guid().prefix(), &from_addr);

        let result = sedp_logic.handle_data_message(
            &rtps_header,
            &submessage_header,
            &data,
            None,
            &message_receiver,
        );

        assert!(
            result.is_ok(),
            "one unreadable announcement must not abort the rest of the datagram: {:?}",
            result
        );

        assert!(
            participant.remote_publications().is_empty(),
            "a payload with no endpoint GUID and no topic name must not register a publication; \
             it registered {:?}",
            participant
                .remote_publications()
                .iter()
                .map(|e| (e.key().clone(), e.value().len()))
                .collect::<Vec<_>>()
        );

        assert!(
            !sequence_number_is_outstanding(&participant, remote_writer_guid, seq_num),
            "the bytes arrived, so the sample is received; re-requesting them would never end"
        );
    }

    /// SEDP announcements made before a peer was discovered have to reach it.
    ///
    /// Unlike a user writer, whose reader proxy starts at `UNKNOWN` and whose history is pumped
    /// by `send_unsent_changes`, nothing drives a builtin writer: discovery only arms heartbeats.
    /// Without a push the peer is told a range exists and is never sent any of it.
    #[test]
    fn discovering_a_participant_pushes_the_sedp_announcements_already_made() {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let transport = Arc::new(CountingTransport::default());
        let buffers = transport.buffers.clone();
        let sedp_logic = SedpLogic::new(participant.clone(), transport);

        let sedp_writer = participant.sedp_builtin_publications_writer();
        for i in 0..3u8 {
            let change = Arc::new(sedp_writer.new_change(
                ChangeKind::Alive,
                vec![i],
                InstanceHandle::from_guid(&Guid::new([i; 12], EntityId::PARTICIPANT)),
                None,
            ));
            sedp_writer
                .writer_cache()
                .lock()
                .expect("cache lock")
                .add_change_builtin(change, sedp_writer.as_ref())
                .expect("builtin add");
        }

        let remote_prefix = [7u8; 12];
        let mut remote = SPDPDiscoveredParticipantData::new(
            0,
            remote_prefix,
            Participant::init_builtin_endpoints(),
        );
        remote.add_metatraffic_unicast_locator(Locator::from_ip_v4_addr_and_port(
            &"127.0.0.1".parse().unwrap(),
            7410,
        ));
        participant.add_remote_participant_proxy_data(remote);

        sedp_logic.push_sedp_history_to_participant(remote_prefix).expect("the push must not fail");

        // Batched into as few datagrams as fit, so count the DATA submessages that reached
        // the wire rather than the number of sends.
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
        let data_submessage_count: usize = buffers
            .lock()
            .expect("send buffers")
            .iter()
            .map(|buffer| {
                let mut receiver = MessageReceiver::new(remote_prefix, &addr);
                receiver.init(&bytes::Bytes::copy_from_slice(buffer)).expect("parse datagram");
                receiver
                    .parse_submessages()
                    .iter()
                    .filter(|submessage| matches!(submessage, TypedSubmessage::Data(..)))
                    .count()
            })
            .sum();

        assert_eq!(
            data_submessage_count, 3,
            "each announcement already in the history has to be sent to the new peer"
        );
    }

    /// The reply writer NACKed by the reader behind `[9; 12]` for a reply directed at that reader
    /// (`directed_at_nacker`) or at another matched reader. Returns the reply DATA and GAP
    /// submessages the NACK drew.
    fn nack_a_type_lookup_reply(directed_at_nacker: bool) -> (usize, usize) {
        let outcome = nack_type_lookup_replies(&[directed_at_nacker], 1);
        (outcome.data_sns.len(), outcome.gap_submessages)
    }

    struct NackOutcome {
        data_sns: Vec<i64>,
        gap_submessages: usize,
        gapped: std::collections::BTreeSet<i64>,
    }

    /// Replies 1..=n, the i-th directed at the NACKing reader `[9; 12]` when `for_nacker[i]`,
    /// otherwise at another matched reader; the NACK names the first `nacked` of them.
    fn nack_type_lookup_replies(for_nacker: &[bool], nacked: usize) -> NackOutcome {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let transport = Arc::new(CountingTransport::default());
        let buffers = transport.buffers.clone();
        let mut sedp_logic = SedpLogic::new(participant.clone(), transport);

        let remote_prefix = [9u8; 12];
        let mut remote = SPDPDiscoveredParticipantData::new(
            0,
            remote_prefix,
            Participant::init_builtin_endpoints(),
        );
        remote.add_metatraffic_unicast_locator(Locator::from_ip_v4_addr_and_port(
            &Ipv4Addr::new(127, 0, 0, 1),
            7410,
        ));
        participant.add_remote_participant_proxy_data(remote);
        let writer = participant.type_lookup_reply_writer();
        writer.matched_reader_add(ReaderProxy::new(
            Guid::new(remote_prefix, EntityId::TYPE_LOOKUP_REPLY_READER),
            EntityId::UNKNOWN,
            vec![Locator::from_ip_v4_addr_and_port(&Ipv4Addr::new(127, 0, 0, 1), 7410)],
            Vec::new(),
            SequenceNumber::new(0, 0),
            SequenceNumber::new(0, 0),
            false,
            true,
            SubscriptionBuiltinTopicData::builtin_reliable(),
            SequenceNumber::new(0, 0),
        ));
        // The reader the reply is for, matched like the one that NACKs it.
        let requester = Guid::new([8u8; 12], EntityId::TYPE_LOOKUP_REPLY_READER);
        writer.matched_reader_add(ReaderProxy::new(
            requester,
            EntityId::UNKNOWN,
            vec![Locator::from_ip_v4_addr_and_port(&Ipv4Addr::new(127, 0, 0, 2), 7410)],
            Vec::new(),
            SequenceNumber::new(0, 0),
            SequenceNumber::new(0, 0),
            false,
            true,
            SubscriptionBuiltinTopicData::builtin_reliable(),
            SequenceNumber::new(0, 0),
        ));
        let mut sns = Vec::with_capacity(for_nacker.len());
        for &at_nacker in for_nacker {
            let mut change =
                writer.new_change(ChangeKind::Alive, vec![0u8; 8], InstanceHandle::NIL, None);
            change.set_directed_to(Some(if at_nacker {
                Guid::new(remote_prefix, EntityId::TYPE_LOOKUP_REPLY_READER)
            } else {
                requester
            }));
            sns.push(change.sequence_number());
            writer
                .writer_cache()
                .lock()
                .unwrap()
                .add_change_builtin(Arc::new(change), writer.as_ref())
                .unwrap();
        }
        buffers.lock().unwrap().clear();

        let mut flag = SubmessageHeaderFlag::new();
        flag.add_flag(SubmessageFlagType::EndiannessFlag, SubmessageId::ACKNACK);
        let acknack = AckNack::new(
            EntityId::TYPE_LOOKUP_REPLY_READER,
            EntityId::TYPE_LOOKUP_REPLY_WRITER,
            SequenceNumberSet::from_vec(sns[0], sns[..nacked].to_vec()),
            1,
        );
        sedp_logic
            .handle_acknack_message(
                &Header::new(remote_prefix),
                &SubmessageHeader::new(SubmessageId::ACKNACK, flag.flag, 0),
                &acknack,
            )
            .expect("the acknack is accepted");

        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
        let mut outcome = NackOutcome {
            data_sns: Vec::new(),
            gap_submessages: 0,
            gapped: std::collections::BTreeSet::new(),
        };
        for buffer in buffers.lock().unwrap().iter() {
            let mut receiver = MessageReceiver::new(remote_prefix, &addr);
            receiver.init(&bytes::Bytes::copy_from_slice(buffer)).expect("parse datagram");
            for submessage in receiver.parse_submessages() {
                match submessage {
                    TypedSubmessage::Data(_, d, _)
                        if d.writer_id == EntityId::TYPE_LOOKUP_REPLY_WRITER =>
                    {
                        outcome.data_sns.push(d.writer_sn.to_i64())
                    }
                    TypedSubmessage::Gap(_, g) => {
                        outcome.gap_submessages += 1;
                        outcome
                            .gapped
                            .extend(g.gap_start.to_i64()..g.gap_list.bitmap_base().to_i64());
                        outcome
                            .gapped
                            .extend(g.gap_list.extract_numbers().iter().map(|s| s.to_i64()));
                    }
                    _ => {}
                }
            }
        }
        outcome
    }

    /// A NACK fills its 256-bit window with other readers' replies, so the nacker's own reply
    /// lies past it; answering the window alone would take a heartbeat round per 256 sequence
    /// numbers. The run past the window is GAPped and the nacker's reply sent in the same answer.
    #[test]
    fn a_full_nack_window_of_other_readers_replies_also_answers_past_the_window() {
        let mut for_nacker = vec![false; 300];
        for_nacker[299] = true;
        let outcome = nack_type_lookup_replies(&for_nacker, 256);
        assert_eq!(outcome.data_sns, vec![300], "the nacker's reply past the window was not sent");
        assert_eq!(
            outcome.gapped,
            (1..=299).collect(),
            "other readers' replies were not all GAPped in one answer"
        );
    }

    /// A TypeLookup reply is its requester's alone; another reader that NACKs it (it saw the
    /// sequence number in a heartbeat) is told GAP, not sent the reply.
    #[test]
    fn a_nack_for_a_type_lookup_reply_meant_for_another_reader_is_answered_with_gap() {
        assert_eq!(
            nack_a_type_lookup_reply(false),
            (0, 1),
            "another requester's reply was resent instead of GAPped"
        );
    }

    /// The requester itself NACKing its reply must get the reply again, not a GAP.
    #[test]
    fn a_nack_from_its_requester_resends_a_type_lookup_reply() {
        assert_eq!(nack_a_type_lookup_reply(true), (1, 0), "the requester was not sent its reply");
    }

    /// TypeLookup writers have no heartbeat of their own; the per-remote SEDP pass is what
    /// repairs a lost request, so it must reach a remote that has not acked and stop once it has.
    #[test]
    fn the_periodic_pass_heartbeats_a_type_lookup_writer_until_its_target_acks() {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let transport = Arc::new(CountingTransport::default());
        let buffers = transport.buffers.clone();
        let sedp_logic = SedpLogic::new(participant.clone(), transport);

        let remote_prefix = [9u8; 12];
        let locator = Locator::from_ip_v4_addr_and_port(&Ipv4Addr::new(127, 0, 0, 1), 7410);
        let mut remote = SPDPDiscoveredParticipantData::new(
            0,
            remote_prefix,
            Participant::init_builtin_endpoints(),
        );
        remote.add_metatraffic_unicast_locator(locator.clone());
        participant.add_remote_participant_proxy_data(remote);
        let target = Guid::new(remote_prefix, EntityId::TYPE_LOOKUP_REQUEST_READER);
        let writer = participant.type_lookup_request_writer();
        writer.matched_reader_add(ReaderProxy::new(
            target,
            EntityId::UNKNOWN,
            vec![locator],
            Vec::new(),
            SequenceNumber::new(0, 0),
            SequenceNumber::new(0, 0),
            false,
            true,
            SubscriptionBuiltinTopicData::builtin_reliable(),
            SequenceNumber::new(0, 0),
        ));
        let mut change =
            writer.new_change(ChangeKind::Alive, vec![0u8; 8], InstanceHandle::NIL, None);
        change.set_directed_to(Some(target));
        let sn = change.sequence_number();
        writer
            .writer_cache()
            .lock()
            .unwrap()
            .add_change_builtin(Arc::new(change), writer.as_ref())
            .unwrap();

        let heartbeats = |sedp_logic: &SedpLogic| {
            buffers.lock().unwrap().clear();
            sedp_logic
                .send_sedp_periodic_heartbeat_message(
                    None,
                    BUILTIN_SEDP_HB_PERIOD,
                    Arc::new(remote_prefix),
                    EntityId::TYPE_LOOKUP_REQUEST_WRITER,
                )
                .expect("the periodic pass runs");
            let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
            buffers
                .lock()
                .unwrap()
                .iter()
                .map(|buffer| {
                    let mut receiver = MessageReceiver::new(remote_prefix, &addr);
                    receiver.init(&bytes::Bytes::copy_from_slice(buffer)).expect("parse datagram");
                    receiver
                        .parse_submessages()
                        .iter()
                        .filter(|submessage| {
                            matches!(submessage, TypedSubmessage::Heartbeat(_, hb)
                                if hb.writer_id == EntityId::TYPE_LOOKUP_REQUEST_WRITER)
                        })
                        .count()
                })
                .sum::<usize>()
        };

        assert_eq!(heartbeats(&sedp_logic), 1, "a target that has not acked heard no heartbeat");

        {
            let proxies = writer.reader_proxies();
            let mut proxies = proxies.lock().unwrap();
            proxies
                .iter_mut()
                .find(|p| p.remote_reader_guid() == target)
                .unwrap()
                .acked_changes_set(sn);
        }
        assert_eq!(heartbeats(&sedp_logic), 0, "a target that has acked is still heartbeated");
    }

    /// A replier with `requesters` matched TypeLookup request writers, each its own participant.
    fn type_lookup_replier(requesters: &[GuidPrefix]) -> (SedpLogic, Arc<Participant>) {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let sedp_logic =
            SedpLogic::new(participant.clone(), Arc::new(CountingTransport::default()));
        let reader = participant.type_lookup_request_reader();
        for (i, prefix) in requesters.iter().enumerate() {
            let mut remote = SPDPDiscoveredParticipantData::new(
                0,
                *prefix,
                Participant::init_builtin_endpoints(),
            );
            remote.add_metatraffic_unicast_locator(Locator::from_ip_v4_addr_and_port(
                &Ipv4Addr::new(127, 0, 0, 1),
                7410 + 2 * i as u32,
            ));
            participant.add_remote_participant_proxy_data(remote);
            let request_writer = Guid::new(*prefix, EntityId::TYPE_LOOKUP_REQUEST_WRITER);
            reader.matched_writer_add(WriterProxy::new(
                request_writer,
                request_writer.entity_id(),
                Vec::new(),
                Vec::new(),
                0,
                PublicationBuiltinTopicData::default(),
                reader.get_update_status_callback(),
            ));
        }
        (sedp_logic, participant)
    }

    fn get_types_request(from: GuidPrefix, sn: SequenceNumber) -> (Header, Data<'static>) {
        use crate::xtypes::{
            GetTypesIn, RequestHeader, SampleIdentity, TypeLookupCall, TypeLookupRequest,
        };
        let request = TypeLookupRequest {
            header: RequestHeader {
                request_id: SampleIdentity::new(
                    Guid::new(from, EntityId::TYPE_LOOKUP_REQUEST_WRITER),
                    sn,
                ),
                instance_name: String::new(),
            },
            data: TypeLookupCall::GetTypes(GetTypesIn { type_ids: Vec::new() }),
        };
        let mut data = Data::new(
            EntityId::TYPE_LOOKUP_REQUEST_READER,
            EntityId::TYPE_LOOKUP_REQUEST_WRITER,
            sn,
        );
        data.add_serialized_data(SubmessagePayload::Owned(bytes::Bytes::from(request.serialize())));
        (Header::new(from), data)
    }

    /// A request that arrives twice (a repair, or the direct send plus the pump) must be answered
    /// once: answering each copy is how one getTypes turns into a burst of replies.
    #[test]
    fn a_repeated_type_lookup_request_is_answered_once() {
        let remote_prefix = [7u8; 12];
        let (sedp_logic, participant) = type_lookup_replier(&[remote_prefix]);
        let (header, data) = get_types_request(remote_prefix, SequenceNumber::new(0, 1));
        for _ in 0..2 {
            let _ = sedp_logic.handle_type_lookup_data(&header, &data);
        }

        let cache = participant.type_lookup_reply_writer().writer_cache();
        let cache = cache.lock().unwrap();
        assert_eq!(cache.len(), 1, "the second copy of one request was answered again");
        assert_eq!(
            cache.get_change(SequenceNumber::new(0, 1)).and_then(|c| c.directed_to()),
            Some(Guid::new(remote_prefix, EntityId::TYPE_LOOKUP_REPLY_READER)),
            "the reply must be for the requester's reply reader alone"
        );
    }

    /// Before the requester's SPDP there is no writer proxy to record the request in, so copies
    /// would each be answered; it is dropped instead and arrives again by heartbeat after matching.
    #[test]
    fn a_type_lookup_request_from_an_unmatched_requester_is_not_answered() {
        let (sedp_logic, participant) = type_lookup_replier(&[]);
        let (header, data) = get_types_request([7u8; 12], SequenceNumber::new(0, 1));
        for _ in 0..2 {
            let _ = sedp_logic.handle_type_lookup_data(&header, &data);
        }

        let cache = participant.type_lookup_reply_writer().writer_cache();
        assert_eq!(
            cache.lock().unwrap().len(),
            0,
            "a request from an unmatched writer was answered"
        );
    }

    /// Guards the repeat check's key: every requester numbers its requests from 1, so the same
    /// number from another requester is a new request.
    #[test]
    fn requests_from_different_requesters_are_each_answered() {
        let requesters = [[7u8; 12], [8u8; 12], [9u8; 12]];
        let (sedp_logic, participant) = type_lookup_replier(&requesters);
        for prefix in requesters {
            let (header, data) = get_types_request(prefix, SequenceNumber::new(0, 1));
            let _ = sedp_logic.handle_type_lookup_data(&header, &data);
        }

        let cache = participant.type_lookup_reply_writer().writer_cache();
        let cache = cache.lock().unwrap();
        let mut targets: Vec<Option<Guid>> = (1..=3)
            .map(|sn| cache.get_change(SequenceNumber::new(0, sn)).and_then(|c| c.directed_to()))
            .collect();
        targets.sort();
        let mut expected: Vec<Option<Guid>> = requesters
            .iter()
            .map(|p| Some(Guid::new(*p, EntityId::TYPE_LOOKUP_REPLY_READER)))
            .collect();
        expected.sort();
        assert_eq!(targets, expected, "not every requester got its own reply");
    }

    /// The peer may hold our acks from before we dropped it, so on discovery each SEDP reader
    /// has to ask for the announcements itself rather than wait for the peer's heartbeat.
    #[test]
    fn discovering_a_participant_asks_each_sedp_writer_for_its_announcements() {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let transport = Arc::new(CountingTransport::default());
        let buffers = transport.buffers.clone();
        let sedp_logic = SedpLogic::new(participant.clone(), transport);

        let remote_prefix = [7u8; 12];
        let mut remote = SPDPDiscoveredParticipantData::new(
            0,
            remote_prefix,
            Participant::init_builtin_endpoints(),
        );
        remote.add_metatraffic_unicast_locator(Locator::from_ip_v4_addr_and_port(
            &Ipv4Addr::new(127, 0, 0, 1),
            7410,
        ));
        participant.add_remote_participant_proxy_data(remote);
        for (reader, writer_entity_id) in [
            (
                participant.sedp_builtin_publications_reader(),
                EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER,
            ),
            (
                participant.sedp_builtin_subscriptions_reader(),
                EntityId::SEDP_BUILTIN_SUBSCRIPTIONS_WRITER,
            ),
        ] {
            reader.matched_writer_add(WriterProxy::new(
                Guid::new(remote_prefix, writer_entity_id),
                writer_entity_id,
                Vec::new(),
                Vec::new(),
                0,
                PublicationBuiltinTopicData::default(),
                reader.get_update_status_callback(),
            ));
        }

        sedp_logic.send_sedp_preemptive_acknacks(remote_prefix).expect("the acknacks are sent");

        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
        let mut acknacks: Vec<(EntityId, i64, u32, bool)> = buffers
            .lock()
            .expect("send buffers")
            .iter()
            .flat_map(|buffer| {
                let mut receiver = MessageReceiver::new(remote_prefix, &addr);
                receiver.init(&bytes::Bytes::copy_from_slice(buffer)).expect("parse datagram");
                receiver
                    .parse_submessages()
                    .iter()
                    .filter_map(|submessage| match submessage {
                        TypedSubmessage::AckNack(header, acknack) => Some((
                            acknack.writer_id,
                            acknack.reader_sn_state.bitmap_base().to_i64(),
                            acknack.reader_sn_state.num_bits(),
                            header.final_flag().unwrap_or(false),
                        )),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        acknacks.sort_by_key(|(writer_id, ..)| {
            *writer_id == EntityId::SEDP_BUILTIN_SUBSCRIPTIONS_WRITER
        });

        assert_eq!(
            acknacks,
            vec![
                (EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER, 1, 0, false),
                (EntityId::SEDP_BUILTIN_SUBSCRIPTIONS_WRITER, 1, 0, false),
            ],
            "each SEDP reader must send one preemptive ACKNACK: base 1, empty, no final flag"
        );
    }

    /// A builtin writer transmits because it has data, not because a caller remembered to ask:
    /// `add_change_builtin` used to only insert, so a missed explicit send meant no DATA at all.
    #[test]
    fn adding_a_builtin_change_transmits_it_to_matched_readers() {
        use crate::rtps::logic::user_logic::UserLogic;

        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let transport = Arc::new(CountingTransport::default());
        let sends = transport.sends.clone();
        participant
            .set_user_logic(Arc::new(Some(UserLogic::new(participant.clone(), transport.clone()))));
        participant.wire_builtin_writer_histories_for_test();

        let sedp_writer = participant.sedp_builtin_publications_writer();
        let remote_reader_guid = Guid::new([5u8; 12], EntityId::SEDP_BUILTIN_PUBLICATIONS_READER);
        sedp_writer.matched_reader_add(ReaderProxy::new(
            remote_reader_guid,
            remote_reader_guid.entity_id(),
            vec![Locator::from_ip_v4_addr_and_port(&"127.0.0.1".parse().unwrap(), 7410)],
            Vec::new(),
            SequenceNumber::UNKNOWN,
            SequenceNumber::UNKNOWN,
            false,
            true,
            SubscriptionBuiltinTopicData::default(),
            SequenceNumber::new(0, 0),
        ));

        let change = Arc::new(sedp_writer.new_change(
            ChangeKind::Alive,
            vec![1, 2, 3],
            InstanceHandle::from_guid(&remote_reader_guid),
            None,
        ));
        sedp_writer
            .writer_cache()
            .lock()
            .expect("cache lock")
            .add_change_builtin(change, sedp_writer.as_ref())
            .expect("builtin add");

        assert!(
            *sends.lock().expect("send counter") > 0,
            "the announcement has to reach the matched reader without anyone asking for it"
        );
    }

    /// RTPS 8.5.4.1 makes the builtin endpoints RELIABLE, and the transmit path reads that off
    /// the proxy to decide whether to GAP holes and piggyback a heartbeat.
    #[test]
    fn a_builtin_reader_proxy_is_reliable() {
        let data = SubscriptionBuiltinTopicData::builtin_reliable();
        assert!(
            data.is_reliable(),
            "a builtin reader proxy built from this would suppress GAPs and piggyback heartbeats"
        );
    }

    /// One announcement and one reliable reader, caught up or not per `reader_has_acked`. The
    /// participant comes back because the logic only holds it weakly.
    fn sedp_publications_writer(
        reader_has_acked: bool,
    ) -> (SedpLogic, Arc<Participant>, GuidPrefix, SequenceNumber, Arc<Mutex<usize>>) {
        let transport = Arc::new(CountingTransport::default());
        let sends = Arc::clone(&transport.sends);
        let (sedp_logic, participant, remote_prefix, last_sn) =
            sedp_publications_writer_on(reader_has_acked, transport);
        (sedp_logic, participant, remote_prefix, last_sn, sends)
    }

    fn sedp_publications_writer_on(
        reader_has_acked: bool,
        transport: Arc<CountingTransport>,
    ) -> (SedpLogic, Arc<Participant>, GuidPrefix, SequenceNumber) {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let sedp_logic = SedpLogic::new(participant.clone(), transport);

        let remote_prefix: GuidPrefix = [9u8; 12];
        let writer = participant.sedp_builtin_publications_writer();

        // The announcement lands before any proxy exists, so the builtin pump has nobody to
        // send it to and the counter still reads what this test put on the wire.
        let change =
            Arc::new(writer.new_change(ChangeKind::Alive, vec![0u8; 4], InstanceHandle::NIL, None));
        let last_sn = change.sequence_number();
        writer
            .writer_cache()
            .lock()
            .expect("writer cache")
            .add_change_builtin(change, writer.as_ref())
            .expect("a builtin history accepts a builtin change");

        let acked_sn = if reader_has_acked { last_sn } else { SequenceNumber::new(0, 0) };
        writer.matched_reader_add(ReaderProxy::new(
            Guid::new(remote_prefix, EntityId::SEDP_BUILTIN_PUBLICATIONS_READER),
            EntityId::UNKNOWN,
            vec![Locator::from_ip_v4_addr_and_port(&Ipv4Addr::new(127, 0, 0, 1), 8412)],
            Vec::new(),
            last_sn,
            acked_sn,
            false,
            true,
            SubscriptionBuiltinTopicData::builtin_reliable(),
            SequenceNumber::UNKNOWN,
        ));

        (sedp_logic, participant, remote_prefix, last_sn)
    }

    /// The fixture above with the remote participant known; returns every datagram sent.
    fn sedp_publications_writer_to_known_remote(
    ) -> (SedpLogic, Arc<Participant>, GuidPrefix, Arc<Mutex<Vec<Vec<u8>>>>) {
        let transport = Arc::new(CountingTransport::default());
        let buffers = Arc::clone(&transport.buffers);
        let (sedp_logic, participant, remote_prefix, _last_sn) =
            sedp_publications_writer_on(false, transport);

        let mut remote = SPDPDiscoveredParticipantData::new(
            0,
            remote_prefix,
            Participant::init_builtin_endpoints(),
        );
        remote.add_metatraffic_unicast_locator(Locator::from_ip_v4_addr_and_port(
            &Ipv4Addr::new(127, 0, 0, 1),
            7410,
        ));
        participant.add_remote_participant_proxy_data(remote);

        (sedp_logic, participant, remote_prefix, buffers)
    }

    fn spdp_datagrams(buffers: &Arc<Mutex<Vec<Vec<u8>>>>, receiver_prefix: GuidPrefix) -> usize {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
        buffers
            .lock()
            .expect("send buffers")
            .iter()
            .filter(|buffer| {
                let mut receiver = MessageReceiver::new(receiver_prefix, &addr);
                receiver.init(&bytes::Bytes::copy_from_slice(buffer)).expect("parse datagram");
                receiver.parse_submessages().iter().any(|submessage| {
                    matches!(submessage, TypedSubmessage::Data(_, data, _)
                        if data.writer_id == EntityId::SPDP_BUILTIN_PARTICIPANT_WRITER)
                })
            })
            .count()
    }

    fn run_periodic_publications_heartbeat(sedp_logic: &SedpLogic, remote_prefix: GuidPrefix) {
        sedp_logic
            .send_sedp_periodic_heartbeat_message(
                None,
                BUILTIN_SEDP_HB_PERIOD,
                Arc::new(remote_prefix),
                EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER,
            )
            .expect("the periodic pass runs");
    }

    #[test]
    fn the_sedp_heartbeat_starts_at_100ms_and_backs_off_to_2s() {
        let ms = |a| sedp_hb_interval(a).as_millis();
        assert_eq!(
            [ms(0), ms(5), ms(6), ms(7), ms(9), ms(11), ms(13), ms(15)],
            [100, 100, 100, 200, 400, 800, 1600, 2000]
        );
        assert_eq!(ms(u32::MAX), 2000);
    }

    /// A silent remote gets our SPDP announcement with each of the first heartbeats, no more.
    #[test]
    fn a_silent_remote_is_sent_our_spdp_announcement_only_with_the_first_heartbeats() {
        let (sedp_logic, _participant, remote_prefix, buffers) =
            sedp_publications_writer_to_known_remote();

        for _ in 0..(SPDP_REPEAT_LIMIT + 3) {
            run_periodic_publications_heartbeat(&sedp_logic, remote_prefix);
        }
        assert_eq!(
            spdp_datagrams(&buffers, remote_prefix),
            SPDP_REPEAT_LIMIT as usize,
            "one repeat per heartbeat up to the limit, none after"
        );
    }

    /// A remote that has answered knows us: no repeat, while heartbeats go on.
    #[test]
    fn a_remote_that_has_answered_is_not_sent_our_spdp_announcement_again() {
        let (mut sedp_logic, _participant, remote_prefix, buffers) =
            sedp_publications_writer_to_known_remote();

        // Base 1 acks nothing: the reader answered but is still behind, so heartbeats go on.
        let (header, submessage_header, acknack) = plain_acknack(SequenceNumber::new(0, 1), 1);
        sedp_logic
            .handle_acknack_message(&header, &submessage_header, &acknack)
            .expect("the acknack is accepted");
        let before = buffers.lock().expect("send buffers").len();

        run_periodic_publications_heartbeat(&sedp_logic, remote_prefix);

        assert!(
            buffers.lock().expect("send buffers").len() > before,
            "a reader that is still behind keeps receiving the heartbeat"
        );
        assert_eq!(
            spdp_datagrams(&buffers, remote_prefix),
            0,
            "a remote that has answered already knows us"
        );
    }

    /// An ACKNACK carrying `bitmap_base`, acking everything below it and reporting nothing
    /// missing -- the shape a settled reader sends.
    fn plain_acknack(
        bitmap_base: SequenceNumber,
        count: u32,
    ) -> (Header, SubmessageHeader, AckNack) {
        let (header, _, acknack) = preemptive_acknack(bitmap_base, count);
        let mut flag = SubmessageHeaderFlag::new();
        flag.add_flag(SubmessageFlagType::EndiannessFlag, SubmessageId::ACKNACK);
        flag.add_flag(SubmessageFlagType::FinalFlag, SubmessageId::ACKNACK);
        (header, SubmessageHeader::new(SubmessageId::ACKNACK, flag.flag, 0), acknack)
    }

    /// The same ACKNACK without the final flag: a reader asking for a heartbeat.
    fn preemptive_acknack(
        bitmap_base: SequenceNumber,
        count: u32,
    ) -> (Header, SubmessageHeader, AckNack) {
        let mut flag = SubmessageHeaderFlag::new();
        flag.add_flag(SubmessageFlagType::EndiannessFlag, SubmessageId::ACKNACK);

        (
            Header::new([9u8; 12]),
            SubmessageHeader::new(SubmessageId::ACKNACK, flag.flag, 0),
            AckNack::new(
                EntityId::SEDP_BUILTIN_PUBLICATIONS_READER,
                EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER,
                SequenceNumberSet::new_empty_with_base(bitmap_base),
                count,
            ),
        )
    }

    /// Arms a periodic heartbeat timer under the key the SEDP paths use, with a callback that
    /// counts firings. Returns the participant's timer handler and that counter.
    fn arm_periodic_heartbeat_timer(
        participant: &Participant,
        remote_prefix: GuidPrefix,
        period: StdDuration,
    ) -> (Arc<Mutex<TimerHandler>>, Arc<std::sync::atomic::AtomicUsize>) {
        let timer_handler = TimerHandler::get_instance(participant.guid().prefix());
        let fired = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        {
            let fired = Arc::clone(&fired);
            timer_handler.lock().expect("timer handler").add_timer(
                TimerId::SedpScheduledMessage {
                    remote_prefix,
                    writer_entity_id: EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER,
                },
                period,
                true,
                move || {
                    fired.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                },
            );
        }

        (timer_handler, fired)
    }

    /// Discovery has to go quiet once the remote has acked. The pass used to send one more
    /// heartbeat and only then disarm its own timer, costing a heartbeat plus its ACKNACK.
    #[test]
    fn a_periodic_sedp_heartbeat_is_skipped_once_every_reliable_reader_has_acked() {
        let (sedp_logic, _participant, remote_prefix, _last_sn, sends) =
            sedp_publications_writer(true);

        let before = *sends.lock().expect("send counter");
        sedp_logic
            .send_sedp_periodic_heartbeat_message(
                None,
                StdDuration::from_secs(2),
                Arc::new(remote_prefix),
                EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER,
            )
            .expect("the periodic pass runs");

        assert_eq!(
            *sends.lock().expect("send counter") - before,
            0,
            "an acked SEDP writer must not put another heartbeat on the wire"
        );
    }

    /// Each periodic SEDP HEARTBEAT takes the next count, so a reader never sees a repeat.
    #[test]
    fn builtin_heartbeat_counts_stay_monotonic() {
        let (sedp_logic, participant, remote_prefix, _last_sn, sends) =
            sedp_publications_writer(false);
        let writer = BuiltinEndpointPair::reader_writer_from_entity_id(
            EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER,
            participant.clone(),
        )
        .unwrap()
        .unwrap()
        .writer();
        writer.set_heartbeat_count_for_test(1);

        for _ in 0..2 {
            sedp_logic
                .send_sedp_periodic_heartbeat_message(
                    None,
                    StdDuration::from_secs(2),
                    Arc::new(remote_prefix),
                    EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER,
                )
                .expect("the periodic pass runs");
        }

        assert_eq!(*sends.lock().expect("send counter"), 2);
        assert_eq!(writer.next_heartbeat_count(), 3, "the two passes used counts 1 and 2");
    }

    /// The suppression above must not swallow a heartbeat that is still doing work: a reader
    /// behind the writer's last change has to keep being told what it is missing.
    #[test]
    fn a_periodic_sedp_heartbeat_still_goes_out_while_a_reader_lags() {
        let (sedp_logic, _participant, remote_prefix, _last_sn, sends) =
            sedp_publications_writer(false);

        let before = *sends.lock().expect("send counter");
        sedp_logic
            .send_sedp_periodic_heartbeat_message(
                None,
                StdDuration::from_secs(2),
                Arc::new(remote_prefix),
                EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER,
            )
            .expect("the periodic pass runs");

        assert_eq!(
            *sends.lock().expect("send counter") - before,
            1,
            "a reader that is behind must still receive the heartbeat"
        );
    }

    /// The settling ACKNACK already carries the answer, so the timer drops to the keepalive
    /// period with it. Leaving it to the next periodic pass cost a whole heartbeat_period and a
    /// timer wakeup for nothing.
    #[test]
    fn an_acknack_that_settles_the_remote_slows_the_periodic_heartbeat() {
        let (mut sedp_logic, participant, remote_prefix, last_sn, _sends) =
            sedp_publications_writer(false);
        let (timer_handler, fired) = arm_periodic_heartbeat_timer(
            &participant,
            remote_prefix,
            StdDuration::from_millis(150),
        );

        // Acks everything up to and including the writer's last change.
        let (header, submessage_header, acknack) = plain_acknack(last_sn + 1, 1);
        sedp_logic
            .handle_acknack_message(&header, &submessage_header, &acknack)
            .expect("the acknack is accepted");

        thread::sleep(StdDuration::from_millis(500));
        assert_eq!(
            fired.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the settling ACKNACK should have slowed the heartbeat before it ever fired"
        );

        timer_handler.lock().expect("timer handler").terminate();
    }

    /// ...and an ACKNACK that leaves the reader behind must not disarm anything, or the
    /// announcement it is still missing would never be re-advertised.
    #[test]
    fn an_acknack_that_leaves_the_reader_behind_keeps_the_periodic_heartbeat_armed() {
        let (mut sedp_logic, participant, remote_prefix, _last_sn, _sends) =
            sedp_publications_writer(false);
        let (timer_handler, fired) = arm_periodic_heartbeat_timer(
            &participant,
            remote_prefix,
            StdDuration::from_millis(150),
        );

        // Base 1 acks nothing: the reader is still short of the writer's only change.
        let (header, submessage_header, acknack) = plain_acknack(SequenceNumber::new(0, 1), 1);
        sedp_logic
            .handle_acknack_message(&header, &submessage_header, &acknack)
            .expect("the acknack is accepted");

        thread::sleep(StdDuration::from_millis(500));
        assert!(
            fired.load(std::sync::atomic::Ordering::SeqCst) > 0,
            "a reader that is still behind must keep its heartbeat timer"
        );

        timer_handler.lock().expect("timer handler").terminate();
    }

    /// A new announcement re-arms the heartbeat through a timer that, once settled, is still
    /// there on the keepalive period; a lost announcement must not wait that period out.
    #[test]
    fn re_arming_a_settled_heartbeat_returns_it_to_the_fast_period() {
        let (mut sedp_logic, participant, remote_prefix, last_sn, _sends) =
            sedp_publications_writer(false);
        let fast = StdDuration::from_millis(150);
        let (timer_handler, fired) =
            arm_periodic_heartbeat_timer(&participant, remote_prefix, fast);

        let (header, submessage_header, acknack) = plain_acknack(last_sn + 1, 1);
        sedp_logic
            .handle_acknack_message(&header, &submessage_header, &acknack)
            .expect("the acknack is accepted");
        thread::sleep(StdDuration::from_millis(300));
        let fired_while_settled = fired.load(std::sync::atomic::Ordering::SeqCst);

        sedp_logic
            .register_periodic_send_timer(
                remote_prefix,
                EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER,
                fast,
                MessageType::PeriodicPublicationHeartbeat(None, fast, Arc::new(remote_prefix)),
            )
            .expect("the timer is registered");
        thread::sleep(StdDuration::from_millis(500));
        let fired_after_re_arm = fired.load(std::sync::atomic::Ordering::SeqCst);

        timer_handler.lock().expect("timer handler").terminate();

        assert_eq!(fired_while_settled, 0, "the settled timer must be on the keepalive period");
        assert!(
            fired_after_re_arm > 0,
            "re-arming a settled heartbeat must bring it back to the period it is given"
        );
    }

    /// A reader we hold as having acked everything sends a preemptive ACKNACK only after it
    /// dropped us, so its acknowledgements are void and the fast heartbeat has to come back.
    #[test]
    fn a_preemptive_acknack_from_a_settled_reader_starts_it_over() {
        let (mut sedp_logic, participant, remote_prefix, last_sn, _sends) =
            sedp_publications_writer(false);
        let (timer_handler, fired) = arm_periodic_heartbeat_timer(
            &participant,
            remote_prefix,
            StdDuration::from_millis(150),
        );

        let (header, submessage_header, acknack) = plain_acknack(last_sn + 1, 1);
        sedp_logic
            .handle_acknack_message(&header, &submessage_header, &acknack)
            .expect("the settling acknack is accepted");
        thread::sleep(StdDuration::from_millis(300));
        let fired_while_settled = fired.load(std::sync::atomic::Ordering::SeqCst);

        let (header, submessage_header, preemptive) =
            preemptive_acknack(SequenceNumber::new(0, 0), 2);
        sedp_logic
            .handle_acknack_message(&header, &submessage_header, &preemptive)
            .expect("the preemptive acknack is accepted");
        thread::sleep(StdDuration::from_millis(500));
        let fired_after_preemptive = fired.load(std::sync::atomic::Ordering::SeqCst);
        let acked_after_preemptive = participant
            .sedp_builtin_publications_writer()
            .matched_reader_lookup(Guid::new(
                remote_prefix,
                EntityId::SEDP_BUILTIN_PUBLICATIONS_READER,
            ))
            .expect("the reader stays matched")
            .max_acked_sn();

        timer_handler.lock().expect("timer handler").terminate();

        assert_eq!(fired_while_settled, 0, "the settled timer must be on the keepalive period");
        assert_eq!(
            acked_after_preemptive,
            SequenceNumber::new(0, 0),
            "a preemptive ACKNACK must void what the reader had acked"
        );
        assert!(
            fired_after_preemptive > 0,
            "a preemptive ACKNACK must bring the heartbeat back to the fast period"
        );
    }

    /// A base below 1 is not a valid sequence number set, so a preemptive ACKNACK may also come
    /// as base 1 with nothing missing; only the missing final flag tells it from a plain ack.
    #[test]
    fn a_preemptive_acknack_with_base_one_is_told_apart_by_its_final_flag() {
        let (mut sedp_logic, participant, remote_prefix, last_sn, _sends) =
            sedp_publications_writer(false);
        let acked_sn = || {
            participant
                .sedp_builtin_publications_writer()
                .matched_reader_lookup(Guid::new(
                    remote_prefix,
                    EntityId::SEDP_BUILTIN_PUBLICATIONS_READER,
                ))
                .expect("the reader stays matched")
                .max_acked_sn()
        };

        let (header, submessage_header, acknack) = plain_acknack(last_sn + 1, 1);
        sedp_logic
            .handle_acknack_message(&header, &submessage_header, &acknack)
            .expect("the settling acknack is accepted");
        let (header, submessage_header, final_ack) = plain_acknack(SequenceNumber::new(0, 1), 2);
        sedp_logic
            .handle_acknack_message(&header, &submessage_header, &final_ack)
            .expect("the final-flag acknack is accepted");
        let acked_after_final_ack = acked_sn();
        let (header, submessage_header, preemptive) =
            preemptive_acknack(SequenceNumber::new(0, 1), 3);
        sedp_logic
            .handle_acknack_message(&header, &submessage_header, &preemptive)
            .expect("the preemptive acknack is accepted");
        let acked_after_preemptive = acked_sn();

        assert_eq!(acked_after_final_ack, last_sn, "a final-flag ack must not void any acks");
        assert_eq!(
            acked_after_preemptive,
            SequenceNumber::new(0, 0),
            "base 1 without the final flag is a preemptive ACKNACK and must void the acks"
        );
    }

    /// A writer with nothing announced has nothing a remote could have lost, so a keepalive
    /// heartbeat from it would only cost traffic; a later announcement re-arms the timer.
    #[test]
    fn an_empty_sedp_writer_stops_its_heartbeat_instead_of_keeping_it_alive() {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let transport = Arc::new(CountingTransport::default());
        let sends = Arc::clone(&transport.sends);
        let mut sedp_logic = SedpLogic::new(participant.clone(), transport);
        let remote_prefix: GuidPrefix = [9u8; 12];
        participant.sedp_builtin_publications_writer().matched_reader_add(ReaderProxy::new(
            Guid::new(remote_prefix, EntityId::SEDP_BUILTIN_PUBLICATIONS_READER),
            EntityId::UNKNOWN,
            vec![Locator::from_ip_v4_addr_and_port(&Ipv4Addr::new(127, 0, 0, 1), 8412)],
            Vec::new(),
            SequenceNumber::new(0, 0),
            SequenceNumber::new(0, 0),
            false,
            true,
            SubscriptionBuiltinTopicData::builtin_reliable(),
            SequenceNumber::UNKNOWN,
        ));

        let (header, submessage_header, preemptive) =
            preemptive_acknack(SequenceNumber::new(0, 0), 1);
        sedp_logic
            .handle_acknack_message(&header, &submessage_header, &preemptive)
            .expect("the acknack is accepted");
        run_periodic_publications_heartbeat(&sedp_logic, remote_prefix);
        run_periodic_publications_heartbeat(&sedp_logic, remote_prefix);
        let keepalive_marked = sedp_logic
            .sedp_hb_attempts
            .contains_key(&(remote_prefix, EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER));

        assert_eq!(*sends.lock().expect("send counter"), 0, "an empty writer must stay silent");
        assert!(!keepalive_marked, "an empty writer must not be left on the keepalive period");
    }

    /// A remote that dropped us on its side only still looks settled here, so a final-flag
    /// heartbeat on a slow period is the only thing that makes it ask for what it lost.
    #[test]
    fn a_settled_remote_keeps_getting_a_final_heartbeat() {
        let transport = Arc::new(CountingTransport::default());
        let buffers = Arc::clone(&transport.buffers);
        let (sedp_logic, _participant, remote_prefix, _last_sn) =
            sedp_publications_writer_on(true, transport);

        run_periodic_publications_heartbeat(&sedp_logic, remote_prefix);
        let settling_sends = buffers.lock().expect("send buffers").len();

        run_periodic_publications_heartbeat(&sedp_logic, remote_prefix);
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
        let keepalive_final_flags: Vec<bool> = buffers.lock().expect("send buffers")
            [settling_sends..]
            .iter()
            .flat_map(|buffer| {
                let mut receiver = MessageReceiver::new(remote_prefix, &addr);
                receiver.init(&bytes::Bytes::copy_from_slice(buffer)).expect("parse datagram");
                receiver
                    .parse_submessages()
                    .iter()
                    .filter_map(|submessage| match submessage {
                        TypedSubmessage::Heartbeat(header, _) => {
                            Some(header.final_flag().unwrap_or(false))
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            })
            .collect();

        assert_eq!(settling_sends, 0, "the pass that finds the remote settled must stay silent");
        assert_eq!(
            keepalive_final_flags,
            vec![true],
            "the keepalive pass must send exactly one final-flag heartbeat"
        );
    }

    /// A builtin reader carries its reliability twice: as the `reliability_level` its constructor
    /// takes, and inside the `SubscriptionBuiltinTopicData` it holds. Nothing reads the second
    /// one today, so a disagreement is silent until something does.
    #[test]
    fn a_builtin_reader_agrees_with_itself_about_reliability() {
        use crate::rtps::entities::endpoint::Endpoint as _;

        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let builtin = participant.builtin_endpoints();

        for reader in [
            &builtin.sedp_builtin_publications_reader,
            &builtin.sedp_builtin_subscriptions_reader,
            &builtin.sedp_builtin_topics_reader,
            &builtin.builtin_participant_message_reader,
            &builtin.type_lookup_request_reader,
            &builtin.type_lookup_reply_reader,
        ] {
            let declared = reader.reliability_level() == ReliabilityQosPolicyKind::Reliable;
            let carried = reader
                .subscription_builtin_topic_data()
                .expect("builtin readers always have topic data")
                .is_reliable();
            assert_eq!(
                declared,
                carried,
                "{} declares reliable={declared} but carries reliable={carried}",
                reader.guid()
            );
        }
    }

    const GROUP_READ_TOPIC: &str = "group_gate_read_topic";
    const GROUP_SILENT_TOPIC: &str = "group_gate_silent_topic";

    fn group_publication(
        writer_guid: Guid,
        publisher_guid: Guid,
        topic_name: &str,
    ) -> PublicationBuiltinTopicData {
        let mut publication = PublicationBuiltinTopicData::default();
        publication.set_endpoint_guid(writer_guid);
        publication.set_group_guid(publisher_guid);
        publication.set_topic_name(topic_name.to_string());

        publication
    }

    // A writer of a remote Publisher sitting on a topic this Subscriber does not read never
    // matches, yet it counts in the writerSet its sibling announces, so discovering it is what
    // lets that Heartbeat speak for the whole group.
    #[test]
    fn discovering_the_last_writer_of_a_publisher_releases_what_its_writer_set_held() {
        use crate::rtps::common::entity_kind::EntityKind;
        use crate::rtps::common::guid::GroupDigest;
        use crate::rtps::common::types::TopicKind;
        use crate::rtps::entities::history::cache_change::PresentationInfo;
        use crate::rtps::entities::history::subscriber_history::SubscriberHistoryCache;
        use crate::rtps::messages::submessages::heartbeat;

        let (sedp_logic, participant, _remote_writer_guid) = sedp_logic_with_matched_writer();

        let remote_prefix: GuidPrefix = [0xD0; 12];
        let publisher_guid = Guid::new(
            remote_prefix,
            EntityId::new([0x0A, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_GROUP),
        );
        let matched_writer_guid = Guid::new(
            remote_prefix,
            EntityId::new([0x01, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY),
        );
        let undiscovered_writer_guid = Guid::new(
            remote_prefix,
            EntityId::new([0x02, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY),
        );

        // Only the writer on the topic we read is known, so the discovered set holds one writer.
        participant.remote_publications().entry(GROUP_READ_TOPIC.to_string()).or_default().insert(
            matched_writer_guid,
            group_publication(matched_writer_guid, publisher_guid, GROUP_READ_TOPIC),
        );

        let reader_entity_id =
            EntityId::new([0xA0, 0x00, 0x00], EntityKind::BUILT_IN_READER_NO_KEY);
        let reader = Arc::new(StatefulReader::new(
            Guid::new(participant.guid().prefix(), reader_entity_id),
            TopicKind::NoKey,
            ReliabilityQosPolicyKind::Reliable,
            Vec::new(),
            Vec::new(),
            reader_entity_id,
            false,
            None,
            None,
            SubscriptionBuiltinTopicData::default(),
            participant.guid(),
        ));

        let subscriber_history_cache = Arc::new(Mutex::new(SubscriberHistoryCache::new(
            participant.remote_publications(),
            true,
            true,
        )));
        let subscriber_guid = Guid::new(
            participant.guid().prefix(),
            EntityId::new([0xB0, 0x00, 0x00], EntityKind::USER_DEFINED_READER_GROUP),
        );
        participant
            .register_subscriber_history_cache(
                subscriber_guid,
                Arc::downgrade(&subscriber_history_cache),
            )
            .expect("the cache registers");
        reader.set_subscriber_history_cache(subscriber_history_cache.clone());
        participant.add_reader(GROUP_READ_TOPIC, reader.clone());

        // Group sequence number 3 sits behind a hole at 2, and the Heartbeat that covers the
        // hole names both writers of the Publisher.
        let mut change = CacheChange::new(
            ChangeKind::Alive,
            matched_writer_guid,
            InstanceHandle::default(),
            SequenceNumber::from_i64(2),
            vec![0u8; 4],
            None,
        );
        change.set_presentation_info(PresentationInfo {
            group_seq_num: Some(SequenceNumber::from_i64(3)),
            ..PresentationInfo::default()
        });

        let announced_writer_set = GroupDigest::from_entity_ids(&[
            matched_writer_guid.entity_id(),
            undiscovered_writer_guid.entity_id(),
        ]);

        {
            let mut cache = subscriber_history_cache.lock().expect("cache lock");
            cache
                .add_matched_writer(reader_entity_id, matched_writer_guid, publisher_guid)
                .expect("the writer announced a Publisher");
            cache
                .add_change(reader_entity_id, Arc::new(change), false)
                .expect("the sample is ordered");
            cache
                .record_heartbeat_group_info(
                    matched_writer_guid,
                    heartbeat::GroupInfo {
                        current_gsn: SequenceNumber::from_i64(3),
                        first_gsn: SequenceNumber::from_i64(3),
                        last_gsn: SequenceNumber::from_i64(3),
                        writer_set: announced_writer_set,
                        secure_writer_set: GroupDigest::EMPTY,
                    },
                )
                .expect("the writer is registered");
        }

        assert!(
            subscriber_history_cache.lock().expect("cache lock").flush_pending_changes().is_empty(),
            "the announced writerSet names a writer we have not discovered, so the sample waits"
        );

        sedp_logic
            .handle_publication_builtin_topic_data(
                group_publication(undiscovered_writer_guid, publisher_guid, GROUP_SILENT_TOPIC),
                None,
            )
            .expect("an announcement of a topic nobody reads still registers");

        assert_eq!(
            reader.available_changes().len(),
            1,
            "the discovered set now equals the announced writerSet, so the hole is proven empty"
        );
    }

    /// The per-peer SPDP timer is what keeps a peer's lease on us alive when the announcement is
    /// a broadcast, and a duplicate when the announcement already goes to each known peer.
    #[test]
    fn discovery_repeats_spdp_to_a_peer_only_when_the_transport_does_not_announce_to_it() {
        use crate::rtps::transport::tcp::tcp_transport_plugin::TcpTransportPlugin;
        use crate::rtps::transport::TcpConfig;

        struct SpdpToPeerRecorder {
            inner: Arc<dyn TransportPlugin>,
            sent_at: Arc<Mutex<Vec<Instant>>>,
        }

        impl TransportPlugin for SpdpToPeerRecorder {
            fn send(&self, data: &[u8], target: &SendTarget) -> std::io::Result<()> {
                if let SendTarget::SEDPDiscovery(_) = target {
                    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
                    let mut receiver = MessageReceiver::new([0u8; 12], &addr);
                    receiver.init(&bytes::Bytes::copy_from_slice(data)).expect("parse datagram");
                    let is_spdp = receiver.parse_submessages().iter().any(|submessage| {
                        matches!(submessage, TypedSubmessage::Data(_, data, _)
                            if data.writer_id == EntityId::SPDP_BUILTIN_PARTICIPANT_WRITER)
                    });
                    if is_spdp {
                        self.sent_at.lock().expect("send times").push(Instant::now());
                    }
                }
                self.inner.send(data, target)
            }
            fn can_handle(&self, locator: &Locator) -> bool {
                self.inner.can_handle(locator)
            }
            fn advertised_metatraffic_unicast_locators(&self) -> Vec<Locator> {
                self.inner.advertised_metatraffic_unicast_locators()
            }
            fn advertised_default_unicast_locators(&self) -> Vec<Locator> {
                self.inner.advertised_default_unicast_locators()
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
                self.inner.port()
            }
            fn participant_id(&self) -> u32 {
                self.inner.participant_id()
            }
            fn close(&self) {
                self.inner.close()
            }
            fn announces_to_each_known_peer(&self) -> bool {
                self.inner.announces_to_each_known_peer()
            }
        }

        let spdp_to_peer_after_discovery =
            |make_inner: &dyn Fn(GuidPrefix) -> Arc<dyn TransportPlugin>| -> Vec<StdDuration> {
                let participant =
                    Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
                let sent_at = Arc::new(Mutex::new(Vec::new()));
                let transport = Arc::new(SpdpToPeerRecorder {
                    inner: make_inner(participant.guid().prefix()),
                    sent_at: Arc::clone(&sent_at),
                });
                let sedp_logic = SedpLogic::new(participant.clone(), transport.clone());
                // The sending task drops every message unless all three logics are present. The
                // SPDP logic is never started, so its own periodic announcement stays out of this.
                participant.set_spdp_logic(Arc::new(Some(
                    crate::rtps::logic::spdp_logic::SpdpLogic::new(
                        participant.clone(),
                        transport.clone(),
                        Vec::new(),
                    ),
                )));
                participant.set_sedp_logic(Arc::new(Some(sedp_logic.clone())));
                participant.set_user_logic(Arc::new(Some(
                    crate::rtps::logic::user_logic::UserLogic::new(
                        participant.clone(),
                        transport.clone(),
                    ),
                )));
                SendingHandler::get_instance(participant.clone(), Some(transport.port()));

                let remote_prefix = [7u8; 12];
                let mut remote = SPDPDiscoveredParticipantData::new(
                    0,
                    remote_prefix,
                    Participant::init_builtin_endpoints(),
                );
                remote.add_metatraffic_unicast_locator(Locator::from_tcp_v4(
                    Ipv4Addr::LOCALHOST,
                    7410,
                ));
                let discovered = Instant::now();
                sedp_logic
                    .handle_discovered_participant_data(
                        remote,
                        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7410),
                    )
                    .expect("discovery is handled");

                thread::sleep(StdDuration::from_millis(2600));

                transport.close();
                TimerHandler::get_instance(participant.guid().prefix())
                    .lock()
                    .expect("timer handler")
                    .terminate();
                let sent = sent_at.lock().expect("send times").clone();
                sent.iter().map(|at| at.duration_since(discovered)).collect()
            };

        // What discovery sends lands well inside the first second and the per-peer timer first
        // fires at 2 s, so one second tells the two apart.
        let first_second = |sent: &[StdDuration]| sent.iter().any(|at| at.as_secs() < 1);
        let timed_repeats =
            |sent: &[StdDuration]| sent.iter().filter(|at| at.as_secs() >= 1).count();

        let tcp = spdp_to_peer_after_discovery(&|prefix| {
            Arc::new(
                TcpTransportPlugin::new(
                    0,
                    0,
                    "127.0.0.1".to_string(),
                    vec!["127.0.0.1".to_string()],
                    prefix,
                    TcpConfig {
                        initial_peers: vec!["127.0.0.1:7400".parse().unwrap()],
                        bind_port: Ok(crate::rtps::transport::bind_port::BindPort::Ephemeral),
                        ..TcpConfig::default()
                    },
                )
                .expect("tcp plugin"),
            )
        });
        assert!(first_second(&tcp), "TCP still sends the peer our SPDP on discovery: {tcp:?}");
        assert_eq!(
            timed_repeats(&tcp),
            0,
            "the TCP announcement already reaches the peer every period: {tcp:?}"
        );

        let broadcast = spdp_to_peer_after_discovery(&|_| Arc::new(CountingTransport::default()));
        assert!(first_second(&broadcast), "the peer is sent our SPDP on discovery: {broadcast:?}");
        assert!(
            timed_repeats(&broadcast) > 0,
            "a broadcast cannot tell who heard it, so the peer needs its own timed SPDP: \
             {broadcast:?}"
        );
    }

    const IGNORE_TOPIC: &str = "IgnoreTopic";
    const IGNORE_REMOTE_PREFIX: GuidPrefix = [0xD1; 12];

    fn remote_endpoint_guid(
        key: u8,
        entity_kind: crate::rtps::common::entity_kind::EntityKind,
    ) -> Guid {
        Guid::new(IGNORE_REMOTE_PREFIX, EntityId::new([key, 0x00, 0x00], entity_kind))
    }

    fn remote_publication(writer_guid: Guid) -> PublicationBuiltinTopicData {
        let mut publication = PublicationBuiltinTopicData::default();
        publication.set_endpoint_guid(writer_guid);
        publication.set_topic_name(IGNORE_TOPIC.to_string());

        publication
    }

    fn remote_subscription(reader_guid: Guid) -> SubscriptionBuiltinTopicData {
        let mut subscription = SubscriptionBuiltinTopicData::default();
        subscription.set_endpoint_guid(reader_guid);
        subscription.set_topic_name(IGNORE_TOPIC.to_string());

        subscription
    }

    fn add_local_reader(participant: &Arc<Participant>, key: u8) -> Arc<StatefulReader> {
        use crate::rtps::common::entity_kind::EntityKind;
        use crate::rtps::common::types::TopicKind;

        let entity_id = EntityId::new([key, 0x00, 0x00], EntityKind::USER_DEFINED_READER_NO_KEY);
        let reader_guid = Guid::new(participant.guid().prefix(), entity_id);

        let mut subscription = SubscriptionBuiltinTopicData::default();
        subscription.set_endpoint_guid(reader_guid);
        subscription.set_topic_name(IGNORE_TOPIC.to_string());

        let reader = Arc::new(StatefulReader::new(
            reader_guid,
            TopicKind::NoKey,
            ReliabilityQosPolicyKind::BestEffort,
            Vec::new(),
            Vec::new(),
            entity_id,
            false,
            None,
            None,
            subscription,
            participant.guid(),
        ));
        participant.add_reader(IGNORE_TOPIC, reader.clone());

        reader
    }

    fn add_local_writer(participant: &Arc<Participant>, key: u8) -> Arc<StatefulWriter> {
        use crate::rtps::common::entity_kind::EntityKind;
        use crate::rtps::common::types::TopicKind;

        let entity_id = EntityId::new([key, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY);
        let writer_guid = Guid::new(participant.guid().prefix(), entity_id);

        let mut publication = PublicationBuiltinTopicData::default();
        publication.set_endpoint_guid(writer_guid);
        publication.set_topic_name(IGNORE_TOPIC.to_string());

        let writer = Arc::new(StatefulWriter::new(
            writer_guid,
            Vec::new(),
            Vec::new(),
            ReliabilityQosPolicyKind::BestEffort,
            TopicKind::NoKey,
            entity_id,
            0,
            None,
            publication,
            Arc::downgrade(participant),
        ));
        participant.add_writer(IGNORE_TOPIC, writer.clone()).expect("the writer registers");

        writer
    }

    // Matching a writer that was ignored after its announcement passed the ignore check.
    #[test]
    fn a_local_reader_does_not_match_an_ignored_publication() {
        use crate::rtps::common::entity_kind::EntityKind;

        let (sedp_logic, participant, _) = sedp_logic_with_matched_writer();
        let reader = add_local_reader(&participant, 0xA2);

        let control_writer_guid =
            remote_endpoint_guid(0x03, EntityKind::USER_DEFINED_WRITER_NO_KEY);
        sedp_logic
            .match_reader_with_publication(reader.clone(), remote_publication(control_writer_guid));
        assert!(
            reader.matched_writer_is_matched(control_writer_guid),
            "the control writer must match, or the assertion below proves nothing"
        );

        let ignored_writer_guid =
            remote_endpoint_guid(0x04, EntityKind::USER_DEFINED_WRITER_NO_KEY);
        participant.ignore_publication(ignored_writer_guid).expect("ignore_publication");
        sedp_logic
            .match_reader_with_publication(reader.clone(), remote_publication(ignored_writer_guid));

        assert!(!reader.matched_writer_is_matched(ignored_writer_guid));
    }

    // Matching a reader that was ignored after its announcement passed the ignore check.
    #[test]
    fn a_local_writer_does_not_match_an_ignored_subscription() {
        use crate::rtps::common::entity_kind::EntityKind;

        let (sedp_logic, participant, _) = sedp_logic_with_matched_writer();
        let writer = add_local_writer(&participant, 0xB2);

        let control_reader_guid =
            remote_endpoint_guid(0x07, EntityKind::USER_DEFINED_READER_NO_KEY);
        sedp_logic
            .match_writer_with_subscription(
                writer.clone(),
                remote_subscription(control_reader_guid),
            )
            .expect("the control subscription is matched");
        assert!(
            writer.matched_reader_is_matched(control_reader_guid),
            "the control reader must match, or the assertion below proves nothing"
        );

        let ignored_reader_guid =
            remote_endpoint_guid(0x08, EntityKind::USER_DEFINED_READER_NO_KEY);
        participant.ignore_subscription(ignored_reader_guid).expect("ignore_subscription");
        let _ = sedp_logic.match_writer_with_subscription(
            writer.clone(),
            remote_subscription(ignored_reader_guid),
        );

        assert!(!writer.matched_reader_is_matched(ignored_reader_guid));
    }

    #[test]
    fn participant_data_from_another_domain_does_not_start_liveliness_monitoring() {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let sedp_logic =
            SedpLogic::new(participant.clone(), Arc::new(CountingTransport::default()));
        let remote =
            SPDPDiscoveredParticipantData::new(1, [7u8; 12], Participant::init_builtin_endpoints());

        sedp_logic
            .handle_discovered_participant_data(
                remote,
                SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7410),
            )
            .expect("discovery is handled");

        let monitor = participant.liveliness_monitor();
        assert!(monitor.lock().expect("liveliness monitor lock").is_none());
    }

    const BEHIND_NAT: [u8; 12] = [7u8; 12];

    fn nat_source() -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 5)), 40001)
    }

    fn private_quic_locator() -> Locator {
        Locator::from_quic_v4(Ipv4Addr::new(192, 168, 1, 10), 7410)
    }

    fn logic_for_reversal() -> (Arc<Participant>, SedpLogic) {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let sedp_logic =
            SedpLogic::new(participant.clone(), Arc::new(CountingTransport::default()));
        (participant, sedp_logic)
    }

    fn announced_from_a_private_address() -> SPDPDiscoveredParticipantData {
        let mut data = SPDPDiscoveredParticipantData::new(
            0,
            BEHIND_NAT,
            Participant::init_builtin_endpoints(),
        );
        data.add_metatraffic_unicast_locator(private_quic_locator());
        data.add_default_unicast_locator(private_quic_locator());
        data
    }

    #[test]
    fn the_spdp_of_a_peer_with_a_quic_listener_is_kept_as_announced() {
        let (participant, sedp_logic) = logic_for_reversal();
        participant.note_quic_source(BEHIND_NAT, nat_source());
        let mut data = announced_from_a_private_address();

        sedp_logic.resolve_reachable_locators(&mut data).expect("redirected");

        assert_eq!(data.metatraffic_unicast_locator_list(), &vec![private_quic_locator()]);
        assert_eq!(data.default_unicast_locator_list(), &vec![private_quic_locator()]);
    }

    fn reply_to_nat_source() -> Locator {
        Locator::from_quic_v4_reply(BEHIND_NAT, Ipv4Addr::new(203, 0, 113, 5), 40001)
    }

    fn announced_without_a_quic_listener() -> SPDPDiscoveredParticipantData {
        SPDPDiscoveredParticipantData::new(0, BEHIND_NAT, Participant::init_builtin_endpoints())
    }

    #[test]
    fn the_spdp_of_a_dial_only_peer_gains_a_reply_locator() {
        let (participant, sedp_logic) = logic_for_reversal();
        participant.note_quic_source(BEHIND_NAT, nat_source());
        let mut data = announced_without_a_quic_listener();

        sedp_logic.resolve_reachable_locators(&mut data).expect("redirected");

        assert_eq!(data.metatraffic_unicast_locator_list(), &vec![reply_to_nat_source()]);
        assert_eq!(data.default_unicast_locator_list(), &vec![reply_to_nat_source()]);
    }

    #[test]
    fn the_spdp_of_a_co_located_dial_only_peer_gains_a_reply_locator() {
        let (participant, sedp_logic) = logic_for_reversal();
        let loopback_source = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 40001);
        participant.remote_is_same_host(BEHIND_NAT, Some(loopback_source));
        participant.note_quic_source(BEHIND_NAT, loopback_source);
        let mut data = announced_without_a_quic_listener();

        sedp_logic.resolve_reachable_locators(&mut data).expect("redirected");

        let reply = vec![Locator::from_quic_v4_reply(BEHIND_NAT, Ipv4Addr::LOCALHOST, 40001)];
        assert_eq!(data.metatraffic_unicast_locator_list(), &reply);
        assert_eq!(data.default_unicast_locator_list(), &reply);
    }

    #[test]
    fn the_spdp_of_a_dial_only_peer_never_heard_over_quic_gains_nothing() {
        let (_participant, sedp_logic) = logic_for_reversal();
        let mut data = announced_without_a_quic_listener();

        sedp_logic.resolve_reachable_locators(&mut data).expect("redirected");

        assert!(data.metatraffic_unicast_locator_list().is_empty());
        assert!(data.default_unicast_locator_list().is_empty());
    }

    #[test]
    fn the_spdp_of_a_peer_never_heard_over_quic_is_kept_as_announced() {
        let (_participant, sedp_logic) = logic_for_reversal();
        let mut data = announced_from_a_private_address();

        sedp_logic.resolve_reachable_locators(&mut data).expect("redirected");

        assert_eq!(data.metatraffic_unicast_locator_list(), &vec![private_quic_locator()]);
        assert_eq!(data.default_unicast_locator_list(), &vec![private_quic_locator()]);
    }

    #[test]
    fn the_spdp_of_a_co_located_peer_keeps_the_same_host_route() {
        let (participant, sedp_logic) = logic_for_reversal();
        let loopback_source = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 40001);
        participant.remote_is_same_host(BEHIND_NAT, Some(loopback_source));
        participant.note_quic_source(BEHIND_NAT, loopback_source);
        let mut data = announced_from_a_private_address();

        sedp_logic.resolve_reachable_locators(&mut data).expect("redirected");

        assert_eq!(data.metatraffic_unicast_locator_list(), &vec![private_quic_locator()]);
    }

    #[test]
    fn the_endpoints_of_a_peer_with_a_quic_listener_are_left_as_announced() {
        let (participant, sedp_logic) = logic_for_reversal();
        participant.note_quic_source(BEHIND_NAT, nat_source());

        assert_eq!(
            sedp_logic.endpoint_unicast_locators(vec![private_quic_locator()], BEHIND_NAT),
            vec![private_quic_locator()]
        );
    }

    #[test]
    fn the_endpoints_of_a_dial_only_peer_go_to_its_reply_locator() {
        let (participant, sedp_logic) = logic_for_reversal();
        participant.note_quic_source(BEHIND_NAT, nat_source());

        assert_eq!(
            sedp_logic.endpoint_unicast_locators(Vec::new(), BEHIND_NAT),
            vec![reply_to_nat_source()]
        );
    }

    #[test]
    fn the_endpoints_of_a_co_located_dial_only_peer_go_to_its_reply_locator() {
        let (participant, sedp_logic) = logic_for_reversal();
        let loopback_source = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 40001);
        participant.remote_is_same_host(BEHIND_NAT, Some(loopback_source));
        participant.note_quic_source(BEHIND_NAT, loopback_source);

        assert_eq!(
            sedp_logic.endpoint_unicast_locators(Vec::new(), BEHIND_NAT),
            vec![Locator::from_quic_v4_reply(BEHIND_NAT, Ipv4Addr::LOCALHOST, 40001)]
        );
    }

    #[test]
    fn the_endpoints_of_a_peer_never_heard_over_quic_are_left_as_announced() {
        let (_participant, sedp_logic) = logic_for_reversal();

        assert_eq!(
            sedp_logic.endpoint_unicast_locators(vec![private_quic_locator()], BEHIND_NAT),
            vec![private_quic_locator()]
        );
    }

    #[test]
    fn the_endpoints_of_a_co_located_peer_keep_the_same_host_route() {
        let (participant, sedp_logic) = logic_for_reversal();
        let loopback_source = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 40001);
        participant.remote_is_same_host(BEHIND_NAT, Some(loopback_source));
        participant.note_quic_source(BEHIND_NAT, loopback_source);
        let announced = vec![Locator::from_quic_v4(Ipv4Addr::LOCALHOST, 7410)];

        assert_eq!(sedp_logic.endpoint_unicast_locators(announced.clone(), BEHIND_NAT), announced);
    }

    /// The same-host route still applies to a peer heard over QUIC: an address
    /// this host owns is narrowed to the loopback one, as without reversal.
    #[test]
    fn the_endpoints_of_a_co_located_quic_peer_are_narrowed_to_loopback() {
        let (participant, sedp_logic) = logic_for_reversal();
        let loopback_source = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 40001);
        participant.remote_is_same_host(BEHIND_NAT, Some(loopback_source));
        participant.note_quic_source(BEHIND_NAT, loopback_source);
        let announced = vec![Locator::from_quic_v4(Ipv4Addr::new(127, 0, 0, 5), 7410)];

        assert_eq!(
            sedp_logic.endpoint_unicast_locators(announced, BEHIND_NAT),
            vec![Locator::from_quic_v4(Ipv4Addr::LOCALHOST, 7410)]
        );
    }

    const INTRODUCED: [u8; 12] = [8u8; 12];

    fn second_nic_quic_locator() -> Locator {
        Locator::from_quic_v4(Ipv4Addr::new(172, 16, 0, 5), 7410)
    }

    fn routed_from(owner: GuidPrefix, locator: &Locator) -> Locator {
        Locator::from_quic_v4_routed(owner, locator.to_ip_v4_addr(), locator.port())
    }

    /// Stands in for the QUIC transport: the Bridge introduced `INTRODUCED`,
    /// which sits behind another NAT, so every locator it announced leads to
    /// one public mapping.
    struct RoutingTransport;

    impl TransportPlugin for RoutingTransport {
        fn send(&self, _data: &[u8], _target: &SendTarget) -> std::io::Result<()> {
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
        fn routed_locators(&self, owner: GuidPrefix, locators: Vec<Locator>) -> Vec<Locator> {
            if owner != INTRODUCED {
                return locators;
            }
            let public = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 1)), 7410);
            crate::rtps::common::locator::routed_quic_locators(owner, &locators, |_| Some(public))
        }
    }

    /// Records the sources the participant hands on, as the QUIC transport keeps them.
    #[derive(Default)]
    struct SourceRecorder {
        heard: std::sync::Mutex<Vec<(GuidPrefix, SocketAddr)>>,
    }

    impl TransportPlugin for SourceRecorder {
        fn send(&self, _data: &[u8], _target: &SendTarget) -> std::io::Result<()> {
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
        fn note_quic_source(&self, owner: GuidPrefix, source: SocketAddr) {
            self.heard.lock().unwrap().push((owner, source));
        }
    }

    /// The transport answers reply locators where their owner was heard last,
    /// so it hears of every source the participant notes.
    #[test]
    fn a_noted_quic_source_reaches_the_transport() {
        let participant = Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new());
        let recorder = Arc::new(SourceRecorder::default());
        participant.set_transport_for_tests(recorder.clone());

        participant.note_quic_source(BEHIND_NAT, nat_source());

        assert_eq!(*recorder.heard.lock().unwrap(), vec![(BEHIND_NAT, nat_source())]);
        assert_eq!(participant.quic_source(BEHIND_NAT), Some(nat_source()));
    }

    fn logic_with_a_bridge() -> (Arc<Participant>, SedpLogic) {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let transport: Arc<dyn TransportPlugin> = Arc::new(RoutingTransport);
        participant.set_transport_for_tests(transport.clone());
        let sedp_logic = SedpLogic::new(participant.clone(), transport);
        (participant, sedp_logic)
    }

    fn announced_by(prefix: GuidPrefix, locators: &[Locator]) -> SPDPDiscoveredParticipantData {
        let mut data =
            SPDPDiscoveredParticipantData::new(0, prefix, Participant::init_builtin_endpoints());
        for locator in locators {
            data.add_metatraffic_unicast_locator(locator.clone());
            data.add_default_unicast_locator(locator.clone());
        }
        data
    }

    #[test]
    fn a_transport_without_routes_leaves_locators_as_announced() {
        let transport = CountingTransport::default();

        assert_eq!(
            transport.routed_locators(INTRODUCED, vec![private_quic_locator()]),
            vec![private_quic_locator()]
        );
    }

    #[test]
    fn a_participant_without_a_transport_leaves_locators_as_announced() {
        let participant = Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new());

        assert_eq!(
            participant.routed_locators(INTRODUCED, vec![private_quic_locator()]),
            vec![private_quic_locator()]
        );
    }

    /// Both unicast lists of an introduced peer are handed to the transport,
    /// which here collapses two NICs behind one NAT into one routed locator.
    #[test]
    fn the_spdp_of_an_introduced_peer_is_routed_by_the_transport() {
        let (participant, sedp_logic) = logic_with_a_bridge();
        participant.note_quic_source(INTRODUCED, nat_source());
        let mut data =
            announced_by(INTRODUCED, &[private_quic_locator(), second_nic_quic_locator()]);

        sedp_logic.resolve_reachable_locators(&mut data).expect("redirected");

        let routed = vec![routed_from(INTRODUCED, &private_quic_locator())];
        assert_eq!(data.metatraffic_unicast_locator_list(), &routed);
        assert_eq!(data.default_unicast_locator_list(), &routed);
    }

    /// Routing does not wait on the QUIC source: the Bridge's introduction is
    /// the evidence, not where the last message came from.
    #[test]
    fn the_spdp_of_an_introduced_peer_is_routed_before_it_is_heard_over_quic() {
        let (_participant, sedp_logic) = logic_with_a_bridge();
        let mut data = announced_by(INTRODUCED, &[private_quic_locator()]);

        sedp_logic.resolve_reachable_locators(&mut data).expect("redirected");

        assert_eq!(
            data.metatraffic_unicast_locator_list(),
            &vec![routed_from(INTRODUCED, &private_quic_locator())]
        );
    }

    #[test]
    fn the_spdp_of_a_peer_nobody_introduced_is_kept_as_announced() {
        let (participant, sedp_logic) = logic_with_a_bridge();
        participant.note_quic_source(BEHIND_NAT, nat_source());
        let mut data = announced_from_a_private_address();

        sedp_logic.resolve_reachable_locators(&mut data).expect("redirected");

        assert_eq!(data.metatraffic_unicast_locator_list(), &vec![private_quic_locator()]);
        assert_eq!(data.default_unicast_locator_list(), &vec![private_quic_locator()]);
    }

    /// An introduced peer without a listener is still answered over the
    /// connection it opened: the reply locator is left to the reply path.
    #[test]
    fn the_spdp_of_an_introduced_dial_only_peer_keeps_its_reply_locator() {
        let (participant, sedp_logic) = logic_with_a_bridge();
        participant.note_quic_source(INTRODUCED, nat_source());
        let mut data = announced_by(INTRODUCED, &[]);

        sedp_logic.resolve_reachable_locators(&mut data).expect("redirected");

        let reply = Locator::from_quic_v4_reply(INTRODUCED, Ipv4Addr::new(203, 0, 113, 5), 40001);
        assert_eq!(data.metatraffic_unicast_locator_list(), &vec![reply.clone()]);
        assert_eq!(data.default_unicast_locator_list(), &vec![reply]);
    }

    #[test]
    fn the_endpoints_of_an_introduced_peer_are_routed_by_the_transport() {
        let (participant, sedp_logic) = logic_with_a_bridge();
        participant.note_quic_source(INTRODUCED, nat_source());

        assert_eq!(
            sedp_logic.endpoint_unicast_locators(
                vec![private_quic_locator(), second_nic_quic_locator()],
                INTRODUCED,
            ),
            vec![routed_from(INTRODUCED, &private_quic_locator())]
        );
    }

    #[test]
    fn the_endpoints_of_an_introduced_peer_are_routed_before_it_is_heard_over_quic() {
        let (_participant, sedp_logic) = logic_with_a_bridge();

        assert_eq!(
            sedp_logic.endpoint_unicast_locators(vec![private_quic_locator()], INTRODUCED),
            vec![routed_from(INTRODUCED, &private_quic_locator())]
        );
    }

    #[test]
    fn the_endpoints_of_a_peer_nobody_introduced_are_left_as_announced() {
        let (participant, sedp_logic) = logic_with_a_bridge();
        participant.note_quic_source(BEHIND_NAT, nat_source());

        assert_eq!(
            sedp_logic.endpoint_unicast_locators(vec![private_quic_locator()], BEHIND_NAT),
            vec![private_quic_locator()]
        );
    }

    fn names(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn partition_lists_match_on_any_shared_name_and_default_is_empty_name() {
        assert!(is_partition_compatible(&[], &[]));
        assert!(is_partition_compatible(&names(&[""]), &[]));
        assert!(is_partition_compatible(&[], &names(&[""])));
        assert!(is_partition_compatible(&names(&["a", "b"]), &names(&["c", "b"])));
        assert!(!is_partition_compatible(&names(&["p1"]), &[]));
        assert!(!is_partition_compatible(&names(&["p1"]), &names(&["P1"])));
    }

    #[test]
    fn partition_wildcards_apply_on_either_side() {
        for (pattern, name) in [("p*", "p1"), ("*", "p1"), ("p?", "p1"), ("[pq]1", "p1"), ("*", "")]
        {
            assert!(is_partition_compatible(&names(&[pattern]), &names(&[name])), "{pattern}");
            assert!(is_partition_compatible(&names(&[name]), &names(&[pattern])), "{pattern}");
        }
        assert!(is_partition_compatible(&names(&["*"]), &[]));
        assert!(!is_partition_compatible(&names(&["p?"]), &names(&["p12"])));
    }

    #[test]
    fn two_wildcard_partition_names_never_match() {
        assert!(!is_partition_compatible(&names(&["p*"]), &names(&["p*"])));
        assert!(!is_partition_compatible(&names(&["*"]), &names(&["p?"])));
    }

    #[test]
    fn fnmatch_follows_posix_rules() {
        assert!(fnmatch("a*b*c", "aXXbYc"));
        assert!(!fnmatch("a*b*c", "aXXbY"));
        assert!(fnmatch("sensor/*", "sensor/a/b"));
        assert!(fnmatch("[a-c]x", "bx"));
        assert!(!fnmatch("[!a-c]x", "bx"));
        assert!(fnmatch("[^a-c]x", "dx"));
        assert!(fnmatch("[]]", "]"));
        assert!(fnmatch("a[b", "a[b"));
        assert!(fnmatch("파티*", "파티션"));
        assert!(fnmatch("p\\*", "p*"));
        assert!(!fnmatch("p\\*", "p1"));
        assert!(!has_wildcard("p\\*"));
        assert!(!has_wildcard("a[b"));
        assert!(has_wildcard("a[b]"));
    }
}
