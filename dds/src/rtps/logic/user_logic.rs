//! User traffic logic for RTPS protocol.
//!
//! This module handles user-level data exchange including
//! writer/reader message processing and data fragmentation.

use chrono::{DateTime, Utc};
use log::{debug, trace, warn};
// use rand::Rng;
use std::collections::{BTreeSet, HashMap};
use std::num::NonZeroU32;
use std::ops::Add;
use std::time::{Duration, Instant};

use crate::common::instance_handle::InstanceHandle;
use crate::rtps::common::count_filter::should_accept_count;
use crate::rtps::common::entity_id::EntityId;
use crate::rtps::common::guid::{GroupDigest, Guid, GuidPrefix};
use crate::rtps::common::locator::Locator;
use crate::rtps::common::parameters::ParameterList;
use crate::rtps::common::rtps_error_code::{RtpsError, RtpsErrorCode, RtpsResult};
use crate::rtps::common::sequence::SequenceNumber;
use crate::rtps::common::types::ChangeKind;
use crate::rtps::common::types::DomainId;
use crate::rtps::entities::endpoint::Endpoint;
use crate::rtps::entities::entity::Entity;
use crate::rtps::entities::history::cache_change::{CacheChange, PresentationInfo};
use crate::rtps::entities::history::history_cache::HistoryCache;
use crate::rtps::entities::history::reader_history::CoherentSetCloseResult;
use crate::rtps::entities::history::subscriber_history::SubscriberHistoryCache;
use crate::rtps::entities::history::writer_history::WriterHistoryCache;
use crate::rtps::entities::reader::{
    FragmentInfo, FragmentSet, Reader, ReaderCallbackLease, StatefulReader, StatelessReader,
    WriterProxy,
};
use crate::rtps::entities::writer::reader_locator::ReaderLocator;
use crate::rtps::entities::writer::reader_proxy::ReaderProxy;
use crate::rtps::entities::writer::{StatefulWriter, StatelessWriter, Writer};
use crate::rtps::logic::common::{
    impl_participant_accessor, impl_unicast_thread_handler, ParticipantAccessor,
    UnicastThreadHandler,
};
use crate::rtps::logic::message_processor::multicast_message_processor::MulticastMessageProcessor;
use crate::rtps::logic::message_processor::unicast_message_processor::UnicastMessageProcessor;
use crate::rtps::logic::multicast_eligibility::{
    group_can_carry_change, group_start_sequence_number, group_targets_by_multicast,
    readers_listening_on,
};
use crate::rtps::messages::header::Header;
use crate::rtps::messages::message_creator::{AckNackRequest, MessageCreator};
use crate::rtps::messages::submessage_header::SubmessageHeader;
use crate::rtps::messages::submessages::ack_nack::AckNack;
use crate::rtps::messages::submessages::data::Data;
use crate::rtps::messages::submessages::data_frag::{DataFrag, FragmentBuffer};
use crate::rtps::messages::submessages::gap::Gap;
use crate::rtps::messages::submessages::heartbeat::Heartbeat;
use crate::rtps::messages::submessages::heartbeat_frag::HeartbeatFrag;
use crate::rtps::messages::submessages::nack_frag::NackFrag;
use crate::rtps::messages::submessages::{gap, heartbeat};
use crate::rtps::task::sending_handler::{MessageType, SendingHandler};
use crate::rtps::task::user_traffic::user_multicast_listening_task::UserMulticastListeningTask;
use crate::rtps::task::user_traffic::user_unicast_listening_task::UserUnicastListeningTask;
use crate::rtps::transport::plugin::LoopWaker;
use crate::rtps::transport::plugin::{MessageSource, SendTarget, TransportPlugin};
use crate::rtps::{
    entities::participant::Participant, messages::message_receiver::MessageReceiver,
};
use crate::serialize::pl_cdr::InlineQosParameters;
use crate::utils::timer::{timer_handler::TimerHandler, timer_id::TimerId};
use dashmap::DashMap;

use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::thread::{self, JoinHandle};

/// How many in-progress fragmented samples a participant holds before the oldest are evicted.
/// One entry per (writer, reader, sample), so several readers of one topic each take a slot.
const FRAGMENT_BUFFER_LIMIT: usize = 128;
// Bytes those buffers may reserve together; a sample whose buffers alone exceed this is refused.
const FRAGMENT_BUFFER_BYTES: usize = 1024 * 1024 * 1024;
// Payload one writer may pin waiting for a hole. In bytes because what it protects is the
// allocator reuse the receive path needs, and a sample is a kilobyte or a megabyte.
const IN_ORDER_BUFFER_BYTES: usize = 16 * 1024 * 1024;

/// Everything a deferred NACK_FRAG needs to build itself, so it can be re-armed without the
/// caller's stack.
#[derive(Clone)]
struct NackFragRequest {
    writer_proxies: Arc<Mutex<Vec<WriterProxy>>>,
    transport: Arc<dyn TransportPlugin>,
    participant: Arc<Participant>,
    reader_guid: Guid,
    remote_writer_guid: Guid,
    /// The arming heartbeat's `last_sn`. A later sample may still be arriving, so its gaps are
    /// not losses yet.
    last_sn: SequenceNumber,
    /// Re-asks left before the periodic heartbeat takes over again. Bounded so a writer that
    /// has gone away, with its proxy still matched, cannot be re-asked forever.
    retries_left: u32,
    /// Delay before re-asking when a request got no reply. From QoS, but carried here rather
    /// than re-read on re-arm, because the request itself is rebuilt from scratch each time.
    retry_delay: Duration,
}

impl NackFragRequest {
    fn timer_id(&self) -> TimerId {
        TimerId::NackFrag {
            reader_entity_id: self.reader_guid.entity_id(),
            remote_writer_guid: self.remote_writer_guid,
        }
    }

    /// Asks for every incomplete sample up to `last_sn` not asked for within `retry_delay`.
    /// Returns whether any is still incomplete, i.e. whether a retry is owed.
    fn fire(&self) -> bool {
        let (messages, locators, outstanding) = {
            let Ok(mut proxies) = self.writer_proxies.lock() else {
                warn!("Failed to acquire writer_proxies lock");
                return false;
            };
            let Some(proxy) = proxies
                .iter_mut()
                .find(|proxy| proxy.remote_writer_guid() == self.remote_writer_guid)
            else {
                return false;
            };

            // Not only the oldest: under sustained loss that is the sample the writer drops
            // next, and the newer ones would become oldest only once they too are out of reach.
            let due = proxy.take_nackfrag_due(self.last_sn, Instant::now(), self.retry_delay);
            let mut messages = Vec::new();
            for sn in due {
                // Recomputed rather than carried: fragments may have arrived since this was
                // scheduled, and re-requesting them would pull the whole sample down again.
                let mut missing_fragments = proxy.get_ascending_missing_fn_list(sn);
                // The incomplete fragmented sample is recovered by NACK_FRAG alone: an ACKNACK
                // that also nacks it would make the writer resend it whole from fragment 1.
                let first_nackfrag_count = proxy.nackfrag_count().wrapping_add(1);
                match MessageCreator::create_multiple_nackfrag_msgs(
                    self.participant.guid(),
                    proxy.remote_writer_guid(),
                    self.reader_guid.entity_id(),
                    proxy.remote_writer_guid().entity_id(),
                    sn,
                    &mut missing_fragments,
                    first_nackfrag_count,
                ) {
                    Ok((sample_messages, consumed_count)) => {
                        for _ in 0..consumed_count {
                            proxy.increase_nackfrag_count();
                        }
                        messages.extend(sample_messages);
                    }
                    Err(e) => warn!("[UserLogic] Failed to create NACK_FRAG: {:?}", e),
                }
            }
            let outstanding =
                proxy.first_incomplete_fragmented_sn(SequenceNumber::ZERO, self.last_sn).is_some();

            // Same SHM > TCP > UDP priority filter as send_rtps_message_to_locators, with
            // can_handle guarding the local-side reachability.
            let locs: Vec<&Locator> = proxy.unicast_locator_list().iter().collect();
            let try_kind = |is_kind: fn(&Locator) -> bool| -> Option<Vec<&Locator>> {
                let v: Vec<&Locator> = locs
                    .iter()
                    .copied()
                    .filter(|l| is_kind(l) && self.transport.can_handle(l))
                    .collect();
                (!v.is_empty()).then_some(v)
            };
            let chosen: Vec<Locator> = try_kind(Locator::is_shm)
                .or_else(|| try_kind(Locator::is_tcp))
                .or_else(|| try_kind(Locator::is_udp))
                .unwrap_or(locs)
                .into_iter()
                .cloned()
                .collect();
            (messages, chosen, outstanding)
        }; // released before sending: the receive path takes this lock on every DATA_FRAG

        for buffer in &messages {
            for locator in &locators {
                match self.transport.send(buffer, &SendTarget::UserData(locator)) {
                    Ok(_) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::Unsupported => {
                        warn!("[UserLogic] {} locator found but no {} sender available", e, e);
                    }
                    Err(e) => warn!("[UserLogic] Failed to send NACK_FRAG: {:?}", e),
                }
            }
        }

        outstanding
    }
}

/// Arms `request` to fire after `delay`, re-arming itself at `request.retry_delay` for as long
/// as fragments stay missing.
///
/// A named function rather than a self-referencing closure: the callback cannot clone itself, and
/// a non-repeating timer is dropped after it triggers, so re-adding the same `TimerId` from
/// inside the callback lands on the next tick against an empty slot.
///
/// A zero `delay` still goes through the timer, firing on its next pass: the arming site holds
/// the reader's `writer_proxies` lock and `fire()` takes it again, so firing inline would
/// deadlock.
fn schedule_nackfrag(request: NackFragRequest, delay: Duration) {
    let timer_handler = TimerHandler::get_instance(request.participant.guid().prefix());
    let Ok(handler) = timer_handler.lock() else {
        warn!("Failed to acquire timer handler lock for NACK_FRAG");
        return;
    };
    let timer_id = request.timer_id();
    handler.add_timer(timer_id, delay, false, move || {
        if request.fire() && request.retries_left > 0 {
            let mut next = request.clone();
            next.retries_left -= 1;
            // `next` is moved into the call below, so its Copy field is read out first.
            let retry_delay = next.retry_delay;
            schedule_nackfrag(next, retry_delay);
        }
    });
}

/// Maximal runs of consecutive fragment numbers, as `(start, count)`.
///
/// A repair request is sparse, but one DATA_FRAG submessage carries only consecutive
/// fragments, so each run is packed on its own. Numbers outside `1..=total` are dropped.
fn contiguous_fragment_runs(fragments: &BTreeSet<u32>, total: u32) -> Vec<(u32, u32)> {
    let mut runs: Vec<(u32, u32)> = Vec::new();
    for &fragment_num in fragments.iter().filter(|&&n| n >= 1 && n <= total) {
        match runs.last_mut() {
            Some((start, count)) if *start + *count == fragment_num => *count += 1,
            _ => runs.push((fragment_num, 1)),
        }
    }
    runs
}

/// One entry per DATA_FRAG submessage needed to send `runs`, as `(fragment_num, count,
/// is_last)`, packing up to `frags_per_msg` fragments per submessage.
///
/// `is_last` is `true` for exactly one entry: the final chunk of the final run, i.e. the
/// submessage carrying the highest requested fragment. That is the only one that should
/// piggyback a heartbeat, so the repair burst is advertised only once it is fully sent.
///
/// `frags_per_msg` is `NonZeroU32` so a zero budget cannot make `offset` stall: the loop
/// below would spin forever, while `writer_cache` and `reader_proxies` are both held.
fn fragment_send_plan(runs: &[(u32, u32)], frags_per_msg: NonZeroU32) -> Vec<(u32, u32, bool)> {
    let last_run_index = runs.len().saturating_sub(1);
    let mut plan = Vec::new();
    for (run_index, &(run_start, run_len)) in runs.iter().enumerate() {
        let mut offset = 0;
        while offset < run_len {
            let count = std::cmp::min(frags_per_msg.get(), run_len - offset);
            let is_last = run_index == last_run_index && offset + count == run_len;
            plan.push((run_start + offset, count, is_last));
            offset += count;
        }
    }
    plan
}

/// Receive buffer assumed for a peer that advertised none and when this participant's own
/// transport reports none either. Low enough that no real socket is smaller.
const RECEIVE_BUFFER_FLOOR_BYTES: usize = 128 * 1024;

/// IPv4 (20) + UDP (8) headers. The kernel charges the receive buffer for these alongside the
/// RTPS message, so a window that counted only RTPS bytes would overshoot the socket.
const UDP_IP_HEADER_BYTES: usize = 28;

/// Everything `create_data_frag_msg` writes except the payload and its alignment padding:
/// RTPS header (20) + INFO_DST (4 + 12) + INFO_TS (4 + 8) + the DATA_FRAG submessage header (4)
/// and its fixed fields (32). `data_frag_datagram_bytes_match_the_builder` pins this down.
const DATA_FRAG_FIXED_BYTES: usize = 20 + 16 + 12 + 4 + 32;

/// A piggybacked HEARTBEAT: submessage header (4) plus its fixed body (28).
const HEARTBEAT_SUBMESSAGE_BYTES: usize = 32;

/// Wire bytes one writer may put toward one remote participant in a single send: two thirds of
/// the receive buffer that participant reports, the last third left for the per-datagram
/// overhead the kernel charges on top of the bytes counted here.
///
/// Resolution order is the peer's advertised value, then our own socket's, then a floor. A
/// value that failed validation at parse arrives as `None`, indistinguishable from absence.
fn receive_window_bytes(advertised: Option<usize>, own: Option<usize>) -> usize {
    advertised.or(own).unwrap_or(RECEIVE_BUFFER_FLOOR_BYTES).saturating_mul(2) / 3
}

/// What one DATA_FRAG datagram costs the peer's receive buffer.
fn data_frag_datagram_bytes(payload_bytes: usize, with_heartbeat: bool) -> usize {
    DATA_FRAG_FIXED_BYTES
        + payload_bytes.next_multiple_of(4)
        + if with_heartbeat { HEARTBEAT_SUBMESSAGE_BYTES } else { 0 }
        + UDP_IP_HEADER_BYTES
}

/// The leading part of `plan` that fits in `window_remaining` wire bytes, with the heartbeat
/// flag moved onto the last entry kept. Returns that prefix and the bytes it costs.
///
/// A datagram is never split: an entry that does not fit whole ends the window, and the rest is
/// dropped rather than deferred -- the reader re-asks for it once the window's heartbeat lands.
/// Room for that heartbeat is reserved against every candidate, since whichever entry ends the
/// window has to carry it.
///
/// One datagram addressed to several locators of one participant is written into that
/// participant's one socket once per locator, so each entry costs `locator_count` times its
/// size. `at_least_one` keeps a spent window from stalling a burst entirely.
fn bound_fragment_plan(
    plan: &[(u32, u32, bool)],
    fragment_size: usize,
    sample_size: usize,
    locator_count: usize,
    window_remaining: usize,
    at_least_one: bool,
    with_heartbeat: bool,
) -> (Vec<(u32, u32, bool)>, usize) {
    let heartbeat_bytes =
        if with_heartbeat { HEARTBEAT_SUBMESSAGE_BYTES * locator_count } else { 0 };

    let mut charged = 0usize;
    let mut kept = 0usize;
    for &(fragment_num, count, _) in plan {
        let offset = (fragment_num.saturating_sub(1) as usize).saturating_mul(fragment_size);
        let payload =
            sample_size.saturating_sub(offset).min((count as usize).saturating_mul(fragment_size));
        let cost = data_frag_datagram_bytes(payload, false).saturating_mul(locator_count);

        if charged + cost + heartbeat_bytes > window_remaining && !(at_least_one && kept == 0) {
            break;
        }
        charged += cost;
        kept += 1;
    }

    let mut bounded: Vec<(u32, u32, bool)> = plan[..kept].to_vec();
    if let Some(last) = bounded.last_mut() {
        last.2 = true;
        charged += heartbeat_bytes;
    }
    (bounded, charged)
}

/// How long a charge keeps counting against a peer's window with nothing heard back from it.
///
/// Longer than one whole reader retry cycle -- `nack_frag_response_delay` then
/// `nack_frag_retry_delay`, 205ms at their defaults -- so a reader whose first NACK_FRAG was lost
/// still gets to release this charge by answering. Expiring any sooner would make the timeout,
/// rather than the answer, the usual way a lost round recovers, and leave this a primary path
/// instead of the safety net it is.
const SEND_CREDIT_BACKSTOP: Duration = Duration::from_millis(250);

/// Wire bytes charged toward one remote participant that have not been shown to have drained.
struct SendCredit {
    spent: usize,
    /// When this accumulation started. Not the last charge: the backstop measures the age of the
    /// oldest byte still counted, so refreshing it on every charge would stop it firing.
    since: Instant,
}

enum UnsentChangeType {
    Gap(SequenceNumber, SequenceNumber),
    Data(SequenceNumber),
}

/// Everything one ReaderProxy needs on the wire, collected under the proxy lock so that
/// nothing is sent while it is held.
struct SendPlan {
    locators: Vec<Locator>,
    group_id: EntityId,
    reliable: bool,
    piggyback: bool,
    content_filter: Option<crate::rtps::builtin::data::content_filtered_topic::ContentFilterInfo>,
    unsent_change_types: Vec<UnsentChangeType>,
}

/// What one ReaderLocator needs on the wire, taken under the reader locator lock so that a
/// send copies none of its subscription data.
struct ReaderLocatorTarget {
    locator: Locator,
    guid_prefix: GuidPrefix,
    remote_entity_id: EntityId,
    highest_sent_change_sn: SequenceNumber,
}

impl ReaderLocatorTarget {
    fn new(reader_locator: &ReaderLocator) -> Self {
        Self {
            locator: reader_locator.locator(),
            guid_prefix: reader_locator.guid_prefix(),
            remote_entity_id: reader_locator.remote_entity_id(),
            highest_sent_change_sn: reader_locator.highest_sent_change_sn(),
        }
    }

    /// The fields ReaderLocator equality compares.
    fn identity(&self) -> (GuidPrefix, EntityId, Locator) {
        (self.guid_prefix, self.remote_entity_id, self.locator.clone())
    }
}

/// Plan one ReaderProxy's unsent changes, stopping after `upper_bound` when given.
///
/// Advances the proxy's highest-sent mark as it goes, so the caller must send what
/// comes back.
fn plan_reader_proxy(
    reader_proxy: &mut ReaderProxy,
    history_cache: &WriterHistoryCache,
    piggyback: bool,
    upper_bound: Option<SequenceNumber>,
) -> Option<SendPlan> {
    let reliable = reader_proxy.is_reliable();
    let reader_guid = reader_proxy.remote_reader_guid();
    let mut unsent_change_types: Vec<UnsentChangeType> = Vec::new();

    loop {
        let a_change_seq_num = reader_proxy.next_unsent_change(history_cache);
        if a_change_seq_num == SequenceNumber::UNKNOWN {
            break;
        }

        if upper_bound.is_some_and(|bound| a_change_seq_num > bound) {
            break;
        }

        // RTPS 2.5 - 8.4.9.1.4 GAP the hole below the next change (reliable only).
        if reader_proxy.highest_sent_change_sn() != SequenceNumber::UNKNOWN
            && a_change_seq_num > reader_proxy.highest_sent_change_sn() + 1
            && reliable
        {
            unsent_change_types.push(UnsentChangeType::Gap(
                reader_proxy.highest_sent_change_sn() + 1,
                SequenceNumber::from_i64(a_change_seq_num.to_i64() - 1),
            ));
        }

        if let Some(a_change) = history_cache.get_change(a_change_seq_num) {
            // Directed at another reader: send nothing. Count it acknowledged when
            // nothing older is outstanding, so it draws no heartbeat; the GAP for it
            // rides this reader's next directed DATA.
            if a_change.directed_to().is_some_and(|target| target != reader_guid) {
                if reader_proxy.max_acked_sn().to_i64() >= a_change_seq_num.to_i64() - 1 {
                    reader_proxy.acked_changes_set(a_change_seq_num);
                }
                reader_proxy.set_highest_sent_change_sn(a_change_seq_num);
                continue;
            }

            // A change in a coherent set whose first sequence number was GAPped can never
            // complete on this reader; answer with GAP so no DATA references a gapped set start.
            if reader_proxy.is_change_in_gapped_coherent_set(&a_change) {
                if reliable {
                    unsent_change_types
                        .push(UnsentChangeType::Gap(a_change_seq_num, a_change_seq_num));
                }
                reader_proxy.extend_last_irrelevant_sn(a_change_seq_num);
                reader_proxy.set_highest_sent_change_sn(a_change_seq_num);
                continue;
            }

            // The heartbeat riding this DATA covers the whole history, including
            // changes never sent here because they were for other readers.
            if a_change.directed_to() == Some(reader_guid) {
                if reliable {
                    for (start, end) in directed_elsewhere_runs(
                        history_cache,
                        reader_guid,
                        reader_proxy.last_gapped_elsewhere_sn(),
                        a_change_seq_num,
                    ) {
                        unsent_change_types.push(UnsentChangeType::Gap(start, end));
                    }
                }
                reader_proxy.set_last_gapped_elsewhere_sn(a_change_seq_num);
            }
            unsent_change_types.push(UnsentChangeType::Data(a_change_seq_num));
        } else {
            warn!(
                "[Data] Failed to find change in history cache for seq_num: {}",
                a_change_seq_num
            );
        }

        reader_proxy.set_highest_sent_change_sn(a_change_seq_num);
    }

    if unsent_change_types.is_empty() {
        return None;
    }

    Some(SendPlan {
        locators: reader_proxy.unicast_locator_list().to_vec(),
        group_id: reader_proxy.remote_group_entity_id(),
        reliable,
        piggyback,
        content_filter: reader_proxy.generate_content_filter_info(),
        unsent_change_types,
    })
}

/// Bytes of `spent` that still count against the window at `now`.
///
/// Zero once `backstop` has elapsed. Only the peer's own ACKNACK or NACK_FRAG proves the bytes
/// left its socket, and a peer that has gone silent never sends one -- without this the writer
/// would hold a spent window against it for good.
///
/// Takes `now` rather than reading the clock so the boundary is testable with no elapsed time,
/// the same shape as `should_accept_count`.
fn carried_spend(spent: usize, since: Instant, now: Instant, backstop: Duration) -> usize {
    if now.duration_since(since) >= backstop {
        0
    } else {
        spent
    }
}

/// Wire bytes already spent toward each remote participant.
///
/// Keyed by participant, not by reader: the receive buffer belongs to the participant's socket,
/// and several readers behind one participant share it. A first transmission addressed to
/// `ENTITYID_UNKNOWN` is also one datagram serving all of them.
///
/// The window itself is resolved per call, but the spend is carried in `credit`, which the
/// participant owns. Without that, every send call opened a fresh full window, and the peer's
/// socket -- which drains at the peer's pace, not ours -- saw the sum of them.
struct SendWindows {
    /// `INT2DDS_ENABLE_SEND_WINDOW`, read once per send. False resolves every window unbounded
    /// and records no charge, so neither the peer's proxy list nor the shared budget is touched.
    is_enabled: bool,
    /// This participant's own receive buffer, the fallback for a peer that does not advertise.
    own: Option<usize>,
    /// (window, bytes charged in this call) per destination, resolved on first use. The second
    /// element feeds `at_least_one` only; the window arithmetic reads `credit`.
    state: HashMap<GuidPrefix, (usize, usize)>,
    /// Shared with every other send call in this participant. `None` for a builtin writer, which
    /// spends outside the shared budget so a user writer's burst cannot delay discovery.
    credit: Option<Arc<DashMap<GuidPrefix, SendCredit>>>,
    backstop: Duration,
}

impl SendWindows {
    fn new(
        transport: &dyn TransportPlugin,
        credit: Option<Arc<DashMap<GuidPrefix, SendCredit>>>,
    ) -> Self {
        Self {
            is_enabled: crate::common::env::get_enable_send_window(),
            own: transport.advertised_receive_buffer_size(),
            state: HashMap::new(),
            credit,
            backstop: send_credit_backstop(),
        }
    }

    /// The shared budget, if this send is one whose charge can ever be released.
    ///
    /// Only a reliable reader answers, and only its answer releases the charge: a writer skips
    /// the heartbeat for a non-reliable proxy entirely, so a best-effort burst would leave its
    /// charge standing until the backstop and throttle itself to one datagram per backstop
    /// period. Best-effort therefore keeps the per-call accounting this window has always used.
    fn shared(&self, reliable: bool) -> Option<&Arc<DashMap<GuidPrefix, SendCredit>>> {
        if reliable {
            self.credit.as_ref()
        } else {
            None
        }
    }

    /// The part of `plan` this send may put toward `dst`, charging what it keeps.
    ///
    /// Disabled, the plan comes back as it went in and nothing else here runs: no window is
    /// resolved, `dst`'s proxy list is never locked and the shared budget is never written.
    fn bound_plan_to_window(
        &mut self,
        participant: &Participant,
        dst: GuidPrefix,
        reliable: bool,
        plan: Vec<(u32, u32, bool)>,
        fragment_size: usize,
        sample_size: usize,
        locator_count: usize,
        with_heartbeat: bool,
    ) -> Vec<(u32, u32, bool)> {
        if !self.is_enabled {
            return plan;
        }

        let (remaining, untouched) = self.remaining(participant, dst, reliable);

        let (bounded, charged) = bound_fragment_plan(
            &plan,
            fragment_size,
            sample_size,
            locator_count,
            remaining,
            untouched,
            with_heartbeat,
        );
        self.charge(dst, charged, reliable);

        bounded
    }

    /// Bytes still allowed toward `dst`, and whether nothing has gone out to it yet in this send.
    ///
    /// The window is resolved before `credit` is touched: `remote_receive_buffer_size` locks the
    /// participant's proxy list, and `credit` has to stay a leaf.
    fn remaining(
        &mut self,
        participant: &Participant,
        dst: GuidPrefix,
        reliable: bool,
    ) -> (usize, bool) {
        let own = self.own;
        let (window, charged) = *self.state.entry(dst).or_insert_with(|| {
            (receive_window_bytes(participant.remote_receive_buffer_size(dst), own), 0)
        });
        let carried = match self.shared(reliable) {
            Some(credit) => credit
                .get(&dst)
                .map(|c| carried_spend(c.spent, c.since, Instant::now(), self.backstop))
                .unwrap_or(0),
            None => charged,
        };
        (window.saturating_sub(carried), charged == 0)
    }

    fn charge(&mut self, dst: GuidPrefix, bytes: usize, reliable: bool) {
        if let Some((_, charged)) = self.state.get_mut(&dst) {
            *charged += bytes;
        }
        let Some(credit) = self.shared(reliable) else {
            return;
        };
        let now = Instant::now();
        let backstop = self.backstop;
        // `entry` and not get-then-insert: two application threads can be in
        // `send_unsent_changes_of_stateful_writer` for different writers at once, and a split
        // read-modify-write would let both charge against the same starting value.
        credit
            .entry(dst)
            .and_modify(|c| {
                let carried = carried_spend(c.spent, c.since, now, backstop);
                if carried == 0 {
                    c.since = now;
                }
                c.spent = carried.saturating_add(bytes);
            })
            .or_insert(SendCredit { spent: bytes, since: now });
    }
}

/// The backstop from `INT2DDS_SEND_CREDIT_BACKSTOP_MS`, or `SEND_CREDIT_BACKSTOP`.
fn send_credit_backstop() -> Duration {
    crate::common::env::get_send_credit_backstop_ms_override()
        .map(|ms| Duration::from_millis(u64::from(ms)))
        .unwrap_or(SEND_CREDIT_BACKSTOP)
}

/// `exclude` must hold every key this call is about to write -- one DATA_FRAG fans out to one
/// buffer per matched reader -- or an omitted key can become its own eviction victim.
/// `held_bytes` is the running total kept beside the map, so this needs no extra shard walk.
fn select_eviction_victims(
    buffers: &DashMap<(Guid, EntityId, SequenceNumber), FragmentBuffer>,
    held_bytes: usize,
    max_size: usize,
    max_bytes: usize,
    incoming_bytes: usize,
    exclude: &[(Guid, EntityId, SequenceNumber)],
) -> Vec<(Guid, EntityId, SequenceNumber)> {
    let mut count = buffers.len();
    let mut bytes = held_bytes;
    let over = |count: usize, bytes: usize| {
        count > max_size || bytes.saturating_add(incoming_bytes) > max_bytes
    };
    if !over(count, bytes) {
        return Vec::new();
    }

    // Incomplete buffers go first, stalest first; then complete ones, oldest first.
    let mut candidates: Vec<_> = buffers
        .iter()
        .filter(|entry| !exclude.contains(entry.key()))
        .map(|entry| {
            let buffer = entry.value();
            let complete = buffer.all_fragments_received();
            let age = if complete { buffer.created_at } else { buffer.last_updated };
            (complete, age, *entry.key(), buffer.total_size as usize)
        })
        .collect();
    candidates.sort_by_key(|(complete, age, _, _)| (*complete, *age));

    let mut victims = Vec::new();
    for (_, _, key, size) in candidates {
        if !over(count, bytes) {
            break;
        }
        victims.push(key);
        count -= 1;
        // Saturating: the relaxed counter may trail a concurrent insert or removal.
        bytes = bytes.saturating_sub(size);
    }
    victims
}

#[allow(dead_code)]
#[derive(Clone)]
pub(crate) struct UserLogic {
    participant: Weak<Participant>,
    transport: Arc<dyn TransportPlugin>,
    /// Keyed by the reader the DATA_FRAG was addressed to as well: the writer sends one copy
    /// per reader, and merging those streams completes a buffer only one of them is given.
    fragment_buffers: Arc<DashMap<(Guid, EntityId, SequenceNumber), FragmentBuffer>>,
    // Sum of `total_size` over `fragment_buffers`, so the budget check needs no shard walk.
    fragment_buffer_bytes: Arc<AtomicUsize>,
    /// Wire bytes charged toward each remote participant, shared by every send call so that
    /// consecutive and concurrent sends draw on one budget per peer instead of each opening a
    /// fresh window. Released when that peer answers, aged out by `SEND_CREDIT_BACKSTOP`.
    send_credit: Arc<DashMap<GuidPrefix, SendCredit>>,
    unicast_listening_handle: Arc<Mutex<Option<JoinHandle<()>>>>,
    unicast_listening_waker: Arc<OnceLock<Arc<dyn LoopWaker>>>,
    multicast_listeners: Arc<Mutex<HashMap<Ipv4Addr, MulticastListener>>>,
}

struct MulticastListener {
    handle: JoinHandle<()>,
    waker: Arc<OnceLock<Arc<mio::Waker>>>,
    stop: Arc<AtomicBool>,
}

// Initialization
impl UserLogic {
    pub(crate) fn new(participant: Arc<Participant>, transport: Arc<dyn TransportPlugin>) -> Self {
        Self {
            participant: Arc::downgrade(&participant),
            transport,
            fragment_buffers: Arc::new(DashMap::new()),
            fragment_buffer_bytes: Arc::new(AtomicUsize::new(0)),
            send_credit: Arc::new(DashMap::new()),
            unicast_listening_handle: Arc::new(Mutex::new(None)),
            unicast_listening_waker: Arc::new(OnceLock::new()),
            multicast_listeners: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub(crate) fn wake_unicast_listening_thread(&self) {
        if let Some(waker) = self.unicast_listening_waker.get() {
            let _ = waker.wake();
        }
    }

    pub(crate) fn wake_multicast_listening_thread(&self) {
        if let Ok(listeners) = self.multicast_listeners.lock() {
            for listener in listeners.values() {
                if let Some(waker) = listener.waker.get() {
                    let _ = waker.wake();
                }
            }
        }
    }

    pub(crate) fn join_multicast_listening_thread(&self) -> RtpsResult<()> {
        let handles: Vec<JoinHandle<()>> = match self.multicast_listeners.lock() {
            Ok(mut listener_guard) => {
                listener_guard.drain().map(|(_, listener)| listener.handle).collect()
            }
            Err(e) => return Err(RtpsError::new(RtpsErrorCode::LockError, e.to_string())),
        };

        for handle in handles {
            handle.join().map_err(|_| RtpsError::new(RtpsErrorCode::ThreadJoinError, None))?;
        }
        Ok(())
    }

    #[allow(unused_variables)]
    pub(crate) fn start_user_traffic(
        &self,
        domain_id: DomainId,
        user_unicast_source: Option<MessageSource>,
    ) -> RtpsResult<()> {
        if let Some(unicast_source) = user_unicast_source {
            let participant = self.get_upgraded_participant()?;

            let mut user_unicast_listening_task =
                UserUnicastListeningTask::new(participant.clone());
            user_unicast_listening_task.set_shutdown_waker(self.unicast_listening_waker.clone());
            let participant_guid = participant.guid();

            let unicast_handle = thread::Builder::new()
                .name("user_traffic_unicast_listening".to_string())
                .spawn(move || {
                    {
                        use crate::rtps::task::thread_monitor::ThreadMonitor;
                        ThreadMonitor::register_current_thread_name_with_guid_prefix(
                            "user_traffic_unicast_listening",
                            participant_guid.prefix(),
                        );
                    }

                    let _ = user_unicast_listening_task.unicast_listening(unicast_source);
                    {
                        use crate::rtps::task::thread_monitor::ThreadMonitor;
                        ThreadMonitor::remove_map_guard();
                    }
                    debug!("user unicast listening thread finished");
                })
                .expect("Failed to create user unicast listening thread");

            if let Ok(mut handle_guard) = self.unicast_listening_handle.lock() {
                *handle_guard = Some(unicast_handle);
            }
        }

        Ok(())
    }

    /// Started on demand per multicast group, so a participant without a
    /// multicast DataReader never spawns one.
    pub(crate) fn start_user_multicast_traffic(
        &self,
        group_locator: Locator,
        multicast_source: MessageSource,
    ) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;

        let group = group_locator.to_ip_v4_addr();
        let shutdown_waker = Arc::new(OnceLock::new());
        let stop = Arc::new(AtomicBool::new(false));
        let mut user_multicast_listening_task = UserMulticastListeningTask::new(
            participant.clone(),
            group_locator.clone(),
            stop.clone(),
        );
        user_multicast_listening_task.set_shutdown_waker(shutdown_waker.clone());
        let participant_guid = participant.guid();

        let multicast_handle = thread::Builder::new()
            .name("user_traffic_multicast_listening".to_string())
            .spawn(move || {
                {
                    use crate::rtps::task::thread_monitor::ThreadMonitor;
                    ThreadMonitor::register_current_thread_name_with_guid_prefix(
                        "user_traffic_multicast_listening",
                        participant_guid.prefix(),
                    );
                }

                let _ = user_multicast_listening_task.multicast_listening(multicast_source);
                {
                    use crate::rtps::task::thread_monitor::ThreadMonitor;
                    ThreadMonitor::remove_map_guard();
                }
                debug!("user multicast listening thread finished");
            })
            .expect("Failed to create user multicast listening thread");

        if let Ok(mut listener_guard) = self.multicast_listeners.lock() {
            listener_guard.insert(
                group,
                MulticastListener { handle: multicast_handle, waker: shutdown_waker, stop },
            );
        }

        Ok(())
    }

    /// Returns once the thread has ended, so the socket is closed and its
    /// group membership released before the caller can rejoin the same group.
    pub(crate) fn stop_user_multicast_traffic(&self, group: Ipv4Addr) -> RtpsResult<()> {
        let listener = match self.multicast_listeners.lock() {
            Ok(mut listener_guard) => listener_guard.remove(&group),
            Err(e) => return Err(RtpsError::new(RtpsErrorCode::LockError, e.to_string())),
        };

        let Some(listener) = listener else {
            return Ok(());
        };

        listener.stop.store(true, Ordering::Release);
        if let Some(waker) = listener.waker.get() {
            let _ = waker.wake();
        }
        listener.handle.join().map_err(|_| RtpsError::new(RtpsErrorCode::ThreadJoinError, None))?;

        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn multicast_listening_groups(&self) -> Vec<Ipv4Addr> {
        let mut groups: Vec<Ipv4Addr> = match self.multicast_listeners.lock() {
            Ok(listener_guard) => listener_guard.keys().copied().collect(),
            Err(_) => Vec::new(),
        };
        groups.sort_by_key(|group| group.octets());
        groups
    }
}

// Writer Message Sending (Local Writer -> Remote Reader)
impl UserLogic {
    pub(crate) fn send_unsent_changes(
        &self,
        writer: &(dyn Writer + Send + Sync),
        cache: &WriterHistoryCache,
    ) -> RtpsResult<()> {
        if let Some(writer) = writer.as_any().downcast_ref::<StatefulWriter>() {
            self.send_unsent_changes_of_stateful_writer(writer, cache)?;
        } else if let Some(writer) = writer.as_any().downcast_ref::<StatelessWriter>() {
            self.send_unsent_changes_of_stateless_writer(writer, cache)?;
        } else {
            return Err(RtpsError::new(RtpsErrorCode::DowncastError, "Failed to downcast writer"));
        }
        Ok(())
    }

    pub(crate) fn send_requested_changes(
        &self,
        writer_entity_id: EntityId,
        remote_reader_guid: Guid,
    ) -> RtpsResult<()> {
        let writer = self.find_stateful_writer(writer_entity_id)?;
        let stateful_writer = writer.as_any().downcast_ref::<StatefulWriter>().unwrap();
        let participant = self.get_upgraded_participant()?;

        enum RequestedChangeType {
            Gap(SequenceNumber),
            Data(Arc<CacheChange>),
        }

        // Pre-collect and store the information required for wire-level transmission
        // to minimize the duration of `writer_cache` and `reader_proxies`.
        struct ResendPlan {
            locators: Vec<Locator>,
            group_id: EntityId,
            reliable: bool,
            requested_change_types: Vec<RequestedChangeType>,
            // The history's bounds when the plan was read, for the heartbeat that rides the resend.
            first_sn: SequenceNumber,
            last_sn: SequenceNumber,
        }

        // LOCK ORDER: acquires `writer_cache` first, then `reader_proxies`.
        let plan = {
            let writer_cache = stateful_writer.writer_cache();
            let cache_guard = writer_cache.lock().map_err(|e| {
                RtpsError::new(
                    RtpsErrorCode::LockError,
                    format!("Failed to acquire writer cache lock: {}", e),
                )
            })?;

            let reader_proxies = stateful_writer.reader_proxies();
            let mut reader_proxies_guard = reader_proxies.lock().map_err(|e| {
                RtpsError::new(
                    RtpsErrorCode::LockError,
                    format!("Failed to acquire reader_proxies lock: {}", e),
                )
            })?;

            let reader_proxy = reader_proxies_guard
                .iter_mut()
                .find(|rp| rp.remote_reader_guid() == remote_reader_guid)
                .ok_or_else(|| {
                    RtpsError::new(RtpsErrorCode::MatchedEntityNotFound, "ReaderProxy not found")
                })?;

            let mut requested_change_types: Vec<RequestedChangeType> = Vec::new();

            // Answer the changes the ReaderProxy requested via NACK
            for requested_change_sn in reader_proxy.requested_changes().iter() {
                // For volatile readers, sequence numbers <= last_irrelevant_sn should be responded with GAP
                if *requested_change_sn <= reader_proxy.last_irrelevant_sn() {
                    requested_change_types.push(RequestedChangeType::Gap(*requested_change_sn));
                    continue;
                }

                if let Some(a_change) = cache_guard.get_change(*requested_change_sn) {
                    // ACK may have been received in the meantime, so check first
                    if reader_proxy.max_acked_sn() >= *requested_change_sn {
                        continue;
                    }

                    if reader_proxy.is_change_in_gapped_coherent_set(&a_change) {
                        requested_change_types.push(RequestedChangeType::Gap(*requested_change_sn));
                        continue;
                    }

                    // TODO: Filter message according to Reader Proxy's request (time based filter, content filtered topic, etc)
                    requested_change_types.push(RequestedChangeType::Data(a_change));
                } else {
                    requested_change_types.push(RequestedChangeType::Gap(*requested_change_sn));

                    debug!(
                        "[UserLogic] [AckNack] CacheChange not found for sequence number: {}",
                        requested_change_sn
                    );
                }
            }

            reader_proxy.empty_requested_changes();

            let last_sn = cache_guard.get_seq_num_max().unwrap_or(SequenceNumber::ZERO);
            ResendPlan {
                locators: reader_proxy.unicast_locator_list().to_vec(),
                group_id: reader_proxy.remote_group_entity_id(),
                reliable: reader_proxy.is_reliable(),
                requested_change_types,
                first_sn: cache_guard.get_seq_num_min().unwrap_or(last_sn),
                last_sn,
            }
        };

        if plan.requested_change_types.is_empty() {
            return Ok(());
        }

        // Serialize and send outside both locks, reusing one buffer.
        let ResendPlan { locators, group_id, reliable, requested_change_types, first_sn, last_sn } =
            plan;
        let piggyback = reliable && !stateful_writer.disable_piggyback_heartbeat();

        let mut send_buffer = participant
            .wire_buffer_pool()
            .lock()
            .map_err(|_| {
                RtpsError::new(RtpsErrorCode::LockError, "Failed to lock wire buffer pool")
            })?
            .acquire();
        let mut gap_list: Vec<SequenceNumber> = Vec::new();
        let mut windows =
            SendWindows::new(self.transport.as_ref(), self.shared_send_credit(stateful_writer));
        let dst_prefix = remote_reader_guid.prefix();

        for change_type in requested_change_types {
            let a_change = match change_type {
                RequestedChangeType::Gap(sn) => {
                    gap_list.push(sn);
                    continue;
                }
                RequestedChangeType::Data(a_change) => a_change,
            };

            if a_change.is_fragmented() {
                let requested_change_sn = a_change.sequence_number();
                debug!("[UserLogic] [RequestedChanges] Fragmented change: {}", requested_change_sn);

                let timestamp = Utc::now();

                // Read here, not once per call: most requests carry no fragmented change.
                let max_message_size = crate::common::env::get_max_message_size();
                let total_fragments = a_change.total_fragments();
                let frags_per_msg: NonZeroU32 =
                    a_change.fragments_per_submessage(max_message_size).into();

                // A single contiguous run: the ACKNACK path always resends everything.
                let plan = fragment_send_plan(&[(1, total_fragments)], frags_per_msg);

                // Bound the resend by what this participant's receive buffer still allows.
                let plan = windows.bound_plan_to_window(
                    &participant,
                    dst_prefix,
                    reliable,
                    plan,
                    a_change.fragment_size() as usize,
                    a_change.data_value().len(),
                    self.locators_to_send_to(locators.iter()).len(),
                    piggyback,
                );

                for (fragment_num, count, is_last) in plan {
                    let Some(fragment_data) =
                        a_change.get_fragment_range_data(fragment_num, count as u16)
                    else {
                        continue;
                    };

                    // The heartbeat rides the last datagram of the window, not only the last of
                    // the sample: without it the reader has no trigger to ask for the rest.
                    //
                    // firstSN is the oldest held change, not the one resent; the reader drops
                    // below it, including samples this same pass is still repairing.
                    let heartbeat_info = (piggyback && is_last).then(|| {
                        let group_info = if stateful_writer.is_group_access_scope() {
                            stateful_writer.writer_cache().lock().ok().and_then(|cache| {
                                stateful_writer
                                    .create_heartbeat_group_info(&cache, first_sn, last_sn)
                            })
                        } else {
                            None
                        };
                        (
                            stateful_writer.heartbeat_count(),
                            first_sn,
                            last_sn,
                            false, // final_flag
                            false, // liveliness_flag = false for retransmission
                            group_info,
                        )
                    });

                    if MessageCreator::create_data_frag_msg(
                        &a_change,
                        remote_reader_guid,
                        group_id,
                        writer.endpoint_id(),
                        fragment_num,
                        count as u16,
                        a_change.fragment_size() as u16,
                        a_change.data_value().len() as u32,
                        fragment_data,
                        heartbeat_info,
                        timestamp,
                        &mut send_buffer,
                    )
                    .is_ok()
                    {
                        match self.send_rtps_message_to_locators(locators.iter(), &send_buffer) {
                            Ok(_) => {
                                if heartbeat_info.is_some() {
                                    stateful_writer.increase_heartbeat_count();
                                }
                            }
                            Err(e) => {
                                warn!("Failed to send DATA_FRAG for requested change: {:?}", e)
                            }
                        }
                    }
                }
            } else if MessageCreator::create_data_msg(
                &a_change,
                remote_reader_guid,
                group_id,
                writer.endpoint_id(),
                None, // No heartbeat
                true, // Use inline QoS (default)
                None, // No content filter for retransmission (TODO: consider adding filter)
                &mut send_buffer,
            )
            .is_ok()
            {
                if let Err(e) = self.send_rtps_message_to_locators(locators.iter(), &send_buffer) {
                    warn!("Failed to send DATA for requested change: {:?}", e);
                }
            }
        }

        participant
            .wire_buffer_pool()
            .lock()
            .map_err(|_| {
                RtpsError::new(RtpsErrorCode::LockError, "Failed to lock wire buffer pool")
            })?
            .release(send_buffer);

        if !gap_list.is_empty() {
            // One range serves every window the gap list is split into: a later window starts
            // at a higher sequence number, so the bound taken from the lowest one holds there.
            let group_info = gap_list.iter().min().and_then(|lowest_gapped_sn| {
                if !stateful_writer.is_group_access_scope() {
                    return None;
                }

                let writer_cache = stateful_writer.writer_cache();
                let history_cache = writer_cache.lock().ok()?;
                stateful_writer.create_gap_group_info(
                    &history_cache,
                    *lowest_gapped_sn,
                    *lowest_gapped_sn,
                )
            });

            let buffer_list = MessageCreator::create_multiple_gap_msgs(
                writer.guid(),
                remote_reader_guid,
                group_id,
                writer.endpoint_id(),
                &mut gap_list,
                group_info,
            )
            .map_err(|e| RtpsError::new(RtpsErrorCode::Io, e.to_string()))?;

            for buf in buffer_list {
                if let Err(e) = self.send_rtps_message_to_locators(locators.iter(), buf.as_slice())
                {
                    warn!("Failed to send GAP: {:?}", e);
                }
            }
        }

        Ok(())
    }

    pub(crate) fn send_requested_fragments(
        &self,
        writer_entity_id: EntityId,
        remote_reader_guid: Guid,
    ) -> RtpsResult<()> {
        let writer = self.find_stateful_writer(writer_entity_id)?;
        let stateful_writer = writer.as_any().downcast_ref::<StatefulWriter>().unwrap();

        // Read before taking any lock below: bounds how many fragments ride in one DATA_FRAG.
        let max_message_size = crate::common::env::get_max_message_size();

        // LOCK ORDER: acquires `writer_cache` first, then `reader_proxies`.
        let writer_cache = stateful_writer.writer_cache();
        let history_cache_guard = writer_cache.lock().map_err(|_| {
            RtpsError::new(RtpsErrorCode::LockError, "Failed to acquire history cache lock")
        })?;

        let reader_proxies = stateful_writer.reader_proxies();
        let mut reader_proxies_guard = reader_proxies.lock().map_err(|_| {
            RtpsError::new(RtpsErrorCode::LockError, "Failed to acquire reader_proxies lock")
        })?;

        let reader_proxy = reader_proxies_guard
            .iter_mut()
            .find(|proxy| proxy.remote_reader_guid() == remote_reader_guid)
            .ok_or_else(|| {
                RtpsError::new(RtpsErrorCode::InvalidEntityKind, "Reader proxy not found")
            })?;

        let requested_fragments_by_sn = reader_proxy.take_requested_fragments();

        if requested_fragments_by_sn.is_empty() {
            return Ok(());
        }

        let last_sn = history_cache_guard.get_seq_num_max().ok_or_else(|| {
            RtpsError::new(
                RtpsErrorCode::DataNotSet,
                "Writer cache should not be empty while sending DATA_FRAG",
            )
        })?;
        // firstSN is the oldest held change, not the repaired one; the reader drops below it.
        let first_sn = history_cache_guard.get_seq_num_min().unwrap_or(last_sn);

        // Kept apart from `piggyback`: a reliable reader with piggyback disabled still answers
        // off the periodic heartbeat, so its charge is still releasable.
        let reliable = reader_proxy.is_reliable();
        let piggyback = reliable && !stateful_writer.disable_piggyback_heartbeat();
        // Same for every change below, and one datagram is written once per locator.
        let locator_count = self.locators_to_send_to(reader_proxy.unicast_locator_list()).len();
        let dst_prefix = remote_reader_guid.prefix();

        let timestamp = Utc::now();
        let participant = self.get_upgraded_participant()?;
        let mut windows =
            SendWindows::new(self.transport.as_ref(), self.shared_send_credit(stateful_writer));

        let mut send_buffer = participant
            .wire_buffer_pool()
            .lock()
            .map_err(|_| {
                RtpsError::new(RtpsErrorCode::LockError, "Failed to lock wire buffer pool")
            })?
            .acquire();

        for (writer_sn, requested_fragments) in requested_fragments_by_sn {
            // ACK may have been received in the meantime, so check first
            if reader_proxy.max_acked_sn() >= writer_sn {
                continue;
            }

            let Some(change) = history_cache_guard.get_change(writer_sn) else {
                debug!(
                    "[UserLogic] [NackFrag] Change removed before resend SN={}",
                    writer_sn.to_i64()
                );
                continue;
            };

            if !change.is_fragmented() {
                continue;
            }

            let total_frags = change.total_fragments();
            let runs = contiguous_fragment_runs(&requested_fragments, total_frags);
            let frags_per_msg: NonZeroU32 =
                change.fragments_per_submessage(max_message_size).into();

            let plan = fragment_send_plan(&runs, frags_per_msg);

            // A request larger than one window is served as far as the window reaches; the rest
            // is dropped, and the reader re-asks once this window's heartbeat arrives.
            let plan = windows.bound_plan_to_window(
                &participant,
                dst_prefix,
                reliable,
                plan,
                change.fragment_size() as usize,
                change.data_value().len(),
                locator_count,
                piggyback,
            );

            for (fragment_num, count, is_last) in plan {
                // The heartbeat rides the last datagram of the window, so the reader always has
                // a trigger for the next NACK_FRAG.
                let heartbeat_info = (piggyback && is_last).then(|| {
                    (
                        stateful_writer.heartbeat_count(),
                        first_sn,
                        last_sn,
                        false,
                        false,
                        stateful_writer.create_heartbeat_group_info(
                            &history_cache_guard,
                            first_sn,
                            last_sn,
                        ),
                    )
                });

                if self.send_data_frag_to_reader_proxy(
                    &change,
                    reader_proxy,
                    writer_entity_id,
                    fragment_num,
                    count as u16,
                    heartbeat_info,
                    timestamp,
                    &mut send_buffer,
                ) && heartbeat_info.is_some()
                {
                    stateful_writer.increase_heartbeat_count();
                }
            }
        }

        participant
            .wire_buffer_pool()
            .lock()
            .map_err(|_| {
                RtpsError::new(RtpsErrorCode::LockError, "Failed to lock wire buffer pool")
            })?
            .release(send_buffer);

        Ok(())
    }

    /// Send one ReaderProxy's planned messages. Returns whether a piggyback HEARTBEAT
    /// reached that reader.
    #[allow(clippy::too_many_arguments)]
    fn send_reader_plan(
        &self,
        writer: &StatefulWriter,
        history_cache: &WriterHistoryCache,
        participant: &Participant,
        windows: &mut SendWindows,
        send_buffer: &mut Vec<u8>,
        reader_guid: Guid,
        plan: SendPlan,
        first_sn: Option<SequenceNumber>,
        last_sn: Option<SequenceNumber>,
        max_message_size: usize,
    ) -> RtpsResult<bool> {
        if plan.unsent_change_types.is_empty() {
            return Ok(false);
        }

        // Serialize and send each message outside reader_proxies.
        let SendPlan {
            locators,
            group_id,
            reliable,
            piggyback,
            content_filter,
            unsent_change_types,
        } = plan;
        let mut data_sent = false;
        for change_type in unsent_change_types {
            match change_type {
                UnsentChangeType::Gap(start, end) => {
                    match MessageCreator::create_gap_msg_consecutive(
                        participant.guid(),
                        reader_guid,
                        reader_guid.entity_id(),
                        writer.endpoint_id(),
                        start,
                        end,
                        writer.create_gap_group_info(history_cache, start, end),
                    ) {
                        Ok(buffer) => {
                            if let Err(e) =
                                self.send_rtps_message_to_locators(locators.iter(), &buffer[..])
                            {
                                warn!("[Data] Failed to send GAP: {:?}", e);
                            }
                        }
                        Err(e) => warn!("[Data] Failed to build GAP: {:?}", e),
                    }
                }
                UnsentChangeType::Data(a_change_seq_num) => {
                    let Some(a_change) = history_cache.get_change(a_change_seq_num) else {
                        warn!(
                            "[Data] Failed to find change in history cache for seq_num: {}",
                            a_change_seq_num
                        );
                        continue;
                    };

                    let (first_sn, last_sn) = match (first_sn, last_sn) {
                        (Some(first), Some(last)) => (first, last),
                        _ => {
                            return Err(RtpsError::new(
                                RtpsErrorCode::DataNotSet,
                                "Writer cache should not be empty while sending DATA",
                            ))
                        }
                    };

                    if a_change.is_fragmented() {
                        let timestamp = Utc::now();
                        let total_fragments = a_change.total_fragments();
                        let frags_per_msg: NonZeroU32 =
                            a_change.fragments_per_submessage(max_message_size).into();
                        let plan = fragment_send_plan(&[(1, total_fragments)], frags_per_msg);

                        // Bound the burst by this participant's receive buffer; what is left
                        // over is dropped and re-requested off the window's heartbeat.
                        let plan = windows.bound_plan_to_window(
                            participant,
                            reader_guid.prefix(),
                            reliable,
                            plan,
                            a_change.fragment_size() as usize,
                            a_change.data_value().len(),
                            self.locators_to_send_to(locators.iter()).len(),
                            reliable && piggyback,
                        );

                        for (fragment_num, count, is_last) in plan {
                            let Some(fragment_data) =
                                a_change.get_fragment_range_data(fragment_num, count as u16)
                            else {
                                continue;
                            };

                            // The heartbeat rides the last datagram of the window, not only
                            // the last of the sample, or the reader has no trigger to re-ask.
                            let heartbeat_info = if reliable && piggyback && is_last {
                                Some((
                                    writer.heartbeat_count(),
                                    first_sn,
                                    last_sn,
                                    false,
                                    false,
                                    writer.create_heartbeat_group_info(
                                        history_cache,
                                        first_sn,
                                        last_sn,
                                    ),
                                ))
                            } else {
                                None
                            };

                            if MessageCreator::create_data_frag_msg(
                                &a_change,
                                reader_guid,
                                group_id,
                                writer.endpoint_id(),
                                fragment_num,
                                count as u16,
                                a_change.fragment_size() as u16,
                                a_change.data_value().len() as u32,
                                fragment_data,
                                heartbeat_info,
                                timestamp,
                                send_buffer,
                            )
                            .is_ok()
                            {
                                if self
                                    .send_rtps_message_to_locators(locators.iter(), send_buffer)
                                    .is_ok()
                                {
                                    data_sent = true;
                                    if heartbeat_info.is_some() {
                                        writer.increase_heartbeat_count();
                                    }
                                }
                            }
                        }
                    } else {
                        let heartbeat_info = if reliable && piggyback {
                            Some((
                                writer.heartbeat_count(),
                                first_sn,
                                last_sn,
                                false,
                                false,
                                writer.create_heartbeat_group_info(
                                    history_cache,
                                    first_sn,
                                    last_sn,
                                ),
                            ))
                        } else {
                            None
                        };

                        MessageCreator::create_data_msg(
                            &a_change,
                            reader_guid,
                            group_id,
                            writer.endpoint_id(),
                            heartbeat_info,
                            true, // Use inline QoS (default)
                            content_filter.clone(),
                            send_buffer,
                        )
                        .map_err(|e| RtpsError::new(RtpsErrorCode::Io, e.to_string()))?;

                        if self.send_rtps_message_to_locators(locators.iter(), send_buffer).is_ok()
                        {
                            data_sent = true;
                            if piggyback {
                                writer.increase_heartbeat_count();
                            }
                        }
                    }
                }
            }
        }

        Ok(data_sent && piggyback)
    }

    /// Serve one multicast group: a single datagram per eligible sample, and unicast for
    /// everything the group cannot carry. `member_guids` must be sorted.
    #[allow(clippy::too_many_arguments)]
    fn send_unsent_changes_to_reader_proxy_group(
        &self,
        writer: &StatefulWriter,
        history_cache: &WriterHistoryCache,
        participant: &Participant,
        group_locator: &Locator,
        member_guids: &[Guid],
        reliable_members: Vec<Guid>,
        group_start: SequenceNumber,
        piggyback: bool,
        windows: &mut SendWindows,
        send_buffer: &mut Vec<u8>,
        max_message_size: usize,
    ) -> RtpsResult<Vec<Guid>> {
        let first_sn = history_cache.get_seq_num_min();
        let last_sn = history_cache.get_seq_num_max();
        let mut readers_with_sent_data: Vec<Guid> = Vec::new();

        // A member that joined behind the group is filled over unicast first, so the group
        // send can start from a single sequence number.
        readers_with_sent_data.extend(self.send_group_members_up_to(
            writer,
            history_cache,
            participant,
            member_guids,
            group_start,
            piggyback,
            windows,
            send_buffer,
            first_sn,
            last_sn,
            max_message_size,
        )?);

        let is_piggyback_wanted = piggyback && !reliable_members.is_empty();
        let mut is_any_heartbeat_sent = false;

        let mut group_sent_sn = group_start;
        while let Some(change) = history_cache.next_change_after(group_sent_sn) {
            let change_sn = change.sequence_number();

            if !group_can_carry_change(&change, group_sent_sn) {
                // The hole below the change needs a GAP, and only per-reader state knows how
                // far back it runs, so the single-reader path is handed the change.
                self.advance_group_highest_sent_change_sn(writer, member_guids, group_sent_sn)?;
                readers_with_sent_data.extend(self.send_group_members_up_to(
                    writer,
                    history_cache,
                    participant,
                    member_guids,
                    change_sn,
                    piggyback,
                    windows,
                    send_buffer,
                    first_sn,
                    last_sn,
                    max_message_size,
                )?);

                group_sent_sn = change_sn;
                continue;
            }

            let heartbeat_info = match (is_piggyback_wanted, first_sn, last_sn) {
                (true, Some(first), Some(last)) => Some((
                    writer.heartbeat_count(),
                    first,
                    last,
                    false,
                    false,
                    writer.create_heartbeat_group_info(history_cache, first, last),
                )),
                _ => None,
            };

            let is_heartbeat_sent = if change.is_fragmented() {
                let frags_per_msg: NonZeroU32 =
                    change.fragments_per_submessage(max_message_size).into();
                let plan = fragment_send_plan(&[(1, change.total_fragments())], frags_per_msg);

                self.send_data_frag_to_group(
                    &change,
                    writer.endpoint_id(),
                    group_locator,
                    &plan,
                    heartbeat_info,
                    Utc::now(),
                    send_buffer,
                )
            } else {
                let carries_heartbeat = heartbeat_info.is_some();
                match MessageCreator::create_data_msg_multicast(
                    &change,
                    writer.endpoint_id(),
                    heartbeat_info,
                    true, // Use inline QoS (default)
                    send_buffer,
                ) {
                    Ok(()) => match self.send_rtps_message_to_locators(
                        std::slice::from_ref(group_locator),
                        send_buffer,
                    ) {
                        Ok(_) => carries_heartbeat,
                        Err(e) => {
                            warn!("[Data] Failed to send multicast DATA message: {:?}", e);
                            false
                        }
                    },
                    Err(e) => {
                        warn!("[Data] Failed to create multicast DATA message: {}", e);
                        false
                    }
                }
            };

            if is_heartbeat_sent {
                writer.increase_heartbeat_count();
                is_any_heartbeat_sent = true;
            }

            group_sent_sn = change_sn;
        }

        self.advance_group_highest_sent_change_sn(writer, member_guids, group_sent_sn)?;

        if is_any_heartbeat_sent {
            readers_with_sent_data.extend(reliable_members);
        }

        Ok(readers_with_sent_data)
    }

    /// Send each group member whatever it still owes up to `upper_bound`, over unicast.
    /// `member_guids` must be sorted.
    #[allow(clippy::too_many_arguments)]
    fn send_group_members_up_to(
        &self,
        writer: &StatefulWriter,
        history_cache: &WriterHistoryCache,
        participant: &Participant,
        member_guids: &[Guid],
        upper_bound: SequenceNumber,
        piggyback: bool,
        windows: &mut SendWindows,
        send_buffer: &mut Vec<u8>,
        first_sn: Option<SequenceNumber>,
        last_sn: Option<SequenceNumber>,
        max_message_size: usize,
    ) -> RtpsResult<Vec<Guid>> {
        let plans: Vec<(Guid, SendPlan)> = {
            let reader_proxies_lock = writer.reader_proxies();
            let mut reader_proxies = reader_proxies_lock.lock().map_err(|_| {
                RtpsError::new(
                    RtpsErrorCode::LockError,
                    "[Data] Failed to acquire reader proxies lock",
                )
            })?;

            reader_proxies
                .iter_mut()
                .filter(|rp| member_guids.binary_search(&rp.remote_reader_guid()).is_ok())
                .filter_map(|rp| {
                    let reader_guid = rp.remote_reader_guid();
                    plan_reader_proxy(rp, history_cache, piggyback, Some(upper_bound))
                        .map(|plan| (reader_guid, plan))
                })
                .collect()
        };

        let mut readers_with_sent_data = Vec::new();
        for (reader_guid, plan) in plans {
            if self.send_reader_plan(
                writer,
                history_cache,
                participant,
                windows,
                send_buffer,
                reader_guid,
                plan,
                first_sn,
                last_sn,
                max_message_size,
            )? {
                readers_with_sent_data.push(reader_guid);
            }
        }
        Ok(readers_with_sent_data)
    }

    /// `member_guids` must be sorted.
    fn advance_group_highest_sent_change_sn(
        &self,
        writer: &StatefulWriter,
        member_guids: &[Guid],
        sent_sn: SequenceNumber,
    ) -> RtpsResult<()> {
        let reader_proxies_lock = writer.reader_proxies();
        let mut reader_proxies = reader_proxies_lock.lock().map_err(|_| {
            RtpsError::new(RtpsErrorCode::LockError, "[Data] Failed to acquire reader proxies lock")
        })?;

        for reader_proxy in reader_proxies
            .iter_mut()
            .filter(|rp| member_guids.binary_search(&rp.remote_reader_guid()).is_ok())
        {
            if reader_proxy.highest_sent_change_sn() < sent_sn {
                reader_proxy.set_highest_sent_change_sn(sent_sn);
            }
        }

        Ok(())
    }

    fn send_unsent_changes_of_stateful_writer(
        &self,
        writer: &StatefulWriter,
        history_cache: &WriterHistoryCache,
    ) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;

        let first_sn = history_cache.get_seq_num_min();
        let last_sn = history_cache.get_seq_num_max();

        // Read once per call: bounds how many fragments ride in one DATA_FRAG.
        let max_message_size = crate::common::env::get_max_message_size();

        // Shared by the batched and the per-reader path below, so two readers behind one
        // participant draw on that participant's one receive buffer rather than one each.
        let mut windows =
            SendWindows::new(self.transport.as_ref(), self.shared_send_credit(writer));

        let mut send_buffer = participant
            .wire_buffer_pool()
            .lock()
            .map_err(|_| {
                RtpsError::new(RtpsErrorCode::LockError, "Failed to lock wire buffer pool")
            })?
            .acquire();

        let piggyback = !writer.disable_piggyback_heartbeat();

        // Grouped while the subscription data is borrowed under the proxy lock, so no reader's
        // subscription data is copied on a send. Each member carries the position it starts
        // from before planning, which the group's common starting point is derived from, and
        // whether it is reliable, so the group send needs no second look at the proxies for it.
        let grouping = {
            let reader_proxies_lock = writer.reader_proxies();
            let reader_proxies = reader_proxies_lock.lock().map_err(|_| {
                RtpsError::new(
                    RtpsErrorCode::LockError,
                    "[Data] Failed to acquire reader proxies lock",
                )
            })?;

            group_targets_by_multicast(
                reader_proxies.iter().map(|rp| {
                    (
                        (
                            rp.remote_reader_guid(),
                            std::cmp::max(rp.highest_sent_change_sn(), rp.last_irrelevant_sn()),
                            rp.is_reliable(),
                        ),
                        rp.subscription_builtin_topic_data(),
                        rp.content_filter_signatures().is_some(),
                    )
                }),
                |group, reader_unicast_locators| {
                    self.transport.can_reach_group(group, reader_unicast_locators)
                },
            )
        };

        // Membership lists are kept sorted, so each check is a binary search.
        let mut multicast_member_guids: Vec<Guid> = grouping
            .multicast_groups
            .iter()
            .flat_map(|group| group.reader_list.iter().map(|&(reader_guid, _, _)| reader_guid))
            .collect();
        multicast_member_guids.sort_unstable();

        // Plan every unicast-only reader in ONE pass under a single lock.
        //
        // Batching across readers needs every plan in hand before anything goes out,
        // so the plans are collected first. Nothing is sent while the lock is held -
        // the property the pre-collect exists for - and the per-reader re-lock plus
        // linear `find` (O(N^2) in fan-out) disappears with it.
        let plans: Vec<(Guid, SendPlan)> = {
            let reader_proxies_lock = writer.reader_proxies();
            let mut reader_proxies = reader_proxies_lock.lock().map_err(|_| {
                RtpsError::new(
                    RtpsErrorCode::LockError,
                    "[Data] Failed to acquire reader proxies lock",
                )
            })?;

            let mut plans: Vec<(Guid, SendPlan)> = Vec::with_capacity(reader_proxies.len());
            for reader_proxy in reader_proxies.iter_mut().filter(|rp| {
                multicast_member_guids.binary_search(&rp.remote_reader_guid()).is_err()
            }) {
                let reader_guid = reader_proxy.remote_reader_guid();
                if let Some(plan) = plan_reader_proxy(reader_proxy, history_cache, piggyback, None)
                {
                    plans.push((reader_guid, plan));
                }
            }
            plans
        };

        // Readers whose DATA reached the wire.
        let mut readers_with_sent_data: Vec<Guid> = Vec::new();

        // Readers reachable on a group locator: one datagram serves the whole group.
        for group in &grouping.multicast_groups {
            let mut member_guids: Vec<Guid> =
                group.reader_list.iter().map(|&(reader_guid, _, _)| reader_guid).collect();
            member_guids.sort_unstable();
            let reliable_members: Vec<Guid> = group
                .reader_list
                .iter()
                .filter(|&&(_, _, reliable)| reliable)
                .map(|&(reader_guid, _, _)| reader_guid)
                .collect();
            let group_start = group_start_sequence_number(
                group.reader_list.iter().map(|&(_, start_sn, _)| start_sn),
            );

            readers_with_sent_data.extend(self.send_unsent_changes_to_reader_proxy_group(
                writer,
                history_cache,
                &participant,
                &group.locator,
                &member_guids,
                reliable_members,
                group_start,
                piggyback,
                &mut windows,
                &mut send_buffer,
                max_message_size,
            )?);
        }

        //---------------------------------------------------------------------
        // Batched path: one datagram per destination participant.
        //
        // INFO_DST addresses a participant and reader id UNKNOWN reaches every matched
        // reader behind it, so one DATA (or DATA_FRAG burst) plus one piggyback
        // HEARTBEAT serves the whole participant. On this topology that turns 12,015
        // sends per publish cycle into 4,705; the hub topic writer goes from 123
        // datagrams to 45.
        //
        // Only single-change plans are batched. GAPs and multi-change catch-up keep
        // the original per-reader path below, so that message shape is untouched.
        //---------------------------------------------------------------------
        let mut deferred: Vec<(Guid, SendPlan)> = Vec::with_capacity(plans.len());
        // (destination prefix, sequence number, locators) -> readers
        let mut groups: Vec<((GuidPrefix, SequenceNumber, Vec<Locator>), Vec<(Guid, SendPlan)>)> =
            Vec::new();

        for (reader_guid, plan) in plans {
            let single_data = match plan.unsent_change_types.as_slice() {
                [UnsentChangeType::Data(sn)] => Some(*sn),
                _ => None,
            };

            match single_data {
                Some(sn) => {
                    let key = (reader_guid.prefix(), sn, plan.locators.clone());
                    match groups.iter_mut().find(|(k, _)| *k == key) {
                        Some((_, members)) => members.push((reader_guid, plan)),
                        None => groups.push((key, vec![(reader_guid, plan)])),
                    }
                }
                None => deferred.push((reader_guid, plan)),
            }
        }

        for ((dst_prefix, sn, locators), members) in groups {
            // A lone reader gains nothing from the batched builder; send it on the
            // original path so single-reader traffic keeps the exact same bytes.
            if members.len() < 2 {
                deferred.extend(members);
                continue;
            }

            let Some(a_change) = history_cache.get_change(sn) else {
                deferred.extend(members);
                continue;
            };
            let (Some(first), Some(last)) = (first_sn, last_sn) else {
                return Err(RtpsError::new(
                    RtpsErrorCode::DataNotSet,
                    "Writer cache should not be empty while sending DATA",
                ));
            };

            // One heartbeat count for the whole batch. Each reader still sees a
            // non-decreasing series, which is all HEARTBEAT.count requires.
            let heartbeat_count = writer.heartbeat_count();

            if a_change.is_fragmented() {
                // The fragment burst goes out once per participant: reader id UNKNOWN
                // reaches every matched reader behind dst_prefix.
                let is_piggyback_wanted =
                    members.iter().any(|(_, plan)| plan.reliable && plan.piggyback);
                let timestamp = Utc::now();
                let mut is_any_fragment_sent = false;

                debug!(
                    "[Data] Batched DATA_FRAG sn={} to {} readers behind one participant",
                    sn.to_i64(),
                    members.len()
                );

                // Pack fragments per datagram: one per datagram costs the receiver a
                // socket-buffer charge each, which is where small fragments lose data.
                let total_fragments = a_change.total_fragments();
                let frags_per_msg: NonZeroU32 =
                    a_change.fragments_per_submessage(max_message_size).into();
                let plan = fragment_send_plan(&[(1, total_fragments)], frags_per_msg);

                // Bound the burst by this participant's receive buffer; the fragments beyond
                // the window are dropped, and the reader asks for them off the heartbeat below.
                let is_reliable_batch = members.iter().any(|(_, plan)| plan.reliable);
                let plan = windows.bound_plan_to_window(
                    &participant,
                    dst_prefix,
                    is_reliable_batch,
                    plan,
                    a_change.fragment_size() as usize,
                    a_change.data_value().len(),
                    self.locators_to_send_to(locators.iter()).len(),
                    is_piggyback_wanted,
                );

                for (fragment_num, count, is_last) in plan {
                    let Some(fragment_data) =
                        a_change.get_fragment_range_data(fragment_num, count as u16)
                    else {
                        continue;
                    };

                    // The heartbeat rides the last datagram of the window, not only the last of
                    // the sample: without it the reader has no trigger to ask for the rest.
                    let heartbeat_info = (is_piggyback_wanted && is_last).then(|| {
                        (
                            heartbeat_count,
                            first,
                            last,
                            false,
                            false,
                            writer.create_heartbeat_group_info(history_cache, first, last),
                        )
                    });

                    if MessageCreator::create_data_frag_msg(
                        &a_change,
                        Guid::new(dst_prefix, EntityId::UNKNOWN),
                        EntityId::UNKNOWN,
                        writer.endpoint_id(),
                        fragment_num,
                        count as u16,
                        a_change.fragment_size() as u16,
                        a_change.data_value().len() as u32,
                        fragment_data,
                        heartbeat_info,
                        timestamp,
                        &mut send_buffer,
                    )
                    .is_ok()
                        && self.send_rtps_message_to_locators(locators.iter(), &send_buffer).is_ok()
                    {
                        is_any_fragment_sent = true;
                        if heartbeat_info.is_some() {
                            writer.increase_heartbeat_count();
                        }
                    }
                }

                if is_any_fragment_sent {
                    for (reader_guid, plan) in &members {
                        if plan.piggyback {
                            readers_with_sent_data.push(*reader_guid);
                        }
                    }
                }
                continue;
            }

            let is_piggyback_wanted =
                members.iter().any(|(_, plan)| plan.reliable && plan.piggyback);
            let heartbeat_info = is_piggyback_wanted.then(|| {
                (
                    heartbeat_count,
                    first,
                    last,
                    false,
                    false,
                    writer.create_heartbeat_group_info(history_cache, first, last),
                )
            });

            debug!(
                "[Data] Batched DATA sn={} to {} readers behind one participant",
                sn.to_i64(),
                members.len()
            );

            if let Err(e) = MessageCreator::create_data_msg(
                &a_change,
                Guid::new(dst_prefix, EntityId::UNKNOWN),
                EntityId::UNKNOWN,
                writer.endpoint_id(),
                heartbeat_info,
                true, // Use inline QoS (default)
                None,
                &mut send_buffer,
            ) {
                warn!("[Data] Failed to build batched DATA: {:?}", e);
                deferred.extend(members);
                continue;
            }

            if self.send_rtps_message_to_locators(locators.iter(), &send_buffer).is_ok() {
                if heartbeat_info.is_some() {
                    writer.increase_heartbeat_count();
                }
                for (reader_guid, plan) in &members {
                    if plan.piggyback {
                        readers_with_sent_data.push(*reader_guid);
                    }
                }
            }
        }

        //---------------------------------------------------------------------
        // Original per-reader path for everything the batcher left behind.
        //---------------------------------------------------------------------
        for (reader_guid, plan) in deferred {
            if self.send_reader_plan(
                writer,
                history_cache,
                &participant,
                &mut windows,
                &mut send_buffer,
                reader_guid,
                plan,
                first_sn,
                last_sn,
                max_message_size,
            )? {
                readers_with_sent_data.push(reader_guid);
            }
        }

        participant
            .wire_buffer_pool()
            .lock()
            .map_err(|_| {
                RtpsError::new(RtpsErrorCode::LockError, "Failed to lock wire buffer pool")
            })?
            .release(send_buffer);

        if !readers_with_sent_data.is_empty() {
            let reader_proxies_lock = writer.reader_proxies();
            let mut reader_proxies = reader_proxies_lock.lock().map_err(|_| {
                RtpsError::new(
                    RtpsErrorCode::LockError,
                    "[Data] Failed to acquire reader proxies lock",
                )
            })?;

            for reader_proxy in reader_proxies.iter_mut() {
                if !reader_proxy.is_first_hb_sent()
                    && readers_with_sent_data.contains(&reader_proxy.remote_reader_guid())
                {
                    reader_proxy.set_first_hb_sent();
                }
            }
        }

        // Periodic heartbeat timer resuming when new changes are sent
        if !writer.heartbeat_timer_running() {
            writer.register_periodic_heartbeat_timer();
        }

        Ok(())
    }

    /// Send one change to one reader locator, as DATA or as a DATA_FRAG burst.
    fn send_change_to_reader_locator(
        &self,
        change: &CacheChange,
        reader_locator: &ReaderLocatorTarget,
        writer_entity_id: EntityId,
        participant: &Participant,
        max_message_size: usize,
    ) -> RtpsResult<()> {
        // Reuse a single send buffer across every fragment of this change.
        let mut send_buffer = participant
            .wire_buffer_pool()
            .lock()
            .map_err(|_| {
                RtpsError::new(RtpsErrorCode::LockError, "Failed to lock wire buffer pool")
            })?
            .acquire();

        if change.is_fragmented() {
            let timestamp = Utc::now();
            let total_fragments = change.total_fragments();
            let frags_per_msg: NonZeroU32 =
                change.fragments_per_submessage(max_message_size).into();

            // A stateless writer's reader locators are not reliability-tracked, so
            // there is no heartbeat to piggyback and the plan's `is_last` is unused.
            // No receive window either: with no heartbeat and no repair path, a bounded
            // burst would drop the remainder with nothing able to ask for it back.
            for (fragment_num, count, _is_last) in
                fragment_send_plan(&[(1, total_fragments)], frags_per_msg)
            {
                let Some(fragment_data) =
                    change.get_fragment_range_data(fragment_num, count as u16)
                else {
                    continue;
                };

                if MessageCreator::create_data_frag_msg(
                    change,
                    Guid::new(reader_locator.guid_prefix, EntityId::PARTICIPANT),
                    reader_locator.remote_entity_id,
                    writer_entity_id,
                    fragment_num,
                    count as u16,
                    change.fragment_size() as u16,
                    change.data_value().len() as u32,
                    fragment_data,
                    None,
                    timestamp,
                    &mut send_buffer,
                )
                .is_ok()
                {
                    if let Err(e) = self.send_rtps_message_to_locators(
                        std::slice::from_ref(&reader_locator.locator),
                        &send_buffer,
                    ) {
                        warn!("Failed to send DATA_FRAG message: {:?}", e);
                    }
                }
            }
        } else {
            match MessageCreator::create_data_msg(
                change,
                Guid::new(reader_locator.guid_prefix, EntityId::PARTICIPANT),
                reader_locator.remote_entity_id,
                writer_entity_id,
                None, // No heartbeat
                true, // Use inline QoS (default)
                None, // No content filter for stateless writer
                &mut send_buffer,
            ) {
                Ok(()) => {
                    if let Err(e) = self.send_rtps_message_to_locators(
                        std::slice::from_ref(&reader_locator.locator),
                        &send_buffer,
                    ) {
                        warn!("Failed to send DATA message: {:?}", e);
                        // Continue sending other messages instead of aborting
                    }
                }
                Err(e) => warn!("Failed to create DATA message: {}", e),
            }
        }

        participant
            .wire_buffer_pool()
            .lock()
            .map_err(|_| {
                RtpsError::new(RtpsErrorCode::LockError, "Failed to lock wire buffer pool")
            })?
            .release(send_buffer);

        Ok(())
    }

    /// One datagram per multicast group for the samples a group can carry, one per
    /// reader locator for everything else.
    ///
    /// A fragmented sample goes out as one DATA_FRAG burst covering every fragment. No
    /// receive window bounds it: a best-effort reader never asks for what it missed, so a
    /// fragment held back here would be lost outright rather than deferred.
    fn send_change_to_multicast_group(
        &self,
        change: &CacheChange,
        group_locator: &Locator,
        writer_entity_id: EntityId,
        participant: &Participant,
        max_message_size: usize,
    ) -> RtpsResult<()> {
        let mut send_buffer = participant
            .wire_buffer_pool()
            .lock()
            .map_err(|_| {
                RtpsError::new(RtpsErrorCode::LockError, "Failed to lock wire buffer pool")
            })?
            .acquire();

        if change.is_fragmented() {
            let frags_per_msg: NonZeroU32 =
                change.fragments_per_submessage(max_message_size).into();
            let plan = fragment_send_plan(&[(1, change.total_fragments())], frags_per_msg);
            self.send_data_frag_to_group(
                change,
                writer_entity_id,
                group_locator,
                &plan,
                None,
                Utc::now(),
                &mut send_buffer,
            );
        } else {
            match MessageCreator::create_data_msg_multicast(
                change,
                writer_entity_id,
                None,
                true, // Use inline QoS (default)
                &mut send_buffer,
            ) {
                Ok(()) => {
                    if let Err(e) = self.send_rtps_message_to_locators(
                        std::slice::from_ref(group_locator),
                        &send_buffer,
                    ) {
                        warn!("[Data] Failed to send multicast DATA message: {:?}", e);
                    }
                }
                Err(e) => warn!("[Data] Failed to create multicast DATA message: {}", e),
            }
        }

        participant
            .wire_buffer_pool()
            .lock()
            .map_err(|_| {
                RtpsError::new(RtpsErrorCode::LockError, "Failed to lock wire buffer pool")
            })?
            .release(send_buffer);

        Ok(())
    }

    fn send_unsent_changes_of_stateless_writer(
        &self,
        writer: &StatelessWriter,
        cache: &WriterHistoryCache,
    ) -> RtpsResult<()> {
        // Grouped while the subscription data is borrowed under the lock, so that no send runs
        // while it is held and the snapshot carries only what goes on the wire.
        let (targets, grouping) = {
            let reader_locators = writer.reader_locator();
            let reader_locators_guard = reader_locators.lock().map_err(|e| {
                RtpsError::new(
                    RtpsErrorCode::LockError,
                    format!("Failed to acquire reader_locators lock: {}", e),
                )
            })?;

            if reader_locators_guard.is_empty() {
                return Ok(()); // Nothing to send
            }

            let grouping = group_targets_by_multicast(
                reader_locators_guard.iter().enumerate().map(|(index, reader_locator)| {
                    (index, reader_locator.subscription_builtin_topic_data(), false)
                }),
                |group, reader_unicast_locators| {
                    self.transport.can_reach_group(group, reader_unicast_locators)
                },
            );
            let targets: Vec<ReaderLocatorTarget> =
                reader_locators_guard.iter().map(ReaderLocatorTarget::new).collect();

            (targets, grouping)
        };

        let participant = self.get_upgraded_participant()?;
        let writer_entity_id = writer.endpoint_id();

        // Read once per call: bounds how many fragments ride in one DATA_FRAG.
        let max_message_size = crate::common::env::get_max_message_size();

        let mut highest_sent: Vec<SequenceNumber> =
            targets.iter().map(|target| target.highest_sent_change_sn).collect();

        for group in &grouping.multicast_groups {
            let group_start = group
                .reader_list
                .iter()
                .map(|&index| highest_sent[index])
                .max()
                .unwrap_or(SequenceNumber::UNKNOWN);

            // A Reader that joined behind the group is filled over unicast first, so the
            // group send can start from a single sequence number.
            for &index in &group.reader_list {
                while let Some(change) = cache.next_change_after(highest_sent[index]) {
                    if change.sequence_number() > group_start {
                        break;
                    }

                    self.send_change_to_reader_locator(
                        &change,
                        &targets[index],
                        writer_entity_id,
                        &participant,
                        max_message_size,
                    )?;
                    highest_sent[index] = change.sequence_number();
                }
            }

            let mut current_sn = group_start;
            while let Some(change) = cache.next_change_after(current_sn) {
                current_sn = change.sequence_number();

                self.send_change_to_multicast_group(
                    &change,
                    &group.locator,
                    writer_entity_id,
                    &participant,
                    max_message_size,
                )?;
            }

            for &index in &group.reader_list {
                highest_sent[index] = current_sn;
            }
        }

        // Readers with no usable group take one send per unicast locator.
        for &index in &grouping.unicast_only_reader_list {
            while let Some(change) = cache.next_change_after(highest_sent[index]) {
                self.send_change_to_reader_locator(
                    &change,
                    &targets[index],
                    writer_entity_id,
                    &participant,
                    max_message_size,
                )?;
                highest_sent[index] = change.sequence_number();
            }
        }

        // The list may have changed since the snapshot, so each entry is found by identity
        // rather than by its position in the snapshot.
        let advanced: HashMap<(GuidPrefix, EntityId, Locator), SequenceNumber> = targets
            .iter()
            .zip(&highest_sent)
            .filter(|(target, sent_sn)| **sent_sn != target.highest_sent_change_sn)
            .map(|(target, sent_sn)| (target.identity(), *sent_sn))
            .collect();

        if !advanced.is_empty() {
            let reader_locators_lock = writer.reader_locator();
            let mut reader_locators_guard = reader_locators_lock.lock().map_err(|e| {
                RtpsError::new(
                    RtpsErrorCode::LockError,
                    format!("Failed to acquire reader_locators lock for update: {}", e),
                )
            })?;

            for reader_locator in reader_locators_guard.iter_mut() {
                let identity = (
                    reader_locator.guid_prefix(),
                    reader_locator.remote_entity_id(),
                    reader_locator.locator(),
                );
                if let Some(&sent_sn) = advanced.get(&identity) {
                    reader_locator.set_highest_sent_change_sn(sent_sn);
                }
            }
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn send_data_frag_to_reader_proxy(
        &self,
        change: &CacheChange,
        reader_proxy: &ReaderProxy,
        writer_id: EntityId,
        fragment_num: u32,
        fragments_in_submessage: u16,
        heartbeat_info: Option<(
            u32,
            SequenceNumber,
            SequenceNumber,
            bool,
            bool,
            Option<heartbeat::GroupInfo>,
        )>,
        timestamp: DateTime<Utc>,
        send_buffer: &mut Vec<u8>,
    ) -> bool {
        if let Some(fragment_data) =
            change.get_fragment_range_data(fragment_num, fragments_in_submessage)
        {
            let result = MessageCreator::create_data_frag_msg(
                change,
                reader_proxy.remote_reader_guid(),
                reader_proxy.remote_group_entity_id(),
                writer_id,
                fragment_num,
                fragments_in_submessage,
                change.fragment_size() as u16,
                change.data_value().len() as u32,
                fragment_data,
                heartbeat_info,
                timestamp,
                send_buffer,
            );

            if result.is_ok() {
                return self
                    .send_rtps_message_to_locators(
                        reader_proxy.unicast_locator_list(),
                        send_buffer.as_slice(),
                    )
                    .is_ok();
            }
        }
        false
    }

    /// Send the planned fragment runs of one change to a multicast group, one datagram per run,
    /// with `heartbeat_info` riding the run marked last. Returns whether that heartbeat went
    /// out; a run that cannot be built or sent is skipped and repaired off a later heartbeat.
    #[allow(clippy::too_many_arguments)]
    fn send_data_frag_to_group(
        &self,
        change: &CacheChange,
        writer_id: EntityId,
        group_locator: &Locator,
        plan: &[(u32, u32, bool)],
        heartbeat_info: Option<(
            u32,
            SequenceNumber,
            SequenceNumber,
            bool,
            bool,
            Option<heartbeat::GroupInfo>,
        )>,
        timestamp: DateTime<Utc>,
        send_buffer: &mut Vec<u8>,
    ) -> bool {
        let mut is_heartbeat_sent = false;
        for &(fragment_num, count, is_last) in plan {
            let Some(fragment_data) = change.get_fragment_range_data(fragment_num, count as u16)
            else {
                continue;
            };

            let run_heartbeat = if is_last { heartbeat_info } else { None };
            let carries_heartbeat = run_heartbeat.is_some();

            if let Err(e) = MessageCreator::create_data_frag_msg_multicast(
                change,
                writer_id,
                fragment_num,
                count as u16,
                change.fragment_size() as u16,
                change.data_value().len() as u32,
                fragment_data,
                run_heartbeat,
                timestamp,
                send_buffer,
            ) {
                warn!("[Data] Failed to create multicast DATA_FRAG message: {}", e);
                continue;
            }

            match self
                .send_rtps_message_to_locators(std::slice::from_ref(group_locator), send_buffer)
            {
                Ok(_) => is_heartbeat_sent |= carries_heartbeat,
                Err(e) => warn!("[Data] Failed to send multicast DATA_FRAG message: {:?}", e),
            }
        }
        is_heartbeat_sent
    }

    // Sending heartbeat message to all matched reader proxies of the given writer
    pub(crate) fn send_heartbeat_to_anonymous_matched_readers(
        &self,
        entity_id: EntityId,
    ) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;

        let found_writer = participant
            .find_writer_from_entity_id(entity_id)
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::RtpsEntityNotFound, None))?;

        let writer = found_writer
            .as_any()
            .downcast_ref::<StatefulWriter>()
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::DowncastError, "Not a stateful writer"))?;

        // If no samples are available or all readers have acknowledged up to latest sequence number, stop heartbeat
        if writer.stop_heartbeat_if_acked_by_all()? {
            return Ok(());
        }

        let writer_cache_lock = writer.writer_cache();
        let history_cache = match writer_cache_lock.lock() {
            Ok(cache) => cache,
            Err(e) => {
                return Err(RtpsError::new(
                    RtpsErrorCode::LockError,
                    format!("Failed to acquire writer cache lock for heartbeat: {:?}", e),
                ));
            }
        };

        let reader_proxies_lock = writer.reader_proxies();
        let reader_proxies = reader_proxies_lock.lock().map_err(|e| {
            RtpsError::new(
                RtpsErrorCode::LockError,
                format!("Failed to acquire reader_proxies lock: {}", e),
            )
        })?;

        // Group by participant: participant_guid -> all locators
        // This ensures only one heartbeat is sent per participant
        let mut participant_locators: HashMap<GuidPrefix, Vec<Locator>> = HashMap::new();

        for reader_proxy in reader_proxies.iter() {
            if !reader_proxy.is_reliable() {
                continue;
            }
            // A reader that is already caught up needs no heartbeat. Without this one
            // unresponsive reader keeps the writer heartbeating every matched participant.
            if !reader_proxy.unacked_changes(&history_cache) {
                continue;
            }
            let participant_guid_prefix = reader_proxy.remote_reader_guid().prefix();
            participant_locators
                .entry(participant_guid_prefix)
                .or_insert_with(|| reader_proxy.unicast_locator_list().to_vec());
        }

        // Send heartbeat once per participant
        for (target_participant_prefix, locators) in participant_locators.iter() {
            let highest_sn = history_cache.highest_sn();
            let first_sn = history_cache.get_seq_num_min().unwrap_or(highest_sn + 1);
            let last_sn = history_cache.get_seq_num_max().unwrap_or(highest_sn);
            let buffer = MessageCreator::create_heartbeat_message(
                writer.guid().prefix(),
                *target_participant_prefix,
                writer.heartbeat_count(),
                EntityId::UNKNOWN, // This ensures all readers in the participant receive the heartbeat
                writer.endpoint_id(),
                first_sn,
                last_sn,
                false,
                false,
                writer.create_heartbeat_group_info(&history_cache, first_sn, last_sn),
            );

            if let Ok(buf) = buffer {
                self.send_rtps_message_to_locators(locators, &buf)?;
            }
        }

        if !participant_locators.is_empty() {
            writer.increase_heartbeat_count();
        }

        Ok(())
    }

    pub(crate) fn send_heartbeat_to_a_reader_proxy(
        &self,
        writer_entity_id: EntityId,
        remote_reader_guid: Guid,
        is_preemptive: bool,
    ) -> RtpsResult<()> {
        let writer = self.find_stateful_writer(writer_entity_id)?;
        let stateful_writer = writer.as_any().downcast_ref::<StatefulWriter>().unwrap();

        // LOCK ORDER: acquires `writer_cache` first, then `reader_proxies`.
        let writer_cache_lock = stateful_writer.writer_cache();
        let history_cache = writer_cache_lock.lock().map_err(|e| {
            RtpsError::new(
                RtpsErrorCode::LockError,
                format!("Failed to acquire writer cache lock for heartbeat: {:?}", e),
            )
        })?;

        let reader_proxies_lock = stateful_writer.reader_proxies();
        let mut reader_proxies = reader_proxies_lock.lock().map_err(|e| {
            RtpsError::new(
                RtpsErrorCode::LockError,
                format!("Failed to acquire reader_proxies lock: {}", e),
            )
        })?;

        let reader_proxy = reader_proxies
            .iter_mut()
            .find(|proxy| proxy.remote_reader_guid() == remote_reader_guid)
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::MatchedEntityNotFound, None))?;

        if !reader_proxy.is_reliable() {
            trace!("Remote reader is not reliable, skipping heartbeat.");
            return Ok(());
        }

        if is_preemptive && reader_proxy.is_first_hb_sent() {
            trace!("Remote reader should already know about my writer's status by now, skipping preemptive heartbeat.");
            return Ok(());
        }

        self.send_heartbeat_to_a_reader_proxy_inner(
            stateful_writer,
            reader_proxy,
            is_preemptive,
            &history_cache,
        )?;

        Ok(())
    }

    fn send_heartbeat_to_a_reader_proxy_inner(
        &self,
        writer: &StatefulWriter,
        reader_proxy: &mut ReaderProxy,
        should_send_gap: bool,
        history_cache: &WriterHistoryCache,
    ) -> RtpsResult<()> {
        if !reader_proxy.is_reliable() {
            trace!("Remote reader is not reliable, skipping heartbeat.");
            return Ok(());
        }

        let highest_sn = history_cache.highest_sn();
        let first_sn = history_cache.get_seq_num_min().unwrap_or(highest_sn + 1);
        let last_sn = history_cache.get_seq_num_max().unwrap_or(highest_sn);

        let buffer = MessageCreator::create_heartbeat_message(
            writer.guid().prefix(),
            reader_proxy.remote_reader_guid().prefix(),
            writer.heartbeat_count(),
            reader_proxy.remote_group_entity_id(),
            writer.endpoint_id(),
            first_sn,
            last_sn,
            false,
            false,
            writer.create_heartbeat_group_info(history_cache, first_sn, last_sn),
        );

        if let Ok(buf) = buffer {
            self.send_rtps_message_to_locators(reader_proxy.unicast_locator_list(), &buf)?;
            writer.increase_heartbeat_count();
            if !reader_proxy.is_first_hb_sent() {
                reader_proxy.set_first_hb_sent();
            }
        } else {
            return Err(RtpsError::new(
                RtpsErrorCode::Io,
                "Failed to create heartbeat message for reader proxy",
            ));
        }

        if should_send_gap && !history_cache.is_empty() {
            let min_sn: SequenceNumber = history_cache
                .get_seq_num_min()
                .ok_or_else(|| RtpsError::new(RtpsErrorCode::DataNotSet, None))?;

            // For volatile readers, send GAP for irrelevant sequence numbers
            let last_irrelevant = reader_proxy.last_irrelevant_sn();
            if min_sn <= last_irrelevant {
                self.send_gap_for_range(
                    writer.guid(),
                    reader_proxy,
                    writer.endpoint_id(),
                    min_sn,
                    last_irrelevant,
                    writer.create_gap_group_info(history_cache, min_sn, last_irrelevant),
                )?;
            }
        }

        Ok(())
    }

    fn send_gap_for_range(
        &self,
        local_guid: Guid,
        reader_proxy: &ReaderProxy,
        writer_entity_id: EntityId,
        gap_start: SequenceNumber,
        gap_end: SequenceNumber,
        group_info: Option<gap::GroupInfo>,
    ) -> RtpsResult<()> {
        let buffer = MessageCreator::create_gap_msg_consecutive(
            local_guid,
            reader_proxy.remote_reader_guid(),
            reader_proxy.remote_reader_guid().entity_id(),
            writer_entity_id,
            gap_start,
            gap_end,
            group_info,
        )
        .map_err(|e| RtpsError::new(RtpsErrorCode::Io, e.to_string()))?;

        self.send_rtps_message_to_locators(reader_proxy.unicast_locator_list(), buffer.as_slice())?;

        Ok(())
    }
}

/// A reply the sending task has been asked to make, before it is worked out.
///
/// A heartbeat schedules one of these on a `heartbeat_response_delay` timer rather than
/// replying inline, so the ones that come due together can leave together.
#[derive(Clone, Copy)]
pub(crate) struct PendingAckNack {
    pub(crate) reader_id: EntityId,
    pub(crate) remote_writer_guid: Guid,
    pub(crate) final_flag: bool,
    pub(crate) is_preemptive: bool,
}

// Reader ACKNACK Sending (Local Reader -> Remote Writer)
impl UserLogic {
    /// Send the queued ACKNACKs, one message per remote participant.
    ///
    /// The sending task drains its whole queue at once, so replies that came due in the
    /// same window arrive here together. INFO_DST names a participant, so all the
    /// replies addressed to one participant leave in a single datagram - the return path
    /// of the batched DATA message that triggered them.
    pub(crate) fn send_acknacks(&self, pending: &[PendingAckNack]) -> RtpsResult<()> {
        // (destination prefix, locators) -> replies sharing one message
        let mut groups: Vec<((GuidPrefix, Vec<Locator>), Vec<AckNackRequest>)> = Vec::new();

        for reply in pending {
            match self.prepare_acknack(reply) {
                // Preparing a reply bumps the proxy's acknack count, so a prepared reply
                // has to go out - it is grouped, never dropped.
                Ok(Some((request, locators))) => {
                    let key = (reply.remote_writer_guid.prefix(), locators);
                    match groups.iter_mut().find(|(existing, _)| *existing == key) {
                        Some((_, requests)) => requests.push(request),
                        None => groups.push((key, vec![request])),
                    }
                }
                Ok(None) => {}
                // One writer going away must not silence the replies owed to the others.
                Err(e) => {
                    debug!("[AckNack] Skipping reply to {}: {:?}", reply.remote_writer_guid, e)
                }
            }
        }

        if groups.is_empty() {
            return Ok(());
        }

        let participant = self.get_upgraded_participant()?;

        for ((dst_prefix, locators), requests) in groups {
            let buffer =
                MessageCreator::create_acknack_msg_multi(participant.guid(), dst_prefix, &requests)
                    .map_err(|e| {
                        RtpsError::new(
                            RtpsErrorCode::SerializationError,
                            format!("Failed to create ACKNACK message: {}", e),
                        )
                    })?;

            self.send_rtps_message_to_locators(locators.iter(), &buffer).map_err(|e| {
                RtpsError::new(
                    RtpsErrorCode::SerializationError,
                    format!("Failed to send ACKNACK message: {}", e),
                )
            })?;
        }

        Ok(())
    }

    /// Work out the reply owed to one writer, or `None` if none is owed.
    ///
    /// Kept apart from the send so several replies can share a datagram. It bumps the
    /// proxy's acknack count, so whatever it returns must reach the wire.
    fn prepare_acknack(
        &self,
        reply: &PendingAckNack,
    ) -> RtpsResult<Option<(AckNackRequest, Vec<Locator>)>> {
        let participant = self.get_upgraded_participant()?;

        let reader = participant
            .find_reader_from_entity_id(reply.reader_id)
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::RtpsEntityNotFound, None))?;
        let stateful_reader = reader
            .as_any()
            .downcast_ref::<StatefulReader>()
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::DowncastError, "Not a StatefulReader"))?;
        let writer_proxies = stateful_reader.writer_proxies();
        let mut writer_proxies_guard = writer_proxies.lock().map_err(|e| {
            RtpsError::new(
                RtpsErrorCode::LockError,
                format!("Failed to acquire writer_proxies lock: {}", e),
            )
        })?;
        let writer_proxy = writer_proxies_guard
            .iter_mut()
            .find(|wp| wp.remote_writer_guid() == reply.remote_writer_guid)
            .ok_or_else(|| {
                RtpsError::new(RtpsErrorCode::MatchedEntityNotFound, "WriterProxy not found")
            })?;

        let (missing_changes, bitmap_base) = if reply.is_preemptive {
            // A preemptive ACKNACK only asks a writer that has told this reader nothing
            // yet to start talking; once it has, there is nothing to send.
            if writer_proxy.expected_sn() != SequenceNumber::UNKNOWN {
                return Ok(None);
            }
            // A base below 1 is not a valid sequence number set, and a peer that checks drops
            // the whole message; base 1 without the final flag still reads as preemptive.
            (Vec::new(), SequenceNumber::from_i64(1))
        } else {
            let bitmap_base = writer_proxy.calculate_bitmap_base();
            let last_sn = writer_proxy.changes_from_writer_max();
            (writer_proxy.missing_changes_for_heartbeat(bitmap_base, last_sn), bitmap_base)
        };

        if missing_changes.is_empty() && reply.final_flag && !reply.is_preemptive {
            debug!("Skip ACKNACK because no missing changes, final flag set, not preemptive");
            return Ok(None);
        }

        writer_proxy.increase_acknack_count();

        Ok(Some((
            AckNackRequest {
                reader_entity_id: stateful_reader.guid().entity_id(),
                writer_entity_id: writer_proxy.remote_writer_guid().entity_id(),
                missing_changes,
                acknack_count: writer_proxy.acknack_count(),
                bitmap_base,
                is_preemptive: reply.is_preemptive,
            },
            writer_proxy.unicast_locator_list().to_vec(),
        )))
    }

    fn send_acknack_to_writer_proxy_inner(
        &self,
        writer_proxy: &mut WriterProxy,
        stateful_reader: &StatefulReader,
        missing_changes: Vec<SequenceNumber>,
        bitmap_base: SequenceNumber,
        final_flag: bool,
        is_preemptive: bool,
    ) -> RtpsResult<()> {
        if missing_changes.is_empty() && final_flag && !is_preemptive {
            debug!("Skip ACKNACK because no missing changes, final flag set, not preemptive");
            return Ok(());
        }

        writer_proxy.increase_acknack_count();

        let participant = self.get_upgraded_participant()?;

        let buffer = MessageCreator::create_acknack_message(
            participant.guid(),
            writer_proxy.remote_writer_guid(),
            stateful_reader.guid().entity_id(),
            writer_proxy.remote_writer_guid().entity_id(),
            missing_changes,
            writer_proxy.acknack_count(),
            bitmap_base,
            is_preemptive,
        )
        .map_err(|e| {
            RtpsError::new(
                RtpsErrorCode::SerializationError,
                format!("Failed to create ACKNACK message: {}", e),
            )
        })?;

        self.send_rtps_message_to_locators(writer_proxy.unicast_locator_list(), &buffer).map_err(
            |e| {
                RtpsError::new(
                    RtpsErrorCode::SerializationError,
                    format!("Failed to send ACKNACK message: {}", e),
                )
            },
        )?;

        Ok(())
    }
}

// Reader Data Delivery (Received Data -> Local Reader)
impl UserLogic {
    fn deliver_change_to_reader(
        &self,
        change: CacheChange,
        reader: &dyn Reader,
        sequence_number: SequenceNumber,
        remote_guid: Guid,
        fragment_info: Option<FragmentInfo>,
    ) -> RtpsResult<()> {
        // The batch is decided under the matched-writer guard, but delivered after it is
        // released. Delivery ends in the user's `on_data_available`, and a listener calling
        // `get_matched_publications`/`get_matched_publication_data` re-locks this very mutex --
        // `std::sync::Mutex` is not reentrant, so notifying under the guard hangs the receive
        // thread with no timeout anywhere in the stack.
        //
        // Ordering does not depend on the guard. Every RTPS submessage for a participant --
        // DATA, HEARTBEAT, GAP, DATA_FRAG -- is decoded by the one
        // `user_traffic_unicast_listening` thread, so no two of them can race here, and the
        // sequence-number work below (`mark_change_received`, `expected_sn`,
        // `flush_buffered_changes`) all stays inside the guard.
        //
        // What the guard protects the proxy list against is the other threads that reach it:
        // discovery, the sending task, `liveliness_monitor`, the NACK_FRAG timer, and any user
        // thread calling `get_matched_publications`. None of them delivers samples, so releasing
        // before delivery costs no ordering.
        let mut change_to_add: Vec<CacheChange> = Vec::new();

        // Update WriterProxy state - mark as Received if data was received
        if let Some(stateful_reader) = reader.as_any().downcast_ref::<StatefulReader>() {
            if let Ok(mut matched_writers) = stateful_reader.writer_proxies().lock() {
                let writer_proxy = match matched_writers
                    .iter_mut()
                    .find(|proxy| proxy.remote_writer_guid() == remote_guid)
                {
                    Some(proxy) => proxy,
                    None => {
                        // The writer proxy was concurrently removed (the writer was destroyed
                        // while this already-accepted sample was still being delivered
                        // intra-participant). Deliver it directly instead of dropping it.
                        drop(matched_writers);
                        return self.add_change_to_reader_cache_and_notify(reader, vec![change]);
                    }
                };

                // Mark the corresponding sequence number as Received
                writer_proxy.mark_change_received(sequence_number, fragment_info);

                // Deliver change if sequence number is in order
                if change.sequence_number() == writer_proxy.expected_sn() {
                    debug!(
                        "Delivering in-order change: {}, expected_sn: {}",
                        change.sequence_number(),
                        writer_proxy.expected_sn()
                    );

                    writer_proxy.increment_expected_sn();

                    debug!("After delivering, new expected_sn: {}", writer_proxy.expected_sn());

                    let flushed_changes = writer_proxy.flush_buffered_changes();

                    debug!(
                        "Flushed buffered changes from {:?} to {:?} after delivering in-order change.",
                        flushed_changes.first().map(|c| c.sequence_number()),
                        flushed_changes.last().map(|c| c.sequence_number())
                    );

                    change_to_add.reserve(1 + flushed_changes.len());
                    change_to_add.push(change);
                    change_to_add.extend(flushed_changes);
                }
                // Buffer out-of-order changes
                else if change.sequence_number() > writer_proxy.expected_sn() {
                    debug!(
                        "Buffering out-of-order change: {}, expected_sn: {}",
                        change.sequence_number(),
                        writer_proxy.expected_sn()
                    );
                    writer_proxy.add_buffered_change(change);
                    let released = writer_proxy.give_up_oldest_hole_if_full(IN_ORDER_BUFFER_BYTES);
                    change_to_add.extend(released);
                }
            }
        } else if let Some(stateless_reader) = reader.as_any().downcast_ref::<StatelessReader>() {
            if let Ok(mut matched_writers) = stateless_reader.remote_writer_infos().lock() {
                let remote_writer_info = matched_writers
                    .iter_mut()
                    .find(|info| info.remote_writer_guid() == remote_guid)
                    .ok_or_else(|| RtpsError::new(RtpsErrorCode::MatchedEntityNotFound, None))?;

                // Deliver change only when sequence number is equal to or greater than expected_sn
                // 8.4.12.1.2 The Best-Effort reader checks that the sequence number associated with the change is strictly greater than
                // the highest sequence number of all changes received in the past from this RTPS Writer
                if change.sequence_number() >= remote_writer_info.expected_sn() {
                    // Advancing before delivery keeps the compare-and-set atomic under the
                    // guard. Delivery cannot report failure -- the notify helper discards
                    // per-change results and always returns Ok -- so nothing is lost by it.
                    remote_writer_info.set_expected_sn(change.sequence_number().add(1));
                    change_to_add.push(change);
                }
            }
        }

        if !change_to_add.is_empty() {
            self.add_change_to_reader_cache_and_notify(reader, change_to_add)?;
        }

        Ok(())
    }

    pub(crate) fn add_change_to_reader_cache_and_notify(
        &self,
        reader: &dyn Reader,
        changes: Vec<CacheChange>,
    ) -> RtpsResult<()> {
        for change in changes.into_iter() {
            if let Err(error) = self.deliver_change(reader, change) {
                debug!("Delivering a change to reader {} failed: {}", reader.guid(), error);
            }
        }

        Ok(())
    }

    // Add a change to the reader cache and notify every change it makes available:
    // none when held (TIME_BASED_FILTER) or buffered, several when a coherent set closes.
    fn deliver_change(&self, reader: &dyn Reader, change: CacheChange) -> RtpsResult<()> {
        if change.is_end_coherent_set() {
            if let Some(group_coherent_set) = change.presentation_info().group_coherent_set {
                return self.deliver_end_coherent_set(reader, change, group_coherent_set);
            }
        }

        // A sample without a group sequence number has no group position and is stored as under
        // TOPIC access scope.
        let has_group_seq_num = change.presentation_info().group_seq_num.is_some();
        let subscriber_history_cache = reader
            .as_any()
            .downcast_ref::<StatefulReader>()
            .and_then(StatefulReader::subscriber_history_cache)
            .filter(|_| has_group_seq_num);

        let reader_cache = reader.reader_cache();
        let mut cache_guard = reader_cache
            .lock()
            .map_err(|e| RtpsError::new(RtpsErrorCode::LockError, e.to_string()))?;

        match subscriber_history_cache {
            // Not GROUP access scope. Stored right here.
            None => {
                let committed = cache_guard.add_change(change, true)?;
                drop(cache_guard);

                for change in committed {
                    reader.on_change(change);
                }
            }
            // GROUP access scope. Handed to the Subscriber HistoryCache, stored once the gate
            // releases it.
            Some(subscriber_history_cache) => {
                let prepared = cache_guard.prepare_changes_to_commit(change, true);
                drop(cache_guard);

                // One lock over the hand-off, the gate and the storing, so no event slips in
                // between them.
                let reader_id = reader.guid().entity_id();
                let mut subscriber_history_cache = subscriber_history_cache
                    .lock()
                    .map_err(|e| RtpsError::new(RtpsErrorCode::LockError, e.to_string()))?;

                // A rejected sample is dropped on its own. The rest of the batch and the gate
                // still run.
                for (change, apply_filter) in prepared {
                    let _ = subscriber_history_cache.add_change(reader_id, change, apply_filter);
                }

                let released = subscriber_history_cache.flush_pending_changes();
                let participant = self.get_upgraded_participant()?;
                let available = participant.commit_released_samples(released)?;
                drop(subscriber_history_cache);

                participant.notify_available_changes(available);
            }
        }

        Ok(())
    }

    // Close this writer's portion of a group coherent set. The marker is a group boundary and is
    // never stored: a complete portion is committed, an incomplete one takes its set down.
    fn deliver_end_coherent_set(
        &self,
        reader: &dyn Reader,
        marker: CacheChange,
        group_coherent_set: SequenceNumber,
    ) -> RtpsResult<()> {
        // A marker without a group sequence number closes the set as under TOPIC access scope.
        let has_group_seq_num = marker.presentation_info().group_seq_num.is_some();
        let subscriber_history_cache = reader
            .as_any()
            .downcast_ref::<StatefulReader>()
            .and_then(StatefulReader::subscriber_history_cache)
            .filter(|_| has_group_seq_num);

        let reader_cache = reader.reader_cache();
        let mut cache_guard = reader_cache
            .lock()
            .map_err(|e| RtpsError::new(RtpsErrorCode::LockError, e.to_string()))?;

        let closed_result =
            cache_guard.close_and_take_coherent_set(marker.writer_guid(), marker.sequence_number());

        if matches!(closed_result, CoherentSetCloseResult::Incomplete) {
            drop(cache_guard);

            debug!(
                "[UserLogic] Reader {} discarded its portion of group coherent set {}",
                reader.guid(),
                group_coherent_set.to_i64()
            );

            // Outside GROUP access scope this writer's portion was the whole set, so dropping
            // it is all there is to do.
            let Some(subscriber_history_cache) = subscriber_history_cache else {
                return Ok(());
            };

            return self.discard_group_coherent_set(
                subscriber_history_cache,
                &marker,
                group_coherent_set,
            );
        }

        let members = closed_result.into_complete_members();

        // Outside GROUP access scope this writer's portion is the whole set, so it is stored here.
        let Some(subscriber_history_cache) = subscriber_history_cache else {
            let members = members.into_iter().map(|member| (member, false)).collect::<Vec<_>>();
            let committed = cache_guard.commit_changes_to_datareader_cache(members)?;
            drop(cache_guard);

            for change in committed {
                reader.on_change(change);
            }

            return Ok(());
        };
        drop(cache_guard);

        // One lock over the hand-off, the gate and the storing, so no event slips in between
        // them.
        let reader_id = reader.guid().entity_id();
        let mut subscriber_history_cache = subscriber_history_cache
            .lock()
            .map_err(|e| RtpsError::new(RtpsErrorCode::LockError, e.to_string()))?;

        // The portion joins the group order under its own positions, and the marker takes the
        // position the set ends at. A rejected one is dropped on its own.
        for member in members {
            let _ = subscriber_history_cache.add_change(reader_id, member, false);
        }
        let _ = subscriber_history_cache.add_change(reader_id, marker, false);

        let released = subscriber_history_cache.flush_pending_changes();
        let participant = self.get_upgraded_participant()?;
        let available = participant.commit_released_samples(released)?;
        drop(subscriber_history_cache);

        participant.notify_available_changes(available);

        Ok(())
    }

    // Hands a group coherent set no reader can complete to the group cursor and stores whatever
    // the jump releases.
    fn discard_group_coherent_set(
        &self,
        subscriber_history_cache: &Arc<Mutex<SubscriberHistoryCache>>,
        marker: &CacheChange,
        group_coherent_set: SequenceNumber,
    ) -> RtpsResult<()> {
        let Some(end_group_seq_num) = marker.presentation_info().group_seq_num else {
            return Err(RtpsError::new(
                RtpsErrorCode::GroupSequenceNumberNotSet,
                format!(
                    "End Coherent Set of group coherent set {} from writer {} carries no group \
                     sequence number",
                    group_coherent_set.to_i64(),
                    marker.writer_guid()
                ),
            ));
        };

        let mut subscriber_history_cache = subscriber_history_cache
            .lock()
            .map_err(|e| RtpsError::new(RtpsErrorCode::LockError, e.to_string()))?;

        subscriber_history_cache.discard_group_coherent_set(
            marker.writer_guid(),
            group_coherent_set,
            end_group_seq_num,
        )?;

        // Jumping the cursor past the set can let the samples written after it through.
        let released = subscriber_history_cache.flush_pending_changes();
        let participant = self.get_upgraded_participant()?;
        let available = participant.commit_released_samples(released)?;
        drop(subscriber_history_cache);

        participant.notify_available_changes(available);

        Ok(())
    }

    // The Subscriber HistoryCaches behind these readers, each once. Readers of one Subscriber
    // share one cache, and a reader outside GROUP access scope has none.
    fn get_subscriber_history_caches(
        readers: &[ReaderCallbackLease],
    ) -> Vec<Arc<Mutex<SubscriberHistoryCache>>> {
        let mut caches: Vec<Arc<Mutex<SubscriberHistoryCache>>> = Vec::new();

        for reader in readers {
            let Some(cache) = reader
                .as_any()
                .downcast_ref::<StatefulReader>()
                .and_then(StatefulReader::subscriber_history_cache)
            else {
                continue;
            };

            if !caches.iter().any(|known| Arc::ptr_eq(known, cache)) {
                caches.push(Arc::clone(cache));
            }
        }

        caches
    }

    // Records a writer's Heartbeat group info in each Subscriber HistoryCache and commits whatever
    // the gate releases on it.
    fn record_heartbeat_group_info_and_flush(
        &self,
        subscriber_history_caches: &[Arc<Mutex<SubscriberHistoryCache>>],
        remote_writer_guid: Guid,
        group_info: heartbeat::GroupInfo,
    ) -> RtpsResult<()> {
        for subscriber_history_cache in subscriber_history_caches {
            let mut cache = subscriber_history_cache
                .lock()
                .map_err(|e| RtpsError::new(RtpsErrorCode::LockError, e.to_string()))?;

            cache.record_heartbeat_group_info(remote_writer_guid, group_info)?;

            let released = cache.flush_pending_changes();
            let participant = self.get_upgraded_participant()?;
            let available = participant.commit_released_samples(released)?;
            drop(cache);

            participant.notify_available_changes(available);
        }

        Ok(())
    }

    // Records a writer's Gap group info in each Subscriber HistoryCache and commits whatever the
    // gate releases on it.
    fn record_gap_group_info_and_flush(
        &self,
        subscriber_history_caches: &[Arc<Mutex<SubscriberHistoryCache>>],
        remote_writer_guid: Guid,
        group_info: gap::GroupInfo,
        filtered_count: Option<i64>,
    ) -> RtpsResult<()> {
        for subscriber_history_cache in subscriber_history_caches {
            let mut cache = subscriber_history_cache
                .lock()
                .map_err(|e| RtpsError::new(RtpsErrorCode::LockError, e.to_string()))?;

            cache.record_gap_group_info(remote_writer_guid, group_info, filtered_count)?;

            let released = cache.flush_pending_changes();
            let participant = self.get_upgraded_participant()?;
            let available = participant.commit_released_samples(released)?;
            drop(cache);

            participant.notify_available_changes(available);
        }

        Ok(())
    }
}

// Utilities
impl UserLogic {
    pub(crate) fn on_writer_cache_change_removal(
        &self,
        entity_id: EntityId,
        sequence_number: SequenceNumber,
    ) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;

        let writer = participant
            .find_writer_from_entity_id(entity_id)
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::RtpsEntityNotFound, None))?;
        let stateful_writer = match writer.as_any().downcast_ref::<StatefulWriter>() {
            Some(writer) => writer,
            None => return Ok(()),
        };
        let reader_proxies = stateful_writer.reader_proxies();
        let mut reader_proxies_guard = reader_proxies.lock().map_err(|e| {
            RtpsError::new(
                RtpsErrorCode::LockError,
                format!("Failed to acquire reader_proxies lock: {}", e),
            )
        })?;
        for reader_proxy in reader_proxies_guard.iter_mut() {
            reader_proxy.remove_cached_sn_on_cache_change_removal(sequence_number);
        }
        Ok(())
    }

    /// Evict old reassembly buffers once over the count cap or byte budget, sparing this sample.
    /// Called only when a DATA_FRAG opens a new buffer: `len` read-locks every shard.
    fn evict_fragment_buffers_if_full(
        &self,
        writer_guid: Guid,
        matched_readers: &[ReaderCallbackLease],
        sn: SequenceNumber,
        incoming_bytes: usize,
    ) {
        let held_bytes = self.fragment_buffer_bytes.load(Ordering::Relaxed);
        if self.fragment_buffers.len() <= FRAGMENT_BUFFER_LIMIT
            && held_bytes.saturating_add(incoming_bytes) <= FRAGMENT_BUFFER_BYTES
        {
            return;
        }
        debug!(
            "[UserLogic] Fragment buffers over budget ({} buffers, {} bytes held, {} incoming), cleaning up old buffers.",
            self.fragment_buffers.len(),
            held_bytes,
            incoming_bytes
        );
        // This datagram writes one key per matched reader; excluding all of them is what stops
        // the arriving fragment from evicting its own buffer.
        let arriving_keys: Vec<(Guid, EntityId, SequenceNumber)> = matched_readers
            .iter()
            .map(|reader| (writer_guid, reader.guid().entity_id(), sn))
            .collect();
        for (evicted_writer_guid, evicted_reader_id, evicted_sn) in self
            .cleanup_old_fragment_buffers(
                FRAGMENT_BUFFER_LIMIT,
                FRAGMENT_BUFFER_BYTES,
                incoming_bytes,
                &arriving_keys,
            )
        {
            // The bytes are gone, so the ledger must stop claiming them. The key names the
            // one reader that lost them; every other reader's buffer is still whole.
            let Ok(readers) = self.get_matched_readers(evicted_writer_guid, evicted_reader_id)
            else {
                continue;
            };
            for reader in readers {
                let Some(stateful_reader) = reader.as_any().downcast_ref::<StatefulReader>() else {
                    continue;
                };
                let writer_proxies = stateful_reader.writer_proxies();
                let Ok(mut matched_writers) = writer_proxies.lock() else {
                    continue;
                };
                if let Some(writer_proxy) = matched_writers
                    .iter_mut()
                    .find(|proxy| proxy.remote_writer_guid() == evicted_writer_guid)
                {
                    // A complete ledger means the sample was already delivered and a late
                    // repair merely recreated the buffer. Only a stranded one is retracted.
                    if !writer_proxy.all_fragments_received(evicted_sn) {
                        writer_proxy.forget_fragments(evicted_sn);
                    }
                }
            }
        }
    }

    /// Evicts buffers over the cap and returns the keys removed, so the caller can retract the
    /// arrival record the evicted key's reader holds. `exclude` is forwarded unchanged to
    /// `select_eviction_victims`.
    fn cleanup_old_fragment_buffers(
        &self,
        max_size: usize,
        max_bytes: usize,
        incoming_bytes: usize,
        exclude: &[(Guid, EntityId, SequenceNumber)],
    ) -> Vec<(Guid, EntityId, SequenceNumber)> {
        let victims = select_eviction_victims(
            &self.fragment_buffers,
            self.fragment_buffer_bytes.load(Ordering::Relaxed),
            max_size,
            max_bytes,
            incoming_bytes,
            exclude,
        );

        let mut evicted = Vec::new();
        for key in &victims {
            let Some(removed_buffer) = self.remove_fragment_buffer(key) else {
                continue;
            };
            if removed_buffer.all_fragments_received() {
                debug!(
                    "Cleaned up complete fragment buffer: writer_guid={}, reader={:?}, seq_num={}, age={:.2}s",
                    key.0,
                    key.1,
                    key.2,
                    removed_buffer.created_at.elapsed().as_secs_f64()
                );
            } else {
                debug!(
                    "Evicting incomplete fragment buffer: writer={}, reader={:?}, seq={}, fragments={}/{}, idle={:.2}s, age={:.2}s",
                    key.0,
                    key.1,
                    key.2.to_i64(),
                    removed_buffer.received_count,
                    removed_buffer.total_fragments,
                    removed_buffer.last_updated.elapsed().as_secs_f64(),
                    removed_buffer.created_at.elapsed().as_secs_f64()
                );
            }
            evicted.push(*key);
        }
        evicted
    }

    /// The budget `stateful_writer`'s sends draw on, or `None` for a builtin writer.
    ///
    /// SPDP already sends outside the window entirely. Keeping the rest of discovery out of the
    /// shared budget too means a user writer's burst cannot leave a fragmented SEDP or
    /// TypeLookup change waiting on it.
    fn shared_send_credit(
        &self,
        stateful_writer: &StatefulWriter,
    ) -> Option<Arc<DashMap<GuidPrefix, SendCredit>>> {
        (!stateful_writer.guid().entity_id().entity_kind.is_built_in())
            .then(|| self.send_credit.clone())
    }

    /// Drop what is charged against `dst`, because `dst` just answered.
    ///
    /// An ACKNACK or NACK_FRAG can only be built after the peer read the heartbeat the window
    /// ended with, so the datagrams charged for that window have left its socket.
    ///
    /// The counter is per destination and shared, so this hands back one window in total, not one
    /// per writer -- a NACK_FRAG is loss evidence as much as drain evidence, and re-arming a full
    /// burst per writer on loss is what this whole budget exists to stop.
    fn release_send_credit(&self, dst: GuidPrefix) {
        self.send_credit.remove(&dst);
    }

    /// Drop the budget held for a participant that is gone.
    ///
    /// Single key and not `retain`: `retain` takes every shard's write lock, and peer loss must
    /// not stall sends toward everyone else.
    pub(crate) fn forget_send_credit_for_participant(&self, prefix: GuidPrefix) {
        self.send_credit.remove(&prefix);
    }

    /// Drop every reassembly buffer addressed to `reader_id`. Called when that reader is
    /// removed: it can never complete these, and `get_matched_readers` will not find it again,
    /// so nothing but this would ever reclaim them.
    pub(crate) fn forget_fragment_buffers_for_reader(&self, reader_id: EntityId) {
        self.retain_fragment_buffers(|key| key.1 != reader_id);
    }

    /// Drop every reassembly buffer waiting on `writer_guid`. Called when that writer is
    /// unmatched: it will send no further DATA_FRAG, so nothing but this would ever reclaim them.
    pub(crate) fn forget_fragment_buffers_for_writer(&self, writer_guid: Guid) {
        self.retain_fragment_buffers(|key| key.0 != writer_guid);
    }

    /// Bytes `writer_guid`'s sample holds once every reader matched to it opens a buffer.
    /// Counts all of them even for a directed repair, or repairs addressed one reader at a
    /// time would slip a sample past the budget.
    fn fragment_sample_footprint(
        &self,
        writer_guid: Guid,
        addressed_reader_id: EntityId,
        addressed_readers: usize,
        total_size: u32,
    ) -> RtpsResult<usize> {
        let readers = if addressed_reader_id == EntityId::UNKNOWN {
            addressed_readers
        } else {
            self.get_upgraded_participant()?
                .find_reader_callback_leases_matched_with_remote_writer(writer_guid)?
                .len()
                .max(addressed_readers)
        };
        Ok((total_size as usize).saturating_mul(readers))
    }

    // The only ways buffers enter or leave the map, so `fragment_buffer_bytes` stays exact.
    fn insert_fragment_buffer(
        &self,
        key: (Guid, EntityId, SequenceNumber),
        buffer: FragmentBuffer,
    ) -> dashmap::mapref::one::RefMut<'_, (Guid, EntityId, SequenceNumber), FragmentBuffer> {
        match self.fragment_buffers.entry(key) {
            dashmap::mapref::entry::Entry::Occupied(entry) => entry.into_ref(),
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                self.fragment_buffer_bytes.fetch_add(buffer.total_size as usize, Ordering::Relaxed);
                entry.insert(buffer)
            }
        }
    }

    fn remove_fragment_buffer(
        &self,
        key: &(Guid, EntityId, SequenceNumber),
    ) -> Option<FragmentBuffer> {
        let (_, buffer) = self.fragment_buffers.remove(key)?;
        self.fragment_buffer_bytes.fetch_sub(buffer.total_size as usize, Ordering::Relaxed);
        Some(buffer)
    }

    fn retain_fragment_buffers(&self, keep: impl Fn(&(Guid, EntityId, SequenceNumber)) -> bool) {
        self.fragment_buffers.retain(|key, buffer| {
            let kept = keep(key);
            if !kept {
                self.fragment_buffer_bytes.fetch_sub(buffer.total_size as usize, Ordering::Relaxed);
            }
            kept
        });
    }

    /// The locators one message is actually written to: the highest-priority kind reachable on
    /// both sides (SHM > TCP > UDP), or the untouched list when none of them matches.
    fn locators_to_send_to<'a, T>(&self, locators: T) -> Vec<&'a Locator>
    where
        T: IntoIterator<Item = &'a Locator>,
    {
        let locators: Vec<&Locator> = locators.into_iter().collect();
        let pick = |is_kind: fn(&Locator) -> bool| -> Option<Vec<&Locator>> {
            let v: Vec<&Locator> = locators
                .iter()
                .copied()
                .filter(|l| is_kind(l) && self.transport.can_handle(l))
                .collect();
            (!v.is_empty()).then_some(v)
        };
        pick(Locator::is_shm)
            .or_else(|| pick(Locator::is_tcp))
            .or_else(|| pick(Locator::is_udp))
            .unwrap_or(locators)
    }

    /// Send `buffer` via the highest-priority transport reachable on both
    /// sides (SHM > TCP > UDP); a peer advertising multiple transports gets
    /// a single copy. Associated fn so `&self`-less closures (e.g. the
    /// NACK_FRAG timer) can route through the same path.
    fn send_rtps_message_to_locators<'a, T>(&self, locators: T, buffer: &[u8]) -> RtpsResult<()>
    where
        T: IntoIterator<Item = &'a Locator>,
    {
        let locators = self.locators_to_send_to(locators);

        let mut is_sent = false;
        let mut last_error = None;
        for locator in locators {
            match self.transport.send(buffer, &SendTarget::UserData(locator)) {
                Ok(_) => is_sent = true,
                Err(e) if e.kind() == std::io::ErrorKind::Unsupported => {
                    // `io::Error` is `Display`, so the macro formats it lazily; binding a
                    // `String` first allocated even at a level that emits nothing.
                    warn!("[UserLogic] {} locator found but no {} sender available", e, e);
                    continue;
                }
                Err(e) => {
                    warn!("[UserLogic] Failed to send to locator {}: {:?}", locator, e);
                    last_error = Some(e);
                    continue;
                }
            }
        }
        if !is_sent {
            return Err(if let Some(err) = last_error {
                RtpsError::new(RtpsErrorCode::Io, err.to_string())
            } else {
                RtpsError::new(RtpsErrorCode::InvalidEntityKind, "No valid locators found")
            });
        }
        Ok(())
    }

    fn get_matched_readers(
        &self,
        remote_writer_guid: Guid,
        reader_entity_id: EntityId,
    ) -> RtpsResult<Vec<ReaderCallbackLease>> {
        let participant = self.get_upgraded_participant()?;
        let mut matched_readers: Vec<ReaderCallbackLease> = Vec::new();

        if reader_entity_id != EntityId::UNKNOWN {
            let reader = participant
                .find_reader_callback_lease_from_entity_id(reader_entity_id)
                .ok_or_else(|| {
                    RtpsError::new(
                        RtpsErrorCode::RtpsEntityNotFound,
                        "No reader found for user data".to_string(),
                    )
                })?;

            // Intra-participant directed sample whose local writer was already destroyed while
            // this just-sent sample was still in flight has no reliable retransmit (so no
            // duplicate is possible); deliver the already-accepted sample instead of dropping it.
            // The matched path and cross-participant samples are unchanged.
            let should_deliver = reader.matched_writer_is_matched(remote_writer_guid)
                || (remote_writer_guid.prefix() == participant.guid().prefix()
                    && participant
                        .find_writer_from_entity_id(remote_writer_guid.entity_id())
                        .is_none());

            if should_deliver {
                matched_readers.push(reader);
            }
        } else {
            matched_readers.extend(
                participant
                    .find_reader_callback_leases_matched_with_remote_writer(remote_writer_guid)?,
            );
        }

        Ok(matched_readers)
    }

    fn deliver_data_change_to_reader(
        &self,
        reader: &Arc<dyn Reader + Send + Sync>,
        remote_writer_guid: Guid,
        data: &Data,
        payload: &bytes::Bytes,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<()> {
        let mut change = match reader.reader_cache().lock() {
            Ok(mut cache) => cache.acquire_change(),
            Err(_) => {
                return Err(RtpsError::new(
                    RtpsErrorCode::LockError,
                    "Failed to acquire reader cache lock",
                ));
            }
        };
        change.reset(
            ChangeKind::Alive,
            remote_writer_guid,
            InstanceHandle::NIL,
            data.writer_sn,
            message_receiver.get_source_timestamp(),
        );
        // Every matched reader shares the one detached copy made by the caller, so
        // fanning out costs a refcount bump per reader, not a payload copy.
        change.set_shared_payload(payload.clone());

        self.apply_writer_attributes_to_change(reader.clone(), remote_writer_guid, &mut change)?;

        if let Some(inline_qos) = data.inline_qos() {
            self.apply_inline_qos_to_change(&inline_qos, &mut change)?;
        }

        self.deliver_change_to_reader(
            change,
            reader.as_ref(),
            data.writer_sn,
            remote_writer_guid,
            None,
        )
    }

    fn find_stateful_writer(
        &self,
        entity_id: EntityId,
    ) -> RtpsResult<Arc<dyn Writer + Send + Sync>> {
        let participant = self.get_upgraded_participant()?;
        let writer = participant
            .find_writer_from_entity_id(entity_id)
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::RtpsEntityNotFound, None))?;
        // Type check
        writer
            .as_any()
            .downcast_ref::<StatefulWriter>()
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::DowncastError, "Not a StatefulWriter"))?;
        Ok(writer)
    }

    fn apply_writer_attributes_to_change(
        &self,
        reader: Arc<dyn Reader + Send + Sync>,
        remote_writer_guid: Guid,
        cache_change: &mut CacheChange,
    ) -> RtpsResult<()> {
        let ownership_strength;
        let lifespan_duration;

        if let Some(stateful_reader) = reader.as_any().downcast_ref::<StatefulReader>() {
            let writer_proxies = stateful_reader.writer_proxies();
            let matched_writers = writer_proxies
                .lock()
                .map_err(|e| RtpsError::new(RtpsErrorCode::LockError, e.to_string()))?;
            // If the writer proxy was concurrently removed (the writer was destroyed while
            // this already-accepted sample is still being delivered intra-participant), keep
            // the change's default attributes instead of dropping the sample.
            let writer_proxy = match matched_writers
                .iter()
                .find(|proxy| proxy.remote_writer_guid() == remote_writer_guid)
            {
                Some(proxy) => proxy,
                None => return Ok(()),
            };

            // Get attributes from WriterProxy
            ownership_strength = writer_proxy.get_ownership_strength();
            lifespan_duration = writer_proxy.get_lifespan_duration();
        } else if let Some(stateless_reader) = reader.as_any().downcast_ref::<StatelessReader>() {
            let remote_writer_infos = stateless_reader.remote_writer_infos();
            let matched_writers = remote_writer_infos
                .lock()
                .map_err(|e| RtpsError::new(RtpsErrorCode::LockError, e.to_string()))?;
            let remote_writer_info = matched_writers
                .iter()
                .find(|info| info.remote_writer_guid() == remote_writer_guid)
                .ok_or_else(|| RtpsError::new(RtpsErrorCode::MatchedEntityNotFound, None))?;

            // Get attributes from RemoteWriterInfo
            ownership_strength = remote_writer_info.get_ownership_strength();
            lifespan_duration = remote_writer_info.get_lifespan_duration();
        } else {
            return Err(RtpsError::new(RtpsErrorCode::DowncastError, None));
        }

        cache_change.set_ownership_strength(Some(ownership_strength));
        cache_change.set_lifespan_duration(Some(lifespan_duration));

        // According to lifespan qos, reception timestamp is checked when source timestamp has abnormal value
        // Need to verify if it's really necessary and whether checking timestamp for each message affects performance
        // Current state does not set reception timestamp
        // if timestamp.is_some()
        //     && reader.get_lifespan(remote_guid) != LifespanQosPolicy::default()
        // {
        //     change.set_reception_timestamp(RtpsTime::now());
        // }

        Ok(())
    }

    fn apply_inline_qos_to_change(
        &self,
        inline_qos: &ParameterList,
        cache_change: &mut CacheChange,
    ) -> RtpsResult<()> {
        if let Some(key_hash) = inline_qos.get_key_hash() {
            cache_change.set_instance_handle(key_hash);
        }

        if let Some(status_info) = inline_qos.get_status_info() {
            if status_info.disposed() && status_info.unregistered() {
                cache_change.set_kind(ChangeKind::NotAliveDisposedUnregistered);
            } else if status_info.unregistered() {
                cache_change.set_kind(ChangeKind::NotAliveUnregistered);
            } else if status_info.disposed() {
                cache_change.set_kind(ChangeKind::NotAliveDisposed);
            } else if status_info.filtered() {
                cache_change.set_kind(ChangeKind::AliveFiltered);
            }
        }

        // Restore per-sample coherent/group presentation metadata.
        let writer_group_info = inline_qos
            .get_writer_group_info()
            .and_then(|bytes| <[u8; 4]>::try_from(bytes.as_slice()).ok())
            .map(GroupDigest::new);
        cache_change.set_presentation_info(PresentationInfo {
            coherent_set: inline_qos.get_coherent_set(),
            group_seq_num: inline_qos.get_group_seq_num(),
            group_coherent_set: inline_qos.get_group_coherent_set(),
            writer_group_info,
        });

        Ok(())
    }

    /// Undo this reader's fragment arrival record for one sample. Used wherever
    /// `handle_datafrag_message` bails between `mark_frag_received` reporting a sample whole and
    /// actually delivering it, so the ledger does not outlive the buffer that would have done so.
    fn forget_reader_frag_ledger(
        reader: &Arc<dyn Reader + Send + Sync>,
        remote_writer_guid: Guid,
        seq_num: SequenceNumber,
    ) {
        let Some(stateful_reader) = reader.as_any().downcast_ref::<StatefulReader>() else {
            return;
        };
        let writer_proxies = stateful_reader.writer_proxies();
        let Ok(mut matched_writers) = writer_proxies.lock() else {
            return;
        };
        if let Some(writer_proxy) = matched_writers
            .iter_mut()
            .find(|proxy| proxy.remote_writer_guid() == remote_writer_guid)
        {
            writer_proxy.forget_fragments(seq_num);
        }
    }

    /// Files the fragments of one DATA_FRAG into each given reader's own buffer and delivers
    /// every sample that becomes complete. Which readers the datagram reaches is the caller's
    /// decision, so unicast and multicast arrivals share this path.
    fn store_fragments_for_readers(
        &mut self,
        readers: &[ReaderCallbackLease],
        remote_writer_guid: Guid,
        data_frag: &DataFrag,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<()> {
        let source_timestamp = message_receiver.get_source_timestamp();
        let total_size = data_frag.sample_size;

        let payload = data_frag.serialized_bytes();

        // The key carries the reader, so the fragments go into each matched reader's own
        // buffer. Completion is then single-reader: a buffer belongs to exactly one.
        for reader in readers {
            let key = (remote_writer_guid, reader.guid().entity_id(), data_frag.writer_sn);

            // Only the fragments the buffer actually took. A submessage may claim more than
            // its payload holds, and the ledger drives NACK_FRAG.
            let mut accepted: Vec<u32> = Vec::new();

            // One map lookup per reader, plus `remove` on completion. Only a DATA_FRAG that opens
            // a buffer pays for the cap check, since `len` read-locks every shard.
            let (total_fragments, complete) = {
                let mut buffer = match self.fragment_buffers.get_mut(&key) {
                    Some(buffer) => buffer,
                    None => {
                        let footprint = self.fragment_sample_footprint(
                            remote_writer_guid,
                            data_frag.reader_id,
                            readers.len(),
                            total_size,
                        )?;
                        if footprint > FRAGMENT_BUFFER_BYTES {
                            warn!(
                                "[UserLogic] Sample sn={:?} from {} needs {} bytes of reassembly buffers, over the {} byte budget; dropping its fragments",
                                data_frag.writer_sn, remote_writer_guid, footprint, FRAGMENT_BUFFER_BYTES
                            );
                            continue;
                        }
                        self.evict_fragment_buffers_if_full(
                            remote_writer_guid,
                            readers,
                            data_frag.writer_sn,
                            total_size as usize,
                        );
                        let Some(new_buffer) = FragmentBuffer::new(
                            data_frag.writer_sn,
                            total_size,
                            data_frag.fragment_size,
                        ) else {
                            warn!(
                                "[UserLogic] Cannot allocate {} bytes to reassemble sn={:?} from {}; dropping its fragments",
                                total_size, data_frag.writer_sn, remote_writer_guid
                            );
                            continue;
                        };
                        self.insert_fragment_buffer(key, new_buffer)
                    }
                };

                if buffer.source_timestamp.is_none() {
                    // timestamp does not be set in buffer.source_timestmap yet
                    if let Some(ts) = source_timestamp {
                        buffer.source_timestamp = Some(ts); // store source_timestamp from first fragment that equals to INFO_TS
                    }
                }

                // The sample's inline QoS rides its first fragment, so keep it for assembly.
                if buffer.inline_qos.is_none() {
                    buffer.inline_qos = data_frag.inline_qos();
                }

                // Fragments are copied straight out of the datagram; a per-fragment `Bytes::slice`
                // would only add a refcount round trip.
                if let Some(serialized_bytes) = payload {
                    let frag_size = data_frag.fragment_size as usize;
                    let total_len = serialized_bytes.len();
                    for i in 0..data_frag.fragments_in_submessage {
                        let fragment_num = data_frag.fragment_starting_num + i as u32;
                        let frag_data_start = i as usize * frag_size;
                        // A submessage may claim more fragments than it carries; slicing past
                        // the payload would panic.
                        if frag_data_start >= total_len {
                            break;
                        }
                        let frag_data_end = std::cmp::min(frag_data_start + frag_size, total_len);
                        if buffer.copy_fragment_data(
                            fragment_num,
                            &serialized_bytes[frag_data_start..frag_data_end],
                        ) {
                            accepted.push(fragment_num);
                        }
                    }
                }
                (buffer.total_fragments, buffer.all_fragments_received())
            }; // buffer RefMut is dropped here, releasing its shard

            // Update this reader's ChangeFromWriter state from the buffer that just took them.
            if let Some(stateful_reader) = reader.as_any().downcast_ref::<StatefulReader>() {
                let writer_proxies = stateful_reader.writer_proxies();
                let mut matched_writers = writer_proxies.lock().map_err(|e| {
                    RtpsError::new(
                        RtpsErrorCode::LockError,
                        format!("Failed to acquire writer_proxies lock: {}", e),
                    )
                })?;

                if let Some(writer_proxy) = matched_writers
                    .iter_mut()
                    .find(|proxy| proxy.remote_writer_guid() == remote_writer_guid)
                {
                    // Update fragment information with what the buffer took
                    writer_proxy.mark_frag_received(
                        data_frag.writer_sn,
                        total_fragments,
                        accepted.iter().copied(),
                    );
                }
            }

            if !complete {
                continue;
            }
            // complete here; delivery FragmentInfo's set is unused when is_complete
            let received_fragments = FragmentSet::new();

            // Move payload from buffer without cloning
            let Some(mut buffer) = self.remove_fragment_buffer(&key) else {
                continue;
            };
            let assembled_inline_qos = buffer.inline_qos.take();
            // Use timestamp from first fragment, fallback to current message
            let assembled_timestamp = buffer.source_timestamp.or(source_timestamp);
            if assembled_timestamp.is_none() {
                // Nothing to stamp the change with. The buffer is already gone, so retract the
                // ledger too and move on to the next reader rather than aborting the datagram --
                // an interop peer that never sends INFO_TS would otherwise strand every reader
                // this loop has not reached yet.
                debug!(
                    "[UserLogic] No source timestamp for assembled DataFrag sn={:?} reader={}; \
                     retracting its ledger instead of delivering",
                    data_frag.writer_sn,
                    reader.guid()
                );
                Self::forget_reader_frag_ledger(reader, remote_writer_guid, data_frag.writer_sn);
                continue;
            }

            let mut ownership_strength = None;
            if let Some(stateful_reader) = reader.as_any().downcast_ref::<StatefulReader>() {
                let writer_proxies = stateful_reader.writer_proxies();
                let matched_writers = writer_proxies.lock().ok();
                if let Some(guard) = matched_writers {
                    if let Some(writer_proxy) =
                        guard.iter().find(|proxy| proxy.remote_writer_guid() == remote_writer_guid)
                    {
                        ownership_strength = Some(writer_proxy.get_ownership_strength());
                    }
                }
            }

            // Fragments were written straight into one buffer, so this is already the
            // assembled sample and carries no receive-arena chunk with it.
            let payload = buffer.into_bytes();

            let mut assembled_change = match reader.reader_cache().lock() {
                Ok(mut cache) => cache.acquire_change(),
                Err(_) => {
                    // The buffer is already gone; retract the ledger so this reader re-asks
                    // instead of acknowledging a sample it never actually received.
                    debug!(
                        "[UserLogic] Poisoned reader cache for reader={} sn={:?}; retracting its \
                         fragment ledger",
                        reader.guid(),
                        data_frag.writer_sn
                    );
                    Self::forget_reader_frag_ledger(
                        reader,
                        remote_writer_guid,
                        data_frag.writer_sn,
                    );
                    continue;
                }
            };
            assembled_change.reset(
                ChangeKind::Alive,
                remote_writer_guid,
                InstanceHandle::NIL,
                data_frag.writer_sn,
                assembled_timestamp,
            );
            assembled_change.set_shared_payload(payload);
            assembled_change.set_ownership_strength(ownership_strength);

            if let Some(inline_qos) = &assembled_inline_qos {
                self.apply_inline_qos_to_change(inline_qos, &mut assembled_change)?;
            }

            let _ = self.deliver_change_to_reader(
                assembled_change,
                reader.as_ref(),
                data_frag.writer_sn,
                remote_writer_guid,
                Some(FragmentInfo {
                    total_fragments,
                    received_fragments,
                    is_complete: true,
                    last_nack: None,
                }),
            );
        }

        Ok(())
    }
}

impl_participant_accessor!(UserLogic);
impl_unicast_thread_handler!(UserLogic);

impl UserLogic {
    /// Act on one HEARTBEAT for each of `matched_readers`, however they were picked: the
    /// unicast path takes every reader the submessage addresses, the multicast path only
    /// those listening on the group it arrived on.
    fn apply_heartbeat_to_readers(
        &mut self,
        remote_writer_guid: Guid,
        submessage_header: &SubmessageHeader,
        heartbeat: &Heartbeat,
        matched_readers: Vec<ReaderCallbackLease>,
    ) -> RtpsResult<()> {
        let final_flag = submessage_header.final_flag().unwrap_or(false);
        let participant = self.get_upgraded_participant()?;

        if matched_readers.is_empty() {
            debug!(
                "[Heartbeat] No matched readers found for remote writer: {}, skipping data handling.",
                remote_writer_guid
            );
            return Ok(());
        }

        let subscriber_history_caches = Self::get_subscriber_history_caches(&matched_readers);

        for reader in matched_readers {
            let Some(stateful_reader) = reader.as_any().downcast_ref::<StatefulReader>() else {
                continue;
            };

            // Collected under the guard, delivered after it: delivery reaches the user's
            // listener, which may re-lock this mutex via `get_matched_publications`.
            let pending_delivery: Vec<CacheChange>;
            let mut acknack_result: RtpsResult<()> = Ok(());

            let writer_proxies = stateful_reader.writer_proxies();
            let mut matched_writers = writer_proxies.lock().map_err(|e| {
                RtpsError::new(
                    RtpsErrorCode::LockError,
                    format!("Failed to acquire writer_proxies lock: {}", e),
                )
            })?;

            let writer_proxy = matched_writers
                .iter_mut()
                .find(|proxy| proxy.remote_writer_guid() == remote_writer_guid)
                .ok_or_else(|| {
                    RtpsError::new(RtpsErrorCode::MatchedEntityNotFound, "WriterProxy not found")
                })?;

            let now = Instant::now();
            if !should_accept_count(
                "[UserLogic] [Heartbeat]",
                heartbeat.count,
                writer_proxy.last_heartbeat_count(),
                writer_proxy.last_heartbeat_at(),
                false,
                now,
            ) {
                continue;
            }

            writer_proxy.set_last_heartbeat_count(heartbeat.count);
            writer_proxy.set_last_heartbeat_at(now);

            let (bitmap_base, missing_changes) =
                writer_proxy.process_heartbeat(heartbeat.first_sn, heartbeat.last_sn);

            // This is the first HB for reader
            if writer_proxy.expected_sn() == SequenceNumber::UNKNOWN {
                writer_proxy.set_expected_sn(heartbeat.first_sn);
            }

            // Owed on both branches: a whole buffered sample must reach the cache even while
            // another sample in the range is still short of fragments.
            pending_delivery = writer_proxy.flush_buffered_changes();

            // A short change in the range is repaired by NACK_FRAG in the else branch, keyed on the
            // sample that is actually short. Routing on `last_sn` alone stranded a short earlier
            // sample: it is marked `Received`, so the plain ACKNACK omits it and nothing repairs it.
            if !writer_proxy.has_fragmented_changes(heartbeat.first_sn, heartbeat.last_sn) {
                // Apply heartbeat response delay
                let heartbeat_response_delay = stateful_reader.heartbeat_response_delay();
                let delay_duration = heartbeat_response_delay.to_std_duration();

                if delay_duration.is_zero() {
                    // No delay - send immediately.
                    //
                    // The error is carried, not propagated with `?`. `flush_buffered_changes`
                    // above already removed those changes from the proxy and advanced
                    // `expected_sn`, so returning here would drop `pending_delivery` on the
                    // floor with no way to ever re-request it -- silent loss on a RELIABLE
                    // reader. A failed ACKNACK only costs one ACKNACK; the next heartbeat
                    // retries it.
                    acknack_result = self.send_acknack_to_writer_proxy_inner(
                        writer_proxy,
                        stateful_reader,
                        missing_changes,
                        bitmap_base,
                        final_flag,
                        false,
                    );
                } else {
                    // Schedule delayed ACKNACK via SendingHandler
                    let remote_writer_guid = writer_proxy.remote_writer_guid();
                    let reader_entity_id = stateful_reader.guid().entity_id();
                    let participant_guid = participant.guid();

                    let timer_id = TimerId::Acknack { reader_entity_id, remote_writer_guid };

                    if let Ok(locked_timer_handler) =
                        TimerHandler::get_instance(participant.guid().prefix()).lock()
                    {
                        locked_timer_handler.add_timer(
                            timer_id,
                            delay_duration,
                            false, // one-shot
                            move || {
                                if let Some(sending_handler) =
                                    SendingHandler::get_instance_by_participant_guid(
                                        participant_guid,
                                    )
                                {
                                    sending_handler.push_message_and_wake(
                                        MessageType::UserAcknack(
                                            reader_entity_id,
                                            remote_writer_guid,
                                            final_flag,
                                            false, // is_preemptive
                                        ),
                                    );
                                }
                            },
                        );
                    }
                }
            } else {
                // Fragments are still missing somewhere in the heartbeat's range, so arm the
                // chain that asks for all of them.
                if writer_proxy
                    .first_incomplete_fragmented_sn(heartbeat.first_sn, heartbeat.last_sn)
                    .is_some()
                {
                    let request = NackFragRequest {
                        writer_proxies: writer_proxies.clone(),
                        transport: self.transport.clone(),
                        participant: participant.clone(),
                        reader_guid: stateful_reader.guid(),
                        remote_writer_guid: writer_proxy.remote_writer_guid(),
                        last_sn: heartbeat.last_sn,
                        retries_left: stateful_reader.nack_frag_max_retries(),
                        retry_delay: stateful_reader.nack_frag_retry_delay().to_std_duration(),
                    };

                    // Re-armed on every accepted heartbeat, which also cancels the retry the
                    // previous round left pending.
                    if let Ok(handler) =
                        TimerHandler::get_instance(participant.guid().prefix()).lock()
                    {
                        handler.remove_timer(request.timer_id());
                    }
                    // Zero by default: a windowed send carries one heartbeat per window, so this
                    // runs once per round and has no burst left to debounce.
                    let response_delay =
                        stateful_reader.nack_frag_response_delay().to_std_duration();
                    schedule_nackfrag(request, response_delay);
                }
            }

            // All writer-proxy work for this reader is done; release before notifying so a
            // listener may call back into the reader's matched-writer APIs.
            drop(matched_writers);
            if !pending_delivery.is_empty() {
                self.add_change_to_reader_cache_and_notify(reader.as_ref(), pending_delivery)?;
            }
            // Reported only once the flushed samples are safely in the reader's cache.
            acknack_result?;
        }

        // Nothing else in this Heartbeat depends on the group gate, and a failure here is
        // already logged where it is made.
        if let Some(group_info) = heartbeat.group_info {
            let _ = self.record_heartbeat_group_info_and_flush(
                &subscriber_history_caches,
                remote_writer_guid,
                group_info,
            );
        }

        Ok(())
    }

    /// Act on one GAP for each of `matched_readers`, picked as for
    /// [`Self::apply_heartbeat_to_readers`].
    fn apply_gap_to_readers(
        &mut self,
        remote_writer_guid: Guid,
        gap: &Gap,
        matched_readers: Vec<ReaderCallbackLease>,
    ) -> RtpsResult<()> {
        if matched_readers.is_empty() {
            debug!(
                "[Gap] No matched readers found for remote writer: {}, skipping data handling.",
                remote_writer_guid
            );
            return Ok(());
        }

        let subscriber_history_caches = Self::get_subscriber_history_caches(&matched_readers);

        for reader in matched_readers {
            if let Some(stateful_reader) = reader.as_any().downcast_ref::<StatefulReader>() {
                // Same rule as the DATA and HEARTBEAT paths: the batch is decided under the
                // guard and delivered after it, because delivery ends in the user's listener
                // and that listener may re-lock this mutex.
                let mut pending_delivery: Vec<CacheChange> = Vec::new();

                let writer_proxies_arc = stateful_reader.writer_proxies();
                let mut writer_proxies = writer_proxies_arc.lock().map_err(|_| {
                    RtpsError::new(
                        RtpsErrorCode::LockError,
                        "[GAP] Failed to acquire writer proxies lock",
                    )
                })?;

                let writer_proxy = writer_proxies
                    .iter_mut()
                    .find(|proxy| proxy.remote_writer_guid() == remote_writer_guid)
                    .ok_or_else(|| RtpsError::new(RtpsErrorCode::MatchedEntityNotFound, None))?;

                // Collect irrelevant changes from GAP message
                let capacity =
                    (gap.gap_list.bitmap_base().to_i64() - gap.gap_start.to_i64()).max(0) as usize;
                let mut irrelevant_changes = Vec::with_capacity(capacity);

                for sn in gap.gap_start.to_i64()..gap.gap_list.bitmap_base().to_i64() {
                    irrelevant_changes.push(SequenceNumber::from_i64(sn));
                }

                irrelevant_changes.extend(gap.gap_list.extract_numbers().iter());

                // Flush buffered changes if expected_sn is affected.
                if let Some(last) = irrelevant_changes.last() {
                    if last >= &writer_proxy.expected_sn() {
                        writer_proxy.set_expected_sn(SequenceNumber::from_i64(last.to_i64() + 1));
                        pending_delivery = writer_proxy.flush_buffered_changes();
                    }
                }

                for seq_num in irrelevant_changes {
                    writer_proxy.irrelevant_change_set(seq_num);
                }

                drop(writer_proxies);
                if !pending_delivery.is_empty() {
                    self.add_change_to_reader_cache_and_notify(stateful_reader, pending_delivery)?;
                }
            }
        }

        // Nothing else in this Gap depends on the group gate, and a failure here is already
        // logged where it is made.
        if let Some(group_info) = gap.group_info {
            let _ = self.record_gap_group_info_and_flush(
                &subscriber_history_caches,
                remote_writer_guid,
                group_info,
                gap.filtered_count,
            );
        }

        Ok(())
    }

    /// Act on one HEARTBEAT_FRAG for each of `matched_readers`, picked as for
    /// [`Self::apply_heartbeat_to_readers`].
    fn apply_heartbeat_frag_to_readers(
        &mut self,
        remote_writer_guid: Guid,
        heartbeat_frag: &HeartbeatFrag,
        matched_readers: Vec<ReaderCallbackLease>,
    ) -> RtpsResult<()> {
        if matched_readers.is_empty() {
            debug!(
                "[HeartbeatFrag] No matched readers found for remote writer: {:?}, skipping.",
                remote_writer_guid
            );
            return Ok(());
        }

        for reader in matched_readers {
            let Some(stateful_reader) = reader.as_any().downcast_ref::<StatefulReader>() else {
                continue;
            };

            let writer_proxies = stateful_reader.writer_proxies();
            let mut matched_writers = writer_proxies.lock().map_err(|e| {
                RtpsError::new(
                    RtpsErrorCode::LockError,
                    format!("Failed to acquire writer_proxies lock: {}", e),
                )
            })?;

            let Some(writer_proxy) = matched_writers
                .iter_mut()
                .find(|proxy| proxy.remote_writer_guid() == remote_writer_guid)
            else {
                continue;
            };

            // Drop duplicate or stale announcements
            if writer_proxy
                .last_heartbeat_frag_count()
                .is_some_and(|last| heartbeat_frag.count <= last)
            {
                continue;
            }
            writer_proxy.set_last_heartbeat_frag_count(heartbeat_frag.count);

            // Seed fragment knowledge for this sequence number so the missing
            // set is computable even when every DATA_FRAG of the sample was
            // lost (the announcement carries the last available fragment).
            writer_proxy
                .seed_fragment_total(heartbeat_frag.writer_sn, heartbeat_frag.last_fragment_num);

            if !writer_proxy.still_missing_fragments(heartbeat_frag.writer_sn) {
                continue;
            }

            // Respond immediately with NACK_FRAG (zero response delay); the
            // count check above suppresses duplicates per announcement.
            // Fragments past lastFragmentNum have not been sent yet, so asking for
            // them only makes the writer send them twice.
            let mut missing_fragments: Vec<u32> = writer_proxy
                .get_ascending_missing_fn_list(heartbeat_frag.writer_sn)
                .into_iter()
                .take_while(|fragment| *fragment <= heartbeat_frag.last_fragment_num)
                .collect();
            if missing_fragments.is_empty() {
                continue;
            }

            let first_nackfrag_count = writer_proxy.nackfrag_count().wrapping_add(1);
            let (messages, consumed_count) = match MessageCreator::create_multiple_nackfrag_msgs(
                stateful_reader.guid(),
                writer_proxy.remote_writer_guid(),
                stateful_reader.guid().entity_id(),
                writer_proxy.remote_writer_guid().entity_id(),
                heartbeat_frag.writer_sn,
                &mut missing_fragments,
                first_nackfrag_count,
            ) {
                Ok(result) => result,
                Err(e) => {
                    warn!("[UserLogic] Failed to create NACK_FRAG for HEARTBEAT_FRAG: {:?}", e);
                    continue;
                }
            };

            for _ in 0..consumed_count {
                writer_proxy.increase_nackfrag_count();
            }

            let locators: Vec<Locator> = writer_proxy.unicast_locator_list().to_vec();
            drop(matched_writers);
            for buffer in &messages {
                self.send_rtps_message_to_locators(locators.iter(), buffer)?;
            }
        }

        Ok(())
    }
}

impl UnicastMessageProcessor for UserLogic {
    fn handle_data_message(
        &mut self,
        rtps_header: &Header,
        _submessage_header: &SubmessageHeader,
        data: &Data,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<()> {
        let remote_writer_guid = Guid::new(rtps_header.guid_prefix(), data.writer_id);

        let matched_readers = self.get_matched_readers(remote_writer_guid, data.reader_id)?;

        if matched_readers.is_empty() {
            debug!(
                "[DATA] No matched readers found for remote writer: {}, skipping data handling.",
                remote_writer_guid
            );
            return Ok(());
        }

        // Detach from the receive arena before retaining. A `Bytes` slice keeps its
        // whole arena chunk resident, so copy once here and let every matched reader
        // share that right-sized copy.
        let detached_payload = bytes::Bytes::copy_from_slice(&data.serialized_data());

        for reader in matched_readers {
            self.deliver_data_change_to_reader(
                &reader,
                remote_writer_guid,
                data,
                &detached_payload,
                message_receiver,
            )?;
        }

        if let Some(wlp) = self.get_upgraded_participant()?.wlp_logic() {
            wlp.mark_monitored_writer_alive(remote_writer_guid)?;
        }

        Ok(())
    }

    fn handle_heartbeat_message(
        &mut self,
        rtps_header: &Header,
        submessage_header: &SubmessageHeader,
        heartbeat: &Heartbeat,
    ) -> RtpsResult<()> {
        // Temporarily commented out the seemingly unnecessary liveliness heartbeat logic in UserLogic.
        // let participant = self.get_upgraded_participant()?;
        // let is_liveliness_heartbeat = submessage_header.liveliness_flag().unwrap_or(false);

        // if is_liveliness_heartbeat {
        //     if let Some(wlp) = participant.wlp_logic() {
        //         let _ = wlp.handle_heartbeat_message_inner(
        //             heartbeat,
        //             Guid::new(rtps_header.guid_prefix(), heartbeat.writer_id),
        //             submessage_header.final_flag().unwrap_or(false),
        //             true,
        //         );
        //     }
        // } else {
        let remote_writer_guid = Guid::new(rtps_header.guid_prefix(), heartbeat.writer_id);
        let matched_readers = self.get_matched_readers(remote_writer_guid, heartbeat.reader_id)?;

        self.apply_heartbeat_to_readers(
            remote_writer_guid,
            submessage_header,
            heartbeat,
            matched_readers,
        )
    }

    fn handle_heartbeatfrag_message(
        &mut self,
        rtps_header: &Header,
        heartbeat_frag: &HeartbeatFrag,
    ) -> RtpsResult<()> {
        let remote_writer_guid = Guid::new(rtps_header.guid_prefix(), heartbeat_frag.writer_id);
        let matched_readers =
            self.get_matched_readers(remote_writer_guid, heartbeat_frag.reader_id)?;

        self.apply_heartbeat_frag_to_readers(remote_writer_guid, heartbeat_frag, matched_readers)
    }

    fn handle_acknack_message(
        &mut self,
        rtps_header: &Header,
        submessage_header: &SubmessageHeader,
        acknack: &AckNack,
    ) -> RtpsResult<()> {
        // Before the lookups, not after: an unmatched writer, a missing reader proxy, a stale
        // count and the preemptive branch all return early below, and every one of them would
        // otherwise leave the charge standing until the backstop. The peer answered, which is all
        // this needs to know, and its prefix is already in hand.
        self.release_send_credit(rtps_header.guid_prefix());

        let remote_reader_guid = Guid::new(rtps_header.guid_prefix(), acknack.reader_id);

        let writer = self.find_stateful_writer(acknack.writer_id)?;
        let stateful_writer = writer.as_any().downcast_ref::<StatefulWriter>().unwrap();
        let reader_proxies = stateful_writer.reader_proxies();
        let mut reader_proxies = reader_proxies.lock().map_err(|e| {
            RtpsError::new(
                RtpsErrorCode::LockError,
                format!("Failed to acquire reader_proxies lock: {}", e),
            )
        })?;

        let reader_proxy = reader_proxies
            .iter_mut()
            .find(|rp| rp.remote_reader_guid() == remote_reader_guid)
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::MatchedEntityNotFound, None))?;

        // Preemptive ACKNACK (empty bitmap with seqbase 0 or 1) is an explicit reset signal
        // and bypasses the count/debounce check. Some foreign RTPS stacks use base 1 for this
        // preemptive form, which our own reader also uses for a plain "nothing missing" ack --
        // the FinalFlag is what tells the two apart, and only a plain ack carries it.
        let is_preemptive = acknack.reader_sn_state.num_bits() == 0
            && !submessage_header.final_flag().unwrap_or(false)
            && acknack.reader_sn_state.bitmap_base().to_i64() <= 1;
        let now = Instant::now();

        if !should_accept_count(
            "[UserLogic] [AckNack]",
            acknack.count,
            reader_proxy.last_acknack_count(),
            reader_proxy.last_acknack_at(),
            is_preemptive,
            now,
        ) {
            return Ok(());
        }

        if is_preemptive {
            drop(reader_proxies);
            self.handle_preemptive_acknack_message(rtps_header, acknack)?;
            return Ok(());
        }

        let missing_seq_numbers = acknack.reader_sn_state.extract_numbers();

        // ACK
        // 2.5 - 8.3.8.1.2 All sequence numbers up to the one prior to readerSNState.base are confirmed as received by the reader.
        reader_proxy.acked_changes_set(SequenceNumber::from_i64(
            acknack.reader_sn_state.bitmap_base().to_i64() - 1,
        ));

        debug!(
            "[UserLogic] [AckNack] ACK received up to seq_num={}",
            SequenceNumber::from_i64(acknack.reader_sn_state.bitmap_base().to_i64() - 1)
        );

        reader_proxy.set_last_acknack_count(acknack.count);
        reader_proxy.set_last_acknack_at(now);

        // NACK
        if !missing_seq_numbers.is_empty() {
            debug!(
                "Sending AckNack - missing changes: [{}]",
                missing_seq_numbers.iter().map(|s| s.to_string()).collect::<Vec<_>>().join(", ")
            );

            reader_proxy.requested_changes_set(missing_seq_numbers);

            let participant = self.get_upgraded_participant()?;

            // Same knob as the NACK_FRAG path, zero by default. `send_requested_changes` drains
            // the requested set on entry, so a repeated trigger costs an empty call, not a
            // duplicate resend.
            let nack_response_delay = stateful_writer.nack_response_delay();
            let delay_duration = nack_response_delay.to_std_duration();

            if delay_duration.is_zero() {
                // No delay - send immediately
                let handler = SendingHandler::get_instance(participant.clone(), None);
                handler.push_message_and_wake(MessageType::UserRequestedChanges(
                    acknack.writer_id,
                    remote_reader_guid,
                ));
            } else {
                // Schedule delayed response via timer
                let writer_entity_id = acknack.writer_id;
                let participant_guid = participant.guid();

                let timer_id = TimerId::NackResponse { writer_entity_id, remote_reader_guid };

                if let Ok(locked_timer_handler) =
                    TimerHandler::get_instance(participant.guid().prefix()).lock()
                {
                    locked_timer_handler.add_timer(
                        timer_id,
                        delay_duration,
                        false, // one-shot
                        move || {
                            if let Some(sending_handler) =
                                SendingHandler::get_instance_by_participant_guid(participant_guid)
                            {
                                sending_handler.push_message_and_wake(
                                    MessageType::UserRequestedChanges(
                                        writer_entity_id,
                                        remote_reader_guid,
                                    ),
                                );
                            }
                        },
                    );
                }
            }
        }

        drop(reader_proxies);

        // May remove all-acked changes from a volatile keep-all writer's history
        debug!("[history-strict] trigger=acknack");
        stateful_writer.process_acked_changes();
        debug!("[history-strict] after acknack rtps_len={}", stateful_writer.rtps_cache_len());

        stateful_writer.stop_heartbeat_if_acked_by_all()?;

        Ok(())
    }

    fn handle_preemptive_acknack_message(
        &mut self,
        rtps_header: &Header,
        acknack: &AckNack,
    ) -> RtpsResult<()> {
        let remote_reader_guid = Guid::new(rtps_header.guid_prefix(), acknack.reader_id);

        let writer = self.find_stateful_writer(acknack.writer_id)?;
        let stateful_writer = writer.as_any().downcast_ref::<StatefulWriter>().unwrap();

        // LOCK ORDER: acquires `writer_cache` first, then `reader_proxies` (via matched_reader_lookup).
        let writer_cache_lock = stateful_writer.writer_cache();
        let history_cache = writer_cache_lock.lock().map_err(|e| {
            RtpsError::new(
                RtpsErrorCode::LockError,
                format!("Failed to acquire writer cache lock for heartbeat: {:?}", e),
            )
        })?;

        let mut reader_proxy =
            stateful_writer.matched_reader_lookup(remote_reader_guid).ok_or_else(|| {
                RtpsError::new(RtpsErrorCode::MatchedEntityNotFound, "ReaderProxy not found")
            })?;

        self.send_heartbeat_to_a_reader_proxy_inner(
            stateful_writer,
            &mut reader_proxy,
            true,
            &history_cache,
        )
    }

    fn handle_datafrag_message(
        &mut self,
        rtps_header: &Header,
        data_frag: &DataFrag,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<()> {
        let remote_writer_guid = Guid::new(rtps_header.guid_prefix(), data_frag.writer_id);

        // `reader_id` addresses the datagram, not the sample: UNKNOWN is one burst that reached
        // every matched reader, a directed repair only the reader it names.
        let matched_readers = self.get_matched_readers(remote_writer_guid, data_frag.reader_id)?;

        if matched_readers.is_empty() {
            debug!(
                "[DATA] No matched readers found for remote writer: {}, skipping data handling.",
                remote_writer_guid
            );
            return Ok(());
        }

        self.store_fragments_for_readers(
            &matched_readers,
            remote_writer_guid,
            data_frag,
            message_receiver,
        )
    }

    fn handle_nackfrag_message(
        &mut self,
        rtps_header: &Header,
        nack_frag: &NackFrag,
    ) -> RtpsResult<()> {
        // Same reasoning as in `handle_acknack_message`: released before the early returns, and
        // before `handle_rtps_message` can drop the rest of this datagram's submessages on one
        // handler error.
        self.release_send_credit(rtps_header.guid_prefix());

        let remote_reader_guid = Guid::new(rtps_header.guid_prefix(), nack_frag.reader_id);
        let writer_id = nack_frag.writer_id;
        let writer_sn = nack_frag.writer_sn;
        let frag_state = &nack_frag.fragment_number_state;

        let writer = self.find_stateful_writer(writer_id)?;
        let stateful_writer = writer.as_any().downcast_ref::<StatefulWriter>().unwrap();

        // LOCK ORDER: acquires `writer_cache` first, then `reader_proxies`.
        let writer_cache = stateful_writer.writer_cache();
        let history_cache_guard = writer_cache.lock().map_err(|_| {
            RtpsError::new(RtpsErrorCode::LockError, "Failed to acquire history cache lock")
        })?;

        let reader_proxies = stateful_writer.reader_proxies();
        let mut reader_proxies_guard = reader_proxies.lock().map_err(|_| {
            RtpsError::new(RtpsErrorCode::LockError, "Failed to acquire reader_proxies lock")
        })?;

        let reader_proxy = reader_proxies_guard
            .iter_mut()
            .find(|proxy| proxy.remote_reader_guid() == remote_reader_guid)
            .ok_or_else(|| {
                RtpsError::new(RtpsErrorCode::InvalidEntityKind, "Reader proxy not found")
            })?;

        // Check for duplicate NACK_FRAG. NACK_FRAG has no preemptive form.
        let now = Instant::now();
        if !should_accept_count(
            "[UserLogic] [NackFrag]",
            nack_frag.count,
            reader_proxy.last_nackfrag_count(),
            reader_proxy.last_nackfrag_at(),
            false,
            now,
        ) {
            return Ok(());
        }
        reader_proxy.set_last_nackfrag_count(nack_frag.count);
        reader_proxy.set_last_nackfrag_at(now);

        let change = history_cache_guard.get_change(writer_sn).ok_or_else(|| {
            warn!("NACK_FRAG requested missing change SN={}", writer_sn);
            RtpsError::new(RtpsErrorCode::InvalidSubmessageBody, "Change not found")
        })?;

        if !change.is_fragmented() {
            return Ok(()); // No processing needed for non-fragment case
        }

        reader_proxy.requested_fragments_add(
            writer_sn,
            frag_state.bitmap_base(),
            frag_state.num_bits(),
            frag_state.extract_numbers(),
        );

        let participant = self.get_upgraded_participant()?;

        // Zero by default: the repair this answers is bounded by the peer's receive window, and
        // one heartbeat per window means one request per round, so there is nothing to merge.
        let nack_response_delay = stateful_writer.nack_response_delay();
        let delay_duration = nack_response_delay.to_std_duration();

        if delay_duration.is_zero() {
            // No delay - send immediately
            let handler = SendingHandler::get_instance(participant.clone(), None);
            handler.push_message_and_wake(MessageType::UserRequestedFragments(
                writer_id,
                remote_reader_guid,
            ));
        } else {
            // Schedule delayed response via timer
            let participant_guid = participant.guid();

            let timer_id =
                TimerId::NackFragResponse { writer_entity_id: writer_id, remote_reader_guid };

            if let Ok(locked_timer_handler) =
                TimerHandler::get_instance(participant.guid().prefix()).lock()
            {
                locked_timer_handler.add_timer(
                    timer_id,
                    delay_duration,
                    false, // one-shot
                    move || {
                        if let Some(sending_handler) =
                            SendingHandler::get_instance_by_participant_guid(participant_guid)
                        {
                            sending_handler.push_message_and_wake(
                                MessageType::UserRequestedFragments(writer_id, remote_reader_guid),
                            );
                        }
                    },
                );
            }
        }

        Ok(())
    }

    fn handle_gap_message(&mut self, rtps_header: &Header, gap: &Gap) -> RtpsResult<()> {
        let remote_writer_guid = Guid::new(rtps_header.guid_prefix(), gap.writer_id);
        let matched_readers = self.get_matched_readers(remote_writer_guid, gap.reader_id)?;

        self.apply_gap_to_readers(remote_writer_guid, gap, matched_readers)
    }
}

impl UserLogic {
    /// The readers matched with `remote_writer_guid` that listen on the group a multicast
    /// datagram arrived on. A group datagram usually names no reader, so the group is the
    /// only thing that tells its members from the other readers of the same writer.
    fn readers_on_arrival_group(
        &self,
        remote_writer_guid: Guid,
        reader_id: EntityId,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<Vec<ReaderCallbackLease>> {
        let arrival_group = message_receiver.arrival_multicast_group().ok_or_else(|| {
            RtpsError::new(
                RtpsErrorCode::InvalidDestinationGuid,
                "A multicast message carries no arrival group",
            )
        })?;

        // The lease travels with the reader through the filter: dropping it early
        // would reopen the reader to deletion mid-delivery.
        let candidates = self.get_matched_readers(remote_writer_guid, reader_id)?;

        Ok(readers_listening_on(candidates, arrival_group, |reader| reader.multicast_locators()))
    }
}

impl MulticastMessageProcessor for UserLogic {
    fn handle_multicast_data_message(
        &mut self,
        rtps_header: &Header,
        data: &Data,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<()> {
        let remote_writer_guid = Guid::new(rtps_header.guid_prefix(), data.writer_id);
        let readers =
            self.readers_on_arrival_group(remote_writer_guid, data.reader_id, message_receiver)?;

        // A group shared by several topics also brings samples no local reader wants, so the
        // payload is detached from the receive arena only when someone will retain it.
        if !readers.is_empty() {
            let detached_payload = bytes::Bytes::copy_from_slice(&data.serialized_data());

            for reader in readers {
                self.deliver_data_change_to_reader(
                    &reader,
                    remote_writer_guid,
                    data,
                    &detached_payload,
                    message_receiver,
                )?;
            }
        }

        // The writer proved itself alive by sending, whether or not this
        // participant has a reader in the group it sent to.
        if let Some(wlp) = self.get_upgraded_participant()?.wlp_logic() {
            wlp.mark_monitored_writer_alive(remote_writer_guid)?;
        }

        Ok(())
    }

    fn handle_multicast_datafrag_message(
        &mut self,
        rtps_header: &Header,
        data_frag: &DataFrag,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<()> {
        let remote_writer_guid = Guid::new(rtps_header.guid_prefix(), data_frag.writer_id);
        let readers = self.readers_on_arrival_group(
            remote_writer_guid,
            data_frag.reader_id,
            message_receiver,
        )?;
        if !readers.is_empty() {
            self.store_fragments_for_readers(
                &readers,
                remote_writer_guid,
                data_frag,
                message_receiver,
            )?;
        }

        // The writer proved itself alive by sending, whether or not this
        // participant has a reader in the group it sent to.
        if let Some(wlp) = self.get_upgraded_participant()?.wlp_logic() {
            wlp.mark_monitored_writer_alive(remote_writer_guid)?;
        }

        Ok(())
    }

    fn handle_multicast_heartbeat_message(
        &mut self,
        rtps_header: &Header,
        submessage_header: &SubmessageHeader,
        heartbeat: &Heartbeat,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<()> {
        let remote_writer_guid = Guid::new(rtps_header.guid_prefix(), heartbeat.writer_id);
        let readers = self.readers_on_arrival_group(
            remote_writer_guid,
            heartbeat.reader_id,
            message_receiver,
        )?;

        self.apply_heartbeat_to_readers(remote_writer_guid, submessage_header, heartbeat, readers)
    }

    fn handle_multicast_gap_message(
        &mut self,
        rtps_header: &Header,
        gap: &Gap,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<()> {
        let remote_writer_guid = Guid::new(rtps_header.guid_prefix(), gap.writer_id);
        let readers =
            self.readers_on_arrival_group(remote_writer_guid, gap.reader_id, message_receiver)?;

        self.apply_gap_to_readers(remote_writer_guid, gap, readers)
    }

    fn handle_multicast_heartbeat_frag_message(
        &mut self,
        rtps_header: &Header,
        heartbeat_frag: &HeartbeatFrag,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<()> {
        let remote_writer_guid = Guid::new(rtps_header.guid_prefix(), heartbeat_frag.writer_id);
        let readers = self.readers_on_arrival_group(
            remote_writer_guid,
            heartbeat_frag.reader_id,
            message_receiver,
        )?;

        self.apply_heartbeat_frag_to_readers(remote_writer_guid, heartbeat_frag, readers)
    }
}

/// Contiguous runs of sequence numbers in `(after, before)` whose change is directed at a reader
/// other than `reader`.
fn directed_elsewhere_runs(
    history_cache: &WriterHistoryCache,
    reader: Guid,
    after: SequenceNumber,
    before: SequenceNumber,
) -> Vec<(SequenceNumber, SequenceNumber)> {
    let mut runs: Vec<(SequenceNumber, SequenceNumber)> = Vec::new();
    let mut cursor = after;
    while let Some(change) = history_cache.next_change_after(cursor) {
        let sn = change.sequence_number();
        if sn >= before {
            break;
        }
        cursor = sn;
        if change.directed_to().is_none_or(|target| target == reader) {
            continue;
        }
        match runs.last_mut() {
            Some((_, end)) if end.to_i64() + 1 == sn.to_i64() => *end = sn,
            _ => runs.push((sn, sn)),
        }
    }
    runs
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rtps::common::sequence::SequenceNumberSet;
    use std::collections::BTreeSet;

    fn fpm(n: u32) -> NonZeroU32 {
        NonZeroU32::new(n).unwrap()
    }

    #[test]
    fn runs_split_on_every_gap_and_clamp_to_total() {
        let asked: BTreeSet<u32> = [1, 2, 3, 7, 8, 11, 99].into_iter().collect();
        assert_eq!(contiguous_fragment_runs(&asked, 20), vec![(1, 3), (7, 2), (11, 1)]);
    }

    #[test]
    fn an_empty_or_fully_out_of_range_request_yields_no_runs() {
        assert!(contiguous_fragment_runs(&BTreeSet::new(), 10).is_empty());
        assert!(contiguous_fragment_runs(&[0, 11].into_iter().collect(), 10).is_empty());
    }

    #[test]
    fn fragment_num_equal_to_total_is_included() {
        // The upper bound is inclusive: total itself is a valid, in-range fragment number.
        assert_eq!(contiguous_fragment_runs(&[10].into_iter().collect(), 10), vec![(10, 1)]);
    }

    #[test]
    fn a_number_one_past_total_never_extends_the_run_at_total() {
        // If the upper filter became `n <= total + 1`, 11 would wrongly extend the run at
        // 10 into (10, 2): an over-claimed count, not just a missing fragment.
        assert_eq!(contiguous_fragment_runs(&[10, 11].into_iter().collect(), 10), vec![(10, 1)]);
    }

    #[test]
    fn a_run_ending_exactly_at_total_is_its_own_trailing_run() {
        let asked: BTreeSet<u32> = [1, 2, 3, 5].into_iter().collect();
        assert_eq!(contiguous_fragment_runs(&asked, 5), vec![(1, 3), (5, 1)]);
    }

    #[test]
    fn two_consecutive_fragment_numbers_merge_into_one_run() {
        // Isolates the adjacency check: a set like {1, 3, 5} would not catch
        // `*start + *count == n` regressing to `... - 1 == n`, since none of those pairs
        // are actually adjacent, so packing would silently revert to one fragment each.
        assert_eq!(contiguous_fragment_runs(&[1, 2].into_iter().collect(), 10), vec![(1, 2)]);
    }

    #[test]
    fn a_total_of_zero_yields_no_runs_regardless_of_input() {
        assert!(contiguous_fragment_runs(&BTreeSet::new(), 0).is_empty());
        assert!(contiguous_fragment_runs(&[1, 2, 3].into_iter().collect(), 0).is_empty());
    }

    /// Properties that must hold for any `fragment_send_plan` output, not just the exact
    /// shape of one hand-picked example: every requested fragment is covered exactly once,
    /// no chunk exceeds the datagram budget, and exactly one chunk -- the last one in the
    /// plan -- ends on the highest fragment number across all runs.
    fn assert_plan_invariants(runs: &[(u32, u32)], frags_per_msg: NonZeroU32) {
        let plan = fragment_send_plan(runs, frags_per_msg);

        let expected: Vec<u32> = runs.iter().flat_map(|&(start, len)| start..start + len).collect();
        let mut covered: Vec<u32> = Vec::new();
        for &(start, count, _) in &plan {
            assert!(count >= 1, "a chunk must carry at least one fragment");
            assert!(count <= frags_per_msg.get(), "a chunk must never exceed the datagram budget");
            covered.extend(start..start + count);
        }
        assert_eq!(covered, expected, "chunks must reproduce the runs exactly, in order");

        let last_count = plan.iter().filter(|&&(_, _, is_last)| is_last).count();
        match expected.last() {
            None => assert_eq!(last_count, 0, "an empty plan carries no heartbeat"),
            Some(&highest) => {
                assert_eq!(last_count, 1, "exactly one submessage may carry the heartbeat");
                let &(start, count, is_last) = plan.last().unwrap();
                assert!(is_last, "the marked submessage must be the final entry in the plan");
                assert_eq!(
                    start + count - 1,
                    highest,
                    "the marked submessage must end on the highest fragment"
                );
            }
        }
    }

    #[test]
    fn a_run_shorter_than_one_chunk_is_a_single_submessage() {
        let runs = [(5, 3)];
        assert_eq!(fragment_send_plan(&runs, fpm(10)), vec![(5, 3, true)]);
        assert_plan_invariants(&runs, fpm(10));
    }

    #[test]
    fn a_run_that_is_an_exact_multiple_of_the_chunk_size_splits_evenly() {
        let runs = [(1, 10)];
        assert_eq!(fragment_send_plan(&runs, fpm(5)), vec![(1, 5, false), (6, 5, true)]);
        assert_plan_invariants(&runs, fpm(5));
    }

    #[test]
    fn a_run_one_longer_than_a_multiple_leaves_a_short_final_chunk() {
        let runs = [(1, 11)];
        assert_eq!(
            fragment_send_plan(&runs, fpm(5)),
            vec![(1, 5, false), (6, 5, false), (11, 1, true)]
        );
        assert_plan_invariants(&runs, fpm(5));
    }

    #[test]
    fn only_the_final_chunk_of_the_final_run_is_last_even_when_an_earlier_run_is_longer() {
        // The first run needs two chunks; the shorter, final run needs only one. Only that
        // final run's chunk may carry the heartbeat, never the longer first run's last chunk.
        let runs = [(1, 10), (20, 3)];
        assert_eq!(
            fragment_send_plan(&runs, fpm(5)),
            vec![(1, 5, false), (6, 5, false), (20, 3, true)]
        );
        assert_plan_invariants(&runs, fpm(5));
    }

    #[test]
    fn exactly_one_entry_is_last_and_it_ends_on_the_highest_requested_fragment() {
        let asked: BTreeSet<u32> = [1, 2, 3, 7, 8, 11].into_iter().collect();
        let runs = contiguous_fragment_runs(&asked, 20);
        let plan = fragment_send_plan(&runs, fpm(2));

        let last_entries: Vec<_> = plan.iter().filter(|&&(_, _, is_last)| is_last).collect();
        assert_eq!(last_entries.len(), 1, "exactly one submessage may carry the heartbeat");

        let &(fragment_num, count, _) = last_entries[0];
        assert_eq!(fragment_num + count - 1, 11, "must end on the highest requested fragment");
        assert_plan_invariants(&runs, fpm(2));
    }

    #[test]
    fn an_empty_run_list_yields_an_empty_plan() {
        assert!(fragment_send_plan(&[], fpm(10)).is_empty());
        assert_plan_invariants(&[], fpm(10));
    }

    #[test]
    fn the_production_shape_packs_781_fragments_into_17_submessages() {
        // 781 fragments at 48 per submessage (65000 / 1344): the real repair geometry.
        // Kills an inverted/dropped `min` (a chunk would exceed 48) and a dropped `-1` in
        // `is_last` (no entry would ever end exactly on fragment 781, since 769+13 = 782).
        let runs = [(1, 781)];
        let plan = fragment_send_plan(&runs, fpm(48));
        assert_eq!(plan.len(), 17);
        assert_eq!(plan[0], (1, 48, false));
        assert_eq!(plan[16], (769, 13, true));
        assert_plan_invariants(&runs, fpm(48));
    }

    #[test]
    fn a_chunk_can_land_exactly_on_the_final_fragment() {
        // A geometry where the final chunk's end coincides with total; 781/48 never
        // produces this shape.
        let runs = [(1, 5)];
        assert_eq!(
            fragment_send_plan(&runs, fpm(2)),
            vec![(1, 2, false), (3, 2, false), (5, 1, true)]
        );
        assert_plan_invariants(&runs, fpm(2));
    }

    #[test]
    fn only_the_short_final_fragment_requested_is_the_classic_repair_case() {
        let runs = [(781, 1)];
        assert_eq!(fragment_send_plan(&runs, fpm(48)), vec![(781, 1, true)]);
        assert_plan_invariants(&runs, fpm(48));
    }

    #[test]
    fn the_unpacked_shape_still_emits_exactly_one_heartbeat() {
        // frags_per_msg = 1 reproduces one-fragment-per-datagram; even then, exactly one
        // submessage in the burst must carry the heartbeat.
        let runs = [(1, 5)];
        assert_eq!(
            fragment_send_plan(&runs, fpm(1)),
            vec![(1, 1, false), (2, 1, false), (3, 1, false), (4, 1, false), (5, 1, true)]
        );
        assert_plan_invariants(&runs, fpm(1));
    }

    //-------------------------------------------------------------------------------------
    // Receive-buffer flow control: the window a writer may fill toward one participant.
    //-------------------------------------------------------------------------------------

    /// The deployment shape: 1344-byte fragments, ten per datagram.
    const WINDOW_TEST_FRAG_SIZE: usize = 1344;
    const WINDOW_TEST_FRAGS_PER_MSG: u32 = 10;
    /// `getsockopt(SO_RCVBUF)` on the deployment host, already doubled by the kernel.
    const WINDOW_TEST_ADVERTISED: usize = 425_984;

    #[test]
    fn the_window_resolves_to_two_thirds_of_the_peers_advertised_buffer() {
        assert_eq!(receive_window_bytes(Some(WINDOW_TEST_ADVERTISED), Some(1_000_000)), 283_989);
    }

    #[test]
    fn the_window_falls_back_to_our_own_socket_when_the_peer_does_not_advertise() {
        assert_eq!(receive_window_bytes(None, Some(WINDOW_TEST_ADVERTISED)), 283_989);
    }

    #[test]
    fn the_window_falls_back_to_the_floor_when_neither_side_reports_one() {
        assert_eq!(receive_window_bytes(None, None), 128 * 1024 * 2 / 3);
        assert_eq!(receive_window_bytes(None, None), 87_381);
    }

    #[test]
    fn a_huge_advertised_buffer_does_not_overflow_the_window() {
        assert_eq!(receive_window_bytes(Some(usize::MAX), None), usize::MAX / 3);
    }

    /// The window is charged in wire bytes, so `data_frag_datagram_bytes` has to agree with what
    /// the builder actually emits. Any drift in the message shape shows up here first.
    #[test]
    fn data_frag_datagram_bytes_match_the_builder() {
        let sample_size = 3 * WINDOW_TEST_FRAG_SIZE + 7; // a ragged final fragment
        let change = CacheChange::create_fragmented(
            ChangeKind::Alive,
            Guid::new([0xC0; 12], EntityId::new([1, 0, 0], EntityKind::USER_DEFINED_WRITER_NO_KEY)),
            InstanceHandle::NIL,
            SequenceNumber::new(0, 1),
            &vec![0xA5; sample_size],
            None,
            WINDOW_TEST_FRAG_SIZE,
            WINDOW_TEST_FRAG_SIZE,
        );

        let mut buffer = Vec::new();
        for (fragment_num, count) in [(1u32, 2u16), (4, 1)] {
            for with_heartbeat in [false, true] {
                let heartbeat = with_heartbeat.then(|| {
                    (1u32, SequenceNumber::new(0, 1), SequenceNumber::new(0, 1), false, false, None)
                });
                MessageCreator::create_data_frag_msg(
                    &change,
                    Guid::new([0xD0; 12], EntityId::UNKNOWN),
                    EntityId::UNKNOWN,
                    change.writer_guid().entity_id(),
                    fragment_num,
                    count,
                    WINDOW_TEST_FRAG_SIZE as u16,
                    sample_size as u32,
                    change.get_fragment_range_data(fragment_num, count).unwrap(),
                    heartbeat,
                    Utc::now(),
                    &mut buffer,
                )
                .unwrap();

                let payload = change.get_fragment_range_data(fragment_num, count).unwrap().len();
                assert_eq!(
                    data_frag_datagram_bytes(payload, with_heartbeat),
                    buffer.len() + UDP_IP_HEADER_BYTES,
                    "modelled size disagrees with the builder for {count} fragments at \
                     {fragment_num}, heartbeat={with_heartbeat}"
                );
            }
        }
    }

    /// The plan for a whole sample at the deployment shape, unbounded.
    fn whole_sample_plan(sample_size: usize) -> Vec<(u32, u32, bool)> {
        let total = sample_size.div_ceil(WINDOW_TEST_FRAG_SIZE) as u32;
        fragment_send_plan(&[(1, total)], fpm(WINDOW_TEST_FRAGS_PER_MSG))
    }

    #[test]
    fn the_window_stops_before_it_would_be_exceeded_and_never_splits_a_datagram() {
        let sample_size = 1024 * 1024;
        let plan = whole_sample_plan(sample_size);
        let window = receive_window_bytes(Some(WINDOW_TEST_ADVERTISED), None);

        let (bounded, charged) =
            bound_fragment_plan(&plan, WINDOW_TEST_FRAG_SIZE, sample_size, 1, window, true, true);

        assert!(bounded.len() < plan.len(), "a 1 MiB sample must not fit in one window");
        assert!(charged <= window, "charged {charged} bytes into a {window}-byte window");

        // Adding back the datagram that was refused must overshoot: the window stops as late as
        // it can, not early.
        let (refused_num, refused_count, _) = plan[bounded.len()];
        let refused_offset = (refused_num as usize - 1) * WINDOW_TEST_FRAG_SIZE;
        let refused_payload =
            (sample_size - refused_offset).min(refused_count as usize * WINDOW_TEST_FRAG_SIZE);
        assert!(
            charged + data_frag_datagram_bytes(refused_payload, false) > window,
            "one more datagram would still have fit, so the window stopped early"
        );

        // Never split: what survives is a prefix of the plan with the same fragment counts.
        for (kept, original) in bounded.iter().zip(plan.iter()) {
            assert_eq!((kept.0, kept.1), (original.0, original.1), "a datagram was resized");
        }
    }

    #[test]
    fn exactly_one_heartbeat_rides_the_last_datagram_of_every_window() {
        let sample_size = 1024 * 1024;
        let plan = whole_sample_plan(sample_size);
        let window = receive_window_bytes(Some(WINDOW_TEST_ADVERTISED), None);

        let mut sent = 0usize;
        let mut rounds = 0usize;
        while sent < plan.len() {
            let (bounded, charged) = bound_fragment_plan(
                &plan[sent..],
                WINDOW_TEST_FRAG_SIZE,
                sample_size,
                1,
                window,
                true,
                true,
            );
            assert!(!bounded.is_empty(), "a window that carries nothing cannot make progress");
            assert!(charged <= window, "round {rounds} charged {charged} into {window}");

            let heartbeats = bounded.iter().filter(|&&(_, _, is_last)| is_last).count();
            assert_eq!(heartbeats, 1, "round {rounds} carried {heartbeats} heartbeats, not one");
            assert!(
                bounded.last().unwrap().2,
                "round {rounds} put the heartbeat somewhere other than the last datagram"
            );

            sent += bounded.len();
            rounds += 1;
        }
        assert!(
            rounds > 1,
            "a 1 MiB sample at this window must take several rounds, took {rounds}"
        );
    }

    #[test]
    fn a_sample_shorter_than_the_window_goes_out_whole_with_one_heartbeat() {
        let sample_size = 20 * WINDOW_TEST_FRAG_SIZE;
        let plan = whole_sample_plan(sample_size);
        let (bounded, _) = bound_fragment_plan(
            &plan,
            WINDOW_TEST_FRAG_SIZE,
            sample_size,
            1,
            receive_window_bytes(Some(WINDOW_TEST_ADVERTISED), None),
            true,
            true,
        );
        assert_eq!(bounded.len(), plan.len(), "a small sample must not be truncated");
        assert_eq!(bounded.iter().filter(|&&(_, _, is_last)| is_last).count(), 1);
    }

    #[test]
    fn fanning_one_datagram_out_to_four_locators_costs_the_window_four_times() {
        let sample_size = 1024 * 1024;
        let plan = whole_sample_plan(sample_size);
        let window = receive_window_bytes(Some(WINDOW_TEST_ADVERTISED), None);

        let one =
            bound_fragment_plan(&plan, WINDOW_TEST_FRAG_SIZE, sample_size, 1, window, true, true);
        let four =
            bound_fragment_plan(&plan, WINDOW_TEST_FRAG_SIZE, sample_size, 4, window, true, true);

        assert_eq!(
            four.0.len(),
            one.0.len() / 4,
            "the peer's one socket sees every locator write, so four NICs quarter the window"
        );
        assert!(four.1 <= window);
    }

    #[test]
    fn a_spent_window_lets_one_datagram_through_only_when_nothing_has_gone_out_yet() {
        let sample_size = 1024 * 1024;
        let plan = whole_sample_plan(sample_size);

        let (forced, _) =
            bound_fragment_plan(&plan, WINDOW_TEST_FRAG_SIZE, sample_size, 1, 0, true, true);
        assert_eq!(forced.len(), 1, "a burst must always make progress on its first datagram");

        let (nothing, charged) =
            bound_fragment_plan(&plan, WINDOW_TEST_FRAG_SIZE, sample_size, 1, 0, false, true);
        assert!(nothing.is_empty(), "a window already spent must send nothing more");
        assert_eq!(charged, 0);
    }

    //-------------------------------------------------------------------------------------
    // The same window, measured on the datagrams the send path actually hands the transport.
    //-------------------------------------------------------------------------------------

    /// One datagram as the peer's socket would see it.
    #[derive(Clone, Debug)]
    struct SentDatagram {
        locator: Locator,
        /// RTPS bytes plus the UDP/IP headers the kernel charges alongside them.
        wire_bytes: usize,
        first_fragment: u32,
        fragment_count: u16,
        carries_heartbeat: bool,
        /// The riding HEARTBEAT's firstSN and lastSN, if any.
        heartbeat_first_sn: Option<i64>,
        heartbeat_last_sn: Option<i64>,
        /// readerId of every DATA submessage.
        data_reader_ids: Vec<[u8; 4]>,
        carries_gap: bool,
        /// `(gapStart, gapList.base - 1)` of every GAP; the bitmap is not read.
        gap_ranges: Vec<(i64, i64)>,
    }

    /// A transport that sends nowhere and records what it was asked to send.
    #[derive(Default)]
    struct DatagramRecorder {
        sent: Mutex<Vec<SentDatagram>>,
    }

    impl DatagramRecorder {
        fn take(&self) -> Vec<SentDatagram> {
            std::mem::take(&mut self.sent.lock().unwrap())
        }

        /// Walks the submessages of one datagram, reading the DATA_FRAG range out of the first
        /// one and noting whether a HEARTBEAT rides along.
        fn record(&self, data: &[u8], locator: Locator) {
            let mut offset = 20; // RTPS header
            let mut datagram = SentDatagram {
                locator,
                wire_bytes: data.len() + UDP_IP_HEADER_BYTES,
                first_fragment: 0,
                fragment_count: 0,
                carries_heartbeat: false,
                heartbeat_first_sn: None,
                heartbeat_last_sn: None,
                data_reader_ids: Vec::new(),
                carries_gap: false,
                gap_ranges: Vec::new(),
            };
            while offset + 4 <= data.len() {
                let id = data[offset];
                let body_len = u16::from_le_bytes([data[offset + 2], data[offset + 3]]) as usize;
                let body = offset + 4;
                if id == SubmessageId::HEARTBEAT.as_u8() {
                    datagram.carries_heartbeat = true;
                    if body + 24 <= data.len() {
                        let sn_at = |at: usize| {
                            let high = i32::from_le_bytes(data[at..at + 4].try_into().unwrap());
                            let low = u32::from_le_bytes(data[at + 4..at + 8].try_into().unwrap());
                            SequenceNumber::new(high, low).to_i64()
                        };
                        datagram.heartbeat_first_sn = Some(sn_at(body + 8));
                        datagram.heartbeat_last_sn = Some(sn_at(body + 16));
                    }
                } else if id == SubmessageId::DATA.as_u8() && body + 8 <= data.len() {
                    datagram.data_reader_ids.push(data[body + 4..body + 8].try_into().unwrap());
                } else if id == SubmessageId::GAP.as_u8() {
                    datagram.carries_gap = true;
                    if body + 24 <= data.len() {
                        let sn_at = |at: usize| {
                            let high = i32::from_le_bytes(data[at..at + 4].try_into().unwrap());
                            let low = u32::from_le_bytes(data[at + 4..at + 8].try_into().unwrap());
                            SequenceNumber::new(high, low).to_i64()
                        };
                        datagram.gap_ranges.push((sn_at(body + 8), sn_at(body + 16) - 1));
                    }
                } else if id == SubmessageId::DATA_FRAG.as_u8() && body + 26 <= data.len() {
                    datagram.first_fragment =
                        u32::from_le_bytes(data[body + 20..body + 24].try_into().unwrap());
                    datagram.fragment_count =
                        u16::from_le_bytes([data[body + 24], data[body + 25]]);
                }
                if body_len == 0 {
                    break; // the last submessage runs to the end of the datagram
                }
                offset = body + body_len;
            }
            self.sent.lock().unwrap().push(datagram);
        }
    }

    impl TransportPlugin for DatagramRecorder {
        fn advertised_default_multicast_locators(&self, _groups: Vec<Ipv4Addr>) -> Vec<Locator> {
            Vec::new()
        }
        fn ensure_user_multicast_listener(&self, _group: Ipv4Addr) -> std::io::Result<()> {
            Ok(())
        }
        fn send(&self, data: &[u8], target: &SendTarget) -> std::io::Result<()> {
            if let SendTarget::UserData(locator) = target {
                self.record(data, (*locator).clone());
            }
            Ok(())
        }
        fn can_handle(&self, _locator: &Locator) -> bool {
            true
        }
        fn can_reach_group(&self, _group: &Locator, _reader_unicast: &[Locator]) -> bool {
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

    /// A writer matched to `reader_count` readers behind one remote participant, each reachable
    /// on `locator_count` locators, with that participant advertising `advertised` bytes of
    /// receive buffer (`None` = it did not advertise).
    #[allow(clippy::type_complexity)]
    fn windowed_writer(
        reader_count: usize,
        locator_count: usize,
        advertised: Option<usize>,
    ) -> (Arc<Participant>, UserLogic, Arc<DatagramRecorder>, Arc<StatefulWriter>, GuidPrefix) {
        // Every caller is about what the window does, and the window is off unless asked for.
        crate::common::env::set_enable_send_window(true);

        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let recorder = Arc::new(DatagramRecorder::default());
        let transport: Arc<dyn TransportPlugin> = recorder.clone();
        let user_logic = UserLogic::new(participant.clone(), transport);
        participant.set_user_logic(Arc::new(Some(user_logic.clone())));

        let remote_prefix: GuidPrefix = [0xD0; 12];
        let mut proxy_data = SPDPDiscoveredParticipantData::new(
            0,
            remote_prefix,
            crate::rtps::builtin::data::builtin_endpoint_set::BuiltinEndpointSet::new(),
        );
        proxy_data.set_receive_buffer_size(advertised);
        participant.add_remote_participant_proxy_data(proxy_data);

        let writer_entity_id =
            EntityId::new([0x10, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY);
        // Spelled out rather than `PublicationBuiltinTopicData::default()`, which reads the
        // piggyback-heartbeat env var a sibling test sets while these run.
        let writer_qos = crate::publication::qos::DataWriterQos {
            writer_reliability_extension:
                crate::infrastructure::qos_policy::WriterReliabilityExtensionQosPolicy::DEFAULT,
            ..Default::default()
        };
        let topic_data = PublicationBuiltinTopicData::new(
            &writer_qos,
            &crate::publication::qos::PublisherQos::default(),
            &crate::topic::qos::TopicQos::default(),
        );
        // `Weak::new()` for the cache: `add_change` would otherwise pump the send path itself,
        // and these tests drive it explicitly one round at a time.
        let writer = Arc::new(StatefulWriter::new(
            Guid::new(participant.guid().prefix(), writer_entity_id),
            Vec::new(),
            Vec::new(),
            ReliabilityQosPolicyKind::Reliable,
            TopicKind::NoKey,
            writer_entity_id,
            -1,
            None,
            topic_data,
            Weak::new(),
        ));

        let locators: Vec<Locator> = (0..locator_count)
            .map(|i| Locator::from_ip(Ipv4Addr::new(127, 0, 0, (i + 1) as u8), 7411))
            .collect();
        for r in 0..reader_count {
            let reader_entity_id =
                EntityId::new([0x20 + r as u8, 0x00, 0x00], EntityKind::USER_DEFINED_READER_NO_KEY);
            writer.matched_reader_add(ReaderProxy::new(
                Guid::new(remote_prefix, reader_entity_id),
                EntityId::UNKNOWN,
                locators.clone(),
                Vec::new(),
                SequenceNumber::new(0, 0),
                SequenceNumber::new(0, 0),
                false,
                true,
                SubscriptionBuiltinTopicData::builtin_reliable(),
                SequenceNumber::new(0, 0),
            ));
        }

        participant.add_writer("window_test_topic", writer.clone()).unwrap();
        (participant, user_logic, recorder, writer, remote_prefix)
    }

    /// Puts one fragmented sample of `sample_size` bytes into `writer`'s cache and returns its
    /// sequence number and total fragment count.
    fn stage_fragmented_sample(
        writer: &Arc<StatefulWriter>,
        sample_size: usize,
    ) -> (SequenceNumber, u32) {
        let sn = SequenceNumber::new(0, 1);
        let change = Arc::new(CacheChange::create_fragmented(
            ChangeKind::Alive,
            writer.guid(),
            InstanceHandle::NIL,
            sn,
            &vec![0xA5; sample_size],
            None,
            WINDOW_TEST_FRAGS_PER_MSG as usize * WINDOW_TEST_FRAG_SIZE,
            WINDOW_TEST_FRAG_SIZE,
        ));
        let total = change.total_fragments();
        writer.writer_cache().lock().unwrap().add_change(change, writer.as_ref()).unwrap();
        (sn, total)
    }

    /// Drives one first transmission and returns what reached the transport.
    fn first_transmission(
        user_logic: &UserLogic,
        writer: &Arc<StatefulWriter>,
        recorder: &DatagramRecorder,
    ) -> Vec<SentDatagram> {
        let cache_lock = writer.writer_cache();
        let cache = cache_lock.lock().unwrap();
        user_logic.send_unsent_changes(writer.as_ref(), &cache).unwrap();
        drop(cache);
        recorder.take()
    }

    fn assert_one_window(round: &[SentDatagram], window: usize, label: &str) {
        let charged: usize = round.iter().map(|d| d.wire_bytes).sum();
        assert!(!round.is_empty(), "{label}: nothing was sent, so the burst cannot progress");
        assert!(charged <= window, "{label}: charged {charged} bytes into a {window}-byte window");

        let heartbeats = round.iter().filter(|d| d.carries_heartbeat).count();
        assert_eq!(heartbeats, 1, "{label}: {heartbeats} heartbeats in one window, expected one");
        assert!(
            round.last().unwrap().carries_heartbeat,
            "{label}: the heartbeat did not ride the last datagram of the window"
        );
    }

    /// A datagram is never split, so the fragments one locator receives in a round tile a
    /// contiguous span: each datagram picks up exactly where the previous one stopped.
    ///
    /// Stated this way rather than as a cap on `fragment_count`, because how many fragments ride
    /// in one DATA_FRAG comes from `INT2DDS_MAX_MESSAGE_SIZE`, which other tests in this binary
    /// set and unset around themselves.
    fn assert_datagrams_tile(round: &[SentDatagram], label: &str) {
        let mut next_expected: HashMap<Locator, u32> = HashMap::new();
        for datagram in round {
            assert!(datagram.fragment_count >= 1, "{label}: an empty DATA_FRAG went out");
            let expected = next_expected.entry(datagram.locator.clone()).or_insert(1);
            assert_eq!(
                datagram.first_fragment, *expected,
                "{label}: a datagram started at {} where {expected} was owed, so the burst \
                 overlapped or left a hole",
                datagram.first_fragment
            );
            *expected += datagram.fragment_count as u32;
        }
    }

    /// Puts a change directed at `target` into the cache as sequence number `n`.
    fn stage_directed_change(writer: &Arc<StatefulWriter>, target: Guid, n: u32) -> SequenceNumber {
        let sn = SequenceNumber::new(0, n);
        let mut change = CacheChange::new(
            ChangeKind::Alive,
            writer.guid(),
            InstanceHandle::NIL,
            sn,
            vec![0x5A; 64],
            None,
        );
        change.set_directed_to(Some(target));
        writer
            .writer_cache()
            .lock()
            .unwrap()
            .add_change(Arc::new(change), writer.as_ref())
            .unwrap();
        sn
    }

    fn reader_guid_at(prefix: GuidPrefix, r: u8) -> Guid {
        Guid::new(
            prefix,
            EntityId::new([0x20 + r, 0x00, 0x00], EntityKind::USER_DEFINED_READER_NO_KEY),
        )
    }

    /// Matches a reader behind its own participant and locator, so what reaches it is told
    /// apart by locator.
    fn add_remote_reader(writer: &Arc<StatefulWriter>, i: u8) -> (Guid, Locator) {
        let guid = Guid::new([0xD0 + i; 12], EntityId::TYPE_LOOKUP_REPLY_READER);
        let locator = Locator::from_ip(Ipv4Addr::new(127, 0, 1, i), 7411);
        writer.matched_reader_add(ReaderProxy::new(
            guid,
            EntityId::UNKNOWN,
            vec![locator.clone()],
            Vec::new(),
            SequenceNumber::new(0, 0),
            SequenceNumber::new(0, 0),
            false,
            true,
            SubscriptionBuiltinTopicData::builtin_reliable(),
            SequenceNumber::new(0, 0),
        ));
        (guid, locator)
    }

    #[test]
    fn a_directed_change_reaches_only_its_target_reader() {
        let (_participant, user_logic, recorder, writer, _) = windowed_writer(1, 1, None);
        let (target, target_locator) = add_remote_reader(&writer, 1);
        add_remote_reader(&writer, 2);
        stage_directed_change(&writer, target, 1);

        let round = first_transmission(&user_logic, &writer, &recorder);
        let reached: Vec<Locator> = round
            .iter()
            .filter(|d| !d.data_reader_ids.is_empty())
            .map(|d| d.locator.clone())
            .collect();
        assert_eq!(reached, vec![target_locator], "the DATA did not go to its target alone");
    }

    /// The target's ledger must account for the sequence numbers skipped for other readers, or
    /// it NACKs them on every heartbeat until a round of GAPs settles it.
    #[test]
    fn a_target_is_told_which_changes_went_to_other_readers() {
        let (_participant, user_logic, recorder, writer, _) = windowed_writer(1, 1, None);
        let (first, _) = add_remote_reader(&writer, 1);
        let (second, second_locator) = add_remote_reader(&writer, 2);
        stage_directed_change(&writer, first, 1);
        first_transmission(&user_logic, &writer, &recorder);
        stage_directed_change(&writer, second, 2);

        let round = first_transmission(&user_logic, &writer, &recorder);
        let to_second: Vec<&SentDatagram> =
            round.iter().filter(|d| d.locator == second_locator).collect();
        assert!(
            to_second.iter().any(|d| !d.data_reader_ids.is_empty()),
            "the second change did not reach its target"
        );
        let gaps: Vec<(i64, i64)> = to_second.iter().flat_map(|d| d.gap_ranges.clone()).collect();
        assert_eq!(
            gaps,
            vec![(1, 1)],
            "the target was not told that only sequence number 1 is not for it"
        );
    }

    /// A reader matched after changes for other readers were written is never sent them, yet
    /// its first heartbeat still covers them; it must be told they are not for it.
    #[test]
    fn a_target_matched_late_is_told_about_earlier_changes_for_other_readers() {
        let (_participant, user_logic, recorder, writer, _) = windowed_writer(1, 1, None);
        let (first, _) = add_remote_reader(&writer, 1);
        stage_directed_change(&writer, first, 1);
        first_transmission(&user_logic, &writer, &recorder);

        // Matched as discovery matches a builtin reader: counted as sent up to the last change.
        let late = Guid::new([0xE0; 12], EntityId::TYPE_LOOKUP_REPLY_READER);
        let late_locator = Locator::from_ip(Ipv4Addr::new(127, 0, 2, 1), 7411);
        writer.matched_reader_add(ReaderProxy::new(
            late,
            EntityId::UNKNOWN,
            vec![late_locator.clone()],
            Vec::new(),
            SequenceNumber::new(0, 1),
            SequenceNumber::new(0, 0),
            false,
            true,
            SubscriptionBuiltinTopicData::builtin_reliable(),
            SequenceNumber::new(0, 0),
        ));
        stage_directed_change(&writer, late, 2);

        let round = first_transmission(&user_logic, &writer, &recorder);
        let to_late: Vec<&SentDatagram> =
            round.iter().filter(|d| d.locator == late_locator).collect();
        assert!(to_late.iter().any(|d| !d.data_reader_ids.is_empty()), "its change did not arrive");
        let gaps: Vec<(i64, i64)> = to_late.iter().flat_map(|d| d.gap_ranges.clone()).collect();
        assert_eq!(
            gaps,
            vec![(1, 1)],
            "the late reader was not told that only sequence number 1 is not for it"
        );
    }

    #[test]
    fn skipped_readers_count_a_directed_change_as_acknowledged() {
        let (_participant, user_logic, recorder, writer, prefix) = windowed_writer(2, 1, None);
        let target = reader_guid_at(prefix, 0);
        let sn = stage_directed_change(&writer, target, 1);
        first_transmission(&user_logic, &writer, &recorder);

        let proxies = writer.reader_proxies();
        let proxies = proxies.lock().unwrap();
        for proxy in proxies.iter() {
            let acked = proxy.max_acked_sn() >= sn;
            assert_eq!(
                acked,
                proxy.remote_reader_guid() != target,
                "{}: a skipped reader must not be heartbeated for it, the target must ack it",
                proxy.remote_reader_guid()
            );
        }
    }

    #[test]
    fn a_first_transmission_is_bounded_by_the_peers_advertised_buffer() {
        let (_participant, user_logic, recorder, writer, _) =
            windowed_writer(1, 1, Some(WINDOW_TEST_ADVERTISED));
        let (_sn, total) = stage_fragmented_sample(&writer, 1024 * 1024);

        let round = first_transmission(&user_logic, &writer, &recorder);
        let window = receive_window_bytes(Some(WINDOW_TEST_ADVERTISED), None);
        assert_one_window(&round, window, "first transmission");

        let sent_fragments: u32 = round.iter().map(|d| d.fragment_count as u32).sum();
        assert!(
            sent_fragments < total,
            "the whole {total}-fragment sample went out in one go, so nothing bounded it"
        );
        assert_datagrams_tile(&round, "first transmission");
    }

    #[test]
    fn four_locators_of_one_participant_each_charge_that_participants_window() {
        let (_participant, user_logic, recorder, writer, _) =
            windowed_writer(1, 4, Some(WINDOW_TEST_ADVERTISED));
        stage_fragmented_sample(&writer, 1024 * 1024);
        let round = first_transmission(&user_logic, &writer, &recorder);

        let window = receive_window_bytes(Some(WINDOW_TEST_ADVERTISED), None);
        let charged: usize = round.iter().map(|d| d.wire_bytes).sum();
        assert!(charged <= window, "four locators charged {charged} into a {window}-byte window");

        // Every locator gets the identical burst, so the window buys a quarter of the fragments
        // it would at one locator -- which is right, because the peer's one socket is written to
        // four times per datagram.
        let mut per_locator: HashMap<Locator, Vec<u32>> = HashMap::new();
        for datagram in &round {
            per_locator.entry(datagram.locator.clone()).or_default().push(datagram.first_fragment);
        }
        assert_eq!(per_locator.len(), 4, "each locator must be written to separately");
        let bursts: Vec<Vec<u32>> = per_locator.into_values().collect();
        for burst in &bursts {
            assert_eq!(burst, &bursts[0], "the four locators received different bursts");
        }

        // Four identical bursts inside one window means each burst is a quarter of it.
        let per_datagram = round[0].wire_bytes;
        assert!(
            bursts[0].len() * 4 * per_datagram <= window,
            "one burst of {} datagrams went four times into a {window}-byte window, so the \
             locator writes were not each charged",
            bursts[0].len()
        );
        assert_datagrams_tile(&round, "four locators");
    }

    #[test]
    fn two_readers_behind_one_participant_share_one_window() {
        let (_participant, user_logic, recorder, writer, remote_prefix) =
            windowed_writer(1, 1, Some(WINDOW_TEST_ADVERTISED));

        // A second reader on the same participant but a different locator, so the batcher cannot
        // fold the two into one datagram and each gets its own burst. Counting per reader would
        // let the two bursts total two windows into the one socket they share.
        writer.matched_reader_add(ReaderProxy::new(
            Guid::new(
                remote_prefix,
                EntityId::new([0x30, 0, 0], EntityKind::USER_DEFINED_READER_NO_KEY),
            ),
            EntityId::UNKNOWN,
            vec![Locator::from_ip(Ipv4Addr::new(127, 0, 0, 9), 7411)],
            Vec::new(),
            SequenceNumber::new(0, 0),
            SequenceNumber::new(0, 0),
            false,
            true,
            SubscriptionBuiltinTopicData::builtin_reliable(),
            SequenceNumber::new(0, 0),
        ));
        // Sized in bytes, at about three fifths of a window, so one burst fits comfortably and
        // two do not however many fragments the ambient datagram budget packs into one
        // DATA_FRAG. The second reader has to come up short, which per-reader accounting
        // would hide.
        stage_fragmented_sample(&writer, 170_000);

        let round = first_transmission(&user_logic, &writer, &recorder);
        let window = receive_window_bytes(Some(WINDOW_TEST_ADVERTISED), None);

        let mut per_locator: HashMap<Locator, usize> = HashMap::new();
        for datagram in &round {
            *per_locator.entry(datagram.locator.clone()).or_default() += 1;
        }
        assert_eq!(per_locator.len(), 2, "the two readers must have taken separate bursts");

        let charged: usize = round.iter().map(|d| d.wire_bytes).sum();
        assert!(
            charged <= window,
            "two readers behind one participant charged {charged} bytes into their shared \
             {window}-byte window"
        );
        // The second reader draws on what the first left, so its burst is the shorter one.
        let mut counts: Vec<usize> = per_locator.into_values().collect();
        counts.sort_unstable();
        assert!(counts[0] < counts[1], "both readers got a full window instead of sharing one");
    }

    #[test]
    fn a_multi_window_sample_completes_one_bounded_round_at_a_time() {
        let (_participant, user_logic, recorder, writer, remote_prefix) =
            windowed_writer(1, 1, Some(WINDOW_TEST_ADVERTISED));
        let sample_size = 1024 * 1024;
        let (sn, total) = stage_fragmented_sample(&writer, sample_size);
        let window = receive_window_bytes(Some(WINDOW_TEST_ADVERTISED), None);

        let mut delivered: BTreeSet<u32> = BTreeSet::new();
        let record = |round: &[SentDatagram], delivered: &mut BTreeSet<u32>, label: &str| {
            assert_one_window(round, window, label);
            for datagram in round {
                delivered.extend(
                    datagram.first_fragment
                        ..datagram.first_fragment + datagram.fragment_count as u32,
                );
            }
        };

        record(&first_transmission(&user_logic, &writer, &recorder), &mut delivered, "round 0");

        // Each further round is the reader asking, off the window's heartbeat, for everything it
        // is still missing -- which for a windowed send is the whole untransmitted tail.
        let reader_guid = {
            let proxies = writer.reader_proxies();
            let guard = proxies.lock().unwrap();
            guard[0].remote_reader_guid()
        };
        let mut rounds = 1;
        while delivered.len() < total as usize {
            assert!(rounds < 20, "a 1 MiB sample should not need {rounds} rounds");
            let missing: Vec<u32> = (1..=total).filter(|n| !delivered.contains(n)).collect();
            {
                let proxies = writer.reader_proxies();
                let mut guard = proxies.lock().unwrap();
                guard[0].requested_fragments_add(sn, 1, total, missing);
            }
            user_logic.send_requested_fragments(writer.guid().entity_id(), reader_guid).unwrap();
            record(&recorder.take(), &mut delivered, &format!("round {rounds}"));
            rounds += 1;
        }

        assert!(rounds > 1, "the sample fit in one round, so no window was in force");
        assert_eq!(delivered.len(), total as usize, "some fragments were never sent");
        assert_eq!(*delivered.first().unwrap(), 1);
        assert_eq!(*delivered.last().unwrap(), total);
        assert_eq!(remote_prefix, [0xD0; 12]);
    }

    /// Stamping firstSN with the repaired sample made the reader give up older ones under repair.
    #[test]
    fn a_repair_heartbeat_advertises_the_oldest_sample_the_writer_holds() {
        let (_participant, user_logic, recorder, writer, _) =
            windowed_writer(1, 1, Some(WINDOW_TEST_ADVERTISED));
        for n in 1..=3 {
            let change = Arc::new(CacheChange::create_fragmented(
                ChangeKind::Alive,
                writer.guid(),
                InstanceHandle::NIL,
                SequenceNumber::from_i64(n),
                // Past one message, so the change is actually fragmented.
                &vec![0xA5; 20 * WINDOW_TEST_FRAG_SIZE],
                None,
                WINDOW_TEST_FRAGS_PER_MSG as usize * WINDOW_TEST_FRAG_SIZE,
                WINDOW_TEST_FRAG_SIZE,
            ));
            writer.writer_cache().lock().unwrap().add_change(change, writer.as_ref()).unwrap();
        }
        let reader_guid = {
            let proxies = writer.reader_proxies();
            let mut guard = proxies.lock().unwrap();
            guard[0].requested_fragments_add(SequenceNumber::from_i64(2), 1, 20, vec![2]);
            guard[0].remote_reader_guid()
        };

        user_logic.send_requested_fragments(writer.guid().entity_id(), reader_guid).unwrap();

        let advertised: Vec<(i64, i64)> = recorder
            .take()
            .iter()
            .filter_map(|d| Some((d.heartbeat_first_sn?, d.heartbeat_last_sn?)))
            .collect();
        assert_eq!(advertised, vec![(1, 3)]);
    }

    /// The ACKNACK resend path carries the same heartbeat, so it needs the same firstSN.
    #[test]
    fn an_acknack_resend_heartbeat_advertises_the_oldest_sample_the_writer_holds() {
        let (_participant, user_logic, recorder, writer, _) =
            windowed_writer(1, 1, Some(WINDOW_TEST_ADVERTISED));
        for n in 1..=3 {
            let change = Arc::new(CacheChange::create_fragmented(
                ChangeKind::Alive,
                writer.guid(),
                InstanceHandle::NIL,
                SequenceNumber::from_i64(n),
                // Past one message, so the change is actually fragmented.
                &vec![0xA5; 20 * WINDOW_TEST_FRAG_SIZE],
                None,
                WINDOW_TEST_FRAGS_PER_MSG as usize * WINDOW_TEST_FRAG_SIZE,
                WINDOW_TEST_FRAG_SIZE,
            ));
            writer.writer_cache().lock().unwrap().add_change(change, writer.as_ref()).unwrap();
        }
        let reader_guid = {
            let proxies = writer.reader_proxies();
            let mut guard = proxies.lock().unwrap();
            guard[0].requested_changes_set(vec![SequenceNumber::from_i64(2)]);
            guard[0].remote_reader_guid()
        };

        user_logic.send_requested_changes(writer.guid().entity_id(), reader_guid).unwrap();

        let advertised: Vec<(i64, i64)> = recorder
            .take()
            .iter()
            .filter_map(|d| Some((d.heartbeat_first_sn?, d.heartbeat_last_sn?)))
            .collect();
        assert_eq!(advertised, vec![(1, 3)]);
    }

    #[test]
    fn a_peer_that_does_not_advertise_falls_back_without_stalling() {
        let (_participant, user_logic, recorder, writer, _) = windowed_writer(1, 1, None);
        stage_fragmented_sample(&writer, 1024 * 1024);

        let round = first_transmission(&user_logic, &writer, &recorder);
        // No peer value and a transport that reports none either: the floor applies.
        assert_one_window(&round, receive_window_bytes(None, None), "non-advertising peer");
    }

    // Fragment reassembly: drives `handle_datafrag_message` directly against two readers on
    // one participant, so the defects below are deterministic instead of loss-dependent.

    use crate::common::builtin::topic::publication_builtin_topic_data::PublicationBuiltinTopicData;
    use crate::common::builtin::topic::subscription_builtin_topic_data::SubscriptionBuiltinTopicData;
    use crate::infrastructure::qos_policy::ReliabilityQosPolicyKind;
    use crate::rtps::builtin::data::spdp_discovered_participant_data::SPDPDiscoveredParticipantData;
    use crate::rtps::common::entity_kind::EntityKind;
    use crate::rtps::common::types::{SubmessagePayload, TopicKind};
    use crate::rtps::messages::submessage_id::SubmessageId;
    use crate::rtps::messages::submessages::info::InfoTimestamp;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    struct NullTransport;

    impl TransportPlugin for NullTransport {
        fn advertised_default_multicast_locators(&self, _groups: Vec<Ipv4Addr>) -> Vec<Locator> {
            Vec::new()
        }
        fn ensure_user_multicast_listener(&self, _group: Ipv4Addr) -> std::io::Result<()> {
            Ok(())
        }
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
    }

    const FRAG_TEST_FRAGMENT_SIZE: u16 = 4;
    const FRAG_TEST_SAMPLE_SIZE: u32 = 16; // 4 fragments of FRAG_TEST_FRAGMENT_SIZE bytes

    /// Two `StatefulReader`s on one participant, both matched to one synthetic remote writer,
    /// with `expected_sn` primed so the sample under test delivers immediately instead of
    /// buffering forever. Builtin-kind entity ids sidestep needing a DCPS-connected DataReader
    /// cache: fragment fan-out lives entirely at the RTPS layer and does not care which kind
    /// of reader it is.
    fn two_readers_matched_to_one_fragmented_writer(
    ) -> (Arc<Participant>, UserLogic, Arc<StatefulReader>, Arc<StatefulReader>, Guid, SequenceNumber)
    {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let transport: Arc<dyn TransportPlugin> = Arc::new(NullTransport);
        let user_logic = UserLogic::new(participant.clone(), transport);
        // Wire it back onto the participant, as production startup does, so teardown paths
        // that look it up via `user_logic_if_set` can reach the same `fragment_buffers`.
        participant.set_user_logic(Arc::new(Some(user_logic.clone())));

        let writer_guid = Guid::new(
            [0xC0; 12],
            EntityId::new([0x01, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY),
        );
        let sn = SequenceNumber::new(0, 1);

        let make_reader = |key: [u8; 3]| -> Arc<StatefulReader> {
            let entity_id = EntityId::new(key, EntityKind::BUILT_IN_READER_NO_KEY);
            let guid = Guid::new(participant.guid().prefix(), entity_id);
            let reader = Arc::new(StatefulReader::new(
                guid,
                TopicKind::NoKey,
                ReliabilityQosPolicyKind::Reliable,
                Vec::new(),
                Vec::new(),
                entity_id,
                false,
                None,
                None,
                SubscriptionBuiltinTopicData::default(),
                participant.guid(),
            ));
            reader.matched_writer_add(WriterProxy::new(
                writer_guid,
                writer_guid.entity_id(),
                Vec::new(),
                Vec::new(),
                0,
                PublicationBuiltinTopicData::default(),
                reader.get_update_status_callback(),
            ));
            // A fresh WriterProxy starts at `expected_sn = UNKNOWN`. Prime it as if a
            // heartbeat had already announced this writer's first sequence number, so the
            // sample under test delivers immediately instead of buffering forever.
            let proxies = reader.writer_proxies();
            let mut guard = proxies.lock().expect("writer proxies lock");
            if let Some(proxy) = guard.iter_mut().find(|p| p.remote_writer_guid() == writer_guid) {
                proxy.set_expected_sn(sn);
            }
            drop(guard);
            participant.add_reader("frag_test_topic", reader.clone());
            reader
        };

        let reader_a = make_reader([0xA0, 0x00, 0x00]);
        let reader_b = make_reader([0xB0, 0x00, 0x00]);

        (participant, user_logic, reader_a, reader_b, writer_guid, sn)
    }

    /// Feeds one DATA_FRAG submessage into `handle_datafrag_message` directly, addressed to
    /// `reader_id`, carrying `fragments_in_submessage` fragments of `FRAG_TEST_FRAGMENT_SIZE`
    /// bytes starting at `fragment_starting_num`.
    #[allow(clippy::too_many_arguments)]
    fn feed_fragment(
        user_logic: &mut UserLogic,
        participant_prefix: GuidPrefix,
        writer_guid: Guid,
        sn: SequenceNumber,
        reader_id: EntityId,
        fragment_starting_num: u32,
        fragments_in_submessage: u16,
        payload: Vec<u8>,
    ) {
        feed_fragment_with_inline_qos(
            user_logic,
            participant_prefix,
            writer_guid,
            sn,
            reader_id,
            fragment_starting_num,
            fragments_in_submessage,
            payload,
            None,
        );
    }

    /// Like `feed_fragment`, but the submessage also carries `inline_qos`.
    #[allow(clippy::too_many_arguments)]
    fn feed_fragment_with_inline_qos(
        user_logic: &mut UserLogic,
        participant_prefix: GuidPrefix,
        writer_guid: Guid,
        sn: SequenceNumber,
        reader_id: EntityId,
        fragment_starting_num: u32,
        fragments_in_submessage: u16,
        payload: Vec<u8>,
        inline_qos: Option<ParameterList>,
    ) {
        let mut data_frag = DataFrag::new(
            reader_id,
            writer_guid.entity_id(),
            sn,
            fragment_starting_num,
            fragments_in_submessage,
            FRAG_TEST_FRAGMENT_SIZE,
            FRAG_TEST_SAMPLE_SIZE,
        );
        data_frag.add_serialized_data(SubmessagePayload::Owned(bytes::Bytes::from(payload)));
        if let Some(inline_qos) = inline_qos {
            data_frag.set_inline_qos_list(inline_qos);
        }

        let rtps_header = Header::new(writer_guid.prefix());
        let from_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
        let mut message_receiver = MessageReceiver::new(participant_prefix, &from_addr);
        let ts_header = SubmessageHeader::new(SubmessageId::INFO_TS, 0, 0);
        message_receiver.from_timestamp(&ts_header, &InfoTimestamp::new(Utc::now()));

        user_logic
            .handle_datafrag_message(&rtps_header, &data_frag, &message_receiver)
            .expect("handle_datafrag_message must not error");
    }

    /// Like `feed_fragment`, but the datagram carries no INFO_TS -- the interop case Finding 1
    /// is about. Returns the result instead of asserting success, since bailing without
    /// delivering is exactly the behavior under test.
    #[allow(clippy::too_many_arguments)]
    fn feed_fragment_without_timestamp(
        user_logic: &mut UserLogic,
        participant_prefix: GuidPrefix,
        writer_guid: Guid,
        sn: SequenceNumber,
        reader_id: EntityId,
        fragment_starting_num: u32,
        fragments_in_submessage: u16,
        payload: Vec<u8>,
    ) -> RtpsResult<()> {
        let mut data_frag = DataFrag::new(
            reader_id,
            writer_guid.entity_id(),
            sn,
            fragment_starting_num,
            fragments_in_submessage,
            FRAG_TEST_FRAGMENT_SIZE,
            FRAG_TEST_SAMPLE_SIZE,
        );
        data_frag.add_serialized_data(SubmessagePayload::Owned(bytes::Bytes::from(payload)));

        let rtps_header = Header::new(writer_guid.prefix());
        let from_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
        let message_receiver = MessageReceiver::new(participant_prefix, &from_addr);

        user_logic.handle_datafrag_message(&rtps_header, &data_frag, &message_receiver)
    }

    /// The payload of the whole four-fragment sample the tests below assemble.
    fn whole_sample() -> Vec<u8> {
        vec![1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4]
    }

    /// The assembled sample a reader holds at `sn`, if any.
    fn held_sample(
        reader: &Arc<StatefulReader>,
        writer_guid: Guid,
        sn: SequenceNumber,
    ) -> Option<Vec<u8>> {
        reader
            .reader_cache()
            .lock()
            .expect("cache lock")
            .get_change(sn, writer_guid)
            .map(|c| c.data_value().to_vec())
    }

    /// The inline QoS the assembled sample at `sn` kept, if this reader holds it.
    fn held_presentation_info(
        reader: &Arc<StatefulReader>,
        writer_guid: Guid,
        sn: SequenceNumber,
    ) -> Option<PresentationInfo> {
        reader
            .reader_cache()
            .lock()
            .expect("cache lock")
            .get_change(sn, writer_guid)
            .map(|c| c.presentation_info().clone())
    }

    // A GROUP-scope sample larger than one fragment must keep the group sequence number its
    // first fragment carried, or the Subscriber HistoryCache has nothing to order it by.
    #[test]
    fn a_fragmented_samples_group_inline_qos_survives_assembly() {
        let (participant, mut user_logic, reader, _reader_b, writer_guid, sn) =
            two_readers_matched_to_one_fragmented_writer();
        let prefix = participant.guid().prefix();

        let mut inline_qos = ParameterList::default();
        inline_qos.set_group_seq_num(SequenceNumber::from_i64(11));
        inline_qos.set_coherent_set(sn);
        inline_qos.set_group_coherent_set(SequenceNumber::from_i64(9));

        // Only the first fragment carries it, and the sample is not assembled until the last.
        feed_fragment_with_inline_qos(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            EntityId::UNKNOWN,
            1,
            1,
            vec![1, 1, 1, 1],
            Some(inline_qos),
        );
        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            EntityId::UNKNOWN,
            2,
            3,
            vec![2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4],
        );

        assert_eq!(held_sample(&reader, writer_guid, sn), Some(whole_sample()));
        assert_eq!(
            held_presentation_info(&reader, writer_guid, sn),
            Some(PresentationInfo {
                coherent_set: Some(sn),
                group_seq_num: Some(SequenceNumber::from_i64(11)),
                group_coherent_set: Some(SequenceNumber::from_i64(9)),
                writer_group_info: None,
            })
        );
    }

    /// Fragment numbers this reader's ledger still calls missing for `sn`. Empty means the
    /// ledger reads complete.
    fn ledger_missing(
        reader: &Arc<StatefulReader>,
        writer_guid: Guid,
        sn: SequenceNumber,
    ) -> Vec<u32> {
        let proxies = reader.writer_proxies();
        let guard = proxies.lock().expect("writer proxies lock");
        guard
            .iter()
            .find(|p| p.remote_writer_guid() == writer_guid)
            .map(|p| p.get_ascending_missing_fn_list(sn))
            .expect("the writer proxy must exist")
    }

    fn ledger_reads_complete(
        reader: &Arc<StatefulReader>,
        writer_guid: Guid,
        sn: SequenceNumber,
    ) -> bool {
        let proxies = reader.writer_proxies();
        let guard = proxies.lock().expect("writer proxies lock");
        guard
            .iter()
            .find(|p| p.remote_writer_guid() == writer_guid)
            .map(|p| p.all_fragments_received(sn))
            .expect("the writer proxy must exist")
    }

    /// Inserts `count` already-complete buffers. Eviction takes incomplete ones first, so
    /// these push the map over the cap without competing to be the victim.
    fn fill_with_complete_buffers(user_logic: &UserLogic, count: u8) {
        let reader_id = EntityId::new([0xF0, 0x00, 0x00], EntityKind::BUILT_IN_READER_NO_KEY);
        let sn = SequenceNumber::new(0, 1);
        for i in 0..count {
            let writer_guid = Guid::new(
                [i; 12],
                EntityId::new([0x02, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY),
            );
            let mut buffer =
                FragmentBuffer::new(sn, FRAG_TEST_SAMPLE_SIZE, FRAG_TEST_FRAGMENT_SIZE).unwrap();
            for fragment in 1..=4u32 {
                buffer.copy_fragment_data(fragment, &vec![0u8; FRAG_TEST_FRAGMENT_SIZE as usize]);
            }
            assert!(buffer.all_fragments_received(), "filler buffers must not be eviction bait");
            drop(user_logic.insert_fragment_buffer((writer_guid, reader_id, sn), buffer));
        }
    }

    /// A submessage may claim more fragments than its payload holds. The buffer refuses the
    /// short one, and the ledger must refuse it too: NACK_FRAG is built from the ledger, so
    /// marking the claimed range would drop the repair request and the sample would be acked
    /// with a hole in it.
    #[test]
    fn a_fragment_the_buffer_rejected_is_not_marked_received() {
        let (participant, mut user_logic, reader, _reader_b, writer_guid, sn) =
            two_readers_matched_to_one_fragmented_writer();
        let prefix = participant.guid().prefix();

        // Claims fragments 1 and 2 but carries six bytes, so fragment 2 is two bytes short.
        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            EntityId::UNKNOWN,
            1,
            2,
            vec![1, 1, 1, 1, 2, 2],
        );

        assert_eq!(
            ledger_missing(&reader, writer_guid, sn),
            vec![2, 3, 4],
            "the short fragment must still be requested"
        );

        // The rest arriving must not complete the sample while 2 is still absent.
        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            EntityId::UNKNOWN,
            3,
            2,
            vec![3, 3, 3, 3, 4, 4, 4, 4],
        );
        assert_eq!(ledger_missing(&reader, writer_guid, sn), vec![2]);
        assert!(
            !ledger_reads_complete(&reader, writer_guid, sn),
            "a sample with a hole must not read as complete"
        );

        // The repair carries the full fragment, and only then is the sample whole.
        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            EntityId::UNKNOWN,
            2,
            1,
            vec![2, 2, 2, 2],
        );
        assert!(ledger_reads_complete(&reader, writer_guid, sn));
    }

    #[test]
    fn a_broadcast_burst_then_each_readers_own_repair_completes_for_both() {
        let (participant, mut user_logic, reader_a, reader_b, writer_guid, sn) =
            two_readers_matched_to_one_fragmented_writer();
        let prefix = participant.guid().prefix();
        let reader_a_id = reader_a.guid().entity_id();
        let reader_b_id = reader_b.guid().entity_id();

        // First transmission: one UNKNOWN burst, which reaches every reader behind dst_prefix.
        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            EntityId::UNKNOWN,
            1,
            3,
            vec![1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3],
        );

        // A directed repair for the last fragment, which completes reader A's buffer alone.
        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            reader_a_id,
            4,
            1,
            vec![4, 4, 4, 4],
        );

        assert_eq!(
            held_sample(&reader_a, writer_guid, sn),
            Some(whole_sample()),
            "reader A's buffer held the broadcast fragments and its own repair completed it"
        );
        assert_eq!(
            held_sample(&reader_b, writer_guid, sn),
            None,
            "reader B was never sent fragment 4, so nothing may have completed for it yet"
        );
        assert_eq!(
            ledger_missing(&reader_b, writer_guid, sn),
            vec![4],
            "reader B's ledger must still ask for exactly the fragment it has not been sent"
        );

        // Reader B's own repair, after A's completion removed A's buffer. One fragment
        // finishes it only if the burst reached B's own key.
        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            reader_b_id,
            4,
            1,
            vec![4, 4, 4, 4],
        );

        assert_eq!(
            held_sample(&reader_b, writer_guid, sn),
            Some(whole_sample()),
            "reader B's repair carried one fragment; the other three had to already be in its \
             own buffer, put there by the broadcast burst"
        );
        assert!(
            ledger_missing(&reader_b, writer_guid, sn).is_empty(),
            "reader B's ledger must read complete only now that it holds the sample"
        );
    }

    #[test]
    fn a_repeated_directed_repair_after_completion_delivers_no_duplicate() {
        let (participant, mut user_logic, reader_a, reader_b, writer_guid, sn) =
            two_readers_matched_to_one_fragmented_writer();
        let prefix = participant.guid().prefix();
        let reader_a_id = reader_a.guid().entity_id();
        let reader_b_id = reader_b.guid().entity_id();

        for reader_id in [EntityId::UNKNOWN, reader_a_id, reader_b_id] {
            let (start, count, payload) = if reader_id == EntityId::UNKNOWN {
                (1, 3, vec![1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3])
            } else {
                (4, 1, vec![4, 4, 4, 4])
            };
            feed_fragment(
                &mut user_logic,
                prefix,
                writer_guid,
                sn,
                reader_id,
                start,
                count,
                payload,
            );
        }

        // A retransmit of reader A's own repair, arriving after the sample already completed.
        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            reader_a_id,
            4,
            1,
            vec![4, 4, 4, 4],
        );

        let count_at_sn = |reader: &Arc<StatefulReader>| {
            reader
                .reader_cache()
                .lock()
                .expect("cache lock")
                .get_changes()
                .iter()
                .filter(|c| c.sequence_number() == sn && c.writer_guid() == writer_guid)
                .count()
        };

        assert_eq!(count_at_sn(&reader_a), 1, "reader A must not receive a duplicate");
        assert_eq!(count_at_sn(&reader_b), 1, "reader B must not receive a duplicate");

        // The retransmit recreated A's buffer at one fragment of four. Nothing completes or
        // removes it, so it is the stale entry the cap picks first.
        assert!(
            user_logic.fragment_buffers.contains_key(&(writer_guid, reader_a_id, sn)),
            "a repair arriving after completion recreates the buffer, and that entry is the \
             precondition the eviction reconciliation has to discriminate"
        );
        assert!(
            ledger_reads_complete(&reader_a, writer_guid, sn),
            "the retransmit must not knock reader A's ledger back off complete"
        );
    }

    #[test]
    fn evicting_a_stale_buffer_keeps_the_delivered_samples_ledger_complete() {
        let (participant, mut user_logic, reader_a, reader_b, writer_guid, sn) =
            two_readers_matched_to_one_fragmented_writer();
        let prefix = participant.guid().prefix();
        let reader_a_id = reader_a.guid().entity_id();
        let reader_b_id = reader_b.guid().entity_id();

        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            EntityId::UNKNOWN,
            1,
            3,
            vec![1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3],
        );
        for reader_id in [reader_a_id, reader_b_id] {
            feed_fragment(
                &mut user_logic,
                prefix,
                writer_guid,
                sn,
                reader_id,
                4,
                1,
                vec![4, 4, 4, 4],
            );
        }
        // The retransmit that leaves a stale one-fragment buffer behind for reader A.
        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            reader_a_id,
            4,
            1,
            vec![4, 4, 4, 4],
        );
        assert_eq!(
            user_logic.fragment_buffers.len(),
            1,
            "only the stale entry may remain: both delivered buffers were removed"
        );
        assert!(held_sample(&reader_a, writer_guid, sn).is_some());

        // One over the cap, with the stale entry the only incomplete buffer in the map.
        fill_with_complete_buffers(&user_logic, FRAGMENT_BUFFER_LIMIT as u8);
        assert_eq!(user_logic.fragment_buffers.len(), FRAGMENT_BUFFER_LIMIT + 1);

        // The cap check runs before this datagram's own insert.
        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn.next(),
            reader_b_id,
            1,
            1,
            vec![9, 9, 9, 9],
        );
        assert!(
            !user_logic.fragment_buffers.contains_key(&(writer_guid, reader_a_id, sn)),
            "the stale entry must be the buffer eviction chose"
        );

        assert!(
            ledger_reads_complete(&reader_a, writer_guid, sn),
            "reader A already holds this sample; retracting its arrival record would drag the \
             ACKNACK base back below a sequence number it has, and reopen a NACK_FRAG for it"
        );
        assert!(
            ledger_missing(&reader_a, writer_guid, sn).is_empty(),
            "a complete ledger must report nothing missing"
        );
    }

    /// Over the cap, a burst addressed to both readers opens one buffer per reader and runs
    /// the cap check before each. The second check must not evict the first reader's new buffer.
    #[test]
    fn a_fan_out_over_the_cap_keeps_every_buffer_it_opens() {
        let (participant, mut user_logic, reader_a, reader_b, writer_guid, sn) =
            two_readers_matched_to_one_fragmented_writer();
        let prefix = participant.guid().prefix();
        let reader_a_id = reader_a.guid().entity_id();
        let reader_b_id = reader_b.guid().entity_id();

        fill_with_complete_buffers(&user_logic, FRAGMENT_BUFFER_LIMIT as u8 + 1);
        assert_eq!(user_logic.fragment_buffers.len(), FRAGMENT_BUFFER_LIMIT + 1);

        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            EntityId::UNKNOWN,
            1,
            1,
            vec![1, 1, 1, 1],
        );

        assert!(user_logic.fragment_buffers.contains_key(&(writer_guid, reader_a_id, sn)));
        assert!(user_logic.fragment_buffers.contains_key(&(writer_guid, reader_b_id, sn)));
        assert_eq!(
            user_logic.fragment_buffers.len(),
            FRAGMENT_BUFFER_LIMIT + 1,
            "each opened buffer must be paid for by evicting one filler"
        );
        assert_eq!(ledger_missing(&reader_a, writer_guid, sn), vec![2, 3, 4]);
        assert_eq!(ledger_missing(&reader_b, writer_guid, sn), vec![2, 3, 4]);
    }

    /// Only a DATA_FRAG that opens a buffer runs the cap check, so one that continues an
    /// existing buffer leaves an over-cap map as it is.
    #[test]
    fn continuing_a_buffer_over_the_cap_evicts_nothing() {
        let (participant, mut user_logic, reader_a, _reader_b, writer_guid, sn) =
            two_readers_matched_to_one_fragmented_writer();
        let prefix = participant.guid().prefix();
        let reader_a_id = reader_a.guid().entity_id();

        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            reader_a_id,
            1,
            1,
            vec![1, 1, 1, 1],
        );
        fill_with_complete_buffers(&user_logic, FRAGMENT_BUFFER_LIMIT as u8);
        assert_eq!(user_logic.fragment_buffers.len(), FRAGMENT_BUFFER_LIMIT + 1);

        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            reader_a_id,
            2,
            1,
            vec![2, 2, 2, 2],
        );

        assert_eq!(
            user_logic.fragment_buffers.len(),
            FRAGMENT_BUFFER_LIMIT + 1,
            "a continuing fragment must not evict"
        );
        assert_eq!(ledger_missing(&reader_a, writer_guid, sn), vec![3, 4]);
    }

    #[test]
    fn evicting_one_readers_buffer_leaves_the_other_readers_ledger_alone() {
        let (participant, mut user_logic, reader_a, reader_b, writer_guid, sn) =
            two_readers_matched_to_one_fragmented_writer();
        let prefix = participant.guid().prefix();
        let reader_a_id = reader_a.guid().entity_id();
        let reader_b_id = reader_b.guid().entity_id();

        // Both readers take fragment 1 from the same burst.
        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            EntityId::UNKNOWN,
            1,
            1,
            vec![1, 1, 1, 1],
        );
        // Only reader B takes fragment 2, which also makes its buffer the more recently used,
        // so eviction reaches for reader A's first.
        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            reader_b_id,
            2,
            1,
            vec![2, 2, 2, 2],
        );

        fill_with_complete_buffers(&user_logic, FRAGMENT_BUFFER_LIMIT as u8 - 1);
        assert_eq!(user_logic.fragment_buffers.len(), FRAGMENT_BUFFER_LIMIT + 1);

        // Reader B opens the next sample: the cap check evicts one buffer, reader A's.
        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn.next(),
            reader_b_id,
            1,
            1,
            vec![3, 3, 3, 3],
        );
        assert!(
            !user_logic.fragment_buffers.contains_key(&(writer_guid, reader_a_id, sn)),
            "reader A's buffer must be the one evicted"
        );
        assert!(
            user_logic.fragment_buffers.contains_key(&(writer_guid, reader_b_id, sn)),
            "reader B's buffer must survive, which is what makes its ledger worth keeping"
        );

        assert_eq!(
            ledger_missing(&reader_a, writer_guid, sn),
            vec![1, 2, 3, 4],
            "reader A lost its bytes, so it must go back to asking for the whole sample"
        );
        assert_eq!(
            ledger_missing(&reader_b, writer_guid, sn),
            vec![3, 4],
            "reader B's buffer still holds fragments 1..=2; retracting its record would make it \
             re-request bytes it has, and the writer resend them into a buffer that already \
             counted them"
        );
    }

    // --- Fragment reassembly: a bail between completion and delivery must not leave the ---
    // --- ledger claiming the sample arrived                                             ---

    #[test]
    fn a_reader_that_bails_on_a_missing_timestamp_does_not_end_up_with_a_complete_ledger() {
        let (participant, mut user_logic, reader_a, _reader_b, writer_guid, sn) =
            two_readers_matched_to_one_fragmented_writer();
        let prefix = participant.guid().prefix();
        let reader_a_id = reader_a.guid().entity_id();

        // No INFO_TS anywhere in this datagram, directed so reader A is the only one it
        // completes for.
        let result = feed_fragment_without_timestamp(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            reader_a_id,
            1,
            4,
            whole_sample(),
        );

        assert!(result.is_ok(), "a missing timestamp must not abort the datagram: {result:?}");
        assert!(
            held_sample(&reader_a, writer_guid, sn).is_none(),
            "delivery must not have happened with no timestamp to stamp the change with"
        );
        assert!(
            !ledger_reads_complete(&reader_a, writer_guid, sn),
            "a bailed delivery must not leave the ledger claiming the sample was received"
        );
        assert_eq!(
            ledger_missing(&reader_a, writer_guid, sn),
            vec![1, 2, 3, 4],
            "the reader must ask for the whole sample again"
        );
    }

    #[test]
    fn a_reader_that_bails_on_a_poisoned_cache_does_not_end_up_with_a_complete_ledger() {
        let (participant, mut user_logic, reader_a, _reader_b, writer_guid, sn) =
            two_readers_matched_to_one_fragmented_writer();
        let prefix = participant.guid().prefix();
        let reader_a_id = reader_a.guid().entity_id();

        // Poison reader A's cache mutex, the same way a panicking listener would.
        let cache = reader_a.reader_cache();
        let _ = std::thread::spawn(move || {
            let _guard = cache.lock().unwrap();
            panic!("deliberate poison for test");
        })
        .join();

        feed_fragment(&mut user_logic, prefix, writer_guid, sn, reader_a_id, 1, 4, whole_sample());

        assert!(
            !ledger_reads_complete(&reader_a, writer_guid, sn),
            "a bailed delivery must not leave the ledger claiming the sample was received"
        );
        assert_eq!(
            ledger_missing(&reader_a, writer_guid, sn),
            vec![1, 2, 3, 4],
            "the reader must ask for the whole sample again"
        );
    }

    // --- Fragment reassembly: buffers must not outlive the reader or writer they wait on ---

    #[test]
    fn deleting_a_reader_frees_only_its_own_half_assembled_fragment_buffer() {
        let (participant, mut user_logic, reader_a, reader_b, writer_guid, sn) =
            two_readers_matched_to_one_fragmented_writer();
        let prefix = participant.guid().prefix();
        let reader_a_id = reader_a.guid().entity_id();
        let reader_b_id = reader_b.guid().entity_id();

        // Directed repairs half-assemble one sample per reader, each under its own key.
        for reader_id in [reader_a_id, reader_b_id] {
            feed_fragment(
                &mut user_logic,
                prefix,
                writer_guid,
                sn,
                reader_id,
                1,
                2,
                vec![1, 1, 1, 1, 2, 2, 2, 2],
            );
        }
        assert!(user_logic.fragment_buffers.contains_key(&(writer_guid, reader_a_id, sn)));
        assert!(user_logic.fragment_buffers.contains_key(&(writer_guid, reader_b_id, sn)));

        participant
            .remove_reader("frag_test_topic".to_string(), reader_a_id)
            .expect("remove_reader");

        assert!(
            !user_logic.fragment_buffers.contains_key(&(writer_guid, reader_a_id, sn)),
            "reader A's buffer must be freed once the reader that owned it is deleted"
        );
        assert!(
            user_logic.fragment_buffers.contains_key(&(writer_guid, reader_b_id, sn)),
            "reader B's own buffer must survive: the purge must be scoped to the deleted reader"
        );
    }

    #[test]
    fn unmatching_a_remote_writer_frees_the_reassembly_buffers_waiting_on_it() {
        let (participant, mut user_logic, reader_a, reader_b, writer_guid, sn) =
            two_readers_matched_to_one_fragmented_writer();
        let prefix = participant.guid().prefix();
        let reader_a_id = reader_a.guid().entity_id();
        let reader_b_id = reader_b.guid().entity_id();

        for reader_id in [reader_a_id, reader_b_id] {
            feed_fragment(
                &mut user_logic,
                prefix,
                writer_guid,
                sn,
                reader_id,
                1,
                2,
                vec![1, 1, 1, 1, 2, 2, 2, 2],
            );
        }
        assert!(user_logic.fragment_buffers.contains_key(&(writer_guid, reader_a_id, sn)));
        assert!(user_logic.fragment_buffers.contains_key(&(writer_guid, reader_b_id, sn)));

        participant
            .cleanup_resources_for_remote_writer(writer_guid, "frag_test_topic")
            .expect("cleanup_resources_for_remote_writer");

        assert!(
            user_logic.fragment_buffers.is_empty(),
            "every buffer waiting on the unmatched writer must be freed, for both readers"
        );
    }

    #[test]
    fn ignoring_a_remote_writer_frees_the_reassembly_buffers_waiting_on_it() {
        let (participant, mut user_logic, reader_a, _reader_b, writer_guid, sn) =
            two_readers_matched_to_one_fragmented_writer();
        let prefix = participant.guid().prefix();
        let reader_a_id = reader_a.guid().entity_id();

        feed_fragment(
            &mut user_logic,
            prefix,
            writer_guid,
            sn,
            reader_a_id,
            1,
            2,
            vec![1, 1, 1, 1, 2, 2, 2, 2],
        );
        assert!(user_logic.fragment_buffers.contains_key(&(writer_guid, reader_a_id, sn)));

        participant.ignore_publication(writer_guid).expect("ignore_publication");

        assert!(
            user_logic.fragment_buffers.is_empty(),
            "every buffer waiting on the ignored writer must be freed"
        );
    }

    // --- Fragment reassembly: eviction must report exactly what it removed ---

    #[test]
    fn eviction_returns_the_keys_it_removed() {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let transport: Arc<dyn TransportPlugin> = Arc::new(NullTransport);
        let user_logic = UserLogic::new(participant, transport);

        // More incomplete buffers than the cap, each under its own writer/reader/SN key.
        let reader_id = EntityId::new([0xA0, 0x00, 0x00], EntityKind::BUILT_IN_READER_NO_KEY);
        for i in 0..5u8 {
            let writer_guid = Guid::new(
                [i; 12],
                EntityId::new([0x01, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY),
            );
            let sn = SequenceNumber::new(0, 1);
            let mut buffer =
                FragmentBuffer::new(sn, FRAG_TEST_SAMPLE_SIZE, FRAG_TEST_FRAGMENT_SIZE).unwrap();
            buffer.copy_fragment_data(1, &vec![0u8; FRAG_TEST_FRAGMENT_SIZE as usize]);
            drop(user_logic.insert_fragment_buffer((writer_guid, reader_id, sn), buffer));
        }

        let before: std::collections::HashSet<_> =
            user_logic.fragment_buffers.iter().map(|entry| *entry.key()).collect();
        let evicted = user_logic.cleanup_old_fragment_buffers(2, FRAGMENT_BUFFER_BYTES, 0, &[]);
        let after: std::collections::HashSet<_> =
            user_logic.fragment_buffers.iter().map(|entry| *entry.key()).collect();

        assert_eq!(after.len(), 2, "cleanup must leave exactly the cap behind");
        let evicted_set: std::collections::HashSet<_> = evicted.iter().copied().collect();
        assert_eq!(evicted_set.len(), evicted.len(), "no key is reported evicted twice");
        assert_eq!(
            before.difference(&after).copied().collect::<std::collections::HashSet<_>>(),
            evicted_set,
            "the returned keys must be exactly the ones that left the map"
        );
    }

    // --- Fragment reassembly: the cap check must not evict the buffer it was called for ---

    #[test]
    fn the_arriving_key_is_never_its_own_eviction_victim() {
        let buffers: DashMap<(Guid, EntityId, SequenceNumber), FragmentBuffer> = DashMap::new();
        let reader_id = EntityId::new([0xA0, 0x00, 0x00], EntityKind::BUILT_IN_READER_NO_KEY);
        let sn = SequenceNumber::new(0, 1);

        // Insertion order is last_updated order, so keys[0..2] are the two that would
        // normally be picked first -- excluded together, as a multi-reader fan-out writes them.
        let keys: Vec<_> = (0..6u8)
            .map(|i| {
                let writer_guid = Guid::new(
                    [i; 12],
                    EntityId::new([0x01, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY),
                );
                let key = (writer_guid, reader_id, sn);
                let mut buffer =
                    FragmentBuffer::new(sn, FRAG_TEST_SAMPLE_SIZE, FRAG_TEST_FRAGMENT_SIZE)
                        .unwrap();
                buffer.copy_fragment_data(1, &vec![0u8; FRAG_TEST_FRAGMENT_SIZE as usize]);
                buffers.insert(key, buffer);
                key
            })
            .collect();

        let arriving_keys = [keys[0], keys[1]];
        let victims = select_eviction_victims(
            &buffers,
            held(&buffers),
            3,
            FRAGMENT_BUFFER_BYTES,
            0,
            &arriving_keys,
        );

        for key in &arriving_keys {
            assert!(!victims.contains(key), "no key being written may be its own eviction victim");
        }
        assert_eq!(
            victims,
            vec![keys[2], keys[3], keys[4]],
            "eviction must move on to the next-oldest keys once every arriving key is excluded"
        );
    }

    type FragKey = (Guid, EntityId, SequenceNumber);

    // What `fragment_buffer_bytes` would read for a map built outside `UserLogic`.
    fn held(buffers: &DashMap<FragKey, FragmentBuffer>) -> usize {
        buffers.iter().map(|entry| entry.value().total_size as usize).sum()
    }

    fn incomplete_test_buffers(n: u8) -> (DashMap<FragKey, FragmentBuffer>, Vec<FragKey>) {
        let buffers = DashMap::new();
        let reader_id = EntityId::new([0xA0, 0x00, 0x00], EntityKind::BUILT_IN_READER_NO_KEY);
        let sn = SequenceNumber::new(0, 1);
        let keys = (0..n)
            .map(|i| {
                let writer_guid = Guid::new(
                    [i; 12],
                    EntityId::new([0x01, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY),
                );
                let key = (writer_guid, reader_id, sn);
                let mut buffer =
                    FragmentBuffer::new(sn, FRAG_TEST_SAMPLE_SIZE, FRAG_TEST_FRAGMENT_SIZE)
                        .unwrap();
                buffer.copy_fragment_data(1, &vec![0u8; FRAG_TEST_FRAGMENT_SIZE as usize]);
                buffers.insert(key, buffer);
                std::thread::sleep(std::time::Duration::from_millis(1));
                key
            })
            .collect();
        (buffers, keys)
    }

    // Every insert and removal path must keep the byte counter equal to the map's real total.
    #[test]
    fn fragment_buffer_bytes_tracks_every_insert_and_removal() {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let transport: Arc<dyn TransportPlugin> = Arc::new(NullTransport);
        let user_logic = UserLogic::new(participant, transport);
        let (source, keys) = incomplete_test_buffers(4);
        for key in &keys {
            let (_, buffer) = source.remove(key).unwrap();
            drop(user_logic.insert_fragment_buffer(*key, buffer));
        }
        let size = FRAG_TEST_SAMPLE_SIZE as usize;
        let counter = || user_logic.fragment_buffer_bytes.load(Ordering::Relaxed);
        assert_eq!(counter(), 4 * size);

        assert!(user_logic.remove_fragment_buffer(&keys[0]).is_some());
        user_logic.forget_fragment_buffers_for_writer(keys[1].0);
        assert_eq!(counter(), 2 * size);
        user_logic.cleanup_old_fragment_buffers(1, FRAGMENT_BUFFER_BYTES, 0, &[]);
        assert_eq!(counter(), size);
        user_logic.forget_fragment_buffers_for_reader(keys[3].1);
        assert_eq!(counter(), 0);
        assert!(user_logic.fragment_buffers.is_empty());
    }

    // Under the count cap, the byte budget alone evicts the stalest until the new sample fits.
    #[test]
    fn byte_budget_evicts_stalest_until_the_incoming_sample_fits() {
        let (buffers, keys) = incomplete_test_buffers(3);
        let size = FRAG_TEST_SAMPLE_SIZE as usize;
        // 3 held + 1 incoming = 4 samples against a budget of 2.
        let victims = select_eviction_victims(&buffers, held(&buffers), 128, 2 * size, size, &[]);
        assert_eq!(victims, vec![keys[0], keys[1]]);
    }

    // A sample whose buffers for every matched reader exceed the budget is refused, never
    // allocated, whether it arrives as a burst or as a repair addressed to one reader.
    #[test]
    fn a_sample_over_the_byte_budget_is_refused() {
        let (participant, mut user_logic, reader_a, _reader_b, writer_guid, sn) =
            two_readers_matched_to_one_fragmented_writer();
        let fragment_size: u16 = 1344;
        // Fits the budget for one reader, not for the two matched.
        let sample_size = (FRAGMENT_BUFFER_BYTES / 2 + 1) as u32;

        for reader_id in [reader_a.guid().entity_id(), EntityId::UNKNOWN] {
            let mut data_frag = DataFrag::new(
                reader_id,
                writer_guid.entity_id(),
                sn,
                1,
                1,
                fragment_size,
                sample_size,
            );
            data_frag.add_serialized_data(SubmessagePayload::Owned(bytes::Bytes::from(vec![
                0u8;
                fragment_size as usize
            ])));
            let from_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
            let message_receiver = MessageReceiver::new(participant.guid().prefix(), &from_addr);
            user_logic
                .handle_datafrag_message(
                    &Header::new(writer_guid.prefix()),
                    &data_frag,
                    &message_receiver,
                )
                .expect("handle_datafrag_message must not error");

            assert!(user_logic.fragment_buffers.is_empty(), "reader_id={:?}", reader_id);
            assert_eq!(user_logic.fragment_buffer_bytes.load(Ordering::Relaxed), 0);
        }
    }

    /// One reader matched to `n` distinct synthetic writers, all reliable and primed past
    /// `expected_sn` so every sample under test can deliver on arrival instead of buffering.
    fn reader_matched_to_n_fragmented_writers(
        n: usize,
    ) -> (Arc<Participant>, UserLogic, Arc<StatefulReader>, Vec<Guid>, SequenceNumber) {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let transport: Arc<dyn TransportPlugin> = Arc::new(NullTransport);
        let user_logic = UserLogic::new(participant.clone(), transport);

        let reader_entity_id =
            EntityId::new([0xE0, 0x00, 0x00], EntityKind::BUILT_IN_READER_NO_KEY);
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

        let sn = SequenceNumber::new(0, 1);
        let writer_guids: Vec<Guid> = (0..n)
            .map(|i| {
                Guid::new(
                    [i as u8; 12],
                    EntityId::new([0x02, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY),
                )
            })
            .collect();
        for &writer_guid in &writer_guids {
            reader.matched_writer_add(WriterProxy::new(
                writer_guid,
                writer_guid.entity_id(),
                Vec::new(),
                Vec::new(),
                0,
                PublicationBuiltinTopicData::default(),
                reader.get_update_status_callback(),
            ));
            let proxies = reader.writer_proxies();
            let mut guard = proxies.lock().expect("writer proxies lock");
            if let Some(proxy) = guard.iter_mut().find(|p| p.remote_writer_guid() == writer_guid) {
                proxy.set_expected_sn(sn);
            }
        }
        participant.add_reader("frag_cap_test_topic", reader.clone());

        (participant, user_logic, reader, writer_guids, sn)
    }

    #[test]
    fn cap_plus_one_concurrent_reassemblies_all_complete_with_interleaved_arrival() {
        const FRAGMENTS_PER_SAMPLE: u32 = 4; // FRAG_TEST_SAMPLE_SIZE / FRAG_TEST_FRAGMENT_SIZE
        let n = FRAGMENT_BUFFER_LIMIT + 1;
        let (participant, mut user_logic, reader, writer_guids, sn) =
            reader_matched_to_n_fragmented_writers(n);
        let prefix = participant.guid().prefix();
        let payload = whole_sample();
        let fragment_bytes = |lo: u32, hi: u32| -> Vec<u8> {
            let start = (lo - 1) as usize * FRAG_TEST_FRAGMENT_SIZE as usize;
            let end = hi as usize * FRAG_TEST_FRAGMENT_SIZE as usize;
            payload[start..end].to_vec()
        };

        // One fragment per writer per pass, round robin: keeps all N buffers concurrently
        // open past the cap, unlike a sequential per-writer burst.
        for pass in 1..=FRAGMENTS_PER_SAMPLE {
            for &writer_guid in &writer_guids {
                if held_sample(&reader, writer_guid, sn).is_some() {
                    continue;
                }
                feed_fragment(
                    &mut user_logic,
                    prefix,
                    writer_guid,
                    sn,
                    EntityId::UNKNOWN,
                    pass,
                    1,
                    fragment_bytes(pass, pass),
                );
            }
        }

        // Resend each straggler's exact missing span, like a real NACK_FRAG -- not the
        // whole sample, or a self-eviction would be masked by the same call refilling
        // everything regardless of the defect.
        for _ in 0..8 {
            let mut all_delivered = true;
            for &writer_guid in &writer_guids {
                if held_sample(&reader, writer_guid, sn).is_some() {
                    continue;
                }
                all_delivered = false;
                let missing = ledger_missing(&reader, writer_guid, sn);
                let lo = *missing.first().expect("not-yet-delivered writer has something missing");
                let hi = *missing.last().expect("not-yet-delivered writer has something missing");
                feed_fragment(
                    &mut user_logic,
                    prefix,
                    writer_guid,
                    sn,
                    EntityId::UNKNOWN,
                    lo,
                    (hi - lo + 1) as u16,
                    fragment_bytes(lo, hi),
                );
            }
            if all_delivered {
                break;
            }
        }

        let delivered = writer_guids
            .iter()
            .filter(|&&writer_guid| held_sample(&reader, writer_guid, sn).is_some())
            .count();
        assert_eq!(
            delivered, n,
            "every one of the {n} concurrent reassemblies must complete; falling short means \
             the cap check evicted a buffer out from under the fragment that was about to fill it"
        );
    }

    // NACK_FRAG QoS wiring: drives `handle_heartbeat_message` for real, so the arming site and
    // `schedule_nackfrag`'s self re-arm both run, observed through send() timestamps.

    use crate::core::time::Duration as DcpsDuration;
    use crate::infrastructure::qos_policy::ReaderReliabilityExtensionQosPolicy;
    use crate::subscription::qos::{DataReaderQos, SubscriberQos};
    use crate::topic::qos::TopicQos;
    use const_default::ConstDefault;

    /// Records when each send happens, so a test can observe NACK_FRAG re-fire timing without a
    /// real socket.
    struct RecordingTransport {
        sends: Arc<Mutex<Vec<Instant>>>,
        payloads: Arc<Mutex<Vec<Vec<u8>>>>,
    }

    impl TransportPlugin for RecordingTransport {
        fn advertised_default_multicast_locators(&self, _groups: Vec<Ipv4Addr>) -> Vec<Locator> {
            Vec::new()
        }
        fn ensure_user_multicast_listener(&self, _group: Ipv4Addr) -> std::io::Result<()> {
            Ok(())
        }
        fn send(&self, data: &[u8], _target: &SendTarget) -> std::io::Result<()> {
            self.sends.lock().expect("sends lock").push(Instant::now());
            self.payloads.lock().expect("payloads lock").push(data.to_vec());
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

    /// One `StatefulReader` matched to one synthetic writer with a real unicast locator, so
    /// `NackFragRequest::fire` reaches `RecordingTransport` instead of finding no locator to
    /// send to. `qos` becomes the reader's NACK_FRAG timing.
    #[allow(clippy::type_complexity)]
    fn reader_with_nack_frag_qos(
        qos: ReaderReliabilityExtensionQosPolicy,
    ) -> (
        Arc<Participant>,
        UserLogic,
        Arc<StatefulReader>,
        Guid,
        SequenceNumber,
        Arc<Mutex<Vec<Instant>>>,
    ) {
        let (participant, user_logic, reader, writer_guid, sn, sends, _) =
            reader_recording_nack_frags(qos);
        (participant, user_logic, reader, writer_guid, sn, sends)
    }

    /// `reader_with_nack_frag_qos`, also keeping every sent datagram's bytes.
    #[allow(clippy::type_complexity)]
    fn reader_recording_nack_frags(
        qos: ReaderReliabilityExtensionQosPolicy,
    ) -> (
        Arc<Participant>,
        UserLogic,
        Arc<StatefulReader>,
        Guid,
        SequenceNumber,
        Arc<Mutex<Vec<Instant>>>,
        Arc<Mutex<Vec<Vec<u8>>>>,
    ) {
        let sends = Arc::new(Mutex::new(Vec::new()));
        let payloads = Arc::new(Mutex::new(Vec::new()));
        let transport: Arc<dyn TransportPlugin> =
            Arc::new(RecordingTransport { sends: sends.clone(), payloads: payloads.clone() });
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let user_logic = UserLogic::new(participant.clone(), transport);
        participant.set_user_logic(Arc::new(Some(user_logic.clone())));

        let writer_guid = Guid::new(
            [0xD0; 12],
            EntityId::new([0x01, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY),
        );
        let sn = SequenceNumber::new(0, 1);
        let entity_id = EntityId::new([0xE0, 0x00, 0x00], EntityKind::BUILT_IN_READER_NO_KEY);
        let guid = Guid::new(participant.guid().prefix(), entity_id);

        let datareader_qos =
            DataReaderQos { reader_reliability_extension: qos, ..DataReaderQos::default() };
        let subscription_data = SubscriptionBuiltinTopicData::new(
            &datareader_qos,
            &SubscriberQos::default(),
            &TopicQos::default(),
        );

        let reader = Arc::new(StatefulReader::new(
            guid,
            TopicKind::NoKey,
            ReliabilityQosPolicyKind::Reliable,
            Vec::new(),
            Vec::new(),
            entity_id,
            false,
            None,
            None,
            subscription_data,
            participant.guid(),
        ));
        // A real locator, unlike the other fixtures' empty lists: `fire()` must actually reach
        // the transport for its timing to be observable.
        reader.matched_writer_add(WriterProxy::new(
            writer_guid,
            writer_guid.entity_id(),
            vec![Locator::from_ip_v4_addr_and_port(&Ipv4Addr::LOCALHOST, 17000)],
            Vec::new(),
            0,
            PublicationBuiltinTopicData::default(),
            reader.get_update_status_callback(),
        ));
        let proxies = reader.writer_proxies();
        let mut guard = proxies.lock().expect("writer proxies lock");
        if let Some(proxy) = guard.iter_mut().find(|p| p.remote_writer_guid() == writer_guid) {
            proxy.set_expected_sn(sn);
        }
        drop(guard);
        participant.add_reader("nack_frag_qos_test_topic", reader.clone());

        (participant, user_logic, reader, writer_guid, sn, sends, payloads)
    }

    /// The bound is only worth having if the receive path applies it: without the wiring the
    /// reader buffers every later sample for a hole that never fills.
    #[test]
    fn the_receive_path_gives_up_a_hole_once_the_in_order_buffer_is_full() {
        let (_participant, user_logic, reader, writer_guid, sn, _, _) =
            reader_recording_nack_frags(ReaderReliabilityExtensionQosPolicy::DEFAULT);
        // `sn` never arrives. The four that follow fill the bound exactly.
        let payload = vec![0u8; IN_ORDER_BUFFER_BYTES / 4];
        for step in 1..=4 {
            let seq_num = SequenceNumber::from_i64(sn.to_i64() + step);
            let change = CacheChange::new(
                ChangeKind::Alive,
                writer_guid,
                InstanceHandle::NIL,
                seq_num,
                payload.clone(),
                None,
            );
            user_logic
                .deliver_change_to_reader(change, reader.as_ref(), seq_num, writer_guid, None)
                .expect("delivery must not error");
        }

        let cache = reader.reader_cache();
        let guard = cache.lock().expect("reader cache lock");
        assert_eq!(guard.get_seq_num_max(), Some(SequenceNumber::from_i64(sn.to_i64() + 4)));
    }

    /// The count check is per reader: one reader that already saw a newer HEARTBEAT, for
    /// example one sent to it alone, must not keep the others from acting on this one.
    #[test]
    fn a_heartbeat_one_reader_already_passed_still_reaches_the_others() {
        let transport: Arc<dyn TransportPlugin> = Arc::new(RecordingTransport {
            sends: Arc::new(Mutex::new(Vec::new())),
            payloads: Arc::new(Mutex::new(Vec::new())),
        });
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let mut user_logic = UserLogic::new(participant.clone(), transport);
        participant.set_user_logic(Arc::new(Some(user_logic.clone())));

        let writer_guid = Guid::new(
            [0xD2; 12],
            EntityId::new([0x03, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY),
        );
        for key in [0xB1, 0xB2] {
            let entity_id =
                EntityId::new([key, 0x00, 0x00], EntityKind::USER_DEFINED_READER_NO_KEY);
            let reader = Arc::new(StatefulReader::new(
                Guid::new(participant.guid().prefix(), entity_id),
                TopicKind::NoKey,
                ReliabilityQosPolicyKind::Reliable,
                Vec::new(),
                Vec::new(),
                entity_id,
                false,
                None,
                None,
                SubscriptionBuiltinTopicData::new(
                    &DataReaderQos::default(),
                    &SubscriberQos::default(),
                    &TopicQos::default(),
                ),
                participant.guid(),
            ));
            reader.matched_writer_add(WriterProxy::new(
                writer_guid,
                writer_guid.entity_id(),
                vec![Locator::from_ip_v4_addr_and_port(&Ipv4Addr::LOCALHOST, 17000)],
                Vec::new(),
                0,
                PublicationBuiltinTopicData::default(),
                reader.get_update_status_callback(),
            ));
            participant.add_reader("heartbeat_count_test_topic", reader);
        }

        // Readers are visited in store order, which is not fixed, so the reader that already
        // passed this count is whichever one the handler reaches first.
        let order = participant
            .find_readers_matched_with_remote_writer(writer_guid)
            .expect("matched readers");
        let proxy_state = |reader: &Arc<dyn Reader + Send + Sync>| {
            let stateful = reader.as_any().downcast_ref::<StatefulReader>().unwrap();
            stateful.writer_proxies()
        };
        {
            let proxies = proxy_state(&order[0]);
            let mut guard = proxies.lock().unwrap();
            let proxy = guard.iter_mut().find(|p| p.remote_writer_guid() == writer_guid).unwrap();
            proxy.set_last_heartbeat_count(13);
            proxy.set_last_heartbeat_at(Instant::now());
        }

        let first_sn = SequenceNumber::new(0, 1);
        let heartbeat = MessageCreator::create_heartbeat_message(
            writer_guid.prefix(),
            participant.guid().prefix(),
            12,
            EntityId::UNKNOWN,
            writer_guid.entity_id(),
            first_sn,
            SequenceNumber::new(0, 3),
            false,
            false,
            None,
        )
        .expect("heartbeat message");
        let from_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
        let mut receiver = MessageReceiver::new(participant.guid().prefix(), &from_addr);
        receiver.init(&bytes::Bytes::from(heartbeat.to_vec())).expect("parse heartbeat");
        user_logic.handle_rtps_message(receiver).expect("heartbeat is handled");

        let proxies = proxy_state(&order[1]);
        let guard = proxies.lock().unwrap();
        let later = guard.iter().find(|p| p.remote_writer_guid() == writer_guid).unwrap();
        assert_eq!(
            later.expected_sn(),
            first_sn,
            "a reader that never saw count 12 must act on it even after another reader skipped it"
        );
    }

    /// One participant holding two readers of the same remote writer: one listening on `group`,
    /// one served over unicast only.
    struct GroupFixture {
        participant: Arc<Participant>,
        user_logic: UserLogic,
        group: Locator,
        writer_guid: Guid,
        member: Arc<StatefulReader>,
        unicast_only: Arc<StatefulReader>,
    }

    impl GroupFixture {
        fn new(group_octet: u8, writer_key: u8) -> Self {
            let transport: Arc<dyn TransportPlugin> = Arc::new(RecordingTransport {
                sends: Arc::new(Mutex::new(Vec::new())),
                payloads: Arc::new(Mutex::new(Vec::new())),
            });
            let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
            let user_logic = UserLogic::new(participant.clone(), transport);
            participant.set_user_logic(Arc::new(Some(user_logic.clone())));

            let group =
                Locator::from_ip_v4_addr_and_port(&Ipv4Addr::new(239, 255, 0, group_octet), 29151);
            let writer_guid = Guid::new(
                [writer_key; 12],
                EntityId::new([writer_key, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY),
            );
            let new_reader = |key: u8, on_group: bool| {
                let entity_id =
                    EntityId::new([key, 0x00, 0x00], EntityKind::USER_DEFINED_READER_NO_KEY);
                let mut subscription_data = SubscriptionBuiltinTopicData::new(
                    &DataReaderQos::default(),
                    &SubscriberQos::default(),
                    &TopicQos::default(),
                );
                let joined_groups = if on_group { vec![group.clone()] } else { Vec::new() };
                for locator in &joined_groups {
                    subscription_data.add_multicast_locator(locator.clone());
                }
                let reader = Arc::new(StatefulReader::new(
                    Guid::new(participant.guid().prefix(), entity_id),
                    TopicKind::NoKey,
                    ReliabilityQosPolicyKind::Reliable,
                    Vec::new(),
                    joined_groups,
                    entity_id,
                    false,
                    None,
                    None,
                    subscription_data,
                    participant.guid(),
                ));
                reader.matched_writer_add(WriterProxy::new(
                    writer_guid,
                    writer_guid.entity_id(),
                    vec![Locator::from_ip_v4_addr_and_port(&Ipv4Addr::LOCALHOST, 17000)],
                    Vec::new(),
                    0,
                    PublicationBuiltinTopicData::default(),
                    reader.get_update_status_callback(),
                ));
                participant.add_reader("group_fixture_topic", reader.clone());
                reader
            };
            let member = new_reader(0xA1, true);
            let unicast_only = new_reader(0xA2, false);

            Self { participant, user_logic, group, writer_guid, member, unicast_only }
        }

        /// Hand `datagram` to the receive path as if it had arrived on the group's socket.
        fn receive_on_group(&mut self, datagram: &[u8]) {
            let from_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
            let mut receiver = MessageReceiver::new_multicast(
                self.participant.guid().prefix(),
                &from_addr,
                self.group.clone(),
            );
            receiver.init(&bytes::Bytes::from(datagram.to_vec())).expect("parse datagram");
            self.user_logic.handle_multicast_rtps_message(receiver).expect("datagram is handled");
        }

        fn with_proxy<T>(
            &self,
            reader: &StatefulReader,
            f: impl FnOnce(&mut WriterProxy) -> T,
        ) -> T {
            let proxies = reader.writer_proxies();
            let mut guard = proxies.lock().expect("writer proxies lock");
            let proxy = guard
                .iter_mut()
                .find(|proxy| proxy.remote_writer_guid() == self.writer_guid)
                .expect("the writer is matched");
            f(proxy)
        }
    }

    /// A HEARTBEAT_FRAG on the group tells a member which fragments of a sample exist, which is
    /// what it repairs a partly received sample from.
    #[test]
    fn a_heartbeat_frag_on_a_group_reaches_only_the_readers_listening_on_it() {
        let mut fixture = GroupFixture::new(7, 0xD4);

        // No builder exists, since int2DDS never sends one: RTPS header, then a little-endian
        // HEARTBEAT_FRAG for sample 1 announcing 4 fragments, count 1.
        let mut datagram = Vec::new();
        datagram.extend_from_slice(b"RTPS");
        datagram.extend_from_slice(&[2, 5, 0x01, 0x10]);
        datagram.extend_from_slice(&fixture.writer_guid.prefix());
        datagram.extend_from_slice(&[0x13, 0x01]);
        datagram.extend_from_slice(&24u16.to_le_bytes());
        datagram.extend_from_slice(&[0, 0, 0, 0]);
        datagram.extend_from_slice(&[0xD4, 0x00, 0x00, 0x03]);
        datagram.extend_from_slice(&0i32.to_le_bytes());
        datagram.extend_from_slice(&1u32.to_le_bytes());
        datagram.extend_from_slice(&4u32.to_le_bytes());
        datagram.extend_from_slice(&1u32.to_le_bytes());
        fixture.receive_on_group(&datagram);

        assert_eq!(
            fixture.with_proxy(&fixture.member, |proxy| proxy.last_heartbeat_frag_count()),
            Some(1),
            "a reader listening on the group must act on its HEARTBEAT_FRAG"
        );
        assert_eq!(
            fixture.with_proxy(&fixture.unicast_only, |proxy| proxy.last_heartbeat_frag_count()),
            None,
            "a reader that does not listen on the group must not act on its HEARTBEAT_FRAG"
        );
    }

    /// A GAP sent to the group is the only word a member gets that those changes will never
    /// come; without it the member waits on them and holds back everything after.
    #[test]
    fn a_gap_on_a_group_reaches_only_the_readers_listening_on_it() {
        let mut fixture = GroupFixture::new(6, 0xD3);
        let start_sn = SequenceNumber::new(0, 1);
        for reader in [fixture.member.clone(), fixture.unicast_only.clone()] {
            fixture.with_proxy(&reader, |proxy| proxy.set_expected_sn(start_sn));
        }

        let gap = MessageCreator::create_gap_msg_consecutive(
            fixture.writer_guid,
            fixture.participant.guid(),
            EntityId::UNKNOWN,
            fixture.writer_guid.entity_id(),
            start_sn,
            SequenceNumber::new(0, 2),
            None,
        )
        .expect("gap message");
        fixture.receive_on_group(&gap);

        assert_eq!(
            fixture.with_proxy(&fixture.member, |proxy| proxy.expected_sn()),
            SequenceNumber::new(0, 3),
            "a reader listening on the group must move past the changes the GAP rules out"
        );
        assert_eq!(
            fixture.with_proxy(&fixture.unicast_only, |proxy| proxy.expected_sn()),
            start_sn,
            "a reader that does not listen on the group must not act on its GAP"
        );
    }

    /// Other vendors send HEARTBEATs to the group their readers advertise. A group member that
    /// ignores them never learns where the writer starts, and holds every DATA undelivered.
    #[test]
    fn a_heartbeat_on_a_group_reaches_only_the_readers_listening_on_it() {
        let mut fixture = GroupFixture::new(5, 0xD1);
        let first_sn = SequenceNumber::new(0, 1);

        let heartbeat = MessageCreator::create_heartbeat_message(
            fixture.writer_guid.prefix(),
            fixture.participant.guid().prefix(),
            1,
            EntityId::UNKNOWN,
            fixture.writer_guid.entity_id(),
            first_sn,
            SequenceNumber::new(0, 3),
            false,
            false,
            None,
        )
        .expect("heartbeat message");
        fixture.receive_on_group(&heartbeat);

        assert_eq!(
            fixture.with_proxy(&fixture.member, |proxy| proxy.expected_sn()),
            first_sn,
            "a reader listening on the group must start from the heartbeat's first sequence number"
        );
        assert_eq!(
            fixture.with_proxy(&fixture.unicast_only, |proxy| proxy.expected_sn()),
            SequenceNumber::UNKNOWN,
            "a reader that does not listen on the group must not act on its heartbeat"
        );
    }

    /// A writer whose matched readers all listen on one group, one remote participant per
    /// reader so each also has a unicast locator of its own. `reliabilities[i]` is reader i's
    /// reliability.
    #[allow(clippy::type_complexity)]
    fn group_writer(
        reliabilities: &[bool],
        disable_piggyback_heartbeat: bool,
    ) -> (Arc<Participant>, UserLogic, Arc<DatagramRecorder>, Arc<StatefulWriter>, Locator, Vec<Guid>)
    {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let recorder = Arc::new(DatagramRecorder::default());
        let transport: Arc<dyn TransportPlugin> = recorder.clone();
        let user_logic = UserLogic::new(participant.clone(), transport);
        participant.set_user_logic(Arc::new(Some(user_logic.clone())));

        let writer_entity_id =
            EntityId::new([0x30, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY);
        let writer_qos = crate::publication::qos::DataWriterQos {
            writer_reliability_extension:
                crate::infrastructure::qos_policy::WriterReliabilityExtensionQosPolicy {
                    disable_piggyback_heartbeat,
                    ..crate::infrastructure::qos_policy::WriterReliabilityExtensionQosPolicy::DEFAULT
                },
            ..Default::default()
        };
        let topic_data = PublicationBuiltinTopicData::new(
            &writer_qos,
            &crate::publication::qos::PublisherQos::default(),
            &crate::topic::qos::TopicQos::default(),
        );
        let writer = Arc::new(StatefulWriter::new(
            Guid::new(participant.guid().prefix(), writer_entity_id),
            Vec::new(),
            Vec::new(),
            ReliabilityQosPolicyKind::Reliable,
            TopicKind::NoKey,
            writer_entity_id,
            -1,
            None,
            topic_data,
            Weak::new(),
        ));

        let group = Locator::from_ip_v4_addr_and_port(&Ipv4Addr::new(239, 255, 0, 31), 29151);
        let mut reader_guids = Vec::new();
        for (index, &is_reliable) in reliabilities.iter().enumerate() {
            let mut reader_qos = DataReaderQos::default();
            reader_qos.reliability.kind = if is_reliable {
                ReliabilityQosPolicyKind::Reliable
            } else {
                ReliabilityQosPolicyKind::BestEffort
            };
            let mut subscription = SubscriptionBuiltinTopicData::new(
                &reader_qos,
                &SubscriberQos::default(),
                &TopicQos::default(),
            );
            subscription.add_multicast_locator(group.clone());

            let reader_guid = Guid::new(
                [0xE0 + index as u8; 12],
                EntityId::new([0x40, 0x00, 0x00], EntityKind::USER_DEFINED_READER_NO_KEY),
            );
            writer.matched_reader_add(ReaderProxy::new(
                reader_guid,
                EntityId::UNKNOWN,
                vec![Locator::from_ip(Ipv4Addr::new(127, 0, 0, index as u8 + 1), 7411)],
                Vec::new(),
                SequenceNumber::new(0, 0),
                SequenceNumber::new(0, 0),
                false,
                true,
                subscription,
                SequenceNumber::new(0, 0),
            ));
            reader_guids.push(reader_guid);
        }

        participant.add_writer("group_writer_topic", writer.clone()).unwrap();
        (participant, user_logic, recorder, writer, group, reader_guids)
    }

    fn stage_small_sample(writer: &Arc<StatefulWriter>, n: u32) {
        let change = CacheChange::new(
            ChangeKind::Alive,
            writer.guid(),
            InstanceHandle::NIL,
            SequenceNumber::new(0, n),
            vec![0x5A; 64],
            None,
        );
        writer
            .writer_cache()
            .lock()
            .unwrap()
            .add_change(Arc::new(change), writer.as_ref())
            .unwrap();
    }

    fn is_first_heartbeat_sent(writer: &StatefulWriter, reader_guid: Guid) -> bool {
        let proxies = writer.reader_proxies();
        let guard = proxies.lock().unwrap();
        guard
            .iter()
            .find(|proxy| proxy.remote_reader_guid() == reader_guid)
            .expect("the reader is matched")
            .is_first_hb_sent()
    }

    /// The group datagram itself carries the heartbeat, so the members need no unicast one.
    #[test]
    fn a_group_send_with_a_reliable_member_piggybacks_its_heartbeat() {
        let (_participant, user_logic, recorder, writer, group, readers) =
            group_writer(&[true, false], false);
        stage_small_sample(&writer, 1);
        let count_before = writer.heartbeat_count();

        let sent = first_transmission(&user_logic, &writer, &recorder);

        assert_eq!(sent.len(), 1, "one sample to one group is one datagram: {sent:?}");
        assert_eq!(sent[0].locator, group, "the sample went somewhere other than the group");
        assert!(sent[0].carries_heartbeat, "the group DATA did not carry the heartbeat");
        assert_eq!(sent[0].heartbeat_first_sn, Some(1));
        assert_eq!(sent[0].heartbeat_last_sn, Some(1));
        assert_eq!(
            writer.heartbeat_count(),
            count_before + 1,
            "one heartbeat sent, one count used"
        );
        assert!(
            is_first_heartbeat_sent(&writer, readers[0]),
            "the reliable member was told nothing about the heartbeat it was sent"
        );
        assert!(
            !is_first_heartbeat_sent(&writer, readers[1]),
            "a best-effort member does not take part in the heartbeat exchange"
        );
    }

    #[test]
    fn a_group_send_with_only_best_effort_members_carries_no_heartbeat() {
        let (_participant, user_logic, recorder, writer, group, _) =
            group_writer(&[false, false], false);
        stage_small_sample(&writer, 1);

        let sent = first_transmission(&user_logic, &writer, &recorder);

        assert_eq!(sent.len(), 1, "one sample to one group is one datagram: {sent:?}");
        assert_eq!(sent[0].locator, group);
        assert!(!sent[0].carries_heartbeat, "no member would answer this heartbeat");
    }

    /// With piggybacking disabled the group, like a unicast reader, waits for the periodic
    /// heartbeat.
    #[test]
    fn a_group_send_with_piggyback_disabled_carries_no_heartbeat() {
        let (_participant, user_logic, recorder, writer, group, readers) =
            group_writer(&[true, true], true);
        stage_small_sample(&writer, 1);

        let sent = first_transmission(&user_logic, &writer, &recorder);

        assert_eq!(
            sent.len(),
            1,
            "a unicast heartbeat went out alongside the group DATA: {sent:?}"
        );
        assert_eq!(sent[0].locator, group);
        assert!(!sent[0].carries_heartbeat, "the writer disabled piggybacked heartbeats");
        assert!(!is_first_heartbeat_sent(&writer, readers[0]));
    }

    #[test]
    fn a_fragmented_group_send_carries_the_heartbeat_on_its_last_fragment_only() {
        let (_participant, user_logic, recorder, writer, group, _) =
            group_writer(&[true, true], false);
        stage_fragmented_sample(&writer, 200 * 1024);

        let sent = first_transmission(&user_logic, &writer, &recorder);

        assert!(sent.len() > 1, "the sample did not span several datagrams: {sent:?}");
        assert!(
            sent.iter().all(|datagram| datagram.locator == group),
            "a datagram left the group, so a member was served over unicast: {sent:?}"
        );
        assert_datagrams_tile(&sent, "group burst");
        let heartbeats = sent.iter().filter(|datagram| datagram.carries_heartbeat).count();
        assert_eq!(heartbeats, 1, "{heartbeats} heartbeats in one burst, expected one");
        assert!(
            sent.last().unwrap().carries_heartbeat,
            "the heartbeat did not ride the last fragment"
        );
    }

    /// A peer that validates the sequence number set drops a base below 1 as malformed, so the
    /// writer never answers and a reader with nothing heard yet has no heartbeat to start from.
    #[test]
    fn a_user_data_preemptive_acknack_carries_a_valid_base() {
        let (participant, user_logic, reader, writer_guid, _, _, payloads) =
            reader_recording_nack_frags(ReaderReliabilityExtensionQosPolicy::DEFAULT);
        {
            let proxies = reader.writer_proxies();
            let mut guard = proxies.lock().expect("writer proxies lock");
            guard
                .iter_mut()
                .find(|proxy| proxy.remote_writer_guid() == writer_guid)
                .expect("the writer is matched")
                .set_expected_sn(SequenceNumber::UNKNOWN);
        }

        user_logic
            .send_acknacks(&[PendingAckNack {
                reader_id: reader.guid().entity_id(),
                remote_writer_guid: writer_guid,
                final_flag: false,
                is_preemptive: true,
            }])
            .expect("the preemptive ACKNACK is sent");

        let from_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
        let mut acknacks = Vec::new();
        for payload in payloads.lock().unwrap().iter() {
            let mut receiver = MessageReceiver::new(participant.guid().prefix(), &from_addr);
            let message = receiver.init(&bytes::Bytes::from(payload.clone())).unwrap();
            for submessage in &message.submessages {
                if let crate::rtps::messages::submessage_body::SubmessageBody::AckNack(acknack) =
                    &submessage.body
                {
                    acknacks.push((
                        acknack.reader_sn_state.bitmap_base().to_i64(),
                        acknack.reader_sn_state.num_bits(),
                        submessage.header.final_flag().unwrap_or(false),
                    ));
                }
            }
        }

        assert_eq!(acknacks.len(), 1, "exactly one preemptive ACKNACK goes out");
        let (bitmap_base, num_bits, final_flag) = acknacks[0];
        assert!(bitmap_base >= 1, "bitmapBase {bitmap_base} is not a valid sequence number set");
        assert_eq!(num_bits, 0, "a preemptive ACKNACK asks for nothing");
        assert!(!final_flag, "the missing final flag is what marks it preemptive");
    }

    /// The writer sequence number of every NACK_FRAG in `payloads`, in send order.
    fn nack_frag_sns(payloads: &Mutex<Vec<Vec<u8>>>, local_prefix: GuidPrefix) -> Vec<i64> {
        let from_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
        let mut sns = Vec::new();
        for payload in payloads.lock().unwrap().iter() {
            let mut receiver = MessageReceiver::new(local_prefix, &from_addr);
            let message = receiver.init(&bytes::Bytes::from(payload.clone())).unwrap();
            for submessage in &message.submessages {
                if let crate::rtps::messages::submessage_body::SubmessageBody::NackFrag(nack_frag) =
                    &submessage.body
                {
                    sns.push(nack_frag.writer_sn.to_i64());
                }
            }
        }
        sns
    }

    fn heartbeat_for(
        user_logic: &mut UserLogic,
        writer_guid: Guid,
        reader_id: EntityId,
        first: i64,
        last: i64,
        count: u32,
    ) {
        let heartbeat = Heartbeat::new(
            reader_id,
            writer_guid.entity_id(),
            SequenceNumber::from_i64(first),
            SequenceNumber::from_i64(last),
            count,
            None,
        );
        let rtps_header = Header::new(writer_guid.prefix());
        let submessage_header = SubmessageHeader::new(SubmessageId::HEARTBEAT, 0, 0);
        user_logic
            .handle_heartbeat_message(&rtps_header, &submessage_header, &heartbeat)
            .expect("heartbeat handling must not error");
    }

    fn wait_for_nack_frags(payloads: &Mutex<Vec<Vec<u8>>>, prefix: GuidPrefix, n: usize) {
        let deadline = Instant::now() + Duration::from_millis(500);
        while nack_frag_sns(payloads, prefix).len() < n && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
    }

    /// A HEARTBEAT_FRAG only says which fragments the writer has sent so far. Asking past its
    /// lastFragmentNum requests fragments still on their way, and the writer sends them twice.
    #[test]
    fn a_heartbeat_frag_asks_only_for_fragments_up_to_its_last_fragment_num() {
        let (participant, mut user_logic, reader, writer_guid, sn, _, payloads) =
            reader_recording_nack_frags(ReaderReliabilityExtensionQosPolicy::DEFAULT);
        let prefix = participant.guid().prefix();
        let reader_id = reader.guid().entity_id();

        // Fragment 1 of the 4-fragment sample arrives; fragment 2 does not.
        feed_fragment(&mut user_logic, prefix, writer_guid, sn, reader_id, 1, 1, vec![1; 4]);

        let heartbeat_frag = HeartbeatFrag {
            reader_id,
            writer_id: writer_guid.entity_id(),
            writer_sn: sn,
            last_fragment_num: 2,
            count: 1,
        };
        user_logic
            .handle_heartbeatfrag_message(&Header::new(writer_guid.prefix()), &heartbeat_frag)
            .expect("HEARTBEAT_FRAG handling must not error");

        let from_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
        let mut requested: Vec<u32> = Vec::new();
        for payload in payloads.lock().unwrap().iter() {
            let mut receiver = MessageReceiver::new(prefix, &from_addr);
            let message = receiver.init(&bytes::Bytes::from(payload.clone())).unwrap();
            for submessage in &message.submessages {
                if let crate::rtps::messages::submessage_body::SubmessageBody::NackFrag(nack_frag) =
                    &submessage.body
                {
                    requested.extend(nack_frag.fragment_number_state.extract_numbers());
                }
            }
        }

        assert_eq!(
            requested,
            vec![2],
            "the reader must ask only for the missing fragments the HEARTBEAT_FRAG announced"
        );
    }

    /// The oldest incomplete sample is the one the writer drops next; asking only for it failed.
    #[test]
    fn every_incomplete_sample_a_heartbeat_covers_is_asked_for() {
        // Long enough that a legitimate retry cannot land inside the test and skew the count.
        let qos = ReaderReliabilityExtensionQosPolicy {
            nack_frag_retry_delay: DcpsDuration::from_millis(30_000),
            ..ReaderReliabilityExtensionQosPolicy::DEFAULT
        };
        let (participant, mut user_logic, reader, writer_guid, _, _, payloads) =
            reader_recording_nack_frags(qos);
        let prefix = participant.guid().prefix();
        let reader_id = reader.guid().entity_id();
        for sn in 1..=2 {
            let sn = SequenceNumber::from_i64(sn);
            feed_fragment(&mut user_logic, prefix, writer_guid, sn, reader_id, 1, 1, vec![1; 4]);
        }

        heartbeat_for(&mut user_logic, writer_guid, reader_id, 1, 2, 1);
        wait_for_nack_frags(&payloads, prefix, 2);

        let mut asked = nack_frag_sns(&payloads, prefix);
        asked.sort_unstable();
        assert_eq!(asked, vec![1, 2]);
        if let Ok(handler) = TimerHandler::get_instance(prefix).lock() {
            handler.terminate();
        }
    }

    /// A sample past the heartbeat's `last_sn` may still be arriving; asking for its "missing"
    /// fragments would pull down fragments already in flight.
    #[test]
    fn a_sample_past_the_heartbeat_is_not_asked_for() {
        // Long enough that a legitimate retry cannot land inside the test and skew the count.
        let qos = ReaderReliabilityExtensionQosPolicy {
            nack_frag_retry_delay: DcpsDuration::from_millis(30_000),
            ..ReaderReliabilityExtensionQosPolicy::DEFAULT
        };
        let (participant, mut user_logic, reader, writer_guid, _, _, payloads) =
            reader_recording_nack_frags(qos);
        let prefix = participant.guid().prefix();
        let reader_id = reader.guid().entity_id();
        for sn in 1..=2 {
            let sn = SequenceNumber::from_i64(sn);
            feed_fragment(&mut user_logic, prefix, writer_guid, sn, reader_id, 1, 1, vec![1; 4]);
        }

        heartbeat_for(&mut user_logic, writer_guid, reader_id, 1, 1, 1);
        wait_for_nack_frags(&payloads, prefix, 1);
        thread::sleep(Duration::from_millis(50));

        assert_eq!(nack_frag_sns(&payloads, prefix), vec![1]);
        if let Ok(handler) = TimerHandler::get_instance(prefix).lock() {
            handler.terminate();
        }
    }

    /// One heartbeat rides on every sample, so without a per-sample interval each would re-ask
    /// for fragments whose repair is already on the wire.
    #[test]
    fn back_to_back_heartbeats_ask_for_a_sample_once_per_retry_delay() {
        // Long enough that the test cannot outlast it and see a legitimate retry.
        let qos = ReaderReliabilityExtensionQosPolicy {
            nack_frag_retry_delay: DcpsDuration::from_millis(30_000),
            ..ReaderReliabilityExtensionQosPolicy::DEFAULT
        };
        let (participant, mut user_logic, reader, writer_guid, _, _, payloads) =
            reader_recording_nack_frags(qos);
        let prefix = participant.guid().prefix();
        let reader_id = reader.guid().entity_id();
        let sn = SequenceNumber::from_i64(1);
        feed_fragment(&mut user_logic, prefix, writer_guid, sn, reader_id, 1, 1, vec![1; 4]);

        for count in 1..=5 {
            heartbeat_for(&mut user_logic, writer_guid, reader_id, 1, 1, count);
            thread::sleep(Duration::from_millis(10));
        }
        wait_for_nack_frags(&payloads, prefix, 1);
        thread::sleep(Duration::from_millis(30));

        assert_eq!(nack_frag_sns(&payloads, prefix), vec![1]);
        if let Ok(handler) = TimerHandler::get_instance(prefix).lock() {
            handler.terminate();
        }
    }

    /// Feeds 1 of 4 fragments, then a heartbeat covering `sn`, which arms the NACK_FRAG chain
    /// exactly as a real incomplete-sample repair would. The other 3 fragments never arrive, so
    /// the chain runs to its own budget instead of stopping early.
    fn arm_nack_frag_chain(
        user_logic: &mut UserLogic,
        prefix: GuidPrefix,
        writer_guid: Guid,
        reader_id: EntityId,
        sn: SequenceNumber,
    ) {
        feed_fragment(user_logic, prefix, writer_guid, sn, reader_id, 1, 1, vec![1, 1, 1, 1]);
        let heartbeat = Heartbeat::new(reader_id, writer_guid.entity_id(), sn, sn, 1, None);
        let rtps_header = Header::new(writer_guid.prefix());
        let submessage_header = SubmessageHeader::new(SubmessageId::HEARTBEAT, 0, 0);
        user_logic
            .handle_heartbeat_message(&rtps_header, &submessage_header, &heartbeat)
            .expect("heartbeat handling must not error");
    }

    #[test]
    fn nack_frag_response_delay_from_qos_gates_the_first_repair_request() {
        let qos = ReaderReliabilityExtensionQosPolicy {
            nack_frag_response_delay: DcpsDuration::from_millis(500),
            ..ReaderReliabilityExtensionQosPolicy::DEFAULT
        };
        let (participant, mut user_logic, reader, writer_guid, sn, sends) =
            reader_with_nack_frag_qos(qos);
        let prefix = participant.guid().prefix();
        let reader_id = reader.guid().entity_id();

        arm_nack_frag_chain(&mut user_logic, prefix, writer_guid, reader_id, sn);

        // The old hardcoded response delay was 80ms; a 500ms QoS delay must still be silent
        // well past that.
        thread::sleep(Duration::from_millis(250));
        assert_eq!(
            sends.lock().unwrap().len(),
            0,
            "fired before its QoS-configured response delay"
        );

        let deadline = Instant::now() + Duration::from_secs(1);
        while sends.lock().unwrap().is_empty() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            sends.lock().unwrap().len(),
            1,
            "never fired even after its QoS response delay elapsed"
        );

        if let Ok(handler) = TimerHandler::get_instance(prefix).lock() {
            handler.terminate();
        }
    }

    #[test]
    fn nack_frag_retry_interval_and_budget_come_from_the_request_not_a_const() {
        let qos = ReaderReliabilityExtensionQosPolicy {
            nack_frag_response_delay: DcpsDuration::from_millis(20),
            nack_frag_retry_delay: DcpsDuration::from_millis(40),
            nack_frag_max_retries: 6,
            ..ReaderReliabilityExtensionQosPolicy::DEFAULT
        };
        let (participant, mut user_logic, reader, writer_guid, sn, sends) =
            reader_with_nack_frag_qos(qos);
        let prefix = participant.guid().prefix();
        let reader_id = reader.guid().entity_id();

        arm_nack_frag_chain(&mut user_logic, prefix, writer_guid, reader_id, sn);

        // 1 initial request plus 6 retries, 40ms apart, complete by ~260ms. At the old
        // hardcoded 200ms retry this window would see at most 5 -- nowhere near the budget of 7.
        let deadline = Instant::now() + Duration::from_millis(900);
        while sends.lock().unwrap().len() < 7 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            sends.lock().unwrap().len(),
            7,
            "the retry chain did not complete at its QoS-configured interval and budget"
        );

        // The budget must actually stop the chain, not just space it out.
        thread::sleep(Duration::from_millis(300));
        assert_eq!(sends.lock().unwrap().len(), 7, "kept retrying past its QoS-configured budget");

        if let Ok(handler) = TimerHandler::get_instance(prefix).lock() {
            handler.terminate();
        }
    }

    /// A window's heartbeat is the reader's only trigger for the next round, so losing one leaves
    /// the reader with nothing to react to. The self-re-arming retry is what recovers it, and
    /// that is why the retry pair stays non-zero while the response delay goes to zero.
    ///
    /// The lost heartbeat here is the one that never arrives: exactly one is delivered, and the
    /// remaining fragments are withheld until the retry has been observed on the wire. If the
    /// chain did not re-arm there would be no second request and the sample would never be asked
    /// for again.
    #[test]
    fn a_lost_window_heartbeat_is_recovered_by_the_retry_chain() {
        let qos = ReaderReliabilityExtensionQosPolicy {
            // Default response delay, i.e. zero: the first request answers the one heartbeat that
            // did arrive. A short retry so the test does not sit through the 200ms default.
            // `DEFAULT` and not `default()`, which reads process-global env that sibling tests
            // in this binary set and clear around themselves.
            nack_frag_retry_delay: DcpsDuration::from_millis(40),
            nack_frag_max_retries: 3,
            ..ReaderReliabilityExtensionQosPolicy::DEFAULT
        };
        let (participant, mut user_logic, reader, writer_guid, sn, sends) =
            reader_with_nack_frag_qos(qos);
        let prefix = participant.guid().prefix();
        let reader_id = reader.guid().entity_id();

        let armed_at = Instant::now();
        arm_nack_frag_chain(&mut user_logic, prefix, writer_guid, reader_id, sn);

        // The window's own heartbeat is answered at once. 30ms is well inside the 80ms the
        // response delay used to cost and well outside the timer hop this actually takes.
        let deadline = armed_at + Duration::from_millis(30);
        while sends.lock().unwrap().is_empty() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            sends.lock().unwrap().len(),
            1,
            "the request for the window that did arrive was still waiting out a response delay"
        );

        // From here no heartbeat ever arrives again: this is the lost one. Only the retry chain
        // can produce another request.
        let deadline = Instant::now() + Duration::from_millis(500);
        while sends.lock().unwrap().len() < 2 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        assert!(
            sends.lock().unwrap().len() >= 2,
            "no request followed the lost heartbeat, so the reader was stranded for good"
        );

        // The writer answers that retry with the rest of the sample, which now completes without
        // any further heartbeat.
        feed_fragment(&mut user_logic, prefix, writer_guid, sn, reader_id, 2, 1, vec![2, 2, 2, 2]);
        feed_fragment(&mut user_logic, prefix, writer_guid, sn, reader_id, 3, 1, vec![3, 3, 3, 3]);
        feed_fragment(&mut user_logic, prefix, writer_guid, sn, reader_id, 4, 1, vec![4, 4, 4, 4]);

        assert_eq!(
            held_sample(&reader, writer_guid, sn),
            Some(whole_sample()),
            "the sample did not complete after the retry recovered the lost heartbeat"
        );

        if let Ok(handler) = TimerHandler::get_instance(prefix).lock() {
            handler.terminate();
        }
    }

    //-------------------------------------------------------------------------------------
    // The window carried across send calls, so a peer's one receive buffer is not committed
    // once per call.
    //-------------------------------------------------------------------------------------

    #[test]
    fn a_charge_still_counts_just_before_the_backstop() {
        let now = Instant::now();
        let since = now - (SEND_CREDIT_BACKSTOP - Duration::from_millis(1));
        assert_eq!(carried_spend(4096, since, now, SEND_CREDIT_BACKSTOP), 4096);
    }

    #[test]
    fn a_charge_stops_counting_once_the_backstop_has_passed() {
        let now = Instant::now();
        let since = now - SEND_CREDIT_BACKSTOP;
        assert_eq!(
            carried_spend(4096, since, now, SEND_CREDIT_BACKSTOP),
            0,
            "a peer that never answers would hold the window shut for good"
        );
    }

    /// A second writer on the same participant, matched to the same remote participant as
    /// `windowed_writer`'s. Both therefore aim at one peer socket, which is the whole point.
    fn second_writer_to_the_same_peer(
        participant: &Arc<Participant>,
        remote_prefix: GuidPrefix,
    ) -> Arc<StatefulWriter> {
        second_writer_with_reliability(participant, remote_prefix, true)
    }

    fn second_writer_with_reliability(
        participant: &Arc<Participant>,
        remote_prefix: GuidPrefix,
        reliable: bool,
    ) -> Arc<StatefulWriter> {
        let writer_entity_id =
            EntityId::new([0x11, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY);
        let writer = Arc::new(StatefulWriter::new(
            Guid::new(participant.guid().prefix(), writer_entity_id),
            Vec::new(),
            Vec::new(),
            ReliabilityQosPolicyKind::Reliable,
            TopicKind::NoKey,
            writer_entity_id,
            -1,
            None,
            PublicationBuiltinTopicData::default(),
            Weak::new(),
        ));
        writer.matched_reader_add(ReaderProxy::new(
            Guid::new(
                remote_prefix,
                EntityId::new([0x21, 0x00, 0x00], EntityKind::USER_DEFINED_READER_NO_KEY),
            ),
            EntityId::UNKNOWN,
            vec![Locator::from_ip(Ipv4Addr::new(127, 0, 0, 1), 7411)],
            Vec::new(),
            SequenceNumber::new(0, 0),
            SequenceNumber::new(0, 0),
            false,
            true,
            if reliable {
                SubscriptionBuiltinTopicData::builtin_reliable()
            } else {
                SubscriptionBuiltinTopicData::default()
            },
            SequenceNumber::new(0, 0),
        ));
        participant.add_writer("window_test_topic_b", writer.clone()).unwrap();
        writer
    }

    #[test]
    fn two_writers_aiming_at_one_peer_share_that_peer_s_window() {
        const ADVERTISED: usize = 300_000;
        let window = receive_window_bytes(Some(ADVERTISED), None);
        let (participant, user_logic, recorder, writer_a, remote_prefix) =
            windowed_writer(1, 1, Some(ADVERTISED));
        let writer_b = second_writer_to_the_same_peer(&participant, remote_prefix);

        // Large enough that either writer alone would fill the window.
        stage_fragmented_sample(&writer_a, ADVERTISED);
        stage_fragmented_sample(&writer_b, ADVERTISED);

        let round_a = first_transmission(&user_logic, &writer_a, &recorder);
        let round_b = first_transmission(&user_logic, &writer_b, &recorder);

        assert_one_window(&round_a, window, "writer A");
        assert!(
            !round_b.is_empty(),
            "writer B sent nothing; at_least_one must still let a datagram through"
        );

        let charged: usize =
            round_a.iter().chain(round_b.iter()).map(|d| d.wire_bytes).sum::<usize>();
        let floor: usize = round_b.first().map(|d| d.wire_bytes).unwrap_or(0);
        assert!(
            charged <= window + floor,
            "two writers charged {charged} bytes into one {window}-byte window; the peer's \
             socket sees the sum, so each send call opening a fresh window overruns it"
        );
    }

    #[test]
    fn a_peer_that_answers_gets_its_window_back() {
        const ADVERTISED: usize = 300_000;
        let window = receive_window_bytes(Some(ADVERTISED), None);
        let (participant, user_logic, recorder, writer_a, remote_prefix) =
            windowed_writer(1, 1, Some(ADVERTISED));
        let writer_b = second_writer_to_the_same_peer(&participant, remote_prefix);

        stage_fragmented_sample(&writer_a, ADVERTISED);
        stage_fragmented_sample(&writer_b, ADVERTISED);

        let _ = first_transmission(&user_logic, &writer_a, &recorder);
        user_logic.release_send_credit(remote_prefix);
        let round_b = first_transmission(&user_logic, &writer_b, &recorder);

        assert_one_window(&round_b, window, "writer B after the peer answered");
        let charged: usize = round_b.iter().map(|d| d.wire_bytes).sum();
        assert!(
            charged > window / 2,
            "writer B got only {charged} of {window} bytes back; an answered peer has drained \
             what was charged and the next writer must see a whole window"
        );
    }

    /// A best-effort reader never answers, and the writer never heartbeats at it, so nothing
    /// would ever release a charge made on its behalf. Carrying one would throttle every later
    /// best-effort send to a single datagram until the backstop, turning a stream that used to
    /// deliver every sample into one sample per backstop period -- and best-effort has no repair
    /// path to recover the rest.
    #[test]
    fn a_best_effort_burst_is_not_throttled_by_an_earlier_one() {
        const ADVERTISED: usize = 300_000;
        let window = receive_window_bytes(Some(ADVERTISED), None);
        let (participant, user_logic, recorder, writer_a, remote_prefix) =
            windowed_writer(1, 1, Some(ADVERTISED));
        let writer_b = second_writer_with_reliability(&participant, remote_prefix, false);

        stage_fragmented_sample(&writer_a, ADVERTISED);
        stage_fragmented_sample(&writer_b, ADVERTISED);

        let _ = first_transmission(&user_logic, &writer_a, &recorder);
        let round_b = first_transmission(&user_logic, &writer_b, &recorder);

        let charged: usize = round_b.iter().map(|d| d.wire_bytes).sum();
        assert!(
            charged > window / 2,
            "a best-effort burst got only {charged} of {window} bytes; nothing will ever release \
             the charge that took the rest, so this sample is silently truncated"
        );
    }

    #[test]
    fn a_builtin_writer_does_not_draw_on_the_shared_budget() {
        let (participant, user_logic, _recorder, _writer, remote_prefix) =
            windowed_writer(1, 1, Some(300_000));
        let builtin_entity_id = EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER;
        let builtin = Arc::new(StatefulWriter::new(
            Guid::new(participant.guid().prefix(), builtin_entity_id),
            Vec::new(),
            Vec::new(),
            ReliabilityQosPolicyKind::Reliable,
            TopicKind::NoKey,
            builtin_entity_id,
            -1,
            None,
            PublicationBuiltinTopicData::default(),
            Weak::new(),
        ));

        assert!(
            user_logic.shared_send_credit(&builtin).is_none(),
            "discovery must not queue behind a user writer's burst"
        );

        let mut windows = SendWindows::new(&NullTransport, user_logic.shared_send_credit(&builtin));
        windows.remaining(&participant, remote_prefix, true);
        windows.charge(remote_prefix, 100_000, true);
        assert!(
            user_logic.send_credit.get(&remote_prefix).is_none(),
            "a builtin writer's send left a charge on the shared budget"
        );
    }

    /// `INT2DDS_ENABLE_SEND_WINDOW=false`. The field is set directly rather than through the env,
    /// because other tests in this binary assert exact window sizes against the same process env.
    #[test]
    fn a_disabled_window_returns_the_plan_untouched_and_records_no_charge() {
        let (participant, user_logic, _recorder, writer, remote_prefix) =
            windowed_writer(1, 1, Some(300_000));

        let mut windows = SendWindows::new(&NullTransport, user_logic.shared_send_credit(&writer));
        windows.is_enabled = false;

        // Far past what a 300_000-byte peer buffer would ever admit, and several runs so the
        // heartbeat flag sits on the final chunk of the final run rather than on a lone entry.
        let plan = fragment_send_plan(&[(1, 300), (700, 200), (1400, 61)], fpm(10));

        let bounded = windows.bound_plan_to_window(
            &participant,
            remote_prefix,
            true,
            plan.clone(),
            WINDOW_TEST_FRAG_SIZE,
            1024 * 1024,
            4,
            true,
        );

        assert_eq!(bounded, plan, "a disabled window must hand the plan back as it came");
        assert!(
            user_logic.send_credit.get(&remote_prefix).is_none(),
            "a disabled window left a charge on the shared budget"
        );
    }

    const GROUP_TEST_TOPIC: &str = "group_gate_test_topic";

    fn group_publisher_guid(prefix: GuidPrefix) -> Guid {
        Guid::new(prefix, EntityId::new([0x0A, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_GROUP))
    }

    // One GROUP access scope reader matched to one writer of one remote Publisher, with the
    // writer discovered so the announced writerSet can match, and its proxy primed so samples
    // deliver on arrival instead of buffering.
    fn group_reader_with_one_matched_writer(
    ) -> (Arc<Participant>, UserLogic, Arc<StatefulReader>, Guid, GroupDigest) {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let transport: Arc<dyn TransportPlugin> = Arc::new(NullTransport);
        let user_logic = UserLogic::new(participant.clone(), transport);
        participant.set_user_logic(Arc::new(Some(user_logic.clone())));

        let writer_guid = Guid::new(
            [0xD0; 12],
            EntityId::new([0x01, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY),
        );
        let publisher_guid = group_publisher_guid(writer_guid.prefix());

        // What `discovered_writer_set` hashes, and therefore what a Heartbeat's writerSet has
        // to equal for condition b to hold.
        let mut publication = PublicationBuiltinTopicData::default();
        publication.set_endpoint_guid(writer_guid);
        publication.set_group_guid(publisher_guid);
        participant
            .remote_publications()
            .entry(GROUP_TEST_TOPIC.to_string())
            .or_default()
            .insert(writer_guid, publication.clone());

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
        subscriber_history_cache
            .lock()
            .expect("subscriber history cache lock")
            .add_matched_writer(reader_entity_id, writer_guid, publisher_guid)
            .expect("writer announced a Publisher");
        reader.set_subscriber_history_cache(subscriber_history_cache);

        reader.matched_writer_add(WriterProxy::new(
            writer_guid,
            publisher_guid.entity_id(),
            Vec::new(),
            Vec::new(),
            0,
            publication,
            reader.get_update_status_callback(),
        ));
        let proxies = reader.writer_proxies();
        let mut guard = proxies.lock().expect("writer proxies lock");
        if let Some(proxy) = guard.iter_mut().find(|p| p.remote_writer_guid() == writer_guid) {
            proxy.set_expected_sn(SequenceNumber::new(0, 1));
        }
        drop(guard);
        participant.add_reader(GROUP_TEST_TOPIC, reader.clone());

        let discovered_writer_set = GroupDigest::from_entity_ids(&[writer_guid.entity_id()]);

        (participant, user_logic, reader, writer_guid, discovered_writer_set)
    }

    fn feed_group_data(
        user_logic: &mut UserLogic,
        participant_prefix: GuidPrefix,
        writer_guid: Guid,
        sequence_number: i64,
        group_seq_num: i64,
    ) {
        let mut inline_qos = ParameterList::default();
        inline_qos.set_group_seq_num(SequenceNumber::from_i64(group_seq_num));

        feed_data(user_logic, participant_prefix, writer_guid, sequence_number, inline_qos);
    }

    fn feed_data(
        user_logic: &mut UserLogic,
        participant_prefix: GuidPrefix,
        writer_guid: Guid,
        sequence_number: i64,
        inline_qos: ParameterList,
    ) {
        let mut data = Data::new(
            EntityId::UNKNOWN,
            writer_guid.entity_id(),
            SequenceNumber::from_i64(sequence_number),
        );
        data.set_inline_qos_list(inline_qos);
        data.add_serialized_data(SubmessagePayload::Owned(bytes::Bytes::from(vec![0u8; 4])));

        let rtps_header = Header::new(writer_guid.prefix());
        let submessage_header = SubmessageHeader::new(SubmessageId::DATA, 0, 0);
        let from_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
        let mut message_receiver = MessageReceiver::new(participant_prefix, &from_addr);
        let ts_header = SubmessageHeader::new(SubmessageId::INFO_TS, 0, 0);
        message_receiver.from_timestamp(&ts_header, &InfoTimestamp::new(Utc::now()));

        user_logic
            .handle_data_message(&rtps_header, &submessage_header, &data, &message_receiver)
            .expect("handle_data_message must not error");
    }

    fn feed_group_heartbeat(
        user_logic: &mut UserLogic,
        writer_guid: Guid,
        first_sn: i64,
        last_sn: i64,
        count: u32,
        group_info: Option<heartbeat::GroupInfo>,
    ) {
        let heartbeat = Heartbeat::new(
            EntityId::UNKNOWN,
            writer_guid.entity_id(),
            SequenceNumber::from_i64(first_sn),
            SequenceNumber::from_i64(last_sn),
            count,
            group_info,
        );
        let rtps_header = Header::new(writer_guid.prefix());
        let submessage_header = SubmessageHeader::new(SubmessageId::HEARTBEAT, 0, 0);

        user_logic
            .handle_heartbeat_message(&rtps_header, &submessage_header, &heartbeat)
            .expect("handle_heartbeat_message must not error");
    }

    fn group_heartbeat_info(
        current_gsn: i64,
        first_gsn: i64,
        last_gsn: i64,
        writer_set: GroupDigest,
    ) -> heartbeat::GroupInfo {
        heartbeat::GroupInfo {
            current_gsn: SequenceNumber::from_i64(current_gsn),
            first_gsn: SequenceNumber::from_i64(first_gsn),
            last_gsn: SequenceNumber::from_i64(last_gsn),
            writer_set,
            secure_writer_set: GroupDigest::EMPTY,
        }
    }

    fn stored_group_seq_nums(reader: &StatefulReader) -> Vec<i64> {
        reader
            .available_changes()
            .iter()
            .filter_map(|change| change.presentation_info().group_seq_num)
            .map(|group_seq_num| group_seq_num.to_i64())
            .collect()
    }

    // Group sequence number 2 never arrives, so 3 may not be handed over on arrival.
    fn group_reader_with_a_hole_at_two(
    ) -> (Arc<Participant>, UserLogic, Arc<StatefulReader>, Guid, GroupDigest) {
        let (participant, mut user_logic, reader, writer_guid, discovered_writer_set) =
            group_reader_with_one_matched_writer();
        let prefix = participant.guid().prefix();

        feed_group_data(&mut user_logic, prefix, writer_guid, 1, 1);
        feed_group_data(&mut user_logic, prefix, writer_guid, 2, 3);

        (participant, user_logic, reader, writer_guid, discovered_writer_set)
    }

    #[test]
    fn a_group_reader_stores_a_sample_without_a_group_seq_num_on_arrival() {
        let (participant, mut user_logic, reader, writer_guid, _writer_set) =
            group_reader_with_one_matched_writer();

        feed_data(
            &mut user_logic,
            participant.guid().prefix(),
            writer_guid,
            1,
            ParameterList::default(),
        );

        assert_eq!(reader.available_changes().len(), 1);
    }

    #[test]
    fn a_group_reader_holds_a_sample_behind_a_hole() {
        let (_participant, _user_logic, reader, _writer_guid, _writer_set) =
            group_reader_with_a_hole_at_two();

        assert_eq!(stored_group_seq_nums(&reader), vec![1]);
    }

    #[test]
    fn a_heartbeat_covering_the_hole_releases_the_held_sample() {
        let (_participant, mut user_logic, reader, writer_guid, writer_set) =
            group_reader_with_a_hole_at_two();

        // The group reached 3 and this writer never held 2, so nothing will ever fill it.
        feed_group_heartbeat(
            &mut user_logic,
            writer_guid,
            1,
            2,
            1,
            Some(group_heartbeat_info(3, 3, 3, writer_set)),
        );

        assert_eq!(stored_group_seq_nums(&reader), vec![1, 3]);
    }

    #[test]
    fn a_heartbeat_with_a_different_writer_set_keeps_the_sample_held() {
        let (_participant, mut user_logic, reader, writer_guid, _writer_set) =
            group_reader_with_a_hole_at_two();

        // A writer set we did not discover: the Heartbeat does not speak for the whole group.
        let unknown_writer_set = GroupDigest::from_entity_ids(&[EntityId::new(
            [0x09, 0x00, 0x00],
            EntityKind::USER_DEFINED_WRITER_NO_KEY,
        )]);
        feed_group_heartbeat(
            &mut user_logic,
            writer_guid,
            1,
            2,
            1,
            Some(group_heartbeat_info(3, 3, 3, unknown_writer_set)),
        );

        assert_eq!(stored_group_seq_nums(&reader), vec![1]);
    }

    #[test]
    fn a_gap_declaring_the_hole_gone_releases_the_held_sample() {
        let (participant, mut user_logic, reader, writer_guid, writer_set) =
            group_reader_with_one_matched_writer();
        let prefix = participant.guid().prefix();

        // Group sequence number 2 left with the sample that carried writer sequence number 2,
        // so 3 waits behind both holes.
        feed_group_data(&mut user_logic, prefix, writer_guid, 1, 1);
        feed_group_data(&mut user_logic, prefix, writer_guid, 3, 3);

        // Writer sequence number 2 is irrelevant, and the group position it carried is 2.
        let gap = Gap::new(
            EntityId::UNKNOWN,
            writer_guid.entity_id(),
            SequenceNumber::from_i64(2),
            SequenceNumberSet::new_empty_with_base(SequenceNumber::from_i64(3)),
            Some(gap::GroupInfo {
                gap_start_gsn: SequenceNumber::from_i64(2),
                gap_end_gsn: SequenceNumber::from_i64(2),
            }),
            None,
        );
        let rtps_header = Header::new(writer_guid.prefix());
        user_logic
            .handle_gap_message(&rtps_header, &gap)
            .expect("handle_gap_message must not error");

        // The Gap alone states nothing about where the group is, so it takes a Heartbeat too.
        // Its first and last span the hole, so the Gap is the only thing that crosses it.
        feed_group_heartbeat(
            &mut user_logic,
            writer_guid,
            1,
            3,
            1,
            Some(group_heartbeat_info(3, 1, 3, writer_set)),
        );

        assert_eq!(stored_group_seq_nums(&reader), vec![1, 3]);
    }

    // A peer that offers GROUP access scope but sends no group info leaves the gate with no
    // evidence to cross a hole. Whether to break the wait is decided separately.
    #[test]
    fn heartbeats_without_group_info_leave_the_hole_held() {
        let (_participant, mut user_logic, reader, writer_guid, _writer_set) =
            group_reader_with_a_hole_at_two();

        for count in 1..=3 {
            feed_group_heartbeat(&mut user_logic, writer_guid, 1, 2, count, None);
        }

        assert_eq!(stored_group_seq_nums(&reader), vec![1]);
    }
}
