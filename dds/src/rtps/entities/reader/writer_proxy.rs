#![allow(dead_code)]
#![allow(unused_variables)]

use crate::utils::notify::{callback_handle, notify_user};
use std::{
    cmp::{max, min},
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Instant,
};

use log::debug;

use crate::{
    common::builtin::topic::publication_builtin_topic_data::PublicationBuiltinTopicData,
    core::time::Duration,
    infrastructure::status::{StatusInfo, StatusKind},
    rtps::{
        common::{
            entity_id::EntityId,
            guid::Guid,
            locator::Locator,
            sequence::{SequenceNumber, SequenceNumberSet},
        },
        entities::history::cache_change::CacheChange,
        messages::submessages::data_frag::MAX_FRAGMENTS_PER_SAMPLE,
    },
};

#[cfg(feature = "bench-internals")]
pub(super) mod bench_support;
mod change_range_list;

use change_range_list::{ChangeRange, ChangeRangeList, MissingSpan};

/// How many SAMPLE_LOST callbacks one give-up may fire. Past this the listener learns nothing
/// more, and the span it walks is bounded only by what a peer put in a sequence number field.
const MAX_GIVE_UP_REPORTS: i64 = 4096;

/// An ACKNACK bitmap covers the sequence numbers from its base to its base plus this value.
const ACKNACK_BITMAP_LAST_OFFSET: i64 = 255;

#[derive(Clone)]
pub(crate) struct WriterProxy {
    remote_writer_guid: Guid,
    remote_group_entity_id: EntityId,
    unicast_locator_list: Vec<Locator>,
    multicast_locator_list: Vec<Locator>,
    data_max_size_serialized: u32,
    /// Changes received as DATA or DATA_FRAG, changes a GAP declared irrelevant, and `Missing`
    /// changes an ACKNACK requested.
    changes_from_writer: ChangeRangeList,
    /// First and last sequence number announced by HEARTBEATs, both included. A sequence number
    /// in this range that is not in `changes_from_writer` is `Missing`.
    announced_range: Option<(SequenceNumber, SequenceNumber)>,
    acknack_count: u32,
    nackfrag_count: u32,
    expected_sn: SequenceNumber, // Expected next sequence number from writer
    last_heartbeat_count: Option<u32>,
    last_heartbeat_at: Option<Instant>,
    last_heartbeat_frag_count: Option<u32>,
    buffered_change: BTreeSet<Arc<CacheChange>>, // Changes that reader has not processed yet
    // Payload bytes `buffered_change` holds, tracked so the bound below stays O(1) per change.
    buffered_bytes: usize,
    // When the armed NACK_FRAG timer is due, so a heartbeat inside the response delay joins the
    // pending request instead of pushing it back. Only touched under the `writer_proxies` lock.
    nackfrag_due_at: Option<Instant>,
    // Highest heartbeat `last_sn` seen while a NACK_FRAG request was pending; widens what it asks.
    nackfrag_last_sn: SequenceNumber,
    // When the armed delayed ACKNACK is due; cleared when it is prepared. Only touched under the
    // `writer_proxies` lock.
    acknack_due_at: Option<Instant>,
    // How many entries are fragmented and still short of fragments, so a HEARTBEAT with none
    // outstanding skips scanning its range. Kept in step at every ledger update.
    incomplete_fragmented: usize,
    /// How often the ACKNACK base was computed, so tests can see work done per heartbeat.
    #[cfg(test)]
    base_computations: std::cell::Cell<usize>,
    publication_builtin_topic_data: PublicationBuiltinTopicData,
    #[allow(clippy::type_complexity)]
    status_callback:
        Arc<Mutex<Option<Arc<dyn Fn(StatusKind, Option<Arc<dyn StatusInfo>>) + Send + Sync>>>>,
}

impl PartialEq for WriterProxy {
    fn eq(&self, other: &Self) -> bool {
        self.remote_writer_guid == other.remote_writer_guid
    }
}

impl WriterProxy {
    #[allow(clippy::type_complexity)]
    pub(crate) fn new(
        remote_writer_guid: Guid,
        remote_group_entity_id: EntityId,
        unicast_locator_list: Vec<Locator>,
        multicast_locator_list: Vec<Locator>,
        data_max_size_serialized: u32,
        publication_builtin_topic_data: PublicationBuiltinTopicData,
        status_callback: Arc<
            Mutex<Option<Arc<dyn Fn(StatusKind, Option<Arc<dyn StatusInfo>>) + Send + Sync>>>,
        >,
    ) -> Self {
        Self {
            remote_writer_guid,
            remote_group_entity_id,
            unicast_locator_list,
            multicast_locator_list,
            data_max_size_serialized,
            changes_from_writer: ChangeRangeList::new(),
            announced_range: None,
            acknack_count: 0,
            nackfrag_count: 0,
            expected_sn: SequenceNumber::UNKNOWN,
            last_heartbeat_count: None,
            last_heartbeat_frag_count: None,
            last_heartbeat_at: None,
            buffered_change: BTreeSet::new(),
            buffered_bytes: 0,
            nackfrag_due_at: None,
            nackfrag_last_sn: SequenceNumber::ZERO,
            acknack_due_at: None,
            incomplete_fragmented: 0,
            #[cfg(test)]
            base_computations: std::cell::Cell::new(0),
            publication_builtin_topic_data,
            status_callback,
        }
    }

    pub(crate) fn increase_acknack_count(&mut self) {
        self.acknack_count = self.acknack_count.wrapping_add(1);
    }

    pub(crate) fn acknack_count(&self) -> u32 {
        self.acknack_count
    }

    pub(crate) fn nackfrag_due_at(&self) -> Option<Instant> {
        self.nackfrag_due_at
    }

    pub(crate) fn set_nackfrag_due_at(&mut self, due_at: Option<Instant>) {
        self.nackfrag_due_at = due_at;
    }

    pub(crate) fn acknack_due_at(&self) -> Option<Instant> {
        self.acknack_due_at
    }

    pub(crate) fn set_acknack_due_at(&mut self, due_at: Option<Instant>) {
        self.acknack_due_at = due_at;
    }

    pub(crate) fn nackfrag_last_sn(&self) -> SequenceNumber {
        self.nackfrag_last_sn
    }

    /// Raises the NACK_FRAG request bound to `last_sn`; never lowers it.
    pub(crate) fn raise_nackfrag_last_sn(&mut self, last_sn: SequenceNumber) {
        if last_sn > self.nackfrag_last_sn {
            self.nackfrag_last_sn = last_sn;
        }
    }

    pub(crate) fn increase_nackfrag_count(&mut self) {
        self.nackfrag_count = self.nackfrag_count.wrapping_add(1);
    }

    pub(crate) fn nackfrag_count(&self) -> u32 {
        self.nackfrag_count
    }

    pub(crate) fn expected_sn(&self) -> SequenceNumber {
        self.expected_sn
    }

    // For a change already received (via DATA or GAP), whether it was relevant
    // (DATA) or irrelevant (GAP). None if the change is not yet received.
    #[cfg(test)]
    pub(crate) fn received_change_is_relevant(&self, seq_num: SequenceNumber) -> Option<bool> {
        match self.get_change_from_writer_status_kind(seq_num) {
            ChangeFromWriterStatusKind::Received => Some(true),
            ChangeFromWriterStatusKind::Irrelevant => Some(false),
            _ => None,
        }
    }

    /// Whether the DATA for `seq_num` was received. `false` if a GAP declared it irrelevant.
    pub(crate) fn has_received(&self, seq_num: SequenceNumber) -> bool {
        self.get_change_from_writer_status_kind(seq_num) == ChangeFromWriterStatusKind::Received
    }

    /// Returns the status stored in `changes_from_writer`. Without one, returns `Missing` if
    /// `seq_num` is in `announced_range` and `Unknown` otherwise.
    fn get_change_from_writer_status_kind(
        &self,
        seq_num: SequenceNumber,
    ) -> ChangeFromWriterStatusKind {
        if let Some(range) = self.changes_from_writer.get(seq_num) {
            return range.status;
        }

        match self.announced_range {
            Some((first_sn, last_sn)) if first_sn <= seq_num && seq_num <= last_sn => {
                ChangeFromWriterStatusKind::Missing
            }
            _ => ChangeFromWriterStatusKind::Unknown,
        }
    }

    pub(crate) fn last_heartbeat_count(&self) -> Option<u32> {
        self.last_heartbeat_count
    }

    pub(crate) fn set_last_heartbeat_count(&mut self, count: u32) {
        self.last_heartbeat_count = Some(count);
    }

    pub(crate) fn last_heartbeat_frag_count(&self) -> Option<u32> {
        self.last_heartbeat_frag_count
    }

    pub(crate) fn set_last_heartbeat_frag_count(&mut self, count: u32) {
        self.last_heartbeat_frag_count = Some(count);
    }

    pub(crate) fn last_heartbeat_at(&self) -> Option<Instant> {
        self.last_heartbeat_at
    }

    pub(crate) fn set_last_heartbeat_at(&mut self, at: Instant) {
        self.last_heartbeat_at = Some(at);
    }

    pub(crate) fn add_new_changes_from_writer(&mut self, change_range: ChangeRange) {
        self.incomplete_fragmented -=
            self.count_incomplete_fragmented_between(change_range.first_sn, change_range.last_sn);
        self.incomplete_fragmented += change_range.has_incomplete_fragments() as usize;
        self.changes_from_writer.replace_range(change_range);
    }

    /// Number of changes in `first_sn..=last_sn` whose `fragment_info` is not complete.
    fn count_incomplete_fragmented_between(
        &self,
        first_sn: SequenceNumber,
        last_sn: SequenceNumber,
    ) -> usize {
        if self.incomplete_fragmented == 0 {
            return 0;
        }

        self.changes_from_writer
            .iter_from(first_sn)
            .take_while(|range| range.first_sn <= last_sn)
            .filter(|range| range.has_incomplete_fragments())
            .count()
    }

    #[cfg(test)]
    pub(crate) fn recount_incomplete_fragmented(&self) -> usize {
        self.changes_from_writer.iter().filter(|range| range.has_incomplete_fragments()).count()
    }

    pub(crate) fn add_buffered_change(&mut self, change: Arc<CacheChange>) {
        let payload_len = change.data_value().len();
        if self.buffered_change.insert(change) {
            self.buffered_bytes += payload_len;
        }
    }

    /// Gives up the oldest hole once the in-order buffer holds `limit_bytes`, returning what it
    /// releases. Held payloads cannot be reused, so every later sample lands on cold memory.
    pub(crate) fn give_up_oldest_hole_if_full(
        &mut self,
        limit_bytes: usize,
    ) -> Vec<Arc<CacheChange>> {
        if self.buffered_bytes < limit_bytes {
            return Vec::new();
        }
        let Some(first_buffered) = self.buffered_change.first().map(|c| c.sequence_number) else {
            return Vec::new();
        };
        // Before the first heartbeat there is no cursor to count from, and `UNKNOWN` is -2^32:
        // walking from it would report billions of samples the writer never sent.
        if self.expected_sn != SequenceNumber::UNKNOWN {
            self.report_abandoned_samples(first_buffered);
        }
        self.drop_changes_below(first_buffered);
        self.flush_buffered_changes()
    }

    /// Reports every sample still owed below `first_buffered`. `lost_changes_update` reports only
    /// what a heartbeat marked missing, and a half-received sample is not that.
    fn report_abandoned_samples(&mut self, first_buffered: SequenceNumber) {
        let last_abandoned = first_buffered.previous();
        let span = first_buffered.to_i64().saturating_sub(self.expected_sn.to_i64());

        // Number of `Irrelevant` sequence numbers in `expected_sn..first_buffered`.
        let gapped = self
            .changes_from_writer
            .iter_from(self.expected_sn)
            .take_while(|range| range.first_sn <= last_abandoned)
            .filter(|range| range.status == ChangeFromWriterStatusKind::Irrelevant)
            .map(|range| range.count_between(self.expected_sn, last_abandoned))
            .fold(0, i64::saturating_add);

        self.report_lost_samples(span.saturating_sub(gapped));
    }

    /// Calls `on_sample_lost` `lost_count` times, at most `MAX_GIVE_UP_REPORTS` times.
    fn report_lost_samples(&self, lost_count: i64) {
        // Capped: a peer may name a sequence number 2^62 ahead, and one callback per sample in
        // that span would never return.
        for _ in 0..lost_count.clamp(0, MAX_GIVE_UP_REPORTS) {
            self.on_sample_lost();
        }
    }

    pub(crate) fn flush_buffered_changes(&mut self) -> Vec<Arc<CacheChange>> {
        // DATA or the first heartbeat can close a hole before a previously recorded GAP.
        // Walk only the settled prefix, then release its buffered samples in order.
        self.advance_expected_sn_over_settled();

        // Every buffered change is below `expected_sn`.
        let expected_sn = self.expected_sn;
        let is_every_change_released =
            self.buffered_change.last().is_some_and(|change| change.sequence_number < expected_sn);

        if is_every_change_released {
            let flushed_changes: Vec<Arc<CacheChange>> =
                std::mem::take(&mut self.buffered_change).into_iter().collect();
            let flushed_bytes: usize =
                flushed_changes.iter().map(|change| change.data_value().len()).sum();
            self.buffered_bytes = self.buffered_bytes.saturating_sub(flushed_bytes);
            debug!(
                "Flushed all {} buffered changes, expected_sn: {}",
                flushed_changes.len(),
                expected_sn.to_i64()
            );

            return flushed_changes;
        }

        let mut flushed_changes = Vec::new();

        while let Some(change) = self.buffered_change.first() {
            if change.sequence_number <= self.expected_sn {
                let change = self.buffered_change.pop_first().unwrap();
                self.buffered_bytes -= change.data_value().len();
                // A heartbeat or GAP may already have moved the cursor past this change, so
                // step to just after it rather than once per change: counting every popped
                // change pushed the cursor past samples not yet received, which were then
                // marked Received and never delivered.
                self.expected_sn = max(self.expected_sn, change.sequence_number.next());
                flushed_changes.push(change);
            } else {
                break;
            }
        }

        flushed_changes
    }

    pub(crate) fn publication_builtin_topic_data(&self) -> PublicationBuiltinTopicData {
        self.publication_builtin_topic_data.clone()
    }

    pub(crate) fn set_publication_builtin_topic_data(&mut self, data: PublicationBuiltinTopicData) {
        self.publication_builtin_topic_data = data;
    }

    pub(crate) fn get_ownership_strength(&self) -> i32 {
        self.publication_builtin_topic_data.ownership_strength().value
    }

    pub(crate) fn get_lifespan_duration(&self) -> Duration {
        self.publication_builtin_topic_data.lifespan().duration
    }

    pub(crate) fn has_fragmented_changes(
        &self,
        first_sn: SequenceNumber,
        last_sn: SequenceNumber,
    ) -> bool {
        if last_sn < first_sn || self.incomplete_fragmented == 0 {
            return false;
        }

        self.first_incomplete_fragmented_sn(first_sn, last_sn).is_some()
    }

    /// Incomplete fragmented changes up to `last_sn` due a NACK_FRAG, each marked asked at `now`.
    /// One asked within `interval` with no new fragments is skipped: its repair is in flight.
    pub(crate) fn take_nackfrag_due(
        &mut self,
        last_sn: SequenceNumber,
        now: Instant,
        interval: std::time::Duration,
    ) -> Vec<SequenceNumber> {
        let mut due = Vec::new();
        for range in
            self.changes_from_writer.iter_mut().take_while(|range| range.first_sn <= last_sn)
        {
            if !Self::nackfrag_is_due(range, now, interval) {
                continue;
            }
            if let Some(info) = range.fragment_info.as_mut() {
                info.last_nack = Some((now, info.received_fragments.len()));
            }
            due.push(range.first_sn);
        }
        due
    }

    /// An incomplete fragmented change not asked for within `interval`, or whose fragment count
    /// moved since it was (part of the repair landed and the rest is owed).
    fn nackfrag_is_due(range: &ChangeRange, now: Instant, interval: std::time::Duration) -> bool {
        let Some(info) = range.fragment_info.as_ref().filter(|info| !info.is_complete) else {
            return false;
        };
        let held = info.received_fragments.len();
        !info.last_nack.is_some_and(|(at, then)| then == held && now.duration_since(at) < interval)
    }

    /// Whether `take_nackfrag_due` or `take_whole_missing_due` would return anything now, without
    /// marking it asked. A heartbeat brings a pending retry forward only when this holds.
    pub(crate) fn has_request_due(
        &self,
        last_sn: SequenceNumber,
        now: Instant,
        interval: std::time::Duration,
    ) -> bool {
        if self
            .changes_from_writer
            .iter()
            .take_while(|range| range.first_sn <= last_sn)
            .any(|range| Self::nackfrag_is_due(range, now, interval))
        {
            return true;
        }

        self.iter_missing_spans_from_expected_sn(last_sn)
            .any(|span| span.is_due_for_acknack(now, interval))
    }

    /// Samples up to `last_sn` the writer must resend whole: still `Missing` with no fragment
    /// ever received, so NACK_FRAG cannot name them. A sample holding any fragment is left to
    /// NACK_FRAG -- an ACKNACK naming it makes the writer resend it from fragment 1. Each one
    /// returned is marked asked at `now` and skipped again until `interval` has passed.
    pub(crate) fn take_whole_missing_due(
        &mut self,
        last_sn: SequenceNumber,
        now: Instant,
        interval: std::time::Duration,
    ) -> Vec<SequenceNumber> {
        // Numbers above the end of the ACKNACK bitmap are left out.
        let last_requestable = SequenceNumber::from_i64(
            self.calculate_bitmap_base().to_i64().saturating_add(ACKNACK_BITMAP_LAST_OFFSET),
        );
        let due_spans: Vec<MissingSpan> = self
            .iter_missing_spans_from_expected_sn(min(last_sn, last_requestable))
            .filter(|span| span.is_due_for_acknack(now, interval))
            .collect();

        let mut due = Vec::new();
        for span in due_spans {
            due.extend(
                (span.first_sn.to_i64()..=span.last_sn.to_i64()).map(SequenceNumber::from_i64),
            );

            // Stores the requested numbers as a `Missing` range that holds the request time.
            self.changes_from_writer.replace_range(ChangeRange {
                last_acknack: Some(now),
                ..ChangeRange::new(span.first_sn, span.last_sn, ChangeFromWriterStatusKind::Missing)
            });
        }
        due
    }

    /// Whether any sample up to `last_sn` is still wholly lost, asked for or not.
    pub(crate) fn has_whole_missing(&self, last_sn: SequenceNumber) -> bool {
        self.iter_missing_spans_from_expected_sn(last_sn).any(|span| !span.has_fragment_info)
    }

    /// Iterates over the `Missing` changes in `expected_sn..=last_sn` that `announced_range`
    /// contains.
    fn iter_missing_spans_from_expected_sn(
        &self,
        last_sn: SequenceNumber,
    ) -> impl Iterator<Item = MissingSpan> + '_ {
        self.announced_range.into_iter().flat_map(move |(first_announced, last_announced)| {
            self.changes_from_writer.iter_missing_spans(
                max(first_announced, self.expected_sn),
                min(last_announced, last_sn),
            )
        })
    }

    /// Records how far the writer says it has fragmented `seq_num`, which is all the reader has
    /// when every DATA_FRAG of the sample was lost. A total the DATA_FRAGs settled wins.
    pub(crate) fn seed_fragment_total(&mut self, seq_num: SequenceNumber, last_fragment_num: u32) {
        self.create_fragment_info_if_absent(
            seq_num,
            last_fragment_num.min(MAX_FRAGMENTS_PER_SAMPLE),
        );
    }

    /// Stores an empty `FragmentInfo` for `seq_num`. Does nothing if it already has one or if a
    /// GAP declared it irrelevant.
    fn create_fragment_info_if_absent(&mut self, seq_num: SequenceNumber, total_fragments: u32) {
        if self.changes_from_writer.fragment_info_mut(seq_num).is_some() || self.is_closed(seq_num)
        {
            return;
        }

        // `Unknown` becomes `Received`. Any other status, such as `Missing`, is kept.
        let status = match self.get_change_from_writer_status_kind(seq_num) {
            ChangeFromWriterStatusKind::Unknown => ChangeFromWriterStatusKind::Received,
            status => status,
        };
        self.changes_from_writer.replace_range(ChangeRange::with_fragment_info(
            seq_num,
            status,
            FragmentInfo::new(total_fragments),
        ));
        self.incomplete_fragmented += 1;
    }

    pub(crate) fn still_missing_fragments(&self, seq_num: SequenceNumber) -> bool {
        self.changes_from_writer.get(seq_num).is_some_and(ChangeRange::has_incomplete_fragments)
    }

    pub(crate) fn all_fragments_received(&self, seq_num: SequenceNumber) -> bool {
        self.changes_from_writer
            .get(seq_num)
            .and_then(|range| range.fragment_info.as_ref())
            .is_some_and(|info| info.is_complete)
    }

    // The first incomplete fragmented change in first_sn..=last_sn. The caller stamps the
    // NACK_FRAG with this sequence number and gets its fragments via get_ascending_missing_fn_list.
    pub(crate) fn first_incomplete_fragmented_sn(
        &self,
        first_sn: SequenceNumber,
        last_sn: SequenceNumber,
    ) -> Option<SequenceNumber> {
        if last_sn < first_sn {
            return None;
        }

        self.changes_from_writer
            .iter_from(first_sn)
            .take_while(|range| range.first_sn <= last_sn)
            .find(|range| range.has_incomplete_fragments())
            .map(|range| range.first_sn)
    }

    // Ascending list of not-yet-received fragment numbers for a sample.
    pub(crate) fn get_ascending_missing_fn_list(&self, seq_num: SequenceNumber) -> Vec<u32> {
        self.changes_from_writer
            .get(seq_num)
            .and_then(|range| range.fragment_info.as_ref())
            .filter(|info| !info.is_complete)
            .map(|info| {
                (1..=info.total_fragments)
                    .filter(|frag| !info.received_fragments.contains(frag))
                    .collect()
            })
            .unwrap_or_default()
    }

    pub(crate) fn remote_writer_guid(&self) -> Guid {
        self.remote_writer_guid
    }

    pub(crate) fn unicast_locator_list(&self) -> &[Locator] {
        &self.unicast_locator_list
    }

    /// Moves the cursor over the settled run that starts at it and stops at the first sequence
    /// number the writer still owes. "Settled" is the ACKNACK base's rule (`is_settled`), but the
    /// walk starts at the cursor rather than at the oldest entry, so a number lost before any
    /// heartbeat named it stays owed.
    pub(crate) fn advance_expected_sn_over_settled(&mut self) {
        self.expected_sn = self.first_unsettled_from(self.expected_sn);
    }

    pub(crate) fn increment_expected_sn(&mut self) {
        self.expected_sn += 1;
    }

    pub(crate) fn set_expected_sn(&mut self, seq_num: SequenceNumber) {
        self.expected_sn = seq_num;
    }

    /// Get the maximum available sequence number from the writer, which indicates there are no missing or unknown changes before this sequence number.
    ///
    /// Not the ACKNACK base -- use [`Self::calculate_bitmap_base`] for that. This walks only the
    /// entries that exist and reads status alone, so it steps over a sequence number the ledger
    /// has no entry for and counts a sample still short of fragments as available. Either one
    /// turns into an acknowledgement of something that never arrived.
    pub(crate) fn available_changes_max(&self) -> SequenceNumber {
        self.changes_from_writer
            .iter()
            .take_while(|range| {
                matches!(
                    range.status,
                    ChangeFromWriterStatusKind::Received
                        | ChangeFromWriterStatusKind::Irrelevant
                        | ChangeFromWriterStatusKind::NotAvailable(NotAvailable::Removed)
                )
            })
            .last()
            .map(|range| range.last_sn)
            .unwrap_or(SequenceNumber::UNKNOWN)
    }

    /// Get the maximum sequence number in `changes_from_writer` and `announced_range`.
    pub(crate) fn changes_from_writer_max(&self) -> SequenceNumber {
        let last_recorded = self.changes_from_writer.last().map(|range| range.last_sn);
        let last_announced = self.announced_range.map(|(_, last_sn)| last_sn);

        max(last_recorded, last_announced).unwrap_or(SequenceNumber::UNKNOWN)
    }

    /// Marks the sequence numbers of a GAP that are `expected_sn` or higher as irrelevant.
    /// Returns the buffered changes that can now be delivered.
    pub(crate) fn process_gap(
        &mut self,
        gap_start: SequenceNumber,
        gap_list: &SequenceNumberSet,
    ) -> Vec<Arc<CacheChange>> {
        // `gap_start..bitmap_base` is stored as one range.
        let first_sn = max(gap_start, self.expected_sn);
        self.mark_change_range_irrelevant(first_sn, gap_list.bitmap_base().previous());

        // The numbers set in the bitmap are stored one at a time.
        for seq_num in gap_list.extract_numbers() {
            if seq_num >= self.expected_sn {
                self.mark_change_irrelevant(seq_num);
            }
        }

        self.flush_buffered_changes()
    }

    /// Sets the status of `first_sn..=last_sn` to `Irrelevant` and removes their `fragment_info`.
    /// Does nothing if `first_sn` is higher than `last_sn`.
    pub(crate) fn mark_change_range_irrelevant(
        &mut self,
        first_sn: SequenceNumber,
        last_sn: SequenceNumber,
    ) {
        if first_sn > last_sn {
            return;
        }

        debug!("Marking changes irrelevant from {} to {}", first_sn.to_i64(), last_sn.to_i64());

        self.incomplete_fragmented -= self.count_incomplete_fragmented_between(first_sn, last_sn);
        self.changes_from_writer.replace_range(ChangeRange::new(
            first_sn,
            last_sn,
            ChangeFromWriterStatusKind::Irrelevant,
        ));
    }

    pub(crate) fn mark_change_irrelevant(&mut self, seq_num: SequenceNumber) {
        self.mark_change_range_irrelevant(seq_num, seq_num);
    }

    pub(crate) fn lost_changes_update(&mut self, first_available_seq_num: SequenceNumber) {
        let lost_count = self.count_missing_below(first_available_seq_num);
        if lost_count > 0 {
            debug!("{} samples lost below {}", lost_count, first_available_seq_num.to_i64());
            self.report_lost_samples(lost_count);
        }

        self.drop_changes_below(first_available_seq_num);
    }

    /// Number of `Missing` sequence numbers from `expected_sn` to `seq_num`, `seq_num` excluded.
    fn count_missing_below(&self, seq_num: SequenceNumber) -> i64 {
        let Some((first_announced, last_announced)) = self.announced_range else {
            return 0;
        };
        let first_sn = max(first_announced, self.expected_sn);
        let last_sn = min(last_announced, seq_num.previous());
        if first_sn > last_sn {
            return 0;
        }

        // Counts all of `first_sn..=last_sn`, then subtracts the numbers whose stored status is
        // not `Missing`.
        let announced_count = last_sn.to_i64().saturating_sub(first_sn.to_i64()).saturating_add(1);

        self.changes_from_writer
            .iter_from(first_sn)
            .take_while(|range| range.first_sn <= last_sn)
            .filter(|range| range.status != ChangeFromWriterStatusKind::Missing)
            .map(|range| range.count_between(first_sn, last_sn))
            .fold(announced_count, i64::saturating_sub)
    }

    /// Advances past `first_available_seq_num` and forgets what is below it, reporting nothing.
    fn drop_changes_below(&mut self, first_available_seq_num: SequenceNumber) {
        self.expected_sn = max(self.expected_sn, first_available_seq_num);
        if let Some(first_recorded) = self.changes_from_writer.first().map(|range| range.first_sn) {
            self.incomplete_fragmented -= self.count_incomplete_fragmented_between(
                first_recorded,
                first_available_seq_num.previous(),
            );
        }
        self.changes_from_writer.remove_below(first_available_seq_num);

        // `announced_range` starts at `first_available_seq_num` or higher, or becomes `None`.
        self.announced_range = self
            .announced_range
            .map(|(first_sn, last_sn)| (max(first_sn, first_available_seq_num), last_sn))
            .filter(|(first_sn, last_sn)| first_sn <= last_sn);
    }

    /// Fold a heartbeat into the ledger and answer with everything an ACKNACK for it needs:
    /// the `readerSNState.base` and the sequence numbers to request.
    ///
    /// Both come back together on purpose. Each of the three heartbeat handlers used to take the
    /// missing list from here and then reach elsewhere for the base, and all three reached for
    /// `expected_sn` -- a delivery cursor, which on this receive path advances once per
    /// *datagram*. One announcement arriving on four NICs moved it four sequence numbers, and
    /// the ACKNACK then claimed delivery of three samples that never existed.
    pub(crate) fn process_heartbeat(
        &mut self,
        first_sn: SequenceNumber,
        last_sn: SequenceNumber,
    ) -> (SequenceNumber, Vec<SequenceNumber>) {
        let first_sn = self.fold_heartbeat(first_sn, last_sn);
        let bitmap_base = self.calculate_bitmap_base();

        (bitmap_base, self.missing_changes_for_heartbeat(bitmap_base, first_sn, last_sn))
    }

    /// The ledger half of `process_heartbeat`: drops what the writer no longer holds and records
    /// every announced sequence number. Returns the first one recorded, which is where an ACKNACK
    /// for this heartbeat starts. A caller that only schedules its ACKNACK skips the base and
    /// missing list, which the scheduled one rebuilds from the ledger when it is prepared.
    pub(crate) fn fold_heartbeat(
        &mut self,
        first_sn: SequenceNumber,
        last_sn: SequenceNumber,
    ) -> SequenceNumber {
        self.lost_changes_update(first_sn);

        // Nothing below `expected_sn` can still be delivered -- `deliver_change_to_reader` drops
        // it -- so reopening it here would only buy a retransmission the reader throws away.
        let first_sn = max(first_sn, self.expected_sn);
        self.extend_announced_range(first_sn, last_sn);
        first_sn
    }

    /// Extends `announced_range` so that it also contains `first_sn..=last_sn`.
    fn extend_announced_range(&mut self, first_sn: SequenceNumber, last_sn: SequenceNumber) {
        if last_sn < first_sn {
            return;
        }

        self.announced_range = match self.announced_range {
            Some((first_announced, last_announced)) => {
                Some((min(first_announced, first_sn), max(last_announced, last_sn)))
            }
            None => Some((first_sn, last_sn)),
        };
    }

    /// Lists the sequence numbers in `first_sn..=last_sn` to request in an ACKNACK whose base is
    /// `bitmap_base`. Numbers above the end of its bitmap are left out.
    pub(crate) fn missing_changes_for_heartbeat(
        &self,
        bitmap_base: SequenceNumber,
        first_sn: SequenceNumber,
        last_sn: SequenceNumber,
    ) -> Vec<SequenceNumber> {
        let last_requestable = SequenceNumber::from_i64(
            bitmap_base.to_i64().saturating_add(ACKNACK_BITMAP_LAST_OFFSET),
        );
        let last_sn = min(last_sn, last_requestable);
        if last_sn < first_sn {
            return Vec::new();
        }

        self.changes_from_writer
            .iter_missing_spans(first_sn, last_sn)
            .flat_map(|span| span.first_sn.to_i64()..=span.last_sn.to_i64())
            .map(SequenceNumber::from_i64)
            .collect()
    }

    /// Update change state to Received when Data submessage is received. Returns `false`, and
    /// changes nothing, when a GAP has closed `seq_num`.
    pub(crate) fn mark_change_received(
        &mut self,
        seq_num: SequenceNumber,
        fragment_info: Option<FragmentInfo>,
    ) -> bool {
        // `mark_received` stores `fragment_info` only if `seq_num` has no stored status.
        let stores_incomplete_fragments =
            fragment_info.as_ref().is_some_and(|info| !info.is_complete)
                && self.changes_from_writer.get(seq_num).is_none();

        let is_marked = self.changes_from_writer.mark_received(seq_num, fragment_info);
        self.incomplete_fragmented += stores_incomplete_fragments as usize;

        is_marked
    }

    /// Whether a GAP declared `seq_num` irrelevant. DATA, DATA_FRAG and HEARTBEAT_FRAG for such a
    /// number are ignored.
    pub(crate) fn is_closed(&self, seq_num: SequenceNumber) -> bool {
        self.get_change_from_writer_status_kind(seq_num) == ChangeFromWriterStatusKind::Irrelevant
    }

    pub(crate) fn remove_change_from_writer_by_sn(&mut self, seq_num: SequenceNumber) {
        self.incomplete_fragmented -= self.count_incomplete_fragmented_between(seq_num, seq_num);
        self.changes_from_writer.remove_range(seq_num, seq_num);
    }

    /// The `readerSNState.base` an ACKNACK for this writer must carry: the lowest sequence
    /// number the reader has neither received nor been told is irrelevant.
    ///
    /// RTPS 2.5 8.3.8.1.2 reads `base - 1` as a positive acknowledgement of everything below it,
    /// and a writer acts on that by dropping those changes. So this is derived from the receive
    /// ledger and nothing else -- never from `expected_sn`, which is a delivery cursor that
    /// several paths advance for reasons unrelated to what arrived.
    #[cfg(test)]
    pub(crate) fn base_computations(&self) -> usize {
        self.base_computations.get()
    }

    pub(crate) fn calculate_bitmap_base(&self) -> SequenceNumber {
        #[cfg(test)]
        self.base_computations.set(self.base_computations.get() + 1);
        // Walk forward from the oldest sequence number still on record and stop at the first one
        // that is not settled. Three things can stop the walk, and all of them mean "not
        // received":
        //
        // * an entry that is still outstanding,
        // * a sequence number with no entry at all -- a sample can arrive before any heartbeat
        //   names the range behind it, and `missing_changes_for_heartbeat` already reads that
        //   absence as missing. Skipping over the hole would acknowledge a sample nobody sent.
        // * an entry short of fragments. `mark_frag_received` stamps a change `Received` on its
        //   first fragment, so a half-arrived sample is indistinguishable by status alone.
        //   Acknowledging it lets the writer drop the sample, which strands the NACK_FRAG that
        //   was going to repair it.
        //
        // Starting at the oldest entry rather than at 1 keeps the base inside the range the
        // writer still holds: `lost_changes_update` drops what the writer discarded, and
        // reporting 1 there would name a sequence number that no longer exists while claiming
        // nothing at all had arrived.
        let first_recorded = self.changes_from_writer.first().map(|range| range.first_sn);
        let first_announced = self.announced_range.map(|(first_sn, _)| first_sn);
        let Some(first_seq_num) = first_recorded.into_iter().chain(first_announced).min() else {
            return SequenceNumber::new(0, 1);
        };

        self.first_unsettled_from(first_seq_num)
    }

    /// Returns the first sequence number from `start` that is not in a settled range of
    /// `changes_from_writer`.
    fn first_unsettled_from(&self, start: SequenceNumber) -> SequenceNumber {
        let mut next_sn = start;

        for range in self.changes_from_writer.iter_from(start) {
            if range.first_sn > next_sn || !range.is_settled() {
                break;
            }
            next_sn = range.last_sn.next();
        }

        next_sn
    }

    pub(crate) fn mark_frag_received(
        &mut self,
        seq_num: SequenceNumber,
        total_fragments: u32,
        received: impl IntoIterator<Item = u32>,
    ) {
        let (was_incomplete, is_incomplete) =
            match self.changes_from_writer.fragment_info_mut(seq_num) {
                Some(info) => Self::record_received_fragments(info, total_fragments, received),
                None => {
                    self.create_fragment_info_if_absent(seq_num, total_fragments);
                    let Some(info) = self.changes_from_writer.fragment_info_mut(seq_num) else {
                        return;
                    };

                    Self::record_received_fragments(info, total_fragments, received)
                }
            };

        if is_incomplete && !was_incomplete {
            self.incomplete_fragmented += 1;
        } else if was_incomplete && !is_incomplete {
            self.incomplete_fragmented -= 1;
        }
    }

    /// Adds `received` to `info`. Returns whether `info` was incomplete before and whether it is
    /// incomplete now.
    fn record_received_fragments(
        info: &mut FragmentInfo,
        total_fragments: u32,
        received: impl IntoIterator<Item = u32>,
    ) -> (bool, bool) {
        let was_incomplete = !info.is_complete;

        // Only a DATA_FRAG carries the sample's true total, so it may lower one a HEARTBEAT_FRAG
        // seeded -- and fragments above the new total go with it, or the count never settles.
        if total_fragments != info.total_fragments {
            info.total_fragments = total_fragments;
            info.received_fragments.truncate(total_fragments);
        }
        // Reject fragment numbers outside the sample's total: an unbounded insert would let a
        // mislabeled range satisfy the completion count without the buffer holding those bytes.
        for fragment in received.into_iter().filter(|f| (1..=info.total_fragments).contains(f)) {
            info.received_fragments.insert(fragment);
        }

        info.is_complete = info.received_fragments.len() == info.total_fragments as usize;

        (was_incomplete, !info.is_complete)
    }

    /// Undo `mark_frag_received` for one change. Called whenever the buffer backing it is gone
    /// before delivery -- eviction, or a bail between completion and delivery: the bytes are
    /// gone, so the ledger must go back to reporting nothing received, or the reader would only
    /// re-ask for the fragments it happened to see before the buffer was lost.
    pub(crate) fn forget_fragments(&mut self, seq_num: SequenceNumber) {
        if let Some(info) = self.changes_from_writer.fragment_info_mut(seq_num) {
            info.received_fragments.clear();
            if info.is_complete {
                self.incomplete_fragmented += 1;
            }
            info.is_complete = false;
        }
    }

    pub(crate) fn on_sample_lost(&self) {
        // Lift the callback out before calling it: the listener it reaches may
        // re-enter this entity, and an unwind through the call would poison the slot.
        if let Some(callback) = callback_handle(&self.status_callback) {
            notify_user("writer_proxy", || callback(StatusKind::SAMPLE_LOST, None));
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChangeFromWriterStatusKind {
    Unknown,
    Missing,
    Received,
    /// Declared irrelevant by a GAP.
    Irrelevant,
    NotAvailable(NotAvailable),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotAvailable {
    Filtered,
    Removed,
    Unspecified,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FragmentInfo {
    pub(crate) total_fragments: u32,
    pub(crate) received_fragments: FragmentSet,
    pub(crate) is_complete: bool,
    /// When a NACK_FRAG last asked for this sample and how many fragments it held then. Asked
    /// again only once that count moved (the repair landed) or the retry delay passed.
    pub(crate) last_nack: Option<(Instant, usize)>,
}

impl FragmentInfo {
    fn new(total_fragments: u32) -> Self {
        Self {
            total_fragments,
            received_fragments: FragmentSet::new(),
            is_complete: false,
            last_nack: None,
        }
    }
}

/// Fragment numbers received for one sample, one bit each. The numbers are dense from 1, so a
/// bitmap replaces the per-fragment hashing a `HashSet` costs on every DATA_FRAG.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct FragmentSet {
    words: Vec<u64>,
    len: usize,
}

impl FragmentSet {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Returns whether `fragment` was newly added.
    pub(crate) fn insert(&mut self, fragment: u32) -> bool {
        let (word, bit) = ((fragment / 64) as usize, 1u64 << (fragment % 64));
        if word >= self.words.len() {
            self.words.resize(word + 1, 0);
        }
        let added = self.words[word] & bit == 0;
        self.words[word] |= bit;
        self.len += usize::from(added);
        added
    }

    pub(crate) fn contains(&self, fragment: &u32) -> bool {
        self.words
            .get((*fragment / 64) as usize)
            .is_some_and(|word| word & (1u64 << (*fragment % 64)) != 0)
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn clear(&mut self) {
        self.words.clear();
        self.len = 0;
    }

    /// Drops every fragment above `last_fragment`.
    pub(crate) fn truncate(&mut self, last_fragment: u32) {
        let (word, bit) = ((last_fragment / 64) as usize, last_fragment % 64);
        if word >= self.words.len() {
            return;
        }
        self.words.truncate(word + 1);
        // Keeps bits 0..=bit; written as a right shift so `bit == 63` cannot shift by 64.
        self.words[word] &= u64::MAX >> (63 - bit);
        self.len = self.words.iter().map(|w| w.count_ones() as usize).sum();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rtps::messages::{
        message_creator::MessageCreator,
        message_receiver::{MessageReceiver, TypedSubmessage},
    };
    use bytes::Bytes;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::time::Duration;

    fn empty_writer_proxy() -> WriterProxy {
        let pub_data = PublicationBuiltinTopicData::default();
        WriterProxy::new(
            pub_data.endpoint_guid(),
            pub_data.endpoint_guid().entity_id(),
            Vec::new(),
            Vec::new(),
            0,
            pub_data,
            Arc::new(Mutex::new(None)),
        )
    }

    /// Processes a GAP for `start..end` with an empty `gap_list`.
    fn gap_range(proxy: &mut WriterProxy, start: i64, end: i64) -> Vec<Arc<CacheChange>> {
        proxy.process_gap(
            SequenceNumber::from_i64(start),
            &SequenceNumberSet::new_empty_with_base(SequenceNumber::from_i64(end)),
        )
    }

    /// `(first_sn, last_sn)` of each `Irrelevant` range.
    fn irrelevant_ranges(proxy: &WriterProxy) -> Vec<(i64, i64)> {
        proxy
            .changes_from_writer
            .iter()
            .filter(|range| range.status == ChangeFromWriterStatusKind::Irrelevant)
            .map(|range| (range.first_sn.to_i64(), range.last_sn.to_i64()))
            .collect()
    }

    #[test]
    fn a_wide_gap_is_recorded_as_one_range() {
        let mut proxy = empty_writer_proxy();
        proxy.set_expected_sn(SequenceNumber::from_i64(1));
        let end = (1i64 << 20) + 1;

        gap_range(&mut proxy, 1, end);

        assert_eq!(proxy.changes_from_writer.iter().count(), 1);
        assert_eq!(irrelevant_ranges(&proxy), vec![(1, end - 1)]);
        assert_eq!(proxy.expected_sn().to_i64(), end);
        assert_eq!(proxy.calculate_bitmap_base().to_i64(), end);
        assert_eq!(proxy.changes_from_writer_max().to_i64(), end - 1);
    }

    #[test]
    fn a_gap_with_listed_numbers_stops_the_cursor_between_them() {
        let mut proxy = empty_writer_proxy();
        proxy.set_expected_sn(SequenceNumber::from_i64(1));
        let listed = SequenceNumberSet::from_vec(
            SequenceNumber::from_i64(1001),
            vec![SequenceNumber::from_i64(1003), SequenceNumber::from_i64(1007)],
        );

        proxy.process_gap(SequenceNumber::from_i64(1), &listed);
        let (base, missing) =
            proxy.process_heartbeat(SequenceNumber::from_i64(1), SequenceNumber::from_i64(1007));

        assert_eq!(proxy.expected_sn().to_i64(), 1001);
        assert_eq!(base.to_i64(), 1001);
        assert_eq!(
            missing.iter().map(|sn| sn.to_i64()).collect::<Vec<_>>(),
            vec![1001, 1002, 1004, 1005, 1006]
        );
    }

    #[test]
    fn ranges_that_overlap_or_touch_are_merged_and_separate_ones_are_not() {
        let mut proxy = empty_writer_proxy();
        for (first, last) in [(10, 19), (30, 39), (50, 59), (20, 24), (35, 44), (12, 14), (7, 6)] {
            proxy.mark_change_range_irrelevant(
                SequenceNumber::from_i64(first),
                SequenceNumber::from_i64(last),
            );
        }
        assert_eq!(irrelevant_ranges(&proxy), vec![(10, 24), (30, 44), (50, 59)]);

        proxy.mark_change_range_irrelevant(
            SequenceNumber::from_i64(5),
            SequenceNumber::from_i64(49),
        );
        assert_eq!(irrelevant_ranges(&proxy), vec![(5, 59)]);
    }

    #[test]
    fn a_heartbeat_keeps_only_the_part_of_a_range_the_writer_still_announces() {
        let mut proxy = empty_writer_proxy();
        proxy.set_expected_sn(SequenceNumber::from_i64(1));
        gap_range(&mut proxy, 2, 5);
        gap_range(&mut proxy, 7, 12);

        proxy.process_heartbeat(SequenceNumber::from_i64(9), SequenceNumber::from_i64(12));

        assert_eq!(irrelevant_ranges(&proxy), vec![(9, 11)]);
        assert_eq!(proxy.calculate_bitmap_base().to_i64(), 12);
    }

    #[test]
    fn the_cursor_crosses_received_changes_and_ranges_in_turn() {
        let mut proxy = empty_writer_proxy();
        proxy.set_expected_sn(SequenceNumber::from_i64(1));
        for seq_num in [2, 5] {
            proxy.mark_change_received(SequenceNumber::from_i64(seq_num), None);
            proxy.add_buffered_change(buffered_change(seq_num));
        }
        gap_range(&mut proxy, 3, 5);
        gap_range(&mut proxy, 6, 9);
        assert_eq!(proxy.expected_sn().to_i64(), 1);

        let released = gap_range(&mut proxy, 1, 2);

        assert_eq!(
            released.iter().map(|c| c.sequence_number().to_i64()).collect::<Vec<_>>(),
            vec![2, 5]
        );
        assert_eq!(proxy.expected_sn().to_i64(), 9);
    }

    #[test]
    fn giving_up_a_hole_does_not_report_the_numbers_a_range_covers() {
        let (mut proxy, lost) = counting_writer_proxy();
        proxy.set_expected_sn(SequenceNumber::from_i64(1));
        gap_range(&mut proxy, 3, 9);
        for seq_num in 10..=13 {
            proxy.add_buffered_change(buffered_change(seq_num));
        }

        proxy.give_up_oldest_hole_if_full(16);

        // Samples 1, 2 and 9 are lost.
        assert_eq!(lost.load(std::sync::atomic::Ordering::Relaxed), 3);
    }

    #[test]
    fn a_heartbeat_range_too_wide_to_enumerate_lists_one_acknack_window() {
        let mut proxy = empty_writer_proxy();

        let (base, missing) =
            proxy.process_heartbeat(SequenceNumber::from_i64(1), SequenceNumber::from_i64(1 << 20));

        assert_eq!(base.to_i64(), 1);
        assert_eq!(
            missing.iter().map(|sn| sn.to_i64()).collect::<Vec<_>>(),
            (1..=256).collect::<Vec<_>>()
        );
    }

    #[test]
    fn a_heartbeat_caps_how_many_losses_it_reports() {
        let (mut proxy, lost) = counting_writer_proxy();
        let last = 1i64 << 20;
        proxy.process_heartbeat(SequenceNumber::from_i64(1), SequenceNumber::from_i64(last));

        proxy.process_heartbeat(SequenceNumber::from_i64(last + 1), SequenceNumber::from_i64(last));

        assert_eq!(lost.load(std::sync::atomic::Ordering::Relaxed), MAX_GIVE_UP_REPORTS as usize);
    }

    /// GAP says the sequence number will never carry data, so it must not hold the base back --
    /// otherwise the reader re-requests it for as long as the writer keeps heartbeating.
    #[test]
    fn gapped_sequence_numbers_do_not_hold_the_bitmap_base_back() {
        let mut proxy = empty_writer_proxy();
        proxy.process_heartbeat(SequenceNumber::new(0, 1), SequenceNumber::new(0, 4));

        proxy.mark_change_irrelevant(SequenceNumber::new(0, 1));
        proxy.mark_change_irrelevant(SequenceNumber::new(0, 2));
        proxy.mark_change_received(SequenceNumber::new(0, 3), None);

        assert_eq!(proxy.calculate_bitmap_base(), SequenceNumber::new(0, 4));
    }

    /// Nothing is known about this writer yet, so the reader cannot claim any sample arrived.
    #[test]
    fn the_bitmap_base_of_an_untouched_proxy_acknowledges_nothing() {
        assert_eq!(empty_writer_proxy().calculate_bitmap_base(), SequenceNumber::new(0, 1));
    }

    /// `on_reader_cache_change_removal` deletes the ledger entry when the reader's cache evicts a
    /// sample, which punches a hole behind the base. The hole is indistinguishable from a sample
    /// that never arrived, so the base stops at it and the sequence number gets requested again.
    ///
    /// That is the safe direction and it matches what the bitmap already does --
    /// `missing_changes_for_heartbeat` reads an absent entry as missing too, so this sequence
    /// number was being nacked before the base ever looked at it. Under-claiming costs a
    /// redundant retransmit; over-claiming would let the writer drop a sample for good.
    #[test]
    fn has_received_tells_a_repeat_from_a_first_arrival() {
        let mut proxy = empty_writer_proxy();
        let sn = SequenceNumber::new(0, 1);
        assert!(!proxy.has_received(sn));
        proxy.mark_change_received(sn, None);
        assert!(proxy.has_received(sn));
        assert!(!proxy.has_received(SequenceNumber::new(0, 2)));
    }

    /// A GAP settles a sequence number without delivering it; the DATA may still follow.
    #[test]
    fn a_gapped_sequence_number_is_not_received() {
        let mut proxy = empty_writer_proxy();
        let sn = SequenceNumber::new(0, 1);
        proxy.mark_change_irrelevant(sn);
        assert!(!proxy.has_received(sn));
    }

    #[test]
    fn a_ledger_entry_removed_after_delivery_is_requested_again_rather_than_acknowledged() {
        let mut proxy = empty_writer_proxy();
        proxy.process_heartbeat(SequenceNumber::new(0, 1), SequenceNumber::new(0, 3));
        for sn in 1..=3 {
            proxy.mark_change_received(SequenceNumber::new(0, sn), None);
        }
        assert_eq!(proxy.calculate_bitmap_base(), SequenceNumber::new(0, 4));

        proxy.remove_change_from_writer_by_sn(SequenceNumber::new(0, 2));

        assert_eq!(
            proxy.calculate_bitmap_base(),
            SequenceNumber::new(0, 2),
            "the base must not run past a sequence number the ledger can no longer vouch for"
        );
        assert!(proxy
            .missing_changes_for_heartbeat(
                proxy.calculate_bitmap_base(),
                SequenceNumber::new(0, 1),
                SequenceNumber::new(0, 3)
            )
            .contains(&SequenceNumber::new(0, 2)));
    }

    /// `mark_frag_received` stamps a change `Received` on its *first* fragment, so a sample that
    /// is still short of data looks settled in the ledger. Acknowledging it lets the writer drop
    /// it, and the NACK_FRAG that was going to repair it can then never be answered.
    #[test]
    fn an_incomplete_fragmented_sample_holds_the_bitmap_base_back() {
        let mut proxy = empty_writer_proxy();

        proxy.mark_frag_received(SequenceNumber::new(0, 1), 4, [1, 2]);

        assert!(proxy.still_missing_fragments(SequenceNumber::new(0, 1)));
        assert_eq!(
            proxy.calculate_bitmap_base(),
            SequenceNumber::new(0, 1),
            "the sample is short of fragments, so it has not been received"
        );
    }

    /// A GAP says the writer owes nothing for a sequence number, whatever fragments of it had
    /// already arrived. The cursor and the ACKNACK base must pass it, and the sample buffered
    /// behind it must come out.
    #[test]
    fn a_gap_for_a_partly_received_fragmented_sample_settles_it() {
        let mut proxy = empty_writer_proxy();
        let (one, three) = (SequenceNumber::from_i64(1), SequenceNumber::from_i64(3));
        proxy.set_expected_sn(one);
        proxy.mark_frag_received(one, 4, [1]);
        // DATA 2 arrives out of order: the ledger records it and the change waits in the buffer.
        proxy.mark_change_received(SequenceNumber::from_i64(2), None);
        proxy.add_buffered_change(buffered_change(2));

        let released = gap_range(&mut proxy, 1, 2);

        assert_eq!(
            released.iter().map(|c| c.sequence_number().to_i64()).collect::<Vec<_>>(),
            vec![2]
        );
        assert_eq!(proxy.expected_sn(), three);
        assert_eq!(proxy.calculate_bitmap_base(), three);
        assert!(!proxy.still_missing_fragments(one), "nothing is owed for a gapped sample");
        assert!(proxy.get_ascending_missing_fn_list(one).is_empty());
    }

    /// A retained GAP entry refuses a late HEARTBEAT_FRAG and keeps the ACKNACK base
    /// past the closed sample. The case after the entry has been pruned is separate; see the ignored tests below.
    #[test]
    fn a_fragment_total_seeded_after_a_gap_does_not_unsettle_the_sample() {
        let mut proxy = empty_writer_proxy();
        let (one, two) = (SequenceNumber::from_i64(1), SequenceNumber::from_i64(2));
        proxy.set_expected_sn(one);
        gap_range(&mut proxy, 1, 2);

        proxy.seed_fragment_total(one, 4);

        assert_eq!(proxy.calculate_bitmap_base(), two);
    }

    /// A number a GAP closed takes no new input while its ledger entry exists. Whole DATA is
    /// refused before it is marked, so it can neither be queued nor change the entry.
    #[test]
    fn data_for_a_closed_sequence_number_is_refused() {
        let mut proxy = empty_writer_proxy();
        let (one, two) = (SequenceNumber::from_i64(1), SequenceNumber::from_i64(2));
        proxy.set_expected_sn(one);
        proxy.process_heartbeat(one, two);
        gap_range(&mut proxy, 2, 3);

        assert!(!proxy.mark_change_received(two, None), "2 is closed");
        assert!(proxy.mark_change_received(one, None), "1 is still open");
        assert_eq!(proxy.received_change_is_relevant(two), Some(false));
    }

    /// Fragments of a closed number are not recorded, whatever announced or carried them.
    #[test]
    fn fragments_of_a_closed_sequence_number_are_not_recorded() {
        let mut proxy = empty_writer_proxy();
        let (one, two) = (SequenceNumber::from_i64(1), SequenceNumber::from_i64(2));
        proxy.set_expected_sn(one);
        proxy.process_heartbeat(one, two);
        gap_range(&mut proxy, 2, 3);

        proxy.mark_frag_received(two, 4, [1, 2]);
        proxy.seed_fragment_total(two, 4);

        assert!(!proxy.still_missing_fragments(two));
        assert!(proxy.get_ascending_missing_fn_list(two).is_empty());
        let now = Instant::now();
        assert!(proxy.take_nackfrag_due(two, now, std::time::Duration::ZERO).is_empty());
    }

    /// A nonempty HEARTBEAT covering 1 records the hole before computing the base.
    /// An empty range such as 1..0 leaves the hole unrecorded.
    #[test]
    fn a_heartbeat_naming_the_hole_below_a_gapped_number_keeps_the_base_at_the_hole() {
        let mut proxy = empty_writer_proxy();
        let (one, three) = (SequenceNumber::from_i64(1), SequenceNumber::from_i64(3));
        proxy.set_expected_sn(one);
        gap_range(&mut proxy, 2, 3);

        let (base, missing) = proxy.process_heartbeat(one, three);

        assert_eq!(base, one);
        assert_eq!(missing, vec![one, three]);
    }

    /// A delayed empty-history announcement says nothing about receipt of sample 1.
    #[test]
    #[ignore = "known difference from DDSI-RTPS 2.5 8.3.8.6: an empty HEARTBEAT is accepted and its ACKNACK can acknowledge a hole below a GAP"]
    fn empty_heartbeat_keeps_the_ack_base_below_a_later_gap() {
        let mut proxy = empty_writer_proxy();
        let one = SequenceNumber::INIT;
        proxy.set_expected_sn(one);
        gap_range(&mut proxy, 2, 3);

        let (base, _) = proxy.process_heartbeat(one, SequenceNumber::ZERO);

        assert_eq!(proxy.expected_sn(), one);
        assert_eq!(base, one);
    }

    /// Once a closed entry is pruned nothing remembers the GAP, so a
    /// late HEARTBEAT_FRAG creates a relevant entry again and the base moves backwards.
    #[test]
    #[ignore = "known difference from DDSI-RTPS 2.5 8.3.8.1: after a gapped entry is pruned, a late HEARTBEAT_FRAG creates an entry for a sample below the cursor again"]
    fn a_late_heartbeat_frag_does_not_move_the_base_back_after_pruning() {
        let mut proxy = empty_writer_proxy();
        let (one, three) = (SequenceNumber::from_i64(1), SequenceNumber::from_i64(3));
        proxy.set_expected_sn(one);
        proxy.mark_frag_received(one, 4, [1]);
        gap_range(&mut proxy, 1, 2);
        proxy.process_heartbeat(three, three);
        assert_eq!(proxy.calculate_bitmap_base(), three);

        proxy.seed_fragment_total(one, 4);

        assert_eq!(proxy.calculate_bitmap_base(), three, "1 was acknowledged and must stay so");
    }

    /// The same late announcement makes the reader ask for the
    /// fragments of a sample that was gapped and then pruned.
    #[test]
    #[ignore = "known difference from DDSI-RTPS 2.5 8.3.8.1: fragments are requested for a sample that was gapped and then pruned"]
    fn no_fragments_are_requested_for_a_gapped_and_pruned_sample() {
        let mut proxy = empty_writer_proxy();
        let (one, three) = (SequenceNumber::from_i64(1), SequenceNumber::from_i64(3));
        proxy.set_expected_sn(one);
        proxy.mark_frag_received(one, 4, [1]);
        gap_range(&mut proxy, 1, 2);
        proxy.process_heartbeat(three, three);

        proxy.seed_fragment_total(one, 4);

        assert!(!proxy.still_missing_fragments(one));
    }

    /// Once the last fragment lands the sample really is received and must stop holding the base.
    #[test]
    fn a_completed_fragmented_sample_releases_the_bitmap_base() {
        let mut proxy = empty_writer_proxy();

        proxy.mark_frag_received(SequenceNumber::new(0, 1), 4, [1, 2, 3, 4]);

        assert!(proxy.all_fragments_received(SequenceNumber::new(0, 1)));
        assert_eq!(proxy.calculate_bitmap_base(), SequenceNumber::new(0, 2));
    }

    /// A sample can arrive before any heartbeat has named the range it sits in, so the ledger
    /// carries no entry at all for the sequence numbers below it. `missing_changes_for_heartbeat`
    /// already reads an absent entry as missing; the base has to agree, or it acknowledges a hole
    /// nobody ever sent.
    ///
    /// This is the reliable user-data path: `deliver_change_to_reader` marks the arriving sample
    /// received and buffers it when it is out of order, without filling in the gap behind it.
    #[test]
    fn a_sequence_number_missing_from_the_ledger_holds_the_bitmap_base_back() {
        let mut proxy = empty_writer_proxy();

        proxy.mark_change_received(SequenceNumber::new(0, 1), None);
        proxy.mark_change_received(SequenceNumber::new(0, 3), None);

        assert_eq!(
            proxy.calculate_bitmap_base(),
            SequenceNumber::new(0, 2),
            "SN 2 never arrived and has no ledger entry; the base must stop at it"
        );
    }

    /// Three heartbeat handlers each derived the ACKNACK base separately, and all three reached
    /// for the delivery cursor. Handing the base back together with the missing list is what
    /// stops a fourth caller from inventing a fourth source for it.
    #[test]
    fn process_heartbeat_answers_with_the_base_the_acknack_must_carry() {
        let mut proxy = empty_writer_proxy();

        let (base, missing) =
            proxy.process_heartbeat(SequenceNumber::new(0, 1), SequenceNumber::new(0, 3));
        assert_eq!(base, SequenceNumber::new(0, 1), "nothing has arrived yet");
        assert_eq!(
            missing,
            vec![SequenceNumber::new(0, 1), SequenceNumber::new(0, 2), SequenceNumber::new(0, 3)]
        );

        // One announcement, delivered once per NIC. Measured on a four-NIC host: the receive
        // path runs four times for the same sequence number.
        for _ in 0..4 {
            proxy.mark_change_received(SequenceNumber::new(0, 1), None);
        }

        let (base, missing) =
            proxy.process_heartbeat(SequenceNumber::new(0, 1), SequenceNumber::new(0, 3));
        assert_eq!(
            base,
            SequenceNumber::new(0, 2),
            "four copies of SN 1 still mean only SN 1 arrived"
        );
        assert_eq!(missing, vec![SequenceNumber::new(0, 2), SequenceNumber::new(0, 3)]);
    }

    /// A writer that pruned its history heartbeats a range starting above 1. Reporting base 1
    /// there names a sequence number the writer no longer holds, and claims nothing at all was
    /// received; the base belongs at the start of what the writer still has.
    #[test]
    fn bitmap_base_starts_where_the_writers_history_starts() {
        let mut proxy = empty_writer_proxy();
        proxy.process_heartbeat(SequenceNumber::new(0, 5), SequenceNumber::new(0, 7));

        assert_eq!(
            proxy.calculate_bitmap_base(),
            SequenceNumber::new(0, 5),
            "5 is the oldest sample the writer still has, and none of the range arrived"
        );
    }

    // Single-fragment submessages arriving out of order must accumulate;
    // missing set and completion track the union of received ranges.
    #[test]
    fn test_mark_frag_received_accumulates_out_of_order() {
        let mut proxy = empty_writer_proxy();
        let sn = SequenceNumber::new(0, 1);

        proxy.mark_frag_received(sn, 4, 3..4); // fragment 3
        proxy.mark_frag_received(sn, 4, 1..2); // fragment 1
        assert!(proxy.still_missing_fragments(sn));
        assert_eq!(proxy.first_incomplete_fragmented_sn(sn, sn), Some(sn));
        assert_eq!(proxy.get_ascending_missing_fn_list(sn), vec![2, 4]);

        proxy.mark_frag_received(sn, 4, 2..3); // fragment 2
        proxy.mark_frag_received(sn, 4, 4..5); // fragment 4
        assert!(proxy.all_fragments_received(sn));
        assert_eq!(proxy.first_incomplete_fragmented_sn(sn, sn), None);
    }

    // A submessage carrying several fragments passes a multi-element range.
    #[test]
    fn test_mark_frag_received_multi_fragment_range() {
        let mut proxy = empty_writer_proxy();
        let sn = SequenceNumber::new(0, 1);

        proxy.mark_frag_received(sn, 4, 1..3); // fragments 1, 2
        assert!(proxy.still_missing_fragments(sn));
        assert_eq!(proxy.first_incomplete_fragmented_sn(sn, sn), Some(sn));
        assert_eq!(proxy.get_ascending_missing_fn_list(sn), vec![3, 4]);

        proxy.mark_frag_received(sn, 4, 3..5); // fragments 3, 4
        assert!(proxy.all_fragments_received(sn));
    }

    // A HEARTBEAT that references a sequence number before any DATA_FRAG creates the change with
    // no fragment_info. A later fragment must still register so the sample is tracked as
    // fragmented and the reader can NACK_FRAG the rest.
    #[test]
    fn test_mark_frag_received_after_heartbeat_seeded_change() {
        let mut proxy = empty_writer_proxy();
        let sn = SequenceNumber::new(0, 1);

        proxy.process_heartbeat(sn, sn);
        assert!(!proxy.has_fragmented_changes(sn, sn));

        proxy.mark_frag_received(sn, 4, 1..2); // fragment 1

        assert!(proxy.has_fragmented_changes(sn, sn));
        assert!(proxy.still_missing_fragments(sn));
        assert_eq!(proxy.first_incomplete_fragmented_sn(sn, sn), Some(sn));
        assert_eq!(proxy.get_ascending_missing_fn_list(sn), vec![2, 3, 4]);
        // Still `Missing` by status, so the plain ACKNACK list names it and the writer would
        // resend it whole. This is why a wholly-lost request filters on `fragment_info` too.
        let bitmap_base = proxy.calculate_bitmap_base();
        assert_eq!(proxy.missing_changes_for_heartbeat(bitmap_base, sn, sn), vec![sn]);
    }

    fn whole_missing(proxy: &mut WriterProxy, last: i64, now: Instant) -> Vec<i64> {
        proxy
            .take_whole_missing_due(SequenceNumber::from_i64(last), now, Duration::from_millis(100))
            .into_iter()
            .map(|sn| sn.to_i64())
            .collect()
    }

    #[test]
    fn take_whole_missing_due_names_a_heartbeat_seeded_sample_with_no_fragments() {
        let mut proxy = empty_writer_proxy();
        proxy.process_heartbeat(SequenceNumber::from_i64(1), SequenceNumber::from_i64(2));
        assert_eq!(whole_missing(&mut proxy, 2, Instant::now()), vec![1, 2]);
    }

    #[test]
    fn take_whole_missing_due_skips_a_sample_with_any_fragment() {
        let mut proxy = empty_writer_proxy();
        let (sn1, sn2, sn3) =
            (SequenceNumber::from_i64(1), SequenceNumber::from_i64(2), SequenceNumber::from_i64(3));
        // sn 1: heartbeat first, then one fragment. sn 2: one fragment and no heartbeat entry.
        proxy.process_heartbeat(sn1, sn1);
        proxy.mark_frag_received(sn1, 4, 1..2);
        proxy.mark_frag_received(sn2, 4, 1..2);
        // sn 3: heartbeat-seeded, a fragment came, then the buffer was forgotten.
        proxy.process_heartbeat(sn1, sn3);
        proxy.mark_frag_received(sn3, 4, 1..2);
        proxy.forget_fragments(sn3);
        assert_eq!(whole_missing(&mut proxy, 3, Instant::now()), Vec::<i64>::new());
    }

    #[test]
    fn take_whole_missing_due_skips_received_and_irrelevant_samples() {
        let mut proxy = empty_writer_proxy();
        proxy.process_heartbeat(SequenceNumber::from_i64(1), SequenceNumber::from_i64(3));
        proxy.mark_change_received(SequenceNumber::from_i64(1), None);
        proxy.mark_change_irrelevant(SequenceNumber::from_i64(2));
        assert_eq!(whole_missing(&mut proxy, 3, Instant::now()), vec![3]);
    }

    fn request_due(proxy: &WriterProxy, last: i64, now: Instant) -> bool {
        proxy.has_request_due(SequenceNumber::from_i64(last), now, Duration::from_millis(100))
    }

    /// `has_request_due` answers exactly what the two takes would return, without marking.
    #[test]
    fn a_request_is_due_for_an_unasked_hole_and_not_again_until_it_changes() {
        let mut proxy = empty_writer_proxy();
        let sn1 = SequenceNumber::from_i64(1);
        proxy.mark_frag_received(sn1, 4, 1..2);
        let now = Instant::now();
        assert!(request_due(&proxy, 1, now), "a fragment hole nobody asked about");
        proxy.take_nackfrag_due(sn1, now, Duration::from_millis(100));
        assert!(!request_due(&proxy, 1, now), "asked, nothing changed");
        proxy.mark_frag_received(sn1, 4, 2..3);
        assert!(request_due(&proxy, 1, now), "the repair landed in part, so the rest is due");
    }

    #[test]
    fn a_request_is_due_for_a_wholly_lost_sample_until_asked() {
        let mut proxy = empty_writer_proxy();
        proxy.process_heartbeat(SequenceNumber::from_i64(1), SequenceNumber::from_i64(1));
        let now = Instant::now();
        assert!(request_due(&proxy, 1, now));
        whole_missing(&mut proxy, 1, now);
        assert!(!request_due(&proxy, 1, now + Duration::from_millis(50)));
        assert!(request_due(&proxy, 1, now + Duration::from_millis(100)), "the interval passed");
    }

    #[test]
    fn no_request_is_due_past_last_sn_or_below_the_cursor() {
        let mut proxy = empty_writer_proxy();
        proxy.process_heartbeat(SequenceNumber::from_i64(1), SequenceNumber::from_i64(2));
        assert!(!request_due(&proxy, 0, Instant::now()));
        proxy.set_expected_sn(SequenceNumber::from_i64(3));
        assert!(!request_due(&proxy, 2, Instant::now()), "and the backwards range must not panic");
    }

    /// Once everything up to `last_sn` is delivered the cursor sits past it. A range from the
    /// cursor to `last_sn` is then backwards, which panics in `BTreeMap::range`.
    #[test]
    fn whole_missing_queries_with_the_cursor_past_last_sn_find_nothing() {
        let mut proxy = empty_writer_proxy();
        // An empty ledger hides the panic: `range` on an empty map returns before checking.
        proxy.process_heartbeat(SequenceNumber::from_i64(1), SequenceNumber::from_i64(2));
        proxy.set_expected_sn(SequenceNumber::from_i64(3));
        assert_eq!(whole_missing(&mut proxy, 2, Instant::now()), Vec::<i64>::new());
        assert!(!proxy.has_whole_missing(SequenceNumber::from_i64(2)));
    }

    #[test]
    fn take_whole_missing_due_stops_at_last_sn() {
        let mut proxy = empty_writer_proxy();
        proxy.process_heartbeat(SequenceNumber::from_i64(1), SequenceNumber::from_i64(3));
        assert_eq!(whole_missing(&mut proxy, 2, Instant::now()), vec![1, 2]);
    }

    #[test]
    fn take_whole_missing_due_asks_once_per_interval() {
        let mut proxy = empty_writer_proxy();
        proxy.process_heartbeat(SequenceNumber::from_i64(1), SequenceNumber::from_i64(1));
        let now = Instant::now();
        assert_eq!(whole_missing(&mut proxy, 1, now), vec![1]);
        assert_eq!(
            whole_missing(&mut proxy, 1, now + Duration::from_millis(50)),
            Vec::<i64>::new()
        );
        assert_eq!(whole_missing(&mut proxy, 1, now + Duration::from_millis(100)), vec![1]);
    }

    #[test]
    fn take_whole_missing_due_stops_at_the_end_of_the_acknack_bitmap() {
        let mut proxy = empty_writer_proxy();
        proxy.process_heartbeat(SequenceNumber::from_i64(1), SequenceNumber::from_i64(1000));

        assert_eq!(whole_missing(&mut proxy, 1000, Instant::now()), (1..=256).collect::<Vec<_>>());
        assert_eq!(proxy.changes_from_writer.iter().count(), 1);
    }

    #[test]
    fn a_sample_received_after_a_request_leaves_the_request_time_of_the_others() {
        let mut proxy = empty_writer_proxy();
        proxy.process_heartbeat(SequenceNumber::from_i64(1), SequenceNumber::from_i64(3));
        let now = Instant::now();
        assert_eq!(whole_missing(&mut proxy, 3, now), vec![1, 2, 3]);

        proxy.mark_change_received(SequenceNumber::from_i64(2), None);

        assert_eq!(
            whole_missing(&mut proxy, 3, now + Duration::from_millis(50)),
            Vec::<i64>::new()
        );
        assert_eq!(whole_missing(&mut proxy, 3, now + Duration::from_millis(100)), vec![1, 3]);
    }

    #[test]
    fn fragment_set_counts_each_fragment_once_across_word_boundaries() {
        let mut set = FragmentSet::new();
        assert_eq!(set.len(), 0);
        for fragment in [1, 63, 64, 65, 782] {
            assert!(set.insert(fragment), "first insert of {fragment} is new");
        }
        assert!(!set.insert(64), "a duplicate is not counted again");
        assert_eq!(set.len(), 5);
        assert!(set.contains(&63) && set.contains(&64) && set.contains(&782));
        assert!(!set.contains(&2) && !set.contains(&10_000), "absent and past-the-end");

        set.clear();
        assert_eq!(set.len(), 0);
        assert!(!set.contains(&64));
    }

    /// A HEARTBEAT_FRAG's `lastFragmentNum` is unvalidated wire data, and the missing list walks
    /// one entry per fragment, so a bogus total would ask for a multi-gigabyte allocation.
    #[test]
    fn a_bogus_fragment_total_is_clamped_to_what_a_sample_can_hold() {
        let mut proxy = empty_writer_proxy();
        let seq_num = SequenceNumber::from_i64(1);

        proxy.seed_fragment_total(seq_num, u32::MAX);

        let total = proxy
            .changes_from_writer
            .get(seq_num)
            .and_then(|range| range.fragment_info.as_ref())
            .map(|info| info.total_fragments);
        assert_eq!(total, Some(MAX_FRAGMENTS_PER_SAMPLE));
    }

    /// A proxy whose SAMPLE_LOST notifications land in the returned counter.
    #[allow(clippy::type_complexity)]
    fn counting_writer_proxy() -> (WriterProxy, Arc<std::sync::atomic::AtomicUsize>) {
        let lost = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = lost.clone();
        let callback: Arc<dyn Fn(StatusKind, Option<Arc<dyn StatusInfo>>) + Send + Sync> =
            Arc::new(move |kind, _| {
                if kind == StatusKind::SAMPLE_LOST {
                    seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            });
        let pub_data = PublicationBuiltinTopicData::default();
        let proxy = WriterProxy::new(
            pub_data.endpoint_guid(),
            pub_data.endpoint_guid().entity_id(),
            Vec::new(),
            Vec::new(),
            0,
            pub_data,
            Arc::new(Mutex::new(Some(callback))),
        );
        (proxy, lost)
    }

    type Status = ChangeFromWriterStatusKind;

    /// Status and fragments of a writer's changes, kept per sequence number.
    #[derive(Default)]
    struct ReferenceLedger {
        statuses: std::collections::BTreeMap<i64, Status>,
        /// Total and received fragment numbers of each sequence number with a `fragment_info`.
        fragments: std::collections::BTreeMap<i64, (u32, BTreeSet<u32>)>,
        announced_range: Option<(i64, i64)>,
    }

    impl ReferenceLedger {
        fn status(&self, seq_num: i64) -> Status {
            match (self.statuses.get(&seq_num), self.announced_range) {
                (Some(status), _) => *status,
                (None, Some((first, last))) if first <= seq_num && seq_num <= last => {
                    Status::Missing
                }
                _ => Status::Unknown,
            }
        }

        fn has_incomplete_fragments(&self, seq_num: i64) -> bool {
            self.fragments
                .get(&seq_num)
                .is_some_and(|(total, received)| received.len() != *total as usize)
        }

        fn is_settled(&self, seq_num: i64) -> bool {
            match self.statuses.get(&seq_num) {
                Some(Status::Received) => !self.has_incomplete_fragments(seq_num),
                Some(Status::Irrelevant) => true,
                _ => false,
            }
        }

        fn count_status_between(&self, first: i64, last: i64, status: Status) -> usize {
            (first..=last).filter(|seq_num| self.status(*seq_num) == status).count()
        }

        fn drop_below(&mut self, first: i64) {
            self.statuses = self.statuses.split_off(&first);
            self.fragments = self.fragments.split_off(&first);
            self.announced_range = self
                .announced_range
                .map(|(first_announced, last_announced)| {
                    (first_announced.max(first), last_announced)
                })
                .filter(|(first_announced, last_announced)| first_announced <= last_announced);
        }

        /// Applies a HEARTBEAT received while the cursor is at `expected`. Returns the number of
        /// `Missing` sequence numbers it drops.
        fn fold_heartbeat(&mut self, first: i64, last: i64, expected: i64) -> usize {
            let lost_count = match self.announced_range {
                Some((first_announced, last_announced)) => self.count_status_between(
                    first_announced.max(expected),
                    last_announced.min(first - 1),
                    Status::Missing,
                ),
                None => 0,
            };
            self.drop_below(first);

            let first = first.max(expected);
            if first <= last {
                self.announced_range = Some(match self.announced_range {
                    Some((first_announced, last_announced)) => {
                        (first_announced.min(first), last_announced.max(last))
                    }
                    None => (first, last),
                });
            }

            lost_count
        }

        fn mark_received(&mut self, seq_num: i64) {
            if self.status(seq_num) != Status::Irrelevant {
                self.statuses.insert(seq_num, Status::Received);
            }
        }

        fn create_fragments_if_absent(&mut self, seq_num: i64, total: u32) {
            let status = self.status(seq_num);
            if self.fragments.contains_key(&seq_num) || status == Status::Irrelevant {
                return;
            }

            let status = if status == Status::Unknown { Status::Received } else { status };
            self.statuses.insert(seq_num, status);
            self.fragments.insert(seq_num, (total, BTreeSet::new()));
        }

        fn mark_frag_received(&mut self, seq_num: i64, total: u32, fragment: u32) {
            self.create_fragments_if_absent(seq_num, total);
            let Some((stored_total, received)) = self.fragments.get_mut(&seq_num) else {
                return;
            };

            if *stored_total != total {
                *stored_total = total;
                received.retain(|fragment| *fragment <= total);
            }
            if (1..=total).contains(&fragment) {
                received.insert(fragment);
            }
        }

        fn forget_fragments(&mut self, seq_num: i64) {
            if let Some((_, received)) = self.fragments.get_mut(&seq_num) {
                received.clear();
            }
        }

        fn mark_irrelevant(&mut self, seq_num: i64) {
            self.statuses.insert(seq_num, Status::Irrelevant);
            self.fragments.remove(&seq_num);
        }

        fn remove(&mut self, seq_num: i64) {
            self.statuses.remove(&seq_num);
            self.fragments.remove(&seq_num);
        }

        fn bitmap_base(&self) -> i64 {
            let first_recorded = self.statuses.keys().next().copied();
            let first_announced = self.announced_range.map(|(first, _)| first);
            let Some(mut next) = first_recorded.into_iter().chain(first_announced).min() else {
                return 1;
            };

            while self.is_settled(next) {
                next += 1;
            }
            next
        }

        /// The sequence numbers in `first..=last` an ACKNACK requests.
        fn missing(&self, first: i64, last: i64) -> Vec<i64> {
            let last = last.min(self.bitmap_base() + ACKNACK_BITMAP_LAST_OFFSET);

            (first..=last)
                .filter(|seq_num| {
                    matches!(self.statuses.get(seq_num), None | Some(Status::Missing))
                })
                .collect()
        }
    }

    /// Applies random operations to a `WriterProxy` and to a `ReferenceLedger`, and compares
    /// both after each operation.
    #[test]
    fn ledger_matches_the_reference_across_random_operations() {
        use rand::{rngs::StdRng, Rng, SeedableRng};
        for seed in 0..8u64 {
            let mut rng = StdRng::seed_from_u64(seed);
            let (mut real, real_lost) = counting_writer_proxy();
            let mut reference = ReferenceLedger::default();
            let mut reference_lost = 0usize;
            let sn = SequenceNumber::from_i64;
            let mut high = 1i64;
            for step in 0..2_000 {
                let label = format!("seed {seed} step {step}");
                match rng.random_range(0..10) {
                    0..=2 => {
                        // HEARTBEAT: mostly sliding, sometimes jumping, regressing or empty.
                        high += rng.random_range(0..4);
                        let first = (high - rng.random_range(0..40)).max(1)
                            + if rng.random_bool(0.1) { rng.random_range(0..30) } else { 0 };
                        let last = if rng.random_bool(0.05) { first - 1 } else { high };
                        let expected = real.expected_sn.to_i64();
                        let eff_first = real.fold_heartbeat(sn(first), sn(last));
                        reference_lost += reference.fold_heartbeat(first, last, expected);
                        let bitmap_base = real.calculate_bitmap_base();
                        assert_eq!(bitmap_base.to_i64(), reference.bitmap_base(), "{label}: base");
                        let missing: Vec<i64> = real
                            .missing_changes_for_heartbeat(bitmap_base, eff_first, sn(last))
                            .iter()
                            .map(|seq_num| seq_num.to_i64())
                            .collect();
                        assert_eq!(
                            missing,
                            reference.missing(eff_first.to_i64(), last),
                            "{label}: missing"
                        );
                        assert_eq!(
                            real.has_fragmented_changes(sn(first), sn(last)),
                            (first..=last).any(|n| reference.has_incomplete_fragments(n)),
                            "{label}: has_fragmented_changes"
                        );
                        // As the receive path does right after every heartbeat.
                        real.flush_buffered_changes();
                    }
                    3 => {
                        let n = rng.random_range(1..=high + 2);
                        real.mark_change_received(sn(n), None);
                        reference.mark_received(n);
                    }
                    4 => {
                        let n = rng.random_range(1..=high + 2);
                        let total = rng.random_range(1..6u32);
                        let fragment = rng.random_range(1..=total);
                        real.mark_frag_received(sn(n), total, [fragment]);
                        reference.mark_frag_received(n, total, fragment);
                    }
                    5 => {
                        let n = rng.random_range(1..=high + 2);
                        let total = rng.random_range(1..6u32);
                        real.seed_fragment_total(sn(n), total);
                        reference.create_fragments_if_absent(n, total);
                    }
                    6 => {
                        let n = rng.random_range(1..=high + 2);
                        real.forget_fragments(sn(n));
                        reference.forget_fragments(n);
                    }
                    7 => {
                        let n = rng.random_range(1..=high + 2);
                        real.mark_change_irrelevant(sn(n));
                        reference.mark_irrelevant(n);
                    }
                    8 => {
                        // The receive path buffers only what is past the cursor.
                        let n = rng.random_range(1..=high + 2).max(real.expected_sn.to_i64() + 1);
                        real.add_buffered_change(buffered_change(n));
                        let limit = rng.random_range(1..4) * 16;
                        let expected = real.expected_sn;
                        let released = real.give_up_oldest_hole_if_full(limit);

                        // A give-up releases the oldest buffered change and drops what is below it.
                        if let Some(first_buffered) = released.first().map(|c| c.sequence_number) {
                            let first_buffered = first_buffered.to_i64();
                            if expected != SequenceNumber::UNKNOWN {
                                let expected = expected.to_i64();
                                let gapped = reference.count_status_between(
                                    expected,
                                    first_buffered - 1,
                                    Status::Irrelevant,
                                );
                                let lost = (first_buffered - expected) as usize - gapped;
                                reference_lost += lost.min(MAX_GIVE_UP_REPORTS as usize);
                            }
                            reference.drop_below(first_buffered);
                        }
                    }
                    _ => {
                        let n = rng.random_range(1..=high + 2);
                        real.remove_change_from_writer_by_sn(sn(n));
                        reference.remove(n);
                    }
                }

                for n in 1..=high + 3 {
                    assert_eq!(
                        real.get_change_from_writer_status_kind(sn(n)),
                        reference.status(n),
                        "{label}: status of {n}"
                    );
                    let real_fragments = real
                        .changes_from_writer
                        .get(sn(n))
                        .and_then(|range| range.fragment_info.as_ref())
                        .map(|info| {
                            (info.total_fragments, info.received_fragments.len(), info.is_complete)
                        });
                    let reference_fragments =
                        reference.fragments.get(&n).map(|(total, received)| {
                            (*total, received.len(), !reference.has_incomplete_fragments(n))
                        });
                    assert_eq!(real_fragments, reference_fragments, "{label}: fragments of {n}");
                }
                assert_eq!(
                    real_lost.load(std::sync::atomic::Ordering::Relaxed),
                    reference_lost,
                    "{label}: SAMPLE_LOST count"
                );
                assert_eq!(
                    real.incomplete_fragmented,
                    real.recount_incomplete_fragmented(),
                    "{label}: incomplete fragment counter"
                );
            }
        }
    }

    /// A heartbeat whose first_sn jumps over buffered samples moves the cursor there first. The
    /// flush that follows must leave the cursor one past the last sample it released, not one
    /// step further for every sample popped, or the samples after them are never delivered.
    #[test]
    fn a_first_sn_jump_does_not_push_the_cursor_past_buffered_samples() {
        let mut proxy = empty_writer_proxy();
        proxy.set_expected_sn(SequenceNumber::from_i64(5));
        for seq_num in 6..=20 {
            proxy.add_buffered_change(buffered_change(seq_num));
        }
        proxy.process_heartbeat(SequenceNumber::from_i64(10), SequenceNumber::from_i64(20));

        let flushed: Vec<i64> =
            proxy.flush_buffered_changes().iter().map(|c| c.sequence_number.to_i64()).collect();

        assert_eq!(flushed, (6..=20).collect::<Vec<_>>());
        assert_eq!(proxy.expected_sn(), SequenceNumber::from_i64(21));
    }

    /// A GAP sets the cursor past its range before flushing, so buffered samples below the new
    /// cursor are released too; they must not push it further.
    #[test]
    fn a_gap_past_buffered_samples_leaves_the_cursor_after_the_last_released() {
        let mut proxy = empty_writer_proxy();
        proxy.set_expected_sn(SequenceNumber::from_i64(3));
        for seq_num in 6..=9 {
            proxy.add_buffered_change(buffered_change(seq_num));
        }
        proxy.set_expected_sn(SequenceNumber::from_i64(8)); // GAP 3..=7

        let flushed: Vec<i64> =
            proxy.flush_buffered_changes().iter().map(|c| c.sequence_number.to_i64()).collect();

        assert_eq!(flushed, vec![6, 7, 8, 9]);
        assert_eq!(proxy.expected_sn(), SequenceNumber::from_i64(10));
    }

    /// A half-received sample sits in the ledger as `Received`, so giving it up reported
    /// nothing; a gapped one is not a loss at all. Both are abandoned here alike.
    #[test]
    fn giving_up_a_hole_reports_every_sample_the_writer_still_owed() {
        let (mut proxy, lost) = counting_writer_proxy();
        proxy.set_expected_sn(SequenceNumber::from_i64(1));
        proxy.mark_frag_received(SequenceNumber::from_i64(1), 4, [1]); // a loss: half received
        proxy.mark_change_irrelevant(SequenceNumber::from_i64(2)); // not a loss: gapped
                                                                   // 3 is never heard of at all, which is still a loss.
        for seq_num in 4..=7 {
            proxy.add_buffered_change(buffered_change(seq_num));
        }

        proxy.give_up_oldest_hole_if_full(16);

        assert_eq!(lost.load(std::sync::atomic::Ordering::Relaxed), 2);
    }

    /// A HEARTBEAT_FRAG only announces how far the writer has got, so it cannot raise a total
    /// the DATA_FRAGs already settled -- doing so left the sample impossible to finish.
    #[test]
    fn a_heartbeat_frag_cannot_raise_a_total_the_data_frags_settled() {
        let mut proxy = empty_writer_proxy();
        let seq_num = SequenceNumber::from_i64(1);
        proxy.mark_frag_received(seq_num, 4, [1, 2, 3, 4]);

        proxy.seed_fragment_total(seq_num, 10_000);

        assert!(!proxy.still_missing_fragments(seq_num));
    }

    /// A fresh proxy sits at `expected_sn == UNKNOWN`, which is -2^32. Counting losses from
    /// there reported billions of samples nobody sent and pinned the receive thread for hours.
    #[test]
    fn an_unprimed_proxy_gives_up_without_reporting_a_loss_per_sequence_number() {
        let (mut proxy, lost) = counting_writer_proxy();
        for seq_num in 2..=5 {
            proxy.add_buffered_change(buffered_change(seq_num));
        }

        let released = proxy.give_up_oldest_hole_if_full(16);

        assert_eq!(
            released.iter().map(|c| c.sequence_number().to_i64()).collect::<Vec<_>>(),
            vec![2, 3, 4, 5]
        );
        assert_eq!(lost.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    /// Nothing stops a peer naming a sequence number far ahead of the cursor, and one callback
    /// per sample in that span would never return.
    #[test]
    fn giving_up_a_hole_caps_how_many_losses_it_reports() {
        let (mut proxy, lost) = counting_writer_proxy();
        proxy.set_expected_sn(SequenceNumber::from_i64(1));
        for seq_num in 1_000_000..=1_000_003 {
            proxy.add_buffered_change(buffered_change(seq_num));
        }

        proxy.give_up_oldest_hole_if_full(16);

        assert_eq!(lost.load(std::sync::atomic::Ordering::Relaxed), MAX_GIVE_UP_REPORTS as usize);
    }

    /// The writer still holds the abandoned sample, so its next heartbeat reaches back past
    /// `expected_sn`. Reopening it there walked the ACKNACK base backwards.
    #[test]
    fn a_heartbeat_does_not_reopen_a_sample_the_reader_has_moved_past() {
        let mut proxy = empty_writer_proxy();
        proxy.set_expected_sn(SequenceNumber::from_i64(1));
        for seq_num in 2..=5 {
            proxy.add_buffered_change(buffered_change(seq_num));
        }
        proxy.give_up_oldest_hole_if_full(16);

        let (base, missing) =
            proxy.process_heartbeat(SequenceNumber::from_i64(1), SequenceNumber::from_i64(6));

        assert_eq!(base.to_i64(), 6);
        assert_eq!(missing.iter().map(|sn| sn.to_i64()).collect::<Vec<_>>(), vec![6]);
    }

    /// The cursor and the ACKNACK base read "settled" the same way: a sample whose first
    /// fragment arrived before any heartbeat is stamped `Received` but is still short of
    /// fragments, and it stops both of them.
    #[test]
    fn the_cursor_and_the_acknack_base_stop_at_the_same_sequence_number() {
        let mut proxy = empty_writer_proxy();
        proxy.set_expected_sn(SequenceNumber::from_i64(1));
        proxy.mark_change_received(SequenceNumber::from_i64(1), None);
        proxy.mark_frag_received(SequenceNumber::from_i64(2), 2, [1]);
        proxy.mark_change_received(SequenceNumber::from_i64(3), None);

        proxy.advance_expected_sn_over_settled();

        assert_eq!(proxy.calculate_bitmap_base(), SequenceNumber::from_i64(2));
        assert_eq!(proxy.expected_sn(), proxy.calculate_bitmap_base());
    }

    /// A HEARTBEAT_FRAG arriving first seeds a total from `lastFragmentNum`; only the DATA_FRAGs
    /// carry the real one, so they have to be able to lower it or the sample never completes.
    #[test]
    fn data_frags_lower_a_total_a_heartbeat_frag_seeded_too_high() {
        let mut proxy = empty_writer_proxy();
        let seq_num = SequenceNumber::from_i64(1);
        proxy.seed_fragment_total(seq_num, 10);

        proxy.mark_frag_received(seq_num, 2, [1, 2]);

        assert!(!proxy.still_missing_fragments(seq_num));
    }

    /// A second DATA_FRAG for a settled sample may carry a smaller `sampleSize`. Lowering the
    /// total while keeping the fragments above it left `len() == total` unreachable for good.
    #[test]
    fn a_lowered_fragment_total_takes_the_fragments_above_it() {
        let mut proxy = empty_writer_proxy();
        let seq_num = SequenceNumber::from_i64(1);
        proxy.mark_frag_received(seq_num, 4, [1, 2, 3, 4]);

        proxy.mark_frag_received(seq_num, 2, [1, 2]);

        assert!(!proxy.still_missing_fragments(seq_num));
    }

    /// 63 is the top bit of the first word and 64 the bottom of the second.
    #[test]
    fn truncating_a_fragment_set_drops_only_what_is_above_the_new_total() {
        let mut set = FragmentSet::new();
        for fragment in [1, 63, 64, 65, 200] {
            set.insert(fragment);
        }

        set.truncate(64);

        assert_eq!(set.len(), 3);
        assert!(set.contains(&1) && set.contains(&63) && set.contains(&64));
        assert!(!set.contains(&65) && !set.contains(&200));
    }

    fn buffered_change(seq_num: i64) -> Arc<CacheChange> {
        // 4-byte payload, so the byte bound in these tests is four changes wide.
        Arc::new(CacheChange::new(
            crate::rtps::common::types::ChangeKind::Alive,
            Guid::default(),
            crate::common::instance_handle::InstanceHandle::NIL,
            SequenceNumber::from_i64(seq_num),
            vec![0u8; 4],
            None,
        ))
    }

    /// Marks `seq_nums` received and buffers a change for each.
    fn receive_and_buffer(proxy: &mut WriterProxy, seq_nums: &[i64]) {
        for seq_num in seq_nums {
            proxy.mark_change_received(SequenceNumber::from_i64(*seq_num), None);
            proxy.add_buffered_change(buffered_change(*seq_num));
        }
    }

    fn flushed_sequence_numbers(proxy: &mut WriterProxy) -> Vec<i64> {
        proxy
            .flush_buffered_changes()
            .iter()
            .map(|change| change.sequence_number.to_i64())
            .collect()
    }

    #[test]
    fn flush_releases_every_buffered_change_below_the_cursor_in_ascending_order() {
        let mut proxy = empty_writer_proxy();
        proxy.set_expected_sn(SequenceNumber::from_i64(1));
        receive_and_buffer(&mut proxy, &[4, 2, 3]);
        assert_eq!(proxy.buffered_bytes, 12);

        proxy.mark_change_received(SequenceNumber::from_i64(1), None);

        assert_eq!(flushed_sequence_numbers(&mut proxy), vec![2, 3, 4]);
        assert_eq!(proxy.expected_sn().to_i64(), 5);
        assert_eq!(proxy.buffered_bytes, 0);
        assert!(proxy.buffered_change.is_empty());
    }

    #[test]
    fn flush_keeps_the_buffered_changes_above_the_cursor() {
        let mut proxy = empty_writer_proxy();
        proxy.set_expected_sn(SequenceNumber::from_i64(1));
        receive_and_buffer(&mut proxy, &[2, 3, 6]);

        proxy.mark_change_received(SequenceNumber::from_i64(1), None);

        assert_eq!(flushed_sequence_numbers(&mut proxy), vec![2, 3]);
        assert_eq!(proxy.expected_sn().to_i64(), 4);
        assert_eq!(proxy.buffered_bytes, 4);
        assert_eq!(proxy.buffered_change.len(), 1);
    }

    /// A hole the writer never fills would otherwise make the reader hold every later sample.
    #[test]
    fn a_full_in_order_buffer_gives_up_the_oldest_hole() {
        let mut proxy = empty_writer_proxy();
        proxy.set_expected_sn(SequenceNumber::from_i64(1));
        for seq_num in 2..=5 {
            proxy.add_buffered_change(buffered_change(seq_num));
        }

        let released = proxy.give_up_oldest_hole_if_full(16);

        let seq_nums: Vec<i64> =
            released.iter().map(|change| change.sequence_number().to_i64()).collect();
        assert_eq!(seq_nums, vec![2, 3, 4, 5]);
        assert_eq!(proxy.expected_sn(), SequenceNumber::from_i64(6));
    }

    /// Only the run that follows the oldest hole is released. A later hole may still be
    /// repaired, so the samples behind it stay buffered.
    #[test]
    fn giving_up_the_oldest_hole_leaves_the_next_one_buffered() {
        let (mut proxy, lost) = counting_writer_proxy();
        proxy.set_expected_sn(SequenceNumber::from_i64(1));
        // 1 and 4 are holes; 2, 3, 5, 6 arrived.
        for seq_num in [2, 3, 5, 6] {
            proxy.add_buffered_change(buffered_change(seq_num));
        }

        let released = proxy.give_up_oldest_hole_if_full(16);

        let seq_nums: Vec<i64> =
            released.iter().map(|change| change.sequence_number().to_i64()).collect();
        assert_eq!(seq_nums, vec![2, 3]);
        assert_eq!(proxy.expected_sn(), SequenceNumber::from_i64(4));
        assert_eq!(lost.load(std::sync::atomic::Ordering::Relaxed), 1, "only sample 1 is given up");
    }

    /// The total must fall as changes flush and must not count a duplicate twice, or the bound
    /// fires on a buffer that is not full.
    #[test]
    fn the_buffered_byte_total_tracks_what_the_buffer_holds() {
        let mut proxy = empty_writer_proxy();
        proxy.set_expected_sn(SequenceNumber::from_i64(1));
        for seq_num in [2, 3, 4, 3] {
            proxy.add_buffered_change(buffered_change(seq_num));
        }

        // Three distinct changes, 12 bytes: one short of the bound.
        assert!(proxy.give_up_oldest_hole_if_full(16).is_empty(), "a duplicate counted twice");
        // Under the limit the reader still waits: the hole may yet be repaired.
        assert_eq!(proxy.expected_sn(), SequenceNumber::from_i64(1));

        proxy.set_expected_sn(SequenceNumber::from_i64(2));
        proxy.flush_buffered_changes();
        proxy.add_buffered_change(buffered_change(9));

        assert!(proxy.give_up_oldest_hole_if_full(16).is_empty(), "flushed bytes not given back");
    }

    fn holds_fragment(proxy: &WriterProxy, seq_num: SequenceNumber, fragment: u32) -> bool {
        proxy
            .changes_from_writer
            .get(seq_num)
            .and_then(|range| range.fragment_info.as_ref())
            .is_some_and(|info| info.received_fragments.contains(&fragment))
    }

    /// A heartbeat covers a range, so the scan may settle on any change in it. The answer has to
    /// say which one.
    #[test]
    fn first_incomplete_fragmented_sn_names_the_sequence_number_it_answered_for() {
        let mut proxy = empty_writer_proxy();
        let sn1 = SequenceNumber::new(0, 1);
        let sn2 = SequenceNumber::new(0, 2);

        // Two fragmented samples in flight, each short of a *different* fragment.
        proxy.mark_frag_received(sn1, 4, [1, 3, 4]); // SN 1 is missing fragment 2
        proxy.mark_frag_received(sn2, 4, [1, 2, 3]); // SN 2 is missing fragment 4

        let answered_for = proxy
            .first_incomplete_fragmented_sn(sn1, sn2)
            .expect("both samples are incomplete, so something must be reported");

        assert_eq!(answered_for, sn1, "the scan settled on the first incomplete change");
        assert_eq!(proxy.get_ascending_missing_fn_list(answered_for), vec![2]);
    }

    /// Every fragment named must be one the nacked sample is actually missing.
    #[test]
    fn every_nacked_fragment_must_be_missing_from_the_sn_the_nack_carries() {
        let mut proxy = empty_writer_proxy();
        let sn1 = SequenceNumber::new(0, 1);
        let sn2 = SequenceNumber::new(0, 2);

        proxy.mark_frag_received(sn1, 4, [1, 3, 4]); // SN 1 is missing fragment 2
        proxy.mark_frag_received(sn2, 4, [1, 2, 3]); // SN 2 is missing fragment 4

        let nacked_sn = proxy
            .first_incomplete_fragmented_sn(sn1, sn2)
            .expect("both samples are incomplete, so a repair request is owed");

        for fragment in proxy.get_ascending_missing_fn_list(nacked_sn) {
            assert!(
                !holds_fragment(&proxy, nacked_sn, fragment),
                "NACK_FRAG is stamped writer_sn={nacked_sn:?} but names fragment {fragment}, \
                 which that sample already holds"
            );
        }
    }

    /// A short sample behind a complete one must still be nacked; naming the complete sample
    /// leaves the short one unrepairable.
    #[test]
    fn an_earlier_short_sample_is_nacked_even_when_the_last_one_is_whole() {
        let mut proxy = empty_writer_proxy();
        let sn1 = SequenceNumber::new(0, 1);
        let sn2 = SequenceNumber::new(0, 2);

        proxy.mark_frag_received(sn1, 4, [1, 3, 4]); // SN 1 is missing fragment 2
        proxy.mark_frag_received(sn2, 4, [1, 2, 3, 4]); // SN 2 is whole

        let nacked_sn = proxy
            .first_incomplete_fragmented_sn(sn1, sn2)
            .expect("SN 1 is incomplete, so a repair request is owed");

        assert_eq!(nacked_sn, sn1, "the request must name the sample that is actually short");
        assert_eq!(proxy.get_ascending_missing_fn_list(nacked_sn), vec![2]);
        assert!(proxy.still_missing_fragments(nacked_sn), "the nacked sample really is short");
    }

    /// The NACK_FRAG retry re-arms itself for as long as this reports something missing, so a
    /// completed sample has to report `None` or the timer never stops.
    #[test]
    fn a_completed_sample_reports_nothing_missing() {
        let mut proxy = empty_writer_proxy();
        let sn = SequenceNumber::new(0, 1);

        proxy.mark_frag_received(sn, 4, [1, 3]);
        assert!(
            proxy.first_incomplete_fragmented_sn(sn, sn).is_some(),
            "2 and 4 are still missing"
        );

        proxy.mark_frag_received(sn, 4, [2, 4]);
        assert!(proxy.all_fragments_received(sn));
        assert_eq!(
            proxy.first_incomplete_fragmented_sn(sn, sn),
            None,
            "a whole sample must end the retry loop"
        );
    }

    /// A partially received sample is invisible to ACKNACK, so only a NACK_FRAG can recover it.
    ///
    /// `mark_frag_received` stamps the change `Received` on the first fragment, which takes it
    /// out of `missing_changes_for_heartbeat`. `handle_heartbeat_message` must therefore route on
    /// "is anything in this range short of fragments" -- not on whether the *last* sample is
    /// whole. Routing on the latter sends a plain ACKNACK that omits the short sample, nothing
    /// asks for it again, and the writer stops heartbeating once the rest is acked: permanent
    /// loss on a RELIABLE reader rather than a delay.
    #[test]
    fn a_short_earlier_sample_is_invisible_to_acknack() {
        let mut proxy = empty_writer_proxy();
        let sn1 = SequenceNumber::new(0, 1);
        let sn2 = SequenceNumber::new(0, 2);

        proxy.mark_frag_received(sn1, 4, [1, 3, 4]); // SN 1 is short of fragment 2
        proxy.mark_frag_received(sn2, 4, [1, 2, 3, 4]); // SN 2 is whole

        // The two predicates the routing decision can be built from disagree here. This is the
        // case the old condition got wrong.
        assert!(
            proxy.has_fragmented_changes(sn1, sn2),
            "SN 1 is short, so a NACK_FRAG is owed for this heartbeat range"
        );
        assert!(
            proxy.all_fragments_received(sn2),
            "...while the range's last sample is whole, which is what used to force the ACKNACK \
             branch"
        );

        // And the ACKNACK branch could not have recovered SN 1 anyway.
        assert!(
            !proxy
                .missing_changes_for_heartbeat(proxy.calculate_bitmap_base(), sn1, sn2)
                .contains(&sn1),
            "SN 1 is marked Received once any fragment arrives, so an ACKNACK never lists it; \
             taking the ACKNACK branch here loses the sample outright"
        );
    }

    /// The same guard through serialization, since the sequence number is a wire field.
    #[test]
    fn the_nack_frag_on_the_wire_names_the_short_sample() {
        let mut proxy = empty_writer_proxy();
        let sn1 = SequenceNumber::new(0, 1);
        let sn2 = SequenceNumber::new(0, 2);

        proxy.mark_frag_received(sn1, 4, [1, 3, 4]); // SN 1 is missing fragment 2
        proxy.mark_frag_received(sn2, 4, [1, 2, 3, 4]); // SN 2 is whole

        let nacked_sn = proxy.first_incomplete_fragmented_sn(sn1, sn2).expect("SN 1 is incomplete");
        let mut missing = proxy.get_ascending_missing_fn_list(nacked_sn);

        let reader_guid = Guid::new([1u8; 12], EntityId::SEDP_BUILTIN_PUBLICATIONS_READER);
        let writer_guid = Guid::new([2u8; 12], EntityId::SEDP_BUILTIN_PUBLICATIONS_WRITER);

        let (messages, consumed_count) = MessageCreator::create_multiple_nackfrag_msgs(
            reader_guid,
            writer_guid,
            reader_guid.entity_id(),
            writer_guid.entity_id(),
            nacked_sn,
            &mut missing,
            1,
        )
        .expect("the NACK_FRAG message must serialize");
        assert_eq!(messages.len(), 1, "a single window fits one datagram");
        assert_eq!(consumed_count, 1, "one count per NACK_FRAG submessage");

        let from_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
        let mut receiver = MessageReceiver::new(writer_guid.prefix(), &from_addr);
        receiver.init(&Bytes::from(messages[0].to_vec())).expect("the message must parse back");

        let submessages = receiver.parse_submessages();
        let nack_frags: Vec<_> = submessages
            .iter()
            .filter_map(|submessage| match submessage {
                TypedSubmessage::NackFrag(_, nack_frag) => Some(*nack_frag),
                _ => None,
            })
            .collect();

        assert_eq!(nack_frags.len(), 1, "one bitmap window per round");
        assert_eq!(nack_frags[0].writer_sn, sn1, "the wire must name the short sample");
        assert_eq!(nack_frags[0].fragment_number_state.extract_numbers(), vec![2]);
    }

    /// Eviction destroys the buffered bytes but leaves the ledger untouched unless something
    /// retracts the arrival record too. Forgetting must reset the change to "nothing received",
    /// not just clear the completion flag, or the reader would re-ask for only the fragments it
    /// never actually has.
    #[test]
    fn an_evicted_reassembly_is_re_requested_from_the_start() {
        let mut proxy = empty_writer_proxy();
        let sn = SequenceNumber::new(0, 1);

        proxy.mark_frag_received(sn, 4, [1, 2]);
        assert_eq!(proxy.get_ascending_missing_fn_list(sn), vec![3, 4]);

        proxy.forget_fragments(sn);

        assert_eq!(
            proxy.get_ascending_missing_fn_list(sn),
            vec![1, 2, 3, 4],
            "the buffer behind this entry is gone; nothing may be treated as received"
        );
        assert!(!proxy.all_fragments_received(sn));
    }

    /// A fragment number outside the sample's total must never be recorded. Left unbounded, a
    /// range that names numbers beyond `total_fragments` could fill `received_fragments` to the
    /// same count as `total_fragments` while the buffer backing it holds none of the real bytes.
    #[test]
    fn mark_frag_received_rejects_fragment_numbers_outside_the_total() {
        let mut proxy = empty_writer_proxy();
        let sn = SequenceNumber::new(0, 1);

        proxy.mark_frag_received(sn, 4, 5..9);

        assert_eq!(proxy.get_ascending_missing_fn_list(sn), vec![1, 2, 3, 4]);
        assert!(!proxy.all_fragments_received(sn));
    }
}
