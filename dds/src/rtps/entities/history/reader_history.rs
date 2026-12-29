use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex, Weak},
};

use log::debug;

use crate::{
    common::instance_handle::InstanceHandle,
    core::types::LENGTH_UNLIMITED,
    infrastructure::history_cache::HistoryCache as dcps_history_cache,
    rtps::{
        builtin::builtin_endpoints::BUILTIN_ENDPOINT_HISTORYCACHE_CAPACITY,
        common::{
            entity_id::EntityId,
            guid::Guid,
            rtps_error_code::{RtpsError, RtpsErrorCode, RtpsResult},
            sequence::SequenceNumber,
        },
        entities::history::{
            cache_change::CacheChange,
            cache_change_pool::{ArcChangePool, MAX_POOL_CAP},
            history_cache::HistoryCache,
        },
    },
    subscription::data_reader_history::ReaderChangeId,
};

// A remote writer's open coherent set: identified by its first member's sequence
// number, members held back until the set end is observed.
#[derive(Debug)]
struct PendingCoherentSet {
    set_start_sn: SequenceNumber,
    changes: Vec<Arc<CacheChange>>,
}

// The outcome of closing a remote writer's open coherent set.
#[derive(Debug)]
pub(crate) enum CoherentSetCloseResult {
    // The writer had no open set to close.
    NoOpenSet,
    // A member is missing or out of place, so none of the set is delivered.
    Incomplete,
    // Every member of the set arrived, in order.
    Complete(Vec<Arc<CacheChange>>),
}

impl CoherentSetCloseResult {
    // The members of a set that closed complete, and nothing for the other two outcomes.
    pub(crate) fn into_complete_members(self) -> Vec<Arc<CacheChange>> {
        match self {
            Self::Complete(members) => members,
            Self::NoOpenSet | Self::Incomplete => Vec::new(),
        }
    }
}

#[derive(Debug)]
#[allow(clippy::type_complexity)]
pub struct ReaderHistoryCache {
    owner_id: EntityId,
    changes: Vec<Arc<CacheChange>>,
    // Builtin endpoints do not have associated DDS entity at the moment, optional for now.
    // Use dyn trait object to erase the type parameter.
    datareader_cache: Option<Weak<Mutex<dyn dcps_history_cache + Send + Sync>>>,
    pool: ArcChangePool,
    // Open coherent sets per remote writer, held back until each set completes.
    coherent_pending: HashMap<Guid, PendingCoherentSet>,
    // Samples buffered for this reader before they reach its history.
    presentation_buffer_limit: usize,
}

impl HistoryCache for ReaderHistoryCache {
    fn remove_change(&mut self, a_change: Arc<CacheChange>) -> RtpsResult<()> {
        // Locate by identity, then remove(pos) so ownership of the Arc comes back
        // to us (retain would drop silently and lose the pool-return chance).
        let removed = self
            .changes
            .iter()
            .position(|c| {
                c.writer_guid() == a_change.writer_guid()
                    && c.sequence_number() == a_change.sequence_number()
            })
            .map(|pos| self.changes.remove(pos));
        // Release caller's Arc first so the vec's Arc can try_unwrap on its own.
        self.pool.try_release(a_change);
        if let Some(change) = removed {
            self.pool.try_release(change);
        }
        Ok(())
    }

    fn is_builtin(&self) -> bool {
        self.owner_id.entity_kind().is_built_in()
    }

    fn get_changes(&self) -> Vec<Arc<CacheChange>> {
        self.changes.clone()
    }

    fn get_change_from_instance_handle(
        &self,
        instance_handle: InstanceHandle,
    ) -> Vec<Arc<CacheChange>> {
        self.changes
            .iter()
            .filter(|change| change.instance_handle() == instance_handle)
            .cloned()
            .collect()
    }

    fn get_seq_num_min(&self) -> Option<SequenceNumber> {
        let min_change = self.changes.iter().min_by_key(|change| change.sequence_number());
        min_change.map(|change| change.sequence_number())
    }

    fn get_seq_num_max(&self) -> Option<SequenceNumber> {
        let max_change = self.changes.iter().max_by_key(|change| change.sequence_number());
        max_change.map(|change| change.sequence_number())
    }
}

#[allow(dead_code)]
#[allow(clippy::type_complexity)]
impl ReaderHistoryCache {
    pub(crate) fn new(
        owner_id: EntityId,
        datareader_cache: Option<Arc<Mutex<dyn dcps_history_cache + Send + Sync>>>,
    ) -> Self {
        Self {
            owner_id,
            changes: Vec::new(),
            datareader_cache: datareader_cache.map(|arc| Arc::downgrade(&arc)),
            // Pool starts empty; fills up as evictions return changes through try_release.
            // Steady-state size converges to history depth.
            pool: ArcChangePool::with_capacity(0),
            coherent_pending: HashMap::new(),
            presentation_buffer_limit: usize::MAX,
        }
    }

    pub(crate) fn acquire_change(&mut self) -> Arc<CacheChange> {
        self.pool.acquire()
    }

    // Pending coherent set changes buffered for one remote writer's open set.
    #[cfg(test)]
    pub(crate) fn coherent_pending_change_count_for_writer(&self, writer_guid: Guid) -> usize {
        self.coherent_pending.get(&writer_guid).map_or(0, |set| set.changes.len())
    }

    pub(crate) fn get_change(
        &self,
        seq_num: SequenceNumber,
        writer_guid: Guid,
    ) -> Option<Arc<CacheChange>> {
        let change = self.changes.iter().find(|change| {
            change.sequence_number() == seq_num && change.writer_guid() == writer_guid
        });
        change.cloned()
    }

    pub(crate) fn set_datareader_cache(
        &mut self,
        datareader_cache: Weak<Mutex<dyn dcps_history_cache + Send + Sync>>,
    ) {
        self.datareader_cache = Some(datareader_cache);
        // Size the pool to the history's steady-state working set so released
        // changes are retained; with cap 0 the pool drops everything.
        if let Some(cache) = self.datareader_cache.as_ref().and_then(|w| w.upgrade()) {
            if let Ok(guard) = cache.lock() {
                let max_samples = guard.get_max_samples();

                self.pool.set_cap((max_samples.max(0) as usize).min(MAX_POOL_CAP));
            }
        }
    }

    pub(crate) fn set_buffer_limit(&mut self, buffer_limit: usize) {
        self.presentation_buffer_limit = buffer_limit;
    }

    // Twice the RESOURCE_LIMITS max_samples, with LENGTH_UNLIMITED read as i32::MAX the way the
    // history reads it. Any other negative value counts as zero.
    pub(crate) fn buffer_limit_of(resource_limits_max_samples: i32) -> usize {
        let max_samples = if resource_limits_max_samples == LENGTH_UNLIMITED {
            i32::MAX
        } else {
            resource_limits_max_samples
        };

        (max_samples.max(0) as usize).saturating_mul(2)
    }

    /// Add CacheChange to ReaderHistoryCache.
    /// Mutates the change via DataReaderHistoryCache (instance handle, reception timestamp),
    /// then wraps in Arc once and shares between RTPS and DCPS histories. Zero deep copies.
    /// Returns every change made available by this call (the stored change and/or coherent
    /// members committed by a set close); a held or buffered sample yields no changes.
    pub(crate) fn add_change(
        &mut self,
        a_change: Arc<CacheChange>,
        apply_filter: bool,
    ) -> RtpsResult<Vec<Arc<CacheChange>>> {
        let changes = self.prepare_changes_to_commit(a_change, apply_filter);

        self.commit_changes_to_datareader_cache(changes)
    }

    // Decides what one arrival lets through right now: the sample itself, the members of a
    // coherent set it closes, or nothing while its set is still open. Stores nothing.
    pub(crate) fn prepare_changes_to_commit(
        &mut self,
        a_change: Arc<CacheChange>,
        apply_filter: bool,
    ) -> Vec<(Arc<CacheChange>, bool)> {
        let coherent_set = a_change.presentation_info().coherent_set;
        let writer_guid = a_change.writer_guid();

        // TOPIC: a payload-less Data carrying no coherent set id closes this writer's open set and
        // is never stored, regardless of this reader's presentation QoS.
        if a_change.is_coherent_end_marker() {
            return self
                .close_and_take_coherent_set(writer_guid, a_change.sequence_number())
                .into_complete_members()
                .into_iter()
                .map(|member| (member, false))
                .collect();
        }

        // GROUP: an End Coherent Set marker belongs to the group cursor, not to this cache. Drop it
        // rather than store a payload-less sample.
        if a_change.is_end_coherent_set() {
            debug!(
                "End Coherent Set marker at sequence number {} from writer {} reached the reader \
                 history cache, which does not handle group coherent sets",
                a_change.sequence_number().to_i64(),
                writer_guid
            );

            return Vec::new();
        }

        // A coherent reader holds set members back until their set closes; any other
        // arrival from a writer with an open set ends that set implicitly.
        if self.is_coherent_access() {
            match coherent_set {
                Some(set_id) => {
                    // A member of a different set closes the previous set first.
                    let members = if self
                        .coherent_pending
                        .get(&writer_guid)
                        .is_some_and(|pending| pending.set_start_sn != set_id)
                    {
                        // This member sits one past the previous set's (possibly lost) end marker.
                        self.close_and_take_coherent_set(
                            writer_guid,
                            a_change.sequence_number().previous(),
                        )
                        .into_complete_members()
                    } else {
                        Vec::new()
                    };

                    // Hold this member back until its own set closes.
                    self.buffer_coherent_member(writer_guid, set_id, a_change);

                    return members.into_iter().map(|c| (c, false)).collect();
                }
                None => {
                    // A non-coherent sample closes this writer's open set (if any). The set and
                    // this sample are stored or dropped separately.
                    let members = if self.coherent_pending.contains_key(&writer_guid) {
                        // This sample sits one past the open set's (possibly lost) end marker.
                        self.close_and_take_coherent_set(
                            writer_guid,
                            a_change.sequence_number().previous(),
                        )
                        .into_complete_members()
                    } else {
                        Vec::new()
                    };

                    let mut batch: Vec<(Arc<CacheChange>, bool)> =
                        members.into_iter().map(|c| (c, false)).collect();
                    batch.push((a_change, apply_filter));
                    return batch;
                }
            }
        }

        vec![(a_change, apply_filter)]
    }

    // Insert a batch of changes into the DCPS and RTPS histories under a single DataReader
    // cache lock, so a concurrent take() never observes a partially-committed coherent set.
    // Each entry carries its own apply_filter; returns the changes actually stored.
    pub(crate) fn commit_changes_to_datareader_cache(
        &mut self,
        changes: Vec<(Arc<CacheChange>, bool)>,
    ) -> RtpsResult<Vec<Arc<CacheChange>>> {
        let mut available = Vec::new();
        if changes.is_empty() {
            return Ok(available);
        }

        if let Some(datareader_cache_weak) = &self.datareader_cache {
            if let Some(datareader_cache_arc) = datareader_cache_weak.upgrade() {
                let mut datareader_cache = datareader_cache_arc.lock().map_err(|_| {
                    RtpsError::new(
                        RtpsErrorCode::LockError,
                        "Failed to acquire DataReader cache lock",
                    )
                })?;

                let is_coherent_access = datareader_cache.is_coherent_access();
                let mut remaining = VecDeque::from(changes);

                while !remaining.is_empty() {
                    // Count set's length if this change belongs to a coherent set under coherent
                    // access. Otherwise the length is 1.
                    let coherent_set_len = if is_coherent_access {
                        1 + remaining
                            .iter()
                            .zip(remaining.iter().skip(1))
                            .take_while(|((previous, _), (next, _))| {
                                Self::is_same_coherent_set(previous, next)
                            })
                            .count()
                    } else {
                        1
                    };

                    // A coherent set that cannot be stored in full is dropped whole, never
                    // partially: a member lost to History/ResourceLimits leaves the set incomplete.
                    if coherent_set_len > 1 {
                        let mut len_per_instance: HashMap<InstanceHandle, usize> = HashMap::new();
                        for (change, _) in remaining.iter().take(coherent_set_len) {
                            *len_per_instance.entry(change.instance_handle()).or_insert(0) += 1;
                        }
                        let fits = datareader_cache
                            .ensure_capacity_dry(&len_per_instance)
                            .map_err(|e| RtpsError::new(RtpsErrorCode::DdsError, e.to_string()))?;
                        if !fits {
                            remaining.drain(..coherent_set_len);
                            continue;
                        }
                    }

                    for (mut change, apply_filter) in remaining.drain(..coherent_set_len) {
                        // Mutate the change before sharing it with the DCPS history. It is unique
                        // here. If it ever is not, this makes a copy that shares the payload.
                        let change_mut = Arc::make_mut(&mut change);

                        datareader_cache
                            .add_info_to_cache_change(change_mut)
                            .map_err(|e| RtpsError::new(RtpsErrorCode::DdsError, e.to_string()))?;

                        // Wrap in Arc once — no deep copy
                        let shared = change;

                        // Insert into DataReaderHistoryCache (Arc::clone only)
                        let (removed, filtered) = datareader_cache
                            .add_change_with_cleanup(Arc::clone(&shared), apply_filter)
                            .map_err(|e| RtpsError::new(RtpsErrorCode::DdsError, e.to_string()))?;

                        // Held by TIME_BASED_FILTER: not stored in either history, no
                        // notification.
                        if filtered {
                            continue;
                        }

                        // Insert into RTPS ReaderHistoryCache (Arc::clone only)
                        self.changes.push(Arc::clone(&shared));

                        if let Some(removed_change) = removed {
                            self.remove_change(removed_change)?;
                        }

                        available.push(shared);
                    }
                }

                return Ok(available);
            }
        }

        // No DataReader cache connected (builtin endpoint without DDS entity or expired weak ref)
        if self.is_builtin() {
            for (change, _apply_filter) in changes {
                // Built-in endpoint: Resource limits & History QoS not applied,
                // therefore arbitrarily limit size.
                if self.changes.len() >= BUILTIN_ENDPOINT_HISTORYCACHE_CAPACITY {
                    let removed = self.changes.remove(0);
                    self.pool.try_release(removed);
                }

                let shared = change;
                self.changes.push(Arc::clone(&shared));
                available.push(shared);
            }

            Ok(available)
        } else {
            // Non-builtin endpoint must have DataReader cache
            Err(RtpsError::new(
                RtpsErrorCode::DataReaderCacheNotSet,
                "DataReader cache is not set for ReaderHistoryCache",
            ))
        }
    }

    fn is_same_coherent_set(previous: &CacheChange, next: &CacheChange) -> bool {
        let previous_info = previous.presentation_info();
        let next_info = next.presentation_info();

        match (previous_info.group_coherent_set, next_info.group_coherent_set) {
            (Some(previous_set), Some(next_set)) => previous_set == next_set,
            (None, None) => {
                previous_info.coherent_set.is_some()
                    && previous_info.coherent_set == next_info.coherent_set
                    && previous.writer_guid() == next.writer_guid()
            }
            _ => false,
        }
    }

    // Buffer a coherent member until its set closes. Past the reader's buffer limit the arriving
    // portion keeps its entry with no members, so closing it reports Incomplete.
    fn buffer_coherent_member(
        &mut self,
        writer_guid: Guid,
        set_id: SequenceNumber,
        change: Arc<CacheChange>,
    ) {
        let cap = self.presentation_buffer_limit;
        let coherent_pending_change_count = self.coherent_pending_change_count();

        let pending = self
            .coherent_pending
            .entry(writer_guid)
            .or_insert_with(|| PendingCoherentSet { set_start_sn: set_id, changes: Vec::new() });
        pending.changes.push(change);

        if coherent_pending_change_count >= cap {
            debug!(
                "Discarding coherent set {} from writer {}: the reader already buffers its \
                 buffer limit {}",
                set_id.to_i64(),
                writer_guid,
                cap
            );
            pending.changes.clear();
        }
    }

    // Pending coherent set changes buffered for every remote writer with an open set.
    fn coherent_pending_change_count(&self) -> usize {
        self.coherent_pending.values().map(|pending| pending.changes.len()).sum()
    }

    // Close a writer's open coherent set and return its members ready for commit (coherent
    // id cleared), or an empty Vec when the set is incomplete or none is open. The caller
    // stores the returned members under one lock so the whole set is committed atomically.
    pub(crate) fn close_and_take_coherent_set(
        &mut self,
        writer_guid: Guid,
        end_sn: SequenceNumber,
    ) -> CoherentSetCloseResult {
        // Removing closes the set; its members will not be buffered again.
        let Some(pending) = self.coherent_pending.remove(&writer_guid) else {
            return CoherentSetCloseResult::NoOpenSet;
        };

        // A complete set holds exactly one member per seq in [set_start_sn, end_sn), in order.
        // Any missing or misplaced seq (front, middle, or tail loss) makes it incomplete.
        let start = pending.set_start_sn.to_i64();
        for (idx, sn) in (start..end_sn.to_i64()).enumerate() {
            if pending.changes.get(idx).map(|m| m.sequence_number().to_i64()) != Some(sn) {
                debug!("Discarding incomplete coherent set {} from writer {} since sequence number {} is missing", start, writer_guid, sn);
                return CoherentSetCloseResult::Incomplete;
            }
        }

        CoherentSetCloseResult::Complete(pending.changes)
    }

    // True when the attached DCPS reader requests coherent access (INSTANCE or TOPIC scope).
    pub(crate) fn is_coherent_access(&self) -> bool {
        let Some(cache) = self.datareader_cache.as_ref().and_then(|weak| weak.upgrade()) else {
            return false;
        };
        cache.lock().map(|guard| guard.is_coherent_access()).unwrap_or(false)
    }

    // Drop the writer's open coherent set (connectivity change: incomplete sets are discarded).
    pub(crate) fn discard_coherent_pending(&mut self, writer_guid: Guid) {
        self.coherent_pending.remove(&writer_guid);
    }

    // Remove changes by the given change IDs.
    pub(crate) fn remove_change_by_id_set(
        &mut self,
        change_id_set: HashSet<ReaderChangeId>,
    ) -> RtpsResult<()> {
        let mut i = 0;
        while i < self.changes.len() {
            let id = (self.changes[i].writer_guid(), self.changes[i].sequence_number());
            if change_id_set.contains(&id) {
                let removed = self.changes.remove(i);
                self.pool.try_release(removed);
            } else {
                i += 1;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rtps::common::{entity_kind::EntityKind, types::ChangeKind};
    use crate::rtps::entities::history::cache_change::PresentationInfo;

    fn writer_guid() -> Guid {
        Guid::new([1; 12], EntityId::new([0, 0, 2], EntityKind::USER_DEFINED_WRITER_WITH_KEY))
    }

    // A coherent member with the given seq; non-empty payload so it is not read as an end marker.
    fn coherent_member(seq: i64) -> Arc<CacheChange> {
        Arc::new(CacheChange::new(
            ChangeKind::Alive,
            writer_guid(),
            InstanceHandle::default(),
            SequenceNumber::from_i64(seq),
            vec![0u8; 4],
            None,
        ))
    }

    fn reader_cache() -> ReaderHistoryCache {
        let owner = EntityId::new([0, 0, 1], EntityKind::USER_DEFINED_WRITER_WITH_KEY);
        ReaderHistoryCache::new(owner, None)
    }

    // A dispose of a member of the group coherent set named by `group_coherent_set`. It carries
    // the key as its payload.
    fn disposed_coherent_member(seq: i64, group_coherent_set: i64) -> Arc<CacheChange> {
        let mut change = CacheChange::new(
            ChangeKind::NotAliveDisposed,
            writer_guid(),
            InstanceHandle::default(),
            SequenceNumber::from_i64(seq),
            vec![0u8; 4],
            None,
        );
        change.set_presentation_info(PresentationInfo {
            group_coherent_set: Some(SequenceNumber::from_i64(group_coherent_set)),
            ..PresentationInfo::default()
        });

        Arc::new(change)
    }

    // An End Coherent Set marker at the given seq, closing the group coherent set named by
    // `group_coherent_set`. `coherent_set` is the writer's own first seq in the set, absent when
    // the writer wrote nothing in it.
    fn end_coherent_set(
        seq: i64,
        group_coherent_set: i64,
        coherent_set: Option<i64>,
    ) -> Arc<CacheChange> {
        let mut change = CacheChange::new(
            ChangeKind::Alive,
            writer_guid(),
            InstanceHandle::default(),
            SequenceNumber::from_i64(seq),
            Vec::new(),
            None,
        );
        change.set_presentation_info(PresentationInfo {
            coherent_set: coherent_set.map(SequenceNumber::from_i64),
            group_coherent_set: Some(SequenceNumber::from_i64(group_coherent_set)),
            ..PresentationInfo::default()
        });

        Arc::new(change)
    }

    // An End Coherent Set from a writer that wrote in the set carries PID_COHERENT_SET, one from a
    // writer that wrote nothing does not. Both carry PID_GROUP_COHERENT_SET and no payload.
    #[test]
    fn recognizes_an_end_coherent_set_by_its_empty_payload() {
        assert!(end_coherent_set(13, 10, Some(10)).is_end_coherent_set());
        assert!(end_coherent_set(1, 10, None).is_end_coherent_set());
        // A set member carries a payload.
        assert!(!coherent_member(10).is_end_coherent_set());
        // A dispose of a set member carries the key as its payload.
        assert!(!disposed_coherent_member(11, 10).is_end_coherent_set());
    }

    // The group cursor owns the markers, so a reader cache that knows nothing of group coherent
    // sets stores none of them.
    #[test]
    fn prepare_drops_an_end_coherent_set_marker() {
        let mut cache = reader_cache();

        let prepared = cache.prepare_changes_to_commit(end_coherent_set(13, 10, Some(10)), true);

        assert!(prepared.is_empty());
        assert!(cache.changes.is_empty());
    }

    // A reader that never buffers a set still receives the markers of a GROUP Publisher.
    #[test]
    fn closing_a_set_a_reader_never_buffered_reports_no_open_set() {
        let mut cache = reader_cache();

        let closed = cache.close_and_take_coherent_set(writer_guid(), SequenceNumber::from_i64(13));

        assert!(matches!(closed, CoherentSetCloseResult::NoOpenSet), "got {closed:?}");
    }

    // The judgement and the storing are separate steps, so a caller may hold the change back
    // between them.
    #[test]
    fn prepare_hands_back_a_plain_sample_without_storing_it() {
        let mut cache = reader_cache();

        let prepared = cache.prepare_changes_to_commit(coherent_member(1), true);

        assert_eq!(prepared.len(), 1);
        assert!(prepared[0].1);
        assert!(cache.changes.is_empty());
    }

    // An oversized portion loses its members where they are buffered, and closing it reports
    // the portion incomplete so the group cursor hears about it.
    #[test]
    fn closing_an_oversized_portion_reports_it_incomplete() {
        let mut cache = reader_cache();
        let guid = writer_guid();
        let set_id = SequenceNumber::from_i64(10);
        cache.presentation_buffer_limit = 2;

        for seq in [10, 11, 12] {
            cache.buffer_coherent_member(guid, set_id, coherent_member(seq));
        }

        let closed = cache.close_and_take_coherent_set(guid, SequenceNumber::from_i64(13));

        assert!(matches!(closed, CoherentSetCloseResult::Incomplete), "got {closed:?}");
    }

    #[test]
    fn implicit_close_discards_set_with_lost_tail() {
        let mut cache = reader_cache();
        let guid = writer_guid();
        let set_id = SequenceNumber::from_i64(10);

        // Set A members 10, 11 buffered; member 12 and end marker 13 are lost.
        cache.buffer_coherent_member(guid, set_id, coherent_member(10));
        cache.buffer_coherent_member(guid, set_id, coherent_member(11));

        // Set B's first member at seq 14 implicitly closes A: end_sn = 14 - 1 = 13.
        let closed =
            cache.close_and_take_coherent_set(guid, SequenceNumber::from_i64(14).previous());

        assert!(
            matches!(closed, CoherentSetCloseResult::Incomplete),
            "set with a lost tail must be discarded on implicit close, got {closed:?}"
        );
    }

    #[test]
    fn implicit_close_commits_complete_set_when_only_marker_lost() {
        let mut cache = reader_cache();
        let guid = writer_guid();
        let set_id = SequenceNumber::from_i64(10);

        // Set A members 10, 11, 12 all present; only end marker 13 is lost.
        for seq in [10, 11, 12] {
            cache.buffer_coherent_member(guid, set_id, coherent_member(seq));
        }

        // Set B's first member at seq 14 implicitly closes A: end_sn = 13, last(12).next() == 13.
        let committed = cache
            .close_and_take_coherent_set(guid, SequenceNumber::from_i64(14).previous())
            .into_complete_members();

        let seqs: Vec<i64> = committed.iter().map(|c| c.sequence_number().to_i64()).collect();
        assert_eq!(
            seqs,
            vec![10, 11, 12],
            "complete set must commit even if only the marker was lost"
        );
    }
}
