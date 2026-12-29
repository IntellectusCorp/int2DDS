use crate::rtps::common::rtps_error_code::{RtpsError, RtpsErrorCode};
use crate::{
    common::instance_handle::InstanceHandle,
    rtps::{
        builtin::builtin_endpoints::BUILTIN_ENDPOINT_HISTORYCACHE_CAPACITY,
        common::{entity_id::EntityId, rtps_error_code::RtpsResult, sequence::SequenceNumber},
        entities::history::{cache_change::CacheChange, history_cache::HistoryCache},
        entities::participant::Participant,
        entities::writer::reader_proxy::ReaderProxy,
        entities::writer::Writer,
    },
};
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{Arc, Mutex, Weak};

/// What a writer's cache does to its matched readers when a change leaves it.
#[derive(Debug)]
pub(crate) enum RemovalHook {
    /// Nothing tracks removed changes: best-effort writers and built-in writers.
    None,
    /// A reliable user writer's reader proxies; a removed change is dropped from their pending
    /// repair requests. The cache caller already holds the cache lock, and taking the proxies
    /// after it is the order the write path already uses (`add_change` → `send_unsent_changes`).
    ReaderProxies(Weak<Mutex<Vec<ReaderProxy>>>),
}

#[derive(Debug)]
pub struct WriterHistoryCache {
    participant: Weak<Participant>,
    owner_id: EntityId,
    changes: BTreeMap<SequenceNumber, Arc<CacheChange>>,
    highest_sn: SequenceNumber, // Highest sequence number ever added to this cache
    removal_hook: RemovalHook,
}

impl HistoryCache for WriterHistoryCache {
    fn remove_change(&mut self, a_change: Arc<CacheChange>) -> RtpsResult<()> {
        let sn = a_change.sequence_number();
        self.changes.remove(&sn);

        if let RemovalHook::ReaderProxies(proxies) = &self.removal_hook {
            if let Some(proxies) = proxies.upgrade() {
                let mut proxies = proxies.lock().map_err(|e| {
                    RtpsError::new(
                        RtpsErrorCode::LockError,
                        format!("Failed to acquire reader_proxies lock: {}", e),
                    )
                })?;
                for proxy in proxies.iter_mut() {
                    proxy.remove_cached_sn_on_cache_change_removal(sn);
                }
            }
        }

        Ok(())
    }

    fn is_builtin(&self) -> bool {
        self.owner_id.entity_kind().is_built_in()
    }

    fn get_changes(&self) -> Vec<Arc<CacheChange>> {
        self.changes.values().cloned().collect()
    }

    fn get_change_from_instance_handle(
        &self,
        instance_handle: InstanceHandle,
    ) -> Vec<Arc<CacheChange>> {
        self.changes
            .values()
            .filter(|change| change.instance_handle() == instance_handle)
            .cloned()
            .collect()
    }

    fn get_seq_num_min(&self) -> Option<SequenceNumber> {
        self.changes.keys().next().copied()
    }

    fn get_seq_num_max(&self) -> Option<SequenceNumber> {
        self.changes.keys().next_back().copied()
    }
}

impl WriterHistoryCache {
    pub(crate) fn new(
        participant: Weak<Participant>,
        owner_id: EntityId,
        removal_hook: RemovalHook,
    ) -> Self {
        Self {
            participant,
            owner_id,
            changes: BTreeMap::new(),
            highest_sn: SequenceNumber::new(0, 0),
            removal_hook,
        }
    }

    pub(crate) fn get_change(&self, seq_num: SequenceNumber) -> Option<Arc<CacheChange>> {
        self.changes.get(&seq_num).cloned()
    }

    pub(crate) fn add_change(
        &mut self,
        a_change: Arc<CacheChange>,
        writer: &(dyn Writer + Send + Sync),
    ) -> RtpsResult<()> {
        if self.is_builtin() {
            return Err(RtpsError::new(
                RtpsErrorCode::InvalidEntityKind,
                "add_change must not be called on a built-in writer history",
            ));
        }

        let sn = a_change.sequence_number();
        self.changes.insert(sn, a_change.clone());

        if sn > self.highest_sn {
            self.highest_sn = sn;
        }

        if let Some(participant) = self.participant.upgrade() {
            let (_, _, user_logic_arc) = participant.get_logics();
            if let Some(user_logic) = user_logic_arc.as_ref() {
                user_logic.send_unsent_changes(writer, self)?
            }
        }

        Ok(())
    }

    /// The caller must not hold `reader_proxies`: the pump below locks it, and
    /// `std::sync::Mutex` is not reentrant.
    pub(crate) fn add_change_builtin(
        &mut self,
        a_change: Arc<CacheChange>,
        writer: &(dyn Writer + Send + Sync),
    ) -> RtpsResult<()> {
        if !self.is_builtin() {
            return Err(RtpsError::new(
                RtpsErrorCode::InvalidEntityKind,
                "add_change_builtin must not be called on a non-built-in writer history",
            ));
        }

        let sn = a_change.sequence_number();

        // Built-in endpoint not connected to DDS entity, Resource limits & History QoS not applied
        // Therefore arbitrarily limit size
        if self.changes.len() >= BUILTIN_ENDPOINT_HISTORYCACHE_CAPACITY {
            self.changes.pop_first();
        }

        self.changes.insert(sn, a_change.clone());

        if sn > self.highest_sn {
            self.highest_sn = sn;
        }

        // Same pump as `add_change`; without it a builtin writer only transmits where a caller
        // remembered to send explicitly.
        if let Some(participant) = self.participant.upgrade() {
            if let Some(user_logic_arc) = participant.user_logic_if_set() {
                if let Some(user_logic) = user_logic_arc.as_ref() {
                    user_logic.send_unsent_changes(writer, self)?
                }
            }
        }

        Ok(())
    }

    /// Builtin writers are built before the owning `Arc<Participant>` exists, so their cache
    /// starts with a `Weak` that never upgrades. Wiring it afterwards is what lets the pump run.
    pub(crate) fn set_participant(&mut self, participant: Weak<Participant>) {
        self.participant = participant;
    }

    pub(crate) fn highest_sn(&self) -> SequenceNumber {
        self.highest_sn
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.changes.len()
    }

    /// Returns the next change with a sequence number strictly greater than `sn`.
    /// Uses BTreeMap range query for O(log N) lookup.
    pub(crate) fn next_change_after(&self, sn: SequenceNumber) -> Option<Arc<CacheChange>> {
        self.changes
            .range((Bound::Excluded(sn), Bound::Unbounded))
            .next()
            .map(|(_, change)| change.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        common::builtin::topic::publication_builtin_topic_data::PublicationBuiltinTopicData,
        infrastructure::qos_policy::ReliabilityQosPolicyKind,
        rtps::{
            common::{
                entity_kind::EntityKind,
                guid::Guid,
                time::RtpsDuration,
                types::{ChangeKind, TopicKind},
            },
            entities::entity::Entity,
            entities::writer::{StatefulWriter, StatelessWriter},
            task::sending_handler::SendingHandler,
        },
    };

    fn idle_participant() -> (Arc<Participant>, Arc<SendingHandler>) {
        let participant = Arc::new(Participant::new(0, 0, Vec::new(), Vec::new(), Vec::new()));
        let handler = SendingHandler::install_idle_for_test(&participant);
        (participant, handler)
    }

    fn user_writer_id() -> EntityId {
        EntityId::new([0x10, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY)
    }

    fn change(writer_guid: Guid, sn: i64) -> Arc<CacheChange> {
        Arc::new(CacheChange::new(
            ChangeKind::Alive,
            writer_guid,
            InstanceHandle::NIL,
            SequenceNumber::from_i64(sn),
            vec![1],
            None,
        ))
    }

    #[test]
    fn stateless_cache_removal_enqueues_nothing() {
        let (participant, handler) = idle_participant();
        let id = user_writer_id();
        let guid = Guid::new(participant.guid().prefix(), id);
        let writer = StatelessWriter::new(
            guid,
            Vec::new(),
            Vec::new(),
            ReliabilityQosPolicyKind::BestEffort,
            TopicKind::NoKey,
            id,
            true,
            RtpsDuration::new(2, 0),
            -1,
            None,
            PublicationBuiltinTopicData::default(),
            Arc::downgrade(&participant),
        );

        writer.writer_cache().lock().unwrap().remove_change(change(guid, 1)).unwrap();

        let queued = handler.queued_len();
        SendingHandler::remove_map_guard(&participant.guid());
        assert_eq!(queued, 0, "removing a best-effort change woke the sending thread");
    }

    #[test]
    fn stateful_cache_removal_enqueues_nothing() {
        let (participant, handler) = idle_participant();
        let id = user_writer_id();
        let guid = Guid::new(participant.guid().prefix(), id);
        let writer = StatefulWriter::new(
            guid,
            Vec::new(),
            Vec::new(),
            ReliabilityQosPolicyKind::Reliable,
            TopicKind::NoKey,
            id,
            -1,
            None,
            PublicationBuiltinTopicData::default(),
            Arc::downgrade(&participant),
        );

        writer.writer_cache().lock().unwrap().remove_change(change(guid, 1)).unwrap();

        let queued = handler.queued_len();
        SendingHandler::remove_map_guard(&participant.guid());
        assert_eq!(queued, 0, "removing a reliable change woke the sending thread");
    }
}
