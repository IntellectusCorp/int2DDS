//! Public wrapper around `WriterProxy`, compiled only with the `bench-internals` feature.
//! Each `receive_*` method makes the `WriterProxy` calls of the handler of that submessage.

use super::*;
use crate::{common::instance_handle::InstanceHandle, rtps::common::types::ChangeKind};

/// Payload length of each change that `WriterProxyBench::receive_data` buffers.
const PAYLOAD_LEN: usize = 64;

/// A `WriterProxy` whose `expected_sn` starts at 1, without a status callback.
pub struct WriterProxyBench {
    writer_proxy: WriterProxy,
    /// Changes the `WriterProxy` released for delivery. They are kept until `self` is dropped.
    delivered_changes: Vec<Arc<CacheChange>>,
}

impl WriterProxyBench {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        let publication_data = PublicationBuiltinTopicData::default();
        let writer_guid = publication_data.endpoint_guid();
        let mut writer_proxy = WriterProxy::new(
            writer_guid,
            writer_guid.entity_id(),
            Vec::new(),
            Vec::new(),
            0,
            publication_data,
            Arc::new(Mutex::new(None)),
        );
        writer_proxy.set_expected_sn(SequenceNumber::from_i64(1));

        Self { writer_proxy, delivered_changes: Vec::new() }
    }

    /// Processes DATA `seq_num` and returns the number of samples that can now be delivered.
    pub fn receive_data(&mut self, seq_num: i64) -> usize {
        let seq_num = SequenceNumber::from_i64(seq_num);
        if !self.writer_proxy.mark_change_received(seq_num, None) {
            return 0;
        }

        let expected_sn = self.writer_proxy.expected_sn();

        // DATA at `expected_sn` is delivered with the buffered changes that follow it.
        if seq_num == expected_sn {
            self.writer_proxy.increment_expected_sn();
            let flushed_changes = self.writer_proxy.flush_buffered_changes();

            return self.keep_delivered_changes(flushed_changes).saturating_add(1);
        }

        // DATA above `expected_sn` is buffered with a payload of `PAYLOAD_LEN` bytes.
        if seq_num > expected_sn {
            self.writer_proxy.add_buffered_change(Arc::new(CacheChange::new(
                ChangeKind::Alive,
                self.writer_proxy.remote_writer_guid(),
                InstanceHandle::NIL,
                seq_num,
                vec![0; PAYLOAD_LEN],
                None,
            )));
        }

        0
    }

    /// Processes one DATA_FRAG and returns whether all fragments of `seq_num` are received.
    pub fn receive_fragment(&mut self, seq_num: i64, fragment: u32, total_fragments: u32) -> bool {
        let seq_num = SequenceNumber::from_i64(seq_num);
        self.writer_proxy.mark_frag_received(seq_num, total_fragments, [fragment]);

        self.writer_proxy.all_fragments_received(seq_num)
    }

    /// Processes a HEARTBEAT and returns the ACKNACK base and the sequence numbers to request.
    pub fn receive_heartbeat(
        &mut self,
        first_sn: i64,
        last_sn: i64,
    ) -> (SequenceNumber, Vec<SequenceNumber>) {
        let first_sn = SequenceNumber::from_i64(first_sn);
        let last_sn = SequenceNumber::from_i64(last_sn);
        let requested = self.writer_proxy.process_heartbeat(first_sn, last_sn);

        let flushed_changes = self.writer_proxy.flush_buffered_changes();
        self.keep_delivered_changes(flushed_changes);
        self.writer_proxy.has_fragmented_changes(first_sn, last_sn);

        requested
    }

    /// Processes a GAP for `gap_start..bitmap_base` and the numbers in `listed`. Returns the
    /// number of buffered samples that can now be delivered.
    pub fn receive_gap(&mut self, gap_start: i64, bitmap_base: i64, listed: &[i64]) -> usize {
        let gap_list = SequenceNumberSet::from_vec(
            SequenceNumber::from_i64(bitmap_base),
            listed.iter().map(|seq_num| SequenceNumber::from_i64(*seq_num)).collect(),
        );

        let flushed_changes =
            self.writer_proxy.process_gap(SequenceNumber::from_i64(gap_start), &gap_list);

        self.keep_delivered_changes(flushed_changes)
    }

    /// Makes the `WriterProxy` calls of the NACK_FRAG timer for the changes up to `last_sn`.
    /// Returns the number of sequence numbers that the ACKNACK requests.
    pub fn fire_nackfrag_timer(&mut self, last_sn: i64, retry_delay: std::time::Duration) -> usize {
        let last_sn = SequenceNumber::from_i64(last_sn);
        let now = Instant::now();

        for seq_num in self.writer_proxy.take_nackfrag_due(last_sn, now, retry_delay) {
            self.writer_proxy.get_ascending_missing_fn_list(seq_num);
        }

        let whole_missing = self.writer_proxy.take_whole_missing_due(last_sn, now, retry_delay);
        if !whole_missing.is_empty() {
            self.writer_proxy.calculate_bitmap_base();
        }

        let is_outstanding = self
            .writer_proxy
            .first_incomplete_fragmented_sn(SequenceNumber::ZERO, last_sn)
            .is_some()
            || self.writer_proxy.has_whole_missing(last_sn);
        std::hint::black_box(is_outstanding);

        whole_missing.len()
    }

    /// Number of ranges in `changes_from_writer`.
    pub fn stored_entry_count(&self) -> usize {
        self.writer_proxy.changes_from_writer.iter().count()
    }

    /// Appends `flushed_changes` to `delivered_changes` and returns how many there were.
    fn keep_delivered_changes(&mut self, flushed_changes: Vec<Arc<CacheChange>>) -> usize {
        let flushed_count = flushed_changes.len();
        self.delivered_changes.extend(flushed_changes);

        flushed_count
    }
}
