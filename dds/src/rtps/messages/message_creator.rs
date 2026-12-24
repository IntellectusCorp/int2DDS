//! RTPS message creation utilities.
//!
//! This module provides functions for creating RTPS messages from submessages,
//! including headers, submessage composition, and serialization for transmission
//! over the network.

use std::io::IoSlice;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use log::{debug, info};
use smallvec::SmallVec;
use speedy::{Endianness, Writable};

use crate::rtps::{
    builtin::data::content_filtered_topic::ContentFilterInfo,
    common::{
        entity_id::EntityId,
        guid::{Guid, GuidPrefix},
        parameters::{Parameter, ParameterId, ParameterList, StatusInfo},
        rtps_error_code::RtpsResult,
        sequence::SequenceNumber,
        types::{ChangeKind, SubmessagePayload},
    },
    entities::{entity::Entity, history::cache_change::CacheChange, participant::Participant},
    messages::{
        header::Header,
        rtps_messages::RtpsMessage,
        spdp_message::SpdpMessage,
        submessage::Submessage,
        submessage_body::SubmessageBody,
        submessage_creator::SubmessageCreator,
        submessage_header::SubmessageHeader,
        submessage_header_flag::{SubmessageFlagType, SubmessageHeaderFlag},
        submessage_id::SubmessageId,
        submessages::{data::Data, data_frag::DataFrag, gap, heartbeat},
    },
};
use crate::serialize::pl_cdr::InlineQosParameters;

/// The slices of a DATA_FRAG built by `create_data_frag_msg_parts`, in wire order. The tail is
/// left out when empty (no padding and no HEARTBEAT).
pub(crate) fn data_frag_io_slices<'a>(
    buffer: &'a [u8],
    payload_offset: usize,
    payload: &'a [u8],
) -> SmallVec<[IoSlice<'a>; 3]> {
    let (head, tail) = buffer.split_at(payload_offset);
    let mut slices = SmallVec::new();
    slices.push(IoSlice::new(head));
    slices.push(IoSlice::new(payload));
    if !tail.is_empty() {
        slices.push(IoSlice::new(tail));
    }
    slices
}

#[cfg(test)]
mod tests {

    use bytes::Bytes;

    use super::*;
    use crate::rtps::common::entity_kind::EntityKind;
    use crate::rtps::messages::message_receiver::{MessageReceiver, TypedSubmessage};

    const LOCAL_PREFIX: GuidPrefix = [1; 12];
    const DST_PREFIX: GuidPrefix = [2; 12];

    fn reply(reader: u8, writer: u8, missing: Vec<i64>) -> AckNackRequest {
        AckNackRequest {
            reader_entity_id: EntityId::new(
                [0, 0, reader],
                EntityKind::USER_DEFINED_READER_WITH_KEY,
            ),
            writer_entity_id: EntityId::new(
                [0, 0, writer],
                EntityKind::USER_DEFINED_WRITER_WITH_KEY,
            ),
            missing_changes: missing.into_iter().map(SequenceNumber::from_i64).collect(),
            acknack_count: 1,
            bitmap_base: SequenceNumber::from_i64(1),
            is_preemptive: false,
        }
    }

    // Several replies must survive one message intact: a peer reads them back as
    // separate ACKNACKs, each still addressed to its own reader/writer pair.
    #[test]
    fn batched_acknacks_round_trip_as_separate_submessages() {
        let local = Guid::new(LOCAL_PREFIX, EntityId::PARTICIPANT);
        let dst_prefix = DST_PREFIX;
        let replies = vec![
            reply(0x10, 0xA0, vec![1, 2]),
            reply(0x11, 0xA1, vec![]),
            reply(0x12, 0xA2, vec![7]),
        ];

        let buffer = MessageCreator::create_acknack_msg_multi(local, dst_prefix, &replies).unwrap();

        let addr = "127.0.0.1:7400".parse().unwrap();
        let mut receiver = MessageReceiver::new(dst_prefix, &addr);
        receiver.init(&Bytes::copy_from_slice(&buffer)).unwrap();

        let parsed: Vec<_> = receiver
            .parse_submessages()
            .into_iter()
            .filter_map(|submessage| match submessage {
                TypedSubmessage::AckNack(_, acknack) => Some(acknack.reader_id),
                _ => None,
            })
            .collect();

        assert_eq!(parsed, replies.iter().map(|reply| reply.reader_entity_id).collect::<Vec<_>>(),);
        assert!(receiver.is_dst_me(dst_prefix), "INFO_DST must address the writer's participant");
    }

    // A single reply is the ordinary case and must not gain anything from the batched
    // builder - one ACKNACK in, one ACKNACK out.
    #[test]
    fn a_lone_acknack_still_produces_one_submessage() {
        let local = Guid::new(LOCAL_PREFIX, EntityId::PARTICIPANT);
        let dst_prefix = DST_PREFIX;

        let buffer = MessageCreator::create_acknack_msg_multi(
            local,
            dst_prefix,
            &[reply(0x10, 0xA0, vec![1])],
        )
        .unwrap();

        let addr = "127.0.0.1:7400".parse().unwrap();
        let mut receiver = MessageReceiver::new(dst_prefix, &addr);
        receiver.init(&Bytes::copy_from_slice(&buffer)).unwrap();

        let count = receiver
            .parse_submessages()
            .iter()
            .filter(|submessage| matches!(submessage, TypedSubmessage::AckNack(..)))
            .count();

        assert_eq!(count, 1);
    }

    type HeartbeatInfo =
        (u32, SequenceNumber, SequenceNumber, bool, bool, Option<heartbeat::GroupInfo>);

    /// Builds one DATA_FRAG both ways and returns `(contiguous, parts concatenated, slice count)`.
    #[allow(clippy::too_many_arguments)]
    fn both_ways(
        cache_change: &CacheChange,
        fragment_starting_num: u32,
        fragments_in_submessage: u16,
        fragment_size: u16,
        sample_size: u32,
        fragment_data: &[u8],
        heartbeat_info: Option<HeartbeatInfo>,
    ) -> (Vec<u8>, Vec<u8>, usize) {
        let timestamp = Utc::now();
        let dst = Guid::new(DST_PREFIX, EntityId::PARTICIPANT);
        let writer_id = cache_change.writer_guid().entity_id();
        let mut contiguous = Vec::new();
        MessageCreator::create_data_frag_msg(
            cache_change,
            dst,
            EntityId::UNKNOWN,
            writer_id,
            fragment_starting_num,
            fragments_in_submessage,
            fragment_size,
            sample_size,
            fragment_data,
            heartbeat_info,
            timestamp,
            &mut contiguous,
        )
        .expect("contiguous DATA_FRAG");
        let mut buffer = Vec::new();
        let payload_offset = MessageCreator::create_data_frag_msg_parts(
            cache_change,
            dst,
            EntityId::UNKNOWN,
            writer_id,
            fragment_starting_num,
            fragments_in_submessage,
            fragment_size,
            sample_size,
            fragment_data,
            heartbeat_info,
            timestamp,
            &mut buffer,
        )
        .expect("DATA_FRAG parts");
        let slices = data_frag_io_slices(&buffer, payload_offset, fragment_data);
        let joined: Vec<u8> = slices.iter().flat_map(|slice| slice.iter().copied()).collect();
        (contiguous, joined, slices.len())
    }

    fn change_with_payload(len: usize, presentation: bool) -> CacheChange {
        use crate::common::instance_handle::InstanceHandle;
        use crate::rtps::entities::history::cache_change::PresentationInfo;
        let payload: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        let mut change = CacheChange::new(
            ChangeKind::Alive,
            Guid::new(LOCAL_PREFIX, EntityId::PARTICIPANT),
            InstanceHandle::NIL,
            SequenceNumber::from_i64(7),
            payload,
            None,
        );
        if presentation {
            change.set_presentation_info(PresentationInfo {
                coherent_set: Some(SequenceNumber::from_i64(7)),
                group_seq_num: Some(SequenceNumber::from_i64(11)),
                group_coherent_set: Some(SequenceNumber::from_i64(9)),
                writer_group_info: None,
            });
        }
        change
    }

    fn heartbeat(group: bool) -> HeartbeatInfo {
        let group_info = group.then(|| heartbeat::GroupInfo {
            current_gsn: SequenceNumber::from_i64(5),
            first_gsn: SequenceNumber::from_i64(1),
            last_gsn: SequenceNumber::from_i64(4),
            writer_set: crate::rtps::common::guid::GroupDigest::new([1, 2, 3, 4]),
            secure_writer_set: crate::rtps::common::guid::GroupDigest::EMPTY,
        });
        (3, SequenceNumber::from_i64(1), SequenceNumber::from_i64(7), false, false, group_info)
    }

    fn assert_parses(bytes: &[u8], label: &str) {
        let addr = "127.0.0.1:7400".parse().unwrap();
        let mut receiver = MessageReceiver::new(DST_PREFIX, &addr);
        receiver.init(&Bytes::copy_from_slice(bytes)).unwrap_or_else(|e| panic!("{label}: {e:?}"));
        assert!(
            receiver
                .parse_submessages()
                .into_iter()
                .any(|submessage| matches!(submessage, TypedSubmessage::DataFrag(..))),
            "{label}: no DATA_FRAG parsed"
        );
    }

    /// The parts a sender passes to the socket must add up to the datagram the contiguous builder
    /// writes, byte for byte, in every shape a DATA_FRAG takes.
    #[test]
    fn data_frag_parts_concatenate_to_the_contiguous_builder() {
        // (label, sample len, presentation, fragment start, fragments in submessage, fragment
        //  size, heartbeat)
        let fragment = 8u16;
        type Case = (&'static str, usize, bool, u32, u16, u16, Option<HeartbeatInfo>);
        let cases: Vec<Case> = vec![
            ("first, inline QoS", 32, true, 1, 1, fragment, None),
            ("first, no inline QoS", 32, false, 1, 1, fragment, None),
            ("middle", 32, false, 2, 1, fragment, None),
            ("first, inline QoS, heartbeat", 32, true, 1, 1, fragment, Some(heartbeat(false))),
            ("middle, heartbeat with group info", 32, false, 3, 1, fragment, Some(heartbeat(true))),
            ("several fragments per submessage", 40, false, 2, 3, fragment, Some(heartbeat(false))),
        ];
        for (label, len, presentation, start, count, size, hb) in cases {
            let change = change_with_payload(len, presentation);
            let begin = (start as usize - 1) * size as usize;
            let end = (begin + count as usize * size as usize).min(len);
            let data = &change.data_value()[begin..end];
            let (contiguous, joined, _) =
                both_ways(&change, start, count, size, len as u32, data, hb);
            assert_eq!(joined, contiguous, "{label}");
            assert_parses(&joined, label);
        }

        // A short last fragment of every remainder mod 4, with and without a heartbeat behind it.
        for rem in 0..4usize {
            for hb in [None, Some(heartbeat(false))] {
                let len = 3 * fragment as usize + 4 + rem;
                let change = change_with_payload(len, false);
                let data = &change.data_value()[3 * fragment as usize..];
                let label = format!("last fragment, remainder {rem}, heartbeat {}", hb.is_some());
                let (contiguous, joined, slices) =
                    both_ways(&change, 4, 1, fragment, len as u32, data, hb);
                assert_eq!(joined, contiguous, "{label}");
                assert_parses(&joined, &label);
                let tail_empty = hb.is_none() && (4 + rem) % 4 == 0;
                assert_eq!(slices, if tail_empty { 2 } else { 3 }, "{label}: slice count");
            }
        }
    }

    /// The measured shape: 1 MiB sample, 65000-byte fragments, one per datagram.
    #[test]
    fn a_one_mebibyte_sample_in_65000_byte_fragments_splits_without_change() {
        let len = 1 << 20;
        let change = change_with_payload(len, false);
        for (start, hb) in [(1u32, None), (8, None), (17, Some(heartbeat(false)))] {
            let begin = (start as usize - 1) * 65_000;
            let end = (begin + 65_000).min(len);
            let data = &change.data_value()[begin..end];
            let (contiguous, joined, _) =
                both_ways(&change, start, 1, 65_000, len as u32, data, hb);
            assert_eq!(joined, contiguous, "fragment {start}");
        }
    }

    // The inline QoS of a fragmented sample belongs on its first DATA_FRAG submessage only.
    #[test]
    fn only_the_first_data_frag_carries_the_group_presentation_inline_qos() {
        use crate::common::instance_handle::InstanceHandle;
        use crate::rtps::entities::history::cache_change::PresentationInfo;

        let writer_guid = Guid::new(LOCAL_PREFIX, EntityId::PARTICIPANT);
        let mut cache_change = CacheChange::new(
            ChangeKind::Alive,
            writer_guid,
            InstanceHandle::NIL,
            SequenceNumber::from_i64(7),
            vec![0xAB; 8],
            None,
        );
        cache_change.set_presentation_info(PresentationInfo {
            coherent_set: Some(SequenceNumber::from_i64(7)),
            group_seq_num: Some(SequenceNumber::from_i64(11)),
            group_coherent_set: Some(SequenceNumber::from_i64(9)),
            writer_group_info: None,
        });

        let inline_qos_of_fragment = |fragment_starting_num: u32| {
            let mut send_buffer = Vec::new();
            MessageCreator::create_data_frag_msg(
                &cache_change,
                Guid::new(DST_PREFIX, EntityId::PARTICIPANT),
                EntityId::UNKNOWN,
                writer_guid.entity_id(),
                fragment_starting_num,
                1,
                4,
                8,
                &[0xAB; 4],
                None,
                Utc::now(),
                &mut send_buffer,
            )
            .expect("DATA_FRAG must serialize");

            let addr = "127.0.0.1:7400".parse().unwrap();
            let mut receiver = MessageReceiver::new(DST_PREFIX, &addr);
            receiver.init(&Bytes::copy_from_slice(&send_buffer)).unwrap();

            receiver.parse_submessages().into_iter().find_map(|submessage| match submessage {
                TypedSubmessage::DataFrag(_, data_frag, _) => Some(data_frag.inline_qos()),
                _ => None,
            })
        };

        let first = inline_qos_of_fragment(1).expect("the first DATA_FRAG must be parsed back");
        let first = first.expect("the first DATA_FRAG must carry inline QoS");
        assert_eq!(first.get_coherent_set(), Some(SequenceNumber::from_i64(7)));
        assert_eq!(first.get_group_seq_num(), Some(SequenceNumber::from_i64(11)));
        assert_eq!(first.get_group_coherent_set(), Some(SequenceNumber::from_i64(9)));

        let second = inline_qos_of_fragment(2).expect("the second DATA_FRAG must be parsed back");
        assert_eq!(second, None, "repeating the inline QoS on later fragments is redundant");
    }

    // Env is process-global: serialize every INT2DDS_MAX_MESSAGE_SIZE mutation with every
    // other test that changes a send-path variable.
    fn lock_env() -> std::sync::MutexGuard<'static, ()> {
        crate::common::env::TEST_ENV_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    // get_max_message_size resolves the env var, clamps to 1..=65000, and defaults to 65000.
    #[test]
    fn max_message_size_resolves_and_clamps() {
        let _guard = lock_env();
        let key = "INT2DDS_MAX_MESSAGE_SIZE";

        unsafe { std::env::remove_var(key) };
        assert_eq!(crate::common::env::get_max_message_size(), 65_000);

        unsafe { std::env::set_var(key, "14720") };
        assert_eq!(crate::common::env::get_max_message_size(), 14_720);

        unsafe { std::env::set_var(key, "0") };
        assert_eq!(crate::common::env::get_max_message_size(), 65_000);

        unsafe { std::env::set_var(key, "70000") };
        assert_eq!(crate::common::env::get_max_message_size(), 65_000);

        unsafe { std::env::set_var(key, "not-a-number") };
        assert_eq!(crate::common::env::get_max_message_size(), 65_000);

        unsafe { std::env::remove_var(key) };
    }

    // Every batched GAP and NACK_FRAG datagram stays within INT2DDS_MAX_MESSAGE_SIZE,
    // headers included, once the batch is large enough to span several datagrams.
    #[test]
    fn batched_datagrams_stay_within_max_message_size() {
        let _guard = lock_env();
        let key = "INT2DDS_MAX_MESSAGE_SIZE";
        let max: usize = 400;
        unsafe { std::env::set_var(key, max.to_string()) };

        let local = Guid::new(LOCAL_PREFIX, EntityId::PARTICIPANT);
        let remote = Guid::new(DST_PREFIX, EntityId::PARTICIPANT);
        let reader_entity_id =
            EntityId::new([0, 0, 0x10], EntityKind::USER_DEFINED_READER_WITH_KEY);
        let writer_entity_id =
            EntityId::new([0, 0, 0xA0], EntityKind::USER_DEFINED_WRITER_WITH_KEY);

        // Scatter beyond 256 apart so each gap needs its own window instead of
        // collapsing into one contiguous GAP submessage.
        let mut gap_list: Vec<SequenceNumber> =
            (0..80).map(|i| SequenceNumber::from_i64(i * 500 + 1)).collect();
        let gap_msgs = MessageCreator::create_multiple_gap_msgs(
            local,
            remote,
            reader_entity_id,
            writer_entity_id,
            &mut gap_list,
            None,
        )
        .unwrap();

        assert!(gap_msgs.len() > 1, "gap batch must span several datagrams");
        for datagram in &gap_msgs {
            assert!(datagram.len() <= max, "gap datagram {} exceeds {}", datagram.len(), max);
        }

        let mut missing_fragments: Vec<u32> = (0..80).map(|i| i * 500 + 1).collect();
        let (nackfrag_msgs, _) = MessageCreator::create_multiple_nackfrag_msgs(
            local,
            remote,
            reader_entity_id,
            writer_entity_id,
            SequenceNumber::from_i64(1),
            &mut missing_fragments,
            0,
        )
        .unwrap();

        assert!(nackfrag_msgs.len() > 1, "nackfrag batch must span several datagrams");
        for datagram in &nackfrag_msgs {
            assert!(datagram.len() <= max, "nackfrag datagram {} exceeds {}", datagram.len(), max);
        }

        unsafe { std::env::remove_var(key) };
    }
}

/// One reader's reply to one remote writer, worked out but not yet on the wire.
///
/// Holding the reply as data rather than a finished datagram is what lets several of
/// them share one message - see [`MessageCreator::create_acknack_msg_multi`].
pub(crate) struct AckNackRequest {
    pub(crate) reader_entity_id: EntityId,
    pub(crate) writer_entity_id: EntityId,
    pub(crate) missing_changes: Vec<SequenceNumber>,
    pub(crate) acknack_count: u32,
    pub(crate) bitmap_base: SequenceNumber,
    pub(crate) is_preemptive: bool,
}

pub(crate) struct MessageCreator {}

impl MessageCreator {
    pub(crate) fn create_spdp_msg(
        participant: Arc<Participant>,
    ) -> RtpsResult<Arc<RtpsMessage<'static>>> {
        let (participant_guid, _) = {
            let local_participant_data = participant.local_participant_proxy_data();
            (
                local_participant_data.participant_guid(),
                local_participant_data.available_builtin_endpoints(),
            )
        };

        info!("Creating basic SPDP message for participant: {}", participant_guid);

        let spdp_message = SpdpMessage::new(participant, None)?;
        let rtps_message = spdp_message.rtps_message();

        Ok(rtps_message)
    }

    pub(crate) fn create_spdp_msg_with_inline_qos(
        participant: Arc<Participant>,
    ) -> RtpsResult<Arc<RtpsMessage<'static>>> {
        let mut param_list = ParameterList::default();
        let key_hash = participant.guid().to_bytes();
        param_list.add_parameter(Self::create_key_hash_parameter(&key_hash));

        let mut flags = 0;

        flags |= StatusInfo::DISPOSED;
        flags |= StatusInfo::UNREGISTERED;
        let status_info_bytes = flags.to_be_bytes();
        param_list.add_parameter(Self::create_status_info_parameter(&status_info_bytes));

        let spdp_message = SpdpMessage::new(participant, Some(param_list))?;
        let rtps_message = spdp_message.rtps_message();

        Ok(rtps_message)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_heartbeat_message(
        local_guid_prefix: GuidPrefix,
        target_guid_prefix: GuidPrefix,
        heartbeat_count: u32,
        reader_entity_id: EntityId,
        writer_entity_id: EntityId,
        first_sn: SequenceNumber,
        last_sn: SequenceNumber,
        final_flag: bool,
        liveliness_flag: bool,
        group_info: Option<heartbeat::GroupInfo>,
    ) -> Result<Arc<Vec<u8>>, Box<dyn std::error::Error>> {
        let mut rtps_message = RtpsMessage::new(Header::new(local_guid_prefix));

        rtps_message
            .add_submessage(SubmessageCreator::create_info_dst_submessage(target_guid_prefix));
        rtps_message.add_submessage(SubmessageCreator::create_heartbeat_submessage(
            heartbeat_count,
            reader_entity_id,
            writer_entity_id,
            first_sn,
            last_sn,
            final_flag,
            liveliness_flag,
            group_info,
        )?);

        match rtps_message.write_to_vec_with_ctx(Endianness::LittleEndian) {
            Ok(buffer) => Ok(Arc::new(buffer)),
            Err(e) => Err(Box::new(e)),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_acknack_message(
        local_participant_guid: Guid,
        remote_guid: Guid,
        reader_entity_id: EntityId,
        writer_entity_id: EntityId,
        missing_changes: Vec<SequenceNumber>,
        acknack_count: u32,
        bitmap_base: SequenceNumber,
        is_preemptive: bool,
    ) -> Result<Arc<Vec<u8>>, Box<dyn std::error::Error>> {
        let mut rtps_message = RtpsMessage::new(Header::new(local_participant_guid.prefix()));

        rtps_message
            .add_submessage(SubmessageCreator::create_info_dst_submessage(remote_guid.prefix()));
        rtps_message.add_submessage(SubmessageCreator::create_acknack_submessage(
            reader_entity_id,
            writer_entity_id,
            missing_changes,
            acknack_count,
            bitmap_base,
            is_preemptive,
        )?);

        match rtps_message.write_to_vec_with_ctx(Endianness::LittleEndian) {
            Ok(buffer) => Ok(Arc::new(buffer)),
            Err(e) => Err(Box::new(e)),
        }
    }

    /// One RTPS message carrying several ACKNACKs to the **same** remote participant.
    ///
    /// INFO_DST addresses a participant, so every writer behind one GuidPrefix can share
    /// a single header + INFO_DST and differ only in its ACKNACK submessage. This is the
    /// return path of a batched DATA heartbeat: every reader behind this participant
    /// answers it, and without this the replies would go back one datagram at a time.
    pub(crate) fn create_acknack_msg_multi(
        local_participant_guid: Guid,
        dst_prefix: GuidPrefix,
        acknacks: &[AckNackRequest],
    ) -> Result<Arc<Vec<u8>>, Box<dyn std::error::Error>> {
        let mut rtps_message = RtpsMessage::new(Header::new(local_participant_guid.prefix()));
        rtps_message.add_submessage(SubmessageCreator::create_info_dst_submessage(dst_prefix));

        for acknack in acknacks {
            rtps_message.add_submessage(SubmessageCreator::create_acknack_submessage(
                acknack.reader_entity_id,
                acknack.writer_entity_id,
                acknack.missing_changes.clone(),
                acknack.acknack_count,
                acknack.bitmap_base,
                acknack.is_preemptive,
            )?);
        }

        match rtps_message.write_to_vec_with_ctx(Endianness::LittleEndian) {
            Ok(buffer) => Ok(Arc::new(buffer)),
            Err(e) => Err(Box::new(e)),
        }
    }

    pub(crate) fn create_data_msg(
        cache_change: &CacheChange,
        remote_guid: Guid,
        reader_entity_id: EntityId,
        writer_entity_id: EntityId,
        heartbeat_info: Option<(
            u32,
            SequenceNumber,
            SequenceNumber,
            bool,
            bool,
            Option<heartbeat::GroupInfo>,
        )>,
        use_inline_qos: bool,
        content_filter_info: Option<ContentFilterInfo>,
        send_buffer: &mut Vec<u8>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        debug!("Creating RTPS message from cache change: {}", cache_change);

        let mut rtps_message = RtpsMessage::new(Header::new(cache_change.writer_guid().prefix()));

        rtps_message
            .add_submessage(SubmessageCreator::create_info_dst_submessage(remote_guid.prefix()));
        let timestamp = Utc::now();
        rtps_message.add_submessage(SubmessageCreator::create_info_ts_submessage(timestamp));

        let data_submessage = Self::build_data_submessage(
            cache_change,
            reader_entity_id,
            writer_entity_id,
            use_inline_qos,
            content_filter_info,
        );

        rtps_message.add_submessage(data_submessage);

        // Add heartbeat submessage if heartbeat info is provided
        if let Some((heartbeat_count, first_sn, last_sn, final_flag, liveliness_flag, group_info)) =
            heartbeat_info
        {
            let heartbeat_submessage = SubmessageCreator::create_heartbeat_submessage(
                heartbeat_count,
                reader_entity_id,
                writer_entity_id,
                first_sn,
                last_sn,
                final_flag,
                liveliness_flag,
                group_info,
            )?;
            rtps_message.add_submessage(heartbeat_submessage);
        }

        // Serialize directly into the reusable Vec via its `Write` impl.
        // Avoids the `bytes_needed` pre-pass and the zero-fill from `resize(_, 0)`.
        send_buffer.clear();
        rtps_message.write_to_stream_with_ctx(Endianness::LittleEndian, &mut *send_buffer)?;
        Ok(())
    }

    /// One DATA datagram addressed to a multicast group rather than to a participant.
    ///
    /// No INFO_DST: a group datagram has no single destination Participant, and every
    /// receiver in the group would drop a message addressed to someone else. A piggybacked
    /// HEARTBEAT likewise names no reader, so it reaches every group reader matched to the
    /// writer. No ContentFilterInfo, since the readers sharing this datagram do not share a filter.
    pub(crate) fn create_data_msg_multicast(
        cache_change: &CacheChange,
        writer_entity_id: EntityId,
        heartbeat_info: Option<(
            u32,
            SequenceNumber,
            SequenceNumber,
            bool,
            bool,
            Option<heartbeat::GroupInfo>,
        )>,
        use_inline_qos: bool,
        send_buffer: &mut Vec<u8>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        debug!("Creating multicast RTPS message from cache change: {}", cache_change);

        let mut rtps_message = RtpsMessage::new(Header::new(cache_change.writer_guid().prefix()));
        rtps_message.add_submessage(SubmessageCreator::create_info_ts_submessage(Utc::now()));
        rtps_message.add_submessage(Self::build_data_submessage(
            cache_change,
            EntityId::UNKNOWN,
            writer_entity_id,
            use_inline_qos,
            None,
        ));

        if let Some((heartbeat_count, first_sn, last_sn, final_flag, liveliness_flag, group_info)) =
            heartbeat_info
        {
            rtps_message.add_submessage(SubmessageCreator::create_heartbeat_submessage(
                heartbeat_count,
                EntityId::UNKNOWN,
                writer_entity_id,
                first_sn,
                last_sn,
                final_flag,
                liveliness_flag,
                group_info,
            )?);
        }

        send_buffer.clear();
        rtps_message.write_to_stream_with_ctx(Endianness::LittleEndian, &mut *send_buffer)?;
        Ok(())
    }

    // Pack several DATA changes bound for the same reader into as few datagrams as fit under
    // INT2DDS_MAX_MESSAGE_SIZE. Each datagram is Header, INFO_DST, INFO_TS, then DATA submessages.
    pub(crate) fn create_multiple_data_msgs(
        local_participant_guid: Guid,
        remote_guid: Guid,
        reader_entity_id: EntityId,
        writer_entity_id: EntityId,
        cache_changes: &[Arc<CacheChange>],
        use_inline_qos: bool,
    ) -> Result<Vec<Arc<Vec<u8>>>, Box<dyn std::error::Error>> {
        if cache_changes.is_empty() {
            return Ok(Vec::new());
        }

        // submessageId + flags + submessageLength, ahead of the body length that
        // submessage_length() reports.
        const SUBMESSAGE_HEADER_LEN: usize = 4;

        let max_message_size = crate::common::env::get_max_message_size();

        let open_datagram = || {
            let mut rtps_message = RtpsMessage::new(Header::new(local_participant_guid.prefix()));
            rtps_message.add_submessage(SubmessageCreator::create_info_dst_submessage(
                remote_guid.prefix(),
            ));
            rtps_message.add_submessage(SubmessageCreator::create_info_ts_submessage(Utc::now()));
            rtps_message
        };

        // RTPS Header (20) + INFO_DST (4 + 12) + INFO_TS (4 + 8) that open_datagram writes
        // before the batched DATA submessages.
        const DATAGRAM_BASE_LEN: usize =
            20 + SUBMESSAGE_HEADER_LEN + 12 + SUBMESSAGE_HEADER_LEN + 8;

        let mut messages = Vec::new();
        let mut rtps_message = open_datagram();
        let mut packed_len = DATAGRAM_BASE_LEN;

        for cache_change in cache_changes {
            let data = Self::build_data_submessage(
                cache_change,
                reader_entity_id,
                writer_entity_id,
                use_inline_qos,
                None,
            );
            let data_len = SUBMESSAGE_HEADER_LEN + data.header.submessage_length() as usize;

            // Start a fresh datagram before this DATA would exceed the message-size budget.
            // A single change larger than the budget still emits one oversized datagram,
            // matching create_data_msg. SEDP has no DATA_FRAG path.
            if packed_len > DATAGRAM_BASE_LEN && packed_len + data_len > max_message_size {
                messages
                    .push(Arc::new(rtps_message.write_to_vec_with_ctx(Endianness::LittleEndian)?));
                rtps_message = open_datagram();
                packed_len = DATAGRAM_BASE_LEN;
            }

            rtps_message.add_submessage(data);
            packed_len += data_len;
        }

        messages.push(Arc::new(rtps_message.write_to_vec_with_ctx(Endianness::LittleEndian)?));

        Ok(messages)
    }

    /// The DATA submessage for one reader.
    fn build_data_submessage<'a>(
        cache_change: &'a CacheChange,
        reader_entity_id: EntityId,
        writer_entity_id: EntityId,
        use_inline_qos: bool,
        content_filter_info: Option<ContentFilterInfo>,
    ) -> Submessage<'a> {
        let mut data_header_flag = SubmessageHeaderFlag::new();
        data_header_flag.add_flag(SubmessageFlagType::EndiannessFlag, SubmessageId::DATA);
        match cache_change.kind() {
            ChangeKind::Alive | ChangeKind::AliveFiltered => {
                // Payload-less Alive changes (coherent set end markers) carry no DataFlag.
                if !cache_change.data_value().is_empty() {
                    data_header_flag.add_flag(SubmessageFlagType::DataFlag, SubmessageId::DATA);
                }
            }
            ChangeKind::NotAliveDisposed
            | ChangeKind::NotAliveUnregistered
            | ChangeKind::NotAliveDisposedUnregistered => {
                if !cache_change.data_value().is_empty() {
                    data_header_flag.add_flag(SubmessageFlagType::KeyFlag, SubmessageId::DATA);
                }
            }
        }

        let mut data =
            Data::new(reader_entity_id, writer_entity_id, cache_change.sequence_number());

        // Add inline QoS parameters if enabled
        if use_inline_qos {
            let mut param_list = ParameterList::default();
            if !cache_change.instance_handle().is_nil() {
                param_list.add_parameter(Self::create_key_hash_parameter(
                    cache_change.instance_handle().value(),
                ));
            }

            let mut flags = 0;
            match cache_change.kind() {
                ChangeKind::Alive => {}
                ChangeKind::AliveFiltered => {}
                ChangeKind::NotAliveDisposed => {
                    flags |= StatusInfo::DISPOSED;
                    let status_info_bytes = flags.to_be_bytes();
                    param_list
                        .add_parameter(Self::create_status_info_parameter(&status_info_bytes));
                }
                ChangeKind::NotAliveUnregistered => {
                    flags |= StatusInfo::UNREGISTERED;
                    let status_info_bytes = flags.to_be_bytes();
                    param_list
                        .add_parameter(Self::create_status_info_parameter(&status_info_bytes));
                }
                ChangeKind::NotAliveDisposedUnregistered => {
                    flags |= StatusInfo::DISPOSED;
                    flags |= StatusInfo::UNREGISTERED;
                    let status_info_bytes = flags.to_be_bytes();
                    param_list
                        .add_parameter(Self::create_status_info_parameter(&status_info_bytes));
                }
            }

            // Add ContentFilterInfo if present
            if let Some(filter_info) = content_filter_info {
                use crate::serialize::pl_cdr::InlineQosSerializer;
                let serializer = InlineQosSerializer::new(false); // little endian

                if let Ok(filter_bytes) = serializer.serialize_content_filter_info(&filter_info) {
                    param_list.add_parameter(Parameter::new(
                        ParameterId::PidContentFilterInfo,
                        filter_bytes,
                    ));
                    debug!("Added ContentFilterInfo to inline QoS");
                }
            }

            Self::add_presentation_parameters(&mut param_list, cache_change);

            if !param_list.parameters().is_empty() {
                data_header_flag.add_flag(SubmessageFlagType::InlineQosFlag, SubmessageId::DATA);
                data.set_inline_qos_list(param_list);
            }
        }

        data.add_serialized_data(SubmessagePayload::Borrowed(cache_change.data_value()));
        Submessage {
            header: SubmessageHeader::new(
                SubmessageId::DATA,
                data_header_flag.flag,
                data.octets_to_next_header(),
            ),
            body: SubmessageBody::Data(data),
            source_timestamp: None,
        }
    }

    // Per-sample coherent and group presentation metadata, carried by a DATA and by the first
    // DATA_FRAG of a sample.
    fn add_presentation_parameters(param_list: &mut ParameterList, cache_change: &CacheChange) {
        let presentation_info = cache_change.presentation_info();

        if let Some(sn) = presentation_info.coherent_set {
            param_list.set_coherent_set(sn);
        }
        if let Some(sn) = presentation_info.group_seq_num {
            param_list.set_group_seq_num(sn);
        }
        if let Some(sn) = presentation_info.group_coherent_set {
            param_list.set_group_coherent_set(sn);
        }
        if let Some(writer_set) = presentation_info.writer_group_info {
            param_list.set_writer_group_info(writer_set.to_bytes().to_vec());
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn data_frag_message<'a>(
        cache_change: &'a CacheChange,
        remote_guid: Guid,
        reader_entity_id: EntityId,
        writer_entity_id: EntityId,
        fragment_starting_num: u32,
        fragments_in_submessage: u16,
        fragment_size: u16,
        sample_size: u32,
        fragment_data: &'a [u8],
        heartbeat_info: Option<(
            u32,
            SequenceNumber,
            SequenceNumber,
            bool,
            bool,
            Option<heartbeat::GroupInfo>,
        )>,
        timestamp: DateTime<Utc>,
    ) -> Result<RtpsMessage<'a>, Box<dyn std::error::Error>> {
        let mut rtps_message = RtpsMessage::new(Header::new(cache_change.writer_guid().prefix()));

        rtps_message
            .add_submessage(SubmessageCreator::create_info_dst_submessage(remote_guid.prefix()));
        rtps_message.add_submessage(SubmessageCreator::create_info_ts_submessage(timestamp));

        let mut data_frag_header_flag = SubmessageHeaderFlag::new();
        data_frag_header_flag.add_flag(SubmessageFlagType::EndiannessFlag, SubmessageId::DATA_FRAG);
        data_frag_header_flag.add_flag(SubmessageFlagType::DataFlag, SubmessageId::DATA_FRAG);

        let mut data_frag = DataFrag::new(
            reader_entity_id,
            writer_entity_id,
            cache_change.sequence_number(),
            fragment_starting_num,
            fragments_in_submessage,
            fragment_size,
            sample_size,
        );

        data_frag.add_serialized_data(SubmessagePayload::Borrowed(fragment_data));

        // Only the first fragment of a sample carries its inline QoS.
        if fragment_starting_num == 1 {
            let mut param_list = ParameterList::default();
            Self::add_presentation_parameters(&mut param_list, cache_change);

            if !param_list.parameters().is_empty() {
                data_frag_header_flag
                    .add_flag(SubmessageFlagType::InlineQosFlag, SubmessageId::DATA_FRAG);
                data_frag.set_inline_qos_list(param_list);
            }
        }

        let data_frag_submessage = Submessage {
            header: SubmessageHeader::new(
                SubmessageId::DATA_FRAG,
                data_frag_header_flag.flag,
                data_frag.octets_to_next_header(),
            ),
            body: SubmessageBody::DataFrag(data_frag),
            source_timestamp: None,
        };

        rtps_message.add_submessage(data_frag_submessage);

        // Add heartbeat submessage if heartbeat info is provided
        if let Some((heartbeat_count, first_sn, last_sn, final_flag, liveliness_flag, group_info)) =
            heartbeat_info
        {
            let heartbeat_submessage = SubmessageCreator::create_heartbeat_submessage(
                heartbeat_count,
                reader_entity_id,
                writer_entity_id,
                first_sn,
                last_sn,
                final_flag,
                liveliness_flag,
                group_info,
            )?;
            rtps_message.add_submessage(heartbeat_submessage);
        }

        Ok(rtps_message)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_data_frag_msg(
        cache_change: &CacheChange,
        remote_guid: Guid,
        reader_entity_id: EntityId,
        writer_entity_id: EntityId,
        fragment_starting_num: u32,
        fragments_in_submessage: u16,
        fragment_size: u16,
        sample_size: u32,
        fragment_data: &[u8],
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
    ) -> Result<(), Box<dyn std::error::Error>> {
        let rtps_message = Self::data_frag_message(
            cache_change,
            remote_guid,
            reader_entity_id,
            writer_entity_id,
            fragment_starting_num,
            fragments_in_submessage,
            fragment_size,
            sample_size,
            fragment_data,
            heartbeat_info,
            timestamp,
        )?;

        // Serialize directly into the reusable Vec via its `Write` impl.
        send_buffer.clear();
        rtps_message.write_to_stream_with_ctx(Endianness::LittleEndian, &mut *send_buffer)?;
        Ok(())
    }

    /// A DATA_FRAG for a multicast group: no INFO_DST and an unknown readerId, since the
    /// datagram is addressed to every member at once. A piggybacked HEARTBEAT is addressed the
    /// same way.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_data_frag_msg_multicast(
        cache_change: &CacheChange,
        writer_entity_id: EntityId,
        fragment_starting_num: u32,
        fragments_in_submessage: u16,
        fragment_size: u16,
        sample_size: u32,
        fragment_data: &[u8],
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
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut rtps_message = RtpsMessage::new(Header::new(cache_change.writer_guid().prefix()));
        rtps_message.add_submessage(SubmessageCreator::create_info_ts_submessage(timestamp));

        let mut data_frag_header_flag = SubmessageHeaderFlag::new();
        data_frag_header_flag.add_flag(SubmessageFlagType::EndiannessFlag, SubmessageId::DATA_FRAG);
        data_frag_header_flag.add_flag(SubmessageFlagType::DataFlag, SubmessageId::DATA_FRAG);

        let mut data_frag = DataFrag::new(
            EntityId::UNKNOWN,
            writer_entity_id,
            cache_change.sequence_number(),
            fragment_starting_num,
            fragments_in_submessage,
            fragment_size,
            sample_size,
        );
        data_frag.add_serialized_data(SubmessagePayload::Borrowed(fragment_data));

        rtps_message.add_submessage(Submessage {
            header: SubmessageHeader::new(
                SubmessageId::DATA_FRAG,
                data_frag_header_flag.flag,
                data_frag.octets_to_next_header(),
            ),
            body: SubmessageBody::DataFrag(data_frag),
            source_timestamp: None,
        });

        if let Some((heartbeat_count, first_sn, last_sn, final_flag, liveliness_flag, group_info)) =
            heartbeat_info
        {
            rtps_message.add_submessage(SubmessageCreator::create_heartbeat_submessage(
                heartbeat_count,
                EntityId::UNKNOWN,
                writer_entity_id,
                first_sn,
                last_sn,
                final_flag,
                liveliness_flag,
                group_info,
            )?);
        }

        send_buffer.clear();
        rtps_message.write_to_stream_with_ctx(Endianness::LittleEndian, &mut *send_buffer)?;
        Ok(())
    }

    /// Writes the same datagram as `create_data_frag_msg` except the fragment payload, and
    /// returns where the payload belongs: the datagram is `send_buffer[..offset]`, then
    /// `fragment_data`, then `send_buffer[offset..]` (padding and any piggybacked HEARTBEAT).
    /// The payload is never copied, so a sender can pass it by reference to the socket.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_data_frag_msg_parts(
        cache_change: &CacheChange,
        remote_guid: Guid,
        reader_entity_id: EntityId,
        writer_entity_id: EntityId,
        fragment_starting_num: u32,
        fragments_in_submessage: u16,
        fragment_size: u16,
        sample_size: u32,
        fragment_data: &[u8],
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
    ) -> Result<usize, Box<dyn std::error::Error>> {
        let rtps_message = Self::data_frag_message(
            cache_change,
            remote_guid,
            reader_entity_id,
            writer_entity_id,
            fragment_starting_num,
            fragments_in_submessage,
            fragment_size,
            sample_size,
            fragment_data,
            heartbeat_info,
            timestamp,
        )?;

        let ctx = Endianness::LittleEndian;
        send_buffer.clear();
        rtps_message.header.write_to_stream_with_ctx(ctx, &mut *send_buffer)?;
        let mut payload_offset = None;
        for submessage in &rtps_message.submessages {
            match &submessage.body {
                SubmessageBody::DataFrag(data_frag) => {
                    submessage.header.write_to_stream_with_ctx(ctx, &mut *send_buffer)?;
                    data_frag.head().write_to_stream_with_ctx(ctx, &mut *send_buffer)?;
                    payload_offset = Some(send_buffer.len());
                    send_buffer.resize(send_buffer.len() + data_frag.padding_len(), 0);
                }
                _ => submessage.write_to_stream_with_ctx(ctx, &mut *send_buffer)?,
            }
        }
        payload_offset.ok_or_else(|| "DATA_FRAG message without a DATA_FRAG submessage".into())
    }

    pub(crate) fn create_gap_msg_consecutive(
        local_participant_guid: Guid,
        remote_guid: Guid,
        reader_entity_id: EntityId,
        writer_entity_id: EntityId,
        gap_start: SequenceNumber,
        gap_end: SequenceNumber,
        group_info: Option<gap::GroupInfo>,
    ) -> Result<Arc<Vec<u8>>, Box<dyn std::error::Error>> {
        let mut rtps_message = RtpsMessage::new(Header::new(local_participant_guid.prefix()));

        rtps_message
            .add_submessage(SubmessageCreator::create_info_dst_submessage(remote_guid.prefix()));
        rtps_message.add_submessage(SubmessageCreator::create_gap_submessage_consecutive(
            reader_entity_id,
            writer_entity_id,
            gap_start,
            gap_end,
            group_info,
        )?);

        let serialized_message = rtps_message.write_to_vec_with_ctx(Endianness::LittleEndian)?;

        Ok(Arc::new(serialized_message))
    }

    pub(crate) fn create_multiple_gap_msgs(
        local_participant_guid: Guid,
        remote_guid: Guid,
        reader_entity_id: EntityId,
        writer_entity_id: EntityId,
        gap_list: &mut Vec<SequenceNumber>,
        group_info: Option<gap::GroupInfo>,
    ) -> Result<Vec<Arc<Vec<u8>>>, Box<dyn std::error::Error>> {
        gap_list.sort();
        if gap_list.is_empty() {
            return Ok(Vec::new());
        }

        // submessageId + flags + submessageLength, ahead of the body length that
        // submessage_length() reports.
        const SUBMESSAGE_HEADER_LEN: usize = 4;

        // INT2DDS_MAX_MESSAGE_SIZE bounds the datagram that batched submessages are packed into.
        let max_message_size = crate::common::env::get_max_message_size();

        let open_datagram = || {
            let mut rtps_message = RtpsMessage::new(Header::new(local_participant_guid.prefix()));
            rtps_message.add_submessage(SubmessageCreator::create_info_dst_submessage(
                remote_guid.prefix(),
            ));
            rtps_message
        };

        // RTPS Header (20) + INFO_DST (4 + 12) that open_datagram writes before the batched submessages.
        const DATAGRAM_BASE_LEN: usize = 20 + SUBMESSAGE_HEADER_LEN + 12;

        let mut gap_rtps_messages = Vec::new();
        let mut rtps_message = open_datagram();
        let mut packed_len = DATAGRAM_BASE_LEN;

        while !gap_list.is_empty() {
            // Build the next 256-window of gap sequence numbers.
            let submessage = SubmessageCreator::create_gap_submessage(
                reader_entity_id,
                writer_entity_id,
                gap_list,
                group_info,
            )?;
            let submessage_len =
                SUBMESSAGE_HEADER_LEN + submessage.header.submessage_length() as usize;

            // Start a fresh datagram before it would exceed the message-size budget.
            if packed_len > DATAGRAM_BASE_LEN && packed_len + submessage_len > max_message_size {
                gap_rtps_messages
                    .push(Arc::new(rtps_message.write_to_vec_with_ctx(Endianness::LittleEndian)?));
                rtps_message = open_datagram();
                packed_len = DATAGRAM_BASE_LEN;
            }

            rtps_message.add_submessage(submessage);
            packed_len += submessage_len;
        }

        // Send the last datagram.
        gap_rtps_messages
            .push(Arc::new(rtps_message.write_to_vec_with_ctx(Endianness::LittleEndian)?));

        Ok(gap_rtps_messages)
    }

    // Split missing fragments into 256-wide windows and pack as many NACK_FRAG
    // submessages as fit under INT2DDS_MAX_MESSAGE_SIZE into each datagram.
    #[allow(clippy::type_complexity)]
    pub(crate) fn create_multiple_nackfrag_msgs(
        reader_guid: Guid,
        writer_guid: Guid,
        reader_entity_id: EntityId,
        writer_entity_id: EntityId,
        writer_sn: SequenceNumber,
        missing_fragments: &mut Vec<u32>,
        first_nackfrag_count: u32,
    ) -> Result<(Vec<Arc<Vec<u8>>>, u32), Box<dyn std::error::Error>> {
        missing_fragments.sort_unstable();
        missing_fragments.dedup();
        if missing_fragments.is_empty() {
            return Ok((Vec::new(), 0));
        }

        // submessageId + flags + submessageLength, ahead of the body length that
        // submessage_length() reports.
        const SUBMESSAGE_HEADER_LEN: usize = 4;

        // INT2DDS_MAX_MESSAGE_SIZE bounds the datagram that batched submessages are packed into.
        let max_message_size = crate::common::env::get_max_message_size();

        let open_datagram = || {
            let mut rtps_message = RtpsMessage::new(Header::new(reader_guid.prefix()));
            rtps_message.add_submessage(SubmessageCreator::create_info_dst_submessage(
                writer_guid.prefix(),
            ));
            rtps_message.add_submessage(SubmessageCreator::create_info_ts_submessage(Utc::now()));
            rtps_message
        };

        // RTPS Header (20) + INFO_DST (4 + 12) + INFO_TS (4 + 8) that open_datagram writes first.
        const DATAGRAM_BASE_LEN: usize =
            20 + (SUBMESSAGE_HEADER_LEN + 12) + (SUBMESSAGE_HEADER_LEN + 8);

        let mut messages = Vec::new();
        let mut nackfrag_count = first_nackfrag_count;
        let mut rtps_message = open_datagram();
        let mut packed_len = DATAGRAM_BASE_LEN;

        while !missing_fragments.is_empty() {
            // Build the next 256-window of missing fragments into a NACK_FRAG.
            let fragment_number_state =
                SubmessageCreator::calculate_nackfrag_fns_from_vec(missing_fragments);
            let submessage = SubmessageCreator::create_nackfrag_submessage(
                reader_entity_id,
                writer_entity_id,
                writer_sn,
                fragment_number_state,
                nackfrag_count,
            )?;
            nackfrag_count = nackfrag_count.wrapping_add(1);
            let submessage_len =
                SUBMESSAGE_HEADER_LEN + submessage.header.submessage_length() as usize;

            // Start a fresh datagram before it would exceed the message-size budget.
            if packed_len > DATAGRAM_BASE_LEN && packed_len + submessage_len > max_message_size {
                messages
                    .push(Arc::new(rtps_message.write_to_vec_with_ctx(Endianness::LittleEndian)?));
                rtps_message = open_datagram();
                packed_len = DATAGRAM_BASE_LEN;
            }

            rtps_message.add_submessage(submessage);
            packed_len += submessage_len;
        }

        // Send the last datagram.
        messages.push(Arc::new(rtps_message.write_to_vec_with_ctx(Endianness::LittleEndian)?));

        // Each NACK_FRAG submessage consumed one count; the caller advances its
        // counter by this amount so the next request stays monotonic.
        let consumed_count = nackfrag_count.wrapping_sub(first_nackfrag_count);

        Ok((messages, consumed_count))
    }

    /// Create KeyHash inline QoS parameter
    pub(crate) fn create_key_hash_parameter(key_hash: &[u8; 16]) -> Parameter {
        Parameter::new(ParameterId::PidKeyHash, SmallVec::from_slice(key_hash))
    }

    /// Create StatusInfo inline QoS parameter
    pub(crate) fn create_status_info_parameter(flags: &[u8; 4]) -> Parameter {
        Parameter::new(ParameterId::PidStatusInfo, SmallVec::from_slice(flags))
    }
}
