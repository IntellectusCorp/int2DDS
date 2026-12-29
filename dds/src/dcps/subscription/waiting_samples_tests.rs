//! Samples that wait with a reader for an earlier one while somebody looks at their writer.

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    thread,
};

use bytes::Bytes;

use super::{
    data_reader::DataReader,
    loan_tests::{keep_all, Shape},
    qos::{DataReaderQos, SubscriberQos},
    subscriber::Subscriber,
};
use crate::{
    common::{
        builtin::topic::publication_builtin_topic_data::PublicationBuiltinTopicData,
        instance_handle::InstanceHandle,
    },
    core::time::Duration,
    domain::{
        domain_participant::DomainParticipant,
        domain_participant_factory::DomainParticipantFactory, qos::DomainParticipantQos,
    },
    infrastructure::{
        history_cache::HistoryCache as _,
        qos_policy::{ReliabilityQosPolicy, ReliabilityQosPolicyKind},
        status::StatusMask,
    },
    publication::qos::{DataWriterQos, PublisherQos},
    rtps::{
        common::{
            entity_id::EntityId,
            entity_kind::EntityKind,
            guid::Guid,
            sequence::SequenceNumber,
            time::RtpsTime,
            types::{ChangeKind, SubmessagePayload},
        },
        entities::{
            history::cache_change::CacheChange,
            reader::{StatefulReader, WriterProxy},
        },
        logic::{
            message_processor::unicast_message_processor::UnicastMessageProcessor as _,
            user_logic::UserLogic,
        },
        messages::{
            header::Header,
            message_receiver::MessageReceiver,
            submessage_header::SubmessageHeader,
            submessage_id::SubmessageId,
            submessages::{data::Data, heartbeat::Heartbeat},
        },
    },
    test_utils::unique_domain_id,
    topic::qos::TopicQos,
};

const LAST: u32 = 4_000;

fn writer() -> Guid {
    Guid::new([1; 12], EntityId::new([0, 0, 2], EntityKind::USER_DEFINED_WRITER_WITH_KEY))
}

fn reliable() -> ReliabilityQosPolicy {
    ReliabilityQosPolicy {
        kind: ReliabilityQosPolicyKind::Reliable,
        max_blocking_time: Duration::from_millis(100),
    }
}

fn announce(participant: &DomainParticipant, reader: &DataReader<Shape>) {
    let qos = DataWriterQos { reliability: reliable(), ..Default::default() };
    let mut announcement =
        PublicationBuiltinTopicData::new(&qos, &PublisherQos::default(), &TopicQos::default());
    announcement.set_endpoint_guid(writer());
    announcement.set_topic_name("looked at".to_string());
    announcement.set_type_name("Shape".to_string());
    let (_, discovery, _) = participant.get_rtps_participant().unwrap().get_logics();
    let discovery = (*discovery).as_ref().expect("the discovery logic is set");
    let rtps_reader = reader.get_rtps_reader().unwrap();
    let rtps_reader = rtps_reader.as_any().downcast_ref::<StatefulReader>().unwrap();
    discovery.handle_stateful_reader_publication(rtps_reader, announcement).unwrap();
}

/// The serialized form of `Shape { id: 1, size }`. The size tells the samples apart.
fn serialized(size: u32) -> Bytes {
    let mut bytes = vec![0, 1, 0, 0];
    bytes.extend_from_slice(&1u32.to_le_bytes());
    bytes.extend_from_slice(&size.to_le_bytes());
    Bytes::from(bytes)
}

fn send(logic: &mut UserLogic, seq: u32) {
    let number = SequenceNumber::from_i64(seq.into());
    let mut data = Data::new(EntityId::UNKNOWN, writer().entity_id(), number);
    data.add_serialized_data(SubmessagePayload::Owned(serialized(seq)));
    let from = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7400);
    let _ = logic.handle_data_message(
        &Header::new(writer().prefix()),
        &SubmessageHeader::new(SubmessageId::DATA, 0, 0),
        &data,
        Some(RtpsTime::now()),
        &MessageReceiver::new([0; 12], &from),
    );
}

/// A participant with one RELIABLE reader that knows the writer, which has written nothing yet.
fn open() -> (DomainParticipant, Subscriber, DataReader<Shape>, UserLogic) {
    let participant = DomainParticipantFactory::get_instance()
        .create_participant(
            unique_domain_id(),
            DomainParticipantQos::default(),
            None,
            StatusMask::default(),
        )
        .unwrap();
    let topic = participant
        .create_topic::<Shape>(
            "looked at",
            "Shape",
            TopicQos::default(),
            None,
            StatusMask::default(),
        )
        .unwrap();
    let subscriber = participant
        .create_subscriber(SubscriberQos::default(), None, StatusMask::default())
        .unwrap();
    let qos = DataReaderQos { reliability: reliable(), history: keep_all(), ..Default::default() };
    let reader =
        subscriber.create_datareader::<Shape>(&topic, qos, None, StatusMask::default()).unwrap();
    let mut logic = participant
        .get_rtps_participant()
        .unwrap()
        .user_logic_if_set()
        .and_then(|logic| (*logic).clone())
        .expect("a participant has its user logic once it is created");

    announce(&participant, &reader);
    // The writer has nothing yet, so its first sample is the next one to deliver.
    let nothing = Heartbeat::new(
        EntityId::UNKNOWN,
        writer().entity_id(),
        SequenceNumber::from_i64(1),
        SequenceNumber::from_i64(0),
        1,
        None,
    );
    let _ = logic.handle_heartbeat_message(
        &Header::new(writer().prefix()),
        &SubmessageHeader::new(SubmessageId::HEARTBEAT, 0, 0),
        &nothing,
    );
    (participant, subscriber, reader, logic)
}

/// What the reader has got, in the order of its history.
fn received(reader: &DataReader<Shape>) -> Vec<u32> {
    let cache = reader.get_datareader_cache().unwrap();
    let changes = cache.lock().unwrap().get_changes();
    changes
        .iter()
        .map(|change| u32::from_le_bytes(change.data_value()[8..12].try_into().unwrap()))
        .collect()
}

fn close(participant: DomainParticipant) {
    participant.delete_contained_entities().unwrap();
    DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
}

// ---------------------------------------------------------------------------------------------
// One thread, so the order of the steps is always the same
// ---------------------------------------------------------------------------------------------

#[test]
fn what_a_look_at_a_writer_returns_does_not_hold_its_waiting_samples() {
    let (participant, subscriber, reader, mut logic) = open();
    let rtps_reader = reader.get_rtps_reader().unwrap();
    let stateful_reader = rtps_reader.as_any().downcast_ref::<StatefulReader>().unwrap();

    send(&mut logic, 2); // Waits for the first sample.
    let looked_up = stateful_reader
        .with_matched_writer(writer(), WriterProxy::publication_builtin_topic_data)
        .unwrap();
    send(&mut logic, 1); // Both are stored, while the result of the look is still there.
    drop(looked_up);

    assert_eq!(received(&reader), [1, 2]);
    drop((rtps_reader, reader, subscriber, logic));
    close(participant);
}

// Whoever refers to a sample must not be able to stop the thread that stores it.
#[test]
fn a_sample_that_somebody_refers_to_is_stored_without_a_copy_of_its_payload() {
    let (participant, subscriber, reader, logic) = open();
    let mut change = CacheChange::new(
        ChangeKind::Alive,
        writer(),
        InstanceHandle::NIL,
        SequenceNumber::from_i64(1),
        Vec::new(),
        Some(RtpsTime::now()),
    );
    change.set_shared_payload(serialized(1));
    let change = Arc::new(change);
    let reference = Arc::clone(&change);

    let reader_cache = reader.get_rtps_reader().unwrap().reader_cache();
    reader_cache.lock().unwrap().add_change(change, true).unwrap();

    assert_eq!(received(&reader), [1]);
    let cache = reader.get_datareader_cache().unwrap();
    let stored = cache.lock().unwrap().get_changes().remove(0);
    assert_eq!(stored.data_value().as_ptr(), reference.data_value().as_ptr());
    assert!(stored.reception_timestamp().is_some());
    assert!(reference.reception_timestamp().is_none());
    drop((stored, cache, reader_cache, reader, subscriber, logic));
    close(participant);
}

// ---------------------------------------------------------------------------------------------
// Two threads, as in an application
// ---------------------------------------------------------------------------------------------

/// Calls `look` again and again while every second sample overtakes the one before it, so that it
/// waits with the reader until that one is there. Returns what the reader has got in the end.
fn received_while(look: impl Fn(&DomainParticipant, &DataReader<Shape>)) -> Vec<u32> {
    let (participant, subscriber, reader, mut logic) = open();
    let ended_well = thread::scope(|scope| {
        let receiving = scope.spawn(|| {
            for seq in (1..=LAST).step_by(2) {
                send(&mut logic, seq + 1);
                send(&mut logic, seq);
            }
        });
        while !receiving.is_finished() {
            look(&participant, &reader);
        }
        receiving.join().is_ok()
    });
    assert!(ended_well, "the thread that receives ended with a panic");
    let received = received(&reader);
    drop((reader, subscriber, logic));
    close(participant);
    received
}

#[test]
fn a_look_at_the_data_of_a_writer_leaves_its_waiting_samples_alone() {
    let received = received_while(|_, reader| {
        reader.get_matched_publication_data(InstanceHandle::from_guid(&writer())).unwrap();
    });
    assert_eq!(received, Vec::from_iter(1..=LAST));
}

// A participant can receive an announcement more than once, for example on several addresses.
#[test]
fn a_repeated_announcement_of_a_writer_leaves_its_waiting_samples_alone() {
    let received = received_while(announce);
    assert_eq!(received, Vec::from_iter(1..=LAST));
}

// The control: the same samples in the same order, and nobody looks.
#[test]
fn samples_out_of_order_arrive_when_nobody_looks() {
    let received = received_while(|_, _| thread::yield_now());
    assert_eq!(received, Vec::from_iter(1..=LAST));
}
