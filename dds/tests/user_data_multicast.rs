//! Reliable delivery must survive the multicast send path. Samples the group carries and
//! samples only unicast can carry have to arrive as one uninterrupted run on every Reader.

mod common;

use common::*;
use int2dds::{
    common::instance_handle::InstanceHandle,
    dcps::{
        core::time::Duration,
        domain::{
            domain_participant::DomainParticipant,
            domain_participant_factory::DomainParticipantFactory, qos::DomainParticipantQos,
        },
        infrastructure::{
            qos_policy::{
                DurabilityQosPolicy, DurabilityQosPolicyKind, HistoryQosPolicy,
                HistoryQosPolicyKind, PresentationQosAccessScopeKind, PresentationQosPolicy,
                PropertyQosPolicy, ReaderMulticastExtensionQosPolicy, ReliabilityQosPolicy,
                ReliabilityQosPolicyKind, PROP_MULTICAST_ENABLED,
            },
            status::StatusMask,
        },
        publication::{
            data_writer::DataWriter,
            qos::{DataWriterQos, PublisherQos},
        },
        subscription::{
            data_reader::DataReader,
            qos::{DataReaderQos, SubscriberQos},
            sample_info::{InstanceStateKind, SampleStateKind, ViewStateKind},
        },
        topic::{qos::TopicQos, type_support::DdsType},
    },
};

const GROUP_ADDRESS: &str = "239.255.13.7";
const OTHER_GROUP_ADDRESS: &str = "239.255.13.8";
const SAMPLE_COUNT: i16 = 10;

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Appendable")]
pub struct LargeData {
    index: i32,
    data: Vec<u8>,
}

fn reliable_writer_qos() -> DataWriterQos {
    DataWriterQos {
        history: HistoryQosPolicy {
            kind: HistoryQosPolicyKind::KeepLast(64),
            ..Default::default()
        },
        reliability: ReliabilityQosPolicy {
            kind: ReliabilityQosPolicyKind::Reliable,
            max_blocking_time: Duration { sec: 1, nanosec: 0 },
        },
        ..Default::default()
    }
}

fn reliable_group_reader_qos() -> DataReaderQos {
    reader_qos_on_group(GROUP_ADDRESS)
}

fn best_effort_writer_qos() -> DataWriterQos {
    DataWriterQos {
        history: HistoryQosPolicy {
            kind: HistoryQosPolicyKind::KeepLast(64),
            ..Default::default()
        },
        reliability: ReliabilityQosPolicy {
            kind: ReliabilityQosPolicyKind::BestEffort,
            max_blocking_time: Duration { sec: 1, nanosec: 0 },
        },
        ..Default::default()
    }
}

fn best_effort_reader_qos_on_group(group_address: &str) -> DataReaderQos {
    DataReaderQos {
        reliability: ReliabilityQosPolicy {
            kind: ReliabilityQosPolicyKind::BestEffort,
            max_blocking_time: Duration { sec: 1, nanosec: 0 },
        },
        ..reader_qos_on_group(group_address)
    }
}

fn reader_qos_on_group(group_address: &str) -> DataReaderQos {
    DataReaderQos {
        history: HistoryQosPolicy {
            kind: HistoryQosPolicyKind::KeepLast(64),
            ..Default::default()
        },
        reliability: ReliabilityQosPolicy {
            kind: ReliabilityQosPolicyKind::Reliable,
            max_blocking_time: Duration { sec: 1, nanosec: 0 },
        },
        reader_multicast_extension: ReaderMulticastExtensionQosPolicy {
            group_address: Some(group_address.to_string()),
        },
        ..Default::default()
    }
}

/// A Reader reporting a match says nothing about the Writer having built its ReaderProxy yet.
/// Writing before that would drop the sample for reasons that have nothing to do with the group.
fn wait_for_writer_match_count<Foo: DdsType>(data_writer: &DataWriter<Foo>, expected: i32) {
    for _ in 0..200 {
        if data_writer.get_publication_matched_status().unwrap().current_count() >= expected {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }

    panic!("Writer never reached {} matched Reader(s)", expected);
}

/// Collect what a Reader has taken, retrying until the expected count arrives or the budget runs
/// out. Repair travels over unicast after the group send, so a single take can be early.
fn take_values(data_reader: &DataReader<KeyedDataType>, expected: usize) -> Vec<i16> {
    let mut values: Vec<i16> = Vec::new();

    for _ in 0..40 {
        let samples = data_reader
            .take(
                64,
                &[SampleStateKind::ANY_SAMPLE_STATE],
                &[ViewStateKind::ANY_VIEW_STATE],
                &[InstanceStateKind::ANY_INSTANCE_STATE],
            )
            .unwrap_or_default();

        values.extend(samples.iter().filter_map(|sample| sample.data().ok().map(|d| d.value)));

        if values.len() >= expected {
            break;
        }

        std::thread::sleep(std::time::Duration::from_millis(50));
    }

    values
}

fn wait_until_matched<Foo: DdsType>(data_reader: &DataReader<Foo>) {
    wait_for_reader_status(
        data_reader,
        StatusMask::SUBSCRIPTION_MATCHED,
        Duration::from_seconds(5),
    )
    .unwrap();
}

fn cleanup(factory: &DomainParticipantFactory, participants: Vec<DomainParticipant>) {
    for participant in participants {
        participant.delete_contained_entities().unwrap();
        factory.delete_participant(participant).unwrap();
    }
}

#[test]
fn two_reliable_readers_on_one_group_receive_every_sample() {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();

    let writer_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let reader_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();

    let data_writer =
        create_datawriter(&writer_participant, PublisherQos::default(), reliable_writer_qos());
    let first_reader = create_datareader(
        &reader_participant,
        SubscriberQos::default(),
        reliable_group_reader_qos(),
    );
    let second_reader = create_datareader(
        &reader_participant,
        SubscriberQos::default(),
        reliable_group_reader_qos(),
    );

    wait_until_matched(&first_reader);
    wait_until_matched(&second_reader);
    wait_for_writer_match_count(&data_writer, 2);

    for value in 1..=SAMPLE_COUNT {
        data_writer.write(&KeyedDataType::new(1, value), InstanceHandle::NIL).unwrap();
    }

    let expected: Vec<i16> = (1..=SAMPLE_COUNT).collect();
    assert_eq!(
        take_values(&first_reader, expected.len()),
        expected,
        "the first group member must receive every sample in order"
    );
    assert_eq!(
        take_values(&second_reader, expected.len()),
        expected,
        "the second group member must receive the same run from the same datagrams"
    );

    cleanup(factory, vec![writer_participant, reader_participant]);
}

/// BestEffort has no repair, so a group Reader is reachable over multicast alone. That makes this
/// the only case where the receive path is actually load-bearing: under Reliable the unicast
/// repair would deliver the same run even if every group datagram were discarded.
#[test]
fn best_effort_readers_on_separate_groups_receive_over_multicast_alone() {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();

    let writer_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let reader_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();

    let data_writer =
        create_datawriter(&writer_participant, PublisherQos::default(), best_effort_writer_qos());
    let first_group_reader = create_datareader(
        &reader_participant,
        SubscriberQos::default(),
        best_effort_reader_qos_on_group(GROUP_ADDRESS),
    );
    let second_group_reader = create_datareader(
        &reader_participant,
        SubscriberQos::default(),
        best_effort_reader_qos_on_group(OTHER_GROUP_ADDRESS),
    );

    wait_until_matched(&first_group_reader);
    wait_until_matched(&second_group_reader);
    wait_for_writer_match_count(&data_writer, 2);

    for value in 1..=SAMPLE_COUNT {
        data_writer.write(&KeyedDataType::new(1, value), InstanceHandle::NIL).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(10));
    }

    let expected: Vec<i16> = (1..=SAMPLE_COUNT).collect();
    assert_eq!(
        take_values(&first_group_reader, expected.len()),
        expected,
        "a BestEffort Reader must take the datagrams its own group carried"
    );
    assert_eq!(
        take_values(&second_group_reader, expected.len()),
        expected,
        "the Reader on the other group must take its own group's datagrams, not be starved by them"
    );

    cleanup(factory, vec![writer_participant, reader_participant]);
}

/// Two groups reach the same Participant through two sockets, and the receive path decides per
/// Reader which of them may take a datagram. Getting that decision wrong is silent: too strict
/// drops the group's own samples, too loose lets a Reader run ahead on another group's stream.
#[test]
fn readers_on_separate_groups_each_receive_every_sample() {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();

    let writer_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let reader_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();

    let data_writer =
        create_datawriter(&writer_participant, PublisherQos::default(), reliable_writer_qos());
    let first_group_reader = create_datareader(
        &reader_participant,
        SubscriberQos::default(),
        reader_qos_on_group(GROUP_ADDRESS),
    );
    let second_group_reader = create_datareader(
        &reader_participant,
        SubscriberQos::default(),
        reader_qos_on_group(OTHER_GROUP_ADDRESS),
    );

    wait_until_matched(&first_group_reader);
    wait_until_matched(&second_group_reader);
    wait_for_writer_match_count(&data_writer, 2);

    for value in 1..=SAMPLE_COUNT {
        data_writer.write(&KeyedDataType::new(1, value), InstanceHandle::NIL).unwrap();
    }

    let expected: Vec<i16> = (1..=SAMPLE_COUNT).collect();
    assert_eq!(
        take_values(&first_group_reader, expected.len()),
        expected,
        "a Reader must receive the run its own group carried"
    );
    assert_eq!(
        take_values(&second_group_reader, expected.len()),
        expected,
        "a Reader on the other group must receive the same run from its own datagrams"
    );

    cleanup(factory, vec![writer_participant, reader_participant]);
}

#[test]
fn a_reader_joining_behind_the_group_is_caught_up_over_unicast() {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();

    let writer_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let reader_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();

    let data_writer =
        create_datawriter(&writer_participant, PublisherQos::default(), reliable_writer_qos());
    let early_reader = create_datareader(
        &reader_participant,
        SubscriberQos::default(),
        reliable_group_reader_qos(),
    );

    wait_until_matched(&early_reader);
    wait_for_writer_match_count(&data_writer, 1);

    // The group runs ahead while it has one member, so its start sequence number is already
    // above where the second member will stand.
    for value in 1..=SAMPLE_COUNT {
        data_writer.write(&KeyedDataType::new(1, value), InstanceHandle::NIL).unwrap();
    }

    // Let the group datagrams above drain before the late member exists. A group datagram names
    // no destination Reader, so the receiver hands it to whichever Readers are matched at the
    // moment it is processed - one still queued when the late member joins would reach it.
    std::thread::sleep(std::time::Duration::from_millis(500));

    let late_reader = create_datareader(
        &reader_participant,
        SubscriberQos::default(),
        reliable_group_reader_qos(),
    );
    wait_until_matched(&late_reader);
    wait_for_writer_match_count(&data_writer, 2);

    for value in (SAMPLE_COUNT + 1)..=(SAMPLE_COUNT * 2) {
        data_writer.write(&KeyedDataType::new(1, value), InstanceHandle::NIL).unwrap();
    }

    assert_eq!(
        take_values(&early_reader, (SAMPLE_COUNT * 2) as usize),
        (1..=SAMPLE_COUNT * 2).collect::<Vec<i16>>(),
        "the member that was there all along must see one uninterrupted run"
    );

    // Volatile durability: the late member owns nothing written before it matched, and the
    // group must not replay that history to it.
    assert_eq!(
        take_values(&late_reader, SAMPLE_COUNT as usize),
        ((SAMPLE_COUNT + 1)..=SAMPLE_COUNT * 2).collect::<Vec<i16>>(),
        "the late member must receive every sample written after it joined, and no earlier one"
    );

    cleanup(factory, vec![writer_participant, reader_participant]);
}

#[test]
fn fragmented_samples_reach_every_group_member() {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();

    let writer_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let reader_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();

    let writer_topic = writer_participant
        .create_topic::<LargeData>(
            "multicast_large_topic",
            "LargeData",
            TopicQos::default(),
            None,
            StatusMask::default(),
        )
        .unwrap();
    let reader_topic = reader_participant
        .create_topic::<LargeData>(
            "multicast_large_topic",
            "LargeData",
            TopicQos::default(),
            None,
            StatusMask::default(),
        )
        .unwrap();

    let publisher = writer_participant
        .create_publisher(PublisherQos::default(), None, StatusMask::default())
        .unwrap();
    let data_writer = publisher
        .create_datawriter::<LargeData>(
            &writer_topic,
            reliable_writer_qos(),
            None,
            StatusMask::default(),
        )
        .unwrap();

    let readers: Vec<DataReader<LargeData>> = (0..2)
        .map(|_| {
            let subscriber = reader_participant
                .create_subscriber(SubscriberQos::default(), None, StatusMask::default())
                .unwrap();
            subscriber
                .create_datareader::<LargeData>(
                    &reader_topic,
                    reliable_group_reader_qos(),
                    None,
                    StatusMask::default(),
                )
                .unwrap()
        })
        .collect();

    for reader in &readers {
        wait_until_matched(reader);
    }
    wait_for_writer_match_count(&data_writer, 2);

    // Each sample goes out as a DATA_FRAG burst on the group, with the heartbeat on its last
    // fragment, so every member reassembles it from the same datagrams.
    for index in 0..3 {
        data_writer
            .write(&LargeData { index, data: vec![7; 256 * 1024] }, InstanceHandle::NIL)
            .unwrap();
    }

    for (position, reader) in readers.iter().enumerate() {
        let mut indices: Vec<i32> = Vec::new();

        for _ in 0..60 {
            let samples = reader
                .take(
                    16,
                    &[SampleStateKind::ANY_SAMPLE_STATE],
                    &[ViewStateKind::ANY_VIEW_STATE],
                    &[InstanceStateKind::ANY_INSTANCE_STATE],
                )
                .unwrap_or_default();

            indices.extend(samples.iter().filter_map(|sample| sample.data().ok().map(|d| d.index)));

            if indices.len() >= 3 {
                break;
            }

            std::thread::sleep(std::time::Duration::from_millis(50));
        }

        assert_eq!(
            indices,
            vec![0, 1, 2],
            "group member {} must receive every fragmented sample",
            position
        );
    }

    cleanup(factory, vec![writer_participant, reader_participant]);
}

/// BestEffort has no unicast repair, so a fragmented sample reaches a group member only if the
/// group send itself carries every fragment. A single oversized DATA would be refused by the
/// socket and the sample lost outright.
#[test]
fn best_effort_fragmented_samples_reach_every_group_member_over_multicast_alone() {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();

    let writer_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let reader_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();

    let writer_topic = writer_participant
        .create_topic::<LargeData>(
            "multicast_large_best_effort_topic",
            "LargeData",
            TopicQos::default(),
            None,
            StatusMask::default(),
        )
        .unwrap();
    let reader_topic = reader_participant
        .create_topic::<LargeData>(
            "multicast_large_best_effort_topic",
            "LargeData",
            TopicQos::default(),
            None,
            StatusMask::default(),
        )
        .unwrap();

    let publisher = writer_participant
        .create_publisher(PublisherQos::default(), None, StatusMask::default())
        .unwrap();
    let data_writer = publisher
        .create_datawriter::<LargeData>(
            &writer_topic,
            best_effort_writer_qos(),
            None,
            StatusMask::default(),
        )
        .unwrap();

    let readers: Vec<DataReader<LargeData>> = (0..2)
        .map(|_| {
            let subscriber = reader_participant
                .create_subscriber(SubscriberQos::default(), None, StatusMask::default())
                .unwrap();
            subscriber
                .create_datareader::<LargeData>(
                    &reader_topic,
                    best_effort_reader_qos_on_group(GROUP_ADDRESS),
                    None,
                    StatusMask::default(),
                )
                .unwrap()
        })
        .collect();

    for reader in &readers {
        wait_until_matched(reader);
    }
    wait_for_writer_match_count(&data_writer, 2);

    for index in 0..3 {
        data_writer
            .write(&LargeData { index, data: vec![7; 256 * 1024] }, InstanceHandle::NIL)
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(50));
    }

    for (position, reader) in readers.iter().enumerate() {
        let mut indices: Vec<i32> = Vec::new();

        for _ in 0..60 {
            let samples = reader
                .take(
                    16,
                    &[SampleStateKind::ANY_SAMPLE_STATE],
                    &[ViewStateKind::ANY_VIEW_STATE],
                    &[InstanceStateKind::ANY_INSTANCE_STATE],
                )
                .unwrap_or_default();

            indices.extend(samples.iter().filter_map(|sample| sample.data().ok().map(|d| d.index)));

            if indices.len() >= 3 {
                break;
            }

            std::thread::sleep(std::time::Duration::from_millis(50));
        }

        assert_eq!(
            indices,
            vec![0, 1, 2],
            "BestEffort group member {} must receive every fragmented sample",
            position
        );
    }

    cleanup(factory, vec![writer_participant, reader_participant]);
}

fn topic_coherent() -> PresentationQosPolicy {
    PresentationQosPolicy {
        access_scope: PresentationQosAccessScopeKind::Topic,
        coherent_access: true,
        ordered_access: false,
    }
}

fn coherent_publisher_qos() -> PublisherQos {
    PublisherQos { presentation: topic_coherent(), ..Default::default() }
}

fn coherent_subscriber_qos() -> SubscriberQos {
    SubscriberQos { presentation: topic_coherent(), ..Default::default() }
}

fn transient_local_writer_qos() -> DataWriterQos {
    DataWriterQos {
        durability: DurabilityQosPolicy { kind: DurabilityQosPolicyKind::TransientLocal },
        ..reliable_writer_qos()
    }
}

fn transient_local_group_reader_qos() -> DataReaderQos {
    DataReaderQos {
        durability: DurabilityQosPolicy { kind: DurabilityQosPolicyKind::TransientLocal },
        ..reliable_group_reader_qos()
    }
}

/// Everything a Reader takes over `window`, without stopping early: the point is to see what
/// does NOT arrive as much as what does.
fn take_values_for(
    data_reader: &DataReader<KeyedDataType>,
    window: std::time::Duration,
) -> Vec<i16> {
    let deadline = std::time::Instant::now() + window;
    let mut values: Vec<i16> = Vec::new();
    while std::time::Instant::now() < deadline {
        let samples = data_reader
            .take(
                64,
                &[SampleStateKind::ANY_SAMPLE_STATE],
                &[ViewStateKind::ANY_VIEW_STATE],
                &[InstanceStateKind::ANY_INSTANCE_STATE],
            )
            .unwrap_or_default();
        values.extend(samples.iter().filter_map(|sample| sample.data().ok().map(|d| d.value)));
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    values
}

fn write_coherent_set(
    publisher: &int2dds::dcps::publication::publisher::Publisher,
    data_writer: &DataWriter<KeyedDataType>,
    members: &[(i16, i16)],
) {
    publisher.begin_coherent_changes().unwrap();
    for &(key, value) in members {
        data_writer.write(&KeyedDataType::new(key, value), InstanceHandle::NIL).unwrap();
    }
    publisher.end_coherent_changes().unwrap();
}

#[test]
fn a_coherent_set_completes_on_every_group_member_with_coherent_access() {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();

    let writer_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let first_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let second_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();

    let data_writer =
        create_datawriter(&writer_participant, coherent_publisher_qos(), reliable_writer_qos());
    let first_reader = create_datareader(
        &first_participant,
        coherent_subscriber_qos(),
        reliable_group_reader_qos(),
    );
    let second_reader = create_datareader(
        &second_participant,
        coherent_subscriber_qos(),
        reliable_group_reader_qos(),
    );

    wait_until_matched(&first_reader);
    wait_until_matched(&second_reader);
    wait_for_writer_match_count(&data_writer, 2);

    let publisher = data_writer.get_publisher().unwrap();

    // Two sets close back to back with nothing taken in between: both have to survive the group
    // send whole, and neither may borrow a member from the other.
    write_coherent_set(&publisher, &data_writer, &[(1, 10), (2, 20), (3, 30)]);
    write_coherent_set(&publisher, &data_writer, &[(4, 40), (5, 50)]);

    for (position, reader) in [&first_reader, &second_reader].into_iter().enumerate() {
        let mut values = take_values(reader, 5);
        values.sort_unstable();
        assert_eq!(
            values,
            vec![10, 20, 30, 40, 50],
            "group member {} must see both coherent sets, and nothing else",
            position
        );
    }

    // A third set stays invisible while it is open, then arrives in one piece.
    publisher.begin_coherent_changes().unwrap();
    for (key, value) in [(6, 60), (7, 70), (8, 80)] {
        data_writer.write(&KeyedDataType::new(key, value), InstanceHandle::NIL).unwrap();
    }

    for (position, reader) in [&first_reader, &second_reader].into_iter().enumerate() {
        let leaked = take_values_for(reader, std::time::Duration::from_millis(300));
        assert!(
            leaked.is_empty(),
            "group member {} must see nothing of a set that is still open, got {:?}",
            position,
            leaked
        );
    }

    publisher.end_coherent_changes().unwrap();

    for (position, reader) in [&first_reader, &second_reader].into_iter().enumerate() {
        let mut values = take_values(reader, 3);
        values.sort_unstable();
        assert_eq!(
            values,
            vec![60, 70, 80],
            "group member {} must see the set that closed last",
            position
        );
    }

    cleanup(factory, vec![writer_participant, first_participant, second_participant]);
}

#[test]
fn a_volatile_member_matched_mid_set_sees_none_of_that_set() {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();

    let writer_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let early_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let late_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();

    let data_writer =
        create_datawriter(&writer_participant, coherent_publisher_qos(), reliable_writer_qos());
    let early_reader = create_datareader(
        &early_participant,
        coherent_subscriber_qos(),
        reliable_group_reader_qos(),
    );
    wait_until_matched(&early_reader);
    wait_for_writer_match_count(&data_writer, 1);

    // The set opens with one member in the group. The late Reader then joins the same group
    // and is matched before the set's last member and end marker go out.
    let publisher = data_writer.get_publisher().unwrap();
    publisher.begin_coherent_changes().unwrap();
    for (key, value) in [(1, 10), (2, 20)] {
        data_writer.write(&KeyedDataType::new(key, value), InstanceHandle::NIL).unwrap();
    }

    let late_reader = create_datareader(
        &late_participant,
        coherent_subscriber_qos(),
        reliable_group_reader_qos(),
    );
    wait_until_matched(&late_reader);
    wait_for_writer_match_count(&data_writer, 2);

    data_writer.write(&KeyedDataType::new(3, 30), InstanceHandle::NIL).unwrap();
    publisher.end_coherent_changes().unwrap();

    let mut early_values = take_values(&early_reader, 3);
    early_values.sort_unstable();
    assert_eq!(early_values, vec![10, 20, 30], "the member present from the start sees the set");

    let leaked = take_values_for(&late_reader, std::time::Duration::from_millis(500));
    assert!(
        leaked.is_empty(),
        "a volatile Reader matched mid-set must see none of it, got {:?}",
        leaked
    );

    // A set that opens after the match proves the late Reader is served, not merely silent.
    publisher.begin_coherent_changes().unwrap();
    for (key, value) in [(4, 40), (5, 50)] {
        data_writer.write(&KeyedDataType::new(key, value), InstanceHandle::NIL).unwrap();
    }
    publisher.end_coherent_changes().unwrap();

    let mut late_values = take_values(&late_reader, 2);
    late_values.sort_unstable();
    assert_eq!(late_values, vec![40, 50], "the late Reader must see the next set whole");
    let mut early_values = take_values(&early_reader, 2);
    early_values.sort_unstable();
    assert_eq!(early_values, vec![40, 50]);

    cleanup(factory, vec![writer_participant, early_participant, late_participant]);
}

/// The volatile case above answers only half the question. With TRANSIENT_LOCAL the Writer keeps
/// its sets, so a Reader joining mid-set is served them from history over unicast while the group
/// keeps carrying whatever comes next.
#[test]
fn a_transient_local_member_matched_mid_set_is_served_the_earlier_sets() {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();

    let writer_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let early_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let late_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();

    let data_writer = create_datawriter(
        &writer_participant,
        coherent_publisher_qos(),
        transient_local_writer_qos(),
    );
    let early_reader = create_datareader(
        &early_participant,
        coherent_subscriber_qos(),
        transient_local_group_reader_qos(),
    );
    wait_until_matched(&early_reader);
    wait_for_writer_match_count(&data_writer, 1);

    let publisher = data_writer.get_publisher().unwrap();
    write_coherent_set(&publisher, &data_writer, &[(1, 10), (2, 20), (3, 30)]);
    write_coherent_set(&publisher, &data_writer, &[(4, 40), (5, 50)]);

    let mut early_values = take_values(&early_reader, 5);
    early_values.sort_unstable();
    assert_eq!(early_values, vec![10, 20, 30, 40, 50], "the early member sees both sets");

    // A third set opens, and the late Reader is matched before it closes.
    publisher.begin_coherent_changes().unwrap();
    for (key, value) in [(6, 60), (7, 70)] {
        data_writer.write(&KeyedDataType::new(key, value), InstanceHandle::NIL).unwrap();
    }

    let late_reader = create_datareader(
        &late_participant,
        coherent_subscriber_qos(),
        transient_local_group_reader_qos(),
    );
    wait_until_matched(&late_reader);
    wait_for_writer_match_count(&data_writer, 2);

    data_writer.write(&KeyedDataType::new(8, 80), InstanceHandle::NIL).unwrap();
    publisher.end_coherent_changes().unwrap();

    let mut late_values = take_values(&late_reader, 8);
    late_values.sort_unstable();
    assert_eq!(
        late_values,
        vec![10, 20, 30, 40, 50, 60, 70, 80],
        "a durable late joiner must get every closed set plus the set it was matched inside, each whole"
    );

    let mut early_values = take_values(&early_reader, 3);
    early_values.sort_unstable();
    assert_eq!(early_values, vec![60, 70, 80], "the early member still sees the last set whole");

    cleanup(factory, vec![writer_participant, early_participant, late_participant]);
}

/// A group address is a preference. A list with nothing usable and a list whose first usable
/// entry comes after a bad one both have to yield a working Reader.
#[test]
fn a_comma_separated_group_list_is_resolved_to_its_first_valid_entry() {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();

    let writer_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let reader_participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();

    let data_writer =
        create_datawriter(&writer_participant, PublisherQos::default(), reliable_writer_qos());
    // Nothing in this list is a multicast address, so this Reader stays on unicast.
    let unicast_only_reader = create_datareader(
        &reader_participant,
        SubscriberQos::default(),
        reader_qos_on_group("10.0.0.1, not an address"),
    );
    // The first entry is unusable; the second is the group the Reader joins.
    let listed_group_reader = create_datareader(
        &reader_participant,
        SubscriberQos::default(),
        reader_qos_on_group(&format!("10.0.0.1,{GROUP_ADDRESS}")),
    );

    wait_until_matched(&unicast_only_reader);
    wait_until_matched(&listed_group_reader);
    wait_for_writer_match_count(&data_writer, 2);

    for value in 1..=SAMPLE_COUNT {
        data_writer.write(&KeyedDataType::new(1, value), InstanceHandle::NIL).unwrap();
    }

    let expected: Vec<i16> = (1..=SAMPLE_COUNT).collect();
    assert_eq!(
        take_values(&unicast_only_reader, expected.len()),
        expected,
        "a Reader whose list names no valid group must still receive everything"
    );
    assert_eq!(
        take_values(&listed_group_reader, expected.len()),
        expected,
        "a Reader whose list starts with a bad entry must still receive everything"
    );

    cleanup(factory, vec![writer_participant, reader_participant]);
}

/// A transport that carries user data over TCP has no multicast to offer. The group address is
/// then ignored rather than refused, and the Reader is served over unicast like any other.
#[test]
fn a_group_reader_on_a_transport_without_multicast_falls_back_to_unicast() {
    const WRITER_PORT: u16 = 17420;
    const READER_PORT: u16 = 17421;

    // Two participants in one process cannot share a TCP listen port.
    let hybrid_participant = |bind_port: u16| {
        let mut property = PropertyQosPolicy::default();
        property.add_property("int2dds.transport", "hybrid", false);
        property.set_tcp_bind_port(bind_port);
        DomainParticipantQos { property, ..Default::default() }
    };

    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();
    let writer_participant = factory
        .create_participant(domain_id, hybrid_participant(WRITER_PORT), None, StatusMask::default())
        .unwrap();
    let reader_participant = factory
        .create_participant(domain_id, hybrid_participant(READER_PORT), None, StatusMask::default())
        .unwrap();

    let data_writer =
        create_datawriter(&writer_participant, PublisherQos::default(), reliable_writer_qos());
    let data_reader = create_datareader(
        &reader_participant,
        SubscriberQos::default(),
        reliable_group_reader_qos(),
    );

    wait_until_matched(&data_reader);
    wait_for_writer_match_count(&data_writer, 1);

    for value in 1..=SAMPLE_COUNT {
        data_writer.write(&KeyedDataType::new(1, value), InstanceHandle::NIL).unwrap();
    }

    let expected: Vec<i16> = (1..=SAMPLE_COUNT).collect();
    assert_eq!(
        take_values(&data_reader, expected.len()),
        expected,
        "the group address must be ignored on a transport without multicast"
    );

    cleanup(factory, vec![writer_participant, reader_participant]);
}

/// With multicast off a participant neither sends nor hears SPDP multicast, so it is pointed at
/// the SPDP unicast ports of the first few participants on this host. Naming the other side is
/// enough: the named participant answers over unicast.
fn participant_qos_with_multicast_off(domain_id: i32) -> DomainParticipantQos {
    const SPDP_UNICAST_PORT_BASE: i32 = 7400 + 10;
    let peers = (0..5)
        .map(|participant_id| {
            format!("127.0.0.1:{}", SPDP_UNICAST_PORT_BASE + 250 * domain_id + 2 * participant_id)
        })
        .collect::<Vec<_>>()
        .join(",");

    let mut property = PropertyQosPolicy::default();
    property.add_property(PROP_MULTICAST_ENABLED, "false", false);
    property.add_property("int2dds.initial_peers", peers, false);
    DomainParticipantQos { property, ..Default::default() }
}

fn assert_best_effort_group_reader_gets_every_sample(
    domain_id: i32,
    writer_participant_qos: DomainParticipantQos,
    reader_participant_qos: DomainParticipantQos,
    failure_message: &str,
) {
    let factory = DomainParticipantFactory::get_instance();
    let writer_participant = factory
        .create_participant(domain_id, writer_participant_qos, None, StatusMask::default())
        .unwrap();
    let reader_participant = factory
        .create_participant(domain_id, reader_participant_qos, None, StatusMask::default())
        .unwrap();

    let data_writer =
        create_datawriter(&writer_participant, PublisherQos::default(), best_effort_writer_qos());
    let data_reader = create_datareader(
        &reader_participant,
        SubscriberQos::default(),
        best_effort_reader_qos_on_group(GROUP_ADDRESS),
    );

    wait_until_matched(&data_reader);
    wait_for_writer_match_count(&data_writer, 1);

    for value in 1..=SAMPLE_COUNT {
        data_writer.write(&KeyedDataType::new(1, value), InstanceHandle::NIL).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(10));
    }

    let expected: Vec<i16> = (1..=SAMPLE_COUNT).collect();
    assert_eq!(take_values(&data_reader, expected.len()), expected, "{failure_message}");

    cleanup(factory, vec![writer_participant, reader_participant]);
}

/// BestEffort has no repair, so a group the reader advertises but never joined would lose every
/// sample. The reader must neither join nor advertise, and the writer must fall back to unicast.
#[test]
fn a_group_reader_whose_participant_has_multicast_off_receives_over_unicast() {
    let domain_id = next_domain_id();
    assert_best_effort_group_reader_gets_every_sample(
        domain_id,
        DomainParticipantQos::default(),
        participant_qos_with_multicast_off(domain_id),
        "a reader whose participant has multicast off must be served over unicast",
    );
}

#[test]
fn a_writer_whose_participant_has_multicast_off_serves_a_group_reader_over_unicast() {
    let domain_id = next_domain_id();
    assert_best_effort_group_reader_gets_every_sample(
        domain_id,
        participant_qos_with_multicast_off(domain_id),
        DomainParticipantQos::default(),
        "a writer whose participant has multicast off must serve a group reader over unicast",
    );
}
