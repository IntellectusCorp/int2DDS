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
                HistoryQosPolicyKind, ReliabilityQosPolicy, ReliabilityQosPolicyKind,
                ResourceLimitsQosPolicy, WriterDataLifecycleQosPolicy,
            },
            status::StatusMask,
        },
        publication::qos::{DataWriterQos, PublisherQos},
        subscription::{
            qos::{DataReaderQos, SubscriberQos},
            sample_info::{InstanceStateKind, SampleStateKind, ViewStateKind},
        },
    },
};

fn reliable() -> ReliabilityQosPolicy {
    ReliabilityQosPolicy {
        kind: ReliabilityQosPolicyKind::Reliable,
        max_blocking_time: Duration { sec: 0, nanosec: 100_000_000 },
    }
}

fn keep_last_10() -> HistoryQosPolicy {
    HistoryQosPolicy { kind: HistoryQosPolicyKind::KeepLast(10), ..Default::default() }
}

fn writer_qos(durability: DurabilityQosPolicyKind, max_instances: i32) -> DataWriterQos {
    DataWriterQos {
        reliability: reliable(),
        history: keep_last_10(),
        durability: DurabilityQosPolicy { kind: durability },
        resource_limits: ResourceLimitsQosPolicy { max_instances, ..Default::default() },
        writer_data_lifecycle: WriterDataLifecycleQosPolicy {
            autodispose_unregistered_instances: false,
        },
        ..Default::default()
    }
}

fn write_then_unregister(
    data_writer: &int2dds::dcps::publication::data_writer::DataWriter<KeyedDataType>,
    key: i16,
    value: i16,
) {
    let sample = KeyedDataType::new(key, value);
    data_writer.write(&sample, InstanceHandle::NIL).unwrap();
    data_writer.unregister_instance(&sample, InstanceHandle::NIL).unwrap();
}

// Values a transient-local reliable reader receives when it joins after the writes.
fn late_joiner_values(participant: &DomainParticipant) -> Vec<i16> {
    let reader_qos = DataReaderQos {
        reliability: reliable(),
        history: keep_last_10(),
        durability: DurabilityQosPolicy { kind: DurabilityQosPolicyKind::TransientLocal },
        ..Default::default()
    };
    let data_reader = create_datareader(participant, SubscriberQos::default(), reader_qos);
    wait_for_reader_status(
        &data_reader,
        StatusMask::SUBSCRIPTION_MATCHED,
        Duration::from_seconds(1),
    )
    .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(500));

    let samples = data_reader
        .take(
            100,
            &[SampleStateKind::ANY_SAMPLE_STATE],
            &[ViewStateKind::ANY_VIEW_STATE],
            &[InstanceStateKind::ANY_INSTANCE_STATE],
        )
        .unwrap_or_default();
    let mut values: Vec<i16> =
        samples.iter().filter_map(|sample| sample.data().ok().map(|data| data.value)).collect();
    values.sort_unstable();
    values
}

#[test]
fn transient_local_writer_keeps_an_unregistered_instance_for_a_late_joiner() {
    let factory = DomainParticipantFactory::get_instance();
    let participant = factory
        .create_participant(
            next_domain_id(),
            DomainParticipantQos::default(),
            None,
            StatusMask::default(),
        )
        .unwrap();
    let data_writer = create_datawriter(
        &participant,
        PublisherQos::default(),
        writer_qos(DurabilityQosPolicyKind::TransientLocal, 2),
    );

    write_then_unregister(&data_writer, 1, 10);

    assert_eq!(late_joiner_values(&participant), vec![10]);
    // The first reader's acknowledgment must not drop the instance either.
    assert_eq!(late_joiner_values(&participant), vec![10]);

    participant.delete_contained_entities().unwrap();
    factory.delete_participant(participant).unwrap();
}

#[test]
fn transient_local_writer_replaces_the_oldest_unregistered_instance_at_max_instances() {
    let factory = DomainParticipantFactory::get_instance();
    let participant = factory
        .create_participant(
            next_domain_id(),
            DomainParticipantQos::default(),
            None,
            StatusMask::default(),
        )
        .unwrap();
    let data_writer = create_datawriter(
        &participant,
        PublisherQos::default(),
        writer_qos(DurabilityQosPolicyKind::TransientLocal, 2),
    );

    write_then_unregister(&data_writer, 1, 10);
    write_then_unregister(&data_writer, 2, 20);
    data_writer.write(&KeyedDataType::new(3, 30), InstanceHandle::NIL).unwrap();

    assert_eq!(late_joiner_values(&participant), vec![20, 30]);

    participant.delete_contained_entities().unwrap();
    factory.delete_participant(participant).unwrap();
}

#[test]
fn volatile_writer_reclaims_unregistered_instances() {
    let factory = DomainParticipantFactory::get_instance();
    let participant = factory
        .create_participant(
            next_domain_id(),
            DomainParticipantQos::default(),
            None,
            StatusMask::default(),
        )
        .unwrap();
    let data_writer = create_datawriter(
        &participant,
        PublisherQos::default(),
        writer_qos(DurabilityQosPolicyKind::Volatile, 2),
    );

    for key in 0..20 {
        write_then_unregister(&data_writer, key, key);
    }

    participant.delete_contained_entities().unwrap();
    factory.delete_participant(participant).unwrap();
}
