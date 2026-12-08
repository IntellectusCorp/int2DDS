mod common;

use common::*;
use int2dds::{
    common::instance_handle::InstanceHandle,
    dcps::{
        core::time::Duration,
        domain::{domain_participant_factory::DomainParticipantFactory, qos::DomainParticipantQos},
        infrastructure::status::StatusMask,
        publication::qos::{DataWriterQos, PublisherQos},
        subscription::{
            qos::{DataReaderQos, SubscriberQos},
            sample_info::{InstanceStateKind, SampleStateKind, ViewStateKind},
        },
        topic::qos::TopicQos,
    },
};

#[test]
fn dispose_does_not_stop_later_conditions() {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();
    let participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let topic = participant
        .create_topic::<KeyedDataType>(
            "QueryConditionDispose",
            KeyedDataType::get_type_name(),
            TopicQos::default(),
            None,
            StatusMask::default(),
        )
        .unwrap();
    let publisher =
        participant.create_publisher(PublisherQos::default(), None, StatusMask::default()).unwrap();
    let writer = publisher
        .create_datawriter::<KeyedDataType>(
            &topic,
            DataWriterQos::default(),
            None,
            StatusMask::default(),
        )
        .unwrap();
    let subscriber = participant
        .create_subscriber(SubscriberQos::default(), None, StatusMask::default())
        .unwrap();
    let reader = subscriber
        .create_datareader::<KeyedDataType>(
            &topic,
            DataReaderQos::default(),
            None,
            StatusMask::default(),
        )
        .unwrap();

    let any = (
        [SampleStateKind::NOT_READ_SAMPLE_STATE],
        [ViewStateKind::ANY_VIEW_STATE],
        [InstanceStateKind::ANY_INSTANCE_STATE],
    );
    let qc = reader
        .create_querycondition(&any.0, &any.1, &any.2, "value > %0", vec!["0".to_string()])
        .unwrap();
    let rc = reader.create_readcondition(&any.0, &any.1, &any.2).unwrap();

    wait_for_reader_status(&reader, StatusMask::SUBSCRIPTION_MATCHED, Duration::from_seconds(1))
        .unwrap();
    wait_for_writer_status(&writer, StatusMask::PUBLICATION_MATCHED, Duration::from_seconds(1))
        .unwrap();

    let sample = KeyedDataType { key: 1, value: 1 };
    writer.write(&sample, InstanceHandle::NIL).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(500));
    assert_eq!(qc.get_trigger_value(), Ok(true));
    let taken = reader
        .take(
            10,
            &[SampleStateKind::ANY_SAMPLE_STATE],
            &[ViewStateKind::ANY_VIEW_STATE],
            &[InstanceStateKind::ANY_INSTANCE_STATE],
        )
        .unwrap();
    assert_eq!(taken.len(), 1);
    assert_eq!(rc.get_trigger_value(), Ok(false));

    writer.dispose(&sample, InstanceHandle::NIL).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(500));
    assert_eq!(qc.get_trigger_value(), Ok(false));
    assert_eq!(rc.get_trigger_value(), Ok(true));

    participant.delete_contained_entities().unwrap();
    factory.delete_participant(participant).unwrap();
}
