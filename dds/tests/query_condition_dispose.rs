mod common;

use common::*;
use int2dds::{
    common::instance_handle::InstanceHandle,
    dcps::{
        core::{error::DdsError, time::Duration},
        domain::{domain_participant_factory::DomainParticipantFactory, qos::DomainParticipantQos},
        infrastructure::{
            qos_policy::{
                HistoryQosPolicy, HistoryQosPolicyKind, LivelinessQosPolicy,
                LivelinessQosPolicyKind, WriterDataLifecycleQosPolicy,
            },
            status::StatusMask,
        },
        publication::qos::{DataWriterQos, PublisherQos},
        subscription::{
            data_reader::DataReader,
            qos::{DataReaderQos, SubscriberQos},
            sample_info::{InstanceStateKind, SampleStateKind, ViewStateKind},
        },
        topic::{qos::TopicQos, type_support::DdsType},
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

#[test]
fn order_by_sorts_across_dispose() {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();
    let participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let keep_last_10 =
        || HistoryQosPolicy { kind: HistoryQosPolicyKind::KeepLast(10), ..Default::default() };
    let writer = create_datawriter(
        &participant,
        PublisherQos::default(),
        DataWriterQos { history: keep_last_10(), ..Default::default() },
    );
    let reader = create_datareader(
        &participant,
        SubscriberQos::default(),
        DataReaderQos { history: keep_last_10(), ..Default::default() },
    );
    let qc = reader
        .create_querycondition(
            &[SampleStateKind::ANY_SAMPLE_STATE],
            &[ViewStateKind::ANY_VIEW_STATE],
            &[InstanceStateKind::ANY_INSTANCE_STATE],
            "value > %0 ORDER BY value",
            vec!["0".to_string()],
        )
        .unwrap();

    wait_for_reader_status(&reader, StatusMask::SUBSCRIPTION_MATCHED, Duration::from_seconds(1))
        .unwrap();
    wait_for_writer_status(&writer, StatusMask::PUBLICATION_MATCHED, Duration::from_seconds(1))
        .unwrap();

    writer.write(&KeyedDataType { key: 1, value: 20 }, InstanceHandle::NIL).unwrap();
    writer.dispose(&KeyedDataType { key: 1, value: 20 }, InstanceHandle::NIL).unwrap();
    writer.write(&KeyedDataType { key: 1, value: 10 }, InstanceHandle::NIL).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(500));

    let samples = reader.read_w_condition(10, qc.clone()).unwrap();
    let values: Vec<i16> = samples.iter().map(|sample| sample.data().unwrap().value).collect();
    assert_eq!(values, [10, 20]);

    participant.delete_contained_entities().unwrap();
    factory.delete_participant(participant).unwrap();
}

#[test]
fn query_condition_leaves_no_writers_notification() {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();
    let participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let manual_300ms = || LivelinessQosPolicy {
        kind: LivelinessQosPolicyKind::ManualByTopic,
        lease_duration: Duration::from_millis(300),
    };
    let writer = create_datawriter(
        &participant,
        PublisherQos::default(),
        DataWriterQos {
            writer_data_lifecycle: WriterDataLifecycleQosPolicy {
                autodispose_unregistered_instances: false,
            },
            liveliness: manual_300ms(),
            ..Default::default()
        },
    );
    let reader = create_datareader(
        &participant,
        SubscriberQos::default(),
        DataReaderQos { liveliness: manual_300ms(), ..Default::default() },
    );
    let any = (
        [SampleStateKind::ANY_SAMPLE_STATE],
        [ViewStateKind::ANY_VIEW_STATE],
        [InstanceStateKind::ANY_INSTANCE_STATE],
    );
    let qc = reader
        .create_querycondition(&any.0, &any.1, &any.2, "value > %0", vec!["999".to_string()])
        .unwrap();

    wait_for_reader_status(&reader, StatusMask::SUBSCRIPTION_MATCHED, Duration::from_seconds(1))
        .unwrap();
    wait_for_writer_status(&writer, StatusMask::PUBLICATION_MATCHED, Duration::from_seconds(1))
        .unwrap();
    wait_for_reader_status(&reader, StatusMask::LIVELINESS_CHANGED, Duration::from_seconds(1))
        .unwrap();
    assert_eq!(reader.get_liveliness_changed_status().unwrap().alive_count(), 1);

    writer.write(&KeyedDataType { key: 1, value: 1 }, InstanceHandle::NIL).unwrap();
    wait_for_reader_status(&reader, StatusMask::DATA_AVAILABLE, Duration::from_seconds(1)).unwrap();
    assert_eq!(reader.take(10, &any.0, &any.1, &any.2).unwrap().len(), 1);

    // The lease expires: the instance turns NOT_ALIVE_NO_WRITERS with an empty cache.
    wait_for_reader_status(&reader, StatusMask::LIVELINESS_CHANGED, Duration::from_seconds(1))
        .unwrap();
    assert_eq!(reader.get_liveliness_changed_status().unwrap().alive_count(), 0);

    assert_eq!(reader.take_w_condition(10, qc.clone()).err(), Some(DdsError::NoData));

    let notification = reader.take(10, &any.0, &any.1, &any.2).unwrap();
    assert_eq!(notification.len(), 1);
    assert!(!notification[0].sample_info().valid_data);

    participant.delete_contained_entities().unwrap();
    factory.delete_participant(participant).unwrap();
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Appendable")]
struct Reading {
    #[dds(key)]
    id: i16,
    level: f64,
}

#[test]
fn order_by_sorts_nan_last() {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();
    let participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let topic = participant
        .create_topic::<Reading>(
            "QueryConditionOrderByNan",
            "Reading",
            TopicQos::default(),
            None,
            StatusMask::default(),
        )
        .unwrap();
    let publisher =
        participant.create_publisher(PublisherQos::default(), None, StatusMask::default()).unwrap();
    let writer = publisher
        .create_datawriter::<Reading>(&topic, DataWriterQos::default(), None, StatusMask::default())
        .unwrap();
    let subscriber = participant
        .create_subscriber(SubscriberQos::default(), None, StatusMask::default())
        .unwrap();
    let reader = subscriber
        .create_datareader::<Reading>(&topic, DataReaderQos::default(), None, StatusMask::default())
        .unwrap();
    let qc = reader
        .create_querycondition(
            &[SampleStateKind::ANY_SAMPLE_STATE],
            &[ViewStateKind::ANY_VIEW_STATE],
            &[InstanceStateKind::ANY_INSTANCE_STATE],
            "id > %0 ORDER BY level",
            vec!["0".to_string()],
        )
        .unwrap();

    wait_for_reader_status(&reader, StatusMask::SUBSCRIPTION_MATCHED, Duration::from_seconds(1))
        .unwrap();
    wait_for_writer_status(&writer, StatusMask::PUBLICATION_MATCHED, Duration::from_seconds(1))
        .unwrap();

    writer.write(&Reading { id: 1, level: 3.0 }, InstanceHandle::NIL).unwrap();
    writer.write(&Reading { id: 2, level: f64::NAN }, InstanceHandle::NIL).unwrap();
    writer.write(&Reading { id: 3, level: 1.0 }, InstanceHandle::NIL).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(500));

    let samples = reader.read_w_condition(10, qc.clone()).unwrap();
    let ids: Vec<i16> = samples.iter().map(|sample| sample.data().unwrap().id).collect();
    assert_eq!(ids, [3, 1, 2]);

    participant.delete_contained_entities().unwrap();
    factory.delete_participant(participant).unwrap();
}

// Handles of the instances with a sample in the cache, in instance order, with their keys.
fn instances_in_order(reader: &DataReader<KeyedDataType>) -> Vec<(InstanceHandle, i16)> {
    let mut instances: Vec<(InstanceHandle, i16)> = reader
        .read(
            10,
            &[SampleStateKind::ANY_SAMPLE_STATE],
            &[ViewStateKind::ANY_VIEW_STATE],
            &[InstanceStateKind::ANY_INSTANCE_STATE],
        )
        .unwrap()
        .iter()
        .map(|sample| (sample.sample_info().instance_handle, sample.data().unwrap().key))
        .collect();
    instances.sort();
    instances
}

#[test]
fn next_instance_skips_unmatched_instance() {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();
    let participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let writer = create_datawriter(&participant, PublisherQos::default(), DataWriterQos::default());
    let reader =
        create_datareader(&participant, SubscriberQos::default(), DataReaderQos::default());
    let qc = reader
        .create_querycondition(
            &[SampleStateKind::ANY_SAMPLE_STATE],
            &[ViewStateKind::ANY_VIEW_STATE],
            &[InstanceStateKind::ANY_INSTANCE_STATE],
            "value > %0",
            vec!["999".to_string()],
        )
        .unwrap();

    wait_for_reader_status(&reader, StatusMask::SUBSCRIPTION_MATCHED, Duration::from_seconds(1))
        .unwrap();
    wait_for_writer_status(&writer, StatusMask::PUBLICATION_MATCHED, Duration::from_seconds(1))
        .unwrap();

    writer.write(&KeyedDataType { key: 1, value: 1 }, InstanceHandle::NIL).unwrap();
    writer.write(&KeyedDataType { key: 2, value: 1 }, InstanceHandle::NIL).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(500));
    let instances = instances_in_order(&reader);
    assert_eq!(instances.len(), 2);

    // Only the later instance gets a sample that is unread and that the query accepts.
    let later_key = instances[1].1;
    writer.write(&KeyedDataType { key: later_key, value: 1000 }, InstanceHandle::NIL).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(500));

    let unread = reader
        .read_next_instance(
            10,
            InstanceHandle::NIL,
            &[SampleStateKind::NOT_READ_SAMPLE_STATE],
            &[ViewStateKind::ANY_VIEW_STATE],
            &[InstanceStateKind::ANY_INSTANCE_STATE],
        )
        .unwrap();
    assert_eq!(unread.len(), 1);
    assert_eq!(unread[0].data().unwrap().key, later_key);

    let samples =
        reader.take_next_instance_w_condition(10, InstanceHandle::NIL, qc.clone()).unwrap();
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0].data().unwrap().key, later_key);

    participant.delete_contained_entities().unwrap();
    factory.delete_participant(participant).unwrap();
}

#[test]
fn next_instance_w_condition_skips_pending_notification() {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();
    let participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let manual_300ms = || LivelinessQosPolicy {
        kind: LivelinessQosPolicyKind::ManualByTopic,
        lease_duration: Duration::from_millis(300),
    };
    let writer = create_datawriter(
        &participant,
        PublisherQos::default(),
        DataWriterQos {
            writer_data_lifecycle: WriterDataLifecycleQosPolicy {
                autodispose_unregistered_instances: false,
            },
            liveliness: manual_300ms(),
            ..Default::default()
        },
    );
    let reader = create_datareader(
        &participant,
        SubscriberQos::default(),
        DataReaderQos { liveliness: manual_300ms(), ..Default::default() },
    );
    let any = (
        [SampleStateKind::ANY_SAMPLE_STATE],
        [ViewStateKind::ANY_VIEW_STATE],
        [InstanceStateKind::ANY_INSTANCE_STATE],
    );
    let qc = reader
        .create_querycondition(&any.0, &any.1, &any.2, "value > %0", vec!["999".to_string()])
        .unwrap();

    wait_for_reader_status(&reader, StatusMask::SUBSCRIPTION_MATCHED, Duration::from_seconds(1))
        .unwrap();
    wait_for_writer_status(&writer, StatusMask::PUBLICATION_MATCHED, Duration::from_seconds(1))
        .unwrap();

    writer.write(&KeyedDataType { key: 1, value: 1000 }, InstanceHandle::NIL).unwrap();
    writer.write(&KeyedDataType { key: 2, value: 1000 }, InstanceHandle::NIL).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(200));
    let instances = instances_in_order(&reader);
    assert_eq!(instances.len(), 2);

    // Empty the earlier instance, then let the lease expire: it keeps only the notification.
    let (earlier, (_, later_key)) = (instances[0].0, instances[1]);
    assert_eq!(reader.take_instance(10, earlier, &any.0, &any.1, &any.2).unwrap().len(), 1);
    std::thread::sleep(std::time::Duration::from_secs(1));
    assert_eq!(reader.get_liveliness_changed_status().unwrap().alive_count(), 0);

    let samples =
        reader.take_next_instance_w_condition(10, InstanceHandle::NIL, qc.clone()).unwrap();
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0].data().unwrap().key, later_key);

    let notification = reader.take_instance(10, earlier, &any.0, &any.1, &any.2).unwrap();
    assert_eq!(notification.len(), 1);
    assert!(!notification[0].sample_info().valid_data);

    participant.delete_contained_entities().unwrap();
    factory.delete_participant(participant).unwrap();
}
