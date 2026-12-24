//! IDL `char` is Latin-1: a writer rejects any other character in every field position, and
//! Latin-1 values arrive intact, in both XCDR1 and XCDR2.

mod common;

use common::*;
use int2dds::common::instance_handle::InstanceHandle;
use int2dds::dcps::{
    core::time::Duration,
    domain::{domain_participant_factory::DomainParticipantFactory, qos::DomainParticipantQos},
    infrastructure::{
        qos_policy::{
            DataRepresentationId, DataRepresentationQosPolicy, ReliabilityQosPolicy,
            ReliabilityQosPolicyKind,
        },
        status::StatusMask,
    },
    publication::qos::{DataWriterQos, PublisherQos},
    subscription::{
        qos::{DataReaderQos, SubscriberQos},
        sample_info::{InstanceStateKind, SampleStateKind, ViewStateKind},
    },
};
use int2dds::topic::{qos::TopicQos, type_support::DdsType};

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Appendable")]
struct CharSample {
    scalar: char,
    top: Vec<char>,
    fixed: [char; 2],
    #[dds(optional)]
    opt: Option<Vec<char>>,
    nested: Vec<Vec<char>>,
}

fn latin1_sample() -> CharSample {
    CharSample {
        scalar: 'a',
        top: vec!['b', '\u{FF}'],
        fixed: ['c', '\u{E9}'],
        opt: Some(vec!['d']),
        nested: vec![vec!['e'], vec![]],
    }
}

fn round_trip_and_reject(representation: DataRepresentationId) {
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();
    let participant = factory
        .create_participant(domain_id, DomainParticipantQos::default(), None, StatusMask::default())
        .unwrap();
    let topic = participant
        .create_topic::<CharSample>(
            "CharLatin1Topic",
            "CharSample",
            TopicQos::default(),
            None,
            StatusMask::default(),
        )
        .unwrap();
    let data_representation = DataRepresentationQosPolicy { value: vec![representation] };
    let writer = participant
        .create_publisher(PublisherQos::default(), None, StatusMask::default())
        .unwrap()
        .create_datawriter::<CharSample>(
            &topic,
            DataWriterQos {
                reliability: ReliabilityQosPolicy {
                    kind: ReliabilityQosPolicyKind::Reliable,
                    max_blocking_time: Duration { sec: 1, nanosec: 0 },
                },
                data_representation: data_representation.clone(),
                ..Default::default()
            },
            None,
            StatusMask::default(),
        )
        .unwrap();
    let reader = participant
        .create_subscriber(SubscriberQos::default(), None, StatusMask::default())
        .unwrap()
        .create_datareader::<CharSample>(
            &topic,
            DataReaderQos { data_representation, ..Default::default() },
            None,
            StatusMask::default(),
        )
        .unwrap();
    wait_for_writer_status(&writer, StatusMask::PUBLICATION_MATCHED, Duration::from_seconds(10))
        .unwrap();

    writer.write(&latin1_sample(), InstanceHandle::NIL).unwrap();
    wait_for_reader_status(&reader, StatusMask::DATA_AVAILABLE, Duration::from_seconds(5)).unwrap();
    let received: Vec<CharSample> = reader
        .take(
            10,
            &[SampleStateKind::ANY_SAMPLE_STATE],
            &[ViewStateKind::ANY_VIEW_STATE],
            &[InstanceStateKind::ANY_INSTANCE_STATE],
        )
        .unwrap()
        .iter()
        .map(|s| s.data().unwrap())
        .collect();
    assert_eq!(received, vec![latin1_sample()]);

    for position in ["scalar", "top", "fixed", "opt", "nested"] {
        let mut sample = latin1_sample();
        match position {
            "scalar" => sample.scalar = '가',
            "top" => sample.top[1] = '가',
            "fixed" => sample.fixed[1] = '가',
            "opt" => sample.opt = Some(vec!['가']),
            _ => sample.nested[0][0] = '가',
        }
        assert!(
            writer.write(&sample, InstanceHandle::NIL).is_err(),
            "{representation:?}: non-Latin-1 char in `{position}` was written"
        );
    }

    participant.delete_contained_entities().unwrap();
    factory.delete_participant(participant).unwrap();
}

#[test]
fn char_outside_latin1_is_rejected_in_xcdr1() {
    round_trip_and_reject(DataRepresentationId::XcdrDataRepresentation);
}

#[test]
fn char_outside_latin1_is_rejected_in_xcdr2() {
    round_trip_and_reject(DataRepresentationId::Xcdr2DataRepresentation);
}
