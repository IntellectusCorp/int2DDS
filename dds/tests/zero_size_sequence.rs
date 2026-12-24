//! Sequence elements that take no bytes on the wire decode in XCDR1 and XCDR2. The input length
//! cannot bound them, so each sample has a 1 MiB budget for them, shared by all its sequences;
//! each such element costs `max(size_of::<T>(), 1)`. The budget limits only these elements, not
//! the total memory of a decode.

mod common;

use common::*;
use int2dds::common::instance_handle::InstanceHandle;
use int2dds::dcps::{
    core::{error::DdsResult, time::Duration},
    domain::{
        domain_participant::DomainParticipant,
        domain_participant_factory::DomainParticipantFactory, qos::DomainParticipantQos,
    },
    infrastructure::{
        qos_policy::{
            DataRepresentationId, DataRepresentationQosPolicy, ReliabilityQosPolicy,
            ReliabilityQosPolicyKind,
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
};
use int2dds::topic::{qos::TopicQos, type_support::DdsType};

const BUDGET: usize = 1 << 20;

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Final")]
struct Empty {}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Final")]
struct Hidden {
    #[dds(non_serialized)]
    pad: [u64; 32],
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Final")]
struct HiddenSeq {
    items: Vec<Hidden>,
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Final")]
struct Budgeted {
    empties: Vec<Empty>,
    nested: Vec<HiddenSeq>,
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Final")]
struct Padded {
    value: u8,
    #[dds(non_serialized)]
    pad: [u64; 32],
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Final")]
struct PaddedSeq {
    items: Vec<Padded>,
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Appendable")]
struct Point {
    x: u32,
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Final")]
struct PointSeq {
    items: Vec<Point>,
}

fn setup<T: DdsType + Clone + std::fmt::Debug + 'static>(
    type_name: &str,
    representation: DataRepresentationId,
) -> (DomainParticipant, DataWriter<T>, DataReader<T>) {
    let participant = DomainParticipantFactory::get_instance()
        .create_participant(
            next_domain_id(),
            DomainParticipantQos::default(),
            None,
            StatusMask::default(),
        )
        .unwrap();
    let topic = participant
        .create_topic::<T>(type_name, type_name, TopicQos::default(), None, StatusMask::default())
        .unwrap();
    let reliability = ReliabilityQosPolicy {
        kind: ReliabilityQosPolicyKind::Reliable,
        max_blocking_time: Duration { sec: 1, nanosec: 0 },
    };
    let data_representation = DataRepresentationQosPolicy { value: vec![representation] };
    let writer = participant
        .create_publisher(PublisherQos::default(), None, StatusMask::default())
        .unwrap()
        .create_datawriter::<T>(
            &topic,
            DataWriterQos {
                reliability,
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
        .create_datareader::<T>(
            &topic,
            DataReaderQos { reliability, data_representation, ..Default::default() },
            None,
            StatusMask::default(),
        )
        .unwrap();
    wait_for_writer_status(&writer, StatusMask::PUBLICATION_MATCHED, Duration::from_seconds(10))
        .unwrap();
    (participant, writer, reader)
}

fn receive<T: DdsType + Clone + std::fmt::Debug + 'static>(reader: &DataReader<T>) -> DdsResult<T> {
    wait_for_reader_status(reader, StatusMask::DATA_AVAILABLE, Duration::from_seconds(5)).unwrap();
    let samples = reader
        .take(
            1,
            &[SampleStateKind::ANY_SAMPLE_STATE],
            &[ViewStateKind::ANY_VIEW_STATE],
            &[InstanceStateKind::ANY_INSTANCE_STATE],
        )
        .unwrap();
    assert_eq!(samples.len(), 1);
    samples[0].data()
}

fn teardown(participant: DomainParticipant) {
    participant.delete_contained_entities().unwrap();
    DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
}

fn budget_is_shared_within_a_sample(representation: DataRepresentationId) {
    let (participant, writer, reader) = setup::<Budgeted>("Budgeted", representation);
    let half = BUDGET / 2;
    let quarter = BUDGET / 4 / std::mem::size_of::<Hidden>();
    let cases = [
        ("three empty elements", 3, vec![], true),
        ("siblings and nested at the budget", half, vec![quarter, quarter], true),
        ("same sample again", half, vec![quarter, quarter], true),
        ("siblings over the budget", half + 1, vec![quarter, quarter], false),
        ("nested at the budget", 0, vec![quarter; 4], true),
        ("nested over the budget", 0, vec![quarter, quarter, quarter, quarter + 1], false),
        ("one sequence at the budget after a rejection", BUDGET, vec![], true),
    ];
    let mut failures = Vec::new();
    for (case, empties, nested, accepted) in cases {
        let sample = Budgeted {
            empties: vec![Empty {}; empties],
            nested: nested
                .iter()
                .map(|&len| HiddenSeq { items: vec![Hidden { pad: [0; 32] }; len] })
                .collect(),
        };
        writer.write(&sample, InstanceHandle::NIL).unwrap();
        match receive(&reader) {
            Ok(received) => {
                let lens: Vec<usize> = received.nested.iter().map(|s| s.items.len()).collect();
                if !accepted || (received.empties.len(), lens) != (empties, nested) {
                    failures.push(format!("{case}: decoded"));
                }
            }
            Err(e) if accepted => failures.push(format!("{case}: rejected: {e:?}")),
            Err(_) => {}
        }
    }
    teardown(participant);
    assert!(failures.is_empty(), "{representation:?}: {failures:#?}");
}

fn elements_with_wire_data_are_not_charged(representation: DataRepresentationId) {
    let (participant, writer, reader) = setup::<PaddedSeq>("PaddedSeq", representation);
    let count = 2 * BUDGET / std::mem::size_of::<Padded>();
    let items = (0..count).map(|i| Padded { value: i as u8, pad: [0; 32] });
    let sample = PaddedSeq { items: items.collect() };
    writer.write(&sample, InstanceHandle::NIL).unwrap();
    assert_eq!(receive(&reader).unwrap(), sample, "{representation:?}");
    teardown(participant);
}

#[test]
fn zero_size_element_budget_is_shared_within_a_sample_in_xcdr1() {
    budget_is_shared_within_a_sample(DataRepresentationId::XcdrDataRepresentation);
}

#[test]
fn zero_size_element_budget_is_shared_within_a_sample_in_xcdr2() {
    budget_is_shared_within_a_sample(DataRepresentationId::Xcdr2DataRepresentation);
}

#[test]
fn elements_with_wire_data_are_not_charged_in_xcdr1() {
    elements_with_wire_data_are_not_charged(DataRepresentationId::XcdrDataRepresentation);
}

#[test]
fn elements_with_wire_data_are_not_charged_in_xcdr2() {
    elements_with_wire_data_are_not_charged(DataRepresentationId::Xcdr2DataRepresentation);
}

/// XCDR1 decodes an APPENDABLE element past the end of the sample as all members absent, so a
/// declared length with no element bytes behind it is charged to the budget.
#[test]
fn appendable_elements_past_end_exceed_budget_in_xcdr1() {
    let (participant, writer, reader) =
        setup::<PointSeq>("PointSeq", DataRepresentationId::XcdrDataRepresentation);
    let len = BUDGET / std::mem::size_of::<Point>() + 1;
    let mut payload = vec![0x00, 0x01, 0x00, 0x00];
    payload.extend_from_slice(&(len as u32).to_le_bytes());
    writer.write_serialized(&payload, None).unwrap();
    assert!(receive(&reader).is_err(), "absent appendable elements over the budget decoded");
    teardown(participant);
}
