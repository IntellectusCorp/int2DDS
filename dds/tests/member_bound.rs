//! `#[dds(bound = N)]` holds on write, in XCDR1 and XCDR2: a writer rejects a member over its
//! bound whatever `try_construct` says, including through `Option`/`Box`, a parent struct, a
//! nested struct and the key paths (`register_instance`, `dispose`, `unregister_instance`).
//! Strings count bytes, wide strings UTF-16 code units, sequences and maps their elements.

mod common;

use std::collections::{BTreeMap, HashMap};

use common::*;
use int2dds::common::instance_handle::InstanceHandle;
use int2dds::dcps::{
    core::{error::DdsError, time::Duration},
    domain::{
        domain_participant::DomainParticipant,
        domain_participant_factory::DomainParticipantFactory, qos::DomainParticipantQos,
    },
    infrastructure::{
        qos_policy::{
            DataRepresentationId, DataRepresentationQosPolicy, HistoryQosPolicy,
            HistoryQosPolicyKind, ReliabilityQosPolicy, ReliabilityQosPolicyKind,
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
use int2dds::serialize::core::WString;
use int2dds::topic::{qos::TopicQos, type_support::DdsType};

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Final")]
struct Tag {
    #[dds(bound = 2)]
    code: String,
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Appendable")]
struct Base {
    #[dds(bound = 3)]
    base_name: String,
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Appendable")]
struct Bounded {
    #[dds(parent)]
    base: Base,
    #[dds(bound = 4)]
    name: String,
    #[dds(bound = 4)]
    wide: WString,
    #[dds(bound = 2)]
    values: Vec<u32>,
    #[dds(bound = 2)]
    tags: Vec<Tag>,
    #[dds(bound = 1)]
    hash: HashMap<u32, u32>,
    #[dds(bound = 1)]
    tree: BTreeMap<u32, u32>,
    #[dds(bound = 4)]
    opt: Option<String>,
    #[allow(clippy::box_collection)]
    #[dds(bound = 4, external)]
    boxed: Box<String>,
    #[dds(bound = 4, try_construct = "trim")]
    trimmed: String,
    #[dds(bound = 4, try_construct = "use_default")]
    defaulted: String,
    tag: Tag,
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Mutable")]
struct BoundedMutable {
    #[dds(bound = 4)]
    name: String,
    #[dds(bound = 4)]
    opt: Option<String>,
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Appendable")]
struct BoundedKey {
    #[dds(key, bound = 4)]
    id: String,
    value: u32,
}

fn tag(code: &str) -> Tag {
    Tag { code: code.into() }
}

fn bounded_at_limit() -> Bounded {
    Bounded {
        base: Base { base_name: "abc".into() },
        name: "abcd".into(),
        wide: WString::from("가나다라"),
        values: vec![1, 2],
        tags: vec![tag("ab"), tag("cd")],
        hash: HashMap::from([(1, 1)]),
        tree: BTreeMap::from([(1, 1)]),
        opt: Some("abcd".into()),
        boxed: Box::new("abcd".into()),
        trimmed: "abcd".into(),
        defaulted: "abcd".into(),
        tag: tag("ab"),
    }
}

type Mutation<T> = (&'static str, usize, usize, fn(&mut T));

fn bounded_over_limit() -> Vec<Mutation<Bounded>> {
    vec![
        ("base_name", 4, 3, |s| s.base.base_name = "abcd".into()),
        ("name", 5, 4, |s| s.name = "abcde".into()),
        ("name", 6, 4, |s| s.name = "가나".into()),
        ("wide", 5, 4, |s| s.wide = WString::from("가나다라마")),
        ("values", 3, 2, |s| s.values.push(3)),
        ("tags", 3, 2, |s| s.tags.push(tag("ef"))),
        ("hash", 2, 1, |s| _ = s.hash.insert(2, 2)),
        ("tree", 2, 1, |s| _ = s.tree.insert(2, 2)),
        ("opt", 5, 4, |s| s.opt = Some("abcde".into())),
        ("boxed", 5, 4, |s| *s.boxed = "abcde".into()),
        ("trimmed", 5, 4, |s| s.trimmed = "abcde".into()),
        ("defaulted", 5, 4, |s| s.defaulted = "abcde".into()),
        ("code", 3, 2, |s| s.tag.code = "abc".into()),
        ("code", 3, 2, |s| s.tags[1].code = "abc".into()),
    ]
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
            DataReaderQos {
                reliability,
                data_representation,
                history: HistoryQosPolicy {
                    kind: HistoryQosPolicyKind::KeepAll,
                    ..Default::default()
                },
                ..Default::default()
            },
            None,
            StatusMask::default(),
        )
        .unwrap();
    wait_for_writer_status(&writer, StatusMask::PUBLICATION_MATCHED, Duration::from_seconds(10))
        .unwrap();
    (participant, writer, reader)
}

fn receive_all<T: DdsType + Clone + std::fmt::Debug + 'static>(reader: &DataReader<T>) -> Vec<T> {
    wait_for_reader_status(reader, StatusMask::DATA_AVAILABLE, Duration::from_seconds(5)).unwrap();
    reader
        .take(
            100,
            &[SampleStateKind::ANY_SAMPLE_STATE],
            &[ViewStateKind::ANY_VIEW_STATE],
            &[InstanceStateKind::ANY_INSTANCE_STATE],
        )
        .unwrap()
        .iter()
        .filter_map(|s| s.data().ok())
        .collect()
}

fn teardown(participant: DomainParticipant) {
    participant.delete_contained_entities().unwrap();
    DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
}

/// `None` when `result` is the bound error for `field`, else what went wrong.
fn bound_error(
    result: Result<impl std::fmt::Debug, DdsError>,
    field: &str,
    len: usize,
    bound: usize,
) -> Option<String> {
    let expected = format!("'{field}' length {len} exceeds bound {bound}");
    match result {
        Err(DdsError::Error(msg)) if msg.contains(&expected) => None,
        other => Some(format!("{field} ({len} > {bound}): {other:?}")),
    }
}

/// Writes every over-limit mutation of `at_limit`, then `at_limit` itself: only the latter
/// reaches the reader.
fn reject_over_limit<T: DdsType + Clone + PartialEq + std::fmt::Debug + 'static>(
    type_name: &str,
    representation: DataRepresentationId,
    at_limit: T,
    over_limit: Vec<Mutation<T>>,
) {
    let (participant, writer, reader) = setup::<T>(type_name, representation);
    let mut failures = Vec::new();
    for (field, len, bound, mutate) in over_limit {
        let mut sample = at_limit.clone();
        mutate(&mut sample);
        failures.extend(bound_error(writer.write(&sample, InstanceHandle::NIL), field, len, bound));
    }
    writer.write(&at_limit, InstanceHandle::NIL).unwrap();
    assert_eq!(receive_all(&reader), vec![at_limit], "{representation:?}");
    teardown(participant);
    assert!(failures.is_empty(), "{representation:?}: {failures:#?}");
}

fn oversized_key_is_rejected(representation: DataRepresentationId) {
    let (participant, writer, reader) = setup::<BoundedKey>("BoundedKey", representation);
    let over = BoundedKey { id: "abcde".into(), value: 1 };
    let mut failures = Vec::new();
    let nil = InstanceHandle::NIL;
    failures.extend(bound_error(writer.register_instance(&over), "id", 5, 4));
    failures.extend(bound_error(writer.write(&over, nil), "id", 5, 4));
    failures.extend(bound_error(writer.dispose(&over, nil), "id", 5, 4));
    failures.extend(bound_error(writer.unregister_instance(&over, nil), "id", 5, 4));

    let at_limit = BoundedKey { id: "abcd".into(), value: 1 };
    writer.write(&at_limit, InstanceHandle::NIL).unwrap();
    assert_eq!(receive_all(&reader), vec![at_limit], "{representation:?}");
    teardown(participant);
    assert!(failures.is_empty(), "{representation:?}: {failures:#?}");
}

#[test]
fn over_bound_members_are_rejected_on_write_in_xcdr1() {
    reject_over_limit(
        "Bounded",
        DataRepresentationId::XcdrDataRepresentation,
        bounded_at_limit(),
        bounded_over_limit(),
    );
}

#[test]
fn over_bound_members_are_rejected_on_write_in_xcdr2() {
    reject_over_limit(
        "Bounded",
        DataRepresentationId::Xcdr2DataRepresentation,
        bounded_at_limit(),
        bounded_over_limit(),
    );
}

fn mutable_over_limit() -> Vec<Mutation<BoundedMutable>> {
    vec![
        ("name", 5, 4, |s| s.name = "abcde".into()),
        ("opt", 5, 4, |s| s.opt = Some("abcde".into())),
    ]
}

fn mutable_at_limit() -> BoundedMutable {
    BoundedMutable { name: "abcd".into(), opt: Some("abcd".into()) }
}

#[test]
fn over_bound_mutable_members_are_rejected_on_write_in_xcdr1() {
    reject_over_limit(
        "BoundedMutable",
        DataRepresentationId::XcdrDataRepresentation,
        mutable_at_limit(),
        mutable_over_limit(),
    );
}

#[test]
fn over_bound_mutable_members_are_rejected_on_write_in_xcdr2() {
    reject_over_limit(
        "BoundedMutable",
        DataRepresentationId::Xcdr2DataRepresentation,
        mutable_at_limit(),
        mutable_over_limit(),
    );
}

#[test]
fn over_bound_key_is_rejected_on_every_key_path_in_xcdr1() {
    oversized_key_is_rejected(DataRepresentationId::XcdrDataRepresentation);
}

#[test]
fn over_bound_key_is_rejected_on_every_key_path_in_xcdr2() {
    oversized_key_is_rejected(DataRepresentationId::Xcdr2DataRepresentation);
}
