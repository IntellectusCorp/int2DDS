//! `#[dds(bound = N)]` in XCDR1 and XCDR2, including through `Option`/`Box`, a parent struct and
//! a nested struct. A writer rejects a member over its bound whatever `try_construct` says, also
//! on the key paths (`register_instance`, `dispose`, `unregister_instance`). A reader applies
//! `try_construct`: `discard` rejects the sample, `use_default` resets the member and `trim` cuts
//! it to the bound, except a map, which is discarded. Strings count bytes, wide strings UTF-16
//! code units, sequences and maps their elements. A bound of 0 is unbounded.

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
use int2dds::serialize::{core::WString, xcdr::ExtensibilityKind};
use int2dds::topic::{
    qos::TopicQos,
    type_support::{DdsType, SerializationFormat, TypeSupport},
};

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

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Mutable")]
struct Lenient {
    #[dds(bound = 4, try_construct = "trim")]
    name: String,
    #[dds(bound = 4, try_construct = "trim")]
    wide: WString,
    #[dds(bound = 2, try_construct = "trim")]
    tags: Vec<Tag>,
    #[dds(bound = 4, try_construct = "trim")]
    opt: Option<String>,
    #[allow(clippy::box_collection)]
    #[dds(bound = 4, try_construct = "trim", external)]
    boxed: Box<String>,
    #[dds(bound = 4, try_construct = "use_default")]
    defaulted: Option<String>,
    #[dds(bound = 1, try_construct = "trim")]
    hash: HashMap<u32, u32>,
    #[dds(bound = 1, try_construct = "trim")]
    tree: BTreeMap<u32, u32>,
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Appendable")]
struct ZeroBound {
    #[dds(bound = 0)]
    name: String,
    #[dds(bound = 0)]
    wide: WString,
    #[dds(bound = 0)]
    values: Vec<u32>,
    #[dds(bound = 0)]
    hash: HashMap<u32, u32>,
}

// Unbounded twins with the same wire form, to send members over the bounds.

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Final")]
struct LooseTag {
    code: String,
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Appendable")]
struct LooseBase {
    base_name: String,
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Appendable")]
struct Loose {
    #[dds(parent)]
    base: LooseBase,
    name: String,
    wide: WString,
    values: Vec<u32>,
    tags: Vec<LooseTag>,
    hash: HashMap<u32, u32>,
    tree: BTreeMap<u32, u32>,
    opt: Option<String>,
    #[allow(clippy::box_collection)]
    #[dds(external)]
    boxed: Box<String>,
    trimmed: String,
    defaulted: String,
    tag: LooseTag,
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Mutable")]
struct LooseMutable {
    name: String,
    opt: Option<String>,
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Mutable")]
struct LooseLenient {
    name: String,
    wide: WString,
    tags: Vec<LooseTag>,
    opt: Option<String>,
    #[allow(clippy::box_collection)]
    #[dds(external)]
    boxed: Box<String>,
    defaulted: Option<String>,
    hash: HashMap<u32, u32>,
    tree: BTreeMap<u32, u32>,
}

fn loose_tags(tags: &[Tag]) -> Vec<LooseTag> {
    tags.iter().map(|t| LooseTag { code: t.code.clone() }).collect()
}

fn loosen(s: &Bounded) -> Loose {
    Loose {
        base: LooseBase { base_name: s.base.base_name.clone() },
        name: s.name.clone(),
        wide: s.wide.clone(),
        values: s.values.clone(),
        tags: loose_tags(&s.tags),
        hash: s.hash.clone(),
        tree: s.tree.clone(),
        opt: s.opt.clone(),
        boxed: s.boxed.clone(),
        trimmed: s.trimmed.clone(),
        defaulted: s.defaulted.clone(),
        tag: LooseTag { code: s.tag.code.clone() },
    }
}

fn loosen_mutable(s: &BoundedMutable) -> LooseMutable {
    LooseMutable { name: s.name.clone(), opt: s.opt.clone() }
}

fn loosen_lenient(s: &Lenient) -> LooseLenient {
    LooseLenient {
        name: s.name.clone(),
        wide: s.wide.clone(),
        tags: loose_tags(&s.tags),
        opt: s.opt.clone(),
        boxed: s.boxed.clone(),
        defaulted: s.defaulted.clone(),
        hash: s.hash.clone(),
        tree: s.tree.clone(),
    }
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

/// A sent sample and what the reader gets: the decoded sample, or a rejection whose error
/// contains the text.
type ReadCase<T> = (T, Result<T, String>);

fn payload<T: DdsType>(sample: &T, representation: DataRepresentationId) -> Vec<u8> {
    let support = T::TypeSupport::default();
    let format = match representation {
        DataRepresentationId::Xcdr2DataRepresentation => {
            let extensibility_kind = support.get_extensibility_kind();
            SerializationFormat::Xcdr {
                extensibility_kind,
                use_delimiters: extensibility_kind != ExtensibilityKind::Final,
            }
        }
        _ => SerializationFormat::Cdr,
    };
    support.serialize(sample, Some(&format)).unwrap().to_vec()
}

fn receive_one<T: DdsType>(reader: &DataReader<T>) -> Result<T, DdsError> {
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

/// Sends each case as the payload of its unbounded twin `loosen(sample)` and checks what the
/// reader of `T` decodes.
fn check_reads<T: DdsType + PartialEq, L: DdsType>(
    type_name: &str,
    representation: DataRepresentationId,
    loosen: fn(&T) -> L,
    cases: Vec<ReadCase<T>>,
) {
    let (participant, writer, reader) = setup::<T>(type_name, representation);
    let mut failures = Vec::new();
    for (sent, expected) in cases {
        writer.write_serialized(&payload(&loosen(&sent), representation), None).unwrap();
        let received = receive_one(&reader);
        let matched = match (&received, &expected) {
            (Ok(received), Ok(expected)) => received == expected,
            (Err(error), Err(text)) => format!("{error:?}").contains(text.as_str()),
            _ => false,
        };
        if !matched {
            failures.push(format!("expected {expected:?}, got {received:?}"));
        }
    }
    teardown(participant);
    assert!(failures.is_empty(), "{representation:?}: {failures:#?}");
}

/// `at_limit` decodes unchanged; each over-limit mutation of it decodes to `kept(field)`, or is
/// rejected when that is `None`.
fn over_limit_cases<T: Clone>(
    at_limit: &T,
    over_limit: Vec<Mutation<T>>,
    kept: impl Fn(&str) -> Option<T>,
) -> Vec<ReadCase<T>> {
    let mut cases = vec![(at_limit.clone(), Ok(at_limit.clone()))];
    for (field, len, bound, mutate) in over_limit {
        let mut sent = at_limit.clone();
        mutate(&mut sent);
        let expected =
            kept(field).ok_or_else(|| format!("'{field}' length {len} exceeds maximum {bound}"));
        cases.push((sent, expected));
    }
    cases
}

fn bounded_read_cases() -> Vec<ReadCase<Bounded>> {
    let at_limit = bounded_at_limit();
    let defaulted = Bounded { defaulted: String::new(), ..bounded_at_limit() };
    over_limit_cases(&at_limit, bounded_over_limit(), |field| match field {
        "trimmed" => Some(bounded_at_limit()),
        "defaulted" => Some(defaulted.clone()),
        _ => None,
    })
}

#[test]
fn over_bound_members_are_handled_on_read_in_xcdr1() {
    let representation = DataRepresentationId::XcdrDataRepresentation;
    check_reads("Bounded", representation, loosen, bounded_read_cases());
}

#[test]
fn over_bound_members_are_handled_on_read_in_xcdr2() {
    let representation = DataRepresentationId::Xcdr2DataRepresentation;
    check_reads("Bounded", representation, loosen, bounded_read_cases());
}

fn mutable_read_cases() -> Vec<ReadCase<BoundedMutable>> {
    over_limit_cases(&mutable_at_limit(), mutable_over_limit(), |_| None)
}

#[test]
fn over_bound_mutable_members_are_rejected_on_read_in_xcdr1() {
    let representation = DataRepresentationId::XcdrDataRepresentation;
    check_reads("BoundedMutable", representation, loosen_mutable, mutable_read_cases());
}

#[test]
fn over_bound_mutable_members_are_rejected_on_read_in_xcdr2() {
    let representation = DataRepresentationId::Xcdr2DataRepresentation;
    check_reads("BoundedMutable", representation, loosen_mutable, mutable_read_cases());
}

fn lenient_at_limit() -> Lenient {
    Lenient {
        name: "abcd".into(),
        wide: WString::from("가나다라"),
        tags: vec![tag("ab"), tag("cd")],
        opt: Some("abcd".into()),
        boxed: Box::new("abcd".into()),
        defaulted: Some("abcd".into()),
        hash: HashMap::from([(1, 1)]),
        tree: BTreeMap::from([(1, 1)]),
    }
}

fn lenient_read_cases() -> Vec<ReadCase<Lenient>> {
    let at_limit = lenient_at_limit();
    let over = Lenient {
        name: "a가나".into(),
        wide: WString::from("가나다라마"),
        tags: vec![tag("ab"), tag("cd"), tag("ef")],
        opt: Some("abcde".into()),
        boxed: Box::new("abcde".into()),
        defaulted: Some("abcde".into()),
        ..lenient_at_limit()
    };
    let trimmed = Lenient { name: "a가".into(), defaulted: None, ..lenient_at_limit() };
    let mut hash = lenient_at_limit();
    hash.hash.insert(2, 2);
    let mut tree = lenient_at_limit();
    tree.tree.insert(2, 2);
    vec![
        (at_limit.clone(), Ok(at_limit)),
        (over, Ok(trimmed)),
        (hash, Err("'hash' length 2 exceeds maximum 1".into())),
        (tree, Err("'tree' length 2 exceeds maximum 1".into())),
    ]
}

#[test]
fn try_construct_applies_on_read_in_xcdr1() {
    let representation = DataRepresentationId::XcdrDataRepresentation;
    check_reads("Lenient", representation, loosen_lenient, lenient_read_cases());
}

#[test]
fn try_construct_applies_on_read_in_xcdr2() {
    let representation = DataRepresentationId::Xcdr2DataRepresentation;
    check_reads("Lenient", representation, loosen_lenient, lenient_read_cases());
}

fn zero_bound_round_trips(representation: DataRepresentationId) {
    let (participant, writer, reader) = setup::<ZeroBound>("ZeroBound", representation);
    let sample = ZeroBound {
        name: "abcde".into(),
        wide: WString::from("가나다라마"),
        values: vec![1, 2, 3],
        hash: HashMap::from([(1, 1), (2, 2)]),
    };
    writer.write(&sample, InstanceHandle::NIL).unwrap();
    assert_eq!(receive_all(&reader), vec![sample], "{representation:?}");
    teardown(participant);
}

#[test]
fn zero_bound_is_unbounded_in_xcdr1() {
    zero_bound_round_trips(DataRepresentationId::XcdrDataRepresentation);
}

#[test]
fn zero_bound_is_unbounded_in_xcdr2() {
    zero_bound_round_trips(DataRepresentationId::Xcdr2DataRepresentation);
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Appendable")]
struct ZeroBoundKey {
    #[dds(key, bound = 0)]
    id: String,
    value: u32,
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Appendable")]
struct UnboundedKey {
    #[dds(key)]
    id: String,
    value: u32,
}

#[test]
fn zero_bound_key_has_the_unbounded_instance_handle() {
    let representation = DataRepresentationId::Xcdr2DataRepresentation;
    let (zero_participant, zero_writer, zero_reader) =
        setup::<ZeroBoundKey>("ZeroBoundKey", representation);
    let (plain_participant, plain_writer, plain_reader) =
        setup::<UnboundedKey>("UnboundedKey", representation);

    let zero = ZeroBoundKey { id: "abc".into(), value: 1 };
    let plain = UnboundedKey { id: "abc".into(), value: 1 };
    let zero_handle = zero_writer.register_instance(&zero).unwrap();
    let plain_handle = plain_writer.register_instance(&plain).unwrap();
    assert_eq!(zero_handle, plain_handle);

    zero_writer.write(&zero, zero_handle).unwrap();
    plain_writer.write(&plain, plain_handle).unwrap();
    assert_eq!(receive_all(&zero_reader), vec![zero]);
    assert_eq!(receive_all(&plain_reader), vec![plain]);
    teardown(zero_participant);
    teardown(plain_participant);
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Appendable")]
struct TrimKey {
    #[dds(key, bound = 2, try_construct = "trim")]
    id: String,
    value: u32,
}

#[derive(DdsType)]
#[dds_type(crate_path = "int2dds", extensibility = "Appendable")]
struct DefaultKey {
    #[dds(key, bound = 2, try_construct = "use_default")]
    id: String,
    value: u32,
}

/// A writer of `UnboundedKey` and a reader of `R` on one topic, in two participants.
fn setup_unbounded_writer<R: DdsType + Clone + std::fmt::Debug + 'static>(
    name: &str,
    representation: DataRepresentationId,
) -> (DomainParticipant, DomainParticipant, DataWriter<UnboundedKey>, DataReader<R>) {
    let domain_id = next_domain_id();
    let participant = || {
        DomainParticipantFactory::get_instance()
            .create_participant(
                domain_id,
                DomainParticipantQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap()
    };
    let (writer_participant, reader_participant) = (participant(), participant());
    let reliability = ReliabilityQosPolicy {
        kind: ReliabilityQosPolicyKind::Reliable,
        max_blocking_time: Duration { sec: 1, nanosec: 0 },
    };
    let data_representation = DataRepresentationQosPolicy { value: vec![representation] };
    let writer_topic = writer_participant
        .create_topic::<UnboundedKey>(name, name, TopicQos::default(), None, StatusMask::default())
        .unwrap();
    let writer = writer_participant
        .create_publisher(PublisherQos::default(), None, StatusMask::default())
        .unwrap()
        .create_datawriter::<UnboundedKey>(
            &writer_topic,
            DataWriterQos {
                reliability,
                data_representation: data_representation.clone(),
                ..Default::default()
            },
            None,
            StatusMask::default(),
        )
        .unwrap();
    let reader_topic = reader_participant
        .create_topic::<R>(name, name, TopicQos::default(), None, StatusMask::default())
        .unwrap();
    let reader = reader_participant
        .create_subscriber(SubscriberQos::default(), None, StatusMask::default())
        .unwrap()
        .create_datareader::<R>(
            &reader_topic,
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
    (writer_participant, reader_participant, writer, reader)
}

/// `INT2DDS_XTYPES_RTI_KEY_COMPAT` for one test: a reader then matches a writer whose key bound
/// is larger than its own.
struct RtiKeyCompat;

impl RtiKeyCompat {
    fn on() -> Self {
        int2dds::common::env::set_xtypes_rti_key_compat(true);
        Self
    }
}

impl Drop for RtiKeyCompat {
    fn drop(&mut self) {
        int2dds::common::env::set_xtypes_rti_key_compat(false);
    }
}

/// An over-bound key the reader's `try_construct` keeps: the sample and the dispose that follow
/// reach one instance, both with the writer's KeyHash and, when a writer sends none, through the
/// handle the reader derives from each payload.
fn over_bound_key_reaches_one_instance<R>(name: &str, expected: R)
where
    R: DdsType + Clone + PartialEq + std::fmt::Debug + 'static,
{
    let _key_compat = RtiKeyCompat::on();
    let sent = UnboundedKey { id: "abc".into(), value: 1 };
    for representation in [
        DataRepresentationId::XcdrDataRepresentation,
        DataRepresentationId::Xcdr2DataRepresentation,
    ] {
        let (writer_participant, reader_participant, writer, reader) =
            setup_unbounded_writer::<R>(name, representation);
        let take = || {
            wait_for_reader_status(&reader, StatusMask::DATA_AVAILABLE, Duration::from_seconds(5))
                .unwrap();
            reader
                .take(
                    1,
                    &[SampleStateKind::ANY_SAMPLE_STATE],
                    &[ViewStateKind::ANY_VIEW_STATE],
                    &[InstanceStateKind::ANY_INSTANCE_STATE],
                )
                .unwrap()
                .remove(0)
        };

        writer.write(&sent, InstanceHandle::NIL).unwrap();
        let alive = take();
        assert_eq!(alive.data().unwrap(), expected, "{representation:?}");
        let handle = alive.sample_info().instance_handle;
        assert_ne!(handle, InstanceHandle::NIL, "{representation:?}");

        writer.dispose(&sent, InstanceHandle::NIL).unwrap();
        let disposed = take().sample_info();
        assert_eq!(disposed.instance_handle, handle, "{representation:?}");
        assert_eq!(
            disposed.instance_state,
            InstanceStateKind::NOT_ALIVE_DISPOSED_INSTANCE_STATE,
            "{representation:?}"
        );
        teardown(writer_participant);
        teardown(reader_participant);

        let writer_support = <UnboundedKey as DdsType>::TypeSupport::default();
        let reader_support = R::TypeSupport::default();
        let format = match representation {
            DataRepresentationId::Xcdr2DataRepresentation => SerializationFormat::Xcdr {
                extensibility_kind: ExtensibilityKind::Appendable,
                use_delimiters: true,
            },
            _ => SerializationFormat::Cdr,
        };
        let data = reader_support
            .deserialize(&writer_support.serialize(&sent, Some(&format)).unwrap(), Some(&format))
            .unwrap();
        let key = reader_support
            .deserialize_key_payload(&writer_support.serialize_key_payload(&sent, &format).unwrap())
            .unwrap();
        let from_data = reader_support.compute_key(&*data);
        assert_ne!(from_data, InstanceHandle::NIL, "{representation:?}");
        assert_eq!(reader_support.compute_key(&*key), from_data, "{representation:?}");
    }
}

#[test]
fn trimmed_key_reaches_one_instance() {
    over_bound_key_reaches_one_instance("TrimKey", TrimKey { id: "ab".into(), value: 1 });
}

#[test]
fn defaulted_key_reaches_one_instance() {
    over_bound_key_reaches_one_instance("DefaultKey", DefaultKey { id: String::new(), value: 1 });
}
