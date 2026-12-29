//! A participant behind NAT runs no TCP listener and only dials out, yet samples
//! flow both ways with a participant that listens, in plain TCP and over TLS.

use std::time::Duration as StdDuration;

use crate::common::*;
use crate::tls_reload::{free_tcp_ports, reaches_reader, tls_node, Ca};
use int2dds::dcps::{
    core::time::Duration,
    domain::{domain_participant_factory::DomainParticipantFactory, qos::DomainParticipantQos},
    infrastructure::{
        qos_policy::{PropertyQosPolicy, ReliabilityQosPolicy, ReliabilityQosPolicyKind},
        status::StatusMask,
    },
    publication::qos::{DataWriterQos, PublisherQos},
    subscription::qos::{DataReaderQos, SubscriberQos},
};

fn listening_qos(port: u16) -> DomainParticipantQos {
    let mut property = PropertyQosPolicy::default();
    property.add_property("int2dds.transport", "tcp", false);
    property.set_tcp_bind_port(port);
    DomainParticipantQos { property, ..Default::default() }
}

fn dial_only_qos(listening_port: u16) -> DomainParticipantQos {
    let mut property = PropertyQosPolicy::default();
    property.add_property("int2dds.transport", "tcp", false);
    property.add_property("int2dds.initial_peers", format!("127.0.0.1:{listening_port}"), false);
    property.set_tcp_bind_port(-1);
    DomainParticipantQos { property, ..Default::default() }
}

/// The same pair over TLS, each with a certificate from one CA.
fn tls_qos(
    dir: &std::path::Path,
    listening_port: u16,
) -> (DomainParticipantQos, DomainParticipantQos) {
    let ca = Ca::new();
    let (mut listening, _) = tls_node(dir, &ca, "listening", 2, listening_port, 1);
    listening.property.remove_property("int2dds.initial_peers");
    let (mut dial_only, _) = tls_node(dir, &ca, "dial-only", 3, 0, listening_port);
    dial_only.property.set_tcp_bind_port(-1);
    (listening, dial_only)
}

fn samples_flow_with_a_dial_only_participant(dial_only_writes: bool, over_tls: bool) {
    let dir = tempfile::tempdir().unwrap();
    let (listening_port, _) = free_tcp_ports();
    let (listening_qos, dial_only_qos) = if over_tls {
        tls_qos(dir.path(), listening_port)
    } else {
        (listening_qos(listening_port), dial_only_qos(listening_port))
    };
    let domain_id = next_domain_id();
    let factory = DomainParticipantFactory::get_instance();
    let listening =
        factory.create_participant(domain_id, listening_qos, None, StatusMask::default()).unwrap();
    let dial_only =
        factory.create_participant(domain_id, dial_only_qos, None, StatusMask::default()).unwrap();
    let (writer_participant, reader_participant) =
        if dial_only_writes { (&dial_only, &listening) } else { (&listening, &dial_only) };

    let best_effort = ReliabilityQosPolicy {
        kind: ReliabilityQosPolicyKind::BestEffort,
        max_blocking_time: Duration { sec: 0, nanosec: 0 },
    };
    let data_writer = create_datawriter(
        writer_participant,
        PublisherQos::default(),
        DataWriterQos { reliability: best_effort, ..Default::default() },
    );
    let data_reader = create_datareader(
        reader_participant,
        SubscriberQos::default(),
        DataReaderQos { reliability: best_effort, ..Default::default() },
    );

    let flowed = reaches_reader(&data_writer, &data_reader, 1, StdDuration::from_secs(15));

    listening.delete_contained_entities().unwrap();
    dial_only.delete_contained_entities().unwrap();
    factory.delete_participant(listening).unwrap();
    factory.delete_participant(dial_only).unwrap();

    assert!(
        flowed,
        "no sample reached the reader (dial-only participant writes: {dial_only_writes}, \
         TLS: {over_tls})"
    );
}

#[test]
fn a_dial_only_writer_reaches_a_listening_reader() {
    samples_flow_with_a_dial_only_participant(true, false);
}

#[test]
fn a_listening_writer_reaches_a_dial_only_reader() {
    samples_flow_with_a_dial_only_participant(false, false);
}

#[test]
fn a_dial_only_writer_reaches_a_listening_reader_over_tls() {
    samples_flow_with_a_dial_only_participant(true, true);
}

#[test]
fn a_listening_writer_reaches_a_dial_only_reader_over_tls() {
    samples_flow_with_a_dial_only_participant(false, true);
}
