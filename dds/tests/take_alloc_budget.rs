//! How many heap allocations one `take()` makes. The receive thread takes once per sample when a
//! listener reads on DATA_AVAILABLE, so every allocation here is paid per sample.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use common::*;
use int2dds::dcps::{
    core::time::Duration,
    domain::{domain_participant_factory::DomainParticipantFactory, qos::DomainParticipantQos},
    infrastructure::{
        qos_policy::{
            HistoryQosPolicy, HistoryQosPolicyKind, ReliabilityQosPolicy, ReliabilityQosPolicyKind,
        },
        status::StatusMask,
    },
    publication::qos::{DataWriterQos, PublisherQos},
    subscription::{
        qos::{DataReaderQos, SubscriberQos},
        sample_info::{InstanceStateKind, SampleStateKind, ViewStateKind},
    },
};

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

/// Counts allocations made by the current thread while `COUNTING` is set.
struct CountingAllocator;

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = ALLOCATIONS.try_with(|n| n.set(n.get() + 1));
            }
        });
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = ALLOCATIONS.try_with(|n| n.set(n.get() + 1));
            }
        });
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn counted<R>(f: impl FnOnce() -> R) -> (R, usize) {
    ALLOCATIONS.with(|n| n.set(0));
    COUNTING.with(|on| on.set(true));
    let result = f();
    COUNTING.with(|on| on.set(false));
    (result, ALLOCATIONS.with(|n| n.get()))
}

#[test]
fn a_one_sample_take_allocates_at_most_three_times() {
    let factory = DomainParticipantFactory::get_instance();
    let participant = factory
        .create_participant(
            next_domain_id(),
            DomainParticipantQos::default(),
            None,
            StatusMask::default(),
        )
        .unwrap();
    let history =
        HistoryQosPolicy { kind: HistoryQosPolicyKind::KeepLast(100), ..Default::default() };
    let writer = create_nokey_datawriter(
        &participant,
        PublisherQos::default(),
        DataWriterQos { history, ..Default::default() },
    );
    let reader = create_nokey_datareader(
        &participant,
        SubscriberQos::default(),
        DataReaderQos {
            history,
            // Reliable so a late sample cannot leave a counted take one short.
            reliability: ReliabilityQosPolicy {
                kind: ReliabilityQosPolicyKind::Reliable,
                max_blocking_time: Duration { sec: 0, nanosec: 100_000_000 },
            },
            ..Default::default()
        },
    );
    wait_for_reader_status(&reader, StatusMask::SUBSCRIPTION_MATCHED, Duration::from_seconds(2))
        .unwrap();

    let take = |expected: usize| {
        // Every sample is acknowledged by the reliable reader before the counted take, so it
        // sees exactly `expected` of them however late they arrive. Waiting with `read` would
        // mark them read and make the take pay for read-state bookkeeping a listener's take
        // never does.
        writer.wait_for_acknowledgments(Duration::from_seconds(5)).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let (samples, allocations) = counted(|| {
                reader.take(
                    100,
                    &[SampleStateKind::ANY_SAMPLE_STATE],
                    &[ViewStateKind::ANY_VIEW_STATE],
                    &[InstanceStateKind::ANY_INSTANCE_STATE],
                )
            });
            if let Ok(samples) = samples {
                if samples.len() == expected {
                    return allocations;
                }
                panic!("took {} samples, expected {expected}", samples.len());
            }
            assert!(std::time::Instant::now() < deadline, "no sample arrived");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    };

    // Warm up pools and lazily built state.
    writer
        .write(&NoKeyDataType::new(1), int2dds::common::instance_handle::InstanceHandle::NIL)
        .unwrap();
    take(1);

    writer
        .write(&NoKeyDataType::new(2), int2dds::common::instance_handle::InstanceHandle::NIL)
        .unwrap();
    let one = take(1);
    assert!(one <= 3, "a one-sample take allocated {one} times");

    for value in 0..10 {
        writer
            .write(
                &NoKeyDataType::new(value),
                int2dds::common::instance_handle::InstanceHandle::NIL,
            )
            .unwrap();
    }
    let ten = take(10);
    // Only the snapshot and result vectors may grow; nothing per sample.
    assert!(ten <= one + 4, "ten samples allocated {ten} times against {one} for one");
}
