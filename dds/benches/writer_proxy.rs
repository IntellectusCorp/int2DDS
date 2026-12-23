//! Times `WriterProxy` on fixed sequences of RTPS messages. Every run of a case is a new process.
//! Arguments: `--count` (instructions, needs valgrind), `--memory` (bytes), part of a case name.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    collections::HashMap,
    hint::black_box,
    process::Command,
    sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering::Relaxed},
    time::{Duration, Instant},
};

use int2dds::bench_support::WriterProxyBench;

/// Number of samples the writer sends in most cases.
const SAMPLES: i64 = 10_000;
/// Number of sequence numbers one GAP or HEARTBEAT covers in the `*_1048576` cases.
const WIDE_RANGE: i64 = 1 << 20;

/// Number of functions `--count` prints for each case.
const LISTED_FUNCTIONS: usize = 12;
/// Number of characters of a function name that `--count` prints.
const FUNCTION_NAME_WIDTH: usize = 120;

/// First argument of a process that this benchmark starts: runs one case once and prints its
/// time.
const ONE_CASE_TIME: &str = "--one-case-time";
/// Like `ONE_CASE_TIME`, but prints the allocated bytes.
const ONE_CASE_MEMORY: &str = "--one-case-memory";
/// Like `ONE_CASE_TIME`, but prints nothing. `--count` runs it under valgrind.
const ONE_CASE_ONCE: &str = "--one-case-once";

static IS_COUNTING_MEMORY: AtomicBool = AtomicBool::new(false);
static ALLOCATED_BYTES: AtomicIsize = AtomicIsize::new(0);
static PEAK_ALLOCATED_BYTES: AtomicIsize = AtomicIsize::new(0);
static ALLOCATION_COUNT: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

/// The system allocator. Updates the counters above while `IS_COUNTING_MEMORY` is set.
struct CountingAllocator;

impl CountingAllocator {
    fn record_allocation(size_change: isize) {
        if IS_COUNTING_MEMORY.load(Relaxed) {
            ALLOCATION_COUNT.fetch_add(1, Relaxed);
            let allocated = ALLOCATED_BYTES.fetch_add(size_change, Relaxed) + size_change;
            PEAK_ALLOCATED_BYTES.fetch_max(allocated, Relaxed);
        }
    }
}

// SAFETY: every call is forwarded to `System` with the caller's arguments.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        Self::record_allocation(layout.size() as isize);
        System.alloc(layout)
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        Self::record_allocation(new_size as isize - layout.size() as isize);
        System.realloc(pointer, layout, new_size)
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        if IS_COUNTING_MEMORY.load(Relaxed) {
            ALLOCATED_BYTES.fetch_sub(layout.size() as isize, Relaxed);
        }
        System.dealloc(pointer, layout)
    }
}

struct Case {
    name: &'static str,
    /// Number of messages `receive` processes.
    messages: usize,
    /// Number of runs for the time measurement. `--count` and `--memory` run the case once.
    repeats: usize,
    /// Processes messages before `receive`, outside the measurement.
    prepare: fn(&mut WriterProxyBench),
    /// Processes the measured messages.
    receive: fn(&mut WriterProxyBench),
}

fn nothing(_: &mut WriterProxyBench) {}

fn announce_all(proxy: &mut WriterProxyBench) {
    proxy.receive_heartbeat(1, SAMPLES);
}

fn receive_all(proxy: &mut WriterProxyBench) {
    for seq_num in 1..=SAMPLES {
        proxy.receive_data(seq_num);
    }
}

fn announce_all_and_receive_odd(proxy: &mut WriterProxyBench) {
    announce_all(proxy);
    receive_odd(proxy);
}

fn receive_odd(proxy: &mut WriterProxyBench) {
    for seq_num in (1..=SAMPLES).step_by(2) {
        proxy.receive_data(seq_num);
    }
}

fn receive_all_but_first(proxy: &mut WriterProxyBench) {
    for seq_num in 2..=SAMPLES {
        proxy.receive_data(seq_num);
    }
}

fn receive_fragmented(proxy: &mut WriterProxyBench, samples: i64, fragments: u32) {
    for seq_num in 1..=samples {
        for fragment in 1..=fragments {
            proxy.receive_fragment(seq_num, fragment, fragments);
        }
        proxy.receive_data(seq_num);
    }
}

/// Processes 10000 samples of 4 DATA_FRAGs in blocks of 16. In each block 4 samples lose all
/// fragments and 4 lose the last one. The timer runs `requests` times before they arrive.
fn receive_fragmented_with_loss(proxy: &mut WriterProxyBench, requests: usize) {
    for first_sn in (1..=SAMPLES).step_by(16) {
        let last_sn = first_sn + 15;

        for seq_num in first_sn..=last_sn {
            let received_fragments = match seq_num % 4 {
                2 => 0,
                3 => 3,
                _ => 4,
            };
            for fragment in 1..=received_fragments {
                proxy.receive_fragment(seq_num, fragment, 4);
            }
            if received_fragments == 4 {
                proxy.receive_data(seq_num);
            }
        }

        black_box(proxy.receive_heartbeat(first_sn, last_sn));
        for _ in 0..requests {
            black_box(proxy.fire_nackfrag_timer(last_sn, Duration::ZERO));
        }

        // The requested fragments arrive.
        for seq_num in first_sn..=last_sn {
            let first_lost_fragment = match seq_num % 4 {
                2 => 1,
                3 => 4,
                _ => continue,
            };
            for fragment in first_lost_fragment..=4 {
                proxy.receive_fragment(seq_num, fragment, 4);
            }
            proxy.receive_data(seq_num);
        }

        black_box(proxy.fire_nackfrag_timer(last_sn, Duration::ZERO));
    }
}

/// Processes DATA and then a HEARTBEAT for each sample. The HEARTBEAT announces the last `kept`
/// samples.
fn receive_data_and_heartbeats(proxy: &mut WriterProxyBench, kept: i64) {
    for seq_num in 1..=SAMPLES {
        proxy.receive_data(seq_num);
        black_box(proxy.receive_heartbeat((seq_num - kept + 1).max(1), seq_num));
    }
}

/// Returns `bitmap_base` + 1, + 3, + 5 and so on, 128 numbers.
fn separate_numbers(bitmap_base: i64) -> [i64; 128] {
    std::array::from_fn(|i| bitmap_base + 1 + 2 * i as i64)
}

const CASES: &[Case] = &[
    // DATA 1 to 10000 arrive in order. No HEARTBEAT arrives.
    Case {
        name: "data_in_order",
        messages: 10_000,
        repeats: 101,
        prepare: nothing,
        receive: receive_all,
    },
    // HEARTBEAT(1, 10000) arrives first, then DATA 1 to 10000 arrive in order.
    Case {
        name: "data_in_order_after_heartbeat",
        messages: 10_000,
        repeats: 101,
        prepare: announce_all,
        receive: receive_all,
    },
    // After HEARTBEAT(1, 10000), only the odd-numbered DATA arrive. The even-numbered are lost.
    Case {
        name: "data_every_other_lost",
        messages: 5_000,
        repeats: 101,
        prepare: announce_all,
        receive: receive_odd,
    },
    // The even-numbered DATA that `data_every_other_lost` lost arrive as retransmissions.
    Case {
        name: "data_every_other_repaired",
        messages: 5_000,
        repeats: 101,
        prepare: announce_all_and_receive_odd,
        receive: |proxy| {
            for seq_num in (2..=SAMPLES).step_by(2) {
                proxy.receive_data(seq_num);
            }
        },
    },
    // DATA arrive from 10000 down to 1. No sample is delivered until DATA 1 arrives.
    Case {
        name: "data_reversed",
        messages: 10_000,
        repeats: 101,
        prepare: nothing,
        receive: |proxy| {
            for seq_num in (1..=SAMPLES).rev() {
                proxy.receive_data(seq_num);
            }
        },
    },
    // 10000 samples arrive in order, each as 4 DATA_FRAGs.
    Case {
        name: "fragments_4_per_sample",
        messages: 40_000,
        repeats: 51,
        prepare: nothing,
        receive: |proxy| receive_fragmented(proxy, SAMPLES, 4),
    },
    // 1000 samples arrive in order, each as 64 DATA_FRAGs.
    Case {
        name: "fragments_64_per_sample",
        messages: 64_000,
        repeats: 51,
        prepare: nothing,
        receive: |proxy| receive_fragmented(proxy, 1_000, 64),
    },
    // 10000 samples of 4 DATA_FRAGs arrive. Half of them lose fragments, which arrive after
    // the NACK_FRAG timer has requested them once.
    Case {
        name: "fragments_lost_requested_once",
        messages: 41_875,
        repeats: 51,
        prepare: nothing,
        receive: |proxy| receive_fragmented_with_loss(proxy, 1),
    },
    // Like `fragments_lost_requested_once`, but the timer requests them 3 times.
    Case {
        name: "fragments_lost_requested_3_times",
        messages: 43_125,
        repeats: 51,
        prepare: nothing,
        receive: |proxy| receive_fragmented_with_loss(proxy, 3),
    },
    // 10000 GAPs arrive in order. Each declares one sequence number irrelevant.
    Case {
        name: "gap_one_number_each",
        messages: 10_000,
        repeats: 101,
        prepare: nothing,
        receive: |proxy| {
            for seq_num in 1..=SAMPLES {
                proxy.receive_gap(seq_num, seq_num + 1, &[]);
            }
        },
    },
    // One GAP declares the sequence numbers 1 to 10000 irrelevant.
    Case {
        name: "gap_range_10000",
        messages: 1,
        repeats: 101,
        prepare: nothing,
        receive: |proxy| {
            proxy.receive_gap(1, SAMPLES + 1, &[]);
        },
    },
    // One GAP declares the sequence numbers 1 to 1048576 irrelevant.
    Case {
        name: "gap_range_1048576",
        messages: 1,
        repeats: 11,
        prepare: nothing,
        receive: |proxy| {
            proxy.receive_gap(1, WIDE_RANGE + 1, &[]);
        },
    },
    // One GAP declares 128 sequence numbers irrelevant that are not consecutive: 3, 5, 7 up to 257.
    Case {
        name: "gap_128_separate_numbers",
        messages: 1,
        repeats: 1_001,
        prepare: nothing,
        receive: |proxy| {
            proxy.receive_gap(2, 2, &separate_numbers(2));
        },
    },
    // 2000 HEARTBEATs arrive: (1, 1), (1, 2) up to (1, 2000). No DATA arrives.
    Case {
        name: "heartbeat_last_grows",
        messages: 2_000,
        repeats: 11,
        prepare: nothing,
        receive: |proxy| {
            for last_sn in 1..=2_000 {
                black_box(proxy.receive_heartbeat(1, last_sn));
            }
        },
    },
    // One HEARTBEAT(1, 10000) arrives. No DATA has arrived.
    Case {
        name: "heartbeat_range_10000",
        messages: 1,
        repeats: 101,
        prepare: nothing,
        receive: |proxy| {
            black_box(proxy.receive_heartbeat(1, SAMPLES));
        },
    },
    // One HEARTBEAT(1, 1048576) arrives. No DATA has arrived.
    Case {
        name: "heartbeat_range_1048576",
        messages: 1,
        repeats: 11,
        prepare: nothing,
        receive: |proxy| {
            black_box(proxy.receive_heartbeat(1, WIDE_RANGE));
        },
    },
    // HEARTBEAT(1, 10000) arrives 100 times after DATA 1 to 10000 have all arrived.
    Case {
        name: "heartbeat_repeated_all_received",
        messages: 100,
        repeats: 51,
        prepare: receive_all,
        receive: |proxy| {
            for _ in 0..100 {
                black_box(proxy.receive_heartbeat(1, SAMPLES));
            }
        },
    },
    // HEARTBEAT(1, 10000) arrives 20 times while the even-numbered DATA are still missing.
    Case {
        name: "heartbeat_repeated_every_other_lost",
        messages: 20,
        repeats: 21,
        prepare: announce_all_and_receive_odd,
        receive: |proxy| {
            for _ in 0..20 {
                black_box(proxy.receive_heartbeat(1, SAMPLES));
            }
        },
    },
    // DATA 1 to 10000 arrive in order, each followed by a HEARTBEAT for the last 10 samples:
    // HEARTBEAT(n - 9, n) after DATA n.
    Case {
        name: "data_and_heartbeat_writer_keeps_10",
        messages: 20_000,
        repeats: 51,
        prepare: nothing,
        receive: |proxy| receive_data_and_heartbeats(proxy, 10),
    },
    // DATA 1 to 10000 arrive in order, each followed by a HEARTBEAT for the last 1000 samples:
    // HEARTBEAT(n - 999, n) after DATA n.
    Case {
        name: "data_and_heartbeat_writer_keeps_1000",
        messages: 20_000,
        repeats: 11,
        prepare: nothing,
        receive: |proxy| receive_data_and_heartbeats(proxy, 1_000),
    },
    // After HEARTBEAT(1, 10000), DATA 2 to 10000 arrive in order. DATA 1 is lost.
    Case {
        name: "data_first_lost",
        messages: 9_999,
        repeats: 101,
        prepare: announce_all,
        receive: receive_all_but_first,
    },
    // The DATA 1 that `data_first_lost` lost arrives. All 10000 samples are delivered at once.
    Case {
        name: "data_first_repaired",
        messages: 1,
        repeats: 101,
        prepare: |proxy| {
            announce_all(proxy);
            receive_all_but_first(proxy);
        },
        receive: |proxy| {
            proxy.receive_data(1);
        },
    },
    // After HEARTBEAT(1, 10000), DATA arrive in order. DATA 100, 200 up to 10000 are lost.
    Case {
        name: "data_every_100th_lost",
        messages: 9_900,
        repeats: 101,
        prepare: announce_all,
        receive: |proxy| {
            for seq_num in (1..=SAMPLES).filter(|seq_num| seq_num % 100 != 0) {
                proxy.receive_data(seq_num);
            }
        },
    },
    // DATA 1 to 10006 arrive once each, out of order: 7919, 5831, 3743 and so on.
    Case {
        name: "data_scattered_10006",
        messages: 10_006,
        repeats: 31,
        prepare: nothing,
        receive: |proxy| {
            for i in 1..10_007 {
                proxy.receive_data(i * 7_919 % 10_007);
            }
        },
    },
    // DATA 1 to 100002 arrive once each, out of order: 48271, 96542, 44810 and so on.
    Case {
        name: "data_scattered_100002",
        messages: 100_002,
        repeats: 11,
        prepare: nothing,
        receive: |proxy| {
            for i in 1..100_003 {
                proxy.receive_data(i * 48_271 % 100_003);
            }
        },
    },
    // 400 GAPs like the one in `gap_128_separate_numbers` arrive out of order. Each covers its own
    // 256 sequence numbers.
    Case {
        name: "gap_128_separate_numbers_scattered_400",
        messages: 400,
        repeats: 11,
        prepare: nothing,
        receive: |proxy| {
            for i in 1..401 {
                let bitmap_base = 2 + (i * 149 % 401) * 256;
                proxy.receive_gap(bitmap_base, bitmap_base, &separate_numbers(bitmap_base));
            }
        },
    },
];

fn main() {
    // Drop the `--bench` argument that `cargo bench` passes.
    let arguments: Vec<String> = std::env::args().skip(1).filter(|a| a != "--bench").collect();

    // A process started by this benchmark measures the one case it is given.
    if let [mode, name] = arguments.as_slice() {
        if let Some(case) = CASES.iter().find(|case| case.name == name) {
            match mode.as_str() {
                ONE_CASE_TIME => return print_time_of_one_run(case),
                ONE_CASE_MEMORY => return measure_memory(case),
                ONE_CASE_ONCE => return drop(run_once(case)),
                _ => {}
            }
        }
    }

    let has_argument = |name: &str| arguments.iter().any(|argument| argument == name);
    let name_part = arguments.iter().find(|argument| !argument.starts_with("--"));
    let selected: Vec<&Case> = CASES
        .iter()
        .filter(|case| name_part.is_none_or(|part| case.name.contains(part.as_str())))
        .collect();
    assert!(!selected.is_empty(), "no case name contains {name_part:?}");

    if has_argument("--count") {
        count_instructions(&selected);
    } else if has_argument("--memory") {
        println!(
            "{:<40} {:>9} {:>14} {:>14} {:>12} {:>9}",
            "case (bytes)", "messages", "after", "peak", "allocations", "stored"
        );
        run_each_case_in_new_process(&selected, ONE_CASE_MEMORY);
    } else {
        println!(
            "{:<40} {:>9} {:>7} {:>12} {:>12} {:>12} {:>12} {:>9}",
            "case (ns per message)",
            "messages",
            "repeats",
            "min",
            "median",
            "mean",
            "max",
            "stored"
        );
        for case in selected {
            measure_time(case);
        }
    }
}

/// Runs this executable once for each case, with `mode` and the case name as arguments.
fn run_each_case_in_new_process(cases: &[&Case], mode: &str) {
    let executable = std::env::current_exe().expect("path of this benchmark");

    for case in cases {
        let status = Command::new(&executable)
            .args([mode, case.name])
            .status()
            .expect("start this benchmark again");
        assert!(status.success(), "case {} failed", case.name);
    }
}

/// Runs `case.prepare`, then returns how long `case.receive` took and the `WriterProxyBench`.
fn run_once(case: &Case) -> (Duration, WriterProxyBench) {
    let mut proxy = WriterProxyBench::new();
    (case.prepare)(&mut proxy);

    let start = Instant::now();
    receive_measured_messages(case, &mut proxy);

    (start.elapsed(), proxy)
}

/// Runs the measured messages. `count_instructions` selects this function by name.
#[inline(never)]
fn receive_measured_messages(case: &Case, proxy: &mut WriterProxyBench) {
    (case.receive)(proxy);
}

/// Runs `case` once and prints the measured nanoseconds and the stored entry count.
fn print_time_of_one_run(case: &Case) {
    let (elapsed, proxy) = run_once(case);

    println!("{} {}", elapsed.as_nanos(), proxy.stored_entry_count());
}

/// Runs `case` once in each of `case.repeats` new processes and prints the time per message.
fn measure_time(case: &Case) {
    let executable = std::env::current_exe().expect("path of this benchmark");
    let mut nanoseconds = Vec::with_capacity(case.repeats);
    let mut stored = String::new();
    for _ in 0..case.repeats {
        let output = Command::new(&executable)
            .args([ONE_CASE_TIME, case.name])
            .output()
            .expect("start this benchmark again");
        assert!(output.status.success(), "case {} failed", case.name);

        let printed = String::from_utf8(output.stdout).expect("text output");
        let mut fields = printed.split_whitespace();
        let run_nanoseconds: f64 =
            fields.next().and_then(|field| field.parse().ok()).expect("nanoseconds of one run");
        nanoseconds.push(run_nanoseconds / case.messages as f64);
        stored = fields.next().expect("stored entry count").to_string();
    }
    nanoseconds.sort_by(f64::total_cmp);
    let mean = nanoseconds.iter().sum::<f64>() / nanoseconds.len() as f64;

    println!(
        "{:<40} {:>9} {:>7} {:>12.1} {:>12.1} {:>12.1} {:>12.1} {:>9}",
        case.name,
        case.messages,
        case.repeats,
        nanoseconds[0],
        nanoseconds[nanoseconds.len() / 2],
        mean,
        nanoseconds[nanoseconds.len() - 1],
        stored
    );
}

/// Runs `case` once and prints the bytes allocated after it, at its peak, and the allocations.
fn measure_memory(case: &Case) {
    IS_COUNTING_MEMORY.store(true, Relaxed);
    let mut proxy = WriterProxyBench::new();
    (case.prepare)(&mut proxy);

    PEAK_ALLOCATED_BYTES.store(ALLOCATED_BYTES.load(Relaxed), Relaxed);
    ALLOCATION_COUNT.store(0, Relaxed);
    receive_measured_messages(case, &mut proxy);
    IS_COUNTING_MEMORY.store(false, Relaxed);

    println!(
        "{:<40} {:>9} {:>14} {:>14} {:>12} {:>9}",
        case.name,
        case.messages,
        ALLOCATED_BYTES.load(Relaxed),
        PEAK_ALLOCATED_BYTES.load(Relaxed),
        ALLOCATION_COUNT.load(Relaxed),
        proxy.stored_entry_count()
    );
}

/// Runs each case once under valgrind and prints the instructions each function executed inside
/// `receive_measured_messages`.
fn count_instructions(cases: &[&Case]) {
    let executable = std::env::current_exe().expect("path of this benchmark");

    for case in cases {
        let profile_path = std::env::temp_dir().join(format!(
            "writer_proxy_{}_{}.callgrind",
            case.name,
            std::process::id()
        ));
        let output = Command::new("valgrind")
            .args(["--tool=callgrind", "--compress-strings=no", "--compress-pos=no"])
            .arg("--toggle-collect=*receive_measured_messages*")
            .arg(format!("--callgrind-out-file={}", profile_path.display()))
            .arg(&executable)
            .args([ONE_CASE_ONCE, case.name])
            .output()
            .expect("valgrind must be installed for --count");
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));

        let profile = std::fs::read_to_string(&profile_path).expect("callgrind output");
        std::fs::remove_file(&profile_path).expect("remove callgrind output");
        print_counts(case, &read_function_counts(&profile));
    }
}

#[derive(Default)]
struct FunctionCount {
    calls: u64,
    /// Instructions executed in the function, excluding the functions it calls.
    instructions: u64,
}

/// Reads the calls and instructions of each function from the text of a callgrind output file.
fn read_function_counts(profile: &str) -> HashMap<&str, FunctionCount> {
    let mut counts: HashMap<&str, FunctionCount> = HashMap::new();
    let mut function = "";
    let mut called_function = "";
    let mut is_cost_of_call = false;

    for line in profile.lines() {
        if let Some(name) = line.strip_prefix("fn=") {
            function = name;
        } else if let Some(name) = line.strip_prefix("cfn=") {
            called_function = name;
        } else if let Some(call) = line.strip_prefix("calls=") {
            let calls = call.split(' ').next().and_then(|n| n.parse().ok()).unwrap_or(0);
            counts.entry(called_function).or_default().calls += calls;
            is_cost_of_call = true;
        } else if line.starts_with(|c: char| c.is_ascii_digit()) {
            // The line after `calls=` is the cost of the called function.
            if !is_cost_of_call {
                let cost = line.split(' ').nth(1).and_then(|n| n.parse().ok()).unwrap_or(0);
                counts.entry(function).or_default().instructions += cost;
            }
            is_cost_of_call = false;
        }
    }

    counts
}

/// Prints the total of `case` and its `LISTED_FUNCTIONS` functions with the most instructions.
fn print_counts(case: &Case, counts: &HashMap<&str, FunctionCount>) {
    let total: u64 = counts.values().map(|count| count.instructions).sum();
    println!(
        "\n{}: {} messages, {} instructions, {:.1} per message",
        case.name,
        case.messages,
        total,
        total as f64 / case.messages as f64
    );
    println!("  {:>12} {:>14} {:>6}  function", "calls", "instructions", "share");

    let mut functions: Vec<_> = counts.iter().collect();
    functions.sort_by_key(|(name, count)| (std::cmp::Reverse(count.instructions), **name));
    for (name, count) in functions.into_iter().take(LISTED_FUNCTIONS) {
        println!(
            "  {:>12} {:>14} {:>5.1}%  {}",
            count.calls,
            count.instructions,
            count.instructions as f64 * 100.0 / total as f64,
            demangle_function_name(name)
        );
    }
}

/// Converts a compiled symbol name to a Rust path of at most `FUNCTION_NAME_WIDTH` characters.
/// Returns the symbol name if `c++filt` is missing.
fn demangle_function_name(symbol: &str) -> String {
    let symbol = symbol.split(".llvm.").next().unwrap_or(symbol);
    let Ok(output) = Command::new("c++filt").arg(symbol).output() else {
        return symbol.to_string();
    };

    // Remove the crate hash, which is printed as `[1060c8c4cf6ce774]`.
    let path = String::from_utf8_lossy(&output.stdout);
    let name: String = path
        .trim()
        .split('[')
        .map(|part| part.split_once(']').map_or(part, |(_, rest)| rest))
        .collect();

    name.chars().take(FUNCTION_NAME_WIDTH).collect()
}
