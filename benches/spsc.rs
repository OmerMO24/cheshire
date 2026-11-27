//! SPSC queue benchmark suite.
//!
//! ```sh
//! cargo bench --bench spsc                              # consumer on cpu0, producer on cpu2
//! cargo bench --bench spsc -- 0 2                       # consumer cpu, producer cpu
//! cargo bench --bench spsc -- 0 2 --only ours,rtrb      # subset of queues
//! ```
//!
//! Pick two CPUs on *different physical cores* (not hyperthread siblings).
//! For stable numbers, use a fixed CPU frequency (performance governor,
//! turbo boost off) and keep the machine otherwise idle.
//!
//! # Method
//!
//! Every test runs once as an untimed warmup, then once timed. The producer
//! runs on the main thread, and the consumer on a second thread. Each thread
//! is pinned to its own core, and both start together from a spin barrier.
//!
//! * **Decoupled throughput**: capacity 2^21, 2M items. The queue never
//!   fills, so this measures each side's raw cost with plenty of slack.
//! * **Bounded throughput**: capacity 2^16, 50M items. The queue fills, so
//!   the two sides throttle each other.
//!
//!   Both throughput tests prefill 4096 items before timing starts (and drain
//!   them afterwards), so the consumer does not start out chasing an empty
//!   queue. Measuring the near-empty regime instead mostly measures how often
//!   the consumer catches up with the producer, not the queue itself.
//! * **RTT (warm)**: ping-pong over two queues, 2M round trips. Reports the
//!   mean round-trip time.
//! * **RTT percentiles**: the same ping-pong, but every round trip is timed
//!   individually with the TSC. Samples from all rounds are pooled. The
//!   timer's own overhead is measured and reported alongside.
//! * **RTT (cold)**: round trips striped across 262,144 queue pairs of
//!   capacity 8, so every operation touches cache-cold queue state.
//!
//! Queues run in a balanced Latin-square order: there are as many rounds as
//! queues, and each queue runs once in every position, so warm-up and drift
//! effects do not favour one queue. Results are reported as min / median /
//! max over the rounds.
//!
//! All queues go through the same harness loop, built on their non-blocking
//! `try_push` / `try_pop`. Spin loops use `spin_loop()` (`PAUSE` on x86).

#![allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::inline_always // timestamps must not become calls
)]

use std::collections::VecDeque;
use std::hint::spin_loop;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

const DECOUPLED_CAP: usize = 1 << 21;
const DECOUPLED_ITERS: u32 = 2_000_000;
const BOUNDED_CAP: usize = 1 << 16;
const BOUNDED_ITERS: u32 = 50_000_000;
const RTT_CAP: usize = 1 << 16;
const RTT_ITERS: u32 = 2_000_000;
const COLD_QUEUES: usize = 262_144;
const COLD_CAP: usize = 8;
const COLD_ROUNDS: u32 = 4;
const PREFILL: u32 = 4096;

// ---------------------------------------------------------------------------
// Queues under test
// ---------------------------------------------------------------------------

/// The minimal interface the harness needs from a queue.
trait Queue: 'static {
    const NAME: &'static str;
    type Tx: Send;
    type Rx: Send;
    fn new(capacity: usize) -> (Self::Tx, Self::Rx);
    fn try_push(tx: &mut Self::Tx, v: u32) -> bool;
    fn try_pop(rx: &mut Self::Rx) -> Option<u32>;
}

struct Ours;
impl Queue for Ours {
    const NAME: &'static str = "ours";
    type Tx = cheshire::Producer<u32>;
    type Rx = cheshire::Consumer<u32>;
    fn new(capacity: usize) -> (Self::Tx, Self::Rx) {
        cheshire::channel(capacity)
    }
    #[inline]
    fn try_push(tx: &mut Self::Tx, v: u32) -> bool {
        tx.try_push(v).is_ok()
    }
    #[inline]
    fn try_pop(rx: &mut Self::Rx) -> Option<u32> {
        rx.try_pop()
    }
}

struct Rtrb;
impl Queue for Rtrb {
    const NAME: &'static str = "rtrb";
    type Tx = rtrb::Producer<u32>;
    type Rx = rtrb::Consumer<u32>;
    fn new(capacity: usize) -> (Self::Tx, Self::Rx) {
        rtrb::RingBuffer::new(capacity)
    }
    #[inline]
    fn try_push(tx: &mut Self::Tx, v: u32) -> bool {
        tx.push(v).is_ok()
    }
    #[inline]
    fn try_pop(rx: &mut Self::Rx) -> Option<u32> {
        rx.pop().ok()
    }
}

/// `std::sync::mpsc::sync_channel`: the standard library's bounded channel
/// (multi-producer capable).
struct StdSync;
impl Queue for StdSync {
    const NAME: &'static str = "std-sync-channel";
    type Tx = mpsc::SyncSender<u32>;
    type Rx = mpsc::Receiver<u32>;
    fn new(capacity: usize) -> (Self::Tx, Self::Rx) {
        mpsc::sync_channel(capacity)
    }
    #[inline]
    fn try_push(tx: &mut Self::Tx, v: u32) -> bool {
        tx.try_send(v).is_ok()
    }
    #[inline]
    fn try_pop(rx: &mut Self::Rx) -> Option<u32> {
        rx.try_recv().ok()
    }
}

/// A `VecDeque` behind a `Mutex`: the naive baseline.
struct MutexDeque;
type Locked = Arc<(Mutex<VecDeque<u32>>, usize)>;
impl Queue for MutexDeque {
    const NAME: &'static str = "mutex-vecdeque";
    type Tx = Locked;
    type Rx = Locked;
    fn new(capacity: usize) -> (Self::Tx, Self::Rx) {
        let q = Arc::new((Mutex::new(VecDeque::with_capacity(capacity)), capacity));
        (Arc::clone(&q), q)
    }
    #[inline]
    fn try_push(tx: &mut Self::Tx, v: u32) -> bool {
        let mut g = tx.0.lock().unwrap();
        if g.len() == tx.1 {
            return false;
        }
        g.push_back(v);
        true
    }
    #[inline]
    fn try_pop(rx: &mut Self::Rx) -> Option<u32> {
        rx.0.lock().unwrap().pop_front()
    }
}

#[inline]
fn push<Q: Queue>(tx: &mut Q::Tx, v: u32) {
    while !Q::try_push(tx, v) {
        spin_loop();
    }
}

#[inline]
fn pop<Q: Queue>(rx: &mut Q::Rx) -> u32 {
    loop {
        if let Some(v) = Q::try_pop(rx) {
            return v;
        }
        spin_loop();
    }
}

/// Every received value is checked: a benchmark of a broken queue is worthless.
#[inline]
fn check(got: u32, want: u32) {
    assert!(got == want, "queue returned {got}, expected {want}");
}

// ---------------------------------------------------------------------------
// Timing
// ---------------------------------------------------------------------------

/// Cycle-accurate timestamps for the per-round-trip latency histogram.
#[cfg(target_arch = "x86_64")]
mod clock {
    use core::arch::x86_64::{__rdtscp, _mm_lfence, _rdtsc};

    /// `lfence; rdtsc; lfence`: earlier instructions retire before the read,
    /// and later ones do not start before it.
    #[inline(always)]
    pub fn start() -> u64 {
        // SAFETY: lfence and rdtsc are available on every x86-64 CPU.
        unsafe {
            _mm_lfence();
            let t = _rdtsc();
            _mm_lfence();
            t
        }
    }

    /// `rdtscp; lfence`: rdtscp waits for earlier instructions to finish.
    #[inline(always)]
    pub fn stop() -> u64 {
        let mut aux = 0;
        // SAFETY: rdtscp is available on every x86-64 CPU this benchmark
        // targets. `lscpu` lists it, and Linux uses it for vDSO getcpu.
        unsafe {
            let t = __rdtscp(&raw mut aux);
            _mm_lfence();
            t
        }
    }
}

/// Fallback: nanoseconds from a monotonic clock (coarser, higher overhead).
#[cfg(not(target_arch = "x86_64"))]
mod clock {
    use std::sync::OnceLock;
    use std::time::Instant;
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    #[inline(always)]
    pub fn start() -> u64 {
        EPOCH.get_or_init(Instant::now).elapsed().as_nanos() as u64
    }
    #[inline(always)]
    pub fn stop() -> u64 {
        start()
    }
}

/// Clock ticks per nanosecond, calibrated against `Instant` over 200 ms.
fn ticks_per_ns() -> f64 {
    let (t0, i0) = (clock::start(), Instant::now());
    while i0.elapsed() < Duration::from_millis(200) {
        spin_loop();
    }
    let (t1, ns) = (clock::stop(), i0.elapsed().as_nanos());
    (t1 - t0) as f64 / ns as f64
}

/// Median cost of an empty `start()`/`stop()` pair, in ticks.
fn timer_overhead_ticks() -> u64 {
    let mut v: Vec<u64> = (0..100_000)
        .map(|_| {
            let t0 = clock::start();
            clock::stop() - t0
        })
        .collect();
    v.sort_unstable();
    v[v.len() / 2]
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
struct Cpus {
    consumer: usize,
    producer: usize,
}

/// Pins the calling thread to `core`, best effort. Some platforms (macOS)
/// do not support pinning; the benchmark still runs, just noisier.
fn pin(core: usize) {
    static WARNED: AtomicBool = AtomicBool::new(false);
    let pinned = core_affinity::set_for_current(core_affinity::CoreId { id: core });
    if !pinned && !WARNED.swap(true, Ordering::Relaxed) {
        eprintln!("warning: could not pin threads to cpu {core}; results will be noisier");
    }
}

/// Runs `consumer` on a pinned thread and `producer` on the (pinned) calling
/// thread, both released at the same moment. Returns elapsed nanoseconds,
/// measured from the release until both have finished.
fn run_synced(cpus: Cpus, consumer: impl FnOnce() + Send, producer: impl FnOnce()) -> u64 {
    let ready = AtomicBool::new(false);
    let go = AtomicBool::new(false);
    std::thread::scope(|s| {
        let t = s.spawn(|| {
            pin(cpus.consumer);
            ready.store(true, Ordering::Release);
            while !go.load(Ordering::Acquire) {
                spin_loop();
            }
            consumer();
        });

        pin(cpus.producer);
        while !ready.load(Ordering::Acquire) {
            spin_loop();
        }
        let start = Instant::now();
        go.store(true, Ordering::Release);
        producer();
        t.join().expect("consumer panicked");
        start.elapsed().as_nanos() as u64
    })
}

/// Throughput in Mops/s.
fn run_tp<Q: Queue>(cpus: Cpus, capacity: usize, iters: u32) -> f64 {
    let (mut tx, mut rx) = Q::new(capacity);
    let mut run = || {
        for i in 0..PREFILL {
            push::<Q>(&mut tx, i);
        }
        let ns = run_synced(
            cpus,
            || {
                for i in 0..iters {
                    check(pop::<Q>(&mut rx), i);
                }
            },
            || {
                for i in PREFILL..iters + PREFILL {
                    push::<Q>(&mut tx, i);
                }
            },
        );
        for i in iters..iters + PREFILL {
            check(pop::<Q>(&mut rx), i);
        }
        ns
    };
    run(); // warmup
    f64::from(iters) * 1e3 / run() as f64
}

/// Mean round-trip time in ns.
fn run_rtt<Q: Queue>(cpus: Cpus) -> f64 {
    let (mut tx1, mut rx1) = Q::new(RTT_CAP);
    let (mut tx2, mut rx2) = Q::new(RTT_CAP);
    let mut run = || {
        run_synced(
            cpus,
            || {
                for _ in 0..RTT_ITERS {
                    let v = pop::<Q>(&mut rx1);
                    push::<Q>(&mut tx2, v);
                }
            },
            || {
                for i in 0..RTT_ITERS {
                    push::<Q>(&mut tx1, i);
                    check(pop::<Q>(&mut rx2), i);
                }
            },
        )
    };
    run(); // warmup
    run() as f64 / f64::from(RTT_ITERS)
}

/// Per-round-trip latency samples, in clock ticks.
fn run_rtt_hist<Q: Queue>(cpus: Cpus) -> Vec<u64> {
    let (mut tx1, mut rx1) = Q::new(RTT_CAP);
    let (mut tx2, mut rx2) = Q::new(RTT_CAP);
    let mut samples = vec![0u64; RTT_ITERS as usize];
    let mut run = |samples: &mut [u64]| {
        run_synced(
            cpus,
            || {
                for _ in 0..RTT_ITERS {
                    let v = pop::<Q>(&mut rx1);
                    push::<Q>(&mut tx2, v);
                }
            },
            || {
                for (i, slot) in (0..RTT_ITERS).zip(samples.iter_mut()) {
                    let t0 = clock::start();
                    push::<Q>(&mut tx1, i);
                    let v = pop::<Q>(&mut rx2);
                    *slot = clock::stop() - t0;
                    check(v, i);
                }
            },
        );
    };
    run(&mut samples); // warmup (also faults in the sample buffer)
    run(&mut samples);
    samples
}

/// Mean round-trip time in ns, with every round trip on a cache-cold queue pair.
fn run_cold<Q: Queue>(cpus: Cpus) -> f64 {
    let (mut q1tx, mut q1rx): (Vec<_>, Vec<_>) = (0..COLD_QUEUES).map(|_| Q::new(COLD_CAP)).unzip();
    let (mut q2tx, mut q2rx): (Vec<_>, Vec<_>) = (0..COLD_QUEUES).map(|_| Q::new(COLD_CAP)).unzip();
    let mut run = || {
        run_synced(
            cpus,
            || {
                for _ in 0..COLD_ROUNDS {
                    for (rx, tx) in q1rx.iter_mut().zip(q2tx.iter_mut()) {
                        let v = pop::<Q>(rx);
                        push::<Q>(tx, v);
                    }
                }
            },
            || {
                for _ in 0..COLD_ROUNDS {
                    for (q, (tx, rx)) in q1tx.iter_mut().zip(q2rx.iter_mut()).enumerate() {
                        push::<Q>(tx, q as u32);
                        check(pop::<Q>(rx), q as u32);
                    }
                }
            },
        )
    };
    run(); // warmup
    run() as f64 / (f64::from(COLD_ROUNDS) * COLD_QUEUES as f64)
}

// ---------------------------------------------------------------------------
// Driver
// ---------------------------------------------------------------------------

struct Entry {
    name: &'static str,
    tp: fn(Cpus, usize, u32) -> f64,
    rtt: fn(Cpus) -> f64,
    hist: fn(Cpus) -> Vec<u64>,
    cold: fn(Cpus) -> f64,
    decoupled: Vec<f64>,
    bounded: Vec<f64>,
    rtt_mean: Vec<f64>,
    cold_mean: Vec<f64>,
    samples: Vec<u64>,
}

fn entry<Q: Queue>() -> Entry {
    Entry {
        name: Q::NAME,
        tp: run_tp::<Q>,
        rtt: run_rtt::<Q>,
        hist: run_rtt_hist::<Q>,
        cold: run_cold::<Q>,
        decoupled: vec![],
        bounded: vec![],
        rtt_mean: vec![],
        cold_mean: vec![],
        samples: vec![],
    }
}

/// Balanced Latin square base order: 0, 1, n-1, 2, n-2, ...
fn latin_base(n: usize) -> Vec<usize> {
    (0..n)
        .map(|j| match j {
            0 => 0,
            j if j % 2 == 1 => j.div_ceil(2),
            j => n - j / 2,
        })
        .collect()
}

fn min_med_max(v: &mut [f64]) -> (f64, f64, f64) {
    v.sort_by(f64::total_cmp);
    (v[0], v[v.len() / 2], v[v.len() - 1])
}

/// Nearest-rank percentile of sorted data.
fn percentile(sorted: &[u64], p: f64) -> u64 {
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

fn main() {
    const USAGE: &str = "usage: spsc [consumer_cpu producer_cpu] [--only name,name,...]";
    let mut cpus_arg = Vec::new();
    let mut only: Option<Vec<String>> = None;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--bench" => {} // passed by `cargo bench`
            "--only" => {
                only = Some(
                    args.next()
                        .expect(USAGE)
                        .split(',')
                        .map(str::to_string)
                        .collect(),
                );
            }
            n => cpus_arg.push(n.parse::<usize>().expect(USAGE)),
        }
    }
    let cpus = Cpus {
        consumer: cpus_arg.first().copied().unwrap_or(0),
        producer: cpus_arg.get(1).copied().unwrap_or(2),
    };

    let mut entries: Vec<Entry> = vec![
        entry::<Ours>(),
        entry::<Rtrb>(),
        entry::<StdSync>(),
        entry::<MutexDeque>(),
    ];
    if let Some(only) = &only {
        entries.retain(|e| only.iter().any(|o| o == e.name));
        assert!(!entries.is_empty(), "--only matched no queues");
    }

    pin(cpus.producer);
    let tpn = ticks_per_ns();
    let overhead_ns = timer_overhead_ticks() as f64 / tpn;

    let n = entries.len();
    let base = latin_base(n);
    for round in 0..n {
        for &b in &base {
            let e = &mut entries[(b + round) % n];
            eprintln!("round {}/{n}: {}", round + 1, e.name);
            e.decoupled
                .push((e.tp)(cpus, DECOUPLED_CAP, DECOUPLED_ITERS));
            e.bounded.push((e.tp)(cpus, BOUNDED_CAP, BOUNDED_ITERS));
            e.rtt_mean.push((e.rtt)(cpus));
            e.samples.extend((e.hist)(cpus));
            e.cold_mean.push((e.cold)(cpus));
        }
    }
    eprintln!();

    report(&mut entries, cpus, tpn, overhead_ns);
}

/// Prints the results as two aligned tables of medians across rounds.
fn report(entries: &mut [Entry], cpus: Cpus, tpn: f64, overhead_ns: f64) {
    let rounds = entries.len();
    let w = entries
        .iter()
        .map(|e| e.name.len())
        .max()
        .unwrap_or(5)
        .max(5);
    let median = |v: &mut Vec<f64>| min_med_max(v).1;

    println!(
        "consumer on cpu{}, producer on cpu{}; medians of {rounds} rounds",
        cpus.consumer, cpus.producer
    );
    println!();
    println!("Throughput (Mops/s, higher is better)");
    println!("{:<w$}  {:>9}  {:>9}", "queue", "decoupled", "bounded");
    for e in entries.iter_mut() {
        let (d, b) = (median(&mut e.decoupled), median(&mut e.bounded));
        println!("{:<w$}  {d:>9.1}  {b:>9.1}", e.name);
    }

    println!();
    println!("Round-trip latency (ns, lower is better)");
    println!(
        "{:<w$}  {:>9}  {:>9}  {:>6}  {:>6}  {:>6}  {:>6}  {:>7}  {:>8}",
        "queue", "mean warm", "mean cold", "p50", "p90", "p99", "p99.9", "p99.99", "max"
    );
    for e in entries.iter_mut() {
        let (warm, cold) = (median(&mut e.rtt_mean), median(&mut e.cold_mean));
        e.samples.sort_unstable();
        let p = |q: f64| percentile(&e.samples, q) as f64 / tpn;
        let max = *e.samples.last().unwrap() as f64 / tpn;
        println!(
            "{:<w$}  {warm:>9.0}  {cold:>9.0}  {:>6.0}  {:>6.0}  {:>6.0}  {:>6.0}  {:>7.0}  {max:>8.0}",
            e.name,
            p(50.0),
            p(90.0),
            p(99.0),
            p(99.9),
            p(99.99),
        );
    }
    println!();
    println!(
        "Percentiles: every round trip timed individually ({} per queue); includes ~{overhead_ns:.0} ns timer overhead.",
        entries.first().map_or(0, |e| e.samples.len())
    );
}
