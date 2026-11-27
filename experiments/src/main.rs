//! `lab`: round-trip latency experiments with controlled memory placement.
//!
//! ```text
//! lab warm <ours|rtrb> [--layout stack|boxed|boxpad] [--offset N] [--heap-skew N]
//!                      [--iters N] [--addr]
//! lab cold <ours|rtrb> [--queues N] [--rounds N] [--shuffle] [--addr]
//! common:              [--cpus CONSUMER PRODUCER]
//! ```
//!
//! Output is one line of `key=value` pairs per measurement (parsed by `run.py`).
//!
//! * **warm**: ping-pong over two queues (like `benches/spsc.rs`), with the
//!   four handles placed on the stack at a controlled offset, in plain boxes,
//!   or in 128-byte-padded boxes. Reports the mean round trip and how many
//!   cache lines are shared between a producer-owned and a consumer-owned
//!   handle.
//! * **cold**: round trips striped across many queue pairs, visited in order or
//!   in a fixed random permutation.
//!
//! When `LAB_CTL` / `LAB_ACK` name `perf stat --control` FIFOs, perf counts
//! only the timed run.

#![allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]

use std::fs::{File, OpenOptions};
use std::hint::{black_box, spin_loop};
use std::io::{BufRead, BufReader, Write};
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const WARM_CAP: usize = 1 << 16;
const COLD_CAP: usize = 8;

// ---------------------------------------------------------------------------
// Queues under test
// ---------------------------------------------------------------------------

trait Queue: 'static {
    const NAME: &'static str;
    type Tx: Send;
    type Rx: Send;
    fn new(capacity: usize) -> (Self::Tx, Self::Rx);
    fn try_push(tx: &mut Self::Tx, v: u32) -> bool;
    fn try_pop(rx: &mut Self::Rx) -> Option<u32>;
    /// (shared header address, slot buffer address).
    fn addrs(tx: &Self::Tx) -> (usize, usize);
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
    fn addrs(tx: &Self::Tx) -> (usize, usize) {
        tx.experiment_addresses()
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
    fn addrs(tx: &Self::Tx) -> (usize, usize) {
        // Stock rtrb only: the header via the public `buffer()`, the data
        // pointer from its derived `Debug` output.
        let rb = tx.buffer();
        let dbg = format!("{rb:?}");
        let key = "data_ptr: 0x";
        let i = dbg.find(key).expect("data_ptr in rtrb's Debug output") + key.len();
        let hex: String = dbg[i..]
            .chars()
            .take_while(char::is_ascii_hexdigit)
            .collect();
        (
            std::ptr::from_ref(rb) as usize,
            usize::from_str_radix(&hex, 16).unwrap(),
        )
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

// ---------------------------------------------------------------------------
// Configuration, pinning, perf control
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum Placement {
    Stack,
    Boxed,
    BoxPad,
}

impl Placement {
    fn name(self) -> &'static str {
        match self {
            Placement::Stack => "stack",
            Placement::Boxed => "boxed",
            Placement::BoxPad => "boxpad",
        }
    }
}

struct Cfg {
    consumer: usize,
    producer: usize,
    iters: u32,
    queues: usize,
    rounds: u32,
    placement: Placement,
    offset: usize,
    heap_skew: usize,
    shuffle: bool,
    addr: bool,
}

fn pin(core: usize) {
    assert!(
        core_affinity::set_for_current(core_affinity::CoreId { id: core }),
        "failed to pin to cpu {core}"
    );
}

/// Client for `perf stat --control fifo:CTL,ACK`.
struct PerfCtl {
    ctl: Option<File>,
    ack: Option<BufReader<File>>,
}

impl PerfCtl {
    fn from_env() -> Self {
        let ctl = std::env::var("LAB_CTL").ok().map(|p| {
            OpenOptions::new()
                .write(true)
                .open(p)
                .expect("open perf ctl fifo")
        });
        let ack = std::env::var("LAB_ACK")
            .ok()
            .map(|p| BufReader::new(File::open(p).expect("open perf ack fifo")));
        Self { ctl, ack }
    }

    fn cmd(&mut self, c: &str) {
        if let Some(f) = &mut self.ctl {
            writeln!(f, "{c}").unwrap();
            f.flush().unwrap();
            if let Some(a) = &mut self.ack {
                let mut line = String::new();
                a.read_line(&mut line).unwrap();
            }
        }
    }
}

/// Producer on the calling thread, consumer on a second thread; both pinned
/// and released together. perf counts only `timed` runs. Returns elapsed ns.
fn run_synced(
    cfg: &Cfg,
    perf: &mut PerfCtl,
    timed: bool,
    consumer: impl FnOnce() + Send,
    producer: impl FnOnce(),
) -> u64 {
    let ready = AtomicBool::new(false);
    let go = AtomicBool::new(false);
    let consumer_cpu = cfg.consumer;
    std::thread::scope(|s| {
        let t = s.spawn(|| {
            pin(consumer_cpu);
            ready.store(true, Ordering::Release);
            while !go.load(Ordering::Acquire) {
                spin_loop();
            }
            consumer();
        });
        pin(cfg.producer);
        while !ready.load(Ordering::Acquire) {
            spin_loop();
        }
        if timed {
            perf.cmd("enable");
        }
        let start = Instant::now();
        go.store(true, Ordering::Release);
        producer();
        t.join().expect("consumer panicked");
        let ns = start.elapsed().as_nanos() as u64;
        if timed {
            perf.cmd("disable");
        }
        ns
    })
}

// ---------------------------------------------------------------------------
// Warm round trip with controlled handle placement
// ---------------------------------------------------------------------------

/// Queue 1 and queue 2 header and slot-buffer addresses of the last warm run
/// (recorded only with `--addr`, before timing starts).
static QUEUE_ADDRS: [std::sync::atomic::AtomicUsize; 4] =
    [const { std::sync::atomic::AtomicUsize::new(0) }; 4];

/// Ping-pong over (tx1 -> rx1) and (tx2 -> rx2). The producer owns tx1 and
/// rx2, the consumer owns rx1 and tx2. Untimed warmup, then a timed run.
/// Returns ns per round trip.
fn warm_core<Q: Queue>(
    cfg: &Cfg,
    perf: &mut PerfCtl,
    tx1: &mut Q::Tx,
    rx1: &mut Q::Rx,
    tx2: &mut Q::Tx,
    rx2: &mut Q::Rx,
) -> f64 {
    let iters = cfg.iters;
    if cfg.addr {
        let (h1, b1) = Q::addrs(tx1);
        let (h2, b2) = Q::addrs(tx2);
        for (slot, v) in QUEUE_ADDRS.iter().zip([h1, b1, h2, b2]) {
            slot.store(v, Ordering::Relaxed);
        }
    }
    let mut ns = 0;
    for timed in [false, true] {
        let (rx1, tx2, tx1, rx2) = (&mut *rx1, &mut *tx2, &mut *tx1, &mut *rx2);
        ns = run_synced(
            cfg,
            perf,
            timed,
            move || {
                for _ in 0..iters {
                    let v = pop::<Q>(rx1);
                    push::<Q>(tx2, v);
                }
            },
            move || {
                for i in 0..iters {
                    push::<Q>(tx1, i);
                    assert_eq!(pop::<Q>(rx2), i);
                }
            },
        );
    }
    ns as f64 / f64::from(iters)
}

/// Handle addresses: [tx1 (producer), rx1 (consumer), tx2 (consumer), rx2 (producer)].
type Addrs = [usize; 4];

#[inline(never)]
fn warm_stack<Q: Queue>(cfg: &Cfg, perf: &mut PerfCtl) -> (f64, Addrs) {
    let (mut tx1, mut rx1) = Q::new(WARM_CAP);
    let (mut tx2, mut rx2) = Q::new(WARM_CAP);
    let addrs = [
        &raw const tx1 as usize,
        &raw const rx1 as usize,
        &raw const tx2 as usize,
        &raw const rx2 as usize,
    ];
    let ns = warm_core::<Q>(cfg, perf, &mut tx1, &mut rx1, &mut tx2, &mut rx2);
    (ns, addrs)
}

/// Moves the stack down by `N` bytes, then runs `warm_stack`.
#[inline(never)]
fn shifted<const N: usize, Q: Queue>(cfg: &Cfg, perf: &mut PerfCtl) -> (f64, Addrs) {
    let pad = [0u8; N];
    black_box(&pad);
    let r = warm_stack::<Q>(cfg, perf);
    black_box(&pad);
    r
}

macro_rules! dispatch_offset {
    ($n:expr, $cfg:expr, $perf:expr, $q:ty; $($k:literal)*) => {
        match $n {
            $($k => shifted::<$k, $q>($cfg, $perf),)*
            _ => panic!("--offset must be a multiple of 8 in 0..=248"),
        }
    };
}

fn warm_stack_at_offset<Q: Queue>(cfg: &Cfg, perf: &mut PerfCtl) -> (f64, Addrs) {
    dispatch_offset!(cfg.offset, cfg, perf, Q;
        0 8 16 24 32 40 48 56 64 72 80 88 96 104 112 120
        128 136 144 152 160 168 176 184 192 200 208 216 224 232 240 248)
}

#[repr(align(128))]
struct Pad<T>(T);

#[inline(never)]
fn warm_boxed<Q: Queue>(cfg: &Cfg, perf: &mut PerfCtl) -> (f64, Addrs) {
    let (a, b) = Q::new(WARM_CAP);
    let (c, d) = Q::new(WARM_CAP);
    let (mut tx1, mut rx1, mut tx2, mut rx2) = (Box::new(a), Box::new(b), Box::new(c), Box::new(d));
    let addrs = [
        &raw const *tx1 as usize,
        &raw const *rx1 as usize,
        &raw const *tx2 as usize,
        &raw const *rx2 as usize,
    ];
    let ns = warm_core::<Q>(cfg, perf, &mut tx1, &mut rx1, &mut tx2, &mut rx2);
    (ns, addrs)
}

#[inline(never)]
fn warm_boxpad<Q: Queue>(cfg: &Cfg, perf: &mut PerfCtl) -> (f64, Addrs) {
    let (a, b) = Q::new(WARM_CAP);
    let (c, d) = Q::new(WARM_CAP);
    let (mut tx1, mut rx1, mut tx2, mut rx2) = (
        Box::new(Pad(a)),
        Box::new(Pad(b)),
        Box::new(Pad(c)),
        Box::new(Pad(d)),
    );
    let addrs = [
        &raw const tx1.0 as usize,
        &raw const rx1.0 as usize,
        &raw const tx2.0 as usize,
        &raw const rx2.0 as usize,
    ];
    let ns = warm_core::<Q>(cfg, perf, &mut tx1.0, &mut rx1.0, &mut tx2.0, &mut rx2.0);
    (ns, addrs)
}

/// Number of 64-byte lines (and 128-byte pairs) touched by both a
/// producer-owned and a consumer-owned handle.
fn shared_between_threads<Q: Queue>(a: &Addrs) -> (usize, usize) {
    let span = |addr: usize, size: usize, g: usize| (addr / g)..=((addr + size - 1) / g);
    let (st, sr) = (size_of::<Q::Tx>(), size_of::<Q::Rx>());
    let count = |g: usize| {
        let prod: Vec<usize> = span(a[0], st, g).chain(span(a[3], sr, g)).collect();
        let cons: Vec<usize> = span(a[1], sr, g).chain(span(a[2], st, g)).collect();
        let mut shared: Vec<usize> = prod.into_iter().filter(|l| cons.contains(l)).collect();
        shared.sort_unstable();
        shared.dedup();
        shared.len()
    };
    (count(64), count(128))
}

fn warm<Q: Queue>(cfg: &Cfg, perf: &mut PerfCtl) {
    // Optional heap skew: N small allocations before the queues are created,
    // to move the queues' heap objects.
    let skew: Vec<Box<[u8; 48]>> = (0..cfg.heap_skew).map(|_| Box::new([1u8; 48])).collect();
    black_box(&skew);

    let (ns, a) = match cfg.placement {
        Placement::Stack => warm_stack_at_offset::<Q>(cfg, perf),
        Placement::Boxed => warm_boxed::<Q>(cfg, perf),
        Placement::BoxPad => warm_boxpad::<Q>(cfg, perf),
    };
    let (lines, pairs) = shared_between_threads::<Q>(&a);
    print!(
        "kind=warm queue={} layout={} offset={} heap_skew={} rtt_ns={ns:.1} xthread_lines={lines} xthread_pairs={pairs}",
        Q::NAME,
        cfg.placement.name(),
        cfg.offset,
        cfg.heap_skew
    );
    if cfg.addr {
        let names = ["tx1_P", "rx1_C", "tx2_C", "rx2_P"];
        for (n, ad) in names.iter().zip(&a) {
            print!(" {n}={ad:#x}");
        }
        print!(
            " tx_size={} rx_size={}",
            size_of::<Q::Tx>(),
            size_of::<Q::Rx>()
        );
        // Shared header: head at +0, tail at +128, read-only fields at +256
        // (both queues use 128-byte blocks).
        let names = ["q1_hdr", "q1_buf", "q2_hdr", "q2_buf"];
        for (n, v) in names.iter().zip(&QUEUE_ADDRS) {
            print!(" {n}={:#x}", v.load(Ordering::Relaxed));
        }
    }
    println!();
}

// ---------------------------------------------------------------------------
// Cold round trip across many queues
// ---------------------------------------------------------------------------

/// The most common values in `v`, as "value x count" (up to three).
fn top_values(mut v: Vec<isize>) -> String {
    v.sort_unstable();
    let mut runs: Vec<(usize, isize)> = Vec::new();
    for x in v {
        match runs.last_mut() {
            Some((c, y)) if *y == x => *c += 1,
            _ => runs.push((1, x)),
        }
    }
    runs.sort_unstable_by_key(|r| std::cmp::Reverse(r.0));
    runs.iter()
        .take(3)
        .map(|(c, d)| format!("{d}x{c}"))
        .collect::<Vec<_>>()
        .join(",")
}

fn cold<Q: Queue>(cfg: &Cfg, perf: &mut PerfCtl) {
    let n = cfg.queues;
    let (mut q1tx, mut q1rx): (Vec<_>, Vec<_>) = (0..n).map(|_| Q::new(COLD_CAP)).unzip();
    let (mut q2tx, mut q2rx): (Vec<_>, Vec<_>) = (0..n).map(|_| Q::new(COLD_CAP)).unzip();

    if cfg.addr {
        // Strides between consecutive queues' headers and slot buffers.
        let a: Vec<(usize, usize)> = q1tx.iter().take(2001).map(|t| Q::addrs(t)).collect();
        let hd = a
            .windows(2)
            .map(|w| w[1].0.cast_signed() - w[0].0.cast_signed())
            .collect();
        let bd = a
            .windows(2)
            .map(|w| w[1].1.cast_signed() - w[0].1.cast_signed())
            .collect();
        let off = a
            .iter()
            .map(|p| p.1.cast_signed() - p.0.cast_signed())
            .collect();
        let aligned = a.iter().filter(|p| p.1 % 128 == 0).count();
        println!(
            "kind=addrs queue={} header_stride={} buffer_stride={} buffer_minus_header={} buffers_128_aligned={aligned}/{}",
            Q::NAME,
            top_values(hd),
            top_values(bd),
            top_values(off),
            a.len()
        );
        return;
    }

    // Visit order: sequential, or a fixed random permutation (xorshift).
    let mut order: Vec<usize> = (0..n).collect();
    if cfg.shuffle {
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        for i in (1..n).rev() {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            order.swap(i, (x % (i as u64 + 1)) as usize);
        }
    }
    let order = &order;
    let rounds = cfg.rounds;
    let mut ns = 0;
    for timed in [false, true] {
        let (q1rx, q2tx, q1tx, q2rx) = (&mut q1rx, &mut q2tx, &mut q1tx, &mut q2rx);
        ns = run_synced(
            cfg,
            perf,
            timed,
            move || {
                for _ in 0..rounds {
                    for &q in order {
                        let v = pop::<Q>(&mut q1rx[q]);
                        push::<Q>(&mut q2tx[q], v);
                    }
                }
            },
            move || {
                for _ in 0..rounds {
                    for &q in order {
                        push::<Q>(&mut q1tx[q], q as u32);
                        assert_eq!(pop::<Q>(&mut q2rx[q]), q as u32);
                    }
                }
            },
        );
    }
    let per = ns as f64 / (f64::from(rounds) * n as f64);
    println!(
        "kind=cold queue={} order={} queues={n} rounds={rounds} rtt_ns={per:.1}",
        Q::NAME,
        if cfg.shuffle { "random" } else { "sequential" }
    );
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

fn main() {
    const USAGE: &str = "usage: lab <warm|cold> <ours|rtrb> [options] (see source)";
    let args: Vec<String> = std::env::args().skip(1).collect();
    assert!(args.len() >= 2, "{USAGE}");
    let mut cfg = Cfg {
        consumer: 0,
        producer: 2,
        iters: 2_000_000,
        queues: 262_144,
        rounds: 4,
        placement: Placement::Stack,
        offset: 0,
        heap_skew: 0,
        shuffle: false,
        addr: false,
    };
    let mut it = args[2..].iter();
    let num = |it: &mut std::slice::Iter<String>| -> usize {
        it.next().expect(USAGE).parse().expect(USAGE)
    };
    while let Some(a) = it.next() {
        match a.as_str() {
            "--cpus" => {
                cfg.consumer = num(&mut it);
                cfg.producer = num(&mut it);
            }
            "--iters" => cfg.iters = u32::try_from(num(&mut it)).expect(USAGE),
            "--queues" => cfg.queues = num(&mut it),
            "--rounds" => cfg.rounds = u32::try_from(num(&mut it)).expect(USAGE),
            "--offset" => cfg.offset = num(&mut it),
            "--heap-skew" => cfg.heap_skew = num(&mut it),
            "--layout" => {
                cfg.placement = match it.next().map(String::as_str) {
                    Some("stack") => Placement::Stack,
                    Some("boxed") => Placement::Boxed,
                    Some("boxpad") => Placement::BoxPad,
                    _ => panic!("{USAGE}"),
                };
            }
            "--shuffle" => cfg.shuffle = true,
            "--addr" => cfg.addr = true,
            _ => panic!("{USAGE}"),
        }
    }
    let mut perf = PerfCtl::from_env();
    match (args[0].as_str(), args[1].as_str()) {
        ("warm", "ours") => warm::<Ours>(&cfg, &mut perf),
        ("warm", "rtrb") => warm::<Rtrb>(&cfg, &mut perf),
        ("cold", "ours") => cold::<Ours>(&cfg, &mut perf),
        ("cold", "rtrb") => cold::<Rtrb>(&cfg, &mut perf),
        _ => panic!("{USAGE}"),
    }
}
