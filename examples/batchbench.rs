//! Throughput of the experimental batched API vs batch size.
//!
//! ```sh
//! cargo run --release --example batchbench              # producer cpu0, consumer cpu2
//! cargo run --release --example batchbench -- 0 2 7     # producer, consumer, runs per point
//! ```
//!
//! For each batch size B, the producer offers B items at a time and the
//! consumer asks for up to B at a time. Variants alternate run by run, and
//! every received value is checked. Single-item `try_push` / `try_pop` is the
//! baseline.

#![allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]

use std::hint::spin_loop;
use std::sync::{Arc, Barrier};
use std::time::Instant;

const ITEMS: u64 = 20_000_000;
const CAPACITY: usize = 4096;
const BATCHES: [usize; 9] = [1, 2, 4, 8, 16, 32, 64, 128, 256];
const MAX_BATCH: usize = 256;

/// A batched transfer strategy. `push` offers values `start..start + k` and
/// returns how many were accepted; `pop` takes up to `max` items, checks them
/// against `*expected` (advancing it), and returns how many it took.
trait Batched {
    const NAME: &'static str;
    type Tx: Send + 'static;
    type Rx;
    fn new(capacity: usize) -> (Self::Tx, Self::Rx);
    fn push(tx: &mut Self::Tx, start: u64, k: usize) -> usize;
    fn pop(rx: &mut Self::Rx, max: usize, expected: &mut u64) -> usize;
}

#[inline]
fn check(v: u64, expected: &mut u64) {
    assert!(v == *expected, "got {v}, expected {expected}");
    *expected += 1;
}

/// Ours, single item at a time (baseline; ignores the batch size).
struct OursSingle;
impl Batched for OursSingle {
    const NAME: &'static str = "ours single";
    type Tx = cheshire::Producer<u64>;
    type Rx = cheshire::Consumer<u64>;
    fn new(capacity: usize) -> (Self::Tx, Self::Rx) {
        cheshire::channel(capacity)
    }
    #[inline]
    fn push(tx: &mut Self::Tx, start: u64, _k: usize) -> usize {
        usize::from(tx.try_push(start).is_ok())
    }
    #[inline]
    fn pop(rx: &mut Self::Rx, _max: usize, expected: &mut u64) -> usize {
        rx.try_pop().map_or(0, |v| {
            check(v, expected);
            1
        })
    }
}

/// rtrb, single item at a time (baseline).
struct RtrbSingle;
impl Batched for RtrbSingle {
    const NAME: &'static str = "rtrb single";
    type Tx = rtrb::Producer<u64>;
    type Rx = rtrb::Consumer<u64>;
    fn new(capacity: usize) -> (Self::Tx, Self::Rx) {
        rtrb::RingBuffer::new(capacity)
    }
    #[inline]
    fn push(tx: &mut Self::Tx, start: u64, _k: usize) -> usize {
        usize::from(tx.push(start).is_ok())
    }
    #[inline]
    fn pop(rx: &mut Self::Rx, _max: usize, expected: &mut u64) -> usize {
        rx.pop().map_or(0, |v| {
            check(v, expected);
            1
        })
    }
}

/// Ours, `push_slice` / `pop_slice`. Each side keeps a reusable staging
/// buffer, as a real caller would.
struct OursSlice;
impl Batched for OursSlice {
    const NAME: &'static str = "ours slice";
    type Tx = (cheshire::Producer<u64>, Box<[u64; MAX_BATCH]>);
    type Rx = (cheshire::Consumer<u64>, Box<[u64; MAX_BATCH]>);
    fn new(capacity: usize) -> (Self::Tx, Self::Rx) {
        let (tx, rx) = cheshire::channel(capacity);
        (
            (tx, Box::new([0; MAX_BATCH])),
            (rx, Box::new([0; MAX_BATCH])),
        )
    }
    #[inline]
    fn push((tx, buf): &mut Self::Tx, start: u64, k: usize) -> usize {
        for (i, slot) in buf[..k].iter_mut().enumerate() {
            *slot = start + i as u64;
        }
        tx.push_slice(&buf[..k])
    }
    #[inline]
    fn pop((rx, buf): &mut Self::Rx, max: usize, expected: &mut u64) -> usize {
        let n = rx.pop_slice(&mut buf[..max]);
        for &v in &buf[..n] {
            check(v, expected);
        }
        n
    }
}

/// Ours, `push_iter` / `pop_batch`.
struct OursIter;
impl Batched for OursIter {
    const NAME: &'static str = "ours iter";
    type Tx = cheshire::Producer<u64>;
    type Rx = cheshire::Consumer<u64>;
    fn new(capacity: usize) -> (Self::Tx, Self::Rx) {
        cheshire::channel(capacity)
    }
    #[inline]
    fn push(tx: &mut Self::Tx, start: u64, k: usize) -> usize {
        tx.push_iter(start..start + k as u64)
    }
    #[inline]
    fn pop(rx: &mut Self::Rx, max: usize, expected: &mut u64) -> usize {
        rx.pop_batch(max, |v| check(v, expected))
    }
}

/// Stock rtrb, `write_chunk_uninit` + `fill_from_iter` / `read_chunk`.
struct RtrbChunk;
impl Batched for RtrbChunk {
    const NAME: &'static str = "rtrb chunk";
    type Tx = rtrb::Producer<u64>;
    type Rx = rtrb::Consumer<u64>;
    fn new(capacity: usize) -> (Self::Tx, Self::Rx) {
        rtrb::RingBuffer::new(capacity)
    }
    #[inline]
    fn push(tx: &mut Self::Tx, start: u64, k: usize) -> usize {
        let chunk = match tx.write_chunk_uninit(k) {
            Ok(c) => c,
            Err(rtrb::chunks::ChunkError::TooFewSlots(0)) => return 0,
            Err(rtrb::chunks::ChunkError::TooFewSlots(n)) => tx.write_chunk_uninit(n).unwrap(),
        };
        let n = chunk.len() as u64;
        chunk.fill_from_iter(start..start + n)
    }
    #[inline]
    fn pop(rx: &mut Self::Rx, max: usize, expected: &mut u64) -> usize {
        let chunk = match rx.read_chunk(max) {
            Ok(c) => c,
            Err(rtrb::chunks::ChunkError::TooFewSlots(0)) => return 0,
            Err(rtrb::chunks::ChunkError::TooFewSlots(n)) => rx.read_chunk(n).unwrap(),
        };
        let (a, b) = chunk.as_slices();
        for &v in a.iter().chain(b) {
            check(v, expected);
        }
        let n = chunk.len();
        chunk.commit_all();
        n
    }
}

fn pin(core: usize) {
    assert!(
        core_affinity::set_for_current(core_affinity::CoreId { id: core }),
        "failed to pin to core {core}"
    );
}

/// One run at batch size `b`, in Mops/s.
fn run<Q: Batched>(producer_core: usize, consumer_core: usize, b: usize) -> f64 {
    let (mut tx, mut rx) = Q::new(CAPACITY);
    let barrier = Arc::new(Barrier::new(2));

    let bar = Arc::clone(&barrier);
    let producer = std::thread::spawn(move || {
        pin(producer_core);
        bar.wait();
        let mut next = 0u64;
        while next < ITEMS {
            let k = b.min((ITEMS - next) as usize);
            let n = Q::push(&mut tx, next, k);
            if n == 0 {
                spin_loop();
            }
            next += n as u64;
        }
    });

    pin(consumer_core);
    barrier.wait();
    let start = Instant::now();
    let mut expected = 0u64;
    while expected < ITEMS {
        if Q::pop(&mut rx, b, &mut expected) == 0 {
            spin_loop();
        }
    }
    let secs = start.elapsed().as_secs_f64();
    producer.join().unwrap();
    ITEMS as f64 / secs / 1e6
}

type RunFn = fn(usize, usize, usize) -> f64;

fn median(v: &mut [f64]) -> f64 {
    v.sort_by(f64::total_cmp);
    v[v.len() / 2]
}

fn main() {
    let nums: Vec<usize> = std::env::args()
        .skip(1)
        .map(|a| {
            a.parse()
                .expect("usage: batchbench [producer consumer [runs]]")
        })
        .collect();
    let (pc, cc) = (
        nums.first().copied().unwrap_or(0),
        nums.get(1).copied().unwrap_or(2),
    );
    let runs = nums.get(2).copied().unwrap_or(5);
    println!(
        "producer=cpu{pc} consumer=cpu{cc} | {}M u64 per run, cap {CAPACITY}, median of {runs} runs (Mops/s)",
        ITEMS / 1_000_000
    );

    // Baselines: single-item API.
    let singles: [(&str, RunFn); 2] = [
        (OursSingle::NAME, run::<OursSingle>),
        (RtrbSingle::NAME, run::<RtrbSingle>),
    ];
    let mut base = vec![Vec::new(); singles.len()];
    for _ in 0..runs {
        for ((_, f), r) in singles.iter().zip(&mut base) {
            r.push(f(pc, cc, 1));
        }
    }
    for ((name, _), r) in singles.iter().zip(&mut base) {
        println!("{name:>12}: {:7.1}", median(r));
    }
    println!();

    let variants: [(&str, RunFn); 3] = [
        (OursSlice::NAME, run::<OursSlice>),
        (OursIter::NAME, run::<OursIter>),
        (RtrbChunk::NAME, run::<RtrbChunk>),
    ];
    print!("| batch |");
    for (name, _) in &variants {
        print!(" {name} |");
    }
    println!();
    println!("|---|{}", "---|".repeat(variants.len()));
    for &b in &BATCHES {
        let mut results = vec![Vec::new(); variants.len()];
        for _ in 0..runs {
            for ((_, f), r) in variants.iter().zip(&mut results) {
                r.push(f(pc, cc, b));
            }
        }
        print!("| {b} |");
        for r in &mut results {
            print!(" {:.1} |", median(r));
        }
        println!();
    }
}
