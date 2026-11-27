//! Tests for the experimental batched API.

// Batch sizes and counters here are small; the casts cannot truncate.
#![allow(clippy::cast_possible_truncation)]

use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use cheshire::channel;

const fn scaled(n: usize) -> usize {
    if cfg!(miri) { n / 1000 + 10 } else { n }
}

/// Small, dependency-free xorshift PRNG.
fn rng(mut state: u64) -> impl FnMut() -> u64 {
    move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    }
}

#[test]
fn slices_round_trip_and_wrap() {
    // Capacity 5 in an 8-slot buffer: batches regularly straddle the end.
    let (mut tx, mut rx) = channel::<u32>(5);
    let mut next_in = 0u32;
    let mut next_out = 0u32;
    for round in 0..scaled(5_000) {
        let len = round % 7;
        let items: Vec<u32> = (next_in..next_in + len as u32).collect();
        let pushed = tx.push_slice(&items);
        assert!(pushed <= len);
        next_in += pushed as u32;

        let mut out = [0u32; 6];
        let take = (round * 3) % 7;
        let popped = rx.pop_slice(&mut out[..take.min(6)]);
        for &v in &out[..popped] {
            assert_eq!(v, next_out);
            next_out += 1;
        }
    }
    // Drain the rest.
    let mut out = [0u32; 5];
    let popped = rx.pop_slice(&mut out);
    for &v in &out[..popped] {
        assert_eq!(v, next_out);
        next_out += 1;
    }
    assert_eq!(next_in, next_out);
}

#[test]
fn push_slice_is_partial_when_nearly_full() {
    let (mut tx, mut rx) = channel::<u8>(4);
    assert_eq!(tx.push_slice(&[1, 2, 3]), 3);
    assert_eq!(tx.push_slice(&[4, 5, 6]), 1);
    assert_eq!(tx.push_slice(&[7]), 0);
    assert_eq!(tx.push_slice(&[]), 0);
    let mut out = [0; 10];
    assert_eq!(rx.pop_slice(&mut out), 4);
    assert_eq!(out[..4], [1, 2, 3, 4]);
    assert_eq!(rx.pop_slice(&mut out), 0);
    assert_eq!(rx.pop_slice(&mut []), 0);
}

#[test]
fn batches_interoperate_with_single_item_ops() {
    let (mut tx, mut rx) = channel::<u32>(6);
    tx.try_push(0).unwrap();
    assert_eq!(tx.push_slice(&[1, 2]), 2);
    assert_eq!(tx.push_iter([3, 4]), 2);
    assert_eq!(rx.try_pop(), Some(0));
    let mut out = [0; 2];
    assert_eq!(rx.pop_slice(&mut out), 2);
    assert_eq!(out, [1, 2]);
    assert_eq!(rx.peek(), Some(&3));
    let mut got = vec![];
    assert_eq!(rx.pop_batch(10, |v| got.push(v)), 2);
    assert_eq!(got, [3, 4]);
    assert!(rx.is_empty());
}

#[test]
fn push_iter_never_overpulls() {
    let pulled = AtomicUsize::new(0);
    let (mut tx, mut rx) = channel::<usize>(3);
    let mut source = (0..10).inspect(|_| {
        pulled.fetch_add(1, Ordering::Relaxed);
    });
    assert_eq!(tx.push_iter(&mut source), 3);
    assert_eq!(pulled.load(Ordering::Relaxed), 3);
    assert_eq!(tx.push_iter(&mut source), 0); // full: nothing pulled
    assert_eq!(pulled.load(Ordering::Relaxed), 3);
    assert_eq!(rx.try_pop(), Some(0));
    assert_eq!(tx.push_iter(&mut source), 1);
    assert_eq!(source.next(), Some(4)); // the rest is still in the iterator
}

#[test]
fn zero_sized_batches() {
    let (mut tx, mut rx) = channel::<()>(3);
    assert_eq!(tx.push_slice(&[(); 5]), 3);
    let mut out = [(); 5];
    assert_eq!(rx.pop_slice(&mut out), 3);
    assert_eq!(tx.push_iter(std::iter::repeat_n((), 5)), 3);
    assert_eq!(rx.pop_batch(5, drop), 3);
}

struct DropCounter(Arc<AtomicUsize>);
impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn pop_batch_moves_each_item_exactly_once() {
    let drops = Arc::new(AtomicUsize::new(0));
    {
        let (mut tx, mut rx) = channel(8);
        assert_eq!(tx.push_iter((0..8).map(|_| DropCounter(drops.clone()))), 8);
        let mut kept = Vec::new();
        assert_eq!(rx.pop_batch(3, |v| kept.push(v)), 3);
        assert_eq!(drops.load(Ordering::Relaxed), 0);
        drop(kept);
        assert_eq!(drops.load(Ordering::Relaxed), 3);
    }
    // The other 5 were dropped with the queue.
    assert_eq!(drops.load(Ordering::Relaxed), 8);
}

#[test]
fn pop_batch_is_panic_safe() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (mut tx, mut rx) = channel(8);
    for i in 0..6 {
        assert!(tx.try_push((i, DropCounter(drops.clone()))).is_ok());
    }

    // Panic while handling the third item.
    let mut seen = Vec::new();
    let result = catch_unwind(AssertUnwindSafe(|| {
        rx.pop_batch(5, |(i, _counter)| {
            seen.push(i);
            assert!(i != 2, "boom");
        });
    }));
    assert!(result.is_err());
    assert_eq!(seen, [0, 1, 2]);
    // Items 0, 1 and 2 were dropped once each (2 during the unwind).
    assert_eq!(drops.load(Ordering::Relaxed), 3);

    // The queue resumes at item 3: nothing skipped, nothing repeated.
    assert_eq!(rx.try_pop().map(|(i, _)| i), Some(3));
    drop((tx, rx));
    assert_eq!(drops.load(Ordering::Relaxed), 6);
}

/// Model-based test mixing single and batched operations.
#[test]
fn batches_match_vecdeque_model() {
    let mut rand = rng(0xDEAD_BEEF_CAFE_F00D);
    for cap in [1, 2, 3, 5, 8, 13] {
        let (mut tx, mut rx) = channel::<u64>(cap);
        let mut model = VecDeque::new();
        let mut next = 0u64;
        for _ in 0..scaled(20_000) {
            let k = (rand() % 6) as usize;
            match rand() % 6 {
                0 => {
                    let items: Vec<u64> = (next..next + k as u64).collect();
                    let n = tx.push_slice(&items);
                    assert_eq!(n, k.min(cap - model.len()));
                    model.extend(&items[..n]);
                    next += n as u64;
                }
                1 => {
                    let mut it = next..next + k as u64;
                    let n = tx.push_iter(&mut it);
                    assert_eq!(n, k.min(cap - model.len()));
                    model.extend(next..next + n as u64);
                    next += n as u64;
                }
                2 => {
                    if tx.try_push(next).is_ok() {
                        model.push_back(next);
                        next += 1;
                    }
                }
                3 => {
                    let mut out = vec![0; k];
                    let n = rx.pop_slice(&mut out);
                    let expected: Vec<u64> = model.drain(..k.min(model.len())).collect();
                    assert_eq!(&out[..n], &expected[..]);
                }
                4 => {
                    let mut got = Vec::new();
                    let n = rx.pop_batch(k, |v| got.push(v));
                    let expected: Vec<u64> = model.drain(..k.min(model.len())).collect();
                    assert_eq!(n, expected.len());
                    assert_eq!(got, expected);
                }
                _ => assert_eq!(rx.try_pop(), model.pop_front()),
            }
            assert_eq!(rx.len(), model.len());
        }
    }
}

/// Two threads exchanging random-sized batches through a small queue.
#[test]
fn cross_thread_batched_stress() {
    for cap in [1, 3, 16, 100] {
        let n = scaled(1_000_000) as u64;
        let (mut tx, mut rx) = channel::<u64>(cap);

        let producer = thread::spawn(move || {
            let mut rand = rng(0x1234_5678 ^ cap as u64);
            let mut next = 0u64;
            while next < n {
                let k = 1 + rand() % 40;
                let end = (next + k).min(n);
                let items: Vec<u64> = (next..end).collect();
                next += tx.push_slice(&items) as u64;
                std::hint::spin_loop();
            }
        });

        let mut rand = rng(0x8765_4321 ^ cap as u64);
        let mut expected = 0u64;
        let mut buf = [0u64; 40];
        while expected < n {
            let k = 1 + (rand() % 40) as usize;
            let got = rx.pop_slice(&mut buf[..k]);
            for &v in &buf[..got] {
                assert_eq!(v, expected, "cap={cap}");
                expected += 1;
            }
            std::hint::spin_loop();
        }
        producer.join().unwrap();
        assert!(rx.is_empty());
    }
}

/// Same, with owned values through `push_iter` / `pop_batch`.
#[test]
fn cross_thread_batched_owned_values() {
    let n = scaled(200_000);
    let (mut tx, mut rx) = channel::<Box<usize>>(16);
    let producer = thread::spawn(move || {
        let mut source = (0..n).map(Box::new).peekable();
        while source.peek().is_some() {
            tx.push_iter(source.by_ref().take(7));
            std::hint::spin_loop();
        }
    });
    let mut expected = 0usize;
    while expected < n {
        rx.pop_batch(5, |b| {
            assert_eq!(*b, expected);
            expected += 1;
        });
        std::hint::spin_loop();
    }
    producer.join().unwrap();
}
