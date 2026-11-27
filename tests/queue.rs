use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use cheshire::channel;

/// Scale iteration counts down under Miri, which is ~1000x slower.
const fn scaled(n: usize) -> usize {
    if cfg!(miri) { n / 1000 + 10 } else { n }
}

#[test]
fn fifo_order_single_thread() {
    let (mut tx, mut rx) = channel(16);
    for i in 0..10 {
        tx.try_push(i).unwrap();
    }
    for i in 0..10 {
        assert_eq!(rx.try_pop(), Some(i));
    }
    assert_eq!(rx.try_pop(), None);
}

#[test]
fn capacity_is_exact_for_non_powers_of_two() {
    for cap in [1, 2, 3, 5, 7, 8, 9, 100, 1000] {
        let (mut tx, mut rx) = channel(cap);
        assert_eq!(tx.capacity(), cap);
        assert_eq!(rx.capacity(), cap);
        for i in 0..cap {
            tx.try_push(i)
                .unwrap_or_else(|_| panic!("cap={cap}: push {i} failed"));
        }
        assert!(tx.is_full());
        assert_eq!(
            tx.try_push(usize::MAX),
            Err(usize::MAX),
            "cap={cap}: overfilled"
        );
        assert_eq!(rx.len(), cap);
        for i in 0..cap {
            assert_eq!(rx.try_pop(), Some(i));
        }
        assert!(rx.is_empty());
    }
}

#[test]
#[should_panic(expected = "capacity must be non-zero")]
fn zero_capacity_panics() {
    let _ = channel::<u8>(0);
}

#[test]
fn try_push_returns_value_when_full() {
    let (mut tx, _rx) = channel(1);
    tx.try_push(String::from("a")).unwrap();
    let rejected = tx.try_push(String::from("b")).unwrap_err();
    assert_eq!(rejected, "b");
}

#[test]
fn wraps_around_many_times() {
    let (mut tx, mut rx) = channel(3);
    for i in 0..scaled(10_000) {
        tx.try_push(i).unwrap();
        tx.try_push(i + 1).unwrap();
        assert_eq!(rx.try_pop(), Some(i));
        assert_eq!(rx.try_pop(), Some(i + 1));
    }
}

#[test]
fn peek_does_not_consume() {
    let (mut tx, mut rx) = channel(4);
    assert_eq!(rx.peek(), None);
    tx.try_push(vec![1, 2, 3]).unwrap();
    assert_eq!(rx.peek(), Some(&vec![1, 2, 3]));
    assert_eq!(rx.peek(), Some(&vec![1, 2, 3]));
    assert_eq!(rx.try_pop(), Some(vec![1, 2, 3]));
    assert_eq!(rx.peek(), None);
}

#[test]
fn len_tracks_both_sides() {
    let (mut tx, mut rx) = channel(8);
    assert!(tx.is_empty() && rx.is_empty());
    tx.try_push(1).unwrap();
    tx.try_push(2).unwrap();
    assert_eq!(tx.len(), 2);
    assert_eq!(rx.len(), 2);
    rx.try_pop();
    assert_eq!(tx.len(), 1);
    assert_eq!(rx.len(), 1);
}

#[test]
fn zero_sized_types() {
    let (mut tx, mut rx) = channel::<()>(3);
    for _ in 0..3 {
        tx.try_push(()).unwrap();
    }
    assert!(tx.try_push(()).is_err());
    for _ in 0..3 {
        assert_eq!(rx.try_pop(), Some(()));
    }
    assert_eq!(rx.try_pop(), None);
}

#[test]
fn over_aligned_types() {
    #[derive(Debug, PartialEq, Clone, Copy)]
    #[repr(align(256))]
    struct Big(u64);

    let (mut tx, mut rx) = channel(3);
    for i in 0..scaled(1000) as u64 {
        tx.try_push(Big(i)).unwrap();
        let v = rx.try_pop().unwrap();
        assert_eq!(v, Big(i));
        assert_eq!(&raw const v as usize % 256, 0);
    }
}

/// Counts live instances so we can check that every value is dropped
/// exactly once: no leaks and no double drops.
struct DropCounter(Arc<AtomicUsize>);
impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn items_left_in_queue_are_dropped_exactly_once() {
    let drops = Arc::new(AtomicUsize::new(0));
    {
        let (mut tx, mut rx) = channel(8);
        for _ in 0..8 {
            assert!(tx.try_push(DropCounter(drops.clone())).is_ok());
        }
        // Pop 3 (each is dropped right away), leaving 5 in the queue.
        for _ in 0..3 {
            drop(rx.try_pop().unwrap());
        }
        assert_eq!(drops.load(Ordering::Relaxed), 3);
        // Refill to capacity: 8 in the queue.
        for _ in 0..3 {
            assert!(tx.try_push(DropCounter(drops.clone())).is_ok());
        }
        // A value rejected by try_push goes back to the caller and is
        // dropped by the caller, exactly once.
        let rejected = tx.try_push(DropCounter(drops.clone()));
        assert!(rejected.is_err());
        drop(rejected);
        assert_eq!(drops.load(Ordering::Relaxed), 4);
    }
    // 3 popped + 1 rejected + 8 still in the queue when it was dropped = 12.
    assert_eq!(drops.load(Ordering::Relaxed), 12);
}

#[test]
fn drop_after_wraparound_drops_correct_slots() {
    let drops = Arc::new(AtomicUsize::new(0));
    {
        let (mut tx, mut rx) = channel(4);
        for _ in 0..10 {
            assert!(tx.try_push(DropCounter(drops.clone())).is_ok());
            drop(rx.try_pop());
        }
        for _ in 0..3 {
            assert!(tx.try_push(DropCounter(drops.clone())).is_ok());
        }
    }
    assert_eq!(drops.load(Ordering::Relaxed), 13);
}

#[test]
fn dropping_handles_in_either_order() {
    for producer_first in [true, false] {
        let (mut tx, rx) = channel(4);
        tx.try_push(Box::new(1)).unwrap();
        if producer_first {
            drop(tx);
            drop(rx);
        } else {
            drop(rx);
            drop(tx);
        }
    }
}

#[test]
fn abandonment_is_observed() {
    let (mut tx, mut rx) = channel(4);
    assert!(!tx.is_abandoned() && !rx.is_abandoned());
    tx.try_push(1).unwrap();
    tx.try_push(2).unwrap();
    drop(tx);
    assert!(rx.is_abandoned());
    // Items pushed before the drop are still delivered...
    assert_eq!(rx.pop_spin(), Some(1));
    assert_eq!(rx.pop_spin(), Some(2));
    // ...and then pop_spin returns instead of spinning forever.
    assert_eq!(rx.pop_spin(), None);

    let (mut tx, rx) = channel(1);
    drop(rx);
    assert!(tx.is_abandoned());
    assert_eq!(tx.push_spin(1), Ok(())); // there is still room
    assert_eq!(tx.push_spin(2), Err(2)); // full, and nobody will drain it
}

/// Model-based test: drive the queue and a `VecDeque` with the same random
/// operations, and check that they always agree.
#[test]
fn matches_vecdeque_model() {
    // Small, dependency-free xorshift PRNG.
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut rand = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };

    for cap in [1, 2, 3, 4, 7, 16] {
        let (mut tx, mut rx) = channel(cap);
        let mut model = VecDeque::new();
        let mut next = 0u64;
        for _ in 0..scaled(20_000) {
            match rand() % 4 {
                0 | 1 => {
                    let r = tx.try_push(next);
                    if model.len() < cap {
                        assert_eq!(r, Ok(()));
                        model.push_back(next);
                    } else {
                        assert_eq!(r, Err(next));
                    }
                    next += 1;
                }
                2 => assert_eq!(rx.try_pop(), model.pop_front()),
                _ => assert_eq!(rx.peek(), model.front()),
            }
            assert_eq!(rx.len(), model.len());
            assert_eq!(tx.len(), model.len());
        }
    }
}

/// Two threads, a tiny queue (so it constantly flips between full and empty),
/// and a strict sequence check on every item.
#[test]
fn cross_thread_stress_sequence_check() {
    for cap in [1, 2, 7, 64] {
        let n = scaled(1_000_000) as u64;
        let (mut tx, mut rx) = channel(cap);

        let producer = thread::spawn(move || {
            for i in 0..n {
                tx.push_spin(i).unwrap();
            }
        });

        for expected in 0..n {
            assert_eq!(rx.pop_spin(), Some(expected), "cap={cap}");
        }
        assert_eq!(rx.pop_spin(), None);
        producer.join().unwrap();
    }
}

/// Heap-owning payloads across threads: any reuse-before-read bug corrupts
/// a `Box`, and Miri or the allocator will catch it.
#[test]
fn cross_thread_owned_values() {
    let n = scaled(200_000);
    let (mut tx, mut rx) = channel(16);
    let producer = thread::spawn(move || {
        for i in 0..n {
            tx.push_spin(Box::new(i)).unwrap();
        }
    });
    let mut sum = 0usize;
    while let Some(b) = rx.pop_spin() {
        sum += *b;
    }
    producer.join().unwrap();
    assert_eq!(sum, n * (n - 1) / 2);
}
