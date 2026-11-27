//! A bounded, wait-free, single-producer / single-consumer (SPSC) queue.
//!
//! ```
//! let (mut tx, mut rx) = cheshire::channel::<u32>(4);
//!
//! tx.try_push(1).unwrap();
//! tx.try_push(2).unwrap();
//! assert_eq!(rx.peek(), Some(&1));
//! assert_eq!(rx.try_pop(), Some(1));
//! assert_eq!(rx.try_pop(), Some(2));
//! assert_eq!(rx.try_pop(), None);
//! ```
//!
//! # Design
//!
//! The queue is a classic bounded ring buffer with the following properties:
//!
//! * **Cached peer indices.** Each side keeps a private, possibly stale copy
//!   of the other side's index. It only re-reads the shared atomic when that
//!   copy says the queue is full (producer) or empty (consumer). In steady
//!   state, a push or pop touches no cache line written by the other core,
//!   apart from the slot itself.
//! * **No false sharing.** `head` and `tail` each occupy their own 128-byte
//!   block (see [`FALSE_SHARING_RANGE`] for why 128 rather than 64). So does
//!   each handle, whose private fields are written on every operation. The
//!   handles are aligned to 128 bytes themselves, so this holds wherever the
//!   caller stores them. The slot buffer is a separate allocation, aligned
//!   and padded to the same granularity.
//! * **The type system enforces SPSC.** The queue is split into a
//!   [`Producer`] and a [`Consumer`]. Each is `Send` but not `Sync` or
//!   `Clone`, and takes `&mut self`, so a second producer or consumer is a
//!   compile error rather than a documented rule.
//! * **No wasted slot.** A textbook ring buffer allocates `capacity + 1`
//!   slots to tell "full" apart from "empty". This queue uses free-running
//!   `usize` counters (`tail - head == len`, wrapping arithmetic) with a
//!   power-of-two buffer and an `AND` mask. The capacity you request is
//!   honoured exactly, even when it is not a power of two.
//! * **Owner index is never re-loaded.** Each handle keeps the authoritative
//!   copy of its own index in a plain field, and only ever *stores* the
//!   atomic.
//!
//! # Memory ordering
//!
//! The protocol needs exactly one `Release` store and, on the slow path, one
//! `Acquire` load per operation:
//!
//! * The producer writes the slot, then stores `tail` with `Release`. The
//!   consumer loads `tail` with `Acquire`, then reads the slot.
//! * The consumer reads the slot, then stores `head` with `Release`. The
//!   producer loads `head` with `Acquire` before overwriting the slot.
//!
//! No `SeqCst` and no read-modify-write instructions are used. On x86-64,
//! the push and pop fast paths compile to plain `mov`s.

#![warn(
    missing_docs,
    unsafe_op_in_unsafe_fn,
    clippy::undocumented_unsafe_blocks
)]

mod cache_padded;
mod spsc;

pub use cache_padded::FALSE_SHARING_RANGE;
pub use spsc::{Consumer, Producer, channel};
