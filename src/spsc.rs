//! The bounded, wait-free SPSC ring buffer.

use std::alloc::{self, Layout};
use std::fmt;
use std::hint;
use std::marker::PhantomData;
use std::mem;
use std::ptr::{self, NonNull};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::cache_padded::{CachePadded, FALSE_SHARING_RANGE};

/// State shared between the [`Producer`] and the [`Consumer`].
///
/// Layout (each row starts on its own [`FALSE_SHARING_RANGE`]-aligned block):
///
/// ```text
/// [ head      ]  written by the consumer, read by the producer on its slow path
/// [ tail      ]  written by the producer, read by the consumer on its slow path
/// [ buffer, mask, capacity, abandoned ]  read-only after construction (the
///                                        flag is written once, at drop)
/// ```
///
/// The hot-path state each side owns privately (its own index, plus a cached
/// copy of the peer's index) lives in the `Producer` / `Consumer` handles,
/// not here. Each handle is itself aligned to `FALSE_SHARING_RANGE`, so that
/// state never shares a line with anything else.
#[repr(C)]
struct Shared<T> {
    /// Total number of items popped so far (wrapping). Written only by the consumer.
    head: CachePadded<AtomicUsize>,
    /// Total number of items pushed so far (wrapping). Written only by the producer.
    tail: CachePadded<AtomicUsize>,

    /// `mask + 1` slots, a power of two, aligned to `FALSE_SHARING_RANGE`.
    buffer: NonNull<T>,
    mask: usize,
    /// The usable capacity. May be less than `mask + 1`, because the buffer
    /// is rounded up to a power of two but the requested capacity is kept exactly.
    capacity: usize,
    /// Set by whichever handle is dropped first.
    abandoned: AtomicBool,

    /// `Shared<T>` logically owns values of type `T` (drop check).
    _owns: PhantomData<T>,
}

/// Layout of the slot array. It is aligned to, and padded out to a multiple of,
/// `FALSE_SHARING_RANGE`, so that no other heap allocation can share a cache
/// line with the first or last slot. The usual alternative is to over-allocate
/// padding slots at each end; aligning the allocation costs less memory and
/// needs no index offset on the hot path.
fn buffer_layout<T>(slots: usize) -> Layout {
    let layout = Layout::array::<T>(slots);
    // Ablation (experiments only): a plain allocation with `T`'s natural
    // alignment, as a `Vec` would use.
    if cfg!(spsc_ablation = "unaligned_buf") {
        return layout.expect("spsc: capacity overflow");
    }
    layout
        .and_then(|l| l.align_to(FALSE_SHARING_RANGE))
        .map(|l| l.pad_to_align())
        .expect("spsc: capacity overflow")
}

/// Creates a bounded SPSC queue that holds exactly `capacity` items, and
/// returns its two endpoints.
///
/// The underlying buffer is rounded up to a power of two internally, so that
/// index wrap-around is a single `AND`. The capacity you ask for is still
/// enforced exactly.
///
/// # Panics
///
/// Panics if `capacity == 0` or if the buffer size overflows `isize::MAX` bytes.
///
/// # Examples
///
/// ```
/// let (mut tx, mut rx) = cheshire::channel::<u64>(1024);
///
/// let producer = std::thread::spawn(move || {
///     for i in 0..10_000 {
///         tx.push_spin(i).unwrap();
///     }
/// });
///
/// for i in 0..10_000 {
///     assert_eq!(rx.pop_spin(), Some(i));
/// }
/// producer.join().unwrap();
/// ```
#[must_use]
pub fn channel<T>(capacity: usize) -> (Producer<T>, Consumer<T>) {
    channel_starting_at(capacity, 0)
}

/// Like [`channel`], but with both indices starting at `start`. Tests use it
/// to exercise `usize` wrap-around without pushing 2^64 items.
fn channel_starting_at<T>(capacity: usize, start: usize) -> (Producer<T>, Consumer<T>) {
    assert!(capacity > 0, "spsc: capacity must be non-zero");
    let slots = capacity
        .checked_next_power_of_two()
        .expect("spsc: capacity overflow");
    let layout = buffer_layout::<T>(slots);

    let buffer = if layout.size() == 0 {
        // Zero-sized T: nothing to allocate. Every slot pointer is the same
        // well-aligned dangling pointer, which is valid for ZST reads/writes.
        NonNull::dangling()
    } else {
        // SAFETY: `layout` has non-zero size.
        let raw = unsafe { alloc::alloc(layout) }.cast::<T>();
        NonNull::new(raw).unwrap_or_else(|| alloc::handle_alloc_error(layout))
    };

    let shared = Arc::new(Shared {
        head: CachePadded::new(AtomicUsize::new(start)),
        tail: CachePadded::new(AtomicUsize::new(start)),
        buffer,
        mask: slots - 1,
        capacity,
        abandoned: AtomicBool::new(false),
        _owns: PhantomData,
    });

    let producer = Producer {
        #[cfg(not(spsc_ablation = "no_handle_align"))]
        _align: CachePadded::new(()),
        shared: Arc::clone(&shared),
        buffer,
        mask: slots - 1,
        capacity,
        tail: start,
        cached_head: start,
    };
    let consumer = Consumer {
        #[cfg(not(spsc_ablation = "no_handle_align"))]
        _align: CachePadded::new(()),
        shared,
        buffer,
        mask: slots - 1,
        head: start,
        cached_tail: start,
    };
    (producer, consumer)
}

impl<T> Drop for Shared<T> {
    fn drop(&mut self) {
        // We hold the last reference, and `Arc`'s drop fence ordered all of
        // the other handle's writes before this, so plain reads are fine.
        let head = *self.head.get_mut();
        let tail = *self.tail.get_mut();

        if mem::needs_drop::<T>() {
            let mut i = head;
            while i != tail {
                // SAFETY: slots in [head, tail) hold initialised values that
                // nobody else can observe any more. Each is dropped exactly once.
                unsafe { ptr::drop_in_place(self.buffer.as_ptr().add(i & self.mask)) };
                i = i.wrapping_add(1);
            }
        }

        let layout = buffer_layout::<T>(self.mask + 1);
        if layout.size() != 0 {
            // SAFETY: allocated in `channel_starting_at` with this exact layout.
            unsafe { alloc::dealloc(self.buffer.as_ptr().cast(), layout) };
        }
    }
}

// ---------------------------------------------------------------------------
// Producer
// ---------------------------------------------------------------------------

/// The sending half of an SPSC queue, created by [`channel`].
///
/// A `Producer` is `Send` but **not** `Sync`, and its push methods take
/// `&mut self`, so the compiler enforces the "single producer" part of the
/// contract. There is no way to call `try_push` from two threads at once
/// without `unsafe`.
///
/// It cannot be cloned:
///
/// ```compile_fail
/// let (tx, _rx) = cheshire::channel::<u32>(8);
/// let tx2 = tx.clone(); // error: no method named `clone`
/// ```
///
/// It cannot be shared between threads:
///
/// ```compile_fail
/// fn assert_sync<T: Sync>(_: &T) {}
/// let (tx, _rx) = cheshire::channel::<u32>(8);
/// assert_sync(&tx); // error: `Producer<u32>` cannot be shared between threads
/// ```
///
/// It only crosses threads if `T` does:
///
/// ```compile_fail
/// let (tx, _rx) = cheshire::channel::<std::rc::Rc<u32>>(8);
/// std::thread::spawn(move || drop(tx)); // error: `Rc<u32>` cannot be sent between threads
/// ```
pub struct Producer<T> {
    /// Zero-sized, but raises the handle's alignment to `FALSE_SHARING_RANGE`.
    /// Rust rounds a type's size up to its alignment, so every `Producer`
    /// gets a false-sharing range to itself wherever the user stores it
    /// (stack, `Box`, struct field, thread closure). Without this, `tail` and
    /// `cached_head`, written on every push, could share a line with
    /// whatever the consumer thread happens to be touching.
    #[cfg(not(spsc_ablation = "no_handle_align"))]
    _align: CachePadded<()>,
    shared: Arc<Shared<T>>,
    // Copies of the read-only shared fields, so the hot path does not need to
    // dereference the `Arc`. The raw pointer also makes the handle `!Sync`.
    buffer: NonNull<T>,
    mask: usize,
    capacity: usize,
    /// Our own index. It is the authoritative copy, so we never load the atomic.
    tail: usize,
    /// Last observed value of the consumer's `head`. It may be stale, but only
    /// in the conservative direction: the queue may have more free space than
    /// it says, never less.
    cached_head: usize,
}

// Each handle occupies exactly one false-sharing range, whatever `T` is.
#[cfg(not(spsc_ablation = "no_handle_align"))]
const _: () = {
    assert!(mem::align_of::<Producer<u8>>() == FALSE_SHARING_RANGE);
    assert!(mem::size_of::<Producer<u8>>() == FALSE_SHARING_RANGE);
    assert!(mem::align_of::<Consumer<u8>>() == FALSE_SHARING_RANGE);
    assert!(mem::size_of::<Consumer<u8>>() == FALSE_SHARING_RANGE);
};

// SAFETY: moving the producer to another thread moves `T` values with it,
// which is sound iff `T: Send`. All shared state is accessed atomically, or
// through slots that the SPSC protocol hands out exclusively.
unsafe impl<T: Send> Send for Producer<T> {}

impl<T> Producer<T> {
    // Buffer pointer, mask and capacity for the hot path: the handle's own
    // copies, which live on its private cache line. The `hdr` ablation
    // (experiments only) reads them from the shared header instead, as a
    // design without handle-local copies would.
    #[inline]
    fn hot_buffer(&self) -> NonNull<T> {
        if cfg!(spsc_ablation = "hdr") {
            self.shared.buffer
        } else {
            self.buffer
        }
    }
    #[inline]
    fn hot_mask(&self) -> usize {
        if cfg!(spsc_ablation = "hdr") {
            self.shared.mask
        } else {
            self.mask
        }
    }
    #[inline]
    fn hot_capacity(&self) -> usize {
        if cfg!(spsc_ablation = "hdr") {
            self.shared.capacity
        } else {
            self.capacity
        }
    }

    /// Attempts to push `value` without blocking.
    ///
    /// # Errors
    ///
    /// Returns `Err(value)` if the queue is full, handing ownership back to
    /// the caller.
    ///
    /// The fast path touches only producer-private state, one slot, and one
    /// `Release` store. The consumer's cache line is read only when the
    /// cached view says the queue is full.
    #[inline]
    pub fn try_push(&mut self, value: T) -> Result<(), T> {
        if self.tail.wrapping_sub(self.cached_head) == self.hot_capacity() {
            hint::cold_path();
            // Acquire: the consumer's reads of the slots it freed must happen
            // before we overwrite those slots.
            self.cached_head = self.shared.head.load(Ordering::Acquire);
            if self.tail.wrapping_sub(self.cached_head) == self.hot_capacity() {
                return Err(value);
            }
        }

        // SAFETY: `tail - head < capacity <= mask + 1`, so slot `tail & mask`
        // is empty, and the consumer will not touch it until it observes the
        // store below.
        unsafe {
            self.hot_buffer()
                .as_ptr()
                .add(self.tail & self.hot_mask())
                .write(value);
        }
        self.tail = self.tail.wrapping_add(1);
        // Release: publishes the slot write above to the consumer.
        self.shared.tail.store(self.tail, Ordering::Release);
        Ok(())
    }

    /// Pushes `value`, busy-waiting while the queue is full.
    ///
    /// This spins without yielding to the OS, which is the right trade-off
    /// when each thread has a dedicated core, and the wrong one otherwise.
    ///
    /// # Errors
    ///
    /// Returns `Err(value)` if the queue is full and the [`Consumer`] has
    /// been dropped, because it would never be drained.
    #[inline]
    pub fn push_spin(&mut self, mut value: T) -> Result<(), T> {
        loop {
            match self.try_push(value) {
                Ok(()) => return Ok(()),
                Err(v) => value = v,
            }
            if self.is_abandoned() {
                return Err(value);
            }
            hint::spin_loop();
        }
    }

    /// Maximum number of items the queue can hold.
    #[inline]
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Number of items currently in the queue.
    ///
    /// This is exact as far as the producer can tell, but the consumer may
    /// pop concurrently, so the true value may be lower. It reads the
    /// consumer's cache line, so avoid calling it in a hot loop.
    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        self.tail
            .wrapping_sub(self.shared.head.load(Ordering::Acquire))
    }

    /// Returns `true` if the queue is empty (see the caveats on [`len`](Self::len)).
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns `true` if the queue is full (see the caveats on [`len`](Self::len)).
    #[inline]
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.len() == self.capacity
    }

    /// Returns `true` if the [`Consumer`] has been dropped.
    #[inline]
    #[must_use]
    pub fn is_abandoned(&self) -> bool {
        self.shared.abandoned.load(Ordering::Acquire)
    }
}

impl<T> Drop for Producer<T> {
    fn drop(&mut self) {
        // Release: a consumer that sees `abandoned` also sees every push.
        self.shared.abandoned.store(true, Ordering::Release);
    }
}

impl<T> fmt::Debug for Producer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Producer")
            .field("capacity", &self.capacity)
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}

// ---------------------------------------------------------------------------
// Consumer
// ---------------------------------------------------------------------------

/// The receiving half of an SPSC queue, created by [`channel`].
///
/// Like [`Producer`], it is `Send`, not `Sync`, not `Clone`, and its pop
/// methods take `&mut self`.
pub struct Consumer<T> {
    /// See `Producer::_align`.
    #[cfg(not(spsc_ablation = "no_handle_align"))]
    _align: CachePadded<()>,
    shared: Arc<Shared<T>>,
    buffer: NonNull<T>,
    mask: usize,
    /// Our own index. It is the authoritative copy.
    head: usize,
    /// Last observed value of the producer's `tail`. It may be stale, but only
    /// in the conservative direction: the queue may hold more items than it
    /// says, never fewer.
    cached_tail: usize,
}

// SAFETY: see `Producer`.
unsafe impl<T: Send> Send for Consumer<T> {}

impl<T> Consumer<T> {
    // Hot-path buffer pointer and mask; see `Producer::hot_buffer`.
    #[inline]
    fn hot_buffer(&self) -> NonNull<T> {
        if cfg!(spsc_ablation = "hdr") {
            self.shared.buffer
        } else {
            self.buffer
        }
    }
    #[inline]
    fn hot_mask(&self) -> usize {
        if cfg!(spsc_ablation = "hdr") {
            self.shared.mask
        } else {
            self.mask
        }
    }

    /// Refreshes `cached_tail` if needed. Returns `true` if at least one item
    /// is available to read.
    #[inline]
    fn has_item(&mut self) -> bool {
        if self.head == self.cached_tail {
            hint::cold_path();
            // Acquire: synchronises with the producer's Release store, making
            // the slot contents visible.
            self.cached_tail = self.shared.tail.load(Ordering::Acquire);
            if self.head == self.cached_tail {
                return false;
            }
        }
        true
    }

    /// Attempts to pop an item without blocking. Returns `None` if the queue
    /// is empty.
    #[inline]
    pub fn try_pop(&mut self) -> Option<T> {
        if !self.has_item() {
            return None;
        }
        // SAFETY: `head != tail`, so slot `head & mask` holds an initialised
        // value published by the producer. We move it out and then advance
        // `head`, so the value is never read or dropped twice.
        let value = unsafe {
            self.hot_buffer()
                .as_ptr()
                .add(self.head & self.hot_mask())
                .read()
        };
        self.head = self.head.wrapping_add(1);
        // Release: our read of the slot happens-before the producer reuses it.
        self.shared.head.store(self.head, Ordering::Release);
        Some(value)
    }

    /// Pops an item, busy-waiting while the queue is empty.
    ///
    /// Returns `None` only when the queue is empty and the [`Producer`] has
    /// been dropped. Every item pushed before the drop is still delivered.
    #[inline]
    pub fn pop_spin(&mut self) -> Option<T> {
        loop {
            if let Some(value) = self.try_pop() {
                return Some(value);
            }
            if self.is_abandoned() {
                // The Acquire load of `abandoned` synchronises with the
                // producer's Release store in `drop`, so this final attempt
                // sees every item it pushed.
                return self.try_pop();
            }
            hint::spin_loop();
        }
    }

    /// Returns a reference to the next item without removing it.
    ///
    /// The borrow checker makes sure the reference cannot outlive the next
    /// `try_pop`.
    #[inline]
    pub fn peek(&mut self) -> Option<&T> {
        if !self.has_item() {
            return None;
        }
        // SAFETY: as in `try_pop`. The producer will not touch this slot
        // until `head` advances, which needs `&mut self`.
        Some(unsafe { &*self.buffer.as_ptr().add(self.head & self.mask) })
    }

    /// Maximum number of items the queue can hold.
    #[inline]
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.shared.capacity
    }

    /// Number of items currently in the queue.
    ///
    /// The producer may push concurrently, so the true value may be higher.
    /// It reads the producer's cache line, so avoid calling it in a hot loop.
    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        self.shared
            .tail
            .load(Ordering::Acquire)
            .wrapping_sub(self.head)
    }

    /// Returns `true` if the queue is empty (see the caveats on [`len`](Self::len)).
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns `true` if the [`Producer`] has been dropped. Items may still
    /// be waiting in the queue.
    #[inline]
    #[must_use]
    pub fn is_abandoned(&self) -> bool {
        self.shared.abandoned.load(Ordering::Acquire)
    }
}

impl<T> Drop for Consumer<T> {
    fn drop(&mut self) {
        self.shared.abandoned.store(true, Ordering::Release);
    }
}

impl<T> fmt::Debug for Consumer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Consumer")
            .field("capacity", &self.capacity())
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}

// ---------------------------------------------------------------------------
// Batched operations (experimental)
// ---------------------------------------------------------------------------
//
// A batch of `n` items costs at most one peer-index reload and exactly one
// `Release` store, instead of up to `n` of each. It also hands the other core
// one index update per batch rather than one per item, which is what limits
// single-item throughput when the consumer keeps catching up with the
// producer. Latency of the single-item API is unaffected: these are separate
// methods.

impl<T> Producer<T> {
    /// Free slots, reloading the consumer's index only if the cached view
    /// shows fewer than `wanted`.
    #[inline]
    fn free_slots(&mut self, wanted: usize) -> usize {
        let free = self.capacity - self.tail.wrapping_sub(self.cached_head);
        if free >= wanted {
            return free;
        }
        // Acquire: as in `try_push`.
        self.cached_head = self.shared.head.load(Ordering::Acquire);
        self.capacity - self.tail.wrapping_sub(self.cached_head)
    }

    /// Publishes `n` slots written since the last publish.
    #[inline]
    fn commit(&mut self, n: usize) {
        self.tail = self.tail.wrapping_add(n);
        // Release: publishes all `n` slot writes at once.
        self.shared.tail.store(self.tail, Ordering::Release);
    }

    /// **Experimental.** Copies as many items from the front of `items` as
    /// fit, and returns how many were pushed (possibly 0).
    ///
    /// One `memcpy` (two if the batch wraps around the end of the buffer),
    /// then a single `Release` store.
    ///
    /// ```
    /// let (mut tx, mut rx) = cheshire::channel::<u32>(4);
    /// assert_eq!(tx.push_slice(&[1, 2, 3, 4, 5, 6]), 4); // only 4 fit
    /// let mut out = [0; 8];
    /// assert_eq!(rx.pop_slice(&mut out), 4);
    /// assert_eq!(out[..4], [1, 2, 3, 4]);
    /// ```
    #[inline]
    pub fn push_slice(&mut self, items: &[T]) -> usize
    where
        T: Copy,
    {
        let n = items.len().min(self.free_slots(items.len()));
        if n == 0 {
            return 0;
        }
        let start = self.tail & self.mask;
        let first = n.min(self.mask + 1 - start);
        // SAFETY: `n <= free`, so slots [tail, tail + n) (mod buffer length)
        // are empty and owned by the producer until the commit below. The
        // two ranges [start, start + first) and [0, n - first) are in bounds
        // and do not overlap each other, the unread region, or `items`
        // (which the caller borrows, so it cannot alias the queue's buffer).
        unsafe {
            let buf = self.buffer.as_ptr();
            ptr::copy_nonoverlapping(items.as_ptr(), buf.add(start), first);
            // Only when the batch wraps around the end of the buffer; an
            // unconditional zero-length copy still costs a `memcpy` call.
            if first < n {
                ptr::copy_nonoverlapping(items.as_ptr().add(first), buf, n - first);
            }
        }
        self.commit(n);
        n
    }

    /// **Experimental.** Pushes items from `iter` until it is exhausted or
    /// the queue is full, and returns how many were pushed.
    ///
    /// The iterator is only advanced when there is room, so no item is ever
    /// taken from it and then dropped: whatever is left can be pushed later.
    /// All items are published with a single `Release` store at the end. If
    /// the iterator panics, the items written so far are leaked rather than
    /// published (memory-safe, but they are never dropped).
    ///
    /// ```
    /// let (mut tx, mut rx) = cheshire::channel::<String>(2);
    /// let mut words = ["a", "b", "c"].map(String::from).into_iter();
    /// assert_eq!(tx.push_iter(&mut words), 2);
    /// assert_eq!(words.next().as_deref(), Some("c")); // not lost
    /// assert_eq!(rx.try_pop().as_deref(), Some("a"));
    /// ```
    pub fn push_iter<I: IntoIterator<Item = T>>(&mut self, iter: I) -> usize {
        let mut iter = iter.into_iter();
        let free = self.free_slots(iter.size_hint().0.max(1));
        let mut n = 0;
        while n < free {
            let Some(value) = iter.next() else { break };
            // SAFETY: `n < free`, so this slot is empty and unpublished.
            unsafe {
                self.buffer
                    .as_ptr()
                    .add(self.tail.wrapping_add(n) & self.mask)
                    .write(value);
            }
            n += 1;
        }
        if n > 0 {
            self.commit(n);
        }
        n
    }
}

impl<T> Consumer<T> {
    /// Items available, reloading the producer's index only if the cached
    /// view shows fewer than `wanted`.
    #[inline]
    fn available(&mut self, wanted: usize) -> usize {
        let available = self.cached_tail.wrapping_sub(self.head);
        if available >= wanted {
            return available;
        }
        // Acquire: as in `has_item`.
        self.cached_tail = self.shared.tail.load(Ordering::Acquire);
        self.cached_tail.wrapping_sub(self.head)
    }

    /// Hands `n` consumed slots back to the producer.
    #[inline]
    fn release(&mut self, n: usize) {
        self.head = self.head.wrapping_add(n);
        // Release: our reads of all `n` slots happen-before their reuse.
        self.shared.head.store(self.head, Ordering::Release);
    }

    /// **Experimental.** Copies up to `out.len()` items into the front of
    /// `out`, and returns how many were popped (possibly 0).
    ///
    /// At most two `memcpy`s, followed by a single `Release` store.
    #[inline]
    pub fn pop_slice(&mut self, out: &mut [T]) -> usize
    where
        T: Copy,
    {
        let n = out.len().min(self.available(out.len()));
        if n == 0 {
            return 0;
        }
        let start = self.head & self.mask;
        let first = n.min(self.mask + 1 - start);
        // SAFETY: `n <= available`, so slots [head, head + n) hold values
        // published by the producer, which will not touch them until the
        // release below. `out` is a unique borrow, so it cannot overlap the
        // buffer. `T: Copy`, so copying out leaves nothing to drop.
        unsafe {
            let buf = self.buffer.as_ptr();
            ptr::copy_nonoverlapping(buf.add(start), out.as_mut_ptr(), first);
            if first < n {
                ptr::copy_nonoverlapping(buf, out.as_mut_ptr().add(first), n - first);
            }
        }
        self.release(n);
        n
    }

    /// **Experimental.** Moves up to `max` items, in order, into `f`, and
    /// returns how many were popped.
    ///
    /// All popped slots are handed back with a single `Release` store at the
    /// end. If `f` panics, the items it already received (including the one
    /// it panicked on) still count as popped, so none is dropped twice.
    ///
    /// ```
    /// let (mut tx, mut rx) = cheshire::channel::<String>(8);
    /// tx.push_iter(["x", "y", "z"].map(String::from));
    /// let mut got = Vec::new();
    /// assert_eq!(rx.pop_batch(2, |s| got.push(s)), 2);
    /// assert_eq!(got, ["x", "y"]);
    /// ```
    pub fn pop_batch<F: FnMut(T)>(&mut self, max: usize, mut f: F) -> usize {
        /// Releases however many items were moved out, even on unwind.
        struct Guard<'a, T> {
            consumer: &'a mut Consumer<T>,
            taken: usize,
        }
        impl<T> Drop for Guard<'_, T> {
            fn drop(&mut self) {
                if self.taken > 0 {
                    self.consumer.release(self.taken);
                }
            }
        }

        let n = max.min(self.available(max));
        let mut guard = Guard {
            consumer: self,
            taken: 0,
        };
        while guard.taken < n {
            let c = &*guard.consumer;
            let slot = c.head.wrapping_add(guard.taken) & c.mask;
            // SAFETY: `taken < n <= available`, so this slot holds a
            // published value that has not been moved out yet.
            let value = unsafe { c.buffer.as_ptr().add(slot).read() };
            // Count it before calling `f`: from here on, `f` owns it.
            guard.taken += 1;
            f(value);
        }
        n
    }
}

// ---------------------------------------------------------------------------
// Experiments-only introspection
// ---------------------------------------------------------------------------

#[cfg(spsc_experiments)]
impl<T> Producer<T> {
    /// (shared header address, slot buffer address). Only built with
    /// `--cfg spsc_experiments`, for the address-pattern report in
    /// `experiments/`.
    #[doc(hidden)]
    pub fn experiment_addresses(&self) -> (usize, usize) {
        (
            Arc::as_ptr(&self.shared) as usize,
            self.buffer.as_ptr() as usize,
        )
    }
}

// ---------------------------------------------------------------------------
// Tests that need private access
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Free-running indices must survive wrapping past `usize::MAX`.
    #[test]
    fn indices_wrap_around_usize_max() {
        let cap = 5;
        let (mut tx, mut rx) = channel_starting_at::<u64>(cap, usize::MAX - 7);
        let mut next_push = 0u64;
        let mut next_pop = 0u64;
        for _ in 0..10 {
            while tx.try_push(next_push).is_ok() {
                next_push += 1;
            }
            assert_eq!(tx.len(), cap);
            while let Some(v) = rx.try_pop() {
                assert_eq!(v, next_pop);
                next_pop += 1;
            }
            assert!(rx.is_empty());
        }
        assert_eq!(next_push, 50);
        assert_eq!(next_pop, 50);
    }

    #[test]
    fn hot_state_is_not_in_shared_lines() {
        // head and tail must sit in different false-sharing ranges.
        let (tx, _rx) = channel::<u8>(4);
        let head = &raw const *tx.shared.head as usize;
        let tail = &raw const *tx.shared.tail as usize;
        assert!(head.abs_diff(tail) >= FALSE_SHARING_RANGE);
        assert_eq!(head % FALSE_SHARING_RANGE, 0);
        assert_eq!(tail % FALSE_SHARING_RANGE, 0);
        assert_eq!(tx.buffer.as_ptr() as usize % FALSE_SHARING_RANGE, 0);
    }

    #[test]
    fn handles_keep_their_alignment_wherever_they_live() {
        // Adjacent handles in a struct, a Box, and a thread closure must each
        // start on their own false-sharing range.
        struct Both {
            tx: Producer<u64>,
            rx: Consumer<u64>,
        }
        let (tx, rx) = channel::<u64>(4);
        let both = Box::new(Both { tx, rx });
        let tx_addr = &raw const both.tx as usize;
        let rx_addr = &raw const both.rx as usize;
        assert_eq!(tx_addr % FALSE_SHARING_RANGE, 0);
        assert_eq!(rx_addr % FALSE_SHARING_RANGE, 0);
        assert!(tx_addr.abs_diff(rx_addr) >= FALSE_SHARING_RANGE);

        let Both { tx, rx } = *both;
        let addr = std::thread::spawn(move || {
            let tx = tx;
            &raw const tx as usize
        })
        .join()
        .unwrap();
        assert_eq!(addr % FALSE_SHARING_RANGE, 0);
        drop(rx);
    }
}
