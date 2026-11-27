# cheshire

A bounded, wait-free, single-producer / single-consumer queue in Rust, plus a
benchmark suite comparing it with [`rtrb`](https://crates.io/crates/rtrb), the
standard library's bounded channel, and a mutex baseline.

```rust
let (mut tx, mut rx) = cheshire::channel::<u64>(1024);

std::thread::spawn(move || {
    for i in 0..1_000 {
        tx.push_spin(i).unwrap();
    }
});

for i in 0..1_000 {
    assert_eq!(rx.pop_spin(), Some(i));
}
```

## Design

- **Cached peer indices.** Each side keeps a private, possibly stale copy of
  the other side's index, and re-reads the shared atomic only when the queue
  looks full (producer) or empty (consumer).
- **No false sharing.** The two shared indices, and each handle's private
  state, each occupy their own 128-byte block. On x86-64 the spatial
  prefetcher pulls cache lines in 128-byte pairs, so 64 is not enough.
- **The compiler enforces SPSC.** `Producer` and `Consumer` are `Send` but not
  `Sync` or `Clone`, and take `&mut self`. A second producer does not compile.
- **Exact capacity, no wasted slot.** Free-running indices with a
  power-of-two buffer and an `AND` mask.
- **Release/Acquire only.** No `SeqCst`, no read-modify-write instructions;
  the push and pop fast paths compile to plain `mov`s on x86-64.

API: `try_push`, `push_spin`, `try_pop`, `pop_spin`, `peek`, `len`,
`is_empty`, `is_full`, `capacity`, `is_abandoned`. Experimental batch API:
`push_slice`, `push_iter`, `pop_slice`, `pop_batch`.

## Correctness

```sh
cargo test                                   # unit, integration, doc and compile-fail tests
cargo +nightly miri test                     # undefined behaviour and data races
```

The test suite covers edge-case capacities, zero-sized and over-aligned
types, exactly-once drops, panic safety of the batch API, model-based tests
against `VecDeque`, and cross-thread stress tests. CI also runs Miri across
multiple scheduler seeds and ThreadSanitizer.

## Benchmarks

```sh
cargo bench --bench spsc -- 0 2                       # consumer cpu, producer cpu
cargo bench --bench spsc -- 0 2 --only ours,rtrb      # subset of queues
cargo run --release --example batchbench -- 0 2       # batch API vs batch size
```

Pin the two threads to different physical cores (not hyperthread siblings).
For stable numbers, fix the CPU frequency (performance governor, turbo boost
off).

The suite measures throughput with plenty of slack (decoupled) and with a full
queue (bounded), warm and cache-cold round-trip time, and per-round-trip
latency percentiles timed with the TSC. Queues run in a balanced Latin-square
order, and results are medians across rounds.

Results on an AMD Ryzen 9 5900HS (Zen 3), performance governor, boost off,
cpu0 / cpu2:

| queue | decoupled Mops/s | bounded Mops/s | RTT warm ns | RTT cold ns | p50 | p99 | p99.9 | p99.99 |
|---|---|---|---|---|---|---|---|---|
| **this crate** | 358 | 360 | **115** | **131** | **160** | **250** | **1042** | 4107 |
| rtrb 0.4.1 | **410** | **382** | 126 | 223 | 170 | **250** | 1172 | **3636** |
| std `sync_channel` | 153 | 107 | 270 | 325 | 280 | 451 | 1543 | 5459 |
| `Mutex<VecDeque>` | 23 | 18 | 411 | 483 | 371 | 1623 | 2374 | 6702 |

Percentiles are per round trip, in ns, and include about 30 ns of timer
overhead. Above p99.9, OS noise on non-isolated cores dominates for every
queue.

What the numbers show. Every claim below is reproduced by
`experiments/run.py`, which also checks it. Four full runs on this machine
passed every check; `experiments/README.md` summarises them and maps each
claim to its experiment. Run output is regenerated locally and not committed.

- **Warm caches:** a ~110–120 ns median round trip (p99 ~250 ns) in every
  memory layout tested: 16 stack offsets, boxed and padded handles, 8 heap
  layouts, and separate processes. With rtrb's handles in a clean placement
  the two queues are within ~10% of each other, with the same queue-header
  traffic between cores, and rtrb has higher single-item throughput.
- **Placement independence:** rtrb's warm round trip ranged ~110–300 ns
  depending on where its 24-byte handles landed. ASLR picks the placement,
  so the same binary varies from run to run; with ASLR off it doesn't. In a
  controlled sweep, every placement where no cache line was shared between
  the two threads was faster than every placement where one was, and the
  worst was ~2.4x the best. `perf c2c` recordings, of the lab and of the
  benchmark binary itself, with ASLR on and off, show the line bouncing
  between cores in the slow runs: the stack line holding both threads'
  handles, carrying a majority (typically ~90%) of all cross-core loads. In
  the fast runs it carries none. This crate's handles are 128-byte aligned, so
  they never share a line. Removing the alignment makes it slow
  (~170–290 ns) at every offset.
- **Cache-cold queue state:** in the suite's sequential walk this crate is
  ~40% faster, but that lead comes from glibc's allocator: with plain
  alignment our buffers would be placed like rtrb's (same result), and with
  mimalloc the lead falls to within ~10%. Walking the queues in random order
  with 64K+ queue pairs, this crate is ~10–15% faster under both allocators,
  because each handle keeps its own copy of the buffer pointer, mask and
  capacity; reading them from the shared header, as rtrb does, reproduces
  rtrb's result. At 16K pairs rtrb is ~20–30% faster: our padding gives a
  larger working set, which leaves L3 sooner.

Batched API (`examples/batchbench`): ~880M items/s at batch size 256, on par
with rtrb's chunk API.

## Layout

```
src/spsc.rs           the queue (and the experimental batch API)
src/cache_padded.rs   128-byte padding
tests/                integration tests
benches/spsc.rs       benchmark suite
examples/batchbench   batch-size sweep
experiments/          experiments and checks behind every performance claim
WORKLOG.md            development log and measurements
```
