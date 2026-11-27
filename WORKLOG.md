# Worklog

## 2026-11-26

Machine for all measurements: AMD Ryzen 9 5900HS (Zen 3, 8 cores / 16 threads,
one CCX, shared 16 MiB L3), laptop on AC power. Producer and consumer pinned to
cpu0 and cpu2 (different physical cores; cpu0/cpu1 and cpu2/cpu3 are SMT
siblings).

### 1. Review of v1

v1 had three queues (`MutexQueue`, `AtomicQueue`, `AtomicCachedQueue`),
`i32`-only, with a compile-time capacity of 2^17 and a throughput-only
benchmark.

Problems found:

- **Undefined behaviour in both lock-free queues, confirmed by Miri** (data
  race reported in each):
  - `AtomicQueue`: producer and consumer each created a `&mut Vec` to the whole
    buffer at the same time (`atomic_queue.rs:52` vs `:70`).
  - `AtomicCachedQueue`: the producer held a `&mut` to its whole index struct
    while the consumer atomically loaded a field of the same struct
    (`cached_queue.rs:60` vs `:75`).
- **Unsound API**: `push(&self)` / `pop(&self)` were safe methods on a `Sync`
  type, so safe code could push from two threads.
- "latency/item" was elapsed time / item count, i.e. inverse throughput, not
  latency.
- 64-byte padding (128 is needed on x86-64 because of the L2 spatial
  prefetcher), one slot always wasted, no tests, CI or docs.

### 2. Rewrite

- `channel::<T>(capacity) -> (Producer<T>, Consumer<T>)`, the same shape as
  `std::sync::mpsc::sync_channel`. Handles are `Send`, not `Sync`, not
  `Clone`, and take `&mut self`, so SPSC misuse does not compile
  (`compile_fail` doctests verified to fail for the intended reason).
- Generic `T`, runtime capacity honoured exactly (buffer rounded up to a power
  of two internally).
- Free-running `usize` indices with an `AND` mask: no wasted slot, wrap past
  `usize::MAX` tested.
- Each side keeps its own index and a cached copy of the peer index in its
  handle; the peer atomic is read only when the cache says full or empty.
- `head` / `tail` on separate 128-byte blocks; slot buffer aligned and padded
  to 128 bytes.
- API: `try_push` (returns the value on full), `push_spin` / `pop_spin`
  (busy-wait; return instead of hanging if the other side is dropped),
  `try_pop`, `peek`, `len`, `is_empty`, `is_full`, `capacity`, `is_abandoned`.
- Release/Acquire only, no `SeqCst`, no RMW. Checked the assembly: push and pop
  fast paths are plain `mov`s with no `lock` prefix or fence.

### 3. Verification

- 16 integration tests (edge-case capacities, ZSTs, over-aligned types, drop
  counting, abandonment, a model-based test against `VecDeque`, cross-thread
  stress tests with sequence checks), 3 unit tests, 5 doctests (3 of them
  `compile_fail`).
- Miri with `-Zmiri-strict-provenance`: clean. Threaded tests across 16
  scheduler seeds: clean.
- ThreadSanitizer: clean.
- Clippy pedantic and rustfmt: clean.
- CI (`.github/workflows/ci.yml`): tests on Linux and macOS, lint, Miri, TSan.
  Not yet run on GitHub.

### 4. Benchmark environment

Built `examples/quickbench.rs` (since removed; see section 9): 20M `u64`s through a capacity-4096 queue, one
warmup, N timed runs, prints min / median / max and spread.

| Run | Governor / EPP / boost | Median Mops/s | stddev/mean | Pattern |
|---|---|---|---|---|
| A | performance / performance / on (cpu0 only verified) | 133.7 | 3.0% | flat, a few fast outliers |
| B | powersave / power / on | 139.3 | 4.0% | **steps down ~9% at run 16 and stays down** |
| C | powersave / power / off | 134.9 | 2.9% | drifts upward |
| D | powersave / power / off (repeat) | 134.1 | 1.9% | flat |
| E | producer performance, consumer power / off | 133.3 | 2.7% | flat, 2 fast outliers |
| F | performance on all cores / off | 128.6 | 2.6% (1.5% without one outlier) | flat; middle 50% within 1.4% |

Findings:

- Boost causes the step-down (laptop short-term power budget running out).
  Boost off removes it.
- `power-profiles-daemon` (profile `power-saver`) kept resetting the governor
  and EPP. `powerprofilesctl set performance` fails while boost is off, because
  the daemon tries to write each policy's `boost` file and the kernel returns
  `EINVAL`.
- In nushell, `sudo tee /sys/.../cpu*/...` only reached cpu0; running the loop
  inside `bash -c` fixed it.
- Fast outliers appear in every configuration, so they are not a frequency
  effect (see section 5).

**Benchmark configuration:** `power-profiles-daemon` stopped, `performance`
governor on all cores, boost off.

### 5. Comparison with rtrb (stock 0.4.1)

quickbench, both queues through the same `try_push` / `try_pop` loop,
alternating run by run:

- As shipped: ours 137.0, rtrb 171.1 Mops/s (60 runs). rtrb won every run.

Experiments (scratch copy; the repo and rtrb were left untouched):

| Experiment | ours | rtrb | Conclusion |
|---|---|---|---|
| rtrb runs first | 133.4 | 176.4 | not an ordering effect |
| `cold_path` hints removed | 136.2 | 173.1 | not branch layout |
| slot buffer not 128-aligned | 137.1 | 174.0 | not buffer alignment |
| handles boxed and padded | 195.1 | 295.2 | big change for both (see below) |

- Spin counts: the producer essentially never finds the queue full; the
  consumer finds it empty 0.06–0.07 times per item (ours) vs 0.02–0.03 (rtrb).
  The producer is the bottleneck.
- Assembly: rtrb's push executes *more* instructions than ours (2x-capacity
  wrap logic).
- `perf stat` (handles padded), per item, both threads:

  | | instructions | cycles | IPC | branch misses |
  |---|---|---|---|---|
  | ours | 31.6 | 35.8 | 0.88 | 0.086 |
  | rtrb | 51.3 | 23.5 | 2.18 | 0.038 |

- Cache lines filled from another core (`ls_dmnd_fills_from_sys.int_cache`):
  ours 0.41 per item, rtrb 0.20. The floor is about 0.125 (eight `u64`s per
  64-byte line).
- Refresh counters: our consumer reloads `tail` 0.074 times per item, rtrb's
  0.036.
- Adding dummy consumer work per item (multiply rounds):

  | Work | ours | rtrb |
  |---|---|---|
  | 0 (rebuilt) | 371.8 median, bimodal 200–447 | 296.0 |
  | 1 | 312.6 | 320.6 |
  | 2 | 312.5 | 344.1 |
  | 4 | 204.1 | 221.1 |

**Conclusion:** with no work per item, throughput is set by how often the
consumer catches up with the producer. Each catch-up moves cache lines between
the cores. A slightly slower consumer (rtrb's extra arithmetic, a boxed handle,
dummy work) raises throughput. With any consumer work, the two queues are
roughly equal.

### 6. Handle alignment

Added a zero-sized `_align: CachePadded<()>` field to `Producer` and
`Consumer`, so each handle is 128-aligned and exactly 128 bytes wherever it is
stored. Compile-time asserts and a test (struct, `Box`, thread closure) cover
it.

- As shipped, this did **not** change quickbench: ours 137.6 / 138.5, rtrb
  181.9 / 178.5. My earlier claim that false sharing on the handles explained
  the gap was wrong.
- Separating boxing from padding:

  | Harness variant | ours | rtrb |
  |---|---|---|
  | both handles boxed, no padding | 201.9 | 296.3, but **min 24.4** (false-sharing collapse) |
  | boxed and padded | 198.4 | 295.7 (min 264.1) |
  | only producer handle boxed | 138.5 | 198.8 |
  | only consumer handle boxed | 164.7 | 304.9 |

- Our consumer handle on the stack: 0.206 refreshes per item, 138 Mops/s.
  Boxed: 0.075 refreshes per item, 202 Mops/s. The extra pointer dereference
  slows the consumer and reduces catch-ups.
- The alignment does prevent real failures: rtrb's two 24-byte handles in
  neighbouring heap allocations collapsed to 24 Mops/s in one run. Ours never
  collapsed in any configuration.

### 7. Benchmark suite (`benches/spsc.rs`)

The method follows a widely used C++ SPSC benchmark: decoupled throughput (cap
2^21, 2M items), bounded throughput (cap 2^16, 50M items), both with a
4096-item prefill; warm RTT (2M round trips); cold RTT (262,144 queue pairs of
capacity 8); a balanced Latin-square run order; min / median / max over
rounds. Added: per-round-trip TSC timing (lfence-fenced `rdtsc` / `rdtscp`,
calibrated against `Instant`) for latency percentiles. Queues: ours, rtrb,
`std::sync::mpsc::sync_channel`, `Mutex<VecDeque>`. Run:
`cargo bench --bench spsc -- 0 2`.

Results (medians of 4 rounds; percentiles pool 8M round trips and include the
30 ns timer overhead):

| queue | decoupled Mops/s | bounded Mops/s | RTT warm ns | RTT cold ns | p50 | p99 | p99.9 | p99.99 | max |
|---|---|---|---|---|---|---|---|---|---|
| ours | 352.1 | 334.7 | 120 | 130 | 160 | 260 | 1012 | 3416 | 148162 |
| rtrb | 380.2 | 385.0 | 217 | 221 | 291 | 411 | 1433 | 4088 | 197343 |
| std-sync-channel | 151.2 | 125.3 | 252 | 317 | 260 | 441 | 1553 | 4108 | 200028 |
| mutex-vecdeque | 23.1 | 13.6 | 519 | 466 | 391 | 2004 | 2455 | 6051 | 177206 |

Attribution check (RTT tests only, all four handles boxed and padded in the
harness):

| | stack handles | boxed + padded |
|---|---|---|
| rtrb | 217 | 120 |
| ours | 120 | **168** |

- Our RTT advantage comes from handle alignment: rtrb's small handles, created
  together on one stack, share cache lines across threads. Once protected,
  rtrb matches ours.
- **Open:** boxing our already-aligned handles raises our RTT to 168 ns,
  consistently. Cause unknown.
- p99.99 (3–6 µs) and max (150–200 µs) are similar for every queue: OS noise
  on non-isolated cores. Cleaner tails would need `isolcpus` / `nohz_full`.

### 8. Batched push / pop (experimental)

New methods in `src/spsc.rs`, marked experimental in their docs:

- `Producer::push_slice(&[T]) -> usize` (`T: Copy`): at most two `memcpy`s and
  one `Release` store per batch.
- `Producer::push_iter(impl IntoIterator<Item = T>) -> usize`: any `T`. The
  iterator is only advanced while there is room, so no item is lost.
- `Consumer::pop_slice(&mut [T]) -> usize` (`T: Copy`).
- `Consumer::pop_batch(max, FnMut(T)) -> usize`: any `T`. A drop guard hands
  back every item already moved out, even if the callback panics, so nothing
  is dropped twice.
- Each batch reloads the peer index at most once (only if the cached view is
  too small) and stores its own index once.

Tests (`tests/batch.rs`, 10 tests): wrap-around, partial batches, interop with
the single-item API, no over-pull from iterators, ZSTs, drop counting, panic
safety, a model test mixing all operations against `VecDeque`, and
cross-thread stress tests with random batch sizes. Miri clean, including 16
seeds on the threaded tests.

`examples/batchbench.rs`: 20M `u64`, cap 4096, median of 5 runs, Mops/s.
Single-item baselines in this harness: ours 186.1, rtrb 245.0.

| batch | ours slice | ours iter | rtrb chunk |
|---|---|---|---|
| 1 | 182.6 | 326.8 | 196.0 |
| 2 | 144.0 | 499.1 | 330.4 |
| 4 | 332.8 | 714.3 | 581.1 |
| 8 | 574.8 | 376.9 | 379.1 |
| 16 | 434.8 | 456.8 | 435.0 |
| 32 | 549.3 | 577.4 | 526.9 |
| 64 | 669.1 | 737.2 | 683.6 |
| 128 | 728.9 | 835.6 | 798.4 |
| 256 | 816.6 | 878.7 | 861.0 |

- Batching gives up to 4.7x the single-item throughput (879 vs 186).
- `ours iter` and `rtrb chunk` are close from batch 8 up; ours is ahead at
  batch sizes 1–4.
- Two harness/implementation fixes along the way:
  - The first `ours slice` adapter zeroed a 2 KB staging buffer on every call
    (24 Mops/s at batch 1). Staging buffers are now persistent.
  - `push_slice` / `pop_slice` always made two `memcpy` calls, the second
    usually zero-length. The second copy now happens only when the batch
    wraps: batch 1 went from 122 to 183, batch 256 from 791 to 817.
- Small slices still pay one `memcpy` call per batch, so `push_iter` is
  faster below about 8 items.
- The dip at batch 8 for `ours iter` and `rtrb chunk` (both ~377) is not
  explained. It is probably the same catch-up dynamic as section 5.

### 9. Cleanup for pushing

- Removed `examples/quickbench.rs` (the CPU-settings diagnostic) and all
  `/sys` reading from `benches/spsc.rs`. The benchmark conditions now live in
  the README instead of the output.
- Thread pinning in the suite is best-effort (one warning instead of a panic),
  so it also runs where pinning is unsupported (macOS).
- The suite prints two aligned tables: throughput, and round-trip latency with
  percentiles.
- Rewrote the README: design, API, how to test and benchmark, results table
  with conditions, and the handle-alignment explanation for the rtrb latency
  gap.

### 10. Resume run and corrections

Same conditions as before (power-profiles-daemon stopped, performance
governor on all cores, boost off, cpu0 / cpu2), on the pushed commit.

| queue | decoupled | bounded | RTT warm | RTT cold | p50 | p90 | p99 | p99.9 | p99.99 | max |
|---|---|---|---|---|---|---|---|---|---|---|
| ours | 358.1 | 360.4 | 115 | 131 | 160 | 190 | 250 | 1042 | 4107 | 35321 |
| rtrb | 410.0 | 381.9 | 126 | 223 | 170 | 190 | 250 | 1172 | 3636 | 42383 |
| std-sync-channel | 152.8 | 106.5 | 270 | 325 | 280 | 371 | 451 | 1543 | 5459 | 179230 |
| mutex-vecdeque | 22.6 | 18.2 | 411 | 483 | 371 | 591 | 1623 | 2374 | 6702 | 247118 |

Batch sweep: ours single 191.3, rtrb single 257.1; at batch 256, ours iter
874.4, rtrb chunk 868.1, ours slice 809.4 Mops/s. Same shape as section 8.

**Correction:** the "45% lower warm RTT than rtrb" from section 7 does not
reproduce. rtrb's warm RTT depends on where its handles land on the stack,
which changes between builds: 217, 126 and 274 ns in different builds,
with rtrb's code unchanged. Ours stayed at 115–120 ns in every build. The
robust differences are cold RTT and layout independence.

Cold-RTT experiment (scratch copy; rtrb untouched): ours modified to read the
buffer pointer, mask and capacity from the shared header instead of the
handle's copies, as rtrb does.

| build | ours cold | rtrb cold | ours warm | rtrb warm |
|---|---|---|---|---|
| baseline | 136 | 234 | 116 | 274 |
| shared-header variant | 161 | 234 | 117 | 127 |

The handle-local copies are worth about 25 ns of the ~98 ns cold gap. The
remaining ~73 ns is not attributed.

README results and explanation updated to match.

### 11. Handle placement and cold-cache attribution (perf deep dive)

Method: a scratch lab binary (not in the repo) with
- a copy of this crate behind feature switches that each reproduce one rtrb
  design choice:
  - `hdr`: read buffer pointer, mask and capacity from the shared header
  - `unaligned_buf`: plain allocation for the slot buffer
  - `align_only` and `pad_only`: split the alignment and padding of the slot
    buffer
  - `no_handle_align`: 48/40-byte handles instead of 128
  - `no_cold_path`: no `hint::cold_path()`
- stock rtrb 0.4.1 (unmodified).

The lab controls handle placement (stack offset in 8-byte steps with ASLR off,
a fixed heap frame, plain or padded boxes), prints every handle and buffer
address, and turns perf counting on only for the timed run (`perf stat
--control` FIFO). Counters run in groups of four, because the NMI watchdog
holds one of Zen 3's six counters; groups of six were being multiplexed at 83%.
All variants pass the integration tests. cpu0/cpu2 stayed on the performance
governor throughout.

**A. Warm round trip: rtrb's variance is cross-thread false sharing, selected
by ASLR**

- Real benchmark binary, rtrb only, 10 processes with ASLR on: warm RTT 123,
  199, 209, 209, 244, 249, 249, 249, 281, 296 ns. With ASLR off (5 processes):
  278–280 ns every time. Ours in the same binary (8 processes): 102–110 ns.
- Controlled stack-offset sweep (16 offsets, ASLR off):

  | cache lines shared between a producer- and a consumer-owned handle | rtrb warm RTT |
  |---|---|
  | 0 (4 of 16 offsets) | 106–114 ns |
  | 2, partly overlapping (3 offsets) | 219–235 ns |
  | 2, full (9 offsets) | 259–301 ns |

  Ours: 117–122 ns at all 16 offsets, never sharing.
- Counters per round trip:
  - rtrb clean: 8.2 lines from the other core, 0.47 ownership upgrades.
  - rtrb worst: 21.8 lines, 5.66 upgrades.
  - RTT rises about 37 ns per extra upgrade.
  - Ours: 8.7 lines, 0.92–0.97 upgrades.
- Ablation: ours without the 128-byte handle alignment is 171–280 ns at every
  offset. Its 48/40-byte handles cannot avoid sharing at any position.
- Best case: in a clean placement rtrb is roughly equal to ours or up to ~10%
  faster (stack: ~108 vs ~119 ns; padded boxes: within 3 ns). About half of
  that gap is the `cold_path` hints: without them ours went from 118.8 to
  114.0 ns (6 alternating runs each, no overlap). In ping-pong the "cold"
  refresh path is taken on every operation. The rest is not attributed.
- The 168 ns boxed-handle result from section 7 does not reproduce. Lab boxed
  and padded-boxed: 115–123 ns. Rebuilt benchmark with boxed handles: 125–126 ns
  over 5 processes. 30 heap layouts (dummy allocations): 110–121 ns. Treated as
  a one-off.

**B. Cold round trip: two mechanisms, one of them allocator-specific**

| cold RTT, ns (mean of 5) | glibc sequential | glibc random order | mimalloc sequential | mimalloc random order |
|---|---|---|---|---|
| ours | 132.9 | 569.5 | 143.2 | 477.7 |
| ours `unaligned_buf` | **225.0** | 566.7 | 127.8 | 447.7 |
| ours `hdr` | 160.5 | **672.7** | 150.1 | 591.7 |
| ours `hdr` + `unaligned_buf` | 241.8 | 708.3 | | |
| rtrb | **225.4** | **660.3** | 134.5 | 522.2 |

- **glibc, sequential walk** (what the suite measures): the whole 92 ns gap is
  the slot-buffer placement. `unaligned_buf` reproduces rtrb exactly.
  - It is placement, not alignment as such: `align_only` 127.4 and `pad_only`
    142.2 are both fast.
  - glibc puts a plain 32-byte allocation in a separate region with an
    alternating 48/592-byte stride. Aligned or padded buffers sit next to
    their own header in one regular 768–896-byte stride.
  - Counters: DRAM demand misses 0.19 → 1.04 per round trip, DRAM prefetch
    fills 6.37 → 1.89.
  - With all 2,048 pairs in L3 the unaligned variant is not slower (125 vs
    131 ns), so sharing between neighbouring queues' lines is not the cause.
    The prefetcher is.
- **Random walk:** the whole 91 ns gap is the shared-header read. `hdr`
  reproduces rtrb. Reading the buffer pointer from the header adds a dependent
  miss before the slot address is known. In L3 the same read costs about
  25 ns (hdr 156 vs 131).
- **mimalloc:** it packs the 32-byte buffers contiguously, so in the
  sequential walk rtrb is ~6% faster than ours (134.5 vs 143.2), and our
  padding becomes a cost. In random order ours stays ~9% faster (477.7 vs
  522.2).
- **Conclusion:** the suite's 41% cold-RTT lead (glibc, sequential) is
  allocator-specific. The robust cold claim is 9–14% lower RTT in random order
  under both allocators, caused by keeping the buffer pointer, mask and
  capacity in each handle.

**C. Harness artefact: 64 KiB aliasing.** Under mimalloc the two RTT queues'
256 KiB buffers are a multiple of 64 KiB apart, and every round trip touches
the same slot index in both. Both queues slow to ~178 ns. Skewing queue 2 by
16–1024 slots restores 104–125 ns; a skew of exactly 16,384 slots (64 KiB)
brings back 177–180. This is consistent with Zen 3 L1 way-predictor aliasing.
glibc's buffers are not 64 KiB-aliased, so the published numbers are
unaffected. The fix would be to skew the second queue's index in the RTT
tests.

### 12. Experiments in the repo, and a reproducibility test

Every experiment behind a claim now lives in `experiments/`: the `lab` binary,
`run.py` (builds all variants, runs every experiment, checks every claim) and
`README.md` (claim-to-experiment map).

- **Ablations use the real library code.** They are compile-time cfgs
  (`spsc_ablation = "hdr" | "unaligned_buf" | "no_handle_align"`, plus
  `spsc_experiments` for one address accessor). The default build's
  `try_push`, `try_pop` and `push_slice` produce byte-identical assembly with
  and without the switch code. Miri and all tests pass; every ablation passes
  the integration tests (also in CI).
- **Bug found while building it.** Running under `perf` adds two environment
  variables. That shifts the stack, so placements chosen in a normal run swap
  under perf: the "clean" offset measured 218 ns and the "worst" 118 ns. E6 now
  sweeps under perf and reads each placement from the counted process.
- **Two independent full runs** (`results/run1`, `results/run2`), graded
  against the original resume wording, passed 18/25 and 21/25. What failed:
  - single-item vs std was 2.1–2.7x, not 3.4x;
  - the ASLR-on spread is 1.35x when no run happens to draw a clean placement
    (run 2);
  - rtrb's best placement in this build was 116–117 ns, not 106;
  - the random-order cold lead is negative at 16K queue pairs (−18%, −21%).
- **Claims reworded to approximate medians** (`CLAIMS` in `run.py`). Both
  runs pass 27/27 (`--recheck` re-grades saved runs):
  1. ~110 ns median round trip (p99 ~250 ns), stable in every layout
     tested; rtrb ~120–300 ns depending on handle placement.
  2. Batching ~880M items/s, on par with rtrb's chunk API; single-item
     ~2.5x std `sync_channel` (bounded test).
  3. rtrb's ~2.4x latency swing traced to ASLR-dependent false sharing with
     perf (controlled sweep 2.44x / 2.43x; perf 2.4x lines and 5.8x upgrades).
  4. ~40% cold-cache lead (sequential) comes from glibc's allocator; ~10%
     random-access lead at DRAM-resident sizes (64K+ pairs) holds with
     mimalloc too.

### 13. `perf c2c`: ASLR on and off, in the lab and in the benchmark binary

**c2c on Zen 3.** `perf c2c record` needs `perf_event_paranoid <= 1`
(kernel-mode IBS, physical addresses); with that set it records fine. But
`perf c2c report`'s contended-line table is empty on this CPU, in both its
HITM and peer display modes: `Load Local HITM`, `Load HIT Local Peer` and
`Total Shared Cache Lines` are 0 in every run. Zen 3's IBS reports "another
core's cache or L3 in this CCX" as one data source, which perf prints as
`core, same node Any cache hit` (c2c's "LLC hit"). So the analysis groups the
cross-core loads from c2c's own recordings by data cache line
(`c2c_lines.py`).

**E9 (lab), ASLR choosing the placement.**
- 8 runs with ASLR on: 8 different handle addresses.
- Whenever the handles shared a line, that line was the hottest cross-core
  line, with 92–94% of cross-core loads, loaded by both cores. Clean runs: 0%
  on handle lines.
- ASLR off: the same placement and the same hottest line in all 3 runs.
- Ours, ASLR on: different addresses every run, never shared, 0% on handle
  lines.

**Address check (from review).** The summary table showed only tx1 and rx1, so
rx1 (`…afc0`) and tx1 (`…b000`) seemed to sit on different lines while c2c
reported "rx1+rx2". Printing all four handles resolves it: rx2 is at `…afe0`,
on the `afc0` line with rx1. Broken down by exact address and CPU, every
sample on both lines lands inside a printed handle; rx1's fields are touched
only by the consumer (cpu0) and rx2's only by the producer (cpu2), so the
printed objects are the ones the loops use. The second shared line (tx1+tx2)
is nearly silent: the producer-handle fields stay mostly in registers inside
the loop (12 store samples vs 1,809 for rx2). So "2 shared lines" can mean
one hot line and one quiet one.

**Header traffic (E10), and a correction.** I had said ours makes ~3x more
cross-core loads on its header than clean rtrb, from the producer polling.
That was wrong. `perf c2c record` samples IBS every N *cycles*
(`cnt_ctl=0`), so its counts are time-weighted, and the two runs compared
were different placements. With op-sampled IBS (`cnt_ctl=1`), samples x
period / round trips is a real per-round-trip estimate; head/tail stores
come out at ~1 per round trip, as the code does them. Measured that way:
- ours and clean rtrb make the same cross-core header traffic (4.5–5.8 loads
  per round trip; ratio 1.06x in run 4);
- in both, each tail line is loaded cross-core only by its reader, and heads
  by nobody, so ours has no header sharing of its own;
- the real difference: rtrb loads its read-only header block ~12 times per
  round trip (cheap when cached; the dependent miss in the cold test), and
  ours never does.

**E11: the benchmark binary itself.** `perf c2c record --user-regs=sp` of
`benches/spsc.rs --only rtrb`, 10 runs with ASLR on and 3 with it off. The
benchmark prints no addresses, so the handles' stack comes from each sample's
stack pointer (the main thread runs the producer). Two analysis details:
- LTO merges the identical consumer loops of `run_rtt` and `run_rtt_hist`,
  so consumer samples carry the `run_rtt_hist` name. Samples are therefore
  kept by the RTT test's time window, not by symbol.
- With ASLR on, the vDSO is mapped above the stack, so "highest address =
  stack" is wrong. The lab now prints full handle addresses instead of page
  offsets.

Results (run 4), in three classes matching the lab sweep's tiers:

| class | runs | RTT | hottest cross-core line |
|---|---|---|---|
| clean | 2 | 143 ns | a queue header line (heap); 0% on the stack |
| partial sharing | 4 (incl. all 3 ASLR-off runs) | 232–241 ns | a producer-stack line: producer loads, both cores store; 56–62% of cross-core loads |
| full sharing | 7 | 284–333 ns | a producer-stack line, both cores load and store; 81–89% |

The first version of the check required >= 80% on the stack for every slow
run, and failed on the partial-sharing runs. Those runs are false sharing
too, just with half the traffic, so the queue's own header traffic is a
larger share. The criterion is now: in every slow run, the hottest line is
on the producer's stack, is touched by both cores, and carries the majority
of cross-core loads; in fast runs, ~0% is on the stack. Recorded here because
the threshold was revised after seeing the data.

**Build-to-build shift.** After the lab was changed to print more addresses,
ours measured 118–129 ns in the lab (107–116 before). The benchmark binary
stayed at 104–117 ns. That is code-layout variation between builds, not
placement: within any build ours varies at most 1.19x across layouts.

**Final claim wording** (`CLAIMS` in `run.py`). All four saved runs pass
every check (27/27, 27/27, 30/30, 35/35):
1. ~110–120 ns median inter-core round trip (p99 ~250 ns), stable in every
   memory layout tested; rtrb ranged ~110–300 ns depending on where its
   handles landed.
2. Batching ~880M items/s, on par with rtrb's chunk API; single-item ~2.5x
   std `sync_channel`.
3. Traced rtrb's ~2.4x latency swing to ASLR-dependent false sharing with
   perf.
4. ~40% cold-cache lead came from glibc's allocator (within ~10% under
   mimalloc); ~10–15% random-access lead at DRAM-resident sizes holds with
   mimalloc too.

Run output (`experiments/results/`) is not committed: it's reproducible with
`python3 experiments/run.py`, and the experiments README keeps the summary
tables.

### Open items

- Remove the `cold_path` hints from the consumer refresh path (~4 ns warm RTT).
- E11 on more ASLR draws: run 4 drew 2 clean placements out of 10.
- Benchmark harness: skew the second RTT queue's index (64 KiB aliasing).
- Attribute the remaining ~5 ns warm gap to rtrb's best-case placement.
- rtrb leads bounded/decoupled throughput by 8–15%; not yet investigated.
- Batching: the batch-8 dip; small-slice `memcpy` overhead; batch tests in
  the main benchmark suite.
- README with results; resume bullets.
- Nothing committed yet.
