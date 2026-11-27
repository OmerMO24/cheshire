# Experiments

Every performance claim in the top-level README comes from an experiment in
this directory. `run.py` runs all of them, then checks each claim against what
it measured.

```sh
python3 experiments/run.py            # full run, about 15 minutes
python3 experiments/run.py --quick    # pipeline smoke test (numbers not meaningful)
```

Each run writes `results/<timestamp>/`:
- `report.md`: environment, a PASS/FAIL table for every claim, and every measurement
- `results.json`: the same data, machine-readable
- `log.txt`: every command that was run, with its raw output

Run output is reproducible, so it isn't committed (`.gitignore`); the
tables below summarise four full runs.

To re-grade saved runs after editing a claim, without rerunning:
`python3 experiments/run.py --recheck experiments/results/<run> ...`.

## Results: four independent full runs, every check passes in all four

Claims are approximate (medians, "~"), as `CLAIMS` in `run.py` words them.
Runs 1–2 predate E9–E11 and run 3 predates E10–E11. E11 was added to run 4
with `--add`. Conditions: Ryzen 9 5900HS (Zen 3), performance governor,
boost off, cpu0/cpu2, glibc unless stated.

| Claim / check | run1 | run2 | run3 | run4 |
|---|---|---|---|---|
| **1.** ours median warm RTT over 38 runs in every layout (~110–120 ns) | 111 | 110 | 121 | 120 |
| ours handles sharing a line between threads, out of 30 placements | 0 | 0 | 0 | 0 |
| ours p99 (~250 ns) | 240 | 240 | 240 | 260 |
| rtrb warm RTT over 45 runs (~110–300 ns) | 116–303 | 117–296 | 104–297 | 105–290 |
| **2.** batched, `push_iter`/`pop_batch` at batch 256 (~880M items/s) | 894 | 874 | 876 | 864 |
| vs rtrb's chunk API (on par) | 1.02x | 1.01x | 1.01x | 1.07x |
| single-item vs std, bounded test, median of 4 suite runs (~2.5x) | 2.64x | 2.42x | 2.40x | 2.35x |
| **3.** rtrb, worst sharing / best clean placement (~2.4x) | 2.44x | 2.43x | 2.53x | 2.52x |
| clean placements all faster than sharing ones | yes | yes | yes | yes |
| same binary, 10 runs with ASLR on (spread) / 5 with ASLR off | 2.50x / 1.01x | 1.35x / 1.00x | 2.45x / 1.02x | 2.16x / 1.02x |
| perf counters: sharing / clean placements, cross-core lines and upgrades | 2.4x / 5.9x | 2.4x / 5.7x | 2.5x / 7.1x | 2.5x / 7.4x |
| E9 `perf c2c`, lab: cross-core loads on the handle line, sharing runs / clean runs | | | 93–94% / 0% | 92–94% / 0% |
| E9, ASLR off: same placement and hottest line every run | | | yes | yes |
| E11 `perf c2c`, real benchmark binary: slow runs' hottest line on the producer's stack, touched by both cores | | | | 11/11 (56–89% of cross-core loads); fast runs 0% |
| E10 header traffic: no header line loaded cross-core by both cores; ours / clean rtrb | | | | yes; 1.06x |
| ablation: ours without 128-byte handles, all 16 offsets | 170–293 | 170–294 | 164–258 | 172–295 |
| **4.** cold, sequential, glibc lead (~40%) | 47.4% | 42.8% | 42.6% | 42.0% |
| ... with mimalloc (within ~10%) | −4.1% | −5.0% | −2.9% | +7.4% |
| ablation: ours with a plain buffer allocation / rtrb (glibc, sequential) | 0.91x | 0.99x | 0.96x | 1.02x |
| DRAM demand misses per round trip, aligned → plain buffer | 0.02 → 1.03 | 0.05 → 1.03 | 0.02 → 1.01 | 0.04 → 1.02 |
| cold, random order, 262K pairs: lead, glibc / mimalloc (~10–15%) | 12.7 / 7.6% | 14.4 / 9.9% | 16.4 / 12.3% | 13.4 / 7.3% |
| ablation: ours reading the shared header / rtrb (glibc, random) | 1.01x | 1.01x | 1.03x | 1.01x |
| random-order lead by queue pairs: 4K / 16K / 64K / 262K | +14/−18/+15/+21% | −7/−21/+10/+21% | −3/−22/+14/+24% | 0/−33/+7/+22% |

What does **not** hold, and is therefore worded around in the claims:

- **The random-order cold lead is not universal.** At 16K queue pairs rtrb is
  20–33% faster in every run, and at 4K the sign varies. Ours spends 128
  bytes of padding per buffer and handle, so its working set leaves L3 at a
  smaller queue count than rtrb's. The lead holds from 64K pairs up, when both
  queues' state comes from DRAM.
- **Ours' absolute warm RTT shifts by ~10% between builds of the harness.**
  The lab measured 107–116 ns in its first build and 118–129 ns after it was
  changed to print more addresses; the real benchmark binary stayed at
  104–117 ns throughout. Within any build, ours varies by at most 1.19x across every
  layout. Hence "~110–120 ns".
- **The single-item ratio against std is noisy.** Bounded: 2.1–2.7x in 15 of
  16 suite runs (one 4.4x outlier). Decoupled varies more (2.3–5.5x) and is
  not quoted.
- **The ASLR swing needs a clean draw.** Only some randomized runs put rtrb's
  handles in a clean placement: 4 of 24 in the lab (E9) and 0–2 of 10 per run
  for the benchmark binary (E3, E11). Run 2's ten runs drew none (1.35x
  spread). The ~2.4x figure is the controlled sweep's worst sharing placement
  against its best clean one, which reproduces at 2.43–2.53x.
- **"Sharing" has two strengths.** In E11, full-sharing placements
  (284–333 ns) have both cores loading and storing the handle line. In
  partial-sharing placements (232–241 ns, including all ASLR-off runs of that
  build) the consumer only stores to it, which halves the cross-core traffic.
  The lab sweep shows the same tiers.

**Requirements:**
- Linux on x86-64, with `cargo`, `perf` (user-space counters,
  `perf_event_paranoid` <= 2) and `setarch` (util-linux).
- For meaningful numbers: two physical cores that are not SMT siblings (default
  `--cpus 0 2`, consumer then producer), a fixed CPU frequency (performance
  governor, turbo boost off) and an idle machine.

`run.py` records the CPU settings before and after every experiment and flags
any change. It never changes them. The perf events are AMD Zen 3 names; on
other CPUs, edit `PERF_GROUPS` in `run.py`.

## What each experiment tests

| Experiment | What it does | Claim |
|---|---|---|
| E1 `benches/spsc.rs` | the full suite: throughput, warm and cold RTT, latency percentiles | p99; single-item throughput vs std |
| E1b | the suite again, ours vs std only, 3 more times | run-to-run spread of the std ratio |
| E2 `examples/batchbench` | batched throughput vs batch size | 874M items/s; on par with rtrb's chunk API |
| E3 | the real benchmark binary as separate processes: rtrb x10 with ASLR on, x5 with it off; ours x8 | rtrb's run-to-run latency swing; it disappears without ASLR |
| E4 | `lab warm` over 16 stack offsets (ASLR off), plain and padded boxes, and 8 heap layouts, for both queues | ours stable in every layout; rtrb's range; rtrb is fast exactly when no cache line is shared between threads |
| E5 | E4's stack sweep with ours built without the 128-byte handle alignment | the alignment is the cause |
| E6 | E4's stack sweep for rtrb under `perf stat` | sharing placements move more cache lines between cores |
| E7 | `lab cold`: ours and rtrb, sequential and random order, glibc and mimalloc, plus ablations; 5 repeats; address strides; counters | the cold lead and where it comes from |
| E8 | random-order cold RTT at 4K–262K queue pairs | how the random-order lead depends on memory footprint |
| E9 `c2c_aslr.py` | `perf c2c record` of the lab's warm test with identical arguments: rtrb x8 with ASLR on, x3 with ASLR off, ours x3 with ASLR on. Each run's cross-core loads are grouped by data cache line and matched to the handle addresses that run printed | in every run where ASLR put both threads' handles on one line, that line is the hottest cross-core line; with ASLR off it's the same line every run |
| E10 `c2c_aslr.header_traffic` | queue-header accesses per round trip, op-sampled IBS, ours vs rtrb in placements where it reports no shared handle line | neither queue shares a header line between cores; their header traffic is the same |
| E11 `c2c_aslr.bench_campaign` | `perf c2c record` of the real benchmark binary (`--only rtrb`), 10 runs with ASLR on and 3 with it off; samples kept to the warm RTT test's time window; the handles' stack located from each sample's stack pointer | the same finding as E9, on the binary that produces the published numbers |

## Ablations

The ablations are compile-time switches on the real library code, not a copy
of it. `run.py` builds one binary per variant:

| cfg | Changes the queue to... | Isolates |
|---|---|---|
| `spsc_ablation="hdr"` | read the buffer pointer, mask and capacity from the shared header (as rtrb does) instead of the handle's copies | the handle-local copies |
| `spsc_ablation="unaligned_buf"` | allocate the slot buffer with plain alignment, as a `Vec` would | the 128-byte buffer allocation |
| `spsc_ablation="no_handle_align"` | drop the 128-byte padding on `Producer` / `Consumer` | the handle alignment |
| `spsc_experiments` | expose one hidden accessor (header and buffer addresses) for the address report | nothing; introspection only |

None of these is a public feature. A normal build compiles none of them: the
default build's `try_push`, `try_pop` and `push_slice` produce byte-identical
assembly with and without the switch code. Every variant passes the
integration tests, which `run.py` checks.

rtrb is always stock 0.4.1 from crates.io. Its addresses come from its public
API (`buffer()` and its derived `Debug` output).

## E9 and `perf c2c` on Zen 3

E9 records with real `perf c2c record`, which needs
`perf_event_paranoid <= 1`:

```sh
sudo sysctl -w kernel.perf_event_paranoid=-1   # until reboot
```

Without that permission, it records the same IBS samples user-space only
(`perf record -e ibs_op/swfilt=1/u`).

Either way, `perf c2c report` cannot list the contended lines on this CPU.
Its shared-line table is ranked by HITM loads (served from another core's
*modified* copy), or by peer snoops with `-d peer`. Zen 3's IBS reports
neither: it has a single source, "another core's cache or L3 in this CCX".
In every E9 run, `Load Local HITM`, `Load HIT Local Peer` and
`Total Shared Cache Lines` are 0, while `Load LLC hit` counts the cross-core
loads. (Zen 4 added the finer data source.)

So E9 does c2c's attribution step with `c2c_lines.py`, working from c2c's own
recording. In a warm round-trip test the working set fits in L1/L2, so the
"LLC hit" loads are cross-core transfers. The script groups those loads by
data cache line, and matches each line against the full handle addresses the
recorded process printed. No assumptions about the memory layout are needed,
so this works with ASLR on.

## Pitfalls found while building these

- **Run-to-run layout.** Where the stack lands decides whether rtrb's handles
  share cache lines. ASLR changes that between processes, and so does anything
  that changes the size of the environment, because environment strings sit
  at the top of the stack. For example, running under `perf` adds two
  environment variables. Longer command-line arguments shift it too (argv
  is also at the top of the stack): `--iters 2000000` lands in a different
  placement from `--iters 200000` at the same offset. That is why E6 and E9
  take the placement from inside the process being measured, instead of
  reusing E4's offsets.
- **ASLR and the stack's address range.** With ASLR on, the kernel maps the
  vDSO above the stack, so "the highest address is the stack" is wrong. E9
  matches handle lines using the exact addresses each run prints instead.
- **Counter multiplexing.** The NMI watchdog permanently holds one of Zen 3's
  six counters, so groups of six get time-shared and scaled. `run.py` uses
  groups of four and flags any counter that ran less than 100% of the time.
- **64 KiB aliasing (mimalloc).** In the warm test, mimalloc places the two
  queues' 256 KiB buffers a multiple of 64 KiB apart. The ping-pong then hits
  the same low 16 address bits in both on every round trip, which slows
  *both* queues to about 180 ns. The warm experiments therefore use glibc.
  Skewing one queue's index by 16 or more slots removes the effect.
