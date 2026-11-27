#!/usr/bin/env python3
"""Run every experiment behind the performance claims and check each claim.

    python3 experiments/run.py            # full run (about 10 minutes)
    python3 experiments/run.py --quick    # smoke test of the pipeline (numbers not meaningful)

Writes experiments/results/<timestamp>/ with report.md, results.json and
log.txt (every command and its raw output).

Requirements: Linux on x86-64, cargo, `perf` with access to user-space
counters (perf_event_paranoid <= 2), `setarch` (util-linux). For meaningful
numbers: two physical cores (not SMT siblings), a fixed CPU frequency
(performance governor, turbo boost off), and an otherwise idle machine.
The script records these settings but never changes them.
"""

import argparse
import datetime
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXP = ROOT / "experiments"

# Library ablations (compile-time cfgs; see experiments/README.md) and the
# allocator variant. name -> (spsc_ablation cfg or None, cargo features)
VARIANTS = {
    "base": (None, []),
    "hdr": ("hdr", []),
    "unaligned_buf": ("unaligned_buf", []),
    "no_handle_align": ("no_handle_align", []),
    "mimalloc": (None, ["mimalloc"]),
}

# Counter groups of 4: the NMI watchdog holds one of Zen 3's six counters,
# and groups of 6 get multiplexed.
PERF_GROUPS = [
    ["cycles:u", "instructions:u",
     "ls_dmnd_fills_from_sys.int_cache:u", "ls_dmnd_fills_from_sys.mem_io_local:u"],
    ["l2_request_g1.change_to_x:u", "l2_request_g1.rd_blk_x:u",
     "ls_hw_pf_dc_fills.mem_io_local:u", "ls_dmnd_fills_from_sys.lcl_l2:u"],
]
PERF_NAMES = {
    "ls_dmnd_fills_from_sys.int_cache": "xcore_fills",      # from another core's cache or L3
    "ls_dmnd_fills_from_sys.mem_io_local": "dram_misses",   # demand fills from DRAM
    "ls_dmnd_fills_from_sys.lcl_l2": "l2_fills",
    "l2_request_g1.change_to_x": "upgrades",                # shared -> exclusive before a write
    "l2_request_g1.rd_blk_x": "store_misses",
    "ls_hw_pf_dc_fills.mem_io_local": "dram_prefetch_fills",
    "cycles": "cycles",
    "instructions": "instructions",
}


class Runner:
    def __init__(self, out: Path, cpus, quick: bool):
        self.out = out
        self.cpus = cpus  # (consumer, producer)
        self.quick = quick
        self.log = open(out / "log.txt", "w")
        self.bins = {}
        self.settings_changes = []

    # -- process helpers --------------------------------------------------

    def run(self, cmd, cwd=ROOT, env=None, check=True):
        full_env = dict(os.environ)
        if env:
            full_env.update(env)
        self.log.write(f"\n$ {' '.join(map(str, cmd))}\n")
        if env:
            self.log.write(f"  env: {env}\n")
        self.log.flush()
        p = subprocess.run(cmd, cwd=cwd, env=full_env, capture_output=True, text=True)
        self.log.write(p.stdout)
        if p.stderr.strip():
            self.log.write("[stderr]\n" + p.stderr)
        self.log.flush()
        if check and p.returncode != 0:
            raise RuntimeError(f"command failed ({p.returncode}): {' '.join(map(str, cmd))}\n{p.stderr[-2000:]}")
        return p

    @staticmethod
    def kv(line):
        return dict(tok.split("=", 1) for tok in line.split() if "=" in tok)

    def lab(self, variant, *args, aslr=True, env=None):
        cmd = [str(self.bins[variant]), *map(str, args), "--cpus", *self.cpus]
        if not aslr:
            cmd = ["setarch", "-R", *cmd]
        out = self.run(cmd, env=env).stdout
        lines = [l for l in out.splitlines() if l.startswith("kind=")]
        d = self.kv(lines[-1])
        for k in ("rtt_ns",):
            if k in d:
                d[k] = float(d[k])
        for k in ("offset", "heap_skew", "xthread_lines", "xthread_pairs"):
            if k in d:
                d[k] = int(d[k])
        return d

    # -- environment --------------------------------------------------------

    def settings(self):
        def rd(p):
            try:
                return Path(p).read_text().strip()
            except OSError:
                return "?"
        cpu = "/sys/devices/system/cpu"
        s = {f"cpu{c}": f"{rd(f'{cpu}/cpu{c}/cpufreq/scaling_governor')}/"
                        f"{rd(f'{cpu}/cpu{c}/cpufreq/energy_performance_preference')}"
             for c in self.cpus}
        s["boost"] = rd(f"{cpu}/cpufreq/boost")
        return s

    def environment(self):
        def first(cmd):
            try:
                return subprocess.run(cmd, capture_output=True, text=True, cwd=ROOT).stdout.strip().splitlines()[0]
            except Exception:
                return "?"
        model = "?"
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                model = line.split(":", 1)[1].strip()
                break
        sib = lambda c: Path(f"/sys/devices/system/cpu/cpu{c}/topology/thread_siblings_list").read_text().strip()
        return {
            "date": datetime.datetime.now().isoformat(timespec="seconds"),
            "cpu": model,
            "cpus (consumer, producer)": f"{self.cpus[0]}, {self.cpus[1]}",
            "same physical core": sib(self.cpus[0]) == sib(self.cpus[1]),
            "settings": self.settings(),
            "aslr (randomize_va_space)": Path("/proc/sys/kernel/randomize_va_space").read_text().strip(),
            "git commit": first(["git", "rev-parse", "--short", "HEAD"]),
            "git dirty": bool(subprocess.run(["git", "status", "--porcelain"], capture_output=True, text=True, cwd=ROOT).stdout.strip()),
            "rustc": first(["rustc", "--version"]),
            "perf": first(["perf", "--version"]),
            "quick mode": self.quick,
        }

    def guarded(self, name, fn):
        """Runs one experiment, recording any change in CPU settings during it."""
        before = self.settings()
        print(f"[{datetime.datetime.now():%H:%M:%S}] {name} ...", flush=True)
        result = fn()
        after = self.settings()
        if before != after:
            self.settings_changes.append({"experiment": name, "before": before, "after": after})
            print(f"  WARNING: CPU settings changed during {name}: {before} -> {after}", flush=True)
        return result

    # -- builds and correctness --------------------------------------------

    @staticmethod
    def rustflags(ablation):
        flags = "--cfg spsc_experiments"
        if ablation:
            flags += f' --cfg spsc_ablation="{ablation}"'
        return flags

    def build(self):
        for name, (ablation, features) in VARIANTS.items():
            target = EXP / "target" / name
            cmd = ["cargo", "build", "--release", "--manifest-path", str(EXP / "Cargo.toml")]
            if features:
                cmd += ["--features", ",".join(features)]
            self.run(cmd, env={"RUSTFLAGS": self.rustflags(ablation), "CARGO_TARGET_DIR": str(target)})
            self.bins[name] = target / "release" / "lab"
        return {k: str(v) for k, v in self.bins.items()}

    def correctness(self):
        """The default build's full test suite, and the integration tests for each ablation."""
        res = {}
        p = self.run(["cargo", "test", "--release"], check=False)
        res["default"] = p.returncode == 0
        for name, (ablation, _) in VARIANTS.items():
            if not ablation:
                continue
            p = self.run(["cargo", "test", "--release", "--test", "queue", "--test", "batch"],
                         env={"RUSTFLAGS": self.rustflags(ablation),
                              "CARGO_TARGET_DIR": str(ROOT / "target" / f"ablation-{name}")},
                         check=False)
            res[name] = p.returncode == 0
        return res

    # -- perf -------------------------------------------------------------

    def perf(self, variant, divisor, *args, aslr=False):
        """Per-operation counter values for one lab run, counting only the timed region."""
        vals, multiplexed, rtts, lines = {}, False, [], set()
        for group in PERF_GROUPS:
            with tempfile.TemporaryDirectory() as d:
                ctl, ack = f"{d}/ctl", f"{d}/ack"
                os.mkfifo(ctl)
                os.mkfifo(ack)
                cmd = ["perf", "stat", "-x,", "-D", "-1", "--control", f"fifo:{ctl},{ack}",
                       "-e", ",".join(group), "--"]
                if not aslr:
                    cmd += ["setarch", "-R"]
                cmd += [str(self.bins[variant]), *map(str, args), "--cpus", *self.cpus]
                p = self.run(cmd, env={"LAB_CTL": ctl, "LAB_ACK": ack})
                for l in p.stdout.splitlines():
                    if l.startswith("kind="):
                        d = self.kv(l)
                        rtts.append(float(d["rtt_ns"]))
                        if "xthread_lines" in d:
                            lines.add(int(d["xthread_lines"]))
                for line in p.stderr.splitlines():
                    f = line.split(",")
                    if len(f) >= 5 and f[2].endswith(":u"):
                        name = f[2][:-2]
                        if f[0] in ("<not counted>", "<not supported>"):
                            raise RuntimeError(f"perf event {name}: {f[0]}")
                        vals[PERF_NAMES.get(name, name)] = float(f[0]) / divisor
                        if f[4] and float(f[4]) < 99.5:
                            multiplexed = True
        vals["rtt_ns"] = statistics.median(rtts)
        vals["multiplexed"] = multiplexed
        # Placement as measured inside the counted processes (one per group).
        if lines:
            vals["xthread_lines"] = max(lines)
            vals["placement_consistent"] = len(lines) == 1
        return vals

    # -- experiments ------------------------------------------------------

    def e1_suite(self):
        """benches/spsc.rs: throughput, RTT and percentiles for all four queues."""
        out = self.run(["cargo", "bench", "-q", "--bench", "spsc", "--", *self.cpus]).stdout
        res, section = {}, None
        for line in out.splitlines():
            if line.startswith("Throughput"):
                section = "tp"
            elif line.startswith("Round-trip"):
                section = "rtt"
            f = line.split()
            if not f or f[0] == "queue":
                continue
            try:
                nums = [float(x) for x in f[1:]]
            except ValueError:
                continue
            if section == "tp" and len(nums) == 2:
                res.setdefault(f[0], {}).update(decoupled=nums[0], bounded=nums[1])
            elif section == "rtt" and len(nums) == 8:
                res.setdefault(f[0], {}).update(dict(zip(
                    ["warm", "cold", "p50", "p90", "p99", "p99.9", "p99.99", "max"], nums)))
        return res

    def e2_batch(self):
        """examples/batchbench: batched throughput vs batch size."""
        runs = "2" if self.quick else "5"
        # Same invocation as the published measurement: `batchbench -- 0 2`
        # (producer cpu0, consumer cpu2).
        out = self.run(["cargo", "run", "-q", "--release", "--example", "batchbench", "--",
                        self.cpus[0], self.cpus[1], runs]).stdout
        res = {"single": {}, "batch": {}}
        for line in out.splitlines():
            m = re.match(r"\s*(ours|rtrb) single:\s+([\d.]+)", line)
            if m:
                res["single"][m.group(1)] = float(m.group(2))
            m = re.match(r"\| (\d+) \| ([\d.]+) \| ([\d.]+) \| ([\d.]+) \|", line)
            if m:
                res["batch"][int(m.group(1))] = {
                    "ours_slice": float(m.group(2)), "ours_iter": float(m.group(3)),
                    "rtrb_chunk": float(m.group(4))}
        return res

    def bench_exe(self):
        p = self.run(["cargo", "bench", "--bench", "spsc", "--no-run", "--message-format=json"])
        for line in p.stdout.splitlines():
            msg = json.loads(line)
            if msg.get("reason") == "compiler-artifact" and msg.get("executable") and msg["target"]["name"] == "spsc":
                return msg["executable"]
        raise RuntimeError("benchmark executable not found")

    def e3_aslr(self):
        """The real benchmark binary, run as separate processes, ASLR on and off."""
        exe = self.bench_exe()
        def warm(queue, aslr):
            cmd = [exe, *self.cpus, "--only", queue]
            if not aslr:
                cmd = ["setarch", "-R", *cmd]
            out = self.run(cmd).stdout
            in_rtt = False
            for line in out.splitlines():
                if line.startswith("Round-trip"):
                    in_rtt = True
                f = line.split()
                if in_rtt and f and f[0] == queue:
                    return float(f[1])
            raise RuntimeError("no RTT row")
        n_on, n_off, n_ours = (3, 2, 2) if self.quick else (10, 5, 8)
        return {
            "rtrb_aslr_on": [warm("rtrb", True) for _ in range(n_on)],
            "rtrb_aslr_off": [warm("rtrb", False) for _ in range(n_off)],
            "ours_aslr_on": [warm("ours", True) for _ in range(n_ours)],
        }

    def e4_placement(self, variant="base", queues=("ours", "rtrb"), boxes=True, skew=True):
        """Warm RTT across controlled handle placements (lab)."""
        iters = 200_000 if self.quick else 1_000_000
        offsets = range(0, 128, 8)
        res = {}
        for q in queues:
            rows = [self.lab(variant, "warm", q, "--layout", "stack", "--offset", o,
                             "--iters", iters, "--addr", aslr=False) for o in offsets]
            if boxes:
                for layout in ("boxed", "boxpad"):
                    rows += [self.lab(variant, "warm", q, "--layout", layout, "--iters", iters)
                             for _ in range(1 if self.quick else 3)]
            if skew:
                for n in ([0, 5] if self.quick else [0, 1, 2, 3, 5, 8, 13, 21]):
                    rows.append(self.lab(variant, "warm", q, "--layout", "stack", "--heap-skew", n,
                                         "--iters", iters, aslr=False))
            res[q] = rows
        return res

    def e6_warm_counters(self):
        """Counters per round trip across the stack-offset sweep, measured under perf.

        The perf environment (FIFO paths) shifts the stack, so placements from
        E4 do not carry over. Each row's shared-line count comes from the same
        process perf counted.
        """
        iters = 200_000 if self.quick else 1_000_000
        offsets = range(0, 128, 32) if self.quick else range(0, 128, 8)
        res = {"rtrb": [], "ours": []}
        for q, offs in (("rtrb", offsets), ("ours", [0, 64])):
            for off in offs:
                v = self.perf("base", iters, "warm", q, "--layout", "stack", "--offset", off, "--iters", iters)
                v["offset"] = off
                res[q].append(v)
        return res

    def e1b_std_ratio(self):
        """Repeated ours vs std runs: run-to-run spread of the throughput ratio."""
        rows = []
        for _ in range(1 if self.quick else 3):
            res = {}
            out = self.run(["cargo", "bench", "-q", "--bench", "spsc", "--", *self.cpus,
                            "--only", "ours,std-sync-channel"]).stdout
            section = None
            for line in out.splitlines():
                if line.startswith("Throughput"):
                    section = "tp"
                elif line.startswith("Round-trip"):
                    section = None
                f = line.split()
                if section == "tp" and len(f) == 3 and f[0] != "queue":
                    res[f[0]] = (float(f[1]), float(f[2]))
            rows.append({"decoupled": res["ours"][0] / res["std-sync-channel"][0],
                         "bounded": res["ours"][1] / res["std-sync-channel"][1],
                         "raw": res})
        return rows

    def e8_cold_sizes(self):
        """Random-order cold RTT vs number of queue pairs (memory footprint), glibc."""
        sizes = [4096, 65536] if self.quick else [4096, 16384, 65536, 262144]
        res = {}
        for n in sizes:
            rounds = max(4, 1_048_576 // n)
            for q in ("ours", "rtrb"):
                xs = [self.lab("base", "cold", q, "--shuffle", "--queues", n, "--rounds", rounds)["rtt_ns"]
                      for _ in range(1 if self.quick else 3)]
                res[f"{n}/{q}"] = statistics.median(xs)
        return res

    def e9_cache_lines(self):
        """`perf c2c` with ASLR on and off (c2c_aslr.py): which cache lines bounce between cores."""
        if not Path("/sys/bus/event_source/devices/ibs_op").exists():
            return {"skipped": "no AMD IBS on this machine"}
        sys.path.insert(0, str(EXP))
        import c2c_aslr
        n = (2, 1, 1) if self.quick else (8, 3, 3)
        rows = c2c_aslr.campaign(self.bins["base"], EXP / "target" / "c2c", self.cpus, *n,
                                 iters=200_000 if self.quick else 2_000_000)
        self.log.write("\n[E9 rows]\n" + json.dumps(rows, indent=1, default=str) + "\n")
        return {"rows": rows}

    def e10_header_traffic(self):
        """Op-sampled queue-header traffic per round trip: ours vs rtrb in clean placements."""
        if not Path("/sys/bus/event_source/devices/ibs_op").exists():
            return {"skipped": "no AMD IBS on this machine"}
        sys.path.insert(0, str(EXP))
        import c2c_aslr
        rows = c2c_aslr.header_traffic(self.bins["base"], EXP / "target" / "c2c", self.cpus,
                                       iters=200_000 if self.quick else 2_000_000)
        self.log.write("\n[E10 rows]\n" + json.dumps(rows, indent=1, default=str) + "\n")
        return {"rows": rows}

    def e11_bench_c2c(self):
        """`perf c2c` on the real benchmark binary, ASLR on and off (c2c_aslr.bench_campaign)."""
        if not Path("/sys/bus/event_source/devices/ibs_op").exists():
            return {"skipped": "no AMD IBS on this machine"}
        sys.path.insert(0, str(EXP))
        import c2c_aslr
        n = (2, 1) if self.quick else (10, 3)
        rows = c2c_aslr.bench_campaign(self.bench_exe(), EXP / "target" / "c2c" / "bench", self.cpus, *n)
        self.log.write("\n[E11 rows]\n" + json.dumps(rows, indent=1, default=str) + "\n")
        return {"rows": rows}

    def e7_cold(self):
        """Cold RTT: queues x walk order x allocator, plus single-variable ablations."""
        configs = [("base", "ours"), ("base", "rtrb"), ("unaligned_buf", "ours"), ("hdr", "ours"),
                   ("mimalloc", "ours"), ("mimalloc", "rtrb")]
        reps = 2 if self.quick else 5
        extra = ["--queues", "16384"] if self.quick else []
        samples = {}
        for _ in range(reps):
            for order in ("sequential", "random"):
                for variant, q in configs:
                    args = ["cold", q, *extra] + (["--shuffle"] if order == "random" else [])
                    r = self.lab(variant, *args)
                    samples.setdefault(f"{variant}/{q}/{order}", []).append(r["rtt_ns"])
        addrs = {f"{v}/{q}": self.lab(v, "cold", q, "--addr", "--queues", 65536)
                 for v, q in [("base", "ours"), ("base", "rtrb"), ("unaligned_buf", "ours"),
                              ("mimalloc", "ours"), ("mimalloc", "rtrb")]}
        n, rounds = (16384, 4) if self.quick else (262144, 4)
        counters = {f"{v}/{q}": self.perf(v, n * rounds, "cold", q, *extra, aslr=True)
                    for v, q in [("base", "ours"), ("unaligned_buf", "ours"), ("base", "rtrb")]}
        return {"samples": samples,
                "median": {k: statistics.median(v) for k, v in samples.items()},
                "addrs": addrs, "counters": counters}


# ---------------------------------------------------------------------------
# Claim checks
# ---------------------------------------------------------------------------

def within(x, lo, hi):
    return lo <= x <= hi


CLAIMS = {
    1: "~110-120 ns median inter-core round trip (p99 ~250 ns), stable in every memory layout tested; "
       "rtrb ranged ~110-300 ns depending on where its handles landed",
    2: "Batching reaches ~880M items/s, on par with rtrb's chunk API; single-item throughput "
       "~2.5x std::sync_channel",
    3: "Traced rtrb's ~2.4x latency swing to ASLR-dependent false sharing with perf",
    4: "A ~40% cold-cache lead came from glibc's allocator (within ~10% under mimalloc); a ~10-15% "
       "random-access lead at DRAM-resident sizes holds with mimalloc too",
}


def checks(R):
    """Each claim (approximate, as worded in CLAIMS), the measurement that tests it,
    and whether it holds. "~x" is tested as x within the stated tolerance."""
    out = []
    def add(n, test, value, ok):
        out.append({"claim": f"{n}: {CLAIMS[n]}" if isinstance(n, int) else n,
                    "test": test, "value": value, "pass": bool(ok)})
    med = statistics.median

    # Bullet 1
    pl, aslr, suite = R["placement"], R["aslr"], R["suite"]
    ours_all = [r["rtt_ns"] for r in pl["ours"]] + aslr["ours_aslr_on"]
    rtrb_all = [r["rtt_ns"] for r in pl["rtrb"]] + aslr["rtrb_aslr_on"] + aslr["rtrb_aslr_off"]
    m = med(ours_all)
    add(1, "ours median warm RTT over all layouts ~110-120 ns (105-126)",
        f"median {m:.0f} ns, range {min(ours_all):.0f}-{max(ours_all):.0f} ({len(ours_all)} runs)", within(m, 105, 126))
    ratio = max(ours_all) / min(ours_all)
    add(1, "ours stable across layouts: max/min <= 1.2", f"{ratio:.2f}x", ratio <= 1.2)
    shared = [r for r in pl["ours"] if r["xthread_lines"] > 0]
    add(1, "ours handles never share a cache line across threads",
        f"{len(shared)} of {len(pl['ours'])} placements share", not shared)
    p99 = suite["ours"]["p99"]
    add(1, "ours p99 (suite) ~250 ns (+-10%)", f"{p99:.0f} ns", within(p99, 225, 275))
    lo, hi = min(rtrb_all), max(rtrb_all)
    add(1, "rtrb range ~110-300 ns (min 100-125, max 270-330)",
        f"{lo:.0f}-{hi:.0f} ns, median {med(rtrb_all):.0f} ({len(rtrb_all)} runs)", within(lo, 100, 125) and within(hi, 270, 330))

    # Bullet 2
    b = R["batch"]["batch"].get(256) or R["batch"]["batch"].get("256")
    add(2, "ours batched (iter, batch 256) ~880 Mops/s (+-5%)", f"{b['ours_iter']:.1f}", within(b["ours_iter"], 836, 924))
    r = b["ours_iter"] / b["rtrb_chunk"]
    add(2, "on par with rtrb's chunk API at batch 256 (+-10%)", f"{r:.3f}x", within(r, 0.90, 1.10))
    bs = [suite["ours"]["bounded"] / suite["std-sync-channel"]["bounded"]] + [x["bounded"] for x in R["std_ratio"]]
    ds = [suite["ours"]["decoupled"] / suite["std-sync-channel"]["decoupled"]] + [x["decoupled"] for x in R["std_ratio"]]
    add(2, "ours / std, bounded throughput: median of suite runs ~2.5x (+-15%)",
        f"median {med(bs):.2f}x, range {min(bs):.2f}-{max(bs):.2f}x (decoupled {min(ds):.2f}-{max(ds):.2f}x, {len(bs)} runs)",
        within(med(bs), 2.13, 2.88))

    # Bullet 3
    sweep = [r for r in pl["rtrb"] if r["layout"] == "stack" and r["heap_skew"] == 0]
    clean = [r["rtt_ns"] for r in sweep if r["xthread_lines"] == 0]
    dirty = [r["rtt_ns"] for r in sweep if r["xthread_lines"] > 0]
    if clean and dirty:
        sw = max(dirty) / min(clean)
        add(3, "swing: worst sharing placement / best clean placement ~2.4x (+-15%)",
            f"{sw:.2f}x ({min(clean):.0f} -> {max(dirty):.0f} ns)", within(sw, 2.04, 2.76))
        add(3, "every placement without a shared line is faster than every placement with one",
            f"clean {min(clean):.0f}-{max(clean):.0f} ns ({len(clean)}), sharing {min(dirty):.0f}-{max(dirty):.0f} ns ({len(dirty)})",
            max(clean) < min(dirty))
    else:
        add(3, "sweep must contain clean and sharing placements", f"{len(clean)} clean, {len(dirty)} sharing", False)
    on, off = aslr["rtrb_aslr_on"], aslr["rtrb_aslr_off"]
    add(3, "ASLR on: the same binary varies between runs (max/min >= 1.25)",
        f"{max(on) / min(on):.2f}x ({min(on):.0f}-{max(on):.0f} ns, {len(on)} runs)", max(on) / min(on) >= 1.25)
    add(3, "ASLR off: no variation between runs (<= 5%)", f"{max(off) / min(off):.3f}x ({len(off)} runs)", max(off) / min(off) <= 1.05)
    wc = R["warm_counters"]["rtrb"]
    sh = [v for v in wc if v.get("xthread_lines", 0) > 0]
    cl = [v for v in wc if v.get("xthread_lines", 1) == 0]
    bad = any(v["multiplexed"] or not v.get("placement_consistent", True) for v in wc)
    if sh and cl:
        mean = lambda xs, k: statistics.mean(x[k] for x in xs)
        fr = mean(sh, "xcore_fills") / mean(cl, "xcore_fills")
        ur = mean(sh, "upgrades") / mean(cl, "upgrades")
        add(3, "perf: sharing placements move >= 2x the cross-core lines and ownership upgrades",
            f"{len(sh)} sharing vs {len(cl)} clean: lines {fr:.2f}x, upgrades {ur:.2f}x{' (MULTIPLEXED/INCONSISTENT)' if bad else ''}",
            fr >= 2 and ur >= 2 and not bad)
    else:
        add(3, "perf sweep must contain clean and sharing placements", f"{len(cl)} clean, {len(sh)} sharing", False)
    e9 = R.get("cache_lines", {})
    if "rows" in e9 and not all("aslr" in r for r in e9["rows"]):
        add(3, "c2c recordings, ASLR on/off", "not in this run (recorded before E9 used perf c2c)", True)
    elif "rows" in e9:
        rows = e9["rows"]
        rt_on = [r for r in rows if r["queue"] == "rtrb" and r["aslr"]]
        rt_off = [r for r in rows if r["queue"] == "rtrb" and not r["aslr"]]
        ours = [r for r in rows if r["queue"] == "ours"]
        sharing = [r for r in rt_on + rt_off if int(r["xthread_lines"]) > 0]
        clean = [r for r in rt_on + ours if int(r["xthread_lines"]) == 0]
        hot_is_handle = lambda r: bool(r["top_lines"]) and r["top_lines"][0]["region"].startswith("handles")
        ok = (bool(sharing) and all(r["handle_share"] >= 0.8 and hot_is_handle(r) for r in sharing)
              and all(r["handle_share"] <= 0.05 and not hot_is_handle(r) for r in clean))
        add(3, "c2c recordings, ASLR on/off: in every run whose handles share a line, that line is the hottest "
               "cross-core line (>= 80% of cross-core loads); in every clean run (incl. ours) handle lines get <= 5%",
            f"{len(sharing)} sharing runs: {min((r['handle_share'] for r in sharing), default=0):.0%}-"
            f"{max((r['handle_share'] for r in sharing), default=0):.0%} on handles; {len(clean)} clean runs: "
            f"{max((r['handle_share'] for r in clean), default=0):.0%} max", ok)
        offs = {(r["tx1_P"], r["xthread_lines"], r["top_lines"][0]["line"] if r["top_lines"] else None) for r in rt_off}
        add(3, "c2c recordings, ASLR off: same placement and same hottest line every run",
            f"{len(offs)} distinct (placement, hottest line) over {len(rt_off)} runs", len(offs) == 1 and bool(rt_off))
        addrs = {r["tx1_P"] for r in rt_on}
        add(3, "c2c recordings, ASLR on: the placement changes between runs",
            f"{len(addrs)} distinct handle addresses over {len(rt_on)} runs; "
            f"{sum(int(r['xthread_lines']) > 0 for r in rt_on)} sharing, {sum(int(r['xthread_lines']) == 0 for r in rt_on)} clean",
            len(addrs) == len(rt_on) and len(rt_on) > 1)
    elif "skipped" in e9:
        add(3, "c2c recordings", e9["skipped"], True)
    e11 = R.get("bench_c2c")
    if e11 and "rows" in e11:
        rows = [r for r in e11["rows"] if "error" not in r]
        fastest = min(r["rtt_ns"] for r in rows)
        slow = [r for r in rows if r["rtt_ns"] >= 1.4 * fastest]
        fast = [r for r in rows if r["rtt_ns"] < 1.4 * fastest]
        def false_shared(r):
            t = r["top_lines"][0] if r["top_lines"] else {}
            acc = t.get("accesses", {})
            # Both cores touch the line (loads or stores). In partial-sharing placements the
            # consumer only stores to it, which halves the cross-core traffic, so the queue's
            # own header traffic is a larger share: require a majority, not 80%.
            both = len({k.split()[0] for k in acc if acc[k] >= 50}) >= 2
            return t.get("where") == "producer stack" and both and r["stack_share"] > 0.5
        ok = bool(slow) and all(false_shared(r) for r in slow) and all(r["stack_share"] <= 0.05 for r in fast)
        add(3, "c2c on the real benchmark binary: every slow run's hottest cross-core line is on the producer's "
               "stack, touched by both cores, majority of cross-core loads; fast runs <= 5% on the stack",
            f"{len(slow)} slow ({min((r['rtt_ns'] for r in slow), default=0):.0f}-{max((r['rtt_ns'] for r in slow), default=0):.0f} ns): "
            f"{', '.join(f'{r['stack_share']:.0%}' for r in slow)}; {len(fast)} fast "
            f"({', '.join(f'{r['rtt_ns']:.0f} ns {r['stack_share']:.0%}' for r in fast)})", ok)
        off = [r for r in rows if not r["aslr"]]
        lines = {r["top_lines"][0]["line"] if r["top_lines"] else None for r in off}
        add(3, "c2c on the real benchmark binary, ASLR off: same hottest line every run",
            f"{len(lines)} distinct over {len(off)} runs", len(lines) == 1 and bool(off))
    e10 = R.get("header_traffic")
    if e10 and "rows" in e10:
        rows, (cons, prod) = e10["rows"], R["env"]["cpus (consumer, producer)"].split(", ")
        stores = [v for r in rows for k, v in r["per_round_trip"].items() if " STORE " in k and (".head" in k or ".tail" in k)]
        add(1, "header traffic estimator sane: every head/tail store ~1 per round trip (0.5-1.5)",
            f"{min(stores):.2f}-{max(stores):.2f}", stores and all(0.5 <= x <= 1.5 for x in stores))
        def own_sharing(r):
            bad = []
            for k, v in r["per_round_trip"].items():
                if k.endswith("xcore") and v > 0.1:
                    line, cpu = k.split()[0], k.split()[2]
                    reader = f"cpu{cons}" if line == "q1.tail" else (f"cpu{prod}" if line == "q2.tail" else None)
                    if cpu != reader:
                        bad.append(f"{k}={v}")
            return bad
        bad = [f"{r['name']}: {b}" for r in rows for b in own_sharing(r)]
        add(1, "no header sharing: each tail line is loaded cross-core only by its reader, heads by nobody",
            "; ".join(bad) if bad else f"clean in all {len(rows)} runs", not bad)
        ours = [r["xcore_total"] for r in rows if r["queue"] == "ours"]
        rt = [r["xcore_total"] for r in rows if r["queue"] == "rtrb"]
        if ours and rt:
            ratio = statistics.mean(ours) / statistics.mean(rt)
            add(1, "ours vs clean rtrb: cross-core header loads per round trip within +-20%",
                f"ours {min(ours):.2f}-{max(ours):.2f}, rtrb {min(rt):.2f}-{max(rt):.2f} ({ratio:.2f}x)", 0.8 <= ratio <= 1.2)
        else:
            add(1, "ours vs clean rtrb header traffic", "no clean rtrb placement found", False)
    na = [r["rtt_ns"] for r in R["no_handle_align"]["ours"]]
    al = [r["rtt_ns"] for r in pl["ours"] if r["layout"] == "stack" and r["heap_skew"] == 0]
    add(3, "ablation: ours without the 128-byte handle alignment is slower at every offset",
        f"aligned {min(al):.0f}-{max(al):.0f} ns, unaligned {min(na):.0f}-{max(na):.0f} ns", min(na) > max(al))

    # Bullet 4
    m = R["cold"]["median"]
    lead = lambda a, b: 1 - m[a] / m[b]
    l = lead("base/ours/sequential", "base/rtrb/sequential")
    add(4, "glibc, sequential: ours lead ~40% (35-50%)", f"{l:.1%}", within(l, 0.35, 0.50))
    l = lead("mimalloc/ours/sequential", "mimalloc/rtrb/sequential")
    add(4, "mimalloc, sequential: the lead falls to within ~10% (|lead| <= 10%)", f"{l:+.1%}", abs(l) <= 0.10)
    r = m["unaligned_buf/ours/sequential"] / m["base/rtrb/sequential"]
    add(4, "ablation: ours with a plain buffer allocation matches rtrb (glibc, sequential, +-10%)", f"{r:.3f}x", within(r, 0.90, 1.10))
    c = R["cold"]["counters"]
    dr = c["unaligned_buf/ours"]["dram_misses"] / max(c["base/ours"]["dram_misses"], 1e-9)
    add(4, "mechanism: plain buffer allocation -> >= 3x DRAM demand misses per round trip",
        f"{c['base/ours']['dram_misses']:.2f} -> {c['unaligned_buf/ours']['dram_misses']:.2f} per round trip", dr >= 3)
    lg = lead("base/ours/random", "base/rtrb/random")
    lm = lead("mimalloc/ours/random", "mimalloc/rtrb/random")
    add(4, "random order, 262K pairs, glibc: lead ~10-15% (7-17%)", f"{lg:.1%}", within(lg, 0.07, 0.17))
    add(4, "random order, 262K pairs, mimalloc: lead ~10-15% (7-17%)", f"{lm:.1%}", within(lm, 0.07, 0.17))
    r = m["hdr/ours/random"] / m["base/rtrb/random"]
    add(4, "ablation: ours reading the shared header matches rtrb (glibc, random, +-7%)", f"{r:.3f}x", within(r, 0.93, 1.07))
    cs = R["cold_sizes"]
    sizes = sorted({int(k.split("/")[0]) for k in cs})
    leads = {n: 1 - cs[f"{n}/ours"] / cs[f"{n}/rtrb"] for n in sizes}
    big = [l for n, l in leads.items() if n >= 65536]
    add(4, "lead holds at DRAM-resident sizes (>= 64K pairs); smaller sizes reported",
        ", ".join(f"{n}: {l:+.0%}" for n, l in leads.items()), bool(big) and all(l > 0 for l in big))

    for name, ok in R["correctness"].items():
        add("correctness", f"tests pass: {name}", "pass" if ok else "FAIL", ok)
    add("validity", "CPU settings unchanged during every experiment",
        f"{len(R['settings_changes'])} change(s)", not R["settings_changes"])
    return out


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

def report(R, C):
    L = ["# Experiment results", ""]
    L += ["## Environment", ""] + [f"- **{k}:** {v}" for k, v in R["env"].items()] + [""]
    passed = sum(c["pass"] for c in C)
    L += [f"## Claim checks: {passed}/{len(C)} pass", "", "| claim | test | measured | result |", "|---|---|---|---|"]
    L += [f"| {c['claim']} | {c['test']} | {c['value']} | {'PASS' if c['pass'] else '**FAIL**'} |" for c in C]

    s = R["suite"]
    L += ["", "## E1. Benchmark suite (`benches/spsc.rs`)", "",
          "| queue | decoupled | bounded | warm | cold | p50 | p90 | p99 | p99.9 | p99.99 | max |", "|---|---|---|---|---|---|---|---|---|---|---|"]
    for q, v in s.items():
        L.append(f"| {q} | " + " | ".join(f"{v.get(k, 0):.1f}" for k in
                 ["decoupled", "bounded", "warm", "cold", "p50", "p90", "p99", "p99.9", "p99.99", "max"]) + " |")

    b = R["batch"]
    L += ["", "## E2. Batch sweep (`examples/batchbench`), Mops/s", "",
          f"Single-item: ours {b['single'].get('ours', 0):.1f}, rtrb {b['single'].get('rtrb', 0):.1f}", "",
          "| batch | ours slice | ours iter | rtrb chunk |", "|---|---|---|---|"]
    L += [f"| {k} | {v['ours_slice']:.1f} | {v['ours_iter']:.1f} | {v['rtrb_chunk']:.1f} |" for k, v in sorted(b["batch"].items())]

    a = R["aslr"]
    L += ["", "## E3. Real benchmark binary, separate processes (warm RTT, ns)", ""]
    L += [f"- **{k}:** {', '.join(f'{x:.0f}' for x in v)}" for k, v in a.items()]

    L += ["", "## E4/E5. Warm RTT vs handle placement (lab)", "",
          "| queue | layout | offset | heap skew | RTT ns | lines shared across threads |", "|---|---|---|---|---|---|"]
    for q, rows in R["placement"].items():
        L += [f"| {q} | {r['layout']} | {r['offset']} | {r['heap_skew']} | {r['rtt_ns']:.1f} | {r['xthread_lines']} |" for r in rows]
    L += [f"| ours (no 128-byte handle alignment) | {r['layout']} | {r['offset']} | {r['heap_skew']} | {r['rtt_ns']:.1f} | {r['xthread_lines']} |"
          for r in R["no_handle_align"]["ours"]]

    L += ["", "## E1b. Repeated ours vs std runs (throughput ratio)", ""]
    L += [f"- decoupled {x['decoupled']:.2f}x, bounded {x['bounded']:.2f}x ({x['raw']})" for x in R["std_ratio"]]
    keys = ["rtt_ns", "xcore_fills", "upgrades", "store_misses", "cycles", "instructions"]
    L += ["", "## E6. Counters per round trip vs stack offset, warm (lab, under perf)", "",
          "| queue | offset | lines shared | " + " | ".join(keys) + " |", "|---|---|---|" + "---|" * len(keys)]
    for q, rows in R["warm_counters"].items():
        L += [f"| {q} | {v['offset']} | {v.get('xthread_lines', '?')} | " + " | ".join(f"{v[x]:.2f}" for x in keys) + " |" for v in rows]
    e9 = R.get("cache_lines", {})
    L += ["", "## E9. `perf c2c`, ASLR on and off (`c2c_aslr.py`)", ""]
    if "rows" in e9:
        if not all("aslr" in r for r in e9["rows"]):
            L.append("Not in this run (recorded before E9 used perf c2c with ASLR on/off).")
            e9 = {}
    if "rows" in e9:
        L += [f"Recorder: {e9['rows'][0]['recorder']}. Placement and handle addresses are the ones each recorded "
              "process printed. RTT is inflated by sampling. c2c's HITM and shared-line counts are 0 on Zen 3 "
              "(IBS reports no modified-line hits), so its contended-line table is empty; the per-line columns "
              "group the same recording's cross-core loads by data cache line.", "",
              "| run | RTT ns | lines shared between threads | rx1 (consumer) | rx2 (producer) | tx1 (producer) | tx2 (consumer) | c2c loads | c2c LLC hits | c2c HITM | cross-core loads on handle lines | hottest cross-core line |",
              "|---|---|---|---|---|---|---|---|---|---|---|---|"]
        for r in e9["rows"]:
            t = r["top_lines"][0] if r["top_lines"] else {}
            c = r["c2c"]
            L.append(f"| {r['name']} | {float(r['rtt_ns']):.0f} | {r['xthread_lines']} | {r.get('rx1_C')} | {r.get('rx2_P')} | "
                     f"{r.get('tx1_P')} | {r.get('tx2_C')} | "
                     f"{c['loads']} | {c['llc_hits']} | {c['hitm']} | {r['handle_share']:.0%} | "
                     f"{t.get('line', '-')}: {t.get('region', '-')}, cpus {t.get('cpus', {})} |")
    else:
        L.append(e9.get("skipped", "not run"))
    e11 = R.get("bench_c2c")
    if e11:
        L += ["", "## E11. `perf c2c` on the real benchmark binary (`benches/spsc.rs --only rtrb`), ASLR on and off", ""]
        if "rows" in e11:
            L += ["Only samples inside the warm RTT test's time window are used. The handles' stack is located from "
                  "each sample's stack pointer. RTT is the benchmark's own mean (inflated by sampling).", "",
                  "| run | RTT ns | cross-core loads | on producer stack | hottest line | where | accesses on it (samples) |",
                  "|---|---|---|---|---|---|---|"]
            for r in e11["rows"]:
                t = r["top_lines"][0] if r.get("top_lines") else {}
                L.append(f"| {r['name']} | {r['rtt_ns']:.0f} | {r.get('xcore_total')} | {r.get('stack_share', 0):.0%} | "
                         f"{t.get('line', '-')} | {t.get('where', '-')} | {t.get('accesses', {})} |")
        else:
            L.append(e11.get("skipped", "not run"))
    e10 = R.get("header_traffic")
    if e10:
        L += ["", "## E10. Queue-header traffic per round trip (op-sampled IBS, `c2c_aslr.header_traffic`)", ""]
        if "rows" in e10:
            keys = sorted({k for r in e10["rows"] for k in r["per_round_trip"]})
            L += ["IBS counts dispatched ops (`cnt_ctl=1`), so samples x period / round trips estimates accesses per "
                  "round trip. ASLR off; rtrb runs are the first placements where it reports no shared handle line.", "",
                  "| access | " + " | ".join(f"{r['name']} ({float(r['rtt_ns']):.0f} ns)" for r in e10["rows"]) + " |",
                  "|---|" + "---|" * len(e10["rows"])]
            L += [f"| {k} | " + " | ".join(f"{r['per_round_trip'].get(k, 0):.2f}" for r in e10["rows"]) + " |" for k in keys]
            L.append("| **cross-core header loads** | " + " | ".join(f"**{r['xcore_total']:.2f}**" for r in e10["rows"]) + " |")
        else:
            L.append(e10.get("skipped", "not run"))
    c = R["cold"]
    L += ["", "## E7. Cold RTT (lab), ns: median and all samples", "", "| config | median | samples |", "|---|---|---|"]
    L += [f"| {k} | {c['median'][k]:.1f} | {', '.join(f'{x:.0f}' for x in v)} |" for k, v in sorted(c["samples"].items())]
    L += ["", "Address patterns (first 2001 queues):", ""]
    L += [f"- **{k}:** header stride {v['header_stride']}; buffer stride {v['buffer_stride']}; "
          f"buffer - header {v['buffer_minus_header']}; 128-aligned {v['buffers_128_aligned']}" for k, v in c["addrs"].items()]
    keys = ["rtt_ns", "dram_misses", "dram_prefetch_fills", "xcore_fills", "store_misses", "upgrades"]
    L += ["", "Counters per round trip (glibc, sequential):", "", "| config | " + " | ".join(keys) + " |", "|---|" + "---|" * len(keys)]
    L += [f"| {k} | " + " | ".join(f"{v[x]:.2f}" for x in keys) + " |" for k, v in c["counters"].items()]
    L += ["", "## E8. Random-order cold RTT vs queue count (glibc), ns", "", "| queue pairs | ours | rtrb | ours lead |", "|---|---|---|---|"]
    cs = R["cold_sizes"]
    for n in sorted({int(k.split("/")[0]) for k in cs}):
        L.append(f"| {n} | {cs[f'{n}/ours']:.1f} | {cs[f'{n}/rtrb']:.1f} | {1 - cs[f'{n}/ours'] / cs[f'{n}/rtrb']:+.1%} |")
    if R["settings_changes"]:
        L += ["", "## CPU settings changes", ""] + [f"- {x}" for x in R["settings_changes"]]
    return "\n".join(L) + "\n"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--quick", action="store_true", help="short runs to test the pipeline")
    ap.add_argument("--cpus", nargs=2, default=["0", "2"], metavar=("CONSUMER", "PRODUCER"))
    ap.add_argument("--out", type=Path, help="output directory")
    ap.add_argument("--add", nargs=2, metavar=("EXPERIMENT", "DIR"),
                    help="run one experiment (e9, e10, e11) and merge it into a saved run, then re-grade it")
    ap.add_argument("--recheck", nargs="+", type=Path, metavar="DIR",
                    help="re-grade saved runs (results.json) against the current claims, without rerunning")
    args = ap.parse_args()
    if args.add:
        name, d = args.add[0], Path(args.add[1])
        saved = json.loads((d / "results.json").read_text())["results"]
        r = Runner(d, tuple(args.cpus), args.quick)
        r.log = open(d / "log.txt", "a")
        r.bins = {k: Path(v) for k, v in saved["bins"].items()}
        key, fn = {"e9": ("cache_lines", r.e9_cache_lines), "e10": ("header_traffic", r.e10_header_traffic),
                   "e11": ("bench_c2c", r.e11_bench_c2c)}[name]
        saved[key] = r.guarded(f"{name} (added)", fn)
        saved["settings_changes"] = saved.get("settings_changes", []) + r.settings_changes
        saved["env"][f"{name} added"] = r.environment()["date"]
        C = checks(saved)
        (d / "results.json").write_text(json.dumps({"results": saved, "checks": C}, indent=2, default=str))
        (d / "report.md").write_text(report(saved, C))
        print(f"{d}: {sum(c['pass'] for c in C)}/{len(C)} checks pass")
        for c in C:
            print(f"  {'PASS' if c['pass'] else 'FAIL'}  {c['test']}: {c['value']}")
        return
    if args.recheck:
        for d in args.recheck:
            R = json.loads((d / "results.json").read_text())["results"]
            C = checks(R)
            (d / "results.json").write_text(json.dumps({"results": R, "checks": C}, indent=2, default=str))
            (d / "report.md").write_text(report(R, C))
            print(f"{d}: {sum(c['pass'] for c in C)}/{len(C)} checks pass")
            for c in C:
                print(f"  {'PASS' if c['pass'] else 'FAIL'}  {c['test']}: {c['value']}")
        return
    for tool in ("cargo", "perf", "setarch"):
        if not shutil.which(tool):
            sys.exit(f"missing required tool: {tool}")

    stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S") + ("-quick" if args.quick else "")
    out = args.out or EXP / "results" / stamp
    out.mkdir(parents=True, exist_ok=True)
    r = Runner(out, tuple(args.cpus), args.quick)

    R = {"env": r.environment()}
    R["bins"] = r.guarded("build variants", r.build)
    R["correctness"] = r.guarded("correctness tests", r.correctness)
    R["suite"] = r.guarded("E1 suite", r.e1_suite)
    R["std_ratio"] = r.guarded("E1b ours vs std repeats", r.e1b_std_ratio)
    R["batch"] = r.guarded("E2 batch sweep", r.e2_batch)
    R["aslr"] = r.guarded("E3 ASLR runs", r.e3_aslr)
    R["placement"] = r.guarded("E4 placement sweep", r.e4_placement)
    R["no_handle_align"] = r.guarded("E5 no-alignment ablation",
                                     lambda: r.e4_placement("no_handle_align", ("ours",), boxes=False, skew=False))
    R["warm_counters"] = r.guarded("E6 warm counters", r.e6_warm_counters)
    R["cache_lines"] = r.guarded("E9 perf c2c, ASLR on/off", r.e9_cache_lines)
    R["header_traffic"] = r.guarded("E10 queue-header traffic (IBS, op-sampled)", r.e10_header_traffic)
    R["bench_c2c"] = r.guarded("E11 perf c2c on the benchmark binary, ASLR on/off", r.e11_bench_c2c)
    R["cold"] = r.guarded("E7 cold matrix", r.e7_cold)
    R["cold_sizes"] = r.guarded("E8 cold size sweep", r.e8_cold_sizes)
    R["settings_changes"] = r.settings_changes
    R["env"]["settings at end"] = r.settings()

    C = checks(R)
    (out / "results.json").write_text(json.dumps({"results": R, "checks": C}, indent=2, default=str))
    (out / "report.md").write_text(report(R, C))
    passed = sum(c["pass"] for c in C)
    print(f"\n{passed}/{len(C)} checks pass. Report: {out / 'report.md'}")
    for c in C:
        print(f"  {'PASS' if c['pass'] else 'FAIL'}  {c['test']}: {c['value']}")


if __name__ == "__main__":
    main()
