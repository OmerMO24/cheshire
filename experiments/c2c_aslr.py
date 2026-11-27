#!/usr/bin/env python3
"""`perf c2c` with ASLR on and off: which cache lines bounce between cores.

    python3 experiments/c2c_aslr.py [--runs-on 8] [--runs-off 3] [--ours 3]

Every run is a real `perf c2c record` of the lab's warm round-trip test with
identical arguments, so ASLR alone chooses where the handles land. For each
run this prints:
  * the placement the recorded process reports (handle addresses, and how many
    cache lines hold handles of both threads), and its RTT (inflated by
    sampling);
  * `perf c2c report --stats`: loads, cross-core ("LLC") hits, HITM, and the
    shared-line count. On Zen 3 the HITM and shared-line counts are always 0,
    because IBS does not report modified-line hits, so c2c's own contended-line
    table stays empty;
  * the same c2c recording grouped by data cache line (`c2c_lines.py`): the
    share of cross-core loads that hit the handles' lines, and the hottest line.

Uses `perf c2c record` when `perf_event_paranoid <= 1` (for example
`sudo sysctl -w kernel.perf_event_paranoid=-1`, which lasts until reboot).
Otherwise it records the same IBS samples without root, user space only
(`perf record -e ibs_op/swfilt=1/u`). Needs an AMD CPU with IBS.
"""

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

EXP = Path(__file__).resolve().parent
sys.path.insert(0, str(EXP))
import c2c_lines  # noqa: E402


def c2c_stats(data):
    out = subprocess.run(["perf", "c2c", "report", "-i", str(data), "--stats"],
                         capture_output=True, text=True, check=True).stdout
    def get(label):
        m = re.search(rf"^\s*{re.escape(label)}\s*:\s*(\d+)", out, re.M)
        return int(m.group(1)) if m else None
    return {"loads": get("Load Operations"), "llc_hits": get("Load LLC hit"),
            "hitm": get("Load Local HITM"), "peer": get("Load HIT Local Peer"),
            "shared_lines": get("Total Shared Cache Lines")}


def c2c_allowed():
    return int(Path("/proc/sys/kernel/perf_event_paranoid").read_text()) <= 1


def record(lab, out_dir, name, queue, aslr, cpus, iters, period):
    data = out_dir / f"{name}.data"
    if c2c_allowed():
        cmd = ["perf", "c2c", "record", "-c", str(period), "-o", str(data), "--"]
    else:
        cmd = ["perf", "record", "-q", "-W", "-d", "--sample-cpu", "--sample-mem-info",
               "-c", str(period), "-e", "ibs_op/swfilt=1/u", "-o", str(data), "--"]
    if not aslr:
        cmd += ["setarch", "-R"]
    cmd += [str(lab), "warm", queue, "--iters", str(iters), "--addr", "--cpus", *cpus]
    p = subprocess.run(cmd, capture_output=True, text=True, check=True)
    lab_line = next(l for l in p.stdout.splitlines() if l.startswith("kind=warm"))
    r = c2c_lines.analyse(str(data), lab_line, quiet=True)
    r["handle_share"] = r["handle_remote"] / max(r["total_remote"], 1)
    r.update(name=name, aslr=aslr, c2c=c2c_stats(data),
             recorder="perf c2c record" if c2c_allowed() else "perf record (ibs_op/swfilt=1/u)")
    return r


def campaign(lab, out_dir, cpus, runs_on=8, runs_off=3, ours=3, iters=2_000_000, period=100_000, log=None):
    """rtrb with ASLR on (runs_on) and off (runs_off), and ours with ASLR on."""
    out_dir.mkdir(parents=True, exist_ok=True)
    plan = ([(f"rtrb_aslr_on_{i}", "rtrb", True) for i in range(1, runs_on + 1)]
            + [(f"rtrb_aslr_off_{i}", "rtrb", False) for i in range(1, runs_off + 1)]
            + [(f"ours_aslr_on_{i}", "ours", True) for i in range(1, ours + 1)])
    rows = []
    for name, q, aslr in plan:
        r = record(lab, out_dir, name, q, aslr, cpus, iters, period)
        rows.append(r)
        if log:
            log(r)
    return rows


def print_row(r):
    c, t = r["c2c"], (r["top_lines"][0] if r["top_lines"] else {})
    hot = f"{t.get('line', '-')} {t.get('region', '')} cpus={t.get('cpus', {})}"
    print(f"{r['name']:<17} {float(r['rtt_ns']):>6.0f} {r['xthread_lines']:>6}  {r.get('tx1_P', '?'):>14} {r.get('rx1_C', '?'):>14} | "
          f"{c['loads']:>10} {c['llc_hits']:>7} {c['hitm']:>4} {c['shared_lines']:>5} | "
          f"{r['total_remote']:>6} {r['handle_share']:>10.0%}  {hot}", flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--runs-on", type=int, default=8)
    ap.add_argument("--runs-off", type=int, default=3)
    ap.add_argument("--ours", type=int, default=3)
    ap.add_argument("--iters", type=int, default=2_000_000)
    ap.add_argument("--period", type=int, default=100_000, help="IBS sample period (ops)")
    ap.add_argument("--cpus", nargs=2, default=["0", "2"])
    ap.add_argument("--lab", type=Path, default=EXP / "target" / "base" / "release" / "lab")
    ap.add_argument("--out", type=Path, default=EXP / "target" / "c2c")
    ap.add_argument("--json", type=Path, help="write all rows here")
    a = ap.parse_args()
    print(f"{'run':<17} {'RTT':>6} {'shared':>6}  {'tx1_P':>14} {'rx1_C':>14} | "
          f"{'c2c: loads':>10} {'LLC hit':>7} {'HITM':>4} {'lines':>5} | {'xcore':>6} {'on handles':>10}  hottest line")
    rows = campaign(a.lab, a.out, a.cpus, a.runs_on, a.runs_off, a.ours, a.iters, a.period, log=print_row)
    if a.json:
        a.json.write_text(json.dumps(rows, indent=2, default=str))


if __name__ == "__main__":
    main()


def header_traffic(lab, out_dir, cpus, iters=2_000_000, period=100_000):
    """Queue-header accesses per round trip, op-sampled, for ours and for rtrb in clean placements.

    IBS counts dispatched ops here (`cnt_ctl=1`), so samples * period /
    round trips estimates accesses per round trip. (`perf c2c record` samples
    every N *cycles*, which weights samples by time instead.) ASLR is off and
    the stack offset is swept until rtrb's own output reports no handle line
    shared between threads.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    event = "ibs_op/cnt_ctl=1/" if c2c_allowed() else "ibs_op/cnt_ctl=1,swfilt=1/u"
    round_trips = 2 * iters  # warmup + timed run, both recorded

    def rec(name, queue, offset, aslr=False):
        data = out_dir / f"{name}.data"
        cmd = ["perf", "record", "-q", "-W", "-d", "--sample-cpu", "--sample-mem-info",
               "-c", str(period), "-e", event, "-o", str(data), "--"]
        if not aslr:
            cmd += ["setarch", "-R"]
        cmd += [str(lab), "warm", queue, "--layout", "stack", "--offset", str(offset),
                "--iters", str(iters), "--addr", "--cpus", *cpus]
        p = subprocess.run(cmd, capture_output=True, text=True, check=True)
        line = next(l for l in p.stdout.splitlines() if l.startswith("kind=warm"))
        kv = dict(t.split("=", 1) for t in line.split() if "=" in t)
        detail = c2c_lines.header_detail(str(data), line, period, round_trips)
        return {"name": name, "aslr": aslr, **kv, "per_round_trip": detail,
                "xcore_total": sum(v for k, v in detail.items() if k.endswith("xcore"))}

    rows = []
    for off in range(0, 128, 8):
        r = rec(f"hdr_rtrb_{off}", "rtrb", off)
        if int(r["xthread_lines"]) == 0:
            rows.append(r)
            if sum(x["queue"] == "rtrb" for x in rows) == 2:
                break
    rows += [rec("hdr_ours_0", "ours", 0), rec("hdr_ours_40", "ours", 40),
             rec("hdr_ours_aslr_on", "ours", 0, aslr=True)]
    return rows


def bench_campaign(exe, out_dir, cpus, runs_on=10, runs_off=3, period=100_000):
    """`perf c2c record` of the real benchmark binary (rtrb only), ASLR on and off.

    The benchmark prints no addresses; `c2c_lines.bench_rtt_lines` locates the
    handles' stack from each sample's stack pointer, and keeps only the warm
    RTT test's time window.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    rows = []
    for i, aslr in [(i, True) for i in range(1, runs_on + 1)] + [(i, False) for i in range(1, runs_off + 1)]:
        name = f"bench_rtrb_aslr_{'on' if aslr else 'off'}_{i}"
        data = out_dir / f"{name}.data"
        if c2c_allowed():
            cmd = ["perf", "c2c", "record", "-c", str(period), "--user-regs=sp", "-o", str(data), "--"]
        else:
            cmd = ["perf", "record", "-q", "-W", "-d", "--sample-cpu", "--sample-mem-info", "--user-regs=sp",
                   "-c", str(period), "-e", "ibs_op/swfilt=1/u", "-o", str(data), "--"]
        if not aslr:
            cmd += ["setarch", "-R"]
        cmd += [str(exe), *cpus, "--only", "rtrb"]
        p = subprocess.run(cmd, capture_output=True, text=True, check=True)
        rtt, in_rtt = None, False
        for line in p.stdout.splitlines():
            if line.startswith("Round-trip"):
                in_rtt = True
            f = line.split()
            if in_rtt and f and f[0] == "rtrb":
                rtt = float(f[1])
        r = c2c_lines.bench_rtt_lines(str(data))
        r.update(name=name, aslr=aslr, rtt_ns=rtt)
        rows.append(r)
    return rows
