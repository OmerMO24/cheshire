#!/usr/bin/env python3
"""c2c-style cache-line analysis from AMD IBS samples, without root.

`perf c2c` cannot be used unprivileged on this machine, and on Zen 3 its HITM
table stays empty anyway: IBS reports "L3 or another core's cache in this CCX"
as one data source, with no modified-line (HITM) flag. This script does the
same analysis directly. It groups IBS load samples by 64-byte data cache line,
and counts the loads served from beyond the core's own L1/L2 ("L3 hit").
In a warm round-trip test everything fits in L1/L2, so those are cross-core
transfers. Lines holding the queue handles are labelled from the `--addr`
output of the lab run that produced the samples.

    perf record -W -d --sample-cpu --sample-mem-info -c 20000 -e 'ibs_op/swfilt=1/u' \\
        -o rec.data -- setarch -R lab warm rtrb --layout stack --offset 0 --addr > lab.txt
    python3 c2c_lines.py rec.data lab.txt
"""

import collections
import re
import subprocess
import sys


def handle_lines(lab_line):
    """Address of each handle's cache line(s) -> handle names (from `lab --addr`)."""
    kv = dict(t.split("=", 1) for t in lab_line.split() if "=" in t)
    sizes = {"tx": int(kv.get("tx_size", 0)), "rx": int(kv.get("rx_size", 0))}
    lines = collections.defaultdict(list)
    for name in ("tx1_P", "rx1_C", "tx2_C", "rx2_P"):
        if name in kv:
            off = int(kv[name], 16)
            size = sizes[name[:2]]
            for line in range(off // 64, (off + size - 1) // 64 + 1):
                lines[line * 64].append(name)
    return kv, lines


def region(line, hlines):
    """Handle lines are matched exactly, using the addresses the lab printed."""
    if line in hlines:
        return "handles " + "+".join(hlines[line])
    if line >= 0x7F0000000000:
        return "stack / mmap (slot buffers, thread stacks)"
    return "heap: queue headers (head/tail)"


def analyse(data_file, lab_line, top=6, quiet=False):
    kv, hlines = handle_lines(lab_line)
    out = subprocess.run(["perf", "script", "-i", data_file, "-F", "tid,cpu,ip,sym,addr,data_src"],
                         capture_output=True, text=True, check=True).stdout
    per_line = collections.defaultdict(lambda: {"loads": 0, "remote": 0, "cpus": collections.Counter(), "syms": collections.Counter()})
    total_remote = 0
    for row in out.splitlines():
        # perf prints a fixed order: tid [cpu] addr data_src |decoded...|BLK x| ip sym
        # (symbols can contain spaces, so the symbol is "rest of line").
        m = re.match(r"\s*\d+\s+\[(\d+)\]\s+([0-9a-f]+)\s+\S+\s+\|OP LOAD\|LVL ([^|]+)\|.*\|BLK\s+\S+\s+[0-9a-f]+\s+(.*)$", row)
        if not m:
            continue
        cpu, addr, lvl, sym = int(m.group(1)), int(m.group(2), 16), m.group(3), m.group(4).strip()
        # Name the side of the ping-pong doing the load.
        closure = re.search(r"warm_core<lab::\w+>::\{closure#(\d)\}", sym)
        if closure:
            sym = "consumer loop" if closure.group(1) == "0" else "producer loop"
        elif "warm_core" in sym:
            sym = "producer loop (inlined)"
        if addr == 0:
            continue
        line = addr & ~63
        d = per_line[line]
        d["loads"] += 1
        # Zen 3 IBS: "core, same node Any cache hit" = another core's cache
        # or L3 in this CCX (older perf versions print "L3 hit").
        if "Any cache" in lvl or lvl.startswith("L3"):
            d["remote"] += 1
            d["cpus"][cpu] += 1
            d["syms"][sym] += 1
            total_remote += 1
    rows = sorted(per_line.items(), key=lambda kvp: -kvp[1]["remote"])
    by_region = collections.Counter()
    for line, d in per_line.items():
        r = region(line, hlines)
        by_region["handle lines" if r.startswith("handles") else r] += d["remote"]
    handle_remote = by_region["handle lines"]
    top_lines = []
    for line, d in rows[:top]:
        if not d["remote"]:
            break
        top_lines.append({"line": f"{line:#x}", "cross_core_loads": d["remote"], "loads": d["loads"],
                          "cpus": dict(d["cpus"]), "region": region(line, hlines),
                          "code": d["syms"].most_common(1)[0][0]})
    if not quiet:
        print(f"{data_file}: {kv.get('queue')} offset={kv.get('offset')} rtt_ns={kv.get('rtt_ns')} "
              f"xthread_lines={kv.get('xthread_lines')}")
        print(f"  cross-core load samples: {total_remote}; on handle lines: {handle_remote} "
              f"({handle_remote / max(total_remote, 1):.0%})")
        for r, n in by_region.most_common():
            print(f"    {r:<38} {n:>7}")
        print(f"  {'cache line':>16} {'L3 loads':>8} {'all loads':>9}  cpus      what")
        for line, d in rows[:top]:
            if not d["remote"]:
                break
            what = region(line, hlines)
            cpus = ",".join(f"cpu{c}:{n}" for c, n in sorted(d["cpus"].items()))
            print(f"  {line:#16x} {d['remote']:>8} {d['loads']:>9}  {cpus:<9} {what}; in {d['syms'].most_common(1)[0][0]}")
    return {"total_remote": total_remote, "handle_remote": handle_remote,
            "by_region": dict(by_region), "top_lines": top_lines, **kv}


if __name__ == "__main__":
    data, lab_txt = sys.argv[1], sys.argv[2]
    lab_line = next(l for l in open(lab_txt) if l.startswith("kind=warm"))
    analyse(data, lab_line)


def header_detail(data_file, lab_line, period, round_trips):
    """Per-round-trip loads/stores on each queue-header line, by CPU and source.

    `lab_line` must come from `lab warm ... --addr` (q1_hdr / q2_hdr). Each
    IBS sample stands for `period` operations, so samples * period /
    round_trips estimates events per round trip.
    """
    kv = dict(t.split("=", 1) for t in lab_line.split() if "=" in t)
    fields = {}
    for q in ("q1", "q2"):
        h = int(kv[f"{q}_hdr"], 16)
        for off, name in ((0, "head"), (128, "tail"), (256, "read-only")):
            fields[(h + off) & ~63] = f"{q}.{name}"
    out = subprocess.run(["perf", "script", "-i", data_file, "-F", "tid,cpu,addr,data_src"],
                         capture_output=True, text=True, check=True).stdout
    cnt = collections.Counter()
    for row in out.splitlines():
        m = re.match(r"\s*\d+\s+\[(\d+)\]\s+([0-9a-f]+)\s+\S+\s+\|OP (LOAD|STORE)\|LVL ([^|]+)\|", row)
        if not m:
            continue
        line = int(m.group(2), 16) & ~63
        if line in fields:
            op, lvl = m.group(3), m.group(4)
            src = "-" if op == "STORE" else ("xcore" if ("Any cache" in lvl or lvl.startswith("L3")) else "local")
            cnt[(fields[line], op, int(m.group(1)), src)] += 1
    scale = period / round_trips
    return {f"{f} {op} cpu{c} {src}": round(n * scale, 3) for (f, op, c, src), n in sorted(cnt.items())}


def bench_rtt_lines(data_file, sym_filter="run_rtt<spsc::Rtrb>", top=4, stack_window=64 << 10):
    """Cross-core lines during the real benchmark's warm RTT test (benches/spsc.rs).

    The benchmark doesn't print handle addresses. Its four handles are locals of
    `run_rtt`'s frame on the main (producer) thread's stack, so each sample's
    user stack pointer (recorded with --user-regs=sp) locates that stack: a
    line within `stack_window` above the main thread's lowest sampled SP is on
    the producer's stack.

    The tests run one after another. The RTT test's time window is taken from
    the producer's samples in `sym_filter`'s code, and every sample in that
    window is kept, from both threads. Symbols alone are not enough: LTO
    merges the identical consumer loops of `run_rtt` and `run_rtt_hist`, so
    consumer samples carry the `run_rtt_hist` name.
    """
    out = subprocess.run(["perf", "script", "-i", data_file, "-F", "pid,tid,cpu,time,ip,sym,addr,data_src,uregs"],
                         capture_output=True, text=True, check=True).stdout
    rx = re.compile(r"\s*(\d+)/(\d+)\s+\[(\d+)\]\s+([\d.]+):\s+([0-9a-f]+)\s+\S+\s+\|OP (LOAD|STORE)\|LVL ([^|]+)\|.*\|BLK\s+\S+\s+"
                    r"[0-9a-f]+\s+(.*?)\s+ABI:\d+\s+SP:0x([0-9a-f]+)")
    samples = [m.groups() for m in map(rx.match, out.splitlines()) if m]
    prod = [(float(t), int(sp, 16)) for pid, tid, _, t, _, _, _, sym, sp in samples if pid == tid and sym_filter in sym]
    if not prod:
        return {"error": f"no samples in {sym_filter}"}
    t0, t1 = min(t for t, _ in prod), max(t for t, _ in prod)
    lo = min(sp for _, sp in prod)
    on_stack = lambda line: lo <= line < lo + stack_window
    xcore = collections.defaultdict(collections.Counter)
    access = collections.defaultdict(collections.Counter)
    for pid, tid, cpu, t, addr, op, lvl, sym, sp in samples:
        a = int(addr, 16)
        if not (t0 <= float(t) <= t1) or not a:
            continue
        line = a & ~63
        access[line][f"cpu{int(cpu)} {op.lower()}s"] += 1
        if op == "LOAD" and ("Any cache" in lvl or lvl.startswith("L3")):
            xcore[line][int(cpu)] += 1
    total = sum(sum(c.values()) for c in xcore.values())
    stack_total = sum(sum(c.values()) for line, c in xcore.items() if on_stack(line))
    lines = sorted(xcore.items(), key=lambda kv: -sum(kv[1].values()))[:top]
    return {
        "xcore_total": total,
        "stack_share": stack_total / max(total, 1),
        "window_s": round(t1 - t0, 3),
        "main_sp_min": f"{lo:#x}",
        "top_lines": [{"line": f"{line:#x}", "xcore_loads": sum(c.values()), "cpus": dict(c),
                       "accesses": dict(access[line]),
                       "where": "producer stack" if on_stack(line) else ("heap" if line < 0x7F0000000000 else "mmap")}
                      for line, c in lines],
    }
