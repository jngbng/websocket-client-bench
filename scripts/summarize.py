#!/usr/bin/env python3
"""Summarize a run_push.sh results directory as Markdown tables.

    python3 scripts/summarize.py results/20261220-000220
    python3 scripts/summarize.py results/20261220-000220 --runs   # also one row per run

Reads <client>-<mode>-r<rep>.log (the client's "total" line) and
<client>-<mode>-r<rep>.server.log ("late ticks"). For each client and poll
mode it shows the median over repeats of every percentile, the worst max, the
late ticks summed over runs, and how many runs failed or had late ticks.
Failed runs (no total line, or an ERROR line) are left out of the medians.

With RXSTAMP=1 a second table splits the latency at the kernel receive time:
to_kernel (scheduled send -> kernel had the data) and in_client (kernel ->
callback). Each part is its own distribution: the p50 of the parts does not
add up to the p50 of the total. With FLOOD=1 a third table shows messages per
second and the CPU use of client and server (near 100%: that side was the limit).
"""

import argparse
import re
import statistics
import sys
from pathlib import Path

RUN_RE = re.compile(r"^(?P<client>.+)-(?P<mode>sleep|busy)-r(?P<rep>\d+)\.log$")
TOTAL_RE = re.compile(r"\] total (?P<fields>.*)$")
FIELD_RE = re.compile(r"(\S+?)=([\d.]+)(?:us)?")
ACKS_RE = re.compile(r"acks_per_seg=([\d.]+)")
PART_RE = re.compile(r"\] (?P<part>to_kernel|in_client) (?P<fields>.*)$")
TPUT_RE = re.compile(r"\] throughput msg/s=(?P<rate>[\d.]+) MiB/s=(?P<mib>[\d.]+) cpu=(?P<cpu>[\d.]+)%")
SERVER_CPU_RE = re.compile(r"push_server: cpu ([\d.]+)%")
SPLIT_PCTS = ["p50", "p90", "p99", "p99.9"]
LATE_RE = re.compile(r"ticks (\d+), late ticks (\d+)")

PCTS = ["p50", "p90", "p99", "p99.9", "p99.99", "max"]


def parse_run(log: Path):
    run = {"failed": False, "late": None, "ticks": None, "acks": None, "parts": {}, "tput": None, "server_cpu": None}
    text = log.read_text(errors="replace")
    total = None
    for line in text.splitlines():
        if "ERROR" in line:
            run["failed"] = True
        m = ACKS_RE.search(line)
        if m:
            run["acks"] = float(m.group(1))
        m = PART_RE.search(line)
        if m:
            run["parts"][m.group("part")] = {k: float(v) for k, v in FIELD_RE.findall(m.group("fields"))}
        m = TPUT_RE.search(line)
        if m:
            run["tput"] = {k: float(v) for k, v in m.groupdict().items()}
        m = TOTAL_RE.search(line)
        if m:
            total = dict(FIELD_RE.findall(m.group("fields")))
    if total is None:
        run["failed"] = True
    else:
        run["n"] = int(float(total.get("n", 0)))
        for p in PCTS:
            run[p] = float(total[p])
    server = log.with_name(log.name[: -len(".log")] + ".server.log")
    if server.exists():
        server_text = server.read_text(errors="replace")
        m = LATE_RE.search(server_text)
        if m:
            run["ticks"], run["late"] = int(m.group(1)), int(m.group(2))
        m = SERVER_CPU_RE.search(server_text)
        if m:
            run["server_cpu"] = float(m.group(1))
    return run


def fmt(v):
    if v is None:
        return "-"
    return f"{v:,.1f}" if v < 1000 else f"{v:,.0f}"


def fmt_acks(vals):
    return f"{statistics.median(vals):.2f}" if vals else "-"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("results_dir", type=Path)
    ap.add_argument("--runs", action="store_true", help="also print one row per run")
    args = ap.parse_args()

    runs = {}
    for log in sorted(args.results_dir.glob("*.log")):
        m = RUN_RE.match(log.name)
        if not m:
            continue
        key = (m.group("client"), m.group("mode"))
        run = parse_run(log)
        run["rep"] = int(m.group("rep"))
        runs.setdefault(key, []).append(run)

    if not runs:
        sys.exit(f"no run logs found in {args.results_dir}")

    env = args.results_dir / "env.txt"
    if env.exists():
        for line in env.read_text().splitlines():
            if line.startswith(("settings:", "boost:", "cmdline:", "load:", "nf_conntrack_buckets:")):
                print(f"- {line}")
        print()

    print("Latency in µs: median over successful runs (max column: worst run).")
    print()
    print("| client | mode | runs ok/total | " + " | ".join(PCTS) + " | ACKs/seg | late ticks (runs) |")
    print("|---|---|---|" + "---:|" * len(PCTS) + "---:|---|")
    for (client, mode), rs in sorted(runs.items()):
        ok = [r for r in rs if not r["failed"]]
        cells = []
        for p in PCTS:
            vals = [r[p] for r in ok]
            if not vals:
                cells.append("-")
            elif p == "max":
                cells.append(fmt(max(vals)))
            else:
                cells.append(fmt(statistics.median(vals)))
        lates = [r["late"] for r in rs if r["late"] is not None]
        late_runs = sum(1 for v in lates if v > 0)
        late = f"{sum(lates)} ({late_runs})" if lates else "-"
        acks = fmt_acks([r["acks"] for r in ok if r["acks"] is not None])
        print(f"| {client} | {mode} | {len(ok)}/{len(rs)} | " + " | ".join(cells) + f" | {acks} | {late} |")

    def med(vals):
        return statistics.median(vals) if vals else None

    if any(r["parts"] for rs in runs.values() for r in rs):
        print()
        print("Latency split at the kernel receive time (µs, median over runs; parts do not add up by percentile).")
        print()
        head = [f"to_kernel {p}" for p in SPLIT_PCTS] + [f"in_client {p}" for p in SPLIT_PCTS]
        print("| client | mode | " + " | ".join(head) + " |")
        print("|---|---|" + "---:|" * len(head))
        for (client, mode), rs in sorted(runs.items()):
            ok = [r for r in rs if not r["failed"]]
            cells = []
            for part in ("to_kernel", "in_client"):
                for p in SPLIT_PCTS:
                    cells.append(fmt(med([r["parts"][part][p] for r in ok if part in r["parts"]])))
            print(f"| {client} | {mode} | " + " | ".join(cells) + " |")

    # Only meaningful when push_server floods; at a fixed rate it is just the rate.
    flood = env.exists() and "FLOOD=1" in env.read_text()
    if flood and any(r["tput"] for rs in runs.values() for r in rs):
        print()
        print("Throughput of the median run (by msg/s) with the range over runs. CPU: % of one core; near 100% marks the side that set the pace.")
        print()
        print("| client | mode | msg/s (median run) | range | MiB/s | client cpu | server cpu |")
        print("|---|---|---:|---|---:|---:|---:|")
        pct = lambda v: "-" if v is None else f"{v:.0f}%"
        for (client, mode), rs in sorted(runs.items()):
            ok = sorted((r for r in rs if not r["failed"] and r["tput"]), key=lambda r: r["tput"]["rate"])
            if not ok:
                print(f"| {client} | {mode} | - | - | - | - | - |")
                continue
            # One run's numbers together: medians per column could mix a fast run's
            # rate with a slow run's CPU.
            mid = ok[(len(ok) - 1) // 2]
            lo, hi = ok[0]["tput"]["rate"], ok[-1]["tput"]["rate"]
            print(f"| {client} | {mode} | {mid['tput']['rate']:,.0f} | {lo / 1e6:.2f}M–{hi / 1e6:.2f}M | "
                  f"{fmt(mid['tput']['mib'])} | {pct(mid['tput']['cpu'])} | {pct(mid['server_cpu'])} |")

    if args.runs:
        print()
        print("| client | mode | rep | status | " + " | ".join(PCTS) + " | ACKs/seg | late ticks |")
        print("|---|---|---:|---|" + "---:|" * len(PCTS) + "---:|---:|")
        for (client, mode), rs in sorted(runs.items()):
            for r in sorted(rs, key=lambda r: r["rep"]):
                status = "FAILED" if r["failed"] else "ok"
                cells = [fmt(r.get(p)) for p in PCTS]
                acks = fmt_acks([r["acks"]] if r["acks"] is not None else [])
                late = "-" if r["late"] is None else str(r["late"])
                print(f"| {client} | {mode} | {r['rep']} | {status} | " + " | ".join(cells) + f" | {acks} | {late} |")


if __name__ == "__main__":
    main()
