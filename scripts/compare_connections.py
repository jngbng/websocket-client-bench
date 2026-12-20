#!/usr/bin/env python3
"""Open several identical Upbit connections and compare when each gets a message.

    python3 scripts/compare_connections.py -n 4 --seconds 300 -- --markets KRW-BTC,KRW-ETH,KRW-XRP

Every connection is one upbit_recorder process on this machine, so all receive
times come from the same CLOCK_MONOTONIC and can be compared directly. Options
after "--" go to upbit_recorder. The connections are spread over the addresses
the host name resolves to. Messages are matched by their full content.

Upbit sends in 10 ms beats. The beat column shows where a connection's beat
lies relative to connection 0: different beats mean different servers behind
CloudFront, the same beat suggests the same server. Strength runs from 0 (no
beat) to 1.

Public data only. Upbit allows 5 new connections per second.
"""

import argparse
import cmath
import hashlib
import socket
import struct
import subprocess
import sys
import tempfile
import time
from array import array
from collections import defaultdict
from pathlib import Path

MAGIC = b"WSREC01\n"
BEAT_NS = 10_000_000
BEAT_WINDOW_NS = 10_000_000_000  # short, so that clock drift does not blur the beat


def read(path):
    with open(path, "rb") as f:
        if f.read(8) != MAGIC:
            sys.exit(f"{path} is not a recording")
        f.read(8)  # wall clock
        while len(head := f.read(13)) == 13:
            recv_ns, size, _ = struct.unpack("<QIB", head)
            payload = f.read(size)
            if len(payload) < size:
                return
            yield recv_ns, payload


def pct(values, p):
    return sorted(values)[int(p * (len(values) - 1))]


def row(values):
    return " | ".join(f"{pct(values, p):.2f}" for p in (0.5, 0.9, 0.99)) + f" | {max(values):.1f}"


def beats(times, start, end):
    """Per window: mean position of the reads within the beat, as a complex number."""
    sums = defaultdict(complex)
    counts = defaultdict(int)
    for t in set(times):
        if start <= t <= end:
            w = (t - start) // BEAT_WINDOW_NS
            sums[w] += cmath.exp(2j * cmath.pi * ((t - start) % BEAT_NS) / BEAT_NS)
            counts[w] += 1
    return {w: sums[w] / counts[w] for w in sums if counts[w] >= 50}


def beat_text(own, reference):
    shared = own.keys() & reference.keys()
    if not shared:
        return "-"
    strength = sum(abs(own[w]) for w in shared) / len(shared)
    offset = cmath.phase(sum(own[w] * reference[w].conjugate() for w in shared)) / (2 * cmath.pi) * BEAT_NS / 1e6
    return f"{offset % 10:.1f} ms ({strength:.2f})"


def record(args, files):
    """Runs one upbit_recorder per file at the same time. Returns "address, edge" per connection."""
    if args.n < 2:
        sys.exit("-n must be at least 2")
    ips = sorted(set(socket.gethostbyname_ex("api.upbit.com")[2]))
    procs = []
    for i, file in enumerate(files):
        cmd = [args.recorder, "--out", file, "--seconds", str(args.seconds), "--ip", ips[i % len(ips)]]
        procs.append(subprocess.Popen(cmd + args.recorder_args, stdout=subprocess.PIPE, text=True))
        time.sleep(0.5)
    edges = []
    for i, proc in enumerate(procs):
        out, _ = proc.communicate()
        if proc.returncode != 0:
            sys.exit(f"connection {i} failed with {proc.returncode}:\n{out}")
        edges.append(next((ln[13:] for ln in out.splitlines() if ln.startswith("connected to ")), "?"))
    return edges


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("-n", type=int, default=4, help="connections (default 4)")
    ap.add_argument("--seconds", type=int, default=300)
    ap.add_argument("--recorder", default="build/recorder/upbit_recorder")
    ap.add_argument("--keep", metavar="DIR", help="keep the recordings in DIR, to analyse again with --from")
    ap.add_argument("--from", dest="source", metavar="DIR", help="analyse recordings kept with --keep; records nothing")
    ap.add_argument("recorder_args", nargs="*")
    args = ap.parse_args()

    tmp = None
    if args.source:
        source = Path(args.source)
        files = sorted(source.glob("*.rec"), key=lambda f: int(f.stem))
        args.n = len(files)
        edges = (source / "edges.txt").read_text().splitlines()
    else:
        if args.keep:
            source = Path(args.keep)
            source.mkdir(parents=True, exist_ok=True)
        else:
            tmp = tempfile.TemporaryDirectory()
            source = Path(tmp.name)
        files = [source / f"{i}.rec" for i in range(args.n)]
        edges = record(args, files)
        (source / "edges.txt").write_text("\n".join(edges) + "\n")
    if args.n < 2:
        ap.error("need at least 2 connections")

    # content digest -> first arrival per connection, for the time all connections
    # were open. A digest instead of the payload keeps the whole market (about
    # 1.3 MB/s per connection) within the memory of a 1 GB machine.
    arrivals = defaultdict(dict)
    bounds = []
    all_times = []
    for i, file in enumerate(files):
        times = array("q")
        for recv_ns, payload in read(file):
            arrivals[hashlib.blake2b(payload, digest_size=16).digest()].setdefault(i, recv_ns)
            times.append(recv_ns)
        bounds.append((times[0], times[-1]))
        all_times.append(times)
    if tmp:
        tmp.cleanup()
    start, end = max(b[0] for b in bounds), min(b[1] for b in bounds)
    window = [a for a in arrivals.values() if start <= min(a.values()) and max(a.values()) <= end]
    common = [a for a in window if len(a) == args.n]
    if not common:
        sys.exit("no message was seen by every connection")

    beat = [beats(times, start, end) for times in all_times]
    lag = [[] for _ in range(args.n)]
    wins = [0] * args.n
    for a in common:
        first = min(a.values())
        wins[min(a, key=a.get)] += 1
        for i, t in a.items():
            lag[i].append((t - first) / 1e6)

    print(f"{len(common):,} messages seen by all {args.n} connections ({len(common) / len(window):.1%}), ", end="")
    print(f"{(end - start) / 1e9:.0f} s")
    print()
    print("Delay behind the first connection to get the same message, ms:")
    print()
    print("| connection | address, edge | beat (strength) | first | p50 | p90 | p99 | max |")
    print("|---:|---|---|---:|---:|---:|---:|---:|")
    for i in range(args.n):
        print(f"| {i} | {edges[i]} | {beat_text(beat[i], beat[0])} | {wins[i] / len(common):.0%} | {row(lag[i])} |")
    best = min(range(args.n), key=lambda i: sum(lag[i]))
    print()
    print(f"Best single connection (lowest mean): {best}. Its row is what taking the first of {args.n} would save.")
    print()
    print("Saved against a typical connection when racing the first k (mean over connections, ms):")
    print()
    print("| k | p50 | p90 | p99 | max |")
    print("|---:|---:|---:|---:|---:|")
    for k in range(2, args.n + 1):
        saved = []
        for a in common:
            first = min(a[i] for i in range(k))
            saved.append(sum(a[i] - first for i in range(k)) / k / 1e6)
        print(f"| {k} | {row(saved)} |")


if __name__ == "__main__":
    main()
