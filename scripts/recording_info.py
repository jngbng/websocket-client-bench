#!/usr/bin/env python3
"""Describe a recording made by recorder/: message types, sizes, rates, bursts.

    python3 scripts/recording_info.py recordings/upbit.rec
"""

import re
import struct
import sys
from collections import Counter

MAGIC = b"WSREC01\n"
TYPE_RE = re.compile(rb'"(?:ty|type)":"([^"]+)"')
CODE_RE = re.compile(rb'"(?:cd|code)":"([^"]+)"')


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
    return values[min(len(values) - 1, int(p * len(values)))]


def sizes(values):
    v = sorted(values)
    return f"{v[0]:,} / {pct(v, 0.5):,} / {pct(v, 0.99):,} / {v[-1]:,}"


def main():
    if len(sys.argv) != 2 or sys.argv[1].startswith("-"):
        sys.exit(__doc__)
    by_type, reads, codes, times = {}, Counter(), set(), []
    for recv_ns, payload in read(sys.argv[1]):
        head = payload[:200]
        kind = m.group(1).decode() if (m := TYPE_RE.search(head)) else "?"
        if m := CODE_RE.search(head):
            codes.add(m.group(1))
        by_type.setdefault(kind, []).append(len(payload))
        reads[recv_ns] += 1
        times.append(recv_ns)
    if not times:
        sys.exit("no messages")

    total = len(times)
    secs = max((times[-1] - times[0]) / 1e9, 1e-9)
    everything = [n for v in by_type.values() for n in v]
    print(f"{total:,} messages, {sum(everything) / 2**20:,.1f} MiB, {secs:,.1f} s, {len(codes)} markets")
    print()
    print("| type | messages | share | size min / p50 / p99 / max (B) |")
    print("|---|---:|---:|---|")
    for kind, v in sorted(by_type.items(), key=lambda kv: -len(kv[1])) + [("all", everything)]:
        print(f"| {kind} | {len(v):,} | {len(v) / total:.0%} | {sizes(v)} |")
    print()
    print("| window | mean msg | max msg |")
    print("|---|---:|---:|")
    for name, ns in (("1 s", 10**9), ("10 ms", 10**7), ("1 ms", 10**6)):
        busiest = max(Counter((t - times[0]) // ns for t in times).values())
        print(f"| {name} | {total * ns / 1e9 / secs:,.2f} | {busiest:,} |")
    print()
    per_read = sorted(reads.values())
    together = sum(n for n in per_read if n > 1) / total
    print(
        f"messages per socket read: mean {total / len(per_read):.2f}, p99 {pct(per_read, 0.99)}, "
        f"max {per_read[-1]}; {together:.0%} of messages arrived together with others"
    )


if __name__ == "__main__":
    main()
