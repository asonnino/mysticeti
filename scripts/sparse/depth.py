#!/usr/bin/env python3
"""How far below the receiver's own round blocks arrive, by path.

For each `held` event from round 10 on, the depth is the receiver's highest built round at that
moment minus the block's round. A whole block is counted as `block-author` when its author sent
it and `block-other` otherwise; pull answers mostly come from the author, so the split does not
separate pushes from pulls. Usage: depth.py RUN_DIR [RUN_DIR ...], each with its events.ndjson.
"""
import bisect
import collections
import json
import sys
from pathlib import Path

BINS = ["≤0", "1", "2", "3", "4", "5–8", "≥9"]


def bin_of(depth):
    if depth <= 0:
        return "≤0"
    if depth <= 4:
        return str(depth)
    return "5–8" if depth <= 8 else "≥9"


def path_of(event):
    via = event.get("via", "?")
    if via != "block":
        return via
    return "block-author" if event.get("from") == event["block"]["author"] else "block-other"


for arg in sys.argv[1:]:
    run = Path(arg)
    built = collections.defaultdict(list)  # node -> [(time, round)]
    held = []
    for line in open(run / "events.ndjson"):
        e = json.loads(line)
        if e["event"] == "built":
            built[e["node"]].append((e["time_ns"], e["block"]["round"]))
        elif e["event"] == "held":
            held.append((e["node"], e["time_ns"], e["block"]["round"], path_of(e)))
    times, highs = {}, {}
    for node, series in built.items():
        times[node] = [t for t, _ in series]
        top, highs[node] = 0, []
        for _, r in series:
            top = max(top, r)
            highs[node].append(top)
    count = collections.defaultdict(collections.Counter)
    for node, t, r, via in held:
        if r < 10 or node not in times:
            continue
        i = bisect.bisect_right(times[node], t) - 1
        if i >= 0:
            count[via][bin_of(highs[node][i] - r)] += 1
    total = sum(sum(c.values()) for c in count.values())
    print(f"\n{run.parent.name}  ({total} blocks held)")
    print("via".ljust(14) + "".join(b.rjust(9) for b in BINS) + "    share")
    for via, c in sorted(count.items(), key=lambda x: -sum(x[1].values())):
        n = sum(c.values())
        print(via.ljust(14) + "".join(str(c[b]).rjust(9) for b in BINS) + f"   {100 * n / total:5.1f}%")
