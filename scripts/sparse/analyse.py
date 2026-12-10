#!/usr/bin/env python3
# Copyright (c) Mysten Labs, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Measures of simulated runs, from the events.ndjson files of runs recorded with record_events
and their metrics-*.prom files.

Per run: the admission delay (a block built to admitted at another node), the decision latency
(a leader block built to decided at each node), the round time, the decisions by kind, and the
messages and bytes sent by kind, per block admitted at another node; and, for each node that
crashes and restarts (the run's `crashes`), how long after its restart it builds at the others'
round, builds at the others' round less one a block that references a committed leader block one
round below (a vote), decides a slot built after the restart (*deciding*), and has decided
slots as high as the median of the others' (*ledger*: its ordered commit stream has caught up,
since slots are decided in order). A node's admissions and decisions from its crash
until it builds at the others' round are left out of the latencies. Over
the seeds of one setting the latencies are pooled, and the p99 of the decision latency gets a
95% interval by bootstrap over leader slots: the decisions of one slot at every node move
together, so a slot, not a single decision, is the unit of sampling.

    python3 analyse.py RUN_DIR [RUN_DIR ...]
"""

from __future__ import annotations

import json
import random
import re
import statistics
import sys
from collections import Counter
from pathlib import Path

BOOTSTRAP = 400


def pct(xs: list, p: float) -> float:
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(p * len(xs)))] if xs else float("nan")


def block_key(block: dict) -> tuple:
    return block["author"], block["round"], block["digest"]


SENT = re.compile(r'^(messages_sent_total|message_bytes_sent_total)\{kind="([^"]+)"\} (\S+)$')


def read_sent(path: Path) -> tuple:
    """Messages and bytes sent by kind, summed over the run's metrics-*.prom files."""
    messages, octets = Counter(), Counter()
    for prom in path.glob("metrics-*.prom"):
        for line in prom.read_text().splitlines():
            m = SENT.match(line)
            if m:
                (messages if m[1] == "messages_sent_total" else octets)[m[2]] += float(m[3])
    return messages, octets


def restarts(path: Path) -> dict:
    """node -> (crash, restart) times in ns from the start of the run, from the run's config."""
    config = json.loads((path / "config.json").read_text()) if (path / "config.json").exists() else {}
    out = {}
    for crash in config.get("crashes", []):
        if crash.get("restart_after_secs") is not None:
            at = crash["at_secs"]
            out[crash["node"]] = (int(at * 1e9), int((at + crash["restart_after_secs"]) * 1e9))
    return out


def read_run(path: Path) -> dict:
    """Measures of one run directory holding events.ndjson."""
    built, kinds, committed = {}, Counter(), set()
    admissions, decided = [], []  # (node, block, time) and (node, slot, block, time)
    decided_rounds = {}  # node -> [(time, round)] of every slot it decided, skips included
    by_node = {}  # node -> [(round, time, includes)] of the blocks it built
    sizes = []  # (references, bytes) of every block built
    excluded = [0, 0]  # own blocks excluded, and their transactions proposed again
    max_round = 0
    windows = restarts(path)
    with open(path / "events.ndjson") as events:
        for line in events:
            event = json.loads(line)
            kind, node, t = event["event"], event["node"], event["time_ns"]
            if kind == "built":
                built[block_key(event["block"])] = t
                max_round = max(max_round, event["block"]["round"])
                includes = {block_key(b) for b in event["includes"]} if node in windows else None
                by_node.setdefault(node, []).append((event["block"]["round"], t, includes))
                if "bytes" in event:
                    sizes.append((len(event["includes"]), event["bytes"]))
            elif kind == "excluded":
                excluded[0] += 1
                excluded[1] += event["transactions"]
            elif kind == "admitted":
                if event["block"]["author"] != node:
                    admissions.append((node, block_key(event["block"]), t))
            elif kind == "decided":
                kinds[event["decision"]] += 1
                decided_rounds.setdefault(node, []).append((t, event["round"]))
                if event["block"] is not None:
                    committed.add(block_key(event["block"]))
                    slot = (event["leader"], event["round"])
                    decided.append((node, slot, block_key(event["block"]), t))
    seconds = 1e-9

    def others_round(node, t):
        """The median, over the other nodes, of the highest round each has built by `t`."""
        highs = sorted(
            max((r for r, tb, _ in blocks if tb <= t), default=0)
            for other, blocks in by_node.items() if other != node
        )
        return highs[len(highs) // 2] if highs else 0

    def others_decided(node, t):
        """The median, over the other nodes, of the highest slot round each has decided by `t`."""
        highs = sorted(
            max((r for td, r in rounds if td <= t), default=0)
            for other, rounds in decided_rounds.items() if other != node
        )
        return highs[len(highs) // 2] if highs else 0

    rejoin, catching_up = {}, {}
    for node, (crash, up) in windows.items():
        mine = [(r, t, inc) for r, t, inc in by_node.get(node, []) if t >= up]
        building = next((t for r, t, _ in mine if r >= others_round(node, t)), None)
        # A vote at the current round: a block at or above the others' round less one that
        # references a committed leader block one round below it.
        voting = next(
            (t for r, t, inc in mine
             if r + 1 >= others_round(node, t)
             and any(b in committed and b[1] + 1 == r and b[0] != node for b in inc)),
            None,
        )
        deciding = next(
            (t for n, _, b, t in decided if n == node and t >= up and built[b] >= up), None
        )
        ledger = next(
            (t for t, r in decided_rounds.get(node, [])
             if t >= up and r >= others_decided(node, t)),
            None,
        )
        rejoin[node] = {
            name: (t - up) * seconds if t is not None else float("nan")
            for name, t in [("building", building), ("voting", voting),
                            ("deciding", deciding), ("ledger", ledger)]
        }
        # From its crash until it builds at the others' round, a node is catching up: its
        # admissions and decisions then are measured by the rejoin measures, not the latencies.
        catching_up[node] = (crash, building if building is not None else float("inf"))

    def normal(node, t, b):
        """Whether an admission or decision of `b` by `node` at `t` is a live one: not while the
        node catches up, nor of a block built before its restart (history it fetches after it
        votes again, under the K-partial designs)."""
        window = catching_up.get(node)
        if window is not None and window[0] <= t < window[1]:
            return False
        restart = windows.get(node)
        return restart is None or not (t >= restart[1] and built[b] < restart[1])

    admission = [
        (t - built[b]) * seconds for n, b, t in admissions if b in built and normal(n, t, b)
    ]
    by_slot = {}
    for n, slot, b, t in decided:
        if b in built and normal(n, t, b):
            by_slot.setdefault(slot, []).append((t - built[b]) * seconds)
    # From the first block built: a real run's times are wall-clock, a simulated run's from 0.
    last_built = (max(built.values(), default=0) - min(built.values(), default=0)) * seconds
    messages, octets = read_sent(path)
    return {
        "rejoin": rejoin,
        "messages": messages,
        "bytes": octets,
        "seconds": last_built,
        "admission": admission,
        "decision_by_slot": by_slot,
        "kinds": kinds,
        "nodes": len(by_node),
        "rounds": max_round,
        "sizes": sizes,
        "excluded": excluded,
        "round_time": last_built / max_round if max_round else float("nan"),
    }


def p99_interval(groups: list) -> tuple:
    """A 95% bootstrap interval for the pooled p99, resampling groups (leader slots)."""
    if not groups:
        return float("nan"), float("nan")
    rng = random.Random(0)
    qs = sorted(
        pct([x for _ in groups for x in rng.choice(groups)], 0.99) for _ in range(BOOTSTRAP)
    )
    return qs[int(0.025 * BOOTSTRAP)], qs[int(0.975 * BOOTSTRAP)]


def shapes(runs: list) -> dict:
    """Share and mean size (bytes) of the blocks built, sparse and dense: a block is sparse when
    it references at most a third of the committee (its own block and the leaders), dense when
    it references a quorum."""
    out = {}
    for name, pick in (("sparse", lambda refs, n: refs <= n // 3), ("dense", lambda refs, n: refs > n // 3)):
        chosen = [b for r in runs for refs, b in r.get("sizes", []) if pick(refs, r["nodes"])]
        total = sum(len(r.get("sizes", [])) for r in runs)
        if chosen and total:
            out[name] = {"share": len(chosen) / total, "bytes": statistics.mean(chosen)}
    return out


def summarise(runs: list) -> dict:
    """Pool the runs of one setting (its seeds)."""
    admission = [x for r in runs for x in r["admission"]]
    groups = [g for r in runs for g in r["decision_by_slot"].values() if g]
    decision = [x for g in groups for x in g]
    lo, hi = p99_interval(groups)
    kinds, messages, octets = Counter(), Counter(), Counter()
    for r in runs:
        kinds.update(r["kinds"])
        messages.update(r["messages"])
        octets.update(r["bytes"])
    admitted = len(admission)
    rejoin = [x for r in runs for x in r["rejoin"].values()]
    mean_of = lambda key: (statistics.mean(x[key] for x in rejoin if x[key] == x[key])
                           if any(x[key] == x[key] for x in rejoin) else float("nan"))
    node_seconds = sum(r["nodes"] * r["seconds"] for r in runs) or float("nan")
    return {
        "runs": len(runs),
        "nodes": runs[0]["nodes"] if runs else 0,
        "rounds": statistics.mean(r["rounds"] for r in runs) if runs else float("nan"),
        "blocks": shapes(runs),
        "excluded": [sum(r.get("excluded", [0, 0])[i] for r in runs) / max(len(runs), 1) for i in (0, 1)],
        "round_ms": 1e3 * statistics.mean(r["round_time"] for r in runs) if runs else float("nan"),
        "admit_p50_ms": 1e3 * pct(admission, 0.5),
        "admit_p99_ms": 1e3 * pct(admission, 0.99),
        "decide_p50_ms": 1e3 * pct(decision, 0.5),
        "decide_p99_ms": 1e3 * pct(decision, 0.99),
        "decide_p99_lo_ms": 1e3 * lo,
        "decide_p99_hi_ms": 1e3 * hi,
        "slots": len(groups),
        "kinds": dict(kinds),
        "rejoin_ms": {k: 1e3 * mean_of(k) for k in ("building", "voting", "deciding", "ledger")}
        if rejoin else {},
        "per_admitted": {k: v / admitted for k, v in messages.items()} if admitted else {},
        "kb_per_node_s": {k: v / 1e3 / node_seconds for k, v in octets.items()},
    }


def table(rows: list) -> str:
    """A Markdown table of (setting, summary) rows."""
    out = [
        "| setting | runs | n | rounds | round (ms) | admit p50 / p99 (ms) "
        "| decide p50 / p99 [95%] (ms) | decisions | messages per admitted block "
        "| KB/s per node | rejoin: building / voting / deciding / ledger (ms) "
        "| blocks: share, mean bytes | excluded blocks (transactions) per run |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for name, s in rows:
        kinds = ", ".join(f"{k} {v}" for k, v in sorted(s["kinds"].items()))
        per = ", ".join(f"{k} {v:.2f}" for k, v in sorted(s["per_admitted"].items()) if v)
        rate = ", ".join(f"{k} {v:.0f}" for k, v in sorted(s["kb_per_node_s"].items()) if v >= 0.5)
        r = s["rejoin_ms"]
        rejoin = " / ".join(f"{r[k]:.0f}" for k in ("building", "voting", "deciding", "ledger")) if r else "—"
        blocks = ", ".join(
            f"{k} {v['share']:.0%} {v['bytes']:.0f} B" for k, v in s.get("blocks", {}).items()
        ) or "—"
        out.append(
            f"| {name} | {s['runs']} | {s['nodes']} | {s['rounds']:.0f} | {s['round_ms']:.0f} "
            f"| {s['admit_p50_ms']:.0f} / {s['admit_p99_ms']:.0f} "
            f"| {s['decide_p50_ms']:.0f} / {s['decide_p99_ms']:.0f} "
            f"[{s['decide_p99_lo_ms']:.0f}–{s['decide_p99_hi_ms']:.0f}] | {kinds} | {per} | {rate} "
            f"| {rejoin} | {blocks} | {s['excluded'][0]:.0f} ({s['excluded'][1]:.0f}) |"
        )
    return "\n".join(out)


if __name__ == "__main__":
    dirs = [Path(d) for d in sys.argv[1:]]
    if not dirs:
        sys.exit(__doc__)
    print(table([(d.name, summarise([read_run(d)])) for d in dirs]))
