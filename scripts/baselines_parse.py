#!/usr/bin/env python3
# Copyright (c) Mysten Labs, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Streaming per-node log parser for the Ditto / Ipotane / Icarus baselines.

Usage: baselines_parse.py LOGS_DIR OUT_DIR [--jobs N]

LOGS_DIR holds node-<i>.log and client-<i>.log (plus optional down.json / crash.json).
Every node log is streamed line by line in its own process; only compact per-node data
(first-commit time per digest, payload sizes, sample -> payload) is kept. Latency is
measured PER NODE: for sample tx s in payload d, at node j it is
(first commit of d at node j) - send(s), and belongs to the bin/window of node j's commit.

Outputs (OUT_DIR): timeseries.csv, plateau.json, nodes.json, commits.csv,
commits-pernode.csv.gz, summary.json, and copies of crash.json / down.json.
Python 3.8 compatible, stdlib only.
"""
import argparse
from array import array
import bisect
import calendar
import csv
import glob
import gzip
import json
import multiprocessing
import os
import re
import sys
import time
from datetime import datetime

SERIES_STEP_S = 2
PLATEAU_WINDOW_S = 60
PLATEAU_STEP_S = 15
PLATEAU_WARMUP_S = float(os.environ.get("PLATEAU_WARMUP_S", PLATEAU_WINDOW_S))
BURST_CAP = 1.1
KEEP_FRACTION = 0.9
LAGGING_FRACTION = 0.9
LAGGING_MEDIAN_LAG_MS = 1000.0

# Formats: Icarus "Created B4 -> <digest>", Ditto "Created B4(<digest>)",
# Ipotane "Created B12(<digest>) epoch 0 round 1 tag 1". The digest never has a space.
CREATED_RE = re.compile(r"Created B\d+(?: -> |\()([^\s)]+)")
COMMITTED_RE = re.compile(r"Committed B\d+(?: -> |\()([^\s)]+)")
PAYLOAD_RE = re.compile(r"Payload ([^ ]+) contains (?:(\d+) B|sample tx (\d+))")
TS_RE = re.compile(r"\[(\S+Z) ")
CONFIG_RE = re.compile(r"\] (?:Consensus|Mempool) .* set to ")

NO_TIME = float("inf")
_HOUR_CACHE = {}


def to_posix(line):
    """Epoch seconds of the '[YYYY-MM-DDTHH:MM:SS.mmmZ' prefix of a log line."""
    if len(line) > 25 and line[0] == "[" and line[24] == "Z" and line[11] == "T":
        key = line[1:14]
        base = _HOUR_CACHE.get(key)
        if base is None:
            base = calendar.timegm(time.strptime(key, "%Y-%m-%dT%H"))
            _HOUR_CACHE[key] = base
        return base + int(line[15:17]) * 60 + int(line[18:20]) + int(line[21:24]) / 1000.0
    match = TS_RE.match(line)
    if match is None:
        return None
    stamp = datetime.strptime(match.group(1)[:-1].ljust(26, "0")[:26], "%Y-%m-%dT%H:%M:%S.%f")
    return calendar.timegm(stamp.timetuple()) + stamp.microsecond / 1e6


def index_of(path):
    return int(re.search(r"-(\d+)\.log$", path).group(1))


def parse_client(path):
    size = rate = start = None
    samples = {}
    misses = errors = 0
    with open(path, "r", errors="replace") as handle:
        for line in handle:
            if "Transactions size" in line:
                size = int(re.search(r"Transactions size: (\d+)", line).group(1))
            elif "Transactions rate" in line:
                rate = int(re.search(r"Transactions rate: (\d+)", line).group(1))
            elif "Start sending" in line:
                if start is None:
                    start = to_posix(line)
            elif "sample transaction" in line:
                samples[int(line.rsplit(" ", 1)[1])] = to_posix(line)
            elif "rate too high" in line:
                misses += 1
            elif "Error" in line:
                errors += 1
    return {"id": index_of(path), "size": size, "rate": rate, "start": start,
            "samples": samples, "misses": misses, "errors": errors}


def parse_node(path):
    created = {}
    committed = {}
    sizes = {}
    samples = {}  # sample tx id -> payload digest
    timeouts = panics = 0
    config = []
    with open(path, "r", errors="replace") as handle:
        for line in handle:
            if "Committed B" in line:
                match = COMMITTED_RE.search(line)
                if match is not None:
                    digest = match.group(1)
                    if digest not in committed:
                        committed[digest] = to_posix(line)
                continue
            if "Created B" in line:
                match = CREATED_RE.search(line)
                if match is not None:
                    digest = match.group(1)
                    if digest not in created:
                        created[digest] = to_posix(line)
                continue
            if "Payload " in line:
                match = PAYLOAD_RE.search(line)
                if match is not None:
                    if match.group(2) is not None:
                        sizes[match.group(1)] = int(match.group(2))
                    else:
                        samples[int(match.group(3))] = match.group(1)
                continue
            if " WARN " in line:
                if "Timeout" in line:
                    timeouts += 1
                continue
            if "panic" in line:
                panics += 1
            elif len(config) < 40 and "set to" in line and CONFIG_RE.search(line):
                config.append(line[line.index("] ") + 2:].strip())
    return {"id": index_of(path), "created": created, "committed": committed, "sizes": sizes,
            "samples": samples, "timeouts": timeouts, "panics": panics, "config": config}


def parse_one(task):
    kind, path = task
    return (kind, parse_client(path) if kind == "client" else parse_node(path))


def quantile(sorted_values, q):
    """Linear-interpolation quantile (numpy default), q in [0, 100]; None if empty."""
    if not sorted_values:
        return None
    k = (len(sorted_values) - 1) * q / 100.0
    low = int(k)
    high = min(low + 1, len(sorted_values) - 1)
    return sorted_values[low] + (sorted_values[high] - sorted_values[low]) * (k - low)


def describe(latencies):
    """p50/p90/p99/mean of a list of latencies in ms (None if empty)."""
    if not latencies:
        return None
    ordered = sorted(latencies)
    return {"p50": quantile(ordered, 50), "p90": quantile(ordered, 90),
            "p99": quantile(ordered, 99), "mean": sum(ordered) / len(ordered)}


def average_over_nodes(per_node):
    """Mean of each statistic over the nodes that have one."""
    rows = [x for x in per_node if x is not None]
    if not rows:
        return None
    result = {key: sum(row[key] for row in rows) / len(rows) for key in rows[0]}
    result["nodes"] = len(rows)
    return result


def rounded(value, digits=1):
    return "" if value is None else round(value, digits)


def read_json(path):
    if not os.path.exists(path):
        return None
    with open(path) as handle:
        return json.load(handle)


def kill_posix_of(crash):
    for key in ("kill_posix", "kill_time_posix"):
        if crash.get(key) is not None:
            return float(crash[key])
    stamp = crash.get("kill_utc") or crash.get("kill_time_utc")
    if stamp:
        return datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()
    return None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("logs_dir")
    parser.add_argument("out_dir")
    parser.add_argument("--jobs", type=int, default=min(8, os.cpu_count() or 1))
    args = parser.parse_args()
    wall_start = time.time()
    os.makedirs(args.out_dir, exist_ok=True)

    tasks = [("client", p) for p in sorted(glob.glob(os.path.join(args.logs_dir, "client-*.log")))]
    node_paths = sorted(glob.glob(os.path.join(args.logs_dir, "node-*.log")), key=index_of)
    # Big logs first so the pool stays busy.
    tasks += [("node", p) for p in sorted(node_paths, key=os.path.getsize, reverse=True)]
    clients, nodes = {}, {}
    first_created = {}
    digest_ids = {}  # digest -> dense id; per-node commit times are arrays indexed by it
    with multiprocessing.Pool(max(1, args.jobs)) as pool:
        for kind, data in pool.imap_unordered(parse_one, tasks):
            if kind == "node":
                times = array("d")
                for digest, stamp in data["committed"].items():
                    digest_id = digest_ids.setdefault(digest, len(digest_ids))
                    if digest_id >= len(times):
                        times.extend([NO_TIME] * (digest_id + 1 - len(times)))
                    times[digest_id] = stamp
                for digest, stamp in data["created"].items():
                    if digest not in first_created or stamp < first_created[digest]:
                        first_created[digest] = stamp
                data["created"] = None
                data["committed_count"] = len(data["committed"])
                data["committed"] = times
                data["sizes"] = {digest_ids.get(d, -1): v for d, v in data["sizes"].items()}
                data["sizes"].pop(-1, None)
                data["samples"] = {
                    t: digest_ids.setdefault(d, len(digest_ids))
                    for t, d in data["samples"].items()
                }
            (clients if kind == "client" else nodes)[data["id"]] = data
    digest_count = len(digest_ids)
    if not clients or not nodes:
        sys.exit("no client or node logs in " + args.logs_dir)

    down_json = read_json(os.path.join(args.logs_dir, "down.json"))
    crash_json = read_json(os.path.join(args.logs_dir, "crash.json"))
    down_ids = sorted(down_json.get("down_ids", [])) if down_json else []

    tx_size = next(c["size"] for c in clients.values() if c["size"])
    offered = sum(c["rate"] or 0 for c in clients.values())
    t0 = min(c["start"] for c in clients.values() if c["start"] is not None)

    # First commit anywhere, payload sizes.
    first_commit = array("d", [NO_TIME]) * digest_count
    for data in nodes.values():
        for digest, stamp in enumerate(data["committed"]):
            if stamp < first_commit[digest]:
                first_commit[digest] = stamp
    sizes = {}
    for data in nodes.values():
        for digest, size in data["sizes"].items():
            if first_commit[digest] != NO_TIME:
                sizes[digest] = size
    consensus_latencies = [
        first_commit[digest_ids[d]] - t for d, t in first_created.items()
        if d in digest_ids and first_commit[digest_ids[d]] != NO_TIME]
    del digest_ids

    # Sample list: (id, send time, payload digest). Client i pairs with node i's payloads.
    samples = []
    for node_id in sorted(nodes):
        client = clients.get(node_id)
        if client is None:
            continue
        for tx_id, digest in nodes[node_id]["samples"].items():
            if tx_id in client["samples"]:
                samples.append(("%d:%d" % (node_id, tx_id), client["samples"][tx_id], digest))

    payload_times = [(first_commit[d], size / float(tx_size)) for d, size in sizes.items()]
    committed_anywhere = [t for t in first_commit if t != NO_TIME]
    end_first = max(committed_anywhere) - t0 if committed_anywhere else 0.0

    # First-commit-anywhere per sample (old commits.csv meaning).
    first_rows = sorted(
        ((i, s, first_commit[d]) for i, s, d in samples if first_commit[d] != NO_TIME),
        key=lambda x: x[2],
    )
    with open(os.path.join(args.out_dir, "commits.csv"), "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["sample_id", "sent_s", "committed_s", "latency_ms"])
        for sample_id, sent, committed in first_rows:
            writer.writerow([
                sample_id,
                "%.3f" % (sent - t0),
                "%.3f" % (committed - t0),
                "%.1f" % ((committed - sent) * 1000),
            ])
    first_latencies_ms = [(c - s) * 1000 for _, s, c in first_rows]

    # Per-node pass.
    total_samples_anywhere = len(first_rows)
    series = {}  # bin -> [sum p50, sum p90, nodes, samples]
    node_stats = {}
    per_node_points = {}  # node -> sorted (commit_t_s list, latency list)
    pernode_path = os.path.join(args.out_dir, "commits-pernode.csv.gz")
    sample_lists = [(i, s - t0, d) for i, s, d in samples]
    with gzip.open(pernode_path, "wt", compresslevel=3, newline="") as gz:
        gz.write("sample,node,sent_s,committed_s,latency_ms\n")
        for node_id in sorted(nodes):
            commits = nodes[node_id]["committed"]
            rows = []
            for sample_id, sent_rel, digest in sample_lists:
                stamp = commits[digest] if digest < len(commits) else NO_TIME
                if stamp != NO_TIME:
                    rows.append((stamp - t0, sent_rel, sample_id))
            rows.sort()
            times = [r[0] for r in rows]
            lats = [(r[0] - r[1]) * 1000 for r in rows]
            for (committed_rel, sent_rel, sample_id), lat in zip(rows, lats):
                gz.write("%s,%d,%.3f,%.3f,%.1f\n"
                    % (sample_id, node_id, sent_rel, committed_rel, lat))
            per_node_points[node_id] = (array("d", times), array("d", lats))
            # Timeseries bins.
            index = 0
            while index < len(times):
                bin_id = int(times[index] // SERIES_STEP_S)
                stop = index
                while stop < len(times) and int(times[stop] // SERIES_STEP_S) == bin_id:
                    stop += 1
                chunk = sorted(lats[index:stop])
                cell = series.setdefault(bin_id, [0.0, 0.0, 0, 0])
                cell[0] += quantile(chunk, 50)
                cell[1] += quantile(chunk, 90)
                cell[2] += 1
                cell[3] += len(chunk)
                index = stop
            lags = sorted(
                (stamp - first_commit[d]) * 1000
                for d, stamp in enumerate(commits) if stamp != NO_TIME
            )
            node_stats[node_id] = {
                "committed_digests": nodes[node_id]["committed_count"],
                "committed_samples": len(rows),
                "median_lag_ms": quantile(lags, 50),
                "whole_run": describe(lats),
                "last_commit_t_s": (max(t for t in commits if t != NO_TIME) - t0) if lags else None,
                "timeouts": nodes[node_id]["timeouts"],
                "panics": nodes[node_id]["panics"],
            }

    last_sample_commit = max((t[-1] for t, _ in per_node_points.values() if t), default=0.0)
    end = max(end_first, last_sample_commit)

    with open(os.path.join(args.out_dir, "timeseries.csv"), "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["t_s", "tps", "p50_ms", "p90_ms", "nodes_committing", "samples"])
        throughput = {}
        for committed, count in payload_times:
            bin_id = int((committed - t0) // SERIES_STEP_S)
            throughput[bin_id] = throughput.get(bin_id, 0.0) + count
        bin_id = 0
        while bin_id * SERIES_STEP_S <= end:
            cell = series.get(bin_id)
            tps = throughput.get(bin_id, 0.0) / SERIES_STEP_S
            if cell:
                writer.writerow([
                    bin_id * SERIES_STEP_S,
                    round(tps),
                    rounded(cell[0] / cell[2]),
                    rounded(cell[1] / cell[2]),
                    cell[2],
                    cell[3],
                ])
            else:
                writer.writerow([bin_id * SERIES_STEP_S, round(tps), "", "", 0, 0])
            bin_id += 1

    # Plateau: windows (t - 60, t] every 15 s.
    sorted_payload = sorted(payload_times)
    payload_t = [p[0] - t0 for p in sorted_payload]
    payload_prefix = [0.0]
    for _, count in sorted_payload:
        payload_prefix.append(payload_prefix[-1] + count)

    def window_tps(low, high):
        a = bisect.bisect_right(payload_t, low)
        b = bisect.bisect_right(payload_t, high)
        return (payload_prefix[b] - payload_prefix[a]) / (high - low)

    def window_stats(low, high):
        """Per-node p50/p90 over samples committed in (low, high], averaged over nodes."""
        p50s, p90s = [], []
        for times, lats in per_node_points.values():
            a, b = bisect.bisect_right(times, low), bisect.bisect_right(times, high)
            if b > a:
                chunk = sorted(lats[a:b])
                p50s.append(quantile(chunk, 50))
                p90s.append(quantile(chunk, 90))
        if not p50s:
            return None, None
        return sum(p50s) / len(p50s), sum(p90s) / len(p90s)

    offered_value = offered if offered > 0 else None
    points = []
    t = PLATEAU_STEP_S
    while t <= end:
        if t >= PLATEAU_WARMUP_S:
            p50, p90 = window_stats(t - PLATEAU_WINDOW_S, t)
            if p50 is not None:
                points.append({
                    "t_s": t,
                    "tps": window_tps(t - PLATEAU_WINDOW_S, t),
                    "p50_ms": p50,
                    "p90_ms": p90,
                })
        t += PLATEAU_STEP_S
    whole_run = average_over_nodes([s["whole_run"] for s in node_stats.values()])
    plateau = {
        "offered_tps": offered_value,
        "burst_cap": BURST_CAP,
        "warmup_s": PLATEAU_WARMUP_S,
        "window_s": PLATEAU_WINDOW_S,
        "step_s": PLATEAU_STEP_S,
        "tps": None,
        "e2e_p50_ms": None,
        "e2e_p90_ms": None,
        "kept": [],
        "steady": None,
        "whole_run": whole_run,
        "latency_semantics": "per-node, mean over nodes",
        "windows": points,
    }
    pool_points = points if offered_value is None else [
        x for x in points if x["tps"] <= BURST_CAP * offered_value]
    if pool_points:
        top = max(x["tps"] for x in pool_points)
        kept = [x for x in pool_points if x["tps"] >= KEEP_FRACTION * top]
        plateau["tps"] = sum(x["tps"] for x in kept) / len(kept)
        plateau["e2e_p50_ms"] = min(x["p50_ms"] for x in kept)
        plateau["e2e_p90_ms"] = min(x["p90_ms"] for x in kept)
        plateau["kept"] = kept
        low = min(x["t_s"] for x in kept) - PLATEAU_WINDOW_S
        high = max(x["t_s"] for x in kept)
        per_node = []
        for times, lats in per_node_points.values():
            a, b = bisect.bisect_right(times, low), bisect.bisect_right(times, high)
            per_node.append(describe(lats[a:b]))
        plateau["steady"] = dict(average_over_nodes(per_node) or {}, span_t_s=[low, high])
    with open(os.path.join(args.out_dir, "plateau.json"), "w") as handle:
        json.dump(plateau, handle, indent=2)

    # nodes.json
    never = sorted(n for n, s in node_stats.items() if s["committed_digests"] == 0)
    lagging = []
    for node_id, stats in sorted(node_stats.items()):
        stats["fraction_of_committed_samples"] = (
            stats["committed_samples"] / float(total_samples_anywhere)
            if total_samples_anywhere else None)
        if stats["committed_digests"] == 0:
            continue
        if (stats["fraction_of_committed_samples"] is not None
                and stats["fraction_of_committed_samples"] < LAGGING_FRACTION) or (
                stats["median_lag_ms"] is not None
                and stats["median_lag_ms"] > LAGGING_MEDIAN_LAG_MS):
            lagging.append(node_id)
    node_ids = sorted(node_stats)
    echo = nodes[node_ids[0]]["config"] if node_ids else []
    with open(os.path.join(args.out_dir, "nodes.json"), "w") as handle:
        json.dump({
            "lagging_definition": (
                "committed samples < %.0f%% of the distinct samples committed anywhere, "
                "OR median lag behind first commit anywhere > %.0f ms (nodes that committed "
                "nothing are listed in never_committed only)"
                % (LAGGING_FRACTION * 100, LAGGING_MEDIAN_LAG_MS)),
            "t0_posix": t0,
            "distinct_samples_committed_anywhere": total_samples_anywhere,
            "never_committed": never, "lagging": lagging, "down_ids": down_ids,
            "nodes": {str(n): node_stats[n] for n in node_ids},
        }, handle, indent=2)

    # Echo crash.json / down.json.
    if down_json is not None:
        with open(os.path.join(args.out_dir, "down.json"), "w") as handle:
            json.dump(down_json, handle, indent=2)
    if crash_json is not None:
        crash = dict(crash_json)
        kill = kill_posix_of(crash)
        if kill is not None:
            crash["kill_t_s"] = kill - t0
        with open(os.path.join(args.out_dir, "crash.json"), "w") as handle:
            json.dump(crash, handle, indent=2)

    wall = time.time() - wall_start
    summary = {
        "offered_tps": offered_value, "plateau_tps": plateau["tps"],
        "p50_ms_per_node_avg": plateau["e2e_p50_ms"], "p90_ms_per_node_avg": plateau["e2e_p90_ms"],
        "whole_run": whole_run, "first_commit_whole_run": describe(first_latencies_ms),
        "never_committed": never, "lagging": lagging, "down_ids": down_ids,
        "nodes_with_logs": len(nodes), "clients": len(clients), "tx_size": tx_size,
        "distinct_digests": len(committed_anywhere),
        "consensus_latency_ms_mean_first_commit": (
            1000 * sum(consensus_latencies) / len(consensus_latencies)
            if consensus_latencies else None),
        "max_timeouts": max((s["timeouts"] for s in node_stats.values()), default=0),
        "panics": sum(s["panics"] for s in node_stats.values()),
        "client_rate_misses": sum(c["misses"] for c in clients.values()),
        "client_errors": sum(c["errors"] for c in clients.values()),
        "node_config": echo, "wall_s": wall,
    }
    with open(os.path.join(args.out_dir, "summary.json"), "w") as handle:
        json.dump(summary, handle, indent=2)
    print("offered tps        : %s" % offered_value)
    print("plateau tps        : %s" % plateau["tps"])
    print("p50 / p90 (ms)     : %s / %s (per-node averaged, plateau)"
        % (plateau["e2e_p50_ms"], plateau["e2e_p90_ms"]))
    print("whole-run per-node : %s" % (whole_run,))
    print("whole-run first    : %s" % (describe(first_latencies_ms),))
    print("never committed    : %s" % never)
    print("lagging            : %s" % lagging)
    print("down               : %s" % down_ids)
    print("wall time          : %.1f s" % wall)


if __name__ == "__main__":
    main()
