#!/usr/bin/env python3
# Copyright (c) Mysten Labs, Inc.
# SPDX-License-Identifier: Apache-2.0

"""The scenarios the sweeps run, and the base configuration of a run: the backlog streamed, the
adaptive pull with a 100 ms timer, resubscription, the reactive building rule, one leader per
round, 100 transactions of 512 B per second per replica, and uplinks and downlinks of 1 Gb/s with
4 MB buffers. The specs change this base."""

PROTOCOLS = {"mysticeti": 3, "blue-bottle-partially-synchronous": 5}  # n = k f + 1
LINK = {"rate_mbps": 1000, "buffer_bytes": 4_000_000}

# crates/simulator/examples/geography.yaml: the AWS testbed's six regions.
AWS = {"geographic": {
    "regions": ["us-east-1", "us-east-2", "eu-central-1", "eu-west-2", "eu-west-3", "ap-northeast-1"],
    "rtt_ms": {
        "us-east-1": {"us-east-1": 0.2, "us-east-2": 11.4, "eu-central-1": 90.6, "eu-west-2": 75.3,
                      "eu-west-3": 82.2, "ap-northeast-1": 146.4},
        "us-east-2": {"us-east-2": 0.6, "eu-central-1": 95.6, "eu-west-2": 86.1, "eu-west-3": 90.7,
                      "ap-northeast-1": 134.8},
        "eu-central-1": {"eu-central-1": 0.4, "eu-west-2": 12.0, "eu-west-3": 8.2, "ap-northeast-1": 238.3},
        "eu-west-2": {"eu-west-2": 0.2, "eu-west-3": 7.4, "ap-northeast-1": 212.2},
        "eu-west-3": {"eu-west-3": 0.1, "ap-northeast-1": 219.2},
        "ap-northeast-1": {"ap-northeast-1": 0.3},
    },
    "extra_ms": {"start": 0, "end": 1},
}}


def base(protocol: str, n: int, duration: int) -> dict:
    return {
        "committee_size": n,
        "duration_secs": duration,
        "replica_parameters": {
            "consensus": {"protocol": protocol, "leader_count": 1},
            "dag": {"build": "reactive",
                    "sync": {"stream_backlog": True, "resubscribe_ms": 1000,
                             "pull": {"timer_ms": 100, "adaptive": {}}}},
        },
        "load_generator": {"load": 100, "transaction_size": 512, "initial_delay": "0s"},
        "uplink": LINK,
        "downlink": LINK,
    }


def loss(p: float, **more) -> dict:
    return {"packet_loss": p, **more}


def spread(n: int, f: int) -> list:
    """f nodes spaced evenly over the n, so that round robin meets no two crashed leaders in a row.
    Consecutive crashed leaders (probability negligible) are a test of safety and liveness, not of
    performance (`a_dag_with_f_consecutive_crashed_keeps_building`)."""
    return [1 + (i * n) // f for i in range(f)]


def scenarios(n: int, f: int) -> dict:
    """Scenario name -> settings, for a committee of n tolerating f."""
    return {
        "reliable": {},
        "loss 0.1%": {"loss": loss(0.001)},
        "loss 1%": {"loss": loss(0.01)},
        "loss 5%": {"loss": loss(0.05)},
        "jitter": {"loss": loss(0.001), "jitter": {"mean_ms": 20, "cap_ms": 200}},
        "aws": {"loss": loss(0.001), "latency": AWS},
        "f crashed": {"loss": loss(0.001),
                      "crashes": [{"node": node, "at_secs": 1.0} for node in spread(n, f)]},
        "outage 10 s": {"loss": loss(0.001),
                        "crashes": [{"node": 1, "at_secs": 10.0, "restart_after_secs": 10.0}]},
        "step 2%": {"loss": loss(0.001, steps=[{"at_secs": 10.0, "packet_loss": 0.02},
                                                {"at_secs": 20.0, "packet_loss": 0.001}])},
        "ramp 2%": {"loss": loss(0.001, steps=[{"at_secs": 15.0, "packet_loss": 0.02, "ramp": True},
                                                {"at_secs": 25.0, "packet_loss": 0.001, "ramp": True}])},
        "bursts": {"loss": loss(0.001, bursts={"good_secs": 5.0, "bad_secs": 0.5, "bad_loss": 0.2})},
        "lossy receiver": {"loss": loss(0.001, nodes=[{"node": 1, "receiver": 0.1}])},
        "lossy sender": {"loss": loss(0.001, nodes=[{"node": 1, "sender": 0.1}])},
        "delay step": {"loss": loss(0.001, delay_steps=[{"at_secs": 10.0, "mean_ms": 50.0},
                                                         {"at_secs": 20.0, "mean_ms": 0.0}])},
    }


def rejoin(n: int, f: int) -> dict:
    return {
        f"loss {p * 100:g}%,down {d} s": {
            "duration_secs": d + 30,
            "loss": loss(p),
            "crashes": [{"node": 7, "at_secs": 5.0, "restart_after_secs": float(d)}],
        }
        for p in (0.001, 0.01) for d in (10, 60)
    }
