#!/usr/bin/env python3
# Copyright (c) Mysten Labs, Inc.
# SPDX-License-Identifier: Apache-2.0

"""The assessment specs, `assess-compare` (the scenarios, 30 s, 3 seeds) and `assess-rejoin` (a
node down 10 or 60 s, 2 seeds), at n = 50 under both rules: the baseline (stock DAG, stock
building rule, a synchroniser after Sui's), the best configuration (sparse K-partial with every
synchroniser option), and the best with one option removed."""

import copy

import scenarios

CODING = {"loss": 0.01, "virtual_payload": True, "adaptive": {}}


def best(config: dict) -> dict:
    config = copy.deepcopy(config)
    config["replica_parameters"]["dag"]["sync"]["coding"] = copy.deepcopy(CODING)
    return config


# The synchroniser of the baseline, after Sui's consensus-core: the subscription to each peer's
# own blocks from the last held, renewed when it falls silent, and missing blocks asked for at
# once, again every 2 s without backoff (FETCH_REQUEST_TIMEOUT), from the holders and then from
# every peer in turn. Sui's commit syncer is left out.
SUI_SYNC = {
    "stream_backlog": True,
    "resubscribe_ms": 1000,
    "pull": {"timer_ms": 0, "retry_ms": 2000, "backoff_after": 1000, "retry_cap_ms": 2000},
}


def baseline(c: dict) -> None:
    dag = c["replica_parameters"]["dag"]
    dag["design"] = "stock"
    dag.pop("build", None)
    dag["sync"] = copy.deepcopy(SUI_SYNC)


def sync(c: dict) -> dict:
    return c["replica_parameters"]["dag"]["sync"]


# Variant name -> the change to the best configuration.
VARIANTS = {
    "baseline": baseline,
    "best": lambda c: None,
    "-sparse": lambda c: c["replica_parameters"]["dag"]["design"]["kpartial"].update(sparse=False),
    "-kpartial": lambda c: c["replica_parameters"]["dag"].update(design="stock"),
    "-bitmap": lambda c: sync(c)["pull"].update(bitmap=False),
    "-coding": lambda c: sync(c).pop("coding"),
    "-coding control": lambda c: sync(c)["coding"].pop("adaptive"),
    "-pull control": lambda c: sync(c)["pull"].pop("adaptive"),
    "-reactive build": lambda c: c["replica_parameters"]["dag"].pop("build"),
    "-resubscribe": lambda c: sync(c).pop("resubscribe_ms"),
    "-backlog stream": lambda c: sync(c).update(stream_backlog=False),
}


def sparse(config: dict, k: int) -> dict:
    """`config` under sparse K-partial at depth `k`, with window bitmaps."""
    config = copy.deepcopy(config)
    dag = config["replica_parameters"]["dag"]
    dag["design"] = {"kpartial": {"depth": k, "sparse": True}}
    dag["sync"]["pull"]["bitmap"] = True
    return config


def assess(name: str) -> dict:
    """K = 6, and K = 10 where nodes crash in a scenario."""
    n = 50
    cases = []
    for protocol, kf in scenarios.PROTOCOLS.items():
        short = "mysticeti" if protocol == "mysticeti" else "blue-bottle"
        if name == "compare":
            settings = scenarios.scenarios(n, (n - 1) // kf)
            duration, depth = 30, lambda s: 10 if "crashes" in s else 6
        else:
            settings = scenarios.rejoin(n, (n - 1) // kf)
            duration, depth = 0, lambda s: 6
        for scenario, setting in settings.items():
            config = scenarios.base(protocol, n, duration)
            config.update(setting)
            config = sparse(config, depth(setting))
            for variant, change in VARIANTS.items():
                variant_config = best(config)
                change(variant_config)
                cases.append({"name": f"{short},n={n},{scenario},{variant}", "set": variant_config})
    seeds = [1, 2, 3] if name == "compare" else [1, 2]
    return {"base": {}, "cases": cases, "seeds": seeds}


SPECS = {"assess-compare": lambda: assess("compare"), "assess-rejoin": lambda: assess("rejoin")}
