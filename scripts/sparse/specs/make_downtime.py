#!/usr/bin/env python3
# Copyright (c) Mysten Labs, Inc.
# SPDX-License-Identifier: Apache-2.0

"""The downtime specs: the rejoin at 0.1% loss of the assessment and the ladder with node 7 down
longer. `downtime`: 30 and 120 s for the baseline, `+reactive build`, `+kpartial` and the best
configuration, 2 seeds. `downtime-long`: 120 and 240 s without the baseline, 6 seeds."""

import copy

import make_assess
import make_ladder

SCENARIO = "mysticeti,n=50,loss 0.1%"


def rejoin_cases() -> dict:
    """The 60 s rejoin at 0.1% loss, by variant or rung."""
    cases = make_assess.SPECS["assess-rejoin"]()["cases"] + make_ladder.SPECS["ladder-rejoin"]()["cases"]
    prefix = f"{SCENARIO},down 60 s,"
    return {c["name"][len(prefix):]: c["set"] for c in cases if c["name"].startswith(prefix)}


def down(variants: list, downs: list, seeds: list) -> dict:
    source = rejoin_cases()
    cases = []
    for variant in variants:
        for seconds in downs:
            config = copy.deepcopy(source[variant])
            config["crashes"][0]["restart_after_secs"] = float(seconds)
            config["duration_secs"] = seconds + 30
            cases.append({"name": f"{SCENARIO},down {seconds} s,{variant}", "set": config})
    return {"base": {}, "cases": cases, "seeds": seeds}


SPECS = {
    "downtime": lambda: down(["baseline", "+reactive build", "+kpartial", "best"], [30, 120], [1, 2]),
    "downtime-long": lambda: down(["+reactive build", "+kpartial", "best"], [120, 240],
                                  [1, 2, 3, 4, 5, 6]),
}
