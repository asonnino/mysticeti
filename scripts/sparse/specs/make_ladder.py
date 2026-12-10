#!/usr/bin/env python3
# Copyright (c) Mysten Labs, Inc.
# SPDX-License-Identifier: Apache-2.0

"""The specs `ladder-compare` and `ladder-rejoin`: the assessment cases with the options added
to the baseline one at a time, in dependency order, each rung keeping those below it. The
bottom rung is the baseline and the top rung the best configuration of the assessment, so only
the rungs between are written."""

import copy

import make_assess
from make_assess import CODING, SUI_SYNC, best


def dag(c: dict) -> dict:
    return c["replica_parameters"]["dag"]


# Rung name -> the change to the rung below.
RUNGS = {
    "+our pull": lambda c: dag(c)["sync"].update(pull={"timer_ms": 100}),
    "+pull control": lambda c: dag(c)["sync"]["pull"].update(adaptive={}),
    "+bitmap": lambda c: dag(c)["sync"]["pull"].update(bitmap=True),
    "+coding": lambda c: dag(c)["sync"].update(
        coding={k: v for k, v in CODING.items() if k != "adaptive"}),
    "+coding control": lambda c: dag(c)["sync"]["coding"].update(adaptive={}),
    "+reactive build": lambda c: dag(c).update(build="reactive"),
    "+kpartial": None,  # set below: dense K-partial at the depth of the best configuration
}


def ladder(name: str) -> dict:
    spec = copy.deepcopy(make_assess.SPECS[f"assess-{name}"]())
    cases = []
    baseline_of = {c["name"].rsplit(",", 1)[0]: c["set"] for c in spec["cases"]
                   if c["name"].endswith(",baseline")}
    for case in spec["cases"]:
        scenario, variant = case["name"].rsplit(",", 1)
        if variant != "best":
            continue
        top = case["set"]
        depth = dag(top)["design"]["kpartial"]["depth"]
        config = copy.deepcopy(top)
        d = dag(config)
        d["design"] = "stock"
        d.pop("build", None)
        d["sync"] = copy.deepcopy(SUI_SYNC)
        assert config == baseline_of[scenario], scenario
        for rung, change in RUNGS.items():
            if change is None:
                d["design"] = {"kpartial": {"depth": depth, "sparse": False}}
            else:
                change(config)
            cases.append({"name": f"{scenario},{rung}", "set": copy.deepcopy(config)})
        # One more step adds sparse blocks; it must give the best configuration.
        d["design"]["kpartial"]["sparse"] = True
        assert config == best(top) == top, scenario
    spec["cases"] = cases
    return spec


SPECS = {"ladder-compare": lambda: ladder("compare"), "ladder-rejoin": lambda: ladder("rejoin")}
