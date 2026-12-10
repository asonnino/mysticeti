#!/usr/bin/env python3
# Copyright (c) Mysten Labs, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Specs over the assessment and ladder cases of Mysticeti at n = 50. `depth-probe`: the depth of
the blocks a node lacks, 20 s, 1 seed. `coding-span`: the best configuration with `coding.span`
2, 3 and 4, 20 s, 3 seeds. `jitter`: seven rungs under a jitter of mean 10 to 100 ms, without
loss and at 0.1% loss, 3 seeds."""

import copy

import make_assess
import make_ladder


def mysticeti_cases() -> dict:
    """Scenario -> variant or rung -> config, for Mysticeti at n = 50."""
    out = {}
    for c in make_ladder.SPECS["ladder-compare"]()["cases"] + make_assess.SPECS["assess-compare"]()["cases"]:
        protocol, n, scenario, variant = c["name"].split(",")
        if protocol == "mysticeti" and n == "n=50":
            out.setdefault(scenario, {})[variant] = c["set"]
    return out


def spec(cases: list, seeds: list) -> dict:
    return {"base": {}, "cases": cases, "seeds": seeds}


def short(config: dict) -> dict:
    config = copy.deepcopy(config)
    config["duration_secs"] = 20
    return config


DEPTH_SCENARIOS = ["loss 0.1%", "loss 1%", "loss 5%", "jitter", "bursts"]


def depth_probe() -> dict:
    source = mysticeti_cases()
    cases = [{"name": f"mysticeti,n=50,{s},{v}", "set": short(source[s][v])}
             for s in DEPTH_SCENARIOS for v in ("+coding control", "+kpartial")]
    cases += [{"name": f"mysticeti,n=50,{s},best", "set": short(source[s]["best"])}
              for s in DEPTH_SCENARIOS]
    return spec(cases, [1])


def coding_span() -> dict:
    source = mysticeti_cases()
    cases = []
    for scenario in DEPTH_SCENARIOS[1:]:
        for span in (2, 3, 4):
            config = short(source[scenario]["best"])
            config["replica_parameters"]["dag"]["sync"]["coding"]["span"] = span
            cases.append({"name": f"mysticeti,n=50,{scenario},best,span {span}", "set": config})
    return spec(cases, [1, 2, 3])


RUNGS = ["baseline", "+our pull", "+coding", "+coding control", "+reactive build", "+kpartial", "best"]


def jitter() -> dict:
    """The jitter scenario's configs with the jitter's mean (cap ten times the mean) and the loss
    replaced."""
    source = mysticeti_cases()["jitter"]
    cases = []
    for loss, means in ((0, [10, 20, 50, 100]), (0.001, [10, 50, 100])):
        for mean in means:
            for rung in RUNGS:
                config = copy.deepcopy(source[rung])
                config["jitter"] = {"mean_ms": mean, "cap_ms": 10 * mean}
                if loss:
                    config["loss"] = {"packet_loss": loss}
                else:
                    config.pop("loss", None)
                scenario = "loss 0.1%" if loss else "reliable"
                cases.append({"name": f"mysticeti,n=50,{scenario},jitter {mean} ms,{rung}",
                              "set": config})
    return spec(cases, [1, 2, 3])


SPECS = {"depth-probe": depth_probe, "coding-span": coding_span, "jitter": jitter}
