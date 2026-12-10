#!/usr/bin/env python3
# Copyright (c) Mysten Labs, Inc.
# SPDX-License-Identifier: Apache-2.0

"""The specs `tcp-baseline-compare` and `tcp-baseline-rejoin`: the baseline of the assessment over
TCP-like links, without resubscription, which over TCP re-streams blocks still in the send
buffer."""

import copy

import make_assess


def tcp(name: str) -> dict:
    spec = copy.deepcopy(make_assess.SPECS[f"assess-{name}"]())
    cases = []
    for case in spec["cases"]:
        if case["name"].endswith(",baseline"):
            config = case["set"]
            config["tcp"] = {}
            config["replica_parameters"]["dag"]["sync"].pop("resubscribe_ms")
            cases.append({"name": case["name"] + " tcp", "set": config})
    spec["cases"] = cases
    return spec


SPECS = {"tcp-baseline-compare": lambda: tcp("compare"), "tcp-baseline-rejoin": lambda: tcp("rejoin")}
