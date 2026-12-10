#!/usr/bin/env python3
# Copyright (c) Mysten Labs, Inc.
# SPDX-License-Identifier: Apache-2.0

"""The generated sweep specs, by name; `sweep.py NAME` runs one. Without arguments, list the
names; with a name, print that spec as JSON."""

import copy
import json
import sys

import make_assess
import make_coding_jitter
import make_downtime
import make_ladder
import make_tcp

MODULES = [make_assess, make_ladder, make_downtime, make_coding_jitter, make_tcp]
SPECS = {name: make for module in MODULES for name, make in module.SPECS.items()}


def spec(name: str) -> dict:
    return copy.deepcopy(SPECS[name]())


if __name__ == "__main__":
    if len(sys.argv) == 1:
        print("\n".join(SPECS))
    else:
        print(json.dumps(spec(sys.argv[1]), indent=1))
