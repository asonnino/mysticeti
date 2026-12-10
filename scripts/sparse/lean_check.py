#!/usr/bin/env python3
# Copyright (c) Mysten Labs, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Cross-check recorded runs against the Lean commit rule: run `kpartial-check` of
github.com/gdanezis/lean-dag on every run directory under the given paths (a directory holding
config.json and events.ndjson of a K-partial design), and fail if any decision or output differs.

    python3 lean_check.py PATH... [--lean-dag DIR]

DIR (default ../lean-dag beside this repository) must have the checker built:
`lake build kpartial-check` on branch kpartial-sparse-exec. `specs/lean-check.json` records
small traces (n = 4 and 7) that it checks in minutes.
"""

import argparse
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def runs(paths):
    for path in paths:
        for events in sorted(Path(path).rglob("events.ndjson")):
            run = events.parent
            config = json.loads((run / "config.json").read_text())
            design = config.get("replica_parameters", {}).get("dag", {}).get("design")
            if isinstance(design, dict) and "kpartial" in design:
                yield run


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("paths", nargs="+")
    parser.add_argument("--lean-dag", type=Path, default=ROOT.parent / "lean-dag")
    args = parser.parse_args()
    checker = args.lean_dag / ".lake/build/bin/kpartial-check"
    if not checker.exists():
        sys.exit(f"{checker} not built: run `lake build kpartial-check` in {args.lean_dag}")
    failed = 0
    found = list(runs(args.paths))
    for run in found:
        result = subprocess.run([str(checker), str(run)], capture_output=True, text=True)
        print(result.stdout.strip())
        if result.returncode != 0:
            failed += 1
    print(f"{len(found) - failed} of {len(found)} runs agree with the Lean rule")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
