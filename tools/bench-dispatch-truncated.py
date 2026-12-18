#!/usr/bin/env python3
"""Median wall time for the large dispatch-dryrun truncation race test."""

from __future__ import annotations

import os
import subprocess
import sys
import time

cmd = [
    "go",
    "test",
    "-race",
    "-run",
    "^TestDispatchDryRunTruncatedResponse$",
    "-count=1",
    "./cmd/chef-bridge",
]
env = os.environ.copy()
env["CGO_ENABLED"] = "1"
samples = []
for _ in range(3):
    start = time.monotonic()
    proc = subprocess.run(
        cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, env=env, check=False
    )
    elapsed = time.monotonic() - start
    if proc.returncode != 0:
        sys.stderr.write(proc.stderr.decode("utf-8", errors="replace"))
        raise SystemExit(proc.returncode)
    samples.append(elapsed)
print(f"{sorted(samples)[len(samples) // 2]:.3f}")
