#!/usr/bin/env python3
"""Generate or validate the deterministic CI-03 shadow parity fixture corpus."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
FIXTURE_DIR = ROOT / "docs" / "ci03" / "shadow-fixture"

COHORT_PATH = FIXTURE_DIR.parent / "shadow-cohort.json"


def load_cohort() -> tuple[dict[str, Any], tuple[tuple[str, str, int], ...]]:
    cohort = json.loads(COHORT_PATH.read_text())
    if cohort.get("schema_version") != "ci03-shadow-cohort/v2":
        raise ValueError("shadow cohort schema_version must be ci03-shadow-cohort/v2")
    if not isinstance(cohort.get("repo"), str) or not isinstance(
        cohort.get("workflow"), str
    ):
        raise ValueError("shadow cohort must define repo and workflow")
    for name in ("required_event_types", "required_injections"):
        if not isinstance(cohort.get(name), list) or not all(
            isinstance(item, str) and item for item in cohort[name]
        ):
            raise ValueError(f"shadow cohort {name} must be a string list")
    gates = []
    seen = set()
    for item in cohort.get("required_gates", []):
        key = (item.get("job"), item.get("gate"))
        if not all(key) or key in seen:
            raise ValueError(
                "shadow cohort required_gates must contain unique job/gate pairs"
            )
        scale = item.get("fixture_duration_scale")
        if not isinstance(scale, int) or scale <= 0:
            raise ValueError(
                "shadow cohort fixture_duration_scale must be a positive integer"
            )
        seen.add(key)
        gates.append((key[0], key[1], scale))
    if not gates:
        raise ValueError("shadow cohort must define required gates")
    return cohort, tuple(gates)


COHORT, GATES = load_cohort()
WORKFLOW = str(COHORT["workflow"])
REPO = str(COHORT["repo"])

# event_id, event_type, injection, incumbent outcome, base duration ms, cache
EVENTS = [
    ("pr-success-1", "pull_request", "none", "success", 410_000, "hit"),
    ("pr-error-1", "pull_request", "error", "failure", 290_000, "hit"),
    ("pr-timeout-1", "pull_request", "timeout", "timed_out", 600_000, "hit"),
    ("pr-cachemiss-1", "pull_request", "cachemiss", "success", 520_000, "miss"),
    ("pr-tamper-1", "pull_request", "tamper", "failure", 315_000, "hit"),
    ("main-success-1", "push", "none", "success", 430_000, "hit"),
    ("mg-error-1", "merge_group", "error", "failure", 350_000, "hit"),
    ("pr-cancel-1", "pull_request", "cancel", "cancelled", 90_000, "hit"),
    ("pr-supersede-1", "pull_request", "supersede", "cancelled", 75_000, "hit"),
    ("mg-timeout-1", "merge_group", "timeout", "timed_out", 600_000, "hit"),
]


def outcome_class(outcome: str, injection: str) -> str:
    if outcome == "success":
        return "passed"
    if outcome == "timed_out":
        return "infra_error"
    if outcome == "cancelled":
        return "superseded" if injection == "supersede" else "cancelled"
    if injection == "tamper":
        return "missing_evidence"
    return "failed"


def artifact_hashes(event_id: str, gate: str) -> dict[str, str]:
    return {
        name: "sha256:"
        + hashlib.sha256(f"{event_id}:{gate}:{name}".encode()).hexdigest()
        for name in ("backend-build", "web-build")
    }


def record(
    index: int,
    event: tuple[str, str, str, str, int, str],
    gate_spec: tuple[str, str, int],
    *,
    side: str,
) -> dict[str, object]:
    event_id, event_type, injection, outcome, duration_ms, cache_state = event
    job, gate, duration_scale = gate_spec
    duration_ms = duration_ms * duration_scale // 100
    if side == "orchestrator":
        duration_ms = duration_ms * 105 // 100
    cost_micros = ((duration_ms + 999) // 1000) * 1000000
    head_sha = hashlib.sha256(f"{event_id}:head".encode()).hexdigest()[:40]
    if event_type == "pull_request":
        ref = f"refs/pull/{index}/merge"
    elif event_type == "push":
        ref = "refs/heads/main"
    else:
        ref = f"refs/heads/gh-readonly-queue/main/pr-{index}-{head_sha}"
    result = {
        "event_id": event_id,
        "repo": REPO,
        "ref": ref,
        "head_sha": head_sha,
        "workflow": WORKFLOW,
        "job": job,
        "gate": gate,
        "event_type": event_type,
        "injection": injection,
        "outcome": outcome,
        "duration_ms": duration_ms,
        "cost_micros": cost_micros,
        "cost_model": "runner_budget_seconds_microunits_v1",
        "cache_state": cache_state,
        "stability": "stable",
        "artifact_hashes": artifact_hashes(event_id, gate),
        "log_complete": True,
    }
    if side == "orchestrator":
        result["outcome_class"] = outcome_class(outcome, injection)
    return result


def jsonl(records: list[dict[str, object]]) -> bytes:
    return "".join(
        json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n"
        for record in records
    ).encode()


def positive_records(side: str) -> list[dict[str, Any]]:
    return [
        record(index, event, gate_spec, side=side)
        for index, event in enumerate(EVENTS, start=1)
        for gate_spec in GATES
    ]


def negative_records() -> list[dict[str, Any]]:
    negative = [dict(item) for item in positive_records("orchestrator")]

    def row(event_id: str, gate: str) -> dict[str, Any]:
        return next(
            item
            for item in negative
            if item["event_id"] == event_id and item["gate"] == gate
        )

    false_green = row("pr-error-1", "test-build")
    false_green["outcome"] = "success"
    false_green["outcome_class"] = "passed"
    tampered_row = row("pr-tamper-1", "migration-postgres-18")
    tampered = dict(tampered_row["artifact_hashes"])
    tampered["web-build"] = f"sha256:{'0' * 64}"
    tampered_row["artifact_hashes"] = tampered
    cachemiss = row("pr-cachemiss-1", "test-build")
    cachemiss["duration_ms"] = int(cachemiss["duration_ms"]) * 2
    cachemiss["cost_micros"] = int(cachemiss["cost_micros"]) * 2
    row("mg-timeout-1", "migration-postgres-18")["log_complete"] = False
    row("pr-cancel-1", "migration-postgres-18")["stability"] = "flaky"
    row("main-success-1", "test-build")["stability"] = "unknown"
    return negative


def generated() -> dict[str, bytes]:
    return {
        "incumbent.jsonl": jsonl(positive_records("incumbent")),
        "orchestrator.jsonl": jsonl(positive_records("orchestrator")),
        "orchestrator-negative.jsonl": jsonl(negative_records()),
    }


def validate(files: dict[str, bytes]) -> list[str]:
    problems = []
    incumbent = [
        json.loads(line) for line in files["incumbent.jsonl"].decode().splitlines()
    ]
    orchestrator = [
        json.loads(line) for line in files["orchestrator.jsonl"].decode().splitlines()
    ]
    expected_count = len(EVENTS) * len(GATES)
    if expected_count < 20:
        problems.append("fixture source must define at least 20 gate comparisons")
    if len(incumbent) != expected_count or len(orchestrator) != expected_count:
        problems.append(
            "positive fixture corpus must contain every generated gate comparison per side"
        )

    def key(row: dict[str, object]) -> tuple[object, ...]:
        return (
            row["event_id"],
            row["repo"],
            row["ref"],
            row["head_sha"],
            row["workflow"],
            row["job"],
            row["gate"],
            row["event_type"],
            row["injection"],
        )

    if sorted(map(key, incumbent)) != sorted(map(key, orchestrator)):
        problems.append(
            "incumbent and orchestrator positive fixtures do not cover identical inputs"
        )
    event_types = {row["event_type"] for row in incumbent}
    injections = {row["injection"] for row in incumbent}
    outcomes = {row["outcome"] for row in incumbent}
    classes = {row.get("outcome_class") for row in orchestrator}
    gates = {(row["job"], row["gate"]) for row in incumbent}
    for required in COHORT["required_event_types"]:
        if required not in event_types:
            problems.append(f"missing event type {required}")
    for required in COHORT["required_injections"]:
        if required not in injections:
            problems.append(f"missing injection {required}")
    for required in ("success", "failure", "timed_out", "cancelled"):
        if required not in outcomes:
            problems.append(f"missing outcome {required}")
    for required in (
        "passed",
        "failed",
        "missing_evidence",
        "infra_error",
        "cancelled",
        "superseded",
    ):
        if required not in classes:
            problems.append(f"missing orchestrator outcome class {required}")
    if any(
        row.get("outcome_class") != outcome_class(row["outcome"], row["injection"])
        for row in orchestrator
    ):
        problems.append("orchestrator outcome_class mapping is inconsistent")
    if any(
        int(row["cost_micros"]) != ((int(row["duration_ms"]) + 999) // 1000) * 1000000
        for row in incumbent + orchestrator
    ):
        problems.append(
            "cost_micros must be exact runner budget seconds in micro-units"
        )
    if any(
        row.get("cost_model") != "runner_budget_seconds_microunits_v1"
        for row in incumbent + orchestrator
    ):
        problems.append("cost_model must be runner_budget_seconds_microunits_v1")
    expected_gates = {(job, gate) for job, gate, _ in GATES}
    if gates != expected_gates:
        problems.append(
            f"fixture gates {sorted(gates)} do not match {sorted(expected_gates)}"
        )
    return problems


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--write", action="store_true", help="rewrite the deterministic fixture files"
    )
    args = parser.parse_args()
    files = generated()
    comparison_count = len(EVENTS) * len(GATES)
    if args.write:
        FIXTURE_DIR.mkdir(parents=True, exist_ok=True)
        for name, content in files.items():
            (FIXTURE_DIR / name).write_bytes(content)
        print(f"ci03 shadow fixtures written: comparisons={comparison_count}")
        return 0

    problems = validate(files)
    for name, expected in files.items():
        path = FIXTURE_DIR / name
        if not path.exists():
            problems.append(f"missing fixture {path.relative_to(ROOT)}")
        elif path.read_bytes() != expected:
            problems.append(
                f"fixture {path.relative_to(ROOT)} is stale; run tools/generate-ci03-shadow-fixtures.py --write"
            )
    if problems:
        for problem in problems:
            print(problem, file=sys.stderr)
        return 1
    print(
        f"ci03 shadow fixtures ok: comparisons={comparison_count} injections=7 event_types=3 outcomes=4 gates=2"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
