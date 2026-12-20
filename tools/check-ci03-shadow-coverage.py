#!/usr/bin/env python3
import argparse
import json
import re
import sys
from pathlib import Path

IDENTITY_FIELDS = (
    "event_id",
    "repo",
    "ref",
    "head_sha",
    "workflow",
    "event_type",
    "injection",
)
REPO_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")


def load_jsonl(path: Path) -> tuple[list[dict], list[str]]:
    rows = []
    problems = []
    try:
        text = path.read_text()
    except OSError as exc:
        return [], [f"{path}: unreadable input: {exc}"]
    for line_number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError as exc:
            problems.append(f"{path}:{line_number}: invalid JSON: {exc}")
            continue
        if not isinstance(row, dict):
            problems.append(f"{path}:{line_number}: row must be an object")
            continue
        rows.append(row)
    return rows, problems


def validate_cohort(cohort: dict) -> list[str]:
    problems = []
    if not isinstance(cohort, dict):
        return ["cohort manifest must be a JSON object"]
    if cohort.get("schema_version") != "ci03-shadow-cohort/v2":
        problems.append("schema_version must be ci03-shadow-cohort/v2")
    if not isinstance(cohort.get("repo"), str) or not REPO_RE.match(cohort["repo"]):
        problems.append("repo must be owner/name")
    if not isinstance(cohort.get("workflow"), str) or not cohort["workflow"].startswith(
        ".github/workflows/"
    ):
        problems.append("workflow must be a .github/workflows path")
    if not isinstance(cohort.get("workflow_name"), str) or not cohort["workflow_name"]:
        problems.append(
            "workflow_name must be the non-empty GitHub workflow display name"
        )
    labels = cohort.get("runner_labels")
    if (
        not isinstance(labels, list)
        or not labels
        or not all(isinstance(item, str) and item for item in labels)
    ):
        problems.append("runner_labels must be a non-empty string list")
    elif len(set(labels)) != len(labels):
        problems.append("runner_labels must not contain duplicates")
    for name in ("minimum_events", "minimum_comparisons"):
        if not isinstance(cohort.get(name), int) or cohort[name] <= 0:
            problems.append(f"{name} must be a positive integer")
    for name in ("required_event_types", "required_injections"):
        values = cohort.get(name)
        if (
            not isinstance(values, list)
            or not values
            or not all(isinstance(item, str) and item for item in values)
        ):
            problems.append(f"{name} must be a non-empty string list")
    if (
        not isinstance(cohort.get("required_gates"), list)
        or not cohort["required_gates"]
    ):
        problems.append("required_gates must be a non-empty list")
    gates = set()
    for index, gate in enumerate(cohort.get("required_gates", [])):
        if not isinstance(gate, dict):
            problems.append(f"required_gates[{index}] must be an object")
            continue
        pair = (gate.get("job"), gate.get("gate"))
        if not all(isinstance(part, str) and part for part in pair):
            problems.append(
                f"required_gates[{index}] must define non-empty job and gate"
            )
        elif pair in gates:
            problems.append(f"required_gates[{index}] duplicates {pair}")
        gates.add(pair)
    evidence = cohort.get("required_checks_evidence")
    if not isinstance(evidence, dict):
        problems.append("required_checks_evidence must be an object")
        evidence = {}
    if evidence.get("type") != "documented-required-checks":
        problems.append(
            "required_checks_evidence.type must be documented-required-checks"
        )
    protection_state = evidence.get("live_branch_protection")
    if protection_state not in {"not-verified", "verified"}:
        problems.append("live_branch_protection must be not-verified or verified")
    if protection_state == "verified" and not evidence.get("verification_evidence"):
        problems.append(
            "verified live_branch_protection requires verification_evidence"
        )
    return problems


def identity(row: dict) -> tuple:
    return tuple(row.get(field) for field in IDENTITY_FIELDS)


def gate_pair(row: dict) -> tuple:
    return (row.get("job"), row.get("gate"))


def validate_side(name: str, rows: list[dict], cohort: dict) -> tuple[dict, list[str]]:
    problems = []
    required_gates = {(gate["job"], gate["gate"]) for gate in cohort["required_gates"]}
    grouped = {}
    for index, row in enumerate(rows):
        label = f"{name}[{index}]"
        missing = [field for field in IDENTITY_FIELDS if not row.get(field)]
        if missing:
            problems.append(f"{label}: missing identity fields {missing}")
            continue
        if (
            row.get("repo") != cohort["repo"]
            or row.get("workflow") != cohort["workflow"]
        ):
            problems.append(f"{label}: row is outside cohort repo/workflow")
            continue
        key = identity(row)
        pair = gate_pair(row)
        grouped.setdefault(key, set())
        if pair in grouped[key]:
            problems.append(f"{label}: duplicate gate {pair} for input {key[0]}")
        grouped[key].add(pair)
    for key, pairs in sorted(grouped.items()):
        missing = sorted(required_gates - pairs)
        extra = sorted(pairs - required_gates)
        if missing:
            problems.append(f"{name}: input {key[0]} misses required gates {missing}")
        if extra:
            problems.append(f"{name}: input {key[0]} has non-cohort gates {extra}")
    return grouped, problems


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Validate CI-03 shadow required-gate coverage."
    )
    parser.add_argument(
        "--cohort", type=Path, default=Path("docs/ci03/shadow-cohort.json")
    )
    parser.add_argument(
        "--incumbent",
        type=Path,
        default=Path("docs/ci03/shadow-fixture/incumbent.jsonl"),
    )
    parser.add_argument(
        "--orchestrator",
        type=Path,
        default=Path("docs/ci03/shadow-fixture/orchestrator.jsonl"),
    )
    args = parser.parse_args()

    try:
        cohort = json.loads(args.cohort.read_text())
    except (OSError, json.JSONDecodeError) as exc:
        print(f"{args.cohort}: invalid cohort manifest: {exc}", file=sys.stderr)
        return 1
    problems = validate_cohort(cohort)
    if problems:
        for problem in problems:
            print(problem, file=sys.stderr)
        return 1
    sides = {}
    for name, path in (
        ("incumbent", args.incumbent),
        ("orchestrator", args.orchestrator),
    ):
        rows, load_problems = load_jsonl(path)
        problems.extend(load_problems)
        grouped, side_problems = validate_side(name, rows, cohort)
        problems.extend(side_problems)
        sides[name] = (grouped, rows)

    incumbent_inputs = set(sides["incumbent"][0])
    orchestrator_inputs = set(sides["orchestrator"][0])
    if incumbent_inputs != orchestrator_inputs:
        problems.append("incumbent and orchestrator inputs are not identical")

    if incumbent_inputs:
        event_types = {key[5] for key in incumbent_inputs}
        injections = {key[6] for key in incumbent_inputs}
        for required in cohort["required_event_types"]:
            if required not in event_types:
                problems.append(f"missing required event type {required}")
        for required in cohort["required_injections"]:
            if required not in injections:
                problems.append(f"missing required injection {required}")

    event_count = len({key[0] for key in incumbent_inputs})
    comparison_count = len(sides["incumbent"][1])
    if event_count < cohort["minimum_events"]:
        problems.append(
            f"events={event_count} below minimum_events={cohort['minimum_events']}"
        )
    if comparison_count < cohort["minimum_comparisons"]:
        problems.append(
            f"comparisons={comparison_count} below minimum_comparisons={cohort['minimum_comparisons']}"
        )

    if problems:
        for problem in problems:
            print(problem, file=sys.stderr)
        return 1
    print(
        "ci03 shadow coverage ok: "
        f"repo={cohort['repo']} workflow={cohort['workflow']} events={event_count} "
        f"comparisons={comparison_count} required_gates={len(cohort['required_gates'])} "
        f"coverage=100% live_branch_protection={cohort['required_checks_evidence']['live_branch_protection']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
