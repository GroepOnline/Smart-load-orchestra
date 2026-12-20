#!/usr/bin/env python3
import argparse
import json
import sys
from pathlib import Path

POLICY_KEYS = {"schema_version", "dispatch_mode", "canary_percent", "selectors"}
SELECTOR_KEYS = {
    "name",
    "repos",
    "labels",
    "label_mode",
    "workflows",
    "jobs",
    "admission",
}


def load_json(path: Path) -> tuple[object, str]:
    try:
        return json.loads(path.read_text()), ""
    except (OSError, json.JSONDecodeError) as exc:
        return None, f"{path}: invalid JSON: {exc}"


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Validate CI-03 shadow cohort and canary policy alignment."
    )
    parser.add_argument(
        "--cohort", type=Path, default=Path("docs/ci03/shadow-cohort.json")
    )
    parser.add_argument(
        "--policy", type=Path, default=Path("configs/canary/chefgroep-status.json")
    )
    args = parser.parse_args()

    cohort, error = load_json(args.cohort)
    if error:
        print(error, file=sys.stderr)
        return 1
    policy, error = load_json(args.policy)
    if error:
        print(error, file=sys.stderr)
        return 1

    problems = []
    if not isinstance(cohort, dict):
        problems.append("cohort must be an object")
        cohort = {}
    if not isinstance(policy, dict):
        problems.append("canary policy must be an object")
        policy = {}

    unknown_policy = sorted(set(policy) - POLICY_KEYS)
    if unknown_policy:
        problems.append(f"canary policy has unknown fields {unknown_policy}")
    if policy.get("schema_version") not in ("1.1", "1.2"):
        problems.append("canary policy schema_version must be 1.1 or 1.2")
    if policy.get("dispatch_mode") != "shadow":
        problems.append(
            "canary policy dispatch_mode must remain shadow before explicit GO"
        )
    percent = policy.get("canary_percent")
    if (
        not isinstance(percent, int)
        or isinstance(percent, bool)
        or percent < 1
        or percent > 10
    ):
        problems.append(
            "canary_percent must be an integer from 1 through 10 for the initial cohort"
        )

    selectors = policy.get("selectors")
    if (
        not isinstance(selectors, list)
        or len(selectors) != 1
        or not isinstance(selectors[0], dict)
    ):
        problems.append("canary policy must contain exactly one cohort selector")
        selector = {}
    else:
        selector = selectors[0]
    unknown_selector = sorted(set(selector) - SELECTOR_KEYS)
    if unknown_selector:
        problems.append(f"canary selector has unknown fields {unknown_selector}")
    if selector.get("admission") is not None and policy.get("schema_version") != "1.2":
        problems.append("canary selector admission requires schema_version 1.2")

    repo = cohort.get("repo")
    labels = cohort.get("runner_labels")
    if selector.get("repos") != [repo]:
        problems.append(
            f"canary selector repos must exactly contain cohort repo {repo}"
        )
    if sorted(selector.get("labels") or []) != sorted(labels or []):
        problems.append(
            f"canary selector labels must exactly match cohort runner_labels {labels}"
        )
    if selector.get("label_mode") != "all":
        problems.append("canary selector label_mode must be all")
    workflow_name = cohort.get("workflow_name")
    if selector.get("workflows") != [workflow_name]:
        problems.append(
            f"canary selector workflows must exactly contain cohort workflow_name {workflow_name}"
        )
    required_gates = cohort.get("required_gates")
    expected_jobs: list[str] = []
    if not isinstance(required_gates, list) or not required_gates:
        problems.append("cohort required_gates must be a non-empty list")
    else:
        for index, gate in enumerate(required_gates):
            if (
                not isinstance(gate, dict)
                or not isinstance(gate.get("gate"), str)
                or not gate["gate"]
            ):
                problems.append(
                    f"cohort required_gates[{index}] must define a non-empty string gate"
                )
            else:
                expected_jobs.append(gate["gate"])
    expected_jobs.sort()
    if sorted(selector.get("jobs") or []) != expected_jobs:
        problems.append(
            f"canary selector jobs must exactly match cohort required gate names {expected_jobs}"
        )

    if problems:
        for problem in problems:
            print(problem, file=sys.stderr)
        return 1
    print(
        "ci03 shadow canary alignment ok: "
        f"repo={repo} workflow={workflow_name} jobs={','.join(sorted(selector.get('jobs') or []))} "
        f"labels={','.join(labels or [])} mode=shadow percent={percent}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
