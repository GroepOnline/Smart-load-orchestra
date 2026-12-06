#!/usr/bin/env python3
import json
import re
import sys
from pathlib import Path

import jsonschema

SECRET_VALUE_RE = re.compile(r"(-----BEGIN [A-Z ]+PRIVATE KEY-----|ghp_[A-Za-z0-9_]{20,}|xox[baprs]-[A-Za-z0-9-]{10,}|sk-[A-Za-z0-9]{20,})")
REQUIRED_MAPPING = {"pool_id", "profile_id", "handoff_mode", "isolation", "artifact_mode", "cache_mode", "budget"}


def strings(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for key, item in value.items():
            yield from strings(key)
            yield from strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from strings(item)


def main():
    path = Path(sys.argv[1] if len(sys.argv) > 1 else "docs/ci03/workload-catalog.json")
    catalog = json.loads(path.read_text())
    schema = json.loads((path.parent / "workload-catalog.schema.json").read_text())
    errors = []
    for validation_error in jsonschema.Draft202012Validator(schema).iter_errors(catalog):
        errors.append("schema: " + validation_error.json_path + ": " + validation_error.message)
    workloads = catalog.get("workloads", [])
    if not workloads:
        errors.append("catalog has no workloads")
    for index, workload in enumerate(workloads):
        label = f"workload[{index}] {workload.get('repo')}/{workload.get('workflow_path')}:{workload.get('job_id')}"
        mapping = workload.get("orchestrator_mapping") or {}
        missing = sorted(REQUIRED_MAPPING - set(mapping))
        if missing:
            errors.append(f"{label}: missing mapping fields {missing}")
        budget = mapping.get("budget") or {}
        if not budget.get("rate_card_id") or not isinstance(budget.get("estimated_units"), int) or budget.get("estimated_units", 0) <= 0:
            errors.append(f"{label}: invalid budget mapping")
        if workload.get("fit") != "go-candidate" and not workload.get("gap"):
            errors.append(f"{label}: non-go workload lacks explicit gap")
        if workload.get("fit") == "go-candidate" and workload.get("gap"):
            errors.append(f"{label}: go candidate must not carry a blocking gap")
        if workload.get("fit") == "go-candidate" and (workload.get("secret_ref_names") or workload.get("services") or workload.get("container")):
            errors.append(f"{label}: secret/service/container workload cannot be unconditional go")
        if workload.get("fit") == "go-candidate" and workload.get("handoff_mode") == "long-running":
            errors.append(f"{label}: long-running service workload must be excluded")
        for text in strings(workload):
            if SECRET_VALUE_RE.search(text):
                errors.append(f"{label}: possible secret value in catalog")
    if catalog.get("errors"):
        errors.append(f"scan errors present: {catalog['errors']}")
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(f"ci03 catalog ok: workloads={len(workloads)} counts={catalog.get('counts')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
