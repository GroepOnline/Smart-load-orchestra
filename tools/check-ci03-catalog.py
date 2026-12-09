#!/usr/bin/env python3
import json
import re
import sys
from pathlib import Path

import jsonschema

SECRET_VALUE_RE = re.compile(r"(-----BEGIN [A-Z ]+PRIVATE KEY-----|ghp_[A-Za-z0-9_]{20,}|xox[baprs]-[A-Za-z0-9-]{10,}|sk-[A-Za-z0-9]{20,})")
CANONICAL_REPO_RE = re.compile(r"^GroepOnline/[^/\s]+$")
HEX40_RE = re.compile(r"^[0-9a-f]{40}$")
REQUIRED_MAPPING = {"pool_id", "profile_id", "handoff_mode", "isolation", "artifact_mode", "cache_mode", "budget"}
FIT_CLASSES = {"go-candidate", "conditional", "no-go-excluded", "review-gap"}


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
    if catalog.get("workload_count") != len(workloads):
        errors.append(f"workload_count {catalog.get('workload_count')} does not match workloads length {len(workloads)}")
    counts = catalog.get("counts") or {}
    tally = {fit: 0 for fit in FIT_CLASSES}
    source_repositories = catalog.get("source_repositories") or {}
    if not isinstance(source_repositories, dict):
        errors.append("source_repositories must be an object")
        source_repositories = {}
    for repo, metadata in source_repositories.items():
        if not CANONICAL_REPO_RE.fullmatch(repo):
            errors.append(f"source repository key {repo!r} is not canonical GroepOnline/<repo> identity")
        if not isinstance(metadata, dict):
            errors.append(f"source repository {repo}: metadata must be an object")
            continue
        for field in ("checkout", "ref_input", "commit_sha", "tree_sha"):
            if not metadata.get(field):
                errors.append(f"source repository {repo}: missing {field}")
        for field in ("commit_sha", "tree_sha"):
            value = metadata.get(field)
            if isinstance(value, str) and not HEX40_RE.fullmatch(value):
                errors.append(f"source repository {repo}: {field} is not exact lowercase hex SHA")

    seen_identities = {}
    for index, workload in enumerate(workloads):
        label = f"workload[{index}] {workload.get('repo')}/{workload.get('workflow_path')}:{workload.get('job_id')}"
        fit = workload.get("fit")
        if fit in tally:
            tally[fit] += 1
        repo = workload.get("repo")
        if not isinstance(repo, str) or not CANONICAL_REPO_RE.fullmatch(repo):
            errors.append(f"{label}: repo is not canonical GroepOnline/<repo> identity")
        identity = (repo, workload.get("workflow_path"), workload.get("job_id"))
        if identity in seen_identities:
            errors.append(f"{label}: duplicate canonical workload identity also used by {seen_identities[identity]}")
        else:
            seen_identities[identity] = label
        metadata = source_repositories.get(repo)
        if metadata is None:
            errors.append(f"{label}: repo missing from source_repositories")
        elif isinstance(metadata, dict):
            comparisons = (
                ("source_ref_input", "ref_input"),
                ("source_commit_sha", "commit_sha"),
                ("source_tree_sha", "tree_sha"),
            )
            for workload_field, metadata_field in comparisons:
                if workload.get(workload_field) != metadata.get(metadata_field):
                    errors.append(f"{label}: {workload_field} does not match source repository {metadata_field}")
        for field in ("source_commit_sha", "source_tree_sha"):
            value = workload.get(field)
            if isinstance(value, str) and not HEX40_RE.fullmatch(value):
                errors.append(f"{label}: {field} is not exact lowercase hex SHA")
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
    for fit, observed in sorted(tally.items()):
        if counts.get(fit) != observed:
            errors.append(f"counts[{fit!r}] {counts.get(fit)} does not match observed workload tally {observed}")
    if catalog.get("errors"):
        errors.append(f"scan errors present: {catalog['errors']}")
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(f"ci03 catalog ok: workloads={len(workloads)} counts={catalog.get('counts')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
