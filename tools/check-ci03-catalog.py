#!/usr/bin/env python3
import argparse
import hashlib
import json
import re
import sys
from pathlib import Path

import jsonschema

SECRET_VALUE_RE = re.compile(
    r"(-----BEGIN [A-Z0-9 ]*PRIVATE KEY[A-Z ]*-----"
    r"|ghp_[A-Za-z0-9_]{20,}"
    r"|github_pat_[A-Za-z0-9_]{20,}"
    r"|gho_[A-Za-z0-9_]{20,}"
    r"|ghu_[A-Za-z0-9_]{20,}"
    r"|ghs_[A-Za-z0-9_]{20,}"
    r"|ghr_[A-Za-z0-9_]{20,}"
    r"|glpat-[A-Za-z0-9_-]{20,}"
    r"|AKIA[0-9A-Z]{16}"
    r"|xox[aboprs]-[A-Za-z0-9-]{10,}"
    r"|xoxe\.[A-Za-z0-9-]{10,}"
    r"|sk-[A-Za-z0-9_-]{20,}"
    r"|eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,})"
)
CANONICAL_REPO_RE = re.compile(r"^GroepOnline/[^/\s]+$")
HEX40_RE = re.compile(r"^[0-9a-f]{40}$")
REQUIRED_MAPPING = {
    "pool_id",
    "profile_id",
    "handoff_mode",
    "isolation",
    "artifact_mode",
    "cache_mode",
    "budget",
}
FIT_CLASSES = {"go-candidate", "conditional", "no-go-excluded", "review-gap"}
REQUIRED_COVERAGE_REGRESSION_REPOSITORIES = {
    "GroepOnline/spoor",
    "GroepOnline/pi-agent-orchestrator",
}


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


def parse_args(argv):
    parser = argparse.ArgumentParser(
        description="Validate the CI-03 workload catalog (fail-closed). Defaults to docs/ci03/workload-catalog.json."
    )
    parser.add_argument(
        "catalog",
        nargs="?",
        default="docs/ci03/workload-catalog.json",
        help="catalog JSON to validate (default: docs/ci03/workload-catalog.json)",
    )
    parser.add_argument(
        "--schema",
        default=None,
        help="schema path (default: workload-catalog.schema.json next to the catalog)",
    )
    parser.add_argument(
        "--sample",
        default=None,
        help="also validate this sample catalog against the same schema and checks",
    )
    return parser.parse_args(argv)


def load_catalog(path):
    catalog_path = Path(path)
    catalog = json.loads(catalog_path.read_text())
    if "workloads" in catalog:
        return catalog
    shards = catalog.get("workload_shards")
    if not isinstance(shards, list) or not shards:
        raise ValueError("catalog has neither workloads nor nonempty workload_shards")
    rows = []
    for index, shard in enumerate(shards):
        if not isinstance(shard, dict):
            raise ValueError(f"workload_shards[{index}] must be an object")
        shard_name = shard.get("path")
        if not isinstance(shard_name, str) or not shard_name:
            raise ValueError(f"workload_shards[{index}] missing path")
        shard_rel = Path(shard_name)
        if shard_rel.is_absolute() or ".." in shard_rel.parts:
            raise ValueError(
                f"workload_shards[{index}] path must stay inside the catalog directory"
            )
        shard_path = catalog_path.parent / shard_rel
        payload = shard_path.read_bytes()
        expected_sha256 = shard.get("sha256")
        actual_sha256 = hashlib.sha256(payload).hexdigest()
        if not isinstance(expected_sha256, str) or expected_sha256 != actual_sha256:
            raise ValueError(
                f"workload shard {shard_name} sha256 mismatch: expected {expected_sha256}, got {actual_sha256}"
            )
        shard_rows = json.loads(payload)
        if not isinstance(shard_rows, list):
            raise ValueError(
                f"workload shard {shard_name} must contain a workload array"
            )
        if shard.get("workload_count") != len(shard_rows):
            raise ValueError(
                f"workload shard {shard_name} workload_count {shard.get('workload_count')} does not match rows length {len(shard_rows)}"
            )
        rows.extend(shard_rows)
    expanded = {
        key: value for key, value in catalog.items() if key != "workload_shards"
    }
    expanded["workloads"] = rows
    return expanded


def validate(path, schema_path):
    errors = []
    catalog = load_catalog(path)
    schema = json.loads(Path(schema_path).read_text())
    for validation_error in jsonschema.Draft202012Validator(schema).iter_errors(
        catalog
    ):
        errors.append(
            f"schema: {validation_error.json_path}: {validation_error.message}"
        )
    workloads = catalog.get("workloads", [])
    if not workloads:
        errors.append("catalog has no workloads")
    if catalog.get("workload_count") != len(workloads):
        errors.append(
            f"workload_count {catalog.get('workload_count')} does not match workloads length {len(workloads)}"
        )
    counts = catalog.get("counts") or {}
    tally = {fit: 0 for fit in FIT_CLASSES}
    source_repositories = catalog.get("source_repositories") or {}
    if not isinstance(source_repositories, dict):
        errors.append("source_repositories must be an object")
        source_repositories = {}
    required_coverage = catalog.get("required_source_repositories")
    if not isinstance(required_coverage, list):
        errors.append("required_source_repositories must be an array")
        required_coverage = []
    declared_but_missing = sorted(set(required_coverage) - set(source_repositories))
    if declared_but_missing:
        errors.append(
            f"required source repository coverage missing: {declared_but_missing}"
        )
    missing_regressions = sorted(
        REQUIRED_COVERAGE_REGRESSION_REPOSITORIES - set(required_coverage)
    )
    if missing_regressions:
        errors.append(
            f"coverage regression repositories not declared required: {missing_regressions}"
        )
    for repo, metadata in source_repositories.items():
        if not CANONICAL_REPO_RE.fullmatch(repo):
            errors.append(
                f"source repository key {repo!r} is not canonical GroepOnline/<repo> identity"
            )
        if not isinstance(metadata, dict):
            errors.append(f"source repository {repo}: metadata must be an object")
            continue
        for field in ("checkout", "ref_input", "commit_sha", "tree_sha"):
            if not metadata.get(field):
                errors.append(f"source repository {repo}: missing {field}")
        for field in ("commit_sha", "tree_sha"):
            value = metadata.get(field)
            if isinstance(value, str) and not HEX40_RE.fullmatch(value):
                errors.append(
                    f"source repository {repo}: {field} is not exact lowercase hex SHA"
                )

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
            errors.append(
                f"{label}: duplicate canonical workload identity also used by {seen_identities[identity]}"
            )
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
                    errors.append(
                        f"{label}: {workload_field} does not match source repository {metadata_field}"
                    )
        for field in ("source_commit_sha", "source_tree_sha"):
            value = workload.get(field)
            if isinstance(value, str) and not HEX40_RE.fullmatch(value):
                errors.append(f"{label}: {field} is not exact lowercase hex SHA")
        toolchain = workload.get("toolchain")
        runtimes = []
        if isinstance(toolchain, list):
            for entry in toolchain:
                if not isinstance(entry, dict):
                    continue
                runtime = entry.get("runtime")
                if runtime in runtimes:
                    errors.append(f"{label}: duplicate toolchain runtime {runtime}")
                runtimes.append(runtime)
                if not entry.get("evidence"):
                    errors.append(
                        f"{label}: toolchain runtime {runtime} lacks scan evidence"
                    )
        if runtimes:
            expected_language = "+".join(runtimes)
            if workload.get("language") != expected_language:
                errors.append(
                    f"{label}: language does not match ordered toolchain runtimes"
                )
        mapping = workload.get("orchestrator_mapping") or {}
        missing = sorted(REQUIRED_MAPPING - set(mapping))
        if missing:
            errors.append(f"{label}: missing mapping fields {missing}")
        if runtimes and not str(mapping.get("profile_id") or "").startswith(
            f"profile-ci-{workload.get('language')}-"
        ):
            errors.append(
                f"{label}: profile_id does not encode the multi-runtime toolchain language"
            )
        budget = mapping.get("budget") or {}
        if (
            not budget.get("rate_card_id")
            or not isinstance(budget.get("estimated_units"), int)
            or budget.get("estimated_units", 0) <= 0
        ):
            errors.append(f"{label}: invalid budget mapping")
        if workload.get("fit") != "go-candidate" and not workload.get("gap"):
            errors.append(f"{label}: non-go workload lacks explicit gap")
        if workload.get("fit") == "go-candidate" and workload.get("gap"):
            errors.append(f"{label}: go candidate must not carry a blocking gap")
        if workload.get("fit") == "go-candidate" and (
            workload.get("secret_ref_names")
            or workload.get("services")
            or workload.get("container")
        ):
            errors.append(
                f"{label}: secret/service/container workload cannot be unconditional go"
            )
        if workload.get("fit") == "go-candidate" and (
            workload.get("write_permissions") or workload.get("host_capabilities")
        ):
            errors.append(
                f"{label}: write-permission or host-capability workload cannot be unconditional go"
            )
        if workload.get("fit") == "go-candidate" and (
            workload.get("artifact") or workload.get("cache")
        ):
            errors.append(
                f"{label}: artifact or cache workload cannot be unconditional go"
            )
        expected_artifact_mode = (
            "artifact-contract-required" if workload.get("artifact") else "logs-only"
        )
        if mapping.get("artifact_mode") != expected_artifact_mode:
            errors.append(f"{label}: artifact_mode does not match artifact evidence")
        expected_cache_mode = (
            "namespaced-cachestore-required" if workload.get("cache") else "no-cache"
        )
        if mapping.get("cache_mode") != expected_cache_mode:
            errors.append(f"{label}: cache_mode does not match cache evidence")
        if (
            workload.get("fit") == "go-candidate"
            and mapping.get("handoff_mode") == "long-running"
        ):
            errors.append(f"{label}: long-running service workload must be excluded")
        for text in strings(workload):
            if SECRET_VALUE_RE.search(text):
                errors.append(f"{label}: possible secret value in catalog")
    for fit, observed in sorted(tally.items()):
        if counts.get(fit) != observed:
            errors.append(
                f"counts[{fit!r}] {counts.get(fit)} does not match observed workload tally {observed}"
            )
    if catalog.get("errors"):
        errors.append(f"scan errors present: {catalog['errors']}")
    return catalog, errors


def main():
    args = parse_args(sys.argv[1:])
    targets = [("catalog", args.catalog)]
    if args.sample:
        targets.append(("sample", args.sample))
    all_errors = []
    for label, path in targets:
        if args.schema:
            schema_path = args.schema
        else:
            schema_path = str(Path(path).parent / "workload-catalog.schema.json")
        try:
            catalog, errors = validate(path, schema_path)
        except Exception as exc:
            print(f"{label}: cannot validate: {exc}", file=sys.stderr)
            return 2
        if errors:
            all_errors.extend(f"{label}: {e}" for e in errors)
        else:
            print(
                f"ci03 {label} ok: workloads={len(catalog.get('workloads', []))} counts={catalog.get('counts')}"
            )
    if all_errors:
        print("\n".join(all_errors), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
