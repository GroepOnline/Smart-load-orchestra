#!/usr/bin/env python3
"""Fail-open draft-sentinel classifier for the error-to-insight workflow."""

import hashlib
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

FAILURE_CONCLUSIONS = {"failure", "timed_out", "startup_failure", "action_required"}
WORKFLOW_PATHS = {
    "Milestone verification": ".github/workflows/verify.yml",
    "Hygiene Gates": ".github/workflows/hygiene.yml",
}
CONTRACT_WORKFLOW_PATHS = {
    ".github/workflows/error-to-insight.yml",
}
CONTRACT_SCRIPT_PATHS = {
    "scripts/error_to_insight_sentinel.py",
}
# Suppression is an optimization, so trust only the exact canonical workflow
# bytes that were reviewed for the terminal draft sentinel. Any workflow drift
# disables suppression instead of requiring this runtime to approximate YAML.
SENTINEL_TRUST_CONFIG = "configs/sentinel-workflow-trust.json"
MAX_WORKFLOW_BYTES = 1024 * 1024
MAX_TRUST_CONFIG_BYTES = 64 * 1024
MAX_JOBS_BYTES = 8 * 1024 * 1024
MAX_JOBS_PAGES = 10


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def failing(conclusion):
    return str(conclusion or "").lower() in FAILURE_CONCLUSIONS


def exact_failed_step_names(job):
    if not isinstance(job, dict):
        raise ValueError("job entry is not an object")
    steps = job.get("steps", [])
    if not isinstance(steps, list):
        raise ValueError("job steps are not a list")
    names = []
    for step in steps:
        if not isinstance(step, dict):
            raise ValueError("job step entry is not an object")
        if failing(step.get("conclusion")):
            name = step.get("name")
            if not isinstance(name, str):
                raise ValueError("failed job step name is not a string")
            names.append(name)
    return names


def sentinel_job(run, job):
    if not isinstance(run, dict):
        raise ValueError("workflow run is not an object")
    return (
        (run.get("name"), job.get("name"))
        in {
            ("Milestone verification", "verify"),
            ("Hygiene Gates", "Structural hygiene"),
        }
        and run.get("event") == "pull_request"
        and failing(job.get("conclusion"))
        and exact_failed_step_names(job) == ["Reject draft pull request"]
    )


def validate_jobs_page(data):
    if not isinstance(data, dict):
        raise ValueError("jobs response is not an object")
    jobs = data.get("jobs", [])
    total_count = data.get("total_count")
    if not isinstance(jobs, list):
        raise ValueError("jobs response jobs field is not a list")
    if (
        not isinstance(total_count, int)
        or isinstance(total_count, bool)
        or total_count < 0
    ):
        raise ValueError("jobs response total_count is invalid")
    for job in jobs:
        if not isinstance(job, dict):
            raise ValueError("jobs response contains a non-object job")
        job_id = job.get("id")
        if not isinstance(job_id, int) or isinstance(job_id, bool) or job_id <= 0:
            raise ValueError("jobs response contains an invalid job id")
        steps = job.get("steps", [])
        if not isinstance(steps, list):
            raise ValueError("jobs response contains non-list job steps")
        for step in steps:
            if not isinstance(step, dict):
                raise ValueError("jobs response contains a non-object job step")
    return jobs, total_count


def validate_jobs_payload(data):
    jobs, total_count = validate_jobs_page(data)
    if len(jobs) != total_count:
        raise ValueError("jobs response is incomplete")
    return jobs


def classify_sentinel_only(run, jobs, sentinel_trusted):
    if not isinstance(jobs, list):
        raise ValueError("jobs evidence is not a list")
    sentinel = False
    other_failure = False
    for job in jobs:
        if not isinstance(job, dict):
            raise ValueError("job entry is not an object")
        if not failing(job.get("conclusion")):
            continue
        if sentinel_trusted and sentinel_job(run, job):
            sentinel = True
        else:
            other_failure = True
    return sentinel and not other_failure


def github_json_request(
    url, token, accept="application/vnd.github+json", max_bytes=MAX_JOBS_BYTES
):
    request = urllib.request.Request(
        url,
        headers={
            "Authorization": "Bearer " + token,
            "Accept": accept,
            # Keep in sync with internal/github/constants.go.
            "X-GitHub-Api-Version": "2026-03-10",
            "User-Agent": "chefgroep-exec-insight/0.1.0",
        },
    )
    opener = urllib.request.build_opener(NoRedirect)
    with opener.open(request, timeout=30) as response:
        payload = response.read(max_bytes + 1)
        if len(payload) > max_bytes:
            raise ValueError("GitHub response exceeds bounded size")
        return payload


def fetch_jobs(repo, run_id, token):
    quoted_run = urllib.parse.quote(str(run_id), safe="")
    collected = []
    seen_ids = set()
    expected_total = None
    for page in range(1, MAX_JOBS_PAGES + 1):
        url = f"https://api.github.com/repos/{repo}/actions/runs/{quoted_run}/jobs?filter=latest&per_page=100&page={page}"
        payload = github_json_request(url, token, max_bytes=MAX_JOBS_BYTES)
        jobs, total_count = validate_jobs_page(json.loads(payload.decode("utf-8")))
        if expected_total is None:
            expected_total = total_count
        elif total_count != expected_total:
            raise ValueError("jobs total_count changed during pagination")
        for job in jobs:
            if job["id"] in seen_ids:
                raise ValueError("jobs response repeats a job id during pagination")
            seen_ids.add(job["id"])
        collected.extend(jobs)
        if len(collected) == expected_total:
            return collected
        if len(collected) > expected_total or not jobs:
            raise ValueError("jobs response is inconsistent during pagination")
    raise ValueError("jobs response exceeds bounded pagination")


def fetch_head_workflow(repo, path, head_sha, token):
    if (
        not isinstance(head_sha, str)
        or len(head_sha) != 40
        or any(c not in "0123456789abcdef" for c in head_sha)
    ):
        raise ValueError("workflow run head SHA is not an exact commit SHA")
    quoted_path = "/".join(
        urllib.parse.quote(part, safe="") for part in path.split("/")
    )
    quoted_sha = urllib.parse.quote(head_sha, safe="")
    url = f"https://api.github.com/repos/{repo}/contents/{quoted_path}?ref={quoted_sha}"
    return github_json_request(
        url,
        token,
        accept="application/vnd.github.raw+json",
        max_bytes=MAX_WORKFLOW_BYTES,
    )


def read_bounded_file(path, max_bytes, description):
    with open(path, "rb") as handle:
        raw = handle.read(max_bytes + 1)
    if len(raw) > max_bytes:
        raise ValueError(description + " exceeds bounded size")
    return raw


def reject_duplicate_json_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("sentinel workflow trust config contains a duplicate key")
        result[key] = value
    return result


def validate_trust_digest_map(value, expected_paths):
    if not isinstance(value, dict):
        raise ValueError("sentinel workflow trust config digest map is not an object")
    if set(value) != expected_paths:
        raise ValueError(
            "sentinel workflow trust config does not cover exactly the canonical workflows"
        )
    for path, digest in value.items():
        if not isinstance(path, str) or not path:
            raise ValueError("sentinel workflow trust config contains an invalid path")
        if (
            not isinstance(digest, str)
            or len(digest) != 64
            or any(character not in "0123456789abcdef" for character in digest)
        ):
            raise ValueError(
                "sentinel workflow trust config contains an invalid digest"
            )
    return value


def verify_pinned_file_digest(path, expected_digest, root, description):
    raw = read_bounded_file(Path(root) / path, MAX_WORKFLOW_BYTES, description)
    if hashlib.sha256(raw).hexdigest() != expected_digest:
        raise ValueError(f"{description} does not match the pinned trusted digest")
    return raw


def trusted_workflow_digests(root):
    raw = read_bounded_file(
        Path(root) / SENTINEL_TRUST_CONFIG,
        MAX_TRUST_CONFIG_BYTES,
        "sentinel workflow trust config",
    )
    data = json.loads(raw.decode("utf-8"), object_pairs_hook=reject_duplicate_json_keys)
    expected_keys = {
        "schema_version",
        "workflows",
        "contract_workflows",
        "contract_scripts",
    }
    if not isinstance(data, dict) or set(data) != expected_keys:
        raise ValueError(
            "sentinel workflow trust config has an unsupported object shape"
        )
    schema_version = data.get("schema_version")
    if (
        not isinstance(schema_version, int)
        or isinstance(schema_version, bool)
        or schema_version != 1
    ):
        raise ValueError("sentinel workflow trust config has an unsupported schema")
    contract_workflows = validate_trust_digest_map(
        data.get("contract_workflows"), set(CONTRACT_WORKFLOW_PATHS)
    )
    contract_scripts = validate_trust_digest_map(
        data.get("contract_scripts"), set(CONTRACT_SCRIPT_PATHS)
    )
    workflows = validate_trust_digest_map(
        data.get("workflows"), set(WORKFLOW_PATHS.values())
    )
    for contract_path, expected_digest in contract_workflows.items():
        verify_pinned_file_digest(
            contract_path, expected_digest, root, "contract workflow"
        )
    for script_path, expected_digest in contract_scripts.items():
        verify_pinned_file_digest(script_path, expected_digest, root, "contract script")
    return {**workflows, **contract_workflows, **contract_scripts}


def trusted_default_workflow(path, root):
    expected = trusted_workflow_digests(root).get(path)
    if expected is None:
        raise ValueError(
            "default-branch workflow does not match the pinned trusted digest"
        )
    return verify_pinned_file_digest(path, expected, root, "default-branch workflow")


def canonical_sentinel_path(run):
    if not isinstance(run, dict):
        return None
    name = run.get("name")
    if not isinstance(name, str):
        return None
    expected = WORKFLOW_PATHS.get(name)
    if expected is None or run.get("path") != expected:
        return None
    return expected


def sentinel_trust_for(run, repo, token, root="."):
    path = canonical_sentinel_path(run)
    if path is None:
        return False
    try:
        default_blob = trusted_default_workflow(path, root)
        head_blob = fetch_head_workflow(repo, path, run.get("head_sha"), token)
        return head_blob == default_blob
    except Exception:
        return False


def sentinel_trust_evidence(run, repo, token, root="."):
    trusted = sentinel_trust_for(run, repo, token, root)
    evidence = {"sentinel_trusted": trusted}
    pull_requests = run.get("pull_requests") if isinstance(run, dict) else None
    if (
        isinstance(pull_requests, list)
        and pull_requests
        and isinstance(pull_requests[0], dict)
    ):
        number = pull_requests[0].get("number")
        if isinstance(number, int) and not isinstance(number, bool) and number > 0:
            evidence["pull_request_number"] = number
    path = canonical_sentinel_path(run)
    if path:
        try:
            evidence["sentinel_workflow_sha256"] = hashlib.sha256(
                read_bounded_file(
                    Path(root) / path, MAX_WORKFLOW_BYTES, "default-branch workflow"
                )
            ).hexdigest()
            evidence["sentinel_workflow_path"] = path
        except (OSError, ValueError) as error:
            evidence["sentinel_workflow_evidence_error"] = type(error).__name__
    return evidence


def write_output(value):
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as handle:
        handle.write(f"sentinel_only={str(bool(value)).lower()}\n")


def main():
    result = False
    try:
        if os.environ.get("EVENT_NAME") != "workflow_run":
            write_output(False)
            return 0
        with open(os.environ["EVENT_PATH"], encoding="utf-8") as handle:
            event = json.load(handle)
        if not isinstance(event, dict) or not isinstance(
            event.get("workflow_run"), dict
        ):
            raise ValueError("workflow_run event payload is malformed")
        run = event["workflow_run"]
        token = os.environ["GH_TOKEN"]
        repo = os.environ["REPOSITORY"]
        jobs = fetch_jobs(repo, os.environ.get("RUN_ID") or run.get("id"), token)
        result = classify_sentinel_only(run, jobs, sentinel_trust_for(run, repo, token))
    except (
        Exception
    ) as error:  # fail open: malformed sentinel evidence must not stop collection
        print(f"::warning title=Draft sentinel prefilter skipped::{error}")
        result = False
    write_output(result)
    if result:
        print("draft verification sentinel; skipping expensive insight collection")
    return 0


if __name__ == "__main__":
    sys.exit(main())
