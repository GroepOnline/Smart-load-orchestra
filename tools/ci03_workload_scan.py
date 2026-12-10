#!/usr/bin/env python3
import argparse
import json
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

import yaml

SECRET_RE = re.compile(r"\$\{\{\s*secrets\.([A-Za-z0-9_]+)")
CONTROL_MUTATION_RE = re.compile(
    r"\b(deploy|deployment|release|publish|publication|rollout|reconcile|sync|apply|purge|configure|"
    r"backup|automerge|notify|label|report|ledger|deliver|record|propose|diagnose|repair|dora|promote|delete|cleanup)\b",
    re.IGNORECASE,
)
MIGRATION_RE = re.compile(r"\b(migrate|migration)\b", re.IGNORECASE)
LOCAL_DATA_PLANE_RE = re.compile(r"\b(127\.0\.0\.1|localhost)\b", re.IGNORECASE)
EPHEMERAL_BOUNDARY_RE = re.compile(r"\b(rootless|disposable|ephemeral|fixture|test)\b", re.IGNORECASE)
VERIFY_RE = re.compile(r"\b(ci|test|lint|validate|verify|scan|codeql|coverage|smoke|contract|quality|compat|proof|check)\b", re.IGNORECASE)

REPOS = {
    "GroepOnline/.github": {"checkout": "-github", "ref_input": "origin/master"},
    "GroepOnline/ChefFactory": {"checkout": "ChefFactory", "ref_input": "origin/main"},
    "GroepOnline/Smart-load-orchestra": {"checkout": "Smart-load-orchestra", "ref_input": "origin/main"},
    "GroepOnline/chef-hub": {"checkout": "chef-hub", "ref_input": "origin/main"},
    "GroepOnline/chefbar": {"checkout": "chefbar", "ref_input": "origin/main"},
    "GroepOnline/chefgroep-auth": {"checkout": "chefgroep-auth", "ref_input": "origin/dev"},
    "GroepOnline/chefgroep-commander": {"checkout": "chefgroep-commander", "ref_input": "origin/main"},
    "GroepOnline/chefgroep-devin": {"checkout": "chefgroep-devin", "ref_input": "origin/main"},
    "GroepOnline/chefgroep-learnboard": {"checkout": "chefgroep-learnboard", "ref_input": "origin/main"},
    "GroepOnline/chefgroep-marketplace": {"checkout": "chefgroep-marketplace", "ref_input": "origin/main"},
    "GroepOnline/chefgroep.nl": {"checkout": "chefgroep-nl", "ref_input": "origin/main"},
    "GroepOnline/chefgroep-os": {"checkout": "chefgroep-os", "ref_input": "origin/main"},
    "GroepOnline/chefgroep-radio": {"checkout": "chefgroep-radio", "ref_input": "origin/main"},
    "GroepOnline/chefgroep-skills": {"checkout": "chefgroep-skills", "ref_input": "origin/main"},
    "GroepOnline/chefgroep-status": {"checkout": "chefgroep-status", "ref_input": "origin/main"},
    "GroepOnline/dreaming-sdk": {"checkout": "dreaming-sdk", "ref_input": "origin/main"},
    "GroepOnline/factory-config": {"checkout": "factory-config", "ref_input": "origin/main"},
    "GroepOnline/swarm-runtime": {"checkout": "swarm-runtime", "ref_input": "origin/main"},
    "GroepOnline/tailscale-gitops": {"checkout": "tailscale-gitops", "ref_input": "origin/main"},
}


def git(repo_path, *args):
    return subprocess.check_output(["git", "-C", str(repo_path), *args], text=True, stderr=subprocess.DEVNULL)


def canonical_repo_from_remote(url):
    trimmed = url.strip().removesuffix(".git")
    if trimmed.startswith("git@github.com:"):
        return trimmed.split(":", 1)[1]
    marker = "github.com/"
    if marker in trimmed:
        return trimmed.split(marker, 1)[1]
    return ""


def compact(value):
    if isinstance(value, (list, tuple)):
        return ",".join(str(item) for item in value)
    if isinstance(value, dict):
        return json.dumps(value, sort_keys=True, separators=(",", ":"))
    return "" if value is None else str(value)


def walk_strings(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for key, item in value.items():
            yield from walk_strings(key)
            yield from walk_strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from walk_strings(item)


def language(uses, runs):
    text = " ".join(uses + runs).lower()
    found = []
    if "setup-go" in text or re.search(r"\bgo (test|build|vet|run)\b", text):
        found.append("go")
    if "setup-node" in text or re.search(r"\b(npm|pnpm|bun|node)\b", text):
        found.append("node")
    if "setup-python" in text or re.search(r"\bpython(3)?\b", text):
        found.append("python")
    if "setup-rust" in text or "cargo" in text:
        found.append("rust")
    return "+".join(found) if found else "ops"


def secret_class(name):
    upper = name.upper()
    if upper == "GITHUB_TOKEN":
        return "github-actions-token"
    if "WEBHOOK" in upper:
        return "notification-webhook"
    if "NPM" in upper or "PYPI" in upper:
        return "package-publish"
    if "CLOUDFLARE" in upper or upper.startswith("R2_"):
        return "cloud-edge"
    if "SSH" in upper or "KNOWN_HOSTS" in upper:
        return "ssh-deploy"
    if "POSTHOG" in upper or upper.startswith("DD_") or "DATADOG" in upper:
        return "analytics"
    if "LINEAR" in upper or "NOTION" in upper or "FACTORY" in upper or "CHEF_" in upper:
        return "control-plane-automation"
    if upper.startswith("TS_") or "TAILSCALE" in upper:
        return "tailscale-control"
    if "CLICKHOUSE" in upper:
        return "data-plane"
    return "external-service"


def classify(repo, workflow_name, job_id, job_name, runs_on, secrets, services, container, uses, runs, evidence_text):
    subject = f"{workflow_name} {job_id} {job_name}"
    workflow_mutating = bool(CONTROL_MUTATION_RE.search(workflow_name) or MIGRATION_RE.search(workflow_name))
    job_mutating = bool(CONTROL_MUTATION_RE.search(f"{job_id} {job_name}"))
    job_schema_migration = bool(MIGRATION_RE.search(f"{job_id} {job_name}"))
    dynamic_runner = "${{" in runs_on or not runs_on
    explicit_verify = bool(VERIFY_RE.search(subject))

    migration_boundary_proven = bool(LOCAL_DATA_PLANE_RE.search(evidence_text) and EPHEMERAL_BOUNDARY_RE.search(evidence_text))
    if job_mutating or (job_schema_migration and not explicit_verify):
        return "no-go-excluded", "job performs release/deploy/control-plane mutation; only controlled CD evidence can revisit it"
    if job_schema_migration and not workflow_mutating and not migration_boundary_proven:
        return "conditional", "schema/data migration boundary needs local ephemeral isolation proof before shadow execution"
    if workflow_mutating and explicit_verify:
        return "conditional", "verification job is coupled to a mutation pipeline; extract artifact/input contract before shadow execution"
    if workflow_mutating:
        return "no-go-excluded", "workflow-level mutation or synchronization is outside ephemeral CI workload cutover"
    if dynamic_runner:
        return "review-gap", "runner shape is dynamic or missing, so pool/architecture cannot be mapped deterministically"
    if secrets:
        return "conditional", "requires least-privilege SecretRef bindings and proven secret isolation"
    if services or container:
        return "conditional", "requires service/container isolation proof in the selected isolation class"
    return "go-candidate", None


def resource_size(runs_on, workflow_name, job_name):
    text = f"{runs_on} {workflow_name} {job_name}".lower()
    if "heavy" in text or "perf" in text or "e2e" in text or "full-suite" in text:
        return "large"
    if "lint" in text or "policy" in text or "contract" in text or "validate" in text:
        return "small"
    return "standard"


def scan(repos_root):
    rows = []
    errors = []
    source_repositories = {}
    for repo, source in REPOS.items():
        checkout = source["checkout"]
        ref = source["ref_input"]
        repo_path = repos_root / checkout
        if not repo_path.exists():
            errors.append({"repo": repo, "checkout": checkout, "ref_input": ref, "error": "checkout missing"})
            continue
        try:
            remote_url = git(repo_path, "config", "--get", "remote.origin.url").strip()
            actual_repo = canonical_repo_from_remote(remote_url)
        except Exception as exc:
            errors.append({"repo": repo, "checkout": checkout, "ref_input": ref, "error": f"remote origin unreadable: {exc}"})
            continue
        if actual_repo != repo:
            errors.append({"repo": repo, "checkout": checkout, "ref_input": ref, "error": f"checkout remote is {actual_repo or remote_url!r}"})
            continue
        try:
            commit_sha = git(repo_path, "rev-parse", ref).strip()
            tree_sha = git(repo_path, "rev-parse", f"{ref}^{{tree}}").strip()
            paths = git(repo_path, "ls-tree", "-r", "--name-only", ref, ".github/workflows").splitlines()
        except Exception as exc:
            errors.append({"repo": repo, "checkout": checkout, "ref_input": ref, "error": str(exc)})
            continue
        source_repositories[repo] = {
            "checkout": checkout,
            "ref_input": ref,
            "commit_sha": commit_sha,
            "tree_sha": tree_sha,
        }
        for path in paths:
            if not path.endswith((".yml", ".yaml")):
                continue
            try:
                raw = git(repo_path, "show", f"{ref}:{path}")
                data = yaml.safe_load(raw) or {}
            except Exception as exc:
                errors.append({"repo": repo, "checkout": checkout, "ref_input": ref, "path": path, "error": str(exc)})
                continue
            jobs = data.get("jobs") or {}
            if not isinstance(jobs, dict):
                continue
            workflow_name = str(data.get("name") or Path(path).stem)
            for job_id, job in jobs.items():
                if not isinstance(job, dict):
                    continue
                steps = job.get("steps") or []
                uses = []
                runs = []
                secrets = set()
                for step in steps:
                    if not isinstance(step, dict):
                        continue
                    if step.get("uses"):
                        uses.append(str(step["uses"]))
                    if step.get("run"):
                        runs.append(str(step["run"]))
                for text in walk_strings(job):
                    secrets.update(SECRET_RE.findall(text))
                runs_on = compact(job.get("runs-on"))
                job_name = str(job.get("name") or job_id)
                services = job.get("services") or {}
                container = bool(job.get("container"))
                artifact = any("upload-artifact" in use or "download-artifact" in use for use in uses)
                cache = any("actions/cache" in use or "setup-node" in use or "setup-go" in use or "setup-python" in use for use in uses)
                lang = language(uses, runs)
                arch = "arm64" if "arm" in runs_on.lower() else "x64"
                size = resource_size(runs_on, workflow_name, job_name)
                evidence_text = " ".join(walk_strings(job))
                fit, gap = classify(repo, workflow_name, str(job_id), job_name, runs_on, sorted(secrets), services, container, uses, runs, evidence_text)
                timeout = job.get("timeout-minutes")
                estimated_units = int(timeout or 30) * 60
                secret_classes = sorted({secret_class(name) for name in secrets})
                entry = {
                    "repo": repo,
                    "source_ref_input": ref,
                    "source_commit_sha": commit_sha,
                    "source_tree_sha": tree_sha,
                    "workflow_path": path,
                    "workflow_name": workflow_name,
                    "job_id": str(job_id),
                    "job_name": job_name,
                    "runs_on": runs_on,
                    "needs": sorted(str(item) for item in (job.get("needs") or [])) if not isinstance(job.get("needs"), str) else [str(job.get("needs"))],
                    "language": lang,
                    "arch": arch,
                    "timeout_minutes": timeout,
                    "artifact": artifact,
                    "cache": cache,
                    "services": sorted(services) if isinstance(services, dict) else services,
                    "container": container,
                    "secret_classes": secret_classes,
                    "secret_ref_names": sorted(secrets),
                    "uses": uses,
                    "fit": fit,
                    "gap": gap,
                    "orchestrator_mapping": {
                        "pool_id": f"pool-ci-ephemeral-{arch}",
                        "profile_id": f"profile-ci-{lang}-{size}-{arch}",
                        "handoff_mode": "jit_ephemeral",
                        "isolation": "jit_ephemeral",
                        "artifact_mode": "artifact-contract-required" if artifact else "logs-only",
                        "cache_mode": "namespaced-cachestore-required" if cache else "no-cache",
                        "budget": {"rate_card_id": "rate-ci-seconds", "estimated_units": estimated_units},
                    },
                }
                rows.append(entry)
    return rows, errors, source_repositories


def main():
    parser = argparse.ArgumentParser(description="Build the CI-03 workload catalog evidence snapshot.")
    parser.add_argument("--repos-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    rows, errors, source_repositories = scan(args.repos_root)
    observed_counts = Counter(row["fit"] for row in rows)
    counts = {fit: observed_counts.get(fit, 0) for fit in ("conditional", "go-candidate", "no-go-excluded", "review-gap")}
    catalog = {
        "catalog_version": "ci03-o1-o3/v2",
        "scope": "evidence snapshot only; no runtime cutover, deployment, secret, DNS, Cloudflare, or host mutation",
        "source_repositories": source_repositories,
        "counts": dict(sorted(counts.items())),
        "workload_count": len(rows),
        "errors": errors,
        "workloads": rows,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(catalog, indent=2, sort_keys=True) + "\n")
    print(f"workloads={len(rows)} errors={len(errors)} counts={dict(sorted(counts.items()))}")
    if errors:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
