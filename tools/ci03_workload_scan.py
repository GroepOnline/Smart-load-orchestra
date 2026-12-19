#!/usr/bin/env python3
import argparse
import hashlib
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
EPHEMERAL_BOUNDARY_RE = re.compile(
    r"\b(rootless|disposable|ephemeral|fixture|test)\b", re.IGNORECASE
)
VERIFY_RE = re.compile(
    r"\b(ci|test|lint|validate|verify|scan|codeql|coverage|smoke|contract|quality|compat|proof|check)\b",
    re.IGNORECASE,
)
GITHUB_EXPRESSION_RE = re.compile(r"\$\{\{.*?\}\}", re.DOTALL)
CANONICAL_REPO_RE = re.compile(r"^GroepOnline/[^/\s]+$")
HOST_CAPABILITY_RE = re.compile(
    r"\b(docker|podman|buildah|sudo|cosign|sigstore)\b", re.IGNORECASE
)

REPOS = {
    "GroepOnline/.github": {"checkout": "-github", "ref_input": "origin/master"},
    "GroepOnline/ChefFactory": {"checkout": "ChefFactory", "ref_input": "origin/main"},
    "GroepOnline/Smart-load-orchestra": {
        "checkout": "Smart-load-orchestra",
        "ref_input": "origin/main",
    },
    "GroepOnline/chef-hub": {"checkout": "chef-hub", "ref_input": "origin/main"},
    "GroepOnline/chefbar": {"checkout": "chefbar", "ref_input": "origin/main"},
    "GroepOnline/chefgroep-auth": {
        "checkout": "chefgroep-auth",
        "ref_input": "origin/dev",
    },
    "GroepOnline/chefgroep-commander": {
        "checkout": "chefgroep-commander",
        "ref_input": "origin/main",
    },
    "GroepOnline/chefgroep-devin": {
        "checkout": "chefgroep-devin",
        "ref_input": "origin/main",
    },
    "GroepOnline/chefgroep-learnboard": {
        "checkout": "chefgroep-learnboard",
        "ref_input": "origin/main",
    },
    "GroepOnline/chefgroep-marketplace": {
        "checkout": "chefgroep-marketplace",
        "ref_input": "origin/main",
    },
    "GroepOnline/chefgroep.nl": {
        "checkout": "chefgroep-nl",
        "ref_input": "origin/main",
    },
    "GroepOnline/chefgroep-os": {
        "checkout": "chefgroep-os",
        "ref_input": "origin/main",
    },
    "GroepOnline/chefgroep-radio": {
        "checkout": "chefgroep-radio",
        "ref_input": "origin/main",
    },
    "GroepOnline/chefgroep-skills": {
        "checkout": "chefgroep-skills",
        "ref_input": "origin/main",
    },
    "GroepOnline/chefgroep-status": {
        "checkout": "chefgroep-status",
        "ref_input": "origin/main",
    },
    "GroepOnline/dreaming-sdk": {
        "checkout": "dreaming-sdk",
        "ref_input": "origin/main",
    },
    "GroepOnline/factory-config": {
        "checkout": "factory-config",
        "ref_input": "origin/main",
    },
    "GroepOnline/swarm-runtime": {
        "checkout": "swarm-runtime",
        "ref_input": "origin/main",
    },
    "GroepOnline/tailscale-gitops": {
        "checkout": "tailscale-gitops",
        "ref_input": "origin/main",
    },
    "GroepOnline/spoor": {"checkout": "spoor", "ref_input": "origin/main"},
    "GroepOnline/pi-agent-orchestrator": {
        "checkout": "pi-agent-orchestrator",
        "ref_input": "origin/main",
    },
}


def load_deployment_governance_repositories(repos_root):
    raw = git(
        repos_root / "ChefFactory",
        "show",
        REPOS["GroepOnline/ChefFactory"]["ref_input"]
        + ":catalog/repository-targets.yaml",
    )
    data = yaml.safe_load(raw) or {}
    targets = data.get("targets")
    if not isinstance(targets, list):
        raise ValueError("ChefFactory repository-targets.yaml has no targets list")
    repositories = set()
    for target in targets:
        if not isinstance(target, dict):
            continue
        repo = str(target.get("repository") or "")
        if not CANONICAL_REPO_RE.fullmatch(repo):
            raise ValueError(
                f"deployment governance target has non-canonical repository {repo!r}"
            )
        repositories.add(repo)
    if not repositories:
        raise ValueError("ChefFactory repository-targets.yaml has no repositories")
    return sorted(repositories)


def scan_inputs(repos_root):
    inputs = {repo: dict(source) for repo, source in REPOS.items()}
    try:
        required = load_deployment_governance_repositories(repos_root)
        error = None
    except Exception as exc:
        required = []
        error = {
            "repo": "GroepOnline/ChefFactory",
            "error": f"deployment governance coverage unreadable: {exc}",
        }
    for repo in required:
        if repo not in inputs:
            inputs[repo] = {
                "checkout": repo.split("/", 1)[1],
                "ref_input": "origin/main",
            }
    return inputs, error, required


def git(repo_path, *args):
    return subprocess.check_output(
        ["git", "-C", str(repo_path), *args], text=True, stderr=subprocess.DEVNULL
    )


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


RUNTIME_ORDER = ("go", "node", "bun", "python", "rust", "ops")


def version_key(value):
    parts = [int(part) for part in str(value).split(".")]
    return tuple(parts + [0] * (3 - len(parts)))


def highest_version(left, right):
    if not left:
        return right
    if not right:
        return left
    return left if version_key(left) >= version_key(right) else right


def add_runtime(entries, name, evidence, min_version=None):
    for entry in entries:
        if entry["runtime"] == name:
            if evidence not in entry["evidence"]:
                entry["evidence"].append(evidence)
            if min_version:
                entry["min_version"] = highest_version(
                    entry.get("min_version"), min_version
                )
            return entry
    entry = {"runtime": name, "evidence": [evidence]}
    if min_version:
        entry["min_version"] = min_version
    entries.append(entry)
    return entry


def base_toolchain(uses, runs):
    text = " ".join(uses + runs).lower()
    entries = []
    if "setup-go" in text:
        add_runtime(entries, "go", "workflow uses actions/setup-go")
    elif re.search(r"\bgo (test|build|vet|run)\b", text):
        add_runtime(entries, "go", "workflow run uses go")
    if "setup-node" in text:
        add_runtime(entries, "node", "workflow uses actions/setup-node")
    elif re.search(r"\b(npm|pnpm|node)\b", text):
        add_runtime(entries, "node", "workflow run uses node/npm/pnpm")
    if "setup-bun" in text:
        add_runtime(entries, "bun", "workflow uses oven-sh/setup-bun")
    elif re.search(r"\bbun\b", text):
        add_runtime(entries, "bun", "workflow run uses bun")
    if "setup-python" in text:
        add_runtime(entries, "python", "workflow uses actions/setup-python")
    elif re.search(r"\bpython(3)?\b", text):
        add_runtime(entries, "python", "workflow run uses python")
    if "setup-rust" in text or "cargo" in text:
        add_runtime(entries, "rust", "workflow uses rust/cargo")
    if not entries:
        add_runtime(
            entries,
            "ops",
            "workflow uses shell/ops steps without a detected language runtime",
        )
    order = {name: index for index, name in enumerate(RUNTIME_ORDER)}
    return sorted(entries, key=lambda entry: order[entry["runtime"]])


def language(uses, runs):
    return "+".join(entry["runtime"] for entry in base_toolchain(uses, runs))


def normalize_version(value):
    text = str(value or "").strip().lstrip("v")
    if re.fullmatch(r"[0-9]+(\.[0-9]+){0,2}", text):
        return text
    return ""


def read_repo_file(repo_path, ref, path):
    if repo_path is None or not path or path.startswith("/") or "${{" in path:
        return None
    parts = Path(path).parts
    if any(part in ("", ".", "..") for part in parts):
        return None
    try:
        return git(repo_path, "show", f"{ref}:{path}")
    except Exception:
        return None


def apply_setup_version_evidence(entries, steps, repo_path, ref):
    for step in steps:
        if not isinstance(step, dict) or not step.get("uses"):
            continue
        uses = str(step["uses"]).lower()
        with_config = step.get("with") or {}
        if not isinstance(with_config, dict):
            continue
        if "setup-node" in uses:
            version = normalize_version(with_config.get("node-version"))
            if version:
                add_runtime(entries, "node", f"node-version {version}", version)
            version_file = with_config.get("node-version-file")
            if version_file:
                raw = read_repo_file(repo_path, ref, str(version_file))
                file_version = normalize_version(raw or "")
                evidence = f"node-version-file {version_file}"
                if file_version:
                    evidence += f" ({file_version})"
                add_runtime(entries, "node", evidence, file_version)
        if "setup-go" in uses:
            version_file = with_config.get("go-version-file")
            if version_file:
                raw = read_repo_file(repo_path, ref, str(version_file))
                match = re.search(
                    r"^go\s+([0-9]+(?:\.[0-9]+){0,2})", raw or "", re.MULTILINE
                )
                evidence = f"go-version-file {version_file}"
                version = match.group(1) if match else ""
                if version:
                    evidence += f" ({version})"
                add_runtime(entries, "go", evidence, version)
        if "setup-python" in uses:
            version = normalize_version(with_config.get("python-version"))
            if version:
                add_runtime(entries, "python", f"python-version {version}", version)


def package_json_for_step(repo_path, ref, step):
    working_directory = str(step.get("working-directory") or "").strip("/")
    if "${{" in working_directory:
        return None, None
    package_path = (
        f"{working_directory}/package.json" if working_directory else "package.json"
    )
    raw = read_repo_file(repo_path, ref, package_path)
    if raw is None:
        return None, None
    try:
        return package_path, json.loads(raw)
    except json.JSONDecodeError:
        return package_path, None


def package_scripts(package):
    scripts = package.get("scripts") if isinstance(package, dict) else None
    return scripts if isinstance(scripts, dict) else {}


def package_vite_major(package):
    if not isinstance(package, dict):
        return 0
    versions = []
    for key in ("dependencies", "devDependencies"):
        deps = package.get(key) or {}
        if isinstance(deps, dict) and deps.get("vite"):
            versions.append(str(deps["vite"]))
    for version in versions:
        match = re.search(r"([0-9]+)(?:\.|$)", version)
        if match:
            return int(match.group(1))
    return 0


def apply_bun_package_evidence(entries, steps, repo_path, ref):
    for step in steps:
        if not isinstance(step, dict) or not step.get("run"):
            continue
        run = str(step["run"])
        if not re.search(r"\bbun\s+run\s+", run):
            continue
        package_path, package = package_json_for_step(repo_path, ref, step)
        if not isinstance(package, dict):
            continue
        scripts = package_scripts(package)
        invoked = re.findall(r"\bbun\s+run\s+([A-Za-z0-9:_-]+)", run)
        vite_node_evidence = False
        for script in invoked:
            body = str(scripts.get(script) or "")
            if re.search(r"(?<![A-Za-z0-9_-])node(?![A-Za-z0-9_-])", body):
                add_runtime(
                    entries, "node", f"{package_path} script {script} invokes node"
                )
            if re.search(r"\bvite\b", body):
                vite_node_evidence = True
        if vite_node_evidence:
            add_runtime(
                entries,
                "node",
                f"{package_path} script invokes vite bin with a node shebang",
            )
        node_entry = next(
            (entry for entry in entries if entry["runtime"] == "node"), None
        )
        if node_entry is not None and package_vite_major(package) >= 6:
            node_entry["min_version"] = highest_version(
                node_entry.get("min_version"), "20"
            )
            node_entry["evidence"].append(
                f"{package_path} uses Vite {package_vite_major(package)}; runtime floor is node 20"
            )


def detect_toolchain(uses, runs, steps, repo_path, ref):
    entries = base_toolchain(uses, runs)
    apply_setup_version_evidence(entries, steps, repo_path, ref)
    apply_bun_package_evidence(entries, steps, repo_path, ref)
    order = {name: index for index, name in enumerate(RUNTIME_ORDER)}
    entries = sorted(entries, key=lambda entry: order[entry["runtime"]])
    for entry in entries:
        entry["evidence"] = sorted(set(entry["evidence"]))
    return entries


def toolchain_language(toolchain):
    return "+".join(entry["runtime"] for entry in toolchain)


def write_permission_scopes(permissions):
    if isinstance(permissions, str):
        return ["write-all"] if permissions == "write-all" else []
    if not isinstance(permissions, dict):
        return []
    scopes = []
    for scope, level in permissions.items():
        if str(level).lower() not in ("read", "none"):
            scopes.append(str(scope))
    return sorted(scopes)


def host_capability_hits(uses, runs):
    hits = set()
    for text in uses + runs:
        hits.update(
            match.group(1).lower() for match in HOST_CAPABILITY_RE.finditer(text)
        )
    return sorted(hits)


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


def without_github_expressions(value):
    return GITHUB_EXPRESSION_RE.sub("", value)


def classify(
    repo,
    workflow_name,
    job_id,
    job_name,
    runs_on,
    secrets,
    services,
    container,
    uses,
    runs,
    evidence_text,
    write_permissions=None,
    host_capabilities=None,
    artifact=False,
    cache=False,
):
    subject = without_github_expressions(f"{workflow_name} {job_id} {job_name}")
    workflow_mutating = bool(
        CONTROL_MUTATION_RE.search(workflow_name) or MIGRATION_RE.search(workflow_name)
    )
    job_subject = without_github_expressions(f"{job_id} {job_name}")
    job_mutating = bool(CONTROL_MUTATION_RE.search(job_subject))
    job_schema_migration = bool(MIGRATION_RE.search(job_subject))
    dynamic_runner = "${{" in runs_on or not runs_on
    explicit_verify = bool(VERIFY_RE.search(subject))
    write_permissions = write_permissions or []
    host_capabilities = host_capabilities or []

    migration_boundary_proven = bool(
        LOCAL_DATA_PLANE_RE.search(evidence_text)
        and EPHEMERAL_BOUNDARY_RE.search(evidence_text)
    )
    if job_mutating or (job_schema_migration and not explicit_verify):
        return (
            "no-go-excluded",
            "job performs release/deploy/control-plane mutation; only controlled CD evidence can revisit it",
        )
    if job_schema_migration and not workflow_mutating and not migration_boundary_proven:
        return (
            "conditional",
            "schema/data migration boundary needs local ephemeral isolation proof before shadow execution",
        )
    if workflow_mutating and explicit_verify:
        return (
            "conditional",
            "verification job is coupled to a mutation pipeline; extract artifact/input contract before shadow execution",
        )
    if workflow_mutating:
        return (
            "no-go-excluded",
            "workflow-level mutation or synchronization is outside ephemeral CI workload cutover",
        )
    if write_permissions:
        return "conditional", "job requires GitHub write permissions (" + ",".join(
            write_permissions
        ) + "); trust/capability gate must prove scoped execution"
    if host_capabilities:
        return "conditional", "job requires host/provenance capabilities (" + ",".join(
            host_capabilities
        ) + "); trust/capability gate must prove isolation"
    if dynamic_runner:
        return (
            "review-gap",
            "runner shape is dynamic or missing, so pool/architecture cannot be mapped deterministically",
        )
    if secrets:
        return (
            "conditional",
            "requires least-privilege SecretRef bindings and proven secret isolation",
        )
    if services or container:
        return (
            "conditional",
            "requires service/container isolation proof in the selected isolation class",
        )
    artifact_cache_gap = artifact_or_cache_gap(artifact, cache)
    if artifact_cache_gap:
        return "conditional", artifact_cache_gap
    return "go-candidate", None


def artifact_or_cache_gap(artifact, cache):
    requirements = []
    if artifact:
        requirements.append(
            "uses GitHub Actions artifact upload/download; artifact contract must prove name, hash, size, retention and log completeness before shadow execution"
        )
    if cache:
        requirements.append(
            "uses dependency/build cache; namespaced CacheStore isolation for tenant, repo, workflow and architecture must be proven before shadow execution"
        )
    return "; ".join(requirements)


def resource_size(runs_on, workflow_name, job_name):
    text = f"{runs_on} {workflow_name} {job_name}".lower()
    if "heavy" in text or "perf" in text or "e2e" in text or "full-suite" in text:
        return "large"
    if "lint" in text or "policy" in text or "contract" in text or "validate" in text:
        return "small"
    return "standard"


def job_step_fields(steps):
    uses = []
    runs = []
    for step in steps:
        if not isinstance(step, dict):
            continue
        if step.get("uses"):
            uses.append(str(step["uses"]))
        if step.get("run"):
            runs.append(str(step["run"]))
    return uses, runs


def build_workload_row(
    repo,
    ref,
    commit_sha,
    tree_sha,
    path,
    workflow_name,
    job_id,
    job,
    repo_path=None,
    workflow_permissions=None,
):
    if not isinstance(job, dict):
        return None
    steps = job.get("steps") or []
    uses, runs = job_step_fields(steps)
    secrets = set()
    for text in walk_strings(job):
        secrets.update(SECRET_RE.findall(text))
    runs_on = compact(job.get("runs-on"))
    job_name = str(job.get("name") or job_id)
    services = job.get("services") or {}
    container = bool(job.get("container"))
    artifact = any(
        "upload-artifact" in use or "download-artifact" in use for use in uses
    )
    cache = any(
        "actions/cache" in use
        or "setup-node" in use
        or "setup-go" in use
        or "setup-python" in use
        for use in uses
    )
    toolchain = detect_toolchain(uses, runs, steps, repo_path, ref)
    lang = toolchain_language(toolchain)
    arch = "arm64" if "arm" in runs_on.lower() else "x64"
    size = resource_size(runs_on, workflow_name, job_name)
    evidence_text = " ".join(walk_strings(job))
    # Conservative union: job-level permissions can narrow GitHub token access in
    # some configurations, but this catalog is a trust pre-filter and must not
    # rely on narrowing semantics when either layer grants a write scope.
    write_permissions = sorted(
        set(write_permission_scopes(workflow_permissions))
        | set(write_permission_scopes(job.get("permissions")))
    )
    host_capabilities = host_capability_hits(uses, runs)
    fit, gap = classify(
        repo,
        workflow_name,
        str(job_id),
        job_name,
        runs_on,
        sorted(secrets),
        services,
        container,
        uses,
        runs,
        evidence_text,
        write_permissions,
        host_capabilities,
        artifact=artifact,
        cache=cache,
    )
    timeout = job.get("timeout-minutes")
    estimated_units = int(timeout or 30) * 60
    secret_classes = sorted({secret_class(name) for name in secrets})
    return {
        "repo": repo,
        "source_ref_input": ref,
        "source_commit_sha": commit_sha,
        "source_tree_sha": tree_sha,
        "workflow_path": path,
        "workflow_name": workflow_name,
        "job_id": str(job_id),
        "job_name": job_name,
        "runs_on": runs_on,
        "needs": sorted(str(item) for item in (job.get("needs") or []))
        if not isinstance(job.get("needs"), str)
        else [str(job.get("needs"))],
        "language": lang,
        "toolchain": toolchain,
        "arch": arch,
        "timeout_minutes": timeout,
        "artifact": artifact,
        "cache": cache,
        "services": sorted(services) if isinstance(services, dict) else services,
        "container": container,
        "write_permissions": write_permissions,
        "host_capabilities": host_capabilities,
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
            "budget": {
                "rate_card_id": "rate-ci-seconds",
                "estimated_units": estimated_units,
            },
        },
    }


def scan(repos_root):
    rows = []
    errors = []
    source_repositories = {}
    inputs, coverage_error, required_source_repositories = scan_inputs(repos_root)
    if coverage_error is not None:
        errors.append(coverage_error)
    for repo, source in inputs.items():
        checkout = source["checkout"]
        ref = source["ref_input"]
        repo_path = repos_root / checkout
        if not repo_path.exists():
            errors.append(
                {
                    "repo": repo,
                    "checkout": checkout,
                    "ref_input": ref,
                    "error": "checkout missing",
                }
            )
            continue
        try:
            remote_url = git(repo_path, "config", "--get", "remote.origin.url").strip()
            actual_repo = canonical_repo_from_remote(remote_url)
        except Exception as exc:
            errors.append(
                {
                    "repo": repo,
                    "checkout": checkout,
                    "ref_input": ref,
                    "error": f"remote origin unreadable: {exc}",
                }
            )
            continue
        if actual_repo != repo:
            errors.append(
                {
                    "repo": repo,
                    "checkout": checkout,
                    "ref_input": ref,
                    "error": f"checkout remote is {actual_repo or remote_url!r}",
                }
            )
            continue
        try:
            commit_sha = git(repo_path, "rev-parse", ref).strip()
            tree_sha = git(repo_path, "rev-parse", f"{ref}^{{tree}}").strip()
            paths = git(
                repo_path, "ls-tree", "-r", "--name-only", ref, ".github/workflows"
            ).splitlines()
        except Exception as exc:
            errors.append(
                {
                    "repo": repo,
                    "checkout": checkout,
                    "ref_input": ref,
                    "error": str(exc),
                }
            )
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
                errors.append(
                    {
                        "repo": repo,
                        "checkout": checkout,
                        "ref_input": ref,
                        "path": path,
                        "error": str(exc),
                    }
                )
                continue
            jobs = data.get("jobs") or {}
            if not isinstance(jobs, dict):
                continue
            workflow_name = str(data.get("name") or Path(path).stem)
            for job_id, job in jobs.items():
                entry = build_workload_row(
                    repo,
                    ref,
                    commit_sha,
                    tree_sha,
                    path,
                    workflow_name,
                    job_id,
                    job,
                    repo_path,
                    data.get("permissions"),
                )
                if entry is not None:
                    rows.append(entry)
    return rows, errors, source_repositories, required_source_repositories


def write_sharded_catalog(catalog, output):
    rows = catalog["workloads"]
    shard_limit = 200
    shards = []
    output.parent.mkdir(parents=True, exist_ok=True)
    for index in range(0, len(rows), shard_limit):
        shard_rows = rows[index : index + shard_limit]
        shard_number = index // shard_limit + 1
        shard_name = f"{output.stem}.workloads-{shard_number:04d}.json"
        payload = json.dumps(shard_rows, indent=2, sort_keys=True).encode() + b"\n"
        (output.parent / shard_name).write_bytes(payload)
        shards.append(
            {
                "path": shard_name,
                "workload_count": len(shard_rows),
                "sha256": hashlib.sha256(payload).hexdigest(),
            }
        )
    manifest = {key: value for key, value in catalog.items() if key != "workloads"}
    manifest["workload_shards"] = shards
    output.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")


def main():
    parser = argparse.ArgumentParser(
        description="Build the CI-03 workload catalog evidence snapshot."
    )
    parser.add_argument("--repos-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    rows, errors, source_repositories, required_source_repositories = scan(
        args.repos_root
    )
    observed_counts = Counter(row["fit"] for row in rows)
    counts = {
        fit: observed_counts.get(fit, 0)
        for fit in ("conditional", "go-candidate", "no-go-excluded", "review-gap")
    }
    catalog = {
        "catalog_version": "ci03-o1-o3/v3",
        "scope": "evidence snapshot only; no runtime cutover, deployment, secret, DNS, Cloudflare, or host mutation",
        "admission_semantics": {
            "catalog_role": "workload_inventory_only",
            "runtime_authority": "ci-runners exact-head workflow trust/capability classification",
            "required_contract": "READ_ONLY_EXACT_WORKFLOW_CLASSIFICATION_NO_ADMISSION",
            "event_semantics_duplicated": False,
        },
        "required_source_repositories": required_source_repositories,
        "source_repositories": source_repositories,
        "counts": dict(sorted(counts.items())),
        "workload_count": len(rows),
        "errors": errors,
        "workloads": rows,
    }
    write_sharded_catalog(catalog, args.output)
    print(
        f"workloads={len(rows)} errors={len(errors)} counts={dict(sorted(counts.items()))}"
    )
    if errors:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
