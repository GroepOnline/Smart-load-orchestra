"""Verify the release reader against the actual verification workflow."""
import ast
import base64
import hashlib
import http.client
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import types
import unittest
import urllib.error

import yaml


ROOT = Path(__file__).resolve().parents[2]
VALIDATE = [sys.executable, ROOT / "tools/validate-release-evidence.py", "--target-sha", "candidate"]
JOBS = yaml.safe_load((ROOT / ".github/workflows/verify.yml").read_text())["jobs"]
CHECKS = [JOBS[key]["name"] for key in [*JOBS["verify"]["needs"], "verify"]]
PR_TRANSITION_TYPES = ["opened", "synchronize", "reopened", "ready_for_review", "converted_to_draft"]
DRAFT_GUARD = "${{ github.event_name != 'pull_request' || github.event.pull_request.draft == false }}"
PR_CANCELLATION = "${{ github.event_name == 'pull_request' }}"


def trigger_configuration(document):
    triggers = document.get("on", document.get(True))
    return triggers if isinstance(triggers, dict) else {}


class TriggerScopeContract(unittest.TestCase):
    def test_private_runner_pr_lanes_cover_draft_transitions(self):
        for workflow_name in ("hygiene.yml", "verify.yml"):
            with self.subTest(workflow=workflow_name):
                document = yaml.safe_load((ROOT / ".github/workflows" / workflow_name).read_text())
                pull_request = trigger_configuration(document).get("pull_request")
                self.assertIsInstance(pull_request, dict)
                self.assertEqual(pull_request.get("types"), PR_TRANSITION_TYPES)
                self.assertEqual(document["concurrency"]["cancel-in-progress"], PR_CANCELLATION)

    def test_hygiene_remains_terminal_on_draft_pull_requests(self):
        document = yaml.safe_load((ROOT / ".github/workflows/hygiene.yml").read_text())
        job = document["jobs"]["hygiene"]
        self.assertNotIn("if", job)
        first_step = job["steps"][0]
        self.assertEqual(first_step["name"], "Reject draft pull request")
        self.assertEqual(
            first_step["if"],
            "github.event_name == 'pull_request' && github.event.pull_request.draft == true",
        )
        self.assertEqual(
            first_step["run"].strip(),
            'echo "::error::draft PR is not admitted; ready_for_review reruns exact validation"\nexit 1',
        )
        self.assertEqual(job["steps"][1]["name"], "Checkout")

    def test_scheduled_candidates_probe_real_failures_before_possible_sentinels(self):
        document = yaml.safe_load((ROOT / ".github/workflows/error-to-insight.yml").read_text())
        collect = next(step for step in document["jobs"]["triage"]["steps"] if step.get("name") == "Collect error events")
        script = collect["run"]
        compile(script, "error-to-insight-collect.py", "exec")
        tree = ast.parse(script, filename="error-to-insight-collect.py")
        wanted = {"possible_sentinel_candidate", "prioritize_probe_candidates"}
        definitions = [
            node
            for node in tree.body
            if isinstance(node, ast.FunctionDef) and node.name in wanted
        ]
        self.assertEqual({node.name for node in definitions}, wanted)
        module = ast.fix_missing_locations(ast.Module(body=definitions, type_ignores=[]))
        namespace = {
            "sentinel_contract": types.SimpleNamespace(WORKFLOW_PATHS={
                "Milestone verification": ".github/workflows/verify.yml",
                "Hygiene Gates": ".github/workflows/hygiene.yml",
            })
        }
        exec(compile(module, "error-to-insight-collect.py", "exec"), namespace)
        candidates = [
            {"id": 1, "name": "Milestone verification", "event": "pull_request"},
            {"id": 2, "name": "Build", "event": "pull_request"},
            {"id": 3, "name": "Hygiene Gates", "event": "pull_request"},
            {"id": 4, "name": "Milestone verification", "event": "push"},
        ]
        self.assertEqual(
            [run["id"] for run in namespace["prioritize_probe_candidates"](candidates)],
            [2, 4, 1, 3],
        )

    def test_verify_cluster_job_names_are_exact(self):
        self.assertEqual(JOBS["verify-cluster"]["name"], "verify-cluster")
        self.assertEqual(JOBS["verify-cluster-arm64"]["name"], "verify-cluster (arm64)")

    def test_error_to_insight_jobs_fetch_failure_degrades_to_incomplete_evidence(self):
        document = yaml.safe_load((ROOT / ".github/workflows/error-to-insight.yml").read_text())
        collect = next(step for step in document["jobs"]["triage"]["steps"] if step.get("name") == "Collect error events")
        script = collect["run"]
        compile(script, "error-to-insight-collect.py", "exec")
        tree = ast.parse(script, filename="error-to-insight-collect.py")
        wanted = {"slim_step", "slim_job", "jobs_for"}
        definitions = [
            node
            for node in tree.body
            if isinstance(node, ast.FunctionDef) and node.name in wanted
        ]
        self.assertEqual({node.name for node in definitions}, wanted)
        module = ast.fix_missing_locations(ast.Module(body=definitions, type_ignores=[]))

        def fail_fetch(*_args):
            raise urllib.error.URLError("boom")

        namespace = {
            "repo": "o/r",
            "sentinel_contract": types.SimpleNamespace(fetch_jobs=fail_fetch),
            "os": types.SimpleNamespace(environ={"GH_TOKEN": "token"}),
            "http": http,
            "urllib": urllib,
            "subprocess": subprocess,
        }
        exec(compile(module, "error-to-insight-collect.py", "exec"), namespace)
        self.assertEqual(namespace["jobs_for"](123), ([], False))

    def test_verify_jobs_skip_draft_pull_requests_without_skipping_required_gates(self):
        for key in ("native-amd64", "native-arm64", "verify-cluster", "verify-cluster-arm64"):
            with self.subTest(job=key):
                self.assertEqual(JOBS[key].get("if"), DRAFT_GUARD)
        self.assertEqual(
            JOBS["upload-coverage-go"]["if"],
            "${{ (github.event_name != 'pull_request' || github.event.pull_request.draft == false) && !cancelled() && needs.native-amd64.result == 'success' && needs.native-amd64.outputs.coverage-artifact-id != '' && (github.event_name != 'pull_request' || github.event.pull_request.head.repo.full_name == github.repository) }}",
        )
        self.assertEqual(JOBS["verify"]["if"], "${{ !cancelled() }}")
        steps = JOBS["verify"]["steps"]
        self.assertEqual(steps[0]["name"], "Reject draft pull request")
        self.assertEqual(
            steps[0]["if"],
            "github.event_name == 'pull_request' && github.event.pull_request.draft == true",
        )
        self.assertEqual(steps[1]["name"], "Require both architectures and both cluster lanes")


class ReleaseChecks(unittest.TestCase):
    def setUp(self):
        self.runs = [
            dict(id=i, name=name, status="completed", conclusion="success",
                 app={"slug": "github-actions"}, head_sha="candidate")
            for i, name in enumerate([*CHECKS, "Structural hygiene"], 1)
        ]

    def check(self, runs):
        return subprocess.run([*VALIDATE, "--check-runs"], input="\n".join(map(json.dumps, runs)),
                              capture_output=True, text=True)

    def test_requires_each_job_on_the_target(self):
        self.assertIn("verify-cluster (arm64)", CHECKS)
        self.assertEqual(self.check(self.runs).returncode, 0)
        for run in self.runs:
            with self.subTest(name=run["name"]):
                others = [r for r in self.runs if r != run]
                result = self.check([*others, dict(run, head_sha="old"), dict(run, app={"slug": "other"})])
                self.assertEqual(result.returncode, 1)
                self.assertIn(run["name"], result.stderr)

    def test_newer_pending_or_failed_check_overrides_success(self):
        for status, conclusion in (("queued", None), ("completed", "failure"), ("completed", "skipped")):
            latest = dict(self.runs[0], id=999, status=status, conclusion=conclusion)
            self.assertEqual(self.check([latest, *self.runs]).returncode, 1)

    def test_milestone_requires_complete_job_list(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "evidence.json"
            for checks, expected in ((CHECKS, 0), (CHECKS[1:], 1), (None, 1)):
                path.write_text(json.dumps(dict(schema_version=1, sha="candidate", run_id=7,
                                                profile="m4", required_checks=checks)))
                result = subprocess.run([*VALIDATE, "--evidence", path, "--run-id", "7"], capture_output=True)
                self.assertEqual(result.returncode, expected, result.stderr)


class ReleaseWorkflowIsolationContract(unittest.TestCase):
    def setUp(self):
        self.workflow = yaml.safe_load((ROOT / ".github/workflows/release.yml").read_text())
        self.jobs = self.workflow["jobs"]

    def test_top_level_permissions_empty_and_jobs_isolated(self):
        self.assertEqual(self.workflow.get("permissions"), {})
        expected_permissions = {
            "validate-and-build": {"actions": "read", "checks": "read", "contents": "read"},
            "provenance-binaries": {"actions": "read", "contents": "write", "id-token": "write"},
            "publish-github-release": {"contents": "write"},
            "publish-oci-image": {"contents": "read", "packages": "write"},
            "provenance-oci": {"actions": "read", "id-token": "write", "packages": "write"},
        }
        self.assertEqual(set(self.jobs.keys()), set(expected_permissions.keys()))
        for job_id, job in self.jobs.items():
            with self.subTest(job=job_id):
                self.assertTrue(isinstance(job.get("name"), str) and job["name"].strip())
                perms = job.get("permissions", {})
                self.assertEqual(perms, expected_permissions[job_id])
                self.assertFalse(
                    perms.get("contents") == "write" and perms.get("packages") == "write",
                    f"job {job_id} must not hold both contents:write and packages:write",
                )

    def test_validate_and_build_is_read_only_and_exports_slsa_subjects(self):
        job = self.jobs["validate-and-build"]
        self.assertEqual(
            job["permissions"],
            {"actions": "read", "checks": "read", "contents": "read"},
        )
        self.assertEqual(
            job["outputs"],
            {
                "tag": "${{ steps.validate.outputs.tag }}",
                "version": "${{ steps.validate.outputs.version }}",
                "target": "${{ steps.validate.outputs.target }}",
                "base64-subjects": "${{ steps.subjects.outputs.base64-subjects }}",
            },
        )
        subjects_step = next(s for s in job["steps"] if s.get("name") == "Compute SLSA subjects")
        self.assertEqual(subjects_step.get("id"), "subjects")
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            dist_dir = tmp_path / "dist-release"
            dist_dir.mkdir()
            sums_body = (
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa  chef-orchestrator_0.1.0_linux_amd64.tar.gz\n"
                "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb  chef-orchestrator_0.1.0_linux_arm64.tar.gz\n"
            )
            (dist_dir / "SHA256SUMS").write_text(sums_body)
            gh_output = tmp_path / "github_output.txt"
            gh_output.touch()
            env = {**os.environ, "GITHUB_OUTPUT": str(gh_output)}
            result = subprocess.run(
                ["bash", "-c", subjects_step["run"]],
                cwd=tmp_path,
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            lines = [line for line in gh_output.read_text().splitlines() if line.startswith("base64-subjects=")]
            self.assertEqual(len(lines), 1, gh_output.read_text())
            encoded = lines[0].split("=", 1)[1]
            decoded = base64.b64decode(encoded).decode("utf-8")
            sums_sha = hashlib.sha256(sums_body.encode("utf-8")).hexdigest()
            self.assertEqual(decoded, f"{sums_body}{sums_sha}  SHA256SUMS\n")

    def test_publish_oci_image_tag_lookup_fails_closed_on_registry_errors(self):
        oci = self.jobs["publish-oci-image"]
        push_step = next(s for s in oci["steps"] if s.get("id") == "push")
        script = push_step["run"]
        start = script.index('for candidate in "${image}:${image_version}" "${image}:v${image_version}"; do')
        end = script.index("tags_list=", start)
        lookup_block = script[start:end]

        def run_lookup(mock_body):
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                mock_docker = tmp_path / "docker"
                mock_docker.write_text(f"#!/usr/bin/env bash\n{mock_body}\n")
                mock_docker.chmod(mock_docker.stat().st_mode | stat.S_IXUSR)
                harness = (
                    "set -euo pipefail\n"
                    'image="ghcr.io/groeponline/chef-relay"\n'
                    'image_version="1.2.3"\n'
                    "version_tags=()\n"
                    f"{lookup_block}\n"
                    'printf "%s\\n" "${version_tags[@]}"\n'
                )
                env = {**os.environ, "PATH": f"{tmp_path}:{os.environ.get('PATH', '')}"}
                return subprocess.run(["bash", "-c", harness], env=env, capture_output=True, text=True)

        existing = run_lookup("exit 0")
        self.assertEqual(existing.returncode, 0, existing.stderr)
        self.assertNotIn("-t", existing.stdout)

        missing = run_lookup('echo "ERROR: ghcr.io/groeponline/chef-relay:1.2.3: not found" >&2; exit 1')
        self.assertEqual(missing.returncode, 0, missing.stderr)
        self.assertIn("ghcr.io/groeponline/chef-relay:1.2.3", missing.stdout)
        self.assertIn("ghcr.io/groeponline/chef-relay:v1.2.3", missing.stdout)

        transient_err = run_lookup('echo "ERROR: 503 Service Unavailable" >&2; exit 1')
        self.assertNotEqual(transient_err.returncode, 0)
        self.assertIn("OCI registry lookup failed", transient_err.stderr)

    def test_slsa_reusable_generators_are_pinned_and_scoped(self):
        prov_bin = self.jobs["provenance-binaries"]
        self.assertEqual(prov_bin["needs"], ["validate-and-build"])
        self.assertEqual(
            prov_bin["permissions"],
            {"actions": "read", "contents": "write", "id-token": "write"},
        )
        self.assertEqual(
            prov_bin["uses"],
            "slsa-framework/slsa-github-generator/.github/workflows/generator_generic_slsa3.yml@v2.1.0",
        )
        self.assertEqual(prov_bin["with"]["provenance-name"], "multiple.intoto.jsonl")
        self.assertIs(prov_bin["with"]["upload-assets"], False)
        self.assertEqual(
            prov_bin["with"]["base64-subjects"],
            "${{ needs.validate-and-build.outputs.base64-subjects }}",
        )

        prov_oci = self.jobs["provenance-oci"]
        self.assertEqual(prov_oci["needs"], ["publish-oci-image"])
        self.assertEqual(
            prov_oci["permissions"],
            {"actions": "read", "id-token": "write", "packages": "write"},
        )
        self.assertEqual(
            prov_oci["uses"],
            "slsa-framework/slsa-github-generator/.github/workflows/generator_container_slsa3.yml@v2.1.0",
        )
        self.assertEqual(prov_oci["with"]["image"], "${{ needs.publish-oci-image.outputs.image }}")
        self.assertEqual(prov_oci["with"]["digest"], "${{ needs.publish-oci-image.outputs.digest }}")
        self.assertEqual(prov_oci["with"]["registry-username"], "${{ github.actor }}")
        self.assertEqual(prov_oci["secrets"]["registry-password"], "${{ secrets.GITHUB_TOKEN }}")

    def test_publish_jobs_preserve_verification_and_provenance_flags(self):
        gh_rel = self.jobs["publish-github-release"]
        self.assertEqual(gh_rel["needs"], ["validate-and-build", "provenance-binaries"])
        self.assertEqual(gh_rel["permissions"], {"contents": "write"})
        verify_step = next(
            s for s in gh_rel["steps"]
            if s.get("name") == "Verify local checksums and immutable tag before publishing"
        )
        self.assertIn("sha256sum -c SHA256SUMS", verify_step["run"])
        self.assertIn("multiple.intoto.jsonl", verify_step["run"])
        release_step = next(s for s in gh_rel["steps"] if s.get("name") == "Create or complete GitHub release")
        self.assertIn("dist-release/multiple.intoto.jsonl", release_step["run"])

        oci = self.jobs["publish-oci-image"]
        self.assertEqual(oci["needs"], ["validate-and-build", "publish-github-release"])
        self.assertEqual(oci["permissions"], {"contents": "read", "packages": "write"})
        self.assertEqual(set(oci["outputs"].keys()), {"image", "digest"})
        push_step = next(s for s in oci["steps"] if s.get("id") == "push")
        self.assertIn("--provenance=mode=max", push_step["run"])
        self.assertIn("--sbom=true", push_step["run"])
        self.assertIn("--metadata-file", push_step["run"])
        self.assertIn("containerimage.digest", push_step["run"])

