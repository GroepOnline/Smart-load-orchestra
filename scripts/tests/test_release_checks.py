"""Verify the release reader against the actual verification workflow."""
import ast
import http.client
import json
from pathlib import Path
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
        self.assertEqual(JOBS["verify-cluster-arm64"]["timeout-minutes"], 35)

    def test_verify_jobs_use_actions_go_cache_before_profile_resolution(self):
        for job_key in ("native-amd64", "native-arm64", "verify-cluster", "verify-cluster-arm64"):
            with self.subTest(job=job_key):
                steps = JOBS[job_key]["steps"]
                scope_idx = next(
                    i for i, s in enumerate(steps) if s.get("name") == "Scope Go caches to this runner"
                )
                disk_idx = next(
                    i for i, s in enumerate(steps) if s.get("name") == "Keep Go cache inside runner disk budget"
                )
                setup_go_idx = next(
                    i for i, s in enumerate(steps) if (s.get("uses") or "").startswith("actions/setup-go@")
                )
                resolve_idx = next(
                    i for i, s in enumerate(steps) if s.get("id") == "verify_profile"
                )
                self.assertLess(scope_idx, disk_idx)
                self.assertLess(disk_idx, setup_go_idx)
                self.assertLess(setup_go_idx, resolve_idx)
                self.assertIn('GOTMPDIR=$RUNNER_TEMP', steps[scope_idx]["run"])
                self.assertIn('TMPDIR=$RUNNER_TEMP', steps[scope_idx]["run"])
                self.assertEqual(steps[setup_go_idx].get("env", {}).get("GOTMPDIR"), "${{ runner.temp }}")
                self.assertEqual(steps[setup_go_idx].get("env", {}).get("TMPDIR"), "${{ runner.temp }}")
                self.assertTrue(steps[setup_go_idx]["with"].get("cache"))

    def test_native_arm64_skips_architecture_independent_checks(self):
        arm64_steps = JOBS["native-arm64"]["steps"]
        uses = [s.get("uses") or "" for s in arm64_steps]
        runs = "\n".join(s.get("run") or "" for s in arm64_steps)
        self.assertNotIn("./.github/actions/test-python", uses)
        self.assertNotIn("./.github/actions/install-tooling-linters", uses)
        self.assertIn("make build", runs)
        self.assertIn("make verify-unit-pbt-cov", runs)
        for skipped in ("verify-openapi", "verify-lint", "verify-security"):
            self.assertNotIn(skipped, runs)

        amd64_steps = JOBS["native-amd64"]["steps"]
        amd64_uses = [s.get("uses") or "" for s in amd64_steps]
        amd64_runs = "\n".join(s.get("run") or "" for s in amd64_steps)
        self.assertIn("./.github/actions/test-python", amd64_uses)
        self.assertIn("./.github/actions/install-tooling-linters", amd64_uses)
        for enforced in ("verify-openapi", "verify-lint", "verify-unit-pbt-cov", "verify-security"):
            self.assertIn(enforced, amd64_runs)

    def test_composite_actions_enable_actions_caches(self):
        linters = yaml.safe_load(
            (ROOT / ".github/actions/install-tooling-linters/action.yml").read_text()
        )
        cache_step = next(
            s for s in linters["runs"]["steps"] if (s.get("uses") or "").startswith("actions/cache@")
        )
        sha = cache_step["uses"].split("@", 1)[1]
        self.assertEqual(len(sha), 40)
        self.assertTrue(all(ch in "0123456789abcdef" for ch in sha))
        self.assertIn("runner.arch", cache_step["with"]["key"])
        self.assertIn("hashFiles('.github/actions/install-tooling-linters/action.yml')", cache_step["with"]["key"])

        test_python = yaml.safe_load(
            (ROOT / ".github/actions/test-python/action.yml").read_text()
        )
        setup_uv = next(
            s for s in test_python["runs"]["steps"] if (s.get("uses") or "").startswith("astral-sh/setup-uv@")
        )
        self.assertTrue(setup_uv["with"].get("enable-cache"))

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


class ReleaseWorkflowContract(unittest.TestCase):
    def setUp(self):
        self.workflow = yaml.safe_load((ROOT / ".github/workflows/release.yml").read_text())
        self.jobs = self.workflow["jobs"]

    def test_top_level_permissions_empty_and_jobs_split(self):
        self.assertEqual(self.workflow["permissions"], {})
        self.assertEqual(
            set(self.jobs.keys()),
            {"validate-and-build", "publish-github-release", "publish-oci-image"},
        )
        for job_id in ("validate-and-build", "publish-github-release"):
            with self.subTest(job=job_id):
                self.assertEqual(
                    self.jobs[job_id]["runs-on"],
                    {"group": "chefgroep-ci-ephemeral", "labels": "chefgroep-ci-oci"},
                )
        self.assertEqual(
            self.jobs["publish-oci-image"]["runs-on"],
            ["self-hosted", "Linux", "X64", "slo-cluster"],
        )

    def test_least_privilege_job_permissions_and_dependencies(self):
        validate = self.jobs["validate-and-build"]
        self.assertEqual(
            validate["permissions"],
            {"actions": "read", "checks": "read", "contents": "read"},
        )
        self.assertEqual(
            set(validate["outputs"].keys()),
            {"tag", "version", "target", "milestone_profile", "milestone_run_url"},
        )

        gh_pub = self.jobs["publish-github-release"]
        self.assertEqual(gh_pub["needs"], "validate-and-build")
        self.assertEqual(
            gh_pub["permissions"],
            {"contents": "write", "id-token": "write", "attestations": "write"},
        )
        self.assertNotIn("packages", gh_pub["permissions"])

        oci_pub = self.jobs["publish-oci-image"]
        self.assertEqual(oci_pub["needs"], "validate-and-build")
        self.assertEqual(
            oci_pub["permissions"],
            {
                "contents": "read",
                "packages": "write",
                "id-token": "write",
                "attestations": "write",
            },
        )

    def test_all_actions_are_full_sha_pinned(self):
        for job_id, job in self.jobs.items():
            for step in job["steps"]:
                uses = step.get("uses")
                if not uses:
                    continue
                with self.subTest(job=job_id, uses=uses):
                    self.assertIn("@", uses)
                    sha = uses.split("@", 1)[1]
                    self.assertEqual(len(sha), 40)
                    self.assertTrue(all(ch in "0123456789abcdef" for ch in sha))

    def test_publish_jobs_verify_checksums_and_attach_attestations(self):
        gh_steps = self.jobs["publish-github-release"]["steps"]
        self.assertTrue(
            any("sha256sum -c SHA256SUMS" in (step.get("run") or "") for step in gh_steps)
        )
        gh_attest = next(
            step
            for step in gh_steps
            if (step.get("uses") or "").startswith("actions/attest-build-provenance@")
        )
        subject_path = gh_attest["with"]["subject-path"]
        self.assertIn("_linux_amd64.tar.gz", subject_path)
        self.assertIn("_linux_arm64.tar.gz", subject_path)
        self.assertIn("SHA256SUMS", subject_path)

        oci_steps = self.jobs["publish-oci-image"]["steps"]
        build_step = next(step for step in oci_steps if step.get("id") == "oci_publish")
        run_script = build_step["run"]
        self.assertIn("--provenance=mode=max", run_script)
        self.assertIn("--sbom=true", run_script)
        self.assertIn("--metadata-file", run_script)
        oci_attest = next(
            step
            for step in oci_steps
            if (step.get("uses") or "").startswith("actions/attest-build-provenance@")
        )
        self.assertEqual(
            oci_attest.get("if"),
            "steps.oci_publish.outputs.built == 'true'",
        )
        self.assertIn("subject-name", oci_attest["with"])
        self.assertIn("subject-digest", oci_attest["with"])
