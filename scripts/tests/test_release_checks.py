"""Verify the release reader against the actual verification workflow."""

import ast
import http.client
import json
import subprocess
import sys
import tempfile
import types
import unittest
import urllib.error
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]
VALIDATE = [
    sys.executable,
    ROOT / "tools/validate-release-evidence.py",
    "--target-sha",
    "candidate",
]
JOBS = yaml.safe_load((ROOT / ".github/workflows/verify.yml").read_text())["jobs"]
CHECKS = [JOBS[key]["name"] for key in [*JOBS["verify"]["needs"], "verify"]]
PR_TRANSITION_TYPES = [
    "opened",
    "synchronize",
    "reopened",
    "ready_for_review",
    "converted_to_draft",
]
DRAFT_GUARD = "${{ github.event_name != 'pull_request' || github.event.pull_request.draft == false }}"
PR_CANCELLATION = "${{ github.event_name == 'pull_request' }}"


def trigger_configuration(document):
    triggers = document.get("on", document.get(True))
    return triggers if isinstance(triggers, dict) else {}


class TriggerScopeContract(unittest.TestCase):
    def test_private_runner_pr_lanes_cover_draft_transitions(self):
        for workflow_name in ("hygiene.yml", "verify.yml"):
            with self.subTest(workflow=workflow_name):
                document = yaml.safe_load(
                    (ROOT / ".github/workflows" / workflow_name).read_text()
                )
                pull_request = trigger_configuration(document).get("pull_request")
                self.assertIsInstance(pull_request, dict)
                assert isinstance(pull_request, dict)
                self.assertEqual(pull_request.get("types"), PR_TRANSITION_TYPES)
                self.assertEqual(
                    document["concurrency"]["cancel-in-progress"], PR_CANCELLATION
                )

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
        document = yaml.safe_load(
            (ROOT / ".github/workflows/error-to-insight.yml").read_text()
        )
        collect = next(
            step
            for step in document["jobs"]["triage"]["steps"]
            if step.get("name") == "Collect error events"
        )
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
        body: list[ast.stmt] = list(definitions)
        module = ast.fix_missing_locations(ast.Module(body=body, type_ignores=[]))
        namespace: dict[str, Any] = {
            "sentinel_contract": types.SimpleNamespace(
                WORKFLOW_PATHS={
                    "Milestone verification": ".github/workflows/verify.yml",
                    "Hygiene Gates": ".github/workflows/hygiene.yml",
                }
            )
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

    def test_arm64_static_checks_are_a_required_separate_budget(self):
        static = JOBS["native-arm64-static"]
        native = JOBS["native-arm64"]
        self.assertEqual(static["if"], DRAFT_GUARD)
        self.assertEqual(native["if"], DRAFT_GUARD)
        self.assertEqual(native["needs"], ["native-arm64-static"])
        self.assertEqual(static["runs-on"], native["runs-on"])
        self.assertEqual(static["env"], native["env"])
        self.assertEqual(static["timeout-minutes"], 25)
        self.assertEqual(native["timeout-minutes"], 25)
        self.assertEqual(native["name"], "verify (arm64)")
        self.assertIn("native-arm64", JOBS["verify"]["needs"])
        for job, commands, absent in (
            (
                static,
                ("make verify-openapi", "make verify-lint"),
                ("make build", "verify-unit-pbt-cov", "verify-security"),
            ),
            (
                native,
                ("make build", "make verify-unit-pbt-cov", "make verify-security"),
                ("verify-openapi", "verify-lint"),
            ),
        ):
            steps = job["steps"]
            runs = [step["run"] for step in steps if "run" in step]
            for command in commands:
                self.assertEqual(sum(run.strip().endswith(command) for run in runs), 1)
            for command in absent:
                self.assertFalse(any(command in run for run in runs))
            self.assertFalse(any("continue-on-error" in step for step in steps))
            self.assertFalse(
                any(
                    "if" in step
                    for step in steps
                    if any(
                        step.get("run", "").strip().endswith(command)
                        for command in commands
                    )
                )
            )

    def test_verify_cluster_job_names_are_exact(self):
        self.assertEqual(JOBS["verify-cluster"]["name"], "verify-cluster")
        self.assertEqual(JOBS["verify-cluster-arm64"]["name"], "verify-cluster (arm64)")

    def test_error_to_insight_jobs_fetch_failure_degrades_to_incomplete_evidence(self):
        document = yaml.safe_load(
            (ROOT / ".github/workflows/error-to-insight.yml").read_text()
        )
        collect = next(
            step
            for step in document["jobs"]["triage"]["steps"]
            if step.get("name") == "Collect error events"
        )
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
        body: list[ast.stmt] = list(definitions)
        module = ast.fix_missing_locations(ast.Module(body=body, type_ignores=[]))

        def fail_fetch(*_args):
            raise urllib.error.URLError("boom")

        namespace: dict[str, Any] = {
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
        for key in (
            "native-amd64",
            "native-arm64",
            "verify-cluster",
            "verify-cluster-arm64",
        ):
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
        self.assertEqual(
            steps[1]["name"], "Require both architectures and both cluster lanes"
        )

    def test_verify_disk_budget_defers_destructive_prune_when_sibling_lease_active(
        self,
    ):
        for job_key in (
            "native-amd64",
            "native-arm64",
            "verify-cluster",
            "verify-cluster-arm64",
        ):
            with self.subTest(job=job_key):
                step_names = [s.get("name") for s in JOBS[job_key]["steps"]]
                self.assertIn("Scope Go caches to shared host cache", step_names)
                self.assertIn("Release shared host cache lease", step_names)

        disk_step = next(
            s
            for s in JOBS["native-amd64"]["steps"]
            if s.get("name") == "Keep Go cache inside runner disk budget"
        )
        script = disk_step["run"]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cache_dir = root / "cache"
            (cache_dir / "go-build").mkdir(parents=True)
            (cache_dir / "uv-cache").mkdir(parents=True)
            (cache_dir / ".active-jobs").mkdir(parents=True)
            (cache_dir / "uv-cache" / "wheel.whl").write_text("wheel")
            own_lease = cache_dir / ".active-jobs" / "1-1-native-amd64.lease"
            sibling_lease = cache_dir / ".active-jobs" / "1-1-verify-cluster.lease"
            own_lease.write_text("1")
            sibling_lease.write_text("1")

            fake_bin = root / "bin"
            fake_bin.mkdir()
            go_log = root / "go.log"
            (fake_bin / "df").write_text(
                "#!/usr/bin/env bash\necho 'Filesystem 1M-blocks Used Available Capacity Mounted on'\necho '/dev/sda1 20000 11000 9000 55% /'\n"
            )
            (fake_bin / "df").chmod(0o755)
            (fake_bin / "go").write_text(
                f"#!/usr/bin/env bash\necho \"$*\" >> '{go_log}'\n"
            )
            (fake_bin / "go").chmod(0o755)

            env = {
                "PATH": f"{fake_bin}:/usr/bin:/bin",
                "SLO_SHARED_CACHE_DIR": str(cache_dir),
                "SLO_CACHE_LEASE_FILE": str(own_lease),
                "GOCACHE": str(cache_dir / "go-build"),
                "VERIFY_RUNNER_CACHE_BUDGET_MIB": "12288",
                "VERIFY_RUNNER_MIN_FREE_MIB": "8192",
            }
            res = subprocess.run(
                ["bash", "-euo", "pipefail", "-c", script],
                check=False,
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertFalse(
                go_log.exists(), "go clean must not run while a sibling lease is active"
            )
            self.assertTrue((cache_dir / "uv-cache" / "wheel.whl").exists())

            sibling_lease.unlink()
            res2 = subprocess.run(
                ["bash", "-euo", "pipefail", "-c", script],
                check=False,
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(res2.returncode, 0, res2.stderr)
            self.assertIn("clean -cache", go_log.read_text())

    def test_test_python_action_scopes_uv_cache_by_arch_with_shared_cache_dir(self):
        action = yaml.safe_load(
            (ROOT / ".github/actions/test-python/action.yml").read_text()
        )
        run_script = next(s["run"] for s in action["runs"]["steps"] if "run" in s)
        prefix = run_script.split('venv="$RUNNER_TEMP/tooling-venv"')[0]
        probe = prefix + '\necho "$UV_CACHE_DIR"\n'
        for shared_dir, expected_suffix in (
            ("/tmp/shared-cache", "/amd64/uv-cache"),
            ("/tmp/shared-cache/amd64", "/amd64/uv-cache"),
        ):
            with (
                self.subTest(shared_dir=shared_dir),
                tempfile.TemporaryDirectory() as tmp,
            ):
                fake_bin = Path(tmp) / "bin"
                fake_bin.mkdir()
                (fake_bin / "uname").write_text("#!/usr/bin/env bash\necho x86_64\n")
                (fake_bin / "uname").chmod(0o755)
                base = Path(tmp) / shared_dir.lstrip("/")
                env = {
                    "PATH": f"{fake_bin}:/usr/bin:/bin",
                    "RUNNER_ENVIRONMENT": "self-hosted",
                    "SLO_SHARED_CACHE_DIR": str(base),
                }
                res = subprocess.run(
                    ["bash", "-euo", "pipefail", "-c", probe],
                    check=False,
                    env=env,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(res.returncode, 0, res.stderr)
                out = res.stdout.strip()
                self.assertTrue(out.endswith(expected_suffix), out)
                self.assertNotIn("/amd64/amd64/", out)

    def test_install_tooling_linters_verifies_cached_archives_and_cleans_staged_files(
        self,
    ):
        action = yaml.safe_load(
            (ROOT / ".github/actions/install-tooling-linters/action.yml").read_text()
        )
        run_script = action["runs"]["steps"][0]["run"]
        self.assertIn("fetch_verified_archive", run_script)
        self.assertIn('bin_dir="${RUNNER_TEMP}/bin"', run_script)
        self.assertIn("trap cleanup EXIT", run_script)
        self.assertIn('rm -f "${staged_file}"', run_script)

        # Extract helper definitions and verify tampered cache rejection + EXIT cleanup.
        helpers_end = run_script.index("fetch_verified_archive \\")
        helpers = run_script[:helpers_end]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            runner_temp = root / "runner-temp"
            runner_temp.mkdir()
            shared = root / "shared"
            good_payload = root / "good.tar.gz"
            good_payload.write_bytes(b"trusted-archive-bytes")
            good_sha = subprocess.check_output(
                ["sha256sum", str(good_payload)], text=True
            ).split()[0]

            fake_bin = root / "bin"
            fake_bin.mkdir()
            curl_log = root / "curl.log"
            (fake_bin / "curl").write_text(
                f"#!/usr/bin/env bash\necho \"$*\" >> '{curl_log}'\n"
                f"while [ $# -gt 0 ]; do if [ \"$1\" = '-o' ]; then cp '{good_payload}' \"$2\"; exit 0; fi; shift; done\nexit 1\n"
            )
            (fake_bin / "curl").chmod(0o755)
            (fake_bin / "uname").write_text("#!/usr/bin/env bash\necho x86_64\n")
            (fake_bin / "uname").chmod(0o755)

            cache_name = f"tool_1.0_amd64_{good_sha}.tar.gz"
            cached_path = shared / "amd64" / "tooling-linters" / "archives" / cache_name
            cached_path.parent.mkdir(parents=True)
            cached_path.write_bytes(b"tampered-payload")

            probe = "\n".join(
                [
                    helpers,
                    f'fetch_verified_archive "https://example.invalid/tool.tar.gz" "{good_sha}" "{cache_name}" "${{tmpdir}}/out.tar.gz"',
                    f'fetch_verified_archive "https://example.invalid/tool.tar.gz" "{good_sha}" "{cache_name}" "${{tmpdir}}/out2.tar.gz"',
                    "",
                ]
            )
            env = {
                "PATH": f"{fake_bin}:/usr/bin:/bin",
                "RUNNER_ENVIRONMENT": "self-hosted",
                "RUNNER_TEMP": str(runner_temp),
                "SLO_SHARED_CACHE_DIR": str(shared),
            }
            res = subprocess.run(
                ["bash", "-euo", "pipefail", "-c", probe],
                check=False,
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            # First call must reject tampered cache and download; second call must hit verified cache.
            self.assertEqual(len(curl_log.read_text().strip().splitlines()), 1)
            self.assertEqual(cached_path.read_bytes(), b"trusted-archive-bytes")
            self.assertEqual(list(cached_path.parent.glob("*.tmp.*")), [])

    def test_verify_workflow_scopes_tmpdir_and_gotmpdir_to_runner_temp(self):
        verify = yaml.safe_load((ROOT / ".github/workflows/verify.yml").read_text())
        for job_name in (
            "native-amd64",
            "native-arm64",
            "verify-cluster",
            "verify-cluster-arm64",
        ):
            steps = verify["jobs"][job_name]["steps"]
            setup_go = next(
                s
                for s in steps
                if str(s.get("uses", "")).startswith("actions/setup-go@")
            )
            self.assertEqual(
                setup_go.get("env", {}).get("GOTMPDIR"), "${{ runner.temp }}"
            )
            self.assertEqual(
                setup_go.get("env", {}).get("TMPDIR"), "${{ runner.temp }}"
            )

            scope_step = next(
                s
                for s in steps
                if s.get("name") == "Scope Go caches to shared host cache"
            )
            self.assertIn('echo "GOTMPDIR=$RUNNER_TEMP"', scope_step["run"])
            self.assertIn('echo "TMPDIR=$RUNNER_TEMP"', scope_step["run"])

        for step_name in (
            "Build release binaries",
            "Run non-cluster verification phases",
            "Generate Cobertura coverage report",
        ):
            step = next(
                s
                for s in verify["jobs"]["native-amd64"]["steps"]
                if s.get("name") == step_name
            )
            self.assertEqual(step.get("env", {}).get("GOTMPDIR"), "${{ runner.temp }}")
            self.assertEqual(step.get("env", {}).get("TMPDIR"), "${{ runner.temp }}")

        cluster_step = next(
            s
            for s in verify["jobs"]["verify-cluster"]["steps"]
            if s.get("name") == "Run cumulative cluster integration (testcontainers)"
        )
        self.assertEqual(
            cluster_step.get("env", {}).get("GOTMPDIR"), "${{ runner.temp }}"
        )
        self.assertEqual(
            cluster_step.get("env", {}).get("TMPDIR"), "${{ runner.temp }}"
        )


class ReleaseChecks(unittest.TestCase):
    def setUp(self):
        self.runs = [
            dict(
                id=i,
                name=name,
                status="completed",
                conclusion="success",
                app={"slug": "github-actions"},
                head_sha="candidate",
            )
            for i, name in enumerate([*CHECKS, "Structural hygiene"], 1)
        ]

    def check(self, runs):
        return subprocess.run(
            [*VALIDATE, "--check-runs"],
            input="\n".join(map(json.dumps, runs)),
            capture_output=True,
            text=True,
        )

    def test_requires_each_job_on_the_target(self):
        self.assertIn("verify-cluster (arm64)", CHECKS)
        self.assertEqual(self.check(self.runs).returncode, 0)
        for run in self.runs:
            with self.subTest(name=run["name"]):
                others = [r for r in self.runs if r != run]
                result = self.check(
                    [
                        *others,
                        dict(run, head_sha="old"),
                        dict(run, app={"slug": "other"}),
                    ]
                )
                self.assertEqual(result.returncode, 1)
                self.assertIn(run["name"], result.stderr)

    def test_newer_pending_or_failed_check_overrides_success(self):
        for status, conclusion in (
            ("queued", None),
            ("completed", "failure"),
            ("completed", "skipped"),
        ):
            latest = dict(self.runs[0], id=999, status=status, conclusion=conclusion)
            self.assertEqual(self.check([latest, *self.runs]).returncode, 1)

    def test_milestone_requires_complete_job_list(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "evidence.json"
            for checks, expected in ((CHECKS, 0), (CHECKS[1:], 1), (None, 1)):
                path.write_text(
                    json.dumps(
                        dict(
                            schema_version=1,
                            sha="candidate",
                            run_id=7,
                            profile="m4",
                            required_checks=checks,
                        )
                    )
                )
                result = subprocess.run(
                    [*VALIDATE, "--evidence", path, "--run-id", "7"],
                    capture_output=True,
                )
                self.assertEqual(result.returncode, expected, result.stderr)


class ReleaseWorkflowContract(unittest.TestCase):
    def setUp(self):
        self.workflow = yaml.safe_load(
            (ROOT / ".github/workflows/release.yml").read_text()
        )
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
            any(
                "sha256sum -c SHA256SUMS" in (step.get("run") or "")
                for step in gh_steps
            )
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
