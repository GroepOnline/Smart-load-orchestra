"""Contract tests for autonomous release tagging and artifact publication."""

import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import yaml


ROOT = Path(__file__).resolve().parents[2]
NEXT_SEMVER = ROOT / "tools/next-semver.py"
VALIDATE = [
    sys.executable,
    str(ROOT / "tools/validate-release-evidence.py"),
    "--target-sha",
    "candidate",
]
VERIFY_DOCUMENT = yaml.safe_load((ROOT / ".github/workflows/verify.yml").read_text())
VERIFY_JOBS = VERIFY_DOCUMENT["jobs"]
VERIFY_CHECKS = [
    VERIFY_JOBS[key]["name"] for key in [*VERIFY_JOBS["verify"]["needs"], "verify"]
]


def load_next_semver():
    spec = importlib.util.spec_from_file_location("next_semver", NEXT_SEMVER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def trigger_configuration(document):
    triggers = document.get("on", document.get(True))
    return triggers if isinstance(triggers, dict) else {}


class NextSemVerTests(unittest.TestCase):
    def setUp(self):
        self.semver = load_next_semver()

    def test_bumps_strip_inherited_prerelease_and_apply_explicit_override(self):
        stripped_cases = [
            ("v0.3.0-m4", ["fix: repair"], None, "v0.3.1"),
            ("v0.3.0-m4", ["feat: add capability"], None, "v0.4.0"),
            ("v0.3.0-m4", ["feat(core)!: replace API"], None, "v0.4.0"),
            ("v0.3.0-m4", ["chore: maintenance"], None, "v0.3.1"),
            (
                "v0.3.0-m4",
                ["fix: repair\n\nBREAKING CHANGE: drop old endpoint"],
                None,
                "v0.4.0",
            ),
            ("v1.2.3-rc.1", ["fix: repair"], None, "v1.2.4"),
            ("v1.2.3-rc.1", ["feat: add capability"], None, "v1.3.0"),
            ("v1.2.3", ["feat: add capability"], None, "v1.3.0"),
            ("v1.2.3", ["fix: repair"], None, "v1.2.4"),
            ("v1.2.3", ["feat!: replace API"], None, "v2.0.0"),
            ("v0.2.3", ["fix!: replace API"], None, "v0.3.0"),
            ("v0.3.0-m4+build.7", ["fix: repair"], None, "v0.3.1"),
            ("v0.3.0-m4+001", ["fix: repair"], None, "v0.3.1"),
            ("v0.3.0-0", ["fix: repair"], None, "v0.3.1"),
            ("v0.3.0-01a", ["fix: repair"], None, "v0.3.1"),
        ]
        override_cases = [
            ("v0.3.0-m4", ["fix: repair"], "m4", "v0.3.1-m4"),
            ("v0.3.0-m4", ["feat: add capability"], "m4", "v0.4.0-m4"),
            ("v0.3.0-m4", ["feat(core)!: replace API"], "m5", "v0.4.0-m5"),
            ("v0.3.0-m4+build.7", ["fix: repair"], "m5", "v0.3.1-m5"),
            ("v1.2.3-rc.1", ["fix: repair"], "rc.2", "v1.2.4-rc.2"),
        ]
        for latest, messages, override, expected in (*stripped_cases, *override_cases):
            with self.subTest(latest=latest, messages=messages, override=override):
                self.assertEqual(
                    self.semver.compute_next(latest, messages, override), expected
                )

    def test_conventional_commit_types_are_case_insensitive(self):
        cases = [
            ("v1.2.3", ["FEAT(api)!: replace API"], "v2.0.0"),
            ("v1.2.3", ["Feat: add capability"], "v1.3.0"),
            ("v1.2.3", ["FEAT(ui): add panel"], "v1.3.0"),
            ("v1.2.3", ["FIX: repair bug"], "v1.2.4"),
            ("v1.2.3", ["CHORE!: drop legacy config"], "v2.0.0"),
        ]
        for latest, messages, expected in cases:
            with self.subTest(messages=messages):
                self.assertEqual(self.semver.compute_next(latest, messages), expected)

    def test_breaking_change_words_only_in_subject_do_not_force_major(self):
        self.assertEqual(
            self.semver.compute_next(
                "v0.3.0-m4", ["docs: describe BREAKING CHANGE policy"], "m4"
            ),
            "v0.3.1-m4",
        )

    def test_breaking_change_quoted_in_body_does_not_force_major(self):
        non_breaking = [
            "docs: add example\n\nExample:\nBREAKING CHANGE: just an example",
            "docs: add example\nExample:\nBREAKING CHANGE: just an example",
            "docs: add example\nBREAKING CHANGE: quoted in body\n\nMore body text.",
            "docs: add example\n\nBREAKING CHANGE: quoted in body\n\nMore body text.",
            "docs: add example\n\nBREAKING CHANGE: quoted in body\n\nMore body text.\n\nSigned-off-by: Bob <bob@example.com>",
            "docs: add example\n\nHere is a sample:\nBREAKING-CHANGE: sample only",
            "fix: repair\n\nRefs #42\nNot a trailer line\nBREAKING CHANGE: not a footer",
            "fix: repair\n\nRefs #42\n  BREAKING CHANGE: indented continuation",
            "fix: repair\n\n  BREAKING CHANGE: indented first line",
            "fix: repair\n  BREAKING CHANGE: indented under subject",
        ]
        for msg in non_breaking:
            with self.subTest(msg=msg):
                self.assertEqual(
                    self.semver.compute_next("v1.2.3", [msg]),
                    "v1.2.4",
                )
        real_footers = [
            "fix: repair\nBREAKING CHANGE: drop old endpoint",
            "fix: repair\nBREAKING-CHANGE: drop old endpoint",
            "fix: repair\nRefs #42\nBREAKING CHANGE: drop old endpoint",
            "fix: repair\nBREAKING CHANGE: drop old endpoint\n\nSigned-off-by: Bob <bob@example.com>",
            "fix: repair\n\nBody text.\n\nBREAKING CHANGE: drop old endpoint",
            "fix: repair\n\nBody text.\n\nBREAKING-CHANGE: drop old endpoint",
            "fix: repair\n\nBody text.\n\nRefs #42\nBREAKING CHANGE: drop old endpoint",
            "fix: repair\n\nBREAKING CHANGE: drop old endpoint\nReviewed-by: Alice",
            "fix: repair\n\nBody text.\n\nBREAKING CHANGE: drop old endpoint\n\nCo-authored-by: Alice <alice@example.com>",
            "fix: repair\n\nBREAKING-CHANGE: drop old endpoint\n  with indented continuation\n\nSigned-off-by: Bob <bob@example.com>",
            "fix: repair\n\nBREAKING CHANGE: remove endpoint\nUse /v2 instead.",
            "fix: repair\n\nRefs #42\nBREAKING CHANGE: remove endpoint\nUse /v2 instead.\n\nSigned-off-by: Bob <bob@example.com>",
        ]
        for msg in real_footers:
            with self.subTest(msg=msg):
                self.assertEqual(
                    self.semver.compute_next("v1.2.3", [msg]),
                    "v2.0.0",
                )
        self.assertEqual(
            self.semver.compute_next(
                "v0.3.0-m4",
                ["fix: repair\n\nBREAKING CHANGE: remove endpoint\nUse /v2 instead."],
                "m4",
            ),
            "v0.4.0-m4",
        )

    def test_empty_or_non_conventional_history_is_safe(self):
        self.assertEqual(self.semver.compute_next("v0.3.0-m4", []), "")
        self.assertEqual(self.semver.compute_next("v0.3.0-m4", ["", "  "]), "")
        self.assertEqual(
            self.semver.compute_next("v0.3.0-m4", ["Merge pull request #1"], "m4"),
            "v0.3.1-m4",
        )

    def test_invalid_baseline_tag_fails_closed(self):
        invalid_tags = [
            "not-semver",
            "v1.2.3-01",
            "v1.2.3-00",
            "v1.2.3-rc.01",
            "v1.2.3-alpha.007",
        ]
        for bad_tag in invalid_tags:
            with self.subTest(tag=bad_tag):
                with self.assertRaises(ValueError):
                    self.semver.compute_next(bad_tag, ["fix: repair"])

    def test_cli_reads_subjects_and_full_messages(self):
        subject_result = subprocess.run(
            [
                sys.executable,
                str(NEXT_SEMVER),
                "--latest-tag",
                "v0.3.0-m4",
                "--prerelease",
                "m5",
            ],
            input="feat: add capability\n",
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(subject_result.returncode, 0, subject_result.stderr)
        self.assertEqual(subject_result.stdout.strip(), "v0.4.0-m5")

        stripped_result = subprocess.run(
            [sys.executable, str(NEXT_SEMVER), "--latest-tag", "v1.2.3-rc.1"],
            input="fix: repair\n",
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(stripped_result.returncode, 0, stripped_result.stderr)
        self.assertEqual(stripped_result.stdout.strip(), "v1.2.4")

        full_result = subprocess.run(
            [
                sys.executable,
                str(NEXT_SEMVER),
                "--latest-tag",
                "v0.3.0-m4",
                "--prerelease",
                "m4",
                "--full-messages",
            ],
            input="fix: repair\n\nBREAKING CHANGE: drop old endpoint\x00",
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(full_result.returncode, 0, full_result.stderr)
        self.assertEqual(full_result.stdout.strip(), "v0.4.0-m4")


class AutoTaggerWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.document = yaml.safe_load(
            (ROOT / ".github/workflows/auto-tag.yml").read_text()
        )
        self.job = self.document["jobs"]["auto-tag"]
        self.steps = {
            step["name"]: step for step in self.job["steps"] if "name" in step
        }
        self.compute = self.steps[
            "Validate verified main commit and compute next SemVer"
        ]["run"]
        self.publish = self.steps[
            "Create immutable annotated tag and dispatch release workflow"
        ]["run"]

    def test_shell_steps_are_syntactically_valid(self):
        for step in self.job["steps"]:
            if "run" not in step:
                continue
            with self.subTest(step=step.get("name", "unnamed")):
                with tempfile.NamedTemporaryFile("w", suffix=".sh") as handle:
                    handle.write(step["run"])
                    handle.flush()
                    result = subprocess.run(
                        ["bash", "-n", handle.name], capture_output=True, text=True
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)

    def test_triggers_and_permissions_are_scoped(self):
        triggers = trigger_configuration(self.document)
        workflow_run = triggers["workflow_run"]
        self.assertEqual(workflow_run["workflows"], ["Milestone verification"])
        self.assertEqual(workflow_run["types"], ["completed"])
        self.assertEqual(workflow_run["branches"], ["main"])
        dispatch = triggers["workflow_dispatch"]["inputs"]
        self.assertEqual(dispatch["dry_run"]["type"], "boolean")
        self.assertIs(dispatch["dry_run"]["default"], False)
        self.assertEqual(self.document["permissions"], {})
        self.assertEqual(
            self.job["permissions"],
            {
                "actions": "write",
                "checks": "read",
                "contents": "write",
                "packages": "read",
            },
        )
        self.assertEqual(
            self.document["concurrency"],
            {
                "group": "auto-tag-main",
                "cancel-in-progress": False,
            },
        )
        actionlint_cfg = yaml.safe_load((ROOT / ".github/actionlint.yaml").read_text())
        runner_labels = set(actionlint_cfg["self-hosted-runner"]["labels"])
        self.assertTrue(
            {"chefgroep-ci-oci", "chefgroep-ci-ephemeral"}.issubset(runner_labels)
        )

    def test_workflow_run_requires_successful_main_push_from_this_repository(self):
        condition = " ".join(self.job["if"].split())
        self.assertIn("github.event_name == 'workflow_dispatch'", condition)
        self.assertIn("github.event.workflow_run.conclusion == 'success'", condition)
        self.assertIn("github.event.workflow_run.event == 'push'", condition)
        self.assertIn("github.event.workflow_run.head_branch == 'main'", condition)
        self.assertIn(
            "github.event.workflow_run.head_repository.full_name == github.repository",
            condition,
        )

    def test_compute_step_fails_closed_on_evidence_and_derived_profile_suffix(self):
        self.assertIn(
            'git merge-base --is-ancestor "$target" origin/main', self.compute
        )
        self.assertNotIn("-m4", self.compute)
        self.assertNotIn("--expected-profile m4", self.compute)
        self.assertIn("VERIFY_PROFILE", self.compute)
        self.assertIn("GNUmakefile", self.compute)
        self.assertIn('"$next_tag" != *"$prerelease_suffix"', self.compute)
        self.assertIn(
            'tools/next-semver.py --latest-tag "$latest_tag" --prerelease "$expected_profile" --full-messages',
            self.compute,
        )
        self.assertNotIn("|| 'm4'", (ROOT / ".github/workflows/verify.yml").read_text())
        self.assertIn(
            "print-verify-profile", (ROOT / ".github/workflows/verify.yml").read_text()
        )
        self.assertIn(
            'validate-release-evidence.py --target-sha "$target" --check-runs',
            self.compute,
        )
        self.assertIn('--expected-profile "$expected_profile"', self.compute)
        self.assertIn('if [[ "$profile" != "$expected_profile" ]]; then', self.compute)
        self.assertIn(
            'gh run download "$run_id" --name milestone-evidence', self.compute
        )
        self.assertIn(
            'if git rev-parse --verify --quiet "refs/tags/$next_tag"', self.compute
        )
        self.assertIn(
            "git -c versionsort.suffix=- tag --merged \"$target\" --list 'v*' --sort=-v:refname | sed -n '1p'",
            self.compute,
        )
        self.assertNotIn("| head -n 1", self.compute)
        self.assertIn('} >> "$GITHUB_OUTPUT"', self.compute)

    def test_waits_bounded_for_pending_checks_and_rejects_failures(self):
        self.assertIn("deadline=$((SECONDS + 600))", self.compute)
        self.assertIn("sleep 15", self.compute)
        self.assertIn('module.VERIFY_CHECKS | {"Structural hygiene"}', self.compute)
        self.assertIn("terminal_failure", self.compute)
        self.assertIn("timed out waiting for required exact-head checks", self.compute)
        self.assertIn("A required check for $target failed", self.compute)
        self.assertIn(
            'if ! gh api --paginate "repos/$GITHUB_REPOSITORY/commits/$target/check-runs?per_page=100"',
            self.compute,
        )
        self.assertIn(
            "Transient GitHub API error polling check runs for $target", self.compute
        )

    def test_existing_tag_recovery_checks_assets_and_oci_before_skipping(self):
        self.assertIn("release_is_complete()", self.compute)
        self.assertIn('gh release view "$tag" --json assets', self.compute)
        self.assertIn("release not found|HTTP 404", self.compute)
        self.assertIn("return 2", self.compute)
        self.assertIn("chef-orchestrator_${version}_linux_amd64.tar.gz", self.compute)
        self.assertIn("chef-orchestrator_${version}_linux_arm64.tar.gz", self.compute)
        self.assertIn("SHA256SUMS", self.compute)
        self.assertIn(
            'GHCR_OWNER="$owner" IMAGE_VERSION="$image_version" python3 - <<\'PYEOF\'',
            self.compute,
        )
        self.assertIn('repo_path = f"{owner}/chef-relay"', self.compute)
        self.assertIn(
            'token_url = f"https://ghcr.io/token?scope=repository:{repo_path}:pull&service=ghcr.io"',
            self.compute,
        )
        self.assertIn(
            'for required_tag in (image_version, f"v{image_version}"):', self.compute
        )
        self.assertIn(
            'manifest_url = f"https://ghcr.io/v2/{repo_path}/manifests/{required_tag}"',
            self.compute,
        )
        self.assertIn("except urllib.error.HTTPError as exc:", self.compute)
        self.assertIn("if exc.code == 404:", self.compute)
        self.assertIn("sys.exit(2)", self.compute)
        self.assertIn("if missing_tags:", self.compute)
        self.assertIn('release_is_complete "$existing_tag" || release_rc=$?', self.compute)
        self.assertIn('elif [ "$release_rc" -ne 1 ]; then', self.compute)
        self.assertIn('tag_exists="true"', self.compute)
        self.assertIn("tag_exists=$tag_exists", self.compute)
        self.assertEqual(
            self.steps["Create immutable annotated tag and dispatch release workflow"][
                "env"
            ].get("TAG_EXISTS"),
            "${{ steps.compute.outputs.tag_exists }}",
        )
        self.assertIn('if [ "$TAG_EXISTS" = "true" ]; then', self.publish)
        self.assertIn("verify_tag_target", self.publish)
        self.assertIn(
            "preserving its identity and retrying release dispatch only", self.publish
        )
        self.assertIn(
            'gh workflow run release.yml --ref main -f "tag=$NEXT_TAG"', self.publish
        )

    def test_tagging_step_is_immutable_and_dispatches_release_workflow(self):
        self.assertIn(
            "steps.compute.outputs.skip != 'true'",
            self.steps["Create immutable annotated tag and dispatch release workflow"][
                "if"
            ],
        )
        self.assertIn(
            "inputs.dry_run != true",
            self.steps["Create immutable annotated tag and dispatch release workflow"][
                "if"
            ],
        )
        self.assertIn(
            'gh api "repos/$GITHUB_REPOSITORY/git/ref/tags/$NEXT_TAG"', self.publish
        )
        create_object = self.publish.index("repos/$GITHUB_REPOSITORY/git/tags")
        create_ref = self.publish.index("repos/$GITHUB_REPOSITORY/git/refs")
        dispatch = self.publish.index(
            'gh workflow run release.yml --ref main -f "tag=$NEXT_TAG"'
        )
        self.assertLess(create_object, create_ref)
        self.assertLess(create_ref, dispatch)

    def test_release_workflow_accepts_dispatched_tag_input_and_peels_annotated_tags(
        self,
    ):
        release = yaml.safe_load((ROOT / ".github/workflows/release.yml").read_text())
        dispatch = trigger_configuration(release)["workflow_dispatch"]["inputs"]["tag"]
        self.assertTrue(dispatch["required"])
        validate_steps = release["jobs"]["validate-and-build"]["steps"]
        self.assertEqual(validate_steps[0]["with"]["fetch-depth"], 0)
        self.assertIs(validate_steps[0]["with"]["persist-credentials"], False)
        validate = next(
            step
            for step in validate_steps
            if step.get("name") == "Validate immutable tag target"
        )
        self.assertEqual(
            validate["env"]["INPUT_TAG"], "${{ github.event.inputs.tag }}"
        )
        self.assertIn('tag="$INPUT_TAG"', validate["run"])
        self.assertIn('target="$(git rev-parse "$tag^{commit}")"', validate["run"])
        self.assertIn('} >> "$GITHUB_ENV"', validate["run"])
        publish_steps = release["jobs"]["publish-github-release"]["steps"]
        verify = next(
            step
            for step in publish_steps
            if step.get("name") == "Verify immutable tag before publishing"
        )
        self.assertIn(
            'tag_ref_json="$(gh api "repos/$GITHUB_REPOSITORY/git/ref/tags/$TAG")"',
            verify["run"],
        )
        self.assertIn('if [ "$tag_object_type" = "tag" ]; then', verify["run"])
        self.assertIn(
            'tag_object_sha="$(gh api "repos/$GITHUB_REPOSITORY/git/tags/$tag_object_sha" --jq \'.object.sha\')"',
            verify["run"],
        )
        self.assertIn('if [ "$tag_object_sha" != "$TARGET" ]; then', verify["run"])

    def _run_oci_publish_step(self, version, inspect_behavior, extra_tags=()):
        """Execute the real release.yml oci_publish script with a stubbed docker CLI."""
        release_doc = yaml.safe_load(
            (ROOT / ".github/workflows/release.yml").read_text()
        )
        publish_step = next(
            step
            for step in release_doc["jobs"]["publish-oci-image"]["steps"]
            if step.get("id") == "oci_publish"
        )
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            repo_dir = tmp_path / "repo"
            repo_dir.mkdir()
            git_env = {
                **os.environ,
                "GIT_AUTHOR_NAME": "Test",
                "GIT_AUTHOR_EMAIL": "test@example.com",
                "GIT_COMMITTER_NAME": "Test",
                "GIT_COMMITTER_EMAIL": "test@example.com",
            }
            subprocess.run(["git", "init", "-q"], cwd=repo_dir, env=git_env, check=True)
            (repo_dir / "README.md").write_text("stub\n")
            subprocess.run(["git", "add", "README.md"], cwd=repo_dir, env=git_env, check=True)
            subprocess.run(
                ["git", "commit", "-q", "-m", "init"],
                cwd=repo_dir,
                env=git_env,
                check=True,
            )
            target = subprocess.run(
                ["git", "rev-parse", "HEAD"],
                cwd=repo_dir,
                capture_output=True,
                text=True,
                check=True,
            ).stdout.strip()
            for tag_name in (f"v{version}", *extra_tags):
                subprocess.run(
                    ["git", "tag", tag_name, target],
                    cwd=repo_dir,
                    env=git_env,
                    check=True,
                )

            bin_dir = tmp_path / "bin"
            bin_dir.mkdir()
            calls_log = tmp_path / "docker-calls.jsonl"
            behavior_file = tmp_path / "inspect-behavior.json"
            behavior_file.write_text(json.dumps(inspect_behavior))
            runner_temp = tmp_path / "runner-temp"
            runner_temp.mkdir()
            github_output = tmp_path / "github-output"
            github_output.write_text("")

            docker_stub = bin_dir / "docker"
            docker_stub.write_text(
                "#!/usr/bin/env python3\n"
                "import json, os, sys\n"
                "args = sys.argv[1:]\n"
                "with open(os.environ['DOCKER_CALLS_LOG'], 'a', encoding='utf-8') as f:\n"
                "    f.write(json.dumps(args) + '\\n')\n"
                "if args[:2] == ['login', 'ghcr.io'] or args[:2] == ['logout', 'ghcr.io']:\n"
                "    sys.exit(0)\n"
                "if args[:2] == ['buildx', 'inspect']:\n"
                "    sys.exit(1)\n"
                "if args[:2] in (['buildx', 'create'], ['buildx', 'use'], ['buildx', 'rm']):\n"
                "    sys.exit(0)\n"
                "if args[:3] == ['buildx', 'imagetools', 'inspect']:\n"
                "    ref = args[3]\n"
                "    behavior = json.loads(open(os.environ['DOCKER_INSPECT_BEHAVIOR'], encoding='utf-8').read())\n"
                "    entry = behavior[ref]\n"
                "    if entry.get('rc', 0) != 0:\n"
                "        sys.stderr.write(entry.get('stderr', ''))\n"
                "        sys.exit(entry['rc'])\n"
                "    if '--format' in args:\n"
                "        sys.stdout.write(json.dumps(entry['digest']) + '\\n')\n"
                "    sys.exit(0)\n"
                "if args[:3] == ['buildx', 'imagetools', 'create']:\n"
                "    sys.exit(0)\n"
                "if args[:2] == ['buildx', 'build']:\n"
                "    meta_idx = args.index('--metadata-file') + 1\n"
                "    with open(args[meta_idx], 'w', encoding='utf-8') as mf:\n"
                "        json.dump({'containerimage.digest': 'sha256:freshbuild000000000000000000000000000000000000000000000000000000'}, mf)\n"
                "    sys.exit(0)\n"
                "sys.stderr.write(f'unexpected docker args: {args}\\n')\n"
                "sys.exit(99)\n"
            )
            docker_stub.chmod(0o755)

            env = {
                **os.environ,
                "PATH": f"{bin_dir}:{os.environ['PATH']}",
                "DOCKER_CALLS_LOG": str(calls_log),
                "DOCKER_INSPECT_BEHAVIOR": str(behavior_file),
                "RUNNER_TEMP": str(runner_temp),
                "GITHUB_OUTPUT": str(github_output),
                "GITHUB_RUN_ID": "42",
                "GITHUB_RUN_ATTEMPT": "1",
                "GH_TOKEN": "stub-token",
                "GITHUB_ACTOR": "release-bot",
                "GITHUB_REPOSITORY_OWNER": "GroepOnline",
                "TAG": f"v{version}",
                "VERSION": version,
                "TARGET": target,
            }
            result = subprocess.run(
                ["bash", "-euo", "pipefail", "-c", publish_step["run"]],
                cwd=repo_dir,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            calls = [
                json.loads(line)
                for line in calls_log.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            outputs = dict(
                line.split("=", 1)
                for line in github_output.read_text(encoding="utf-8").splitlines()
                if "=" in line
            )
            return result, calls, outputs

    def test_oci_attestation_gated_on_built_output_and_emits_built_false_on_reuse(self):
        release_doc = yaml.safe_load(
            (ROOT / ".github/workflows/release.yml").read_text()
        )
        oci_steps = release_doc["jobs"]["publish-oci-image"]["steps"]
        attest_step = next(
            step
            for step in oci_steps
            if step.get("name") == "Attest chef-relay OCI image"
        )
        self.assertEqual(
            attest_step.get("if"), "steps.oci_publish.outputs.built == 'true'"
        )

        image = "ghcr.io/groeponline/chef-relay"
        existing_digest = "sha256:existing00000000000000000000000000000000000000000000000000000000"

        # Fresh build: both version tags confirmed not found -> builds and emits built=true.
        res, calls, outputs = self._run_oci_publish_step(
            "1.2.3",
            {
                f"{image}:1.2.3": {"rc": 1, "stderr": "ERROR: manifest unknown\n"},
                f"{image}:v1.2.3": {"rc": 1, "stderr": "ERROR: 404 Not Found\n"},
            },
        )
        self.assertEqual(res.returncode, 0, res.stderr + res.stdout)
        self.assertEqual(outputs["built"], "true")
        self.assertEqual(outputs["image_name"], image)
        self.assertTrue(outputs["image_digest"].startswith("sha256:freshbuild"))
        build_calls = [c for c in calls if c[:2] == ["buildx", "build"]]
        self.assertEqual(len(build_calls), 1)
        self.assertIn(f"{image}:1.2.3", build_calls[0])
        self.assertIn(f"{image}:v1.2.3", build_calls[0])
        self.assertIn(f"{image}:latest", build_calls[0])

        # Full reuse: both version tags already exist -> skips build and emits built=false.
        res, calls, outputs = self._run_oci_publish_step(
            "1.2.3",
            {
                f"{image}:1.2.3": {"rc": 0, "digest": existing_digest},
                f"{image}:v1.2.3": {"rc": 0, "digest": existing_digest},
                f"{image}:latest": {"rc": 0, "digest": existing_digest},
            },
        )
        self.assertEqual(res.returncode, 0, res.stderr + res.stdout)
        self.assertEqual(outputs["built"], "false")
        self.assertEqual(outputs["image_digest"], existing_digest)
        self.assertEqual([c for c in calls if c[:2] == ["buildx", "build"]], [])
        self.assertEqual(
            [c for c in calls if c[:3] == ["buildx", "imagetools", "create"]], []
        )

    def test_oci_imagetools_inspect_fails_closed_on_transient_registry_or_auth_errors(
        self,
    ):
        image = "ghcr.io/groeponline/chef-relay"
        for err_msg in (
            "ERROR: 401 Unauthorized\n",
            "ERROR: 503 Service Unavailable\n",
            "ERROR: dial tcp: connection refused\n",
        ):
            with self.subTest(err_msg=err_msg.strip()):
                res, calls, outputs = self._run_oci_publish_step(
                    "1.2.3",
                    {
                        f"{image}:1.2.3": {"rc": 1, "stderr": err_msg},
                        f"{image}:v1.2.3": {"rc": 1, "stderr": "not found\n"},
                    },
                )
                self.assertNotEqual(res.returncode, 0)
                self.assertIn("failed to inspect OCI tag", res.stderr)
                self.assertEqual(outputs, {})
                self.assertEqual([c for c in calls if c[:2] == ["buildx", "build"]], [])
                self.assertEqual(
                    [c for c in calls if c[:3] == ["buildx", "imagetools", "create"]],
                    [],
                )

    def test_oci_partial_version_tag_mirrors_existing_digest_without_rebuilding(self):
        image = "ghcr.io/groeponline/chef-relay"
        existing_digest = "sha256:partial000000000000000000000000000000000000000000000000000000000"

        res, calls, outputs = self._run_oci_publish_step(
            "1.2.3",
            {
                f"{image}:1.2.3": {"rc": 0, "digest": existing_digest},
                f"{image}:v1.2.3": {"rc": 1, "stderr": "ERROR: manifest unknown\n"},
                f"{image}:latest": {"rc": 1, "stderr": "not found\n"},
            },
        )
        self.assertEqual(res.returncode, 0, res.stderr + res.stdout)
        self.assertEqual(outputs["built"], "false")
        self.assertEqual(outputs["image_name"], image)
        self.assertEqual(outputs["image_digest"], existing_digest)
        self.assertEqual([c for c in calls if c[:2] == ["buildx", "build"]], [])
        create_calls = [c for c in calls if c[:3] == ["buildx", "imagetools", "create"]]
        self.assertEqual(len(create_calls), 1)
        self.assertEqual(
            create_calls[0],
            [
                "buildx",
                "imagetools",
                "create",
                "-t",
                f"{image}:v1.2.3",
                "-t",
                f"{image}:latest",
                f"{image}@{existing_digest}",
            ],
        )

    def test_release_workflow_splits_oci_publish_to_slo_cluster_with_isolation(self):
        release_doc = yaml.safe_load(
            (ROOT / ".github/workflows/release.yml").read_text()
        )
        self.assertEqual(release_doc["permissions"], {})

        validate_job = release_doc["jobs"]["validate-and-build"]
        self.assertEqual(
            validate_job["permissions"],
            {
                "actions": "read",
                "checks": "read",
                "contents": "read",
            },
        )
        self.assertNotIn("packages", validate_job["permissions"])
        self.assertEqual(
            validate_job["outputs"],
            {
                "tag": "${{ steps.validate.outputs.tag }}",
                "version": "${{ steps.validate.outputs.version }}",
                "target": "${{ steps.validate.outputs.target }}",
                "milestone_profile": "${{ steps.validate.outputs.milestone_profile }}",
                "milestone_run_url": "${{ steps.validate.outputs.milestone_run_url }}",
            },
        )
        validate = next(
            step
            for step in validate_job["steps"]
            if step.get("name") == "Validate immutable tag target"
        )
        self.assertEqual(validate.get("id"), "validate")
        self.assertIn('} >> "$GITHUB_ENV"', validate["run"])
        self.assertIn('} >> "$GITHUB_OUTPUT"', validate["run"])

        publish_job = release_doc["jobs"]["publish-oci-image"]
        self.assertEqual(
            publish_job["name"], "Build and push multi-arch chef-relay OCI image"
        )
        self.assertEqual(publish_job["needs"], "validate-and-build")
        self.assertEqual(
            publish_job["runs-on"],
            ["self-hosted", "Linux", "X64", "slo-cluster"],
        )
        self.assertEqual(publish_job["timeout-minutes"], 20)
        self.assertEqual(
            publish_job["permissions"],
            {
                "contents": "read",
                "packages": "write",
                "id-token": "write",
                "attestations": "write",
            },
        )

        checkout = publish_job["steps"][0]
        self.assertEqual(
            checkout["uses"],
            "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1",
        )
        self.assertEqual(checkout["with"]["fetch-depth"], 0)
        self.assertIs(checkout["with"]["persist-credentials"], False)

        verify_docker = next(
            step
            for step in publish_job["steps"]
            if step.get("name") == "Verify native Docker daemon and buildx"
        )
        self.assertIn("docker info --format '{{.ServerVersion}}'", verify_docker["run"])
        self.assertIn("docker buildx version", verify_docker["run"])

        publish_step = next(
            step
            for step in publish_job["steps"]
            if step.get("name") == "Build and push multi-arch chef-relay OCI image"
        )
        self.assertEqual(
            publish_step["env"]["TAG"], "${{ needs.validate-and-build.outputs.tag }}"
        )
        self.assertEqual(
            publish_step["env"]["VERSION"], "${{ needs.validate-and-build.outputs.version }}"
        )
        self.assertEqual(
            publish_step["env"]["TARGET"], "${{ needs.validate-and-build.outputs.target }}"
        )
        publish_run = publish_step["run"]
        self.assertNotIn("${{", publish_run)
        self.assertIn('git checkout --detach "$TARGET"', publish_run)
        self.assertIn(
            'DOCKER_CONFIG="$(mktemp -d "${RUNNER_TEMP:-/tmp}/docker-config.XXXXXX")"',
            publish_run,
        )
        self.assertIn("export DOCKER_CONFIG", publish_run)
        self.assertIn(
            'builder="chef-relay-builder-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"',
            publish_run,
        )
        self.assertIn('docker buildx rm -f "$builder"', publish_run)
        self.assertIn("docker logout ghcr.io", publish_run)
        self.assertIn('rm -rf "$DOCKER_CONFIG"', publish_run)
        self.assertIn("trap cleanup EXIT", publish_run)

    def test_release_workflow_shell_steps_are_syntactically_valid(self):
        release_doc = yaml.safe_load(
            (ROOT / ".github/workflows/release.yml").read_text()
        )
        for job_id, job in release_doc["jobs"].items():
            for step in job["steps"]:
                if "run" not in step:
                    continue
                with self.subTest(job=job_id, step=step.get("name", "unnamed")):
                    self.assertNotIn("${{", step["run"])
                    with tempfile.NamedTemporaryFile("w", suffix=".sh") as handle:
                        handle.write(step["run"])
                        handle.flush()
                        result = subprocess.run(
                            ["bash", "-n", handle.name],
                            capture_output=True,
                            text=True,
                        )
                        self.assertEqual(result.returncode, 0, result.stderr)


class ReleaseEvidenceProfileTests(unittest.TestCase):
    def evidence(self, profile):
        return {
            "schema_version": 1,
            "profile": profile,
            "sha": "candidate",
            "run_id": 7,
            "required_checks": VERIFY_CHECKS,
        }

    def test_expected_m4_profile_rejects_lower_cumulative_profile(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "milestone-evidence.json"
            for profile, expected in (("m4", 0), ("m3", 1), ("m0", 1)):
                with self.subTest(profile=profile):
                    path.write_text(json.dumps(self.evidence(profile)))
                    result = subprocess.run(
                        [
                            *VALIDATE,
                            "--evidence",
                            path,
                            "--run-id",
                            "7",
                            "--expected-profile",
                            "m4",
                        ],
                        capture_output=True,
                        text=True,
                    )
                    self.assertEqual(result.returncode, expected, result.stderr)

    def test_workflow_profile_resolution_matches_validator_and_rejects_out_of_range(
        self,
    ):
        import re

        auto_tag_doc = yaml.safe_load(
            (ROOT / ".github/workflows/auto-tag.yml").read_text()
        )
        auto_tag_compute = next(
            step["run"]
            for step in auto_tag_doc["jobs"]["auto-tag"]["steps"]
            if step.get("name")
            == "Validate verified main commit and compute next SemVer"
        )
        verify_resolve = next(
            step["run"]
            for step in VERIFY_JOBS["native-amd64"]["steps"]
            if step.get("name") == "Resolve active milestone verification profile"
        )
        validator_spec = importlib.util.spec_from_file_location(
            "validate_release_evidence", ROOT / "tools/validate-release-evidence.py"
        )
        validator = importlib.util.module_from_spec(validator_spec)
        validator_spec.loader.exec_module(validator)

        auto_match = re.search(
            r'\[\[ ! "\$expected_profile" =~ (\^[^]]+\]\$) \]\]', auto_tag_compute
        )
        verify_match = re.search(
            r'\[\[ ! "\$profile" =~ (\^[^]]+\]\$) \]\]', verify_resolve
        )
        self.assertIsNotNone(auto_match, "auto-tag.yml profile regex missing")
        self.assertIsNotNone(verify_match, "verify.yml profile regex missing")
        auto_re = re.compile(auto_match.group(1))
        verify_re = re.compile(verify_match.group(1))

        # Bounded sweep across valid (m0..m4), reserved/out-of-range (m5..m12), and malformed profiles.
        candidates = [f"m{i}" for i in range(13)] + ["m04", "m40", "v4", ""]
        for candidate in candidates:
            expected_valid = candidate in {"m0", "m1", "m2", "m3", "m4"}
            with self.subTest(candidate=candidate):
                self.assertEqual(bool(validator.VALID_PROFILE_RE.fullmatch(candidate)), expected_valid)
                self.assertEqual(bool(auto_re.fullmatch(candidate)), expected_valid)
                self.assertEqual(bool(verify_re.fullmatch(candidate)), expected_valid)

        # Execute the real verify.yml resolution step and validator CLI on m4, m5, and m10.
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            github_env = tmp_path / "github_env"
            github_output = tmp_path / "github_output"
            evidence_path = tmp_path / "milestone-evidence.json"

            for profile, expected_rc in (("m4", 0), ("m5", 1), ("m10", 1)):
                with self.subTest(resolved_profile=profile):
                    github_env.write_text("")
                    github_output.write_text("")
                    env = {
                        **os.environ,
                        "INPUT_VERIFY_PROFILE": profile,
                        "GITHUB_ENV": str(github_env),
                        "GITHUB_OUTPUT": str(github_output),
                    }
                    res = subprocess.run(
                        ["bash", "-euo", "pipefail", "-c", verify_resolve],
                        cwd=ROOT,
                        env=env,
                        capture_output=True,
                        text=True,
                    )
                    self.assertEqual(res.returncode, expected_rc, res.stderr + res.stdout)

                    evidence_path.write_text(json.dumps(self.evidence(profile)))
                    val = subprocess.run(
                        [
                            *VALIDATE,
                            "--evidence",
                            evidence_path,
                            "--run-id",
                            "7",
                            "--expected-profile",
                            profile,
                        ],
                        capture_output=True,
                        text=True,
                    )
                    self.assertEqual(val.returncode, expected_rc, val.stderr)


class ReleaseArtifactContractTests(unittest.TestCase):
    def test_release_scripts_are_executable(self):
        for relative in (
            "tools/release-build.sh",
            "tools/release-notes.sh",
            "tools/next-semver.py",
            "tools/validate-release-evidence.py",
            "tools/check-tooling-hygiene.sh",
            "tools/ensure-gh.sh",
        ):
            with self.subTest(path=relative):
                self.assertTrue(os.access(ROOT / relative, os.X_OK))

    def test_tooling_hygiene_gate_passes(self):
        script = (ROOT / "tools/check-tooling-hygiene.sh").read_text()
        self.assertNotIn("mapfile", script)
        self.assertIn(".github/workflows/*.yaml", script)
        result = subprocess.run(
            ["bash", str(ROOT / "tools/check-tooling-hygiene.sh")],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)

    def test_tooling_hygiene_rejects_commented_and_flow_style_workflow_write_permissions(
        self,
    ):
        hygiene_script = ROOT / "tools/check-tooling-hygiene.sh"
        bad_workflows = {
            "commented.yaml": "name: Bad\non: push\npermissions: # comment\n  contents: write\njobs: {}\n",
            "flow.yml": "name: Bad\non: push\npermissions: { contents: write }\njobs: {}\n",
            "quoted_single.yml": "name: Bad\non: push\npermissions:\n  contents: 'write'\njobs: {}\n",
            "quoted_double.yaml": 'name: Bad\non: push\npermissions:\n  contents: "write"\njobs: {}\n',
            "flow_quoted.yml": "name: Bad\non: push\npermissions: { contents: 'write' }\njobs: {}\n",
            "write_all_quoted.yml": "name: Bad\non: push\npermissions: 'write-all'\njobs: {}\n",
            "quoted_key_write_all.yml": 'name: Bad\non: push\n"permissions": write-all\njobs: {}\n',
            "single_quoted_key_map.yaml": "name: Bad\non: push\n'permissions':\n  contents: write\njobs: {}\n",
        }
        for filename, content in bad_workflows.items():
            with self.subTest(filename=filename), tempfile.TemporaryDirectory() as tmp:
                repo = Path(tmp)
                subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
                wf_dir = repo / ".github/workflows"
                wf_dir.mkdir(parents=True)
                (wf_dir / filename).write_text(content)
                result = subprocess.run(
                    ["bash", str(hygiene_script)],
                    cwd=repo,
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("workflow-level write permissions", result.stderr)

        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
            (repo / "tools").mkdir(parents=True)
            (repo / "tools/next-semver.py").write_text('"""Stub."""\n')
            wf_dir = repo / ".github/workflows"
            wf_dir.mkdir(parents=True)
            (wf_dir / "job-scoped.yml").write_text(
                "name: Good\n"
                "on: push\n"
                "permissions: {}\n"
                "jobs:\n"
                "  release:\n"
                "    runs-on: ubuntu-latest\n"
                "    permissions:\n"
                "      contents: write\n"
                "    steps:\n"
                "      - run: echo ok\n"
            )
            result = subprocess.run(
                ["bash", str(hygiene_script)],
                cwd=repo,
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
            self.assertIn("OK: tooling hygiene", result.stdout)

    def test_tooling_hygiene_handles_deleted_tracked_script_and_missing_next_semver(
        self,
    ):
        hygiene_script = ROOT / "tools/check-tooling-hygiene.sh"
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
            wf_dir = repo / ".github/workflows"
            wf_dir.mkdir(parents=True)
            (wf_dir / "ci.yml").write_text(
                "name: CI\n"
                "on: push\n"
                "permissions: {}\n"
                "jobs:\n"
                "  check:\n"
                "    runs-on: ubuntu-latest\n"
                "    steps:\n"
                "      - run: echo ok\n"
            )
            (repo / "tools").mkdir(parents=True)
            (repo / "tools/next-semver.py").write_text('"""Stub."""\n')
            deleted_script = repo / "tools/deleted.sh"
            deleted_script.write_text("#!/usr/bin/env bash\necho ok\n")
            deleted_script.chmod(0o755)
            subprocess.run(["git", "add", "tools/deleted.sh"], cwd=repo, check=True)
            deleted_script.unlink()
            result = subprocess.run(
                ["bash", str(hygiene_script)],
                cwd=repo,
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
            self.assertIn("OK: tooling hygiene", result.stdout)

            (repo / "tools/next-semver.py").unlink()
            missing_result = subprocess.run(
                ["bash", str(hygiene_script)],
                cwd=repo,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(missing_result.returncode, 0)
            self.assertIn("FAIL: tools/next-semver.py is missing", missing_result.stderr)

    def test_tooling_hygiene_fails_closed_when_required_linters_are_missing(self):
        hygiene_script = ROOT / "tools/check-tooling-hygiene.sh"
        required_linters = ("ruff", "shellcheck", "actionlint")
        base_tools = ("bash", "git", "python3", "grep")
        for missing in required_linters:
            with self.subTest(missing=missing), tempfile.TemporaryDirectory() as tmp:
                repo = Path(tmp) / "repo"
                repo.mkdir()
                subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
                fake_bin = Path(tmp) / "bin"
                fake_bin.mkdir()
                for tool in (*base_tools, *(t for t in required_linters if t != missing)):
                    resolved = shutil.which(tool)
                    if resolved:
                        (fake_bin / tool).symlink_to(resolved)
                env = os.environ.copy()
                env["PATH"] = str(fake_bin)
                result = subprocess.run(
                    ["bash", str(hygiene_script)],
                    cwd=repo,
                    env=env,
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn("OK:", result.stdout)
                self.assertIn(f"FAIL: {missing} is required on PATH", result.stderr)

    def test_nightly_flaky_workflow_installs_tooling_linters_before_tests(self):
        workflow = yaml.safe_load(
            (ROOT / ".github/workflows/flaky-nightly.yml").read_text()
        )
        steps = workflow["jobs"]["flaky"]["steps"]
        uses_indices = {
            step["uses"]: idx for idx, step in enumerate(steps) if "uses" in step
        }
        sweep_idx = next(
            idx for idx, step in enumerate(steps) if step.get("id") == "sweep"
        )
        perf_idx = next(
            idx
            for idx, step in enumerate(steps)
            if "tools/test-perf-report.sh" in step.get("run", "")
        )
        for action in (
            "./.github/actions/test-python",
            "./.github/actions/install-tooling-linters",
        ):
            self.assertIn(action, uses_indices)
            self.assertLess(uses_indices[action], sweep_idx)
            self.assertLess(uses_indices[action], perf_idx)

    def test_release_build_ships_five_binaries_relay_config_and_checksums(self):
        script = (ROOT / "tools/release-build.sh").read_text()
        self.assertIn(
            "for bin in chef-server chef-runner chef-bridge chef-cli chef-relay; do",
            script,
        )
        self.assertIn('cp configs/relay.json "$pkgdir/configs/relay.json"', script)
        self.assertIn("chef-relay $version commit=$commit built=$build_date", script)
        self.assertIn("--config configs/relay.json", script)
        self.assertIn(
            'sha256sum chef-orchestrator_"$version"_linux_amd64.tar.gz '
            'chef-orchestrator_"$version"_linux_arm64.tar.gz > SHA256SUMS',
            script,
        )
        syntax = subprocess.run(
            ["bash", "-n", str(ROOT / "tools/release-build.sh")],
            capture_output=True,
            text=True,
        )
        self.assertEqual(syntax.returncode, 0, syntax.stderr)

    def test_release_notes_preserve_prerelease_detection_and_oci_reference(self):
        script = ROOT / "tools/release-notes.sh"
        self.assertEqual(
            subprocess.run(
                ["bash", "-n", str(script)], capture_output=True, text=True
            ).returncode,
            0,
        )
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
            subprocess.run(
                [
                    "git",
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.invalid",
                    "commit",
                    "-q",
                    "--allow-empty",
                    "-m",
                    "initial",
                ],
                cwd=repo,
                check=True,
            )
            artifacts = repo / "dist"
            artifacts.mkdir()
            (artifacts / "SHA256SUMS").write_text("abc  archive.tar.gz\n")
            env = os.environ.copy()
            env.pop("milestone_profile", None)
            env.pop("milestone_run_url", None)
            for version, prerelease in (
                ("0.3.0-m4+build.7", True),
                ("0.3.0+build.7", False),
                ("1.2.3+build-5", False),
                ("1.2.3-rc.1+build-5", True),
            ):
                with self.subTest(version=version):
                    output = repo / f"{version}.md"
                    result = subprocess.run(
                        ["bash", str(script), version, str(artifacts), str(output)],
                        cwd=repo,
                        env=env,
                        capture_output=True,
                        text=True,
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
                    notes = output.read_text()
                    self.assertEqual(
                        "This is a prerelease engineering milestone" in notes,
                        prerelease,
                    )
                    self.assertIn(
                        f"ghcr.io/groeponline/chef-relay:{version.replace('+', '_')}",
                        notes,
                    )


if __name__ == "__main__":
    unittest.main()
