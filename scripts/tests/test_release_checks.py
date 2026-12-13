"""Verify the release reader against the actual verification workflow."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import yaml


ROOT = Path(__file__).resolve().parents[2]
VALIDATE = [sys.executable, ROOT / "tools/validate-release-evidence.py", "--target-sha", "candidate"]
JOBS = yaml.safe_load((ROOT / ".github/workflows/verify.yml").read_text())["jobs"]
CHECKS = [JOBS[key]["name"] for key in [*JOBS["verify"]["needs"], "verify"]]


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
