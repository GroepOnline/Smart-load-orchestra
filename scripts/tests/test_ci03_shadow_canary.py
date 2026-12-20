import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "tools" / "check-ci03-shadow-canary.py"
COHORT = REPO / "docs" / "ci03" / "shadow-cohort.json"
POLICY = REPO / "configs" / "canary" / "chefgroep-status.json"


class ShadowCanaryAlignmentTest(unittest.TestCase):
    def run_check(self, policy):
        return subprocess.run(
            [
                "python3",
                str(SCRIPT),
                "--cohort",
                str(COHORT),
                "--policy",
                str(policy),
            ],
            cwd=REPO,
            capture_output=True,
            text=True,
        )

    def mutate_policy(self, mutate):
        tmp = Path(tempfile.mkdtemp(prefix="ci03-shadow-canary-"))
        self.addCleanup(shutil.rmtree, tmp, ignore_errors=True)
        path = tmp / "policy.json"
        policy = json.loads(POLICY.read_text())
        mutate(policy)
        path.write_text(json.dumps(policy))
        return path

    def test_checked_in_policy_matches_shadow_cohort(self):
        result = self.run_check(POLICY)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("mode=shadow", result.stdout)
        self.assertIn("percent=10", result.stdout)

    def test_non_shadow_mode_fails_closed(self):
        policy = self.mutate_policy(
            lambda data: data.update({"dispatch_mode": "canary"})
        )
        result = self.run_check(policy)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("dispatch_mode must remain shadow", result.stderr)

    def test_label_drift_fails_closed(self):
        policy = self.mutate_policy(
            lambda data: data["selectors"][0].update({"labels": ["wrong-label"]})
        )
        result = self.run_check(policy)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("labels must exactly match", result.stderr)

    def test_workflow_drift_fails_closed(self):
        policy = self.mutate_policy(
            lambda data: data["selectors"][0].update({"workflows": ["Other CI"]})
        )
        result = self.run_check(policy)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("workflows must exactly contain", result.stderr)

    def test_job_drift_fails_closed(self):
        policy = self.mutate_policy(
            lambda data: data["selectors"][0].update({"jobs": ["test-build"]})
        )
        result = self.run_check(policy)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("jobs must exactly match", result.stderr)

    def test_schema_drift_fails_closed(self):
        policy = self.mutate_policy(lambda data: data.update({"schema_version": "1.0"}))
        result = self.run_check(policy)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("schema_version must be 1.1 or 1.2", result.stderr)

    def test_admission_requires_schema_1_2(self):
        def mutate(data):
            data["selectors"][0]["admission"] = {"tenant_id": "chefgroep"}

        policy = self.mutate_policy(mutate)
        result = self.run_check(policy)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("admission requires schema_version 1.2", result.stderr)

    def test_unknown_policy_field_fails_closed(self):
        policy = self.mutate_policy(lambda data: data.update({"unexpected": True}))
        result = self.run_check(policy)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unknown fields", result.stderr)

    def test_malformed_cohort_gate_fails_closed(self):
        tmp = Path(tempfile.mkdtemp(prefix="ci03-shadow-canary-cohort-"))
        self.addCleanup(shutil.rmtree, tmp, ignore_errors=True)
        cohort = json.loads(COHORT.read_text())
        cohort["required_gates"] = [{"job": "verify", "gate": None}]
        cohort_path = tmp / "cohort.json"
        cohort_path.write_text(json.dumps(cohort))
        policy = self.mutate_policy(
            lambda data: data["selectors"][0].update({"jobs": []})
        )
        result = subprocess.run(
            [
                "python3",
                str(SCRIPT),
                "--cohort",
                str(cohort_path),
                "--policy",
                str(policy),
            ],
            cwd=REPO,
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("must define a non-empty string gate", result.stderr)


if __name__ == "__main__":
    unittest.main()
