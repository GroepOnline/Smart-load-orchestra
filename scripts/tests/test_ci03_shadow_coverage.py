import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "tools" / "check-ci03-shadow-coverage.py"
COHORT = REPO / "docs" / "ci03" / "shadow-cohort.json"
FIXTURES = REPO / "docs" / "ci03" / "shadow-fixture"


class ShadowCoverageTest(unittest.TestCase):
    def run_check(self, incumbent, orchestrator):
        return subprocess.run(
            [
                "python3",
                str(SCRIPT),
                "--cohort",
                str(COHORT),
                "--incumbent",
                str(incumbent),
                "--orchestrator",
                str(orchestrator),
            ],
            cwd=REPO,
            capture_output=True,
            text=True,
        )

    def test_positive_fixture_has_full_required_gate_coverage(self):
        result = self.run_check(FIXTURES / "incumbent.jsonl", FIXTURES / "orchestrator.jsonl")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("coverage=100%", result.stdout)
        self.assertIn("live_branch_protection=not-verified", result.stdout)

    def test_missing_required_gate_fails_closed(self):
        tmp = Path(tempfile.mkdtemp(prefix="ci03-shadow-coverage-"))
        self.addCleanup(shutil.rmtree, tmp, ignore_errors=True)
        incumbent = tmp / "incumbent.jsonl"
        lines = (FIXTURES / "incumbent.jsonl").read_text().splitlines()
        incumbent.write_text("\n".join(lines[1:]) + "\n")
        result = self.run_check(incumbent, FIXTURES / "orchestrator.jsonl")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("misses required gates", result.stderr)


if __name__ == "__main__":
    unittest.main()
