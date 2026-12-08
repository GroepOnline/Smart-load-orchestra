import importlib.util
import subprocess
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCANNER_PATH = REPO / "tools" / "ci03_workload_scan.py"
CHECKER = REPO / "tools" / "check-ci03-catalog.py"
CATALOG = REPO / "docs" / "ci03" / "workload-catalog.json"

spec = importlib.util.spec_from_file_location("ci03_workload_scan", SCANNER_PATH)
scanner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(scanner)


def classify(workflow_name, job_id, job_name, evidence_text=""):
    return scanner.classify(
        "chefgroep-status",
        workflow_name,
        job_id,
        job_name,
        '{"group":"chefgroep-ci-ephemeral","labels":["chefgroep-ci-oci"]}',
        [],
        {},
        False,
        [],
        [],
        evidence_text,
    )


class WorkloadClassificationTest(unittest.TestCase):
    def test_schema_migration_with_local_ephemeral_evidence_is_not_control_plane_mutation(self):
        evidence = "STATUS_TEST_DATABASE_URL=postgresql://postgres:postgres@127.0.0.1:5432/status_preview bash scripts/ci/pg18-rootless.sh"
        fit, gap = classify("ChefStatus CI", "migration-postgres", "migration-postgres-18", evidence)
        self.assertEqual(fit, "go-candidate")
        self.assertIsNone(gap)

    def test_schema_migration_without_ephemeral_evidence_is_conditional(self):
        fit, gap = classify("ChefStatus CI", "migration-postgres", "migration-postgres-18")
        self.assertEqual(fit, "conditional")
        self.assertIn("migration boundary", gap)

    def test_migration_workflow_remains_control_plane_mutation(self):
        fit, gap = classify("Linear target-only migration", "migrate", "migrate")
        self.assertEqual(fit, "no-go-excluded")
        self.assertIn("mutation", gap)

    def test_migration_job_outside_verification_context_remains_excluded(self):
        fit, gap = classify("Nightly operations", "database-migration", "database-migration")
        self.assertEqual(fit, "no-go-excluded")
        self.assertIn("mutation", gap)


class CatalogValidationTest(unittest.TestCase):
    def test_checked_in_catalog_is_valid(self):
        result = subprocess.run(
            ["python3", str(CHECKER), str(CATALOG)],
            cwd=REPO,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("ci03 catalog ok:", result.stdout)


if __name__ == "__main__":
    unittest.main()
