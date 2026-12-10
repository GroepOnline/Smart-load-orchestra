import importlib.util
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCANNER_PATH = REPO / "tools" / "ci03_workload_scan.py"
CHECKER = REPO / "tools" / "check-ci03-catalog.py"
CATALOG = REPO / "docs" / "ci03" / "workload-catalog.json"
SAMPLE = REPO / "docs" / "ci03" / "workload-sample.json"
SCHEMA = REPO / "docs" / "ci03" / "workload-catalog.schema.json"

spec = importlib.util.spec_from_file_location("ci03_workload_scan", SCANNER_PATH)
scanner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(scanner)


def classify(workflow_name, job_id, job_name, evidence_text=""):
    return scanner.classify(
        "GroepOnline/chefgroep-status",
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
        evidence = "STATUS_TEST_DATABASE_URL points at 127.0.0.1 and bash scripts/ci/pg18-rootless.sh"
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

    def test_remote_urls_resolve_to_canonical_repository_identity(self):
        cases = {
            "https://github.com/GroepOnline/.github": "GroepOnline/.github",
            "https://github.com/GroepOnline/chefgroep.nl.git": "GroepOnline/chefgroep.nl",
            "git@github.com:GroepOnline/ChefFactory.git": "GroepOnline/ChefFactory",
            "ssh://git@github.com/GroepOnline/Smart-load-orchestra.git": "GroepOnline/Smart-load-orchestra",
        }
        for url, want in cases.items():
            with self.subTest(url=url):
                self.assertEqual(scanner.canonical_repo_from_remote(url), want)
        self.assertEqual(scanner.canonical_repo_from_remote("file:///tmp/not-github"), "")


class CatalogValidationTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        shutil.copy(SCHEMA, self.tmp / "workload-catalog.schema.json")
        self.catalog = json.loads(SAMPLE.read_text())

    def write_catalog(self, name="catalog.json"):
        path = self.tmp / name
        path.write_text(json.dumps(self.catalog, indent=2, sort_keys=True) + "\n")
        return path

    def run_checker(self):
        path = self.write_catalog()
        return subprocess.run(
            [sys.executable, str(CHECKER), str(path)],
            capture_output=True,
            text=True,
            check=False,
        )

    def test_checked_in_catalog_is_valid(self):
        result = subprocess.run(
            [sys.executable, str(CHECKER), str(CATALOG)],
            cwd=REPO,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("ci03 catalog ok:", result.stdout)

    def test_sample_manifest_is_valid(self):
        result = self.run_checker()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("ci03 catalog ok", result.stdout)

    def test_duplicate_canonical_workload_identity_is_rejected(self):
        self.catalog["workload_count"] = 2
        self.catalog["counts"]["go-candidate"] = 2
        self.catalog["workloads"].append(dict(self.catalog["workloads"][0]))
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("duplicate canonical workload identity", result.stderr)

    def test_checkout_local_repo_name_is_rejected(self):
        local_name = "-github"
        canonical = self.catalog["workloads"][0]["repo"]
        self.catalog["source_repositories"][local_name] = self.catalog["source_repositories"].pop(canonical)
        self.catalog["workloads"][0]["repo"] = local_name
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("canonical GroepOnline/<repo> identity", result.stderr)

    def test_missing_source_tree_sha_is_rejected(self):
        del self.catalog["workloads"][0]["source_tree_sha"]
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("source_tree_sha", result.stderr)

    def test_source_metadata_mismatch_is_rejected(self):
        repo = self.catalog["workloads"][0]["repo"]
        self.catalog["source_repositories"][repo]["tree_sha"] = "0" * 40
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("source_tree_sha does not match", result.stderr)

    def test_counts_must_match_workload_tally(self):
        self.catalog["counts"]["go-candidate"] = 0
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("does not match observed workload tally", result.stderr)

    def test_long_running_go_candidate_is_rejected(self):
        self.catalog["workloads"][0]["orchestrator_mapping"]["handoff_mode"] = "long-running"
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("long-running service workload must be excluded", result.stderr)


if __name__ == "__main__":
    unittest.main()
