#!/usr/bin/env python3
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from tools.ci03_workload_scan import canonical_repo_from_remote

ROOT = Path(__file__).resolve().parents[1]
CHECKER = ROOT / "tools" / "check-ci03-catalog.py"
SAMPLE = ROOT / "docs" / "ci03" / "workload-sample.json"
SCHEMA = ROOT / "docs" / "ci03" / "workload-catalog.schema.json"


class Ci03CatalogValidationTests(unittest.TestCase):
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

    def test_remote_urls_resolve_to_canonical_repository_identity(self):
        cases = {
            "https://github.com/GroepOnline/.github": "GroepOnline/.github",
            "https://github.com/GroepOnline/chefgroep.nl.git": "GroepOnline/chefgroep.nl",
            "git@github.com:GroepOnline/ChefFactory.git": "GroepOnline/ChefFactory",
            "ssh://git@github.com/GroepOnline/Smart-load-orchestra.git": "GroepOnline/Smart-load-orchestra",
        }
        for url, want in cases.items():
            with self.subTest(url=url):
                self.assertEqual(canonical_repo_from_remote(url), want)
        self.assertEqual(canonical_repo_from_remote("file:///tmp/not-github"), "")


if __name__ == "__main__":
    unittest.main()
