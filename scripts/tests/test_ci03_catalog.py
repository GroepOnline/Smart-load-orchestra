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
assert spec is not None and spec.loader is not None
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
    def test_schema_migration_with_local_ephemeral_evidence_is_not_control_plane_mutation(
        self,
    ):
        evidence = "STATUS_TEST_DATABASE_URL points at 127.0.0.1 and bash scripts/ci/pg18-rootless.sh"
        fit, gap = classify(
            "ChefStatus CI", "migration-postgres", "migration-postgres-18", evidence
        )
        self.assertEqual(fit, "go-candidate")
        self.assertIsNone(gap)

    def test_schema_migration_without_ephemeral_evidence_is_conditional(self):
        fit, gap = classify(
            "ChefStatus CI", "migration-postgres", "migration-postgres-18"
        )
        self.assertEqual(fit, "conditional")
        self.assertIn("migration boundary", gap)

    def test_migration_workflow_remains_control_plane_mutation(self):
        fit, gap = classify("Linear target-only migration", "migrate", "migrate")
        self.assertEqual(fit, "no-go-excluded")
        self.assertIn("mutation", gap)

    def test_migration_job_outside_verification_context_remains_excluded(self):
        fit, gap = classify(
            "Nightly operations", "database-migration", "database-migration"
        )
        self.assertEqual(fit, "no-go-excluded")
        self.assertIn("mutation", gap)

    def test_github_expression_label_is_not_a_control_plane_mutation(self):
        fit, gap = classify(
            "CI",
            "compatibility",
            "Compatibility (${{ matrix.label }}, Node ${{ matrix.node }})",
        )
        self.assertEqual(fit, "go-candidate")
        self.assertIsNone(gap)

    def test_static_label_job_remains_control_plane_mutation(self):
        fit, gap = classify("Repository automation", "label", "label")
        self.assertEqual(fit, "no-go-excluded")
        self.assertIn("mutation", gap)

    def test_host_capability_is_not_unconditional_go(self):
        capabilities = scanner.host_capability_hits([], ["docker build ."])
        fit, gap = scanner.classify(
            "GroepOnline/spoor",
            "CI",
            "image-build-validation",
            "image-build-validation",
            "ubuntu-latest",
            [],
            {},
            False,
            [],
            ["docker build ."],
            "",
            [],
            capabilities,
        )
        self.assertEqual(fit, "conditional")
        self.assertIn("host/provenance capabilities", gap)

    def test_write_permission_is_not_unconditional_go(self):
        fit, gap = scanner.classify(
            "GroepOnline/chef-hub",
            "CI",
            "attest",
            "attest",
            "ubuntu-latest",
            [],
            {},
            False,
            [],
            [],
            "",
            ["id-token", "attestations"],
            [],
        )
        self.assertEqual(fit, "conditional")
        self.assertIn("write permissions", gap)

    def test_artifact_and_cache_are_conditional_even_without_other_blockers(self):
        fit, gap = classify("CI", "test", "test")
        self.assertEqual(fit, "go-candidate")
        self.assertIsNone(gap)

        fit, gap = scanner.classify(
            "GroepOnline/example",
            "CI",
            "test",
            "test",
            "ubuntu-latest",
            [],
            {},
            False,
            [],
            [],
            "",
            artifact=True,
            cache=True,
        )
        self.assertEqual(fit, "conditional")
        self.assertIn("artifact contract", gap)
        self.assertIn("CacheStore isolation", gap)

    def test_write_permission_scopes_and_inheritance_shape(self):
        self.assertEqual(
            scanner.write_permission_scopes({"contents": "read", "id-token": "write"}),
            ["id-token"],
        )
        self.assertEqual(scanner.write_permission_scopes("read-all"), [])
        self.assertEqual(scanner.write_permission_scopes("write-all"), ["write-all"])

    def test_workflow_and_job_write_permissions_are_conservatively_combined(self):
        job = {
            "runs-on": "chefgroep-ci-oci",
            "permissions": {"contents": "read"},
            "steps": [{"run": "go test ./..."}],
        }
        row = scanner.build_workload_row(
            "GroepOnline/example",
            "origin/main",
            "0" * 40,
            "1" * 40,
            ".github/workflows/ci.yml",
            "ci",
            "test",
            job,
            workflow_permissions={"attestations": "write"},
        )
        self.assertEqual(row["write_permissions"], ["attestations"])
        self.assertEqual(row["fit"], "conditional")

    def test_catalog_rows_make_artifact_and_cache_explicit_conditional_contracts(self):
        job = {
            "runs-on": "chefgroep-ci-oci",
            "steps": [
                {"uses": "actions/upload-artifact@v4"},
                {"uses": "actions/cache@v4"},
                {"run": "make test"},
            ],
        }
        row = scanner.build_workload_row(
            "GroepOnline/example",
            "origin/main",
            "0" * 40,
            "1" * 40,
            ".github/workflows/ci.yml",
            "ci",
            "test",
            job,
        )
        self.assertEqual(row["fit"], "conditional")
        self.assertIn("artifact contract", row["gap"])
        self.assertIn("CacheStore isolation", row["gap"])
        self.assertEqual(
            row["orchestrator_mapping"]["artifact_mode"], "artifact-contract-required"
        )
        self.assertEqual(
            row["orchestrator_mapping"]["cache_mode"], "namespaced-cachestore-required"
        )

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
        self.assertEqual(
            scanner.canonical_repo_from_remote("file:///tmp/not-github"), ""
        )


class ToolchainScanTest(unittest.TestCase):
    def test_deployment_governance_targets_expand_scan_inputs(self):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp, True)
        catalog_dir = tmp / "ChefFactory" / "catalog"
        catalog_dir.mkdir(parents=True)
        (catalog_dir / "repository-targets.yaml").write_text(
            "targets:\n"
            "- repository: GroepOnline/dsh-home\n"
            "- repository: GroepOnline/ci-runners\n"
        )
        chef_repo = tmp / "ChefFactory"
        subprocess.run(["git", "init", "-q", "-b", "main"], cwd=chef_repo, check=True)
        subprocess.run(
            ["git", "config", "user.email", "ci@example.invalid"],
            cwd=chef_repo,
            check=True,
        )
        subprocess.run(["git", "config", "user.name", "CI"], cwd=chef_repo, check=True)
        subprocess.run(
            ["git", "add", "catalog/repository-targets.yaml"], cwd=chef_repo, check=True
        )
        subprocess.run(["git", "commit", "-qm", "fixture"], cwd=chef_repo, check=True)
        subprocess.run(
            ["git", "update-ref", "refs/remotes/origin/main", "HEAD"],
            cwd=chef_repo,
            check=True,
        )
        inputs, error, required = scanner.scan_inputs(tmp)
        self.assertIsNone(error)
        self.assertEqual(required, ["GroepOnline/ci-runners", "GroepOnline/dsh-home"])
        self.assertEqual(inputs["GroepOnline/dsh-home"]["checkout"], "dsh-home")
        self.assertEqual(inputs["GroepOnline/ci-runners"]["ref_input"], "origin/main")
        self.assertIn("GroepOnline/spoor", scanner.REPOS)
        self.assertIn("GroepOnline/pi-agent-orchestrator", scanner.REPOS)

    def test_unreadable_deployment_governance_is_fail_closed_scan_error(self):
        inputs, error, required = scanner.scan_inputs(Path(tempfile.mkdtemp()))
        self.assertIn("GroepOnline/spoor", inputs)
        self.assertEqual(required, [])
        self.assertIsNotNone(error)
        self.assertIn("deployment governance coverage unreadable", error["error"])

    def test_bun_is_not_collapsed_into_node(self):
        toolchain = scanner.base_toolchain(
            ["oven-sh/setup-bun@v2"], ["bun install", "bun run check"]
        )
        self.assertEqual([entry["runtime"] for entry in toolchain], ["bun"])
        self.assertEqual(
            scanner.language(["oven-sh/setup-bun@v2"], ["bun install"]), "bun"
        )

    def test_bun_package_scripts_can_add_node_runtime_and_vite_floor(self):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp, True)
        package_dir = tmp / "web"
        package_dir.mkdir()
        (package_dir / "package.json").write_text(
            json.dumps(
                {
                    "scripts": {"check": "node scripts/verify.mjs && vite build"},
                    "devDependencies": {"vite": "^6.0.0"},
                }
            )
        )
        subprocess.run(["git", "init", "-q"], cwd=tmp, check=True)
        subprocess.run(
            ["git", "config", "user.email", "ci@example.invalid"], cwd=tmp, check=True
        )
        subprocess.run(["git", "config", "user.name", "CI"], cwd=tmp, check=True)
        subprocess.run(["git", "add", "web/package.json"], cwd=tmp, check=True)
        subprocess.run(["git", "commit", "-qm", "fixture"], cwd=tmp, check=True)
        steps = [{"run": "bun install\nbun run check", "working-directory": "web"}]
        toolchain = scanner.detect_toolchain(
            ["oven-sh/setup-bun@v2"], ["bun install\nbun run check"], steps, tmp, "HEAD"
        )
        node = next(entry for entry in toolchain if entry["runtime"] == "node")
        self.assertEqual(node["min_version"], "20")
        self.assertEqual(scanner.toolchain_language(toolchain), "node+bun")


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

    def test_checked_in_catalog_shards_stay_under_large_file_limit(self):
        catalog = json.loads(CATALOG.read_text())
        if "workload_shards" not in catalog:
            self.fail("checked-in catalog must use bounded workload shards")
        self.assertLessEqual(CATALOG.stat().st_size, 524288)
        for shard in catalog["workload_shards"]:
            path = CATALOG.parent / shard["path"]
            self.assertLessEqual(path.stat().st_size, 524288, str(path))

    def test_sharded_catalog_hash_mismatch_is_rejected(self):
        source = json.loads(SAMPLE.read_text())
        rows = source["workloads"]
        shard_path = self.tmp / "rows-0001.json"
        shard_path.write_text(json.dumps(rows, indent=2, sort_keys=True) + "\n")
        self.catalog.pop("workloads")
        self.catalog["workload_shards"] = [
            {"path": shard_path.name, "workload_count": len(rows), "sha256": "0" * 64}
        ]
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("sha256", result.stderr)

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
        self.catalog["source_repositories"][local_name] = self.catalog[
            "source_repositories"
        ].pop(canonical)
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
        self.catalog["counts"]["conditional"] = 0
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("does not match observed workload tally", result.stderr)

    def make_workload_go_candidate(self):
        row = self.catalog["workloads"][0]
        row["fit"] = "go-candidate"
        row["gap"] = None
        row["artifact"] = False
        row["cache"] = False
        row["orchestrator_mapping"]["artifact_mode"] = "logs-only"
        row["orchestrator_mapping"]["cache_mode"] = "no-cache"
        self.catalog["counts"]["conditional"] = 0
        self.catalog["counts"]["go-candidate"] = 1
        return row

    def test_long_running_go_candidate_is_rejected(self):
        self.make_workload_go_candidate()
        self.catalog["workloads"][0]["orchestrator_mapping"]["handoff_mode"] = (
            "long-running"
        )
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("long-running service workload must be excluded", result.stderr)

    def test_language_must_match_ordered_toolchain_runtimes(self):
        self.catalog["workloads"][0]["language"] = "go"
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(
            "language does not match ordered toolchain runtimes", result.stderr
        )

    def test_duplicate_toolchain_runtime_is_rejected(self):
        runtime = dict(self.catalog["workloads"][0]["toolchain"][0])
        runtime["evidence"] = list(runtime["evidence"])
        self.catalog["workloads"][0]["toolchain"].append(runtime)
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("duplicate toolchain runtime", result.stderr)

    def test_profile_must_encode_multi_runtime_language(self):
        self.catalog["workloads"][0]["orchestrator_mapping"]["profile_id"] = (
            "profile-ci-go-standard-x64"
        )
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("profile_id does not encode", result.stderr)

    def test_required_repository_coverage_is_rejected_when_missing(self):
        del self.catalog["source_repositories"]["GroepOnline/spoor"]
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("required source repository coverage missing", result.stderr)

    def test_coverage_regression_repository_must_be_declared_required(self):
        self.catalog["required_source_repositories"] = [
            repo
            for repo in self.catalog["required_source_repositories"]
            if repo != "GroepOnline/spoor"
        ]
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(
            "coverage regression repositories not declared required", result.stderr
        )

    def test_go_candidate_with_write_permission_or_host_capability_is_rejected(self):
        row = self.make_workload_go_candidate()
        row["write_permissions"] = ["id-token"]
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(
            "write-permission or host-capability workload cannot be unconditional go",
            result.stderr,
        )

    def test_go_candidate_with_artifact_or_cache_is_rejected(self):
        row = self.make_workload_go_candidate()
        row["cache"] = True
        row["orchestrator_mapping"]["cache_mode"] = "namespaced-cachestore-required"
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(
            "artifact or cache workload cannot be unconditional go", result.stderr
        )

    def test_artifact_cache_mapping_must_match_evidence(self):
        self.catalog["workloads"][0]["orchestrator_mapping"]["cache_mode"] = "no-cache"
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("cache_mode does not match cache evidence", result.stderr)

    def test_admission_semantics_boundary_is_required(self):
        self.catalog["admission_semantics"]["event_semantics_duplicated"] = True
        result = self.run_checker()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("event_semantics_duplicated", result.stderr)


if __name__ == "__main__":
    unittest.main()
