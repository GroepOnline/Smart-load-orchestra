#!/usr/bin/env python3
"""Tests for scripts/cloud-agent-learn.py.

Stdlib only, so they run wherever the CLI runs:

    python3 -m unittest discover -s scripts/tests -v

Each test drives the CLI as a subprocess against a throwaway repo root, because
the contract being tested is the command-line behaviour (exit code, message,
bytes on disk) — not an internal function.
"""

from __future__ import annotations

import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest import mock

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "cloud-agent-learn.py"
LEARN_REL = Path(".agents") / "learn"
V1_HEADER = "<!-- format: learn-log v1 -->"
EMPTY_HISTORY = (
    "## History\n\n"
    "<details><summary>superseded / pruned entries</summary>\n\n"
    "</details>\n"
)


def load_module():
    spec = importlib.util.spec_from_file_location(
        "cloud_agent_learn_under_test", SCRIPT
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def learned_text(*entries: str, history: str = EMPTY_HISTORY) -> str:
    body = "".join(f"{entry}\n" for entry in entries)
    return f"{V1_HEADER}\n# Learned — test\n\n## Active\n\n{body}\n{history}"


def learning(index: int, superseded: bool = False) -> str:
    marker = " [superseded]" if superseded else ""
    return f"- [2026-01-{index:02d}] (high) lesson {index}{marker} — source: transcript:seed-{index}"


class TempRepoCase(unittest.TestCase):
    """A disposable repo root plus an isolated runtime root per test."""

    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="cloud-agent-learn-"))
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.repo = self.tmp / "repo"
        self.repo.mkdir()
        self.learn_dir = self.repo / LEARN_REL
        self.env = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("CHEF_")
        }
        self.env.update(
            {
                "CHEF_LEARN_REPO_ROOT": str(self.repo),
                "CHEF_LEARN_RUNTIME_ROOT": str(self.tmp / "runtime"),
                "CHEF_LEARN_ORG_ROOT": str(self.tmp / "org"),
                "CHEF_LEARN_WEBHOOK_URL": "",
                "HOME": str(self.tmp / "home"),
            }
        )

    def run_cli(self, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, str(SCRIPT), *args],
            capture_output=True,
            text=True,
            cwd=str(self.tmp),
            env=self.env,
        )

    def seed(self, text: str) -> Path:
        self.learn_dir.mkdir(parents=True)
        path = self.learn_dir / "LEARNED.md"
        path.write_text(text, encoding="utf-8")
        return path

    def add(
        self,
        insight: str = "wrong thing; do the right thing",
        source: str = "transcript:run-1",
    ):
        return self.run_cli(
            "add-learning",
            "--layer",
            "repo",
            "--insight",
            insight,
            "--confidence",
            "high",
            "--source",
            source,
        )


class SecretScanTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.module = load_module()

    def test_git_object_ids_are_evidence_not_secrets(self) -> None:
        # 7-hex short id, 40-hex SHA-1, 64-hex SHA-256: the evidence format the
        # log asks for. The 64-char case was refused before because the length
        # bound sat in an unreachable branch.
        for value in ("4fa9c1d", "a" * 40, "b" * 64, f"sha256:{'c' * 64}"):
            self.assertEqual([], self.module.scan_secrets(value), value)

    def test_over_long_hex_is_refused(self) -> None:
        self.assertIn("long secret-like blob", self.module.scan_secrets("d" * 65))

    def test_long_base64_blob_is_refused(self) -> None:
        blob = "Zm9vYmFyMTIzNDU2Nzg5MGFiY2RlZmdoaWprbG1ub3A="
        self.assertIn("long secret-like blob", self.module.scan_secrets(blob))

    def test_org_and_vendor_tokens_are_detected(self) -> None:
        payloads = (
            f"cgat_{'9f3ab2' * 5}",
            f"ghp_{'A' * 36}",
            f"AKIA{'0' * 16}",  # our AKIA rule matches; no key-shaped literal in the tree
            "postgres://user:password@db.internal:5432/app",
        )
        for payload in payloads:
            self.assertTrue(self.module.scan_secrets(payload), payload)

    def test_urls_without_credentials_are_allowed(self) -> None:
        url = "https://github.com/GroepOnline/Smart-load-orchestra/pull/53"
        self.assertEqual([], self.module.scan_secrets(url))


class WebhookPolicyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.module = load_module()

    def check(self, url: str, allow_http: str = "0"):
        env = {
            "CHEF_LEARN_WEBHOOK_URL": url,
            "CHEF_HOOK_WEBHOOK_URL": "",
            "CHEF_LEARN_WEBHOOK_ALLOW_HTTP": allow_http,
        }
        with mock.patch.dict(os.environ, env, clear=False):
            return self.module.safe_webhook_url()

    def test_plain_http_to_a_remote_host_is_refused(self) -> None:
        # The request carries the bearer token and the HMAC signature; the old
        # CHEF_LEARN_WEBHOOK_ALLOW_HTTP opt-in sent both in clear text to any host,
        # so it must stay refused even when that variable is set.
        with self.assertRaises(ValueError):
            self.check("http://hooks.example.com/learn", allow_http="1")

    def test_plain_http_to_localhost_is_allowed(self) -> None:
        self.assertEqual(
            "http://127.0.0.1:9/learn", self.check("http://127.0.0.1:9/learn")
        )

    def test_https_is_allowed(self) -> None:
        self.assertEqual(
            "https://hooks.example.com/learn",
            self.check("https://hooks.example.com/learn"),
        )

    def test_embedded_credentials_are_refused(self) -> None:
        with self.assertRaises(ValueError):
            self.check("https://user:secret@hooks.example.com/learn")

    def test_query_string_is_refused(self) -> None:
        with self.assertRaises(ValueError):
            self.check("https://hooks.example.com/learn?token=abc")


class LayerResolutionTests(TempRepoCase):
    def paths_json(self) -> dict:
        result = self.run_cli("paths", "--json")
        self.assertEqual(0, result.returncode, result.stderr)
        return json.loads(result.stdout)

    def test_agents_learn_wins_when_present(self) -> None:
        self.learn_dir.mkdir(parents=True)
        payload = self.paths_json()
        learned = Path(payload["layers"]["repo"]["learned"])
        self.assertEqual(self.learn_dir, learned.parent)

    def test_existing_cursor_learn_is_used_for_unmigrated_repos(self) -> None:
        # A repo that has `.agents/` for skills but never migrated keeps its
        # lessons in `.cursor/learn`; starting a second, empty history there
        # would silently strand them.
        (self.repo / ".agents" / "skills").mkdir(parents=True)
        legacy = self.repo / ".cursor" / "learn"
        legacy.mkdir(parents=True)
        (legacy / "LEARNED.md").write_text(learned_text(learning(1)), encoding="utf-8")
        payload = self.paths_json()
        self.assertTrue(payload["layers"]["repo"]["learned"].startswith(str(legacy)))

    def test_fresh_repo_resolves_to_agents_learn(self) -> None:
        payload = self.paths_json()
        self.assertTrue(
            payload["layers"]["repo"]["learned"].startswith(str(self.learn_dir))
        )


class AddLearningTests(TempRepoCase):
    def test_refuses_markerless_file_and_preserves_bytes(self) -> None:
        original = (
            "# LEARNED\n\n- [2026-01-01] (high) legacy — source: transcript:old\n"
        )
        path = self.seed(original)
        result = self.add()
        self.assertNotEqual(0, result.returncode)
        self.assertIn("## Active", result.stderr)
        self.assertEqual(original, path.read_text(encoding="utf-8"))

    def test_refuses_when_history_section_missing(self) -> None:
        original = f"{V1_HEADER}\n# L\n\n## Active\n\n{learning(1)}\n"
        path = self.seed(original)
        result = self.add()
        self.assertNotEqual(0, result.returncode)
        self.assertIn("## History", result.stderr)
        self.assertEqual(original, path.read_text(encoding="utf-8"))

    def test_parallel_retries_preserve_each_lesson_once(self) -> None:
        path = self.seed(learned_text(learning(1)))
        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(self.add, [f"parallel {n}" for n in range(6)] * 2))
        for result in results:
            self.assertEqual(result.returncode, 0, result.stderr)
        text = path.read_text()
        self.assertIn(learning(1), text)
        for n in range(6):
            self.assertEqual(text.count(f"parallel {n} —"), 1)
        self.assertEqual(list(self.learn_dir.iterdir()), [path])

    def test_change_retry_does_not_duplicate_evidence(self) -> None:
        for _ in range(2):
            result = self.run_cli(
                "add-change",
                "--layer",
                "repo",
                "--summary",
                "Replay",
                "--why",
                "Retry",
                "--evidence",
                "commit abc1234",
            )
            self.assertEqual(result.returncode, 0, result.stderr)
        log = (self.learn_dir / "CHANGELOG.md").read_text()
        self.assertEqual(log.count("Evidence: commit abc1234"), 1)

    def test_replace_failure_preserves_original_and_removes_temporary_file(
        self,
    ) -> None:
        path = self.seed(learned_text(learning(1)))
        before = path.read_bytes()
        module = load_module()
        with mock.patch.object(Path, "replace", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                module.write(path, "replacement")
        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(list(self.learn_dir.iterdir()), [path])

    def test_sha256_source_is_accepted(self) -> None:
        self.seed(learned_text(learning(1)))
        result = self.add(source=f"sha256:{'a' * 64}")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn(
            f"sha256:{'a' * 64}",
            (self.learn_dir / "LEARNED.md").read_text(encoding="utf-8"),
        )

    def test_entry_lands_under_active_and_keeps_existing_entries(self) -> None:
        path = self.seed(learned_text(learning(1), learning(2)))
        result = self.add(insight="newest lesson")
        self.assertEqual(0, result.returncode, result.stderr)
        text = path.read_text(encoding="utf-8")
        active = text.index("## Active")
        history = text.index("## History")
        self.assertLess(active, text.index("newest lesson"))
        self.assertLess(text.index("newest lesson"), history)
        self.assertIn("lesson 1", text)
        self.assertIn("lesson 2", text)
        self.assertEqual(0, self.run_cli("lint", "--layer", "repo").returncode)

    def test_repeated_additions_stay_lint_clean(self) -> None:
        self.seed(learned_text())
        for index in range(1, 4):
            result = self.add(
                insight=f"lesson {index}", source=f"transcript:run-{index}"
            )
            self.assertEqual(0, result.returncode, result.stderr)
        lint = self.run_cli("lint", "--layer", "repo")
        self.assertEqual(0, lint.returncode, lint.stdout + lint.stderr)

    def test_secret_in_insight_is_refused(self) -> None:
        path = self.seed(learned_text())
        before = path.read_text(encoding="utf-8")
        result = self.add(insight=f"token cgat_{'9f3ab2' * 5}")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("secrets", result.stderr)
        self.assertEqual(before, path.read_text(encoding="utf-8"))


class PruneTests(TempRepoCase):
    def prune(self) -> subprocess.CompletedProcess:
        return self.run_cli("prune", "--layer", "repo")

    def test_refuses_markerless_file_and_preserves_bytes(self) -> None:
        original = (
            "# LEARNED\n\n- [2026-01-01] (high) legacy — source: transcript:old\n"
        )
        path = self.seed(original)
        result = self.prune()
        self.assertNotEqual(0, result.returncode)
        self.assertEqual(original, path.read_text(encoding="utf-8"))

    def test_refuses_when_history_section_missing(self) -> None:
        original = f"{V1_HEADER}\n# L\n\n## Active\n\n{learning(1)}\n"
        path = self.seed(original)
        result = self.prune()
        self.assertNotEqual(0, result.returncode)
        self.assertIn("## History", result.stderr)
        self.assertEqual(original, path.read_text(encoding="utf-8"))

    def test_prune_does_not_drop_unrecognised_notes(self) -> None:
        path = self.seed(learned_text())
        for original in (
            learned_text("keep this note"),
            learned_text().replace(V1_HEADER, ""),
            learned_text().replace("## Active", "## History\n## Active"),
        ):
            path.write_text(original)
            self.assertEqual(self.run_cli("lint", "--layer", "repo").returncode, 2)
            self.assertNotEqual(self.prune().returncode, 0)
            self.assertEqual(path.read_text(), original)

    def test_moves_superseded_and_overflow_to_history(self) -> None:
        entries = [learning(index, superseded=(index == 3)) for index in range(1, 18)]
        path = self.seed(learned_text(*entries))
        result = self.prune()
        self.assertEqual(0, result.returncode, result.stderr)
        text = path.read_text(encoding="utf-8")
        active, _, history = text.partition("## History")
        kept = [line for line in active.splitlines() if line.startswith("- [")]
        moved = [line for line in history.splitlines() if line.startswith("- [")]
        self.assertEqual(15, len(kept))
        self.assertEqual(2, len(moved))
        self.assertIn("lesson 3", moved[0])
        self.assertNotIn("[superseded]", active)
        self.assertEqual(0, self.run_cli("lint", "--layer", "repo").returncode)

    def test_prune_is_stable(self) -> None:
        self.seed(learned_text(*[learning(index) for index in range(1, 18)]))
        first = self.prune()
        self.assertEqual(0, first.returncode, first.stderr)
        once = (self.learn_dir / "LEARNED.md").read_bytes()
        second = self.prune()
        self.assertEqual(0, second.returncode, second.stderr)
        self.assertEqual(once, (self.learn_dir / "LEARNED.md").read_bytes())


class LintTests(TempRepoCase):
    def test_flags_v1_marker_without_sections(self) -> None:
        self.seed(f"{V1_HEADER}\n# Learned\n\n{learning(1)}\n")
        result = self.run_cli("lint", "--layer", "repo")
        self.assertEqual(2, result.returncode)
        self.assertIn("## Active", result.stdout)

    def test_flags_active_cap_overflow(self) -> None:
        self.seed(learned_text(*[learning(index) for index in range(1, 18)]))
        result = self.run_cli("lint", "--layer", "repo")
        self.assertEqual(2, result.returncode)
        self.assertIn("cap", result.stdout)

    def test_flags_weak_evidence_in_changelog(self) -> None:
        self.learn_dir.mkdir(parents=True)
        (self.learn_dir / "CHANGELOG.md").write_text(
            f"# Changelog\n\n{V1_HEADER}\n\n## [2026-01-01] did a thing\nWhy: because\nEvidence: todo\n",
            encoding="utf-8",
        )
        result = self.run_cli("lint", "--layer", "repo")
        self.assertEqual(2, result.returncode)
        self.assertIn("weak evidence", result.stdout)


class OpsTests(TempRepoCase):
    def test_ops_appends_jsonl_and_show_reads_it_back(self) -> None:
        result = self.run_cli(
            "ops",
            "--layer",
            "repo",
            "--event",
            "turn-complete",
            "--defer-external",
            "--quiet",
        )
        self.assertEqual(0, result.returncode, result.stderr)
        shown = self.run_cli("ops-show", "--layer", "repo", "--tail", "1")
        self.assertEqual(0, shown.returncode, shown.stderr)
        row = json.loads(shown.stdout.strip())
        self.assertEqual("turn-complete", row["event"])
        self.assertEqual("repo", row["layer"])

    def test_ops_refuses_secret_in_summary(self) -> None:
        result = self.run_cli(
            "ops",
            "--layer",
            "repo",
            "--event",
            "leak",
            "--summary",
            f"ghp_{'A' * 36}",
            "--defer-external",
        )
        self.assertNotEqual(0, result.returncode)
        self.assertIn("secrets", result.stderr)


class CommittedRepositoryStateTests(unittest.TestCase):
    """The seeded files in this repo must be writable by the CLI it ships."""

    def test_committed_learned_file_declares_both_sections(self) -> None:
        text = (REPO / LEARN_REL / "LEARNED.md").read_text(encoding="utf-8")
        self.assertIn("## Active\n", text)
        self.assertIn("## History\n", text)

    def test_committed_learned_file_passes_lint(self) -> None:
        runtime = tempfile.mkdtemp(prefix="cloud-agent-learn-lint-")
        self.addCleanup(shutil.rmtree, runtime, ignore_errors=True)
        env = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("CHEF_")
        }
        env.update({"CHEF_LEARN_RUNTIME_ROOT": runtime, "CHEF_LEARN_WEBHOOK_URL": ""})
        result = subprocess.run(
            [sys.executable, str(SCRIPT), "lint", "--layer", "repo"],
            capture_output=True,
            text=True,
            cwd=str(REPO),
            env=env,
        )
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
