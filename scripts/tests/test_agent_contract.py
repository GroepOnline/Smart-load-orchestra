"""Check repository playbooks and run the real verification wrapper in an isolated Git fixture."""

import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


class SkillTests(unittest.TestCase):
    def test_skill_index_and_metadata(self):
        index = (ROOT / "AGENTS.md").read_text()
        for link in re.findall(r"\]\(([^)]+/SKILL.md)\)", index):
            self.assertTrue((ROOT / link).is_file(), link)
        for folder in (".agents", ".cursor"):
            skills = list((ROOT / folder / "skills").glob("*/SKILL.md"))
            self.assertTrue(skills)
            for path in skills:
                with self.subTest(path=path):
                    _, metadata, _ = path.read_text().split("---", 2)
                    data = yaml.safe_load(metadata)
                    self.assertEqual(data["name"], path.parent.name)
                    self.assertTrue(data["description"].strip())
                    self.assertNotIn(
                        data["name"], data.get("chains", {}).get("skills", [])
                    )
                    self.assertIn(f"({path.relative_to(ROOT)})", index)
                    self.assertNotRegex(
                        path.read_text(), r"VERIFY_PROFILE=m\d+\s+make verify"
                    )
                    for link in re.findall(r"\]\(([^)]+)\)", path.read_text()):
                        if "://" not in link:
                            self.assertTrue(
                                (path.parent / link.split("#")[0]).exists(), link
                            )


class CandidateTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "repo"
        self.root.mkdir()
        self.env = {
            k: v for k, v in os.environ.items() if not k.startswith(("GIT_", "MAKE"))
        }
        self.env.update(TMPDIR=tmp.name, VERIFY_PROFILE="old", MAKEFLAGS="-n")

        def git(*args):
            subprocess.run(
                [
                    "git",
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.org",
                    "-c",
                    "commit.gpgsign=false",
                    "-c",
                    "core.hooksPath=/dev/null",
                    *args,
                ],
                cwd=self.root,
                env=self.env,
                check=True,
                capture_output=True,
            )

        self.git = git
        git("init", "--quiet")

    def verify(self, recipe="true", dirty=False, build="echo built"):
        (self.root / "GNUmakefile").write_text(
            f"VERIFY_PROFILE ?= active\nbuild:\n\t@{build}\nverify:\n"
            '\t@test "$(VERIFY_PROFILE)" = active\n' + "\t@" + recipe + "\n"
        )
        self.git("add", "GNUmakefile")
        self.git("commit", "-m", "fixture")
        if dirty:
            (self.root / "untracked").touch()
        # Only the disposable wrapper gets the signal, never the test runner.
        result = subprocess.run(
            [
                "bash",
                "-c",
                'export FIXTURE_PID=$$; exec "$1"',
                "fixture",
                ROOT / "tools/verify-candidate.sh",
            ],
            cwd=self.root,
            env=self.env,
            text=True,
            capture_output=True,
            timeout=30,
        )

        directory = Path(result.stdout.strip().removeprefix("Evidence: "))
        self.assertEqual(int((directory / "status").read_text()), result.returncode)
        self.receipt = (directory / "receipt").read_text()
        return result.returncode

    def test_default_profile_and_clean_checkout(self):
        self.assertEqual(self.verify(), 0)
        self.assertIn("profile=active", self.receipt)
        self.assertIn("verify exit=0", self.receipt)
        self.assertEqual(self.receipt.count("clean="), 3)

    def test_dirty_input_stops_before_build(self):
        self.assertNotEqual(self.verify(dirty=True), 0)
        self.assertNotIn("make build", self.receipt)

    def test_new_untracked_output_invalidates_verification(self):
        self.assertNotEqual(self.verify("touch unexpected"), 0)
        self.assertIn("unexpected", self.receipt)

    def test_clean_head_change_invalidates_verification(self):
        self.assertNotEqual(
            self.verify(
                "git -c user.name=Test -c user.email=test@example.org "
                "-c commit.gpgsign=false -c core.hooksPath=/dev/null "
                "commit --allow-empty -m changed"
            ),
            0,
        )
        self.assertIn("changed HEAD", self.receipt)

    def test_terminated_build_never_records_success(self):
        self.assertEqual(self.verify(build='kill -TERM "$$FIXTURE_PID"'), 143)
        self.assertIn("exit=143", self.receipt)
        self.assertNotIn("make verify", self.receipt)

    def test_gate_failure_is_preserved(self):
        self.assertEqual(self.verify("false"), 2)
        self.assertIn("verify exit=2", self.receipt)
