#!/usr/bin/env python3
"""Tests for scripts/cloud-agent-chrome.sh.

Stdlib only:

    python3 -m unittest discover -s scripts/tests -v

The script is bash and its job is filesystem + process bookkeeping, so each test
runs it against a throwaway profile and asserts on exit status, message and the
files that actually exist afterwards.
"""

from __future__ import annotations

import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "cloud-agent-chrome.sh"


def _stop_process(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.kill()
    process.wait(timeout=20)


class ChromeScriptCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="cloud-agent-chrome-"))
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.profile = self.tmp / "profile"
        (self.profile / "Default").mkdir(parents=True)
        (self.profile / "Default" / "Cookies").write_text(
            "not-a-real-cookie\n", encoding="utf-8"
        )
        self.artifacts = self.tmp / "artifacts"
        self.artifacts.mkdir()
        self.env = dict(os.environ)
        self.env.update(
            {
                "HOME": str(self.tmp / "home"),
                "CHEF_CHROME_USER_DATA_DIR": str(self.profile),
                "CHEF_CHROME_EXPORT_DIR": str(self.artifacts),
                "CHEF_CHROME_WRAPPER": str(self.tmp / "bin" / "chef-chrome"),
                "CHEF_CHROME_ENVFILE": str(self.tmp / "chef-chrome.env"),
            }
        )

    def run_script(
        self, *args: str, profile: Path | None = None, path_prefix: Path | None = None
    ):
        env = dict(self.env)
        if profile is not None:
            env["CHEF_CHROME_USER_DATA_DIR"] = str(profile)
        if path_prefix is not None:
            env["PATH"] = f"{path_prefix}:{env['PATH']}"
        return subprocess.run(
            ["bash", str(SCRIPT), *args],
            capture_output=True,
            text=True,
            env=env,
            cwd=str(self.tmp),
        )

    def spawn_fake_chrome(
        self, profile: Path, argv0: str = "google-chrome"
    ) -> subprocess.Popen:
        # A real Chrome passes --user-data-dir=… as its own NUL-separated argv
        # element; exec -a only sets argv[0], so the marker goes in as an
        # ordinary argument.
        process = subprocess.Popen(
            [
                "bash",
                "-c",
                f'exec -a {argv0} "$@"',
                "fake-chrome",
                sys.executable,
                "-c",
                "import time; time.sleep(30)",
                f"--user-data-dir={profile}",
            ]
        )
        self.addCleanup(_stop_process, process)
        for _ in range(60):
            cmdline = Path(f"/proc/{process.pid}/cmdline")
            if cmdline.exists() and b"--user-data-dir=" in cmdline.read_bytes():
                return process
            time.sleep(0.05)
        raise self.failureException("fake chrome process did not report its argv")

    def write_tarball(
        self, path: Path, members: list[tuple[str, bytes | Path | None, str]]
    ) -> Path:
        """members: (name, content for a file, link target or "" for a dir)."""
        with tarfile.open(path, "w:gz") as archive:
            for name, content, kind in members:
                info = tarfile.TarInfo(name)
                if kind == "dir":
                    info.type = tarfile.DIRTYPE
                    info.mode = 0o700
                    archive.addfile(info)
                elif kind == "symlink":
                    info.type = tarfile.SYMTYPE
                    info.linkname = str(content)
                    archive.addfile(info)
                else:
                    data = content if isinstance(content, bytes) else b""
                    info.size = len(data)
                    archive.addfile(info, io.BytesIO(data))
        return path

    def make_tarball(self) -> Path:
        source = self.tmp / "session"
        (source / "Default").mkdir(parents=True)
        (source / "Default" / "Cookies").write_text("restored\n", encoding="utf-8")
        tarball = self.tmp / "session.tgz"
        subprocess.run(
            ["tar", "-czf", str(tarball), "-C", str(self.tmp), "session"],
            check=True,
        )
        return tarball


class StatusTests(ChromeScriptCase):
    def test_status_survives_failing_du(self) -> None:
        # `du` returns non-zero for unreadable entries. With `set -euo pipefail`
        # an unguarded substitution aborted the whole report before this fix.
        shim_dir = self.tmp / "shim"
        shim_dir.mkdir()
        shim = shim_dir / "du"
        shim.write_text("#!/usr/bin/env bash\nexit 1\n", encoding="utf-8")
        shim.chmod(0o755)

        result = self.run_script("status", "--json", path_prefix=shim_dir)

        self.assertEqual(0, result.returncode, result.stderr)
        payload = json.loads(result.stdout)
        self.assertEqual(0, payload["bytes"])
        self.assertTrue(payload["cookiesDb"])
        self.assertEqual(str(self.profile), payload["profile"])

    def test_status_reports_profile_size(self) -> None:
        result = self.run_script("status", "--json")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertGreater(json.loads(result.stdout)["bytes"], 0)

    def test_status_json_escapes_awkward_paths(self) -> None:
        # Raw %s interpolation produced invalid JSON as soon as the path held a
        # quote or backslash, which is what jq consumers hit.
        awkward = self.tmp / 'quote"and\\backslash'
        awkward.mkdir()
        result = self.run_script("status", "--json", profile=awkward)
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(str(awkward), json.loads(result.stdout)["profile"])

    def test_locate_keeps_spaces_in_the_profile_path(self) -> None:
        # Joining /proc/<pid>/cmdline with spaces and splitting it again cut
        # "--user-data-dir=/home/u/My Profile" down to "/home/u/My".
        spaced = self.tmp / "my profile"
        spaced.mkdir()
        self.spawn_fake_chrome(spaced)
        result = self.run_script("locate", "--json")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn(str(spaced), json.loads(result.stdout)["running"])

    def test_locate_reports_a_json_list_instead_of_failing(self) -> None:
        result = self.run_script("locate", "--json")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIsInstance(json.loads(result.stdout)["running"], list)

    def test_locate_recognises_the_opt_chrome_binary(self) -> None:
        # /opt/google/chrome/chrome is the real binary on many images and matches
        # none of the old fixed names, which made the guard answer "not running".
        spaced = self.tmp / "opt profile"
        spaced.mkdir()
        self.spawn_fake_chrome(spaced, argv0="/opt/google/chrome/chrome")
        result = self.run_script("locate", "--json")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn(str(spaced), json.loads(result.stdout)["running"])


class ExportTests(ChromeScriptCase):
    def test_export_requires_yes(self) -> None:
        result = self.run_script("export")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("--yes", result.stderr)
        self.assertEqual([], list(self.artifacts.iterdir()))

    def test_export_from_running_is_refused_with_the_reason(self) -> None:
        # The flag used to locate a live profile and then die on the very
        # consistency check it had bypassed, so it could never succeed. It now
        # says why instead of looking like a missing argument.
        result = self.run_script("export", "--from-running", "--yes")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("--from-running", result.stderr)
        self.assertIn("close Chrome", result.stderr)
        self.assertEqual([], list(self.artifacts.iterdir()))

    def test_export_refuses_a_profile_in_use(self) -> None:
        self.spawn_fake_chrome(self.profile)

        result = self.run_script("export", "--yes")

        self.assertNotEqual(0, result.returncode)
        self.assertIn("chrome is using", result.stderr)
        self.assertEqual([], list(self.artifacts.iterdir()))

    def test_export_fails_closed_without_python3(self) -> None:
        # pgrep/ps are gone and python3 is the only /proc reader. If it is
        # missing, "is Chrome running?" has no answer — and no answer must not
        # become "no": that is how a live SQLite profile gets tarred.
        empty_path = self.tmp / "empty-path"
        empty_path.mkdir()
        # An inherited BASH_ENV/ENV is sourced by the child bash and puts the
        # caller's PATH back, so an emptied PATH would still find python3.
        env = {k: v for k, v in self.env.items() if k not in ("BASH_ENV", "ENV")}
        env["PATH"] = str(empty_path)
        bash = shutil.which("bash") or "/bin/bash"
        result = subprocess.run(
            [bash, str(SCRIPT), "export", "--yes"],
            capture_output=True,
            text=True,
            env=env,
            cwd=str(self.tmp),
        )
        self.assertNotEqual(0, result.returncode)
        self.assertIn("python3", result.stderr)
        self.assertEqual([], list(self.artifacts.iterdir()))

    def test_export_creates_tarball_with_tight_permissions(self) -> None:
        result = self.run_script("export", "--yes")
        self.assertEqual(0, result.returncode, result.stderr)
        tarballs = list(self.artifacts.glob("chrome-session-*.tgz"))
        self.assertEqual(1, len(tarballs))
        self.assertEqual(0o600, tarballs[0].stat().st_mode & 0o777)


class ImportTests(ChromeScriptCase):
    def test_import_requires_yes(self) -> None:
        tarball = self.make_tarball()
        result = self.run_script("import", str(tarball))
        self.assertNotEqual(0, result.returncode)
        self.assertIn("--yes", result.stderr)

    def test_import_rejects_missing_tarball(self) -> None:
        result = self.run_script("import", str(self.tmp / "absent.tgz"), "--yes")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("tarball not found", result.stderr)

    def test_import_restores_cookies_into_the_profile(self) -> None:
        tarball = self.make_tarball()
        target = self.tmp / "restored"
        result = self.run_script("import", str(tarball), "--yes", profile=target)
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(
            "restored\n", (target / "Default" / "Cookies").read_text(encoding="utf-8")
        )

    def test_import_refuses_a_symlink_member(self) -> None:
        # tar writes through a symlink member when a later entry targets it, so a
        # crafted tarball can place files outside the profile. Verified before
        # the fix: a symlink to /tmp plus an entry through it created the file.
        outside = self.tmp / "outside"
        outside.mkdir()
        tarball = self.write_tarball(
            self.tmp / "symlink.tgz",
            [
                ("session/", b"", "dir"),
                ("session/Default/", b"", "dir"),
                ("session/Default/Cookies", b"restored\n", "file"),
                ("session/escape", outside, "symlink"),
            ],
        )
        result = self.run_script("import", str(tarball), "--yes")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("unsupported member type", result.stderr)
        self.assertFalse((self.profile / "escape").exists())

    def test_import_refuses_parent_traversal(self) -> None:
        tarball = self.write_tarball(
            self.tmp / "traversal.tgz",
            [("session/../escaped.txt", b"pwned\n", "file")],
        )
        result = self.run_script("import", str(tarball), "--yes")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("unsafe path", result.stderr)
        self.assertFalse((self.tmp / "escaped.txt").exists())

    def test_import_refuses_a_symlinked_profile_subdirectory(self) -> None:
        # Validating member names is not enough: if Default/ already points
        # outside, a perfectly normal "Default/Cookies" entry lands out there.
        outside = self.tmp / "outside"
        outside.mkdir()
        (self.profile / "Default").rename(self.tmp / "old-default")
        os.symlink(outside, self.profile / "Default")
        tarball = self.write_tarball(
            self.tmp / "plain.tgz",
            [
                ("session/", b"", "dir"),
                ("session/Default/", b"", "dir"),
                ("session/Default/Cookies", b"restored\n", "file"),
            ],
        )
        result = self.run_script("import", str(tarball), "--yes")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("symlinked profile directory", result.stderr)
        self.assertFalse((outside / "Cookies").exists())

    def test_export_then_import_roundtrip(self) -> None:
        exported = self.run_script("export", "--yes")
        self.assertEqual(0, exported.returncode, exported.stderr)
        tarball = next(self.artifacts.glob("chrome-session-*.tgz"))

        target = self.tmp / "restored"
        imported = self.run_script("import", str(tarball), "--yes", profile=target)

        self.assertEqual(0, imported.returncode, imported.stderr)
        self.assertTrue((target / "Default" / "Cookies").is_file())


class InitTests(ChromeScriptCase):
    def test_init_does_not_wipe_an_existing_profile(self) -> None:
        cookies = self.profile / "Default" / "Cookies"
        result = self.run_script("init")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual("not-a-real-cookie\n", cookies.read_text(encoding="utf-8"))
        self.assertTrue((self.tmp / "bin" / "chef-chrome").is_file())

    def test_wrapper_prints_generated_path(self) -> None:
        self.run_script("init")
        result = self.run_script("wrapper")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(str(self.tmp / "bin" / "chef-chrome"), result.stdout.strip())


if __name__ == "__main__":
    unittest.main()
