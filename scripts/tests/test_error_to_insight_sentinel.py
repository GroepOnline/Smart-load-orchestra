import hashlib
import importlib.util
import json
import os
import tempfile
import unittest
import urllib.parse
from pathlib import Path
from unittest import mock

REPO = Path(__file__).resolve().parents[2]
SENTINEL_PATH = REPO / "scripts" / "error_to_insight_sentinel.py"
spec = importlib.util.spec_from_file_location(
    "error_to_insight_sentinel", SENTINEL_PATH
)
assert spec is not None and spec.loader is not None
sentinel = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sentinel)


RUN = {
    "name": "Milestone verification",
    "path": ".github/workflows/verify.yml",
    "event": "pull_request",
    "head_sha": "a" * 40,
}
SENTINEL_JOB = {
    "name": "verify",
    "conclusion": "failure",
    "steps": [{"name": "Reject draft pull request", "conclusion": "failure"}],
}


class ExactSentinelEvidenceTests(unittest.TestCase):
    def test_trusted_exact_sentinel_is_suppressed(self):
        self.assertTrue(sentinel.classify_sentinel_only(RUN, [SENTINEL_JOB], True))

    def test_untrusted_exact_evidence_fails_open(self):
        self.assertFalse(sentinel.classify_sentinel_only(RUN, [SENTINEL_JOB], False))

    def test_whitespace_or_extra_failed_steps_do_not_match(self):
        whitespace = {
            **SENTINEL_JOB,
            "steps": [{"name": " Reject draft pull request", "conclusion": "failure"}],
        }
        extra = {
            **SENTINEL_JOB,
            "steps": [
                {"name": "Reject draft pull request", "conclusion": "failure"},
                {"name": "Upload diagnostics", "conclusion": "failure"},
            ],
        }
        self.assertFalse(sentinel.classify_sentinel_only(RUN, [whitespace], True))
        self.assertFalse(sentinel.classify_sentinel_only(RUN, [extra], True))

    def test_other_failure_disables_sentinel_only(self):
        other = {"name": "verify (amd64)", "conclusion": "failure", "steps": []}
        self.assertFalse(
            sentinel.classify_sentinel_only(RUN, [SENTINEL_JOB, other], True)
        )


class MalformedEvidenceTests(unittest.TestCase):
    def test_jobs_container_shapes_are_rejected(self):
        for jobs in (None, {}, "jobs"):
            with self.subTest(jobs=jobs):
                with self.assertRaises(ValueError):
                    sentinel.validate_jobs_payload({"jobs": jobs, "total_count": 0})

    def test_job_and_step_container_shapes_are_rejected(self):
        with self.assertRaises(ValueError):
            sentinel.validate_jobs_payload({"jobs": [None], "total_count": 1})
        with self.assertRaises(ValueError):
            sentinel.validate_jobs_payload(
                {"jobs": [{"id": 1, "steps": None}], "total_count": 1}
            )
        with self.assertRaises(ValueError):
            sentinel.validate_jobs_payload(
                {"jobs": [{"id": 1, "steps": [None]}], "total_count": 1}
            )
        with self.assertRaises(ValueError):
            sentinel.exact_failed_step_names(
                {"name": "verify", "conclusion": "failure", "steps": None}
            )
        with self.assertRaises(ValueError):
            sentinel.exact_failed_step_names(
                {"name": "verify", "conclusion": "failure", "steps": [None]}
            )

    def test_cli_writes_false_for_malformed_event_root(self):
        self.assert_cli_output(json.dumps([]), "false")

    def test_cli_writes_false_for_malformed_jobs_payload(self):
        event = {"workflow_run": dict(RUN)}
        with mock.patch.object(
            sentinel,
            "fetch_jobs",
            side_effect=ValueError("jobs response is incomplete"),
        ):
            self.assert_cli_output(json.dumps(event), "false")

    def test_cli_writes_true_only_for_trusted_exact_sentinel(self):
        event = {"workflow_run": dict(RUN)}
        with (
            mock.patch.object(sentinel, "fetch_jobs", return_value=[SENTINEL_JOB]),
            mock.patch.object(sentinel, "sentinel_trust_for", return_value=True),
        ):
            self.assert_cli_output(json.dumps(event), "true")
        with (
            mock.patch.object(sentinel, "fetch_jobs", return_value=[SENTINEL_JOB]),
            mock.patch.object(sentinel, "sentinel_trust_for", return_value=False),
        ):
            self.assert_cli_output(json.dumps(event), "false")

    def assert_cli_output(self, event_json, expected):
        with tempfile.TemporaryDirectory() as tmp:
            event_path = os.path.join(tmp, "event.json")
            output_path = os.path.join(tmp, "output")
            with open(event_path, "w", encoding="utf-8") as handle:
                handle.write(event_json)
            with open(output_path, "w", encoding="utf-8") as handle:
                pass
            env = {
                "EVENT_NAME": "workflow_run",
                "EVENT_PATH": event_path,
                "GITHUB_OUTPUT": output_path,
                "RUN_ID": "100",
                "REPOSITORY": "GroepOnline/Smart-load-orchestra",
                "GH_TOKEN": "test-token",
            }
            with mock.patch.dict(os.environ, env, clear=False):
                self.assertEqual(sentinel.main(), 0)
            with open(output_path, encoding="utf-8") as handle:
                self.assertIn(f"sentinel_only={expected}\n", handle.read())


class JobsPaginationTests(unittest.TestCase):
    def test_fetch_jobs_reads_all_bounded_pages(self):
        total = 101

        def payload(page):
            count = 100 if page == 1 else 1
            start = (page - 1) * 100 + 1
            return json.dumps(
                {
                    "total_count": total,
                    "jobs": [
                        {"id": index, "name": f"job-{index}", "steps": []}
                        for index in range(start, start + count)
                    ],
                }
            ).encode()

        urls = []

        def fake_request(
            url,
            token,
            accept="application/vnd.github+json",
            max_bytes=sentinel.MAX_JOBS_BYTES,
        ):
            urls.append(url)
            page = int(
                urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)["page"][0]
            )
            return payload(page)

        with mock.patch.object(
            sentinel, "github_json_request", side_effect=fake_request
        ):
            jobs = sentinel.fetch_jobs("o/r", 123, "token")
        self.assertEqual(len(jobs), total)
        self.assertEqual(len(urls), 2)
        self.assertIn("page=1", urls[0])
        self.assertIn("page=2", urls[1])

    def test_fetch_jobs_rejects_duplicate_job_ids_across_pages(self):
        pages = {
            1: {
                "total_count": 101,
                "jobs": [{"id": index, "steps": []} for index in range(1, 101)],
            },
            2: {"total_count": 101, "jobs": [{"id": 100, "steps": []}]},
        }

        def fake_request(
            url,
            token,
            accept="application/vnd.github+json",
            max_bytes=sentinel.MAX_JOBS_BYTES,
        ):
            page = int(url.rsplit("page=", 1)[1])
            return json.dumps(pages[page]).encode()

        with mock.patch.object(
            sentinel, "github_json_request", side_effect=fake_request
        ):
            with self.assertRaisesRegex(ValueError, "repeats a job id"):
                sentinel.fetch_jobs("o/r", 123, "token")

    def test_fetch_jobs_rejects_total_count_mutation_between_pages(self):
        responses = {
            1: {
                "total_count": 101,
                "jobs": [{"id": index, "steps": []} for index in range(1, 101)],
            },
            2: {"total_count": 102, "jobs": [{"id": 100, "steps": []}]},
        }

        def fake_request(
            url,
            token,
            accept="application/vnd.github+json",
            max_bytes=sentinel.MAX_JOBS_BYTES,
        ):
            page = int(
                urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)["page"][0]
            )
            return json.dumps(responses[page]).encode()

        with mock.patch.object(
            sentinel, "github_json_request", side_effect=fake_request
        ):
            with self.assertRaisesRegex(ValueError, "total_count changed"):
                sentinel.fetch_jobs("o/r", 123, "token")


class GitHubRequestHardeningTests(unittest.TestCase):
    def test_response_and_pagination_bounds_are_exact(self):
        self.assertEqual(sentinel.MAX_JOBS_BYTES, 8 * 1024 * 1024)
        self.assertEqual(sentinel.MAX_WORKFLOW_BYTES, 1024 * 1024)
        self.assertEqual(sentinel.MAX_TRUST_CONFIG_BYTES, 64 * 1024)
        self.assertEqual(sentinel.MAX_JOBS_PAGES, 10)

    def test_github_request_uses_no_redirect_headers_timeout_and_bound(self):
        payload = b"{}"
        captured = {}

        class Response:
            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, traceback):
                return False

            def read(self, limit):
                captured["limit"] = limit
                return payload

        class Opener:
            def open(self, request, timeout):
                captured["request"] = request
                captured["timeout"] = timeout
                return Response()

        handlers = []

        def fake_build_opener(*args):
            handlers.extend(args)
            return Opener()

        with mock.patch.object(
            sentinel.urllib.request, "build_opener", side_effect=fake_build_opener
        ):
            self.assertEqual(
                sentinel.github_json_request("https://api.github.com/test", "token"),
                payload,
            )
        self.assertTrue(any(handler is sentinel.NoRedirect for handler in handlers))
        self.assertIsNone(
            sentinel.NoRedirect().redirect_request(None, None, None, None, None, None)
        )
        request = captured["request"]
        self.assertEqual(request.get_header("Authorization"), "Bearer token")
        self.assertEqual(request.get_header("Accept"), "application/vnd.github+json")
        self.assertEqual(request.get_header("X-github-api-version"), "2026-03-10")
        self.assertEqual(
            request.get_header("User-agent"), "chefgroep-exec-insight/0.1.0"
        )
        self.assertEqual(captured["timeout"], 30)
        self.assertEqual(captured["limit"], sentinel.MAX_JOBS_BYTES + 1)

    def test_github_request_rejects_overlarge_response(self):
        class Response:
            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, traceback):
                return False

            def read(self, limit):
                return b"x" * limit

        class Opener:
            def open(self, request, timeout):
                return Response()

        with mock.patch.object(
            sentinel.urllib.request, "build_opener", return_value=Opener()
        ):
            with self.assertRaisesRegex(ValueError, "bounded size"):
                sentinel.github_json_request(
                    "https://api.github.com/test", "token", max_bytes=3
                )

    def test_read_bounded_file_rejects_overlarge_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "bounded"
            path.write_bytes(b"123")
            self.assertEqual(sentinel.read_bounded_file(path, 3, "test input"), b"123")
            with self.assertRaisesRegex(ValueError, "bounded size"):
                sentinel.read_bounded_file(path, 2, "test input")

    def test_fetch_head_workflow_uses_raw_bounded_exact_sha_endpoint(self):
        with mock.patch.object(
            sentinel, "github_json_request", return_value=b"workflow"
        ) as request:
            self.assertEqual(
                sentinel.fetch_head_workflow(
                    "o/r", ".github/workflows/verify.yml", "a" * 40, "token"
                ),
                b"workflow",
            )
        request.assert_called_once_with(
            f"https://api.github.com/repos/o/r/contents/.github/workflows/verify.yml?ref={'a' * 40}",
            "token",
            accept="application/vnd.github.raw+json",
            max_bytes=sentinel.MAX_WORKFLOW_BYTES,
        )

    def test_fetch_head_workflow_rejects_non_exact_sha_refs(self):
        for invalid in (
            None,
            "",
            "a" * 39,
            "a" * 41,
            "g" * 40,
            "A" * 40,
            "refs/heads/main",
        ):
            with self.subTest(invalid=invalid):
                with self.assertRaises(ValueError):
                    sentinel.fetch_head_workflow(
                        "o/r", ".github/workflows/verify.yml", invalid, "token"
                    )


def canonical_workflow_bytes(filename="verify.yml"):
    return (REPO / ".github" / "workflows" / filename).read_bytes()


def canonical_script_bytes():
    return SENTINEL_PATH.read_bytes()


def write_default_workflow(root, filename, data):
    directory = Path(root) / ".github" / "workflows"
    directory.mkdir(parents=True, exist_ok=True)
    (directory / filename).write_bytes(data)


def write_contract_files(root, workflow_data=None, script_data=None):
    write_default_workflow(
        root,
        "error-to-insight.yml",
        canonical_workflow_bytes("error-to-insight.yml")
        if workflow_data is None
        else workflow_data,
    )
    script_target = Path(root) / "scripts" / "error_to_insight_sentinel.py"
    script_target.parent.mkdir(parents=True, exist_ok=True)
    script_target.write_bytes(
        canonical_script_bytes() if script_data is None else script_data
    )


def write_trust_config(root):
    target = Path(root) / sentinel.SENTINEL_TRUST_CONFIG
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes((REPO / sentinel.SENTINEL_TRUST_CONFIG).read_bytes())


class TrustedWorkflowTests(unittest.TestCase):
    def test_equal_head_blob_is_trusted_and_mutation_is_not(self):
        workflow = canonical_workflow_bytes()
        with tempfile.TemporaryDirectory() as tmp:
            write_default_workflow(tmp, "verify.yml", workflow)
            write_contract_files(tmp)
            write_trust_config(tmp)
            with mock.patch.object(
                sentinel, "fetch_head_workflow", return_value=workflow
            ):
                self.assertTrue(sentinel.sentinel_trust_for(RUN, "o/r", "token", tmp))
            with mock.patch.object(
                sentinel, "fetch_head_workflow", return_value=workflow + b"# mutation\n"
            ):
                self.assertFalse(sentinel.sentinel_trust_for(RUN, "o/r", "token", tmp))

    def test_default_workflow_drift_is_not_trusted_even_when_head_matches_it(self):
        workflow = canonical_workflow_bytes() + b"# drift\n"
        with tempfile.TemporaryDirectory() as tmp:
            write_default_workflow(tmp, "verify.yml", workflow)
            write_contract_files(tmp)
            write_trust_config(tmp)
            with mock.patch.object(
                sentinel, "fetch_head_workflow", return_value=workflow
            ):
                self.assertFalse(sentinel.sentinel_trust_for(RUN, "o/r", "token", tmp))

    def test_contract_workflow_drift_is_not_trusted(self):
        workflow = canonical_workflow_bytes()
        with tempfile.TemporaryDirectory() as tmp:
            write_default_workflow(tmp, "verify.yml", workflow)
            write_contract_files(
                tmp,
                workflow_data=canonical_workflow_bytes("error-to-insight.yml")
                + b"# drift\n",
            )
            write_trust_config(tmp)
            with self.assertRaisesRegex(ValueError, "contract workflow"):
                sentinel.trusted_workflow_digests(tmp)
            with mock.patch.object(
                sentinel, "fetch_head_workflow", return_value=workflow
            ):
                self.assertFalse(sentinel.sentinel_trust_for(RUN, "o/r", "token", tmp))

        with tempfile.TemporaryDirectory() as tmp:
            write_default_workflow(tmp, "verify.yml", workflow)
            write_contract_files(tmp)
            config = json.loads(
                (REPO / sentinel.SENTINEL_TRUST_CONFIG).read_text(encoding="utf-8")
            )
            config["contract_workflows"][".github/workflows/error-to-insight.yml"] = (
                "0" * 64
            )
            target = Path(tmp) / sentinel.SENTINEL_TRUST_CONFIG
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(json.dumps(config), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "contract workflow"):
                sentinel.trusted_workflow_digests(tmp)
            with mock.patch.object(
                sentinel, "fetch_head_workflow", return_value=workflow
            ):
                self.assertFalse(sentinel.sentinel_trust_for(RUN, "o/r", "token", tmp))

    def test_contract_script_drift_is_not_trusted(self):
        workflow = canonical_workflow_bytes()
        with tempfile.TemporaryDirectory() as tmp:
            write_default_workflow(tmp, "verify.yml", workflow)
            write_contract_files(
                tmp, script_data=canonical_script_bytes() + b"# drift\n"
            )
            write_trust_config(tmp)
            with self.assertRaisesRegex(ValueError, "contract script"):
                sentinel.trusted_workflow_digests(tmp)
            with mock.patch.object(
                sentinel, "fetch_head_workflow", return_value=workflow
            ):
                self.assertFalse(sentinel.sentinel_trust_for(RUN, "o/r", "token", tmp))

    def test_pinned_digests_match_canonical_workflows(self):
        for path, expected in sentinel.trusted_workflow_digests(REPO).items():
            with self.subTest(path=path):
                raw = (REPO / path).read_bytes()
                self.assertEqual(hashlib.sha256(raw).hexdigest(), expected)
                self.assertEqual(sentinel.trusted_default_workflow(path, REPO), raw)

    def test_canonical_workflows_contain_exactly_one_canonical_sentinel_step(self):
        sentinel_step = "\n".join(
            [
                "      - name: Reject draft pull request",
                "        if: github.event_name == 'pull_request' && github.event.pull_request.draft == true",
                "        run: |",
                '          echo "::error::draft PR is not admitted; ready_for_review reruns exact validation"',
                "          exit 1",
            ]
        )
        for filename in ("verify.yml", "hygiene.yml"):
            with self.subTest(filename=filename):
                text = canonical_workflow_bytes(filename).decode("utf-8")
                self.assertEqual(text.count(sentinel_step), 1)
                self.assertEqual(text.count("Reject draft pull request"), 1)

    def test_deeply_nested_trust_config_fails_open_without_raising(self):
        workflow = canonical_workflow_bytes()
        nested = '{"a":' * 10000 + "1" + "}" * 10000
        self.assertLess(len(nested), sentinel.MAX_TRUST_CONFIG_BYTES)
        with self.assertRaises(RecursionError):
            json.loads(nested)
        with tempfile.TemporaryDirectory() as tmp:
            write_default_workflow(tmp, "verify.yml", workflow)
            write_contract_files(tmp)
            write_trust_config(tmp)
            target = Path(tmp) / sentinel.SENTINEL_TRUST_CONFIG
            target.write_text(nested, encoding="utf-8")
            with mock.patch.object(
                sentinel, "fetch_head_workflow", return_value=workflow
            ):
                self.assertFalse(sentinel.sentinel_trust_for(RUN, "o/r", "token", tmp))

    def test_malformed_trust_config_fails_open(self):
        workflow = canonical_workflow_bytes()
        malformed_configs = [
            '{"schema_version": 1, "workflows": {".github/workflows/verify.yml": "not-hex"}}',
            '{"schema_version": true, "workflows": {}, "contract_workflows": {}}',
            '{"schema_version": 1, "schema_version": 1, "workflows": {}, "contract_workflows": {}}',
        ]
        for raw_config in malformed_configs:
            with self.subTest(raw_config=raw_config):
                with tempfile.TemporaryDirectory() as tmp:
                    write_default_workflow(tmp, "verify.yml", workflow)
                    target = Path(tmp) / sentinel.SENTINEL_TRUST_CONFIG
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_text(raw_config, encoding="utf-8")
                    with mock.patch.object(
                        sentinel, "fetch_head_workflow", return_value=workflow
                    ):
                        self.assertFalse(
                            sentinel.sentinel_trust_for(RUN, "o/r", "token", tmp)
                        )

    def test_same_display_name_on_another_workflow_path_is_not_trusted(self):
        wrong_path = {**RUN, "path": ".github/workflows/copycat.yml"}
        with tempfile.TemporaryDirectory() as tmp:
            write_default_workflow(tmp, "verify.yml", canonical_workflow_bytes())
            write_trust_config(tmp)
            with mock.patch.object(
                sentinel,
                "fetch_head_workflow",
                side_effect=AssertionError("must not fetch"),
            ):
                self.assertFalse(
                    sentinel.sentinel_trust_for(wrong_path, "o/r", "token", tmp)
                )
                evidence = sentinel.sentinel_trust_evidence(
                    wrong_path, "o/r", "token", tmp
                )
        self.assertFalse(evidence["sentinel_trusted"])
        self.assertNotIn("sentinel_workflow_path", evidence)
        self.assertNotIn("sentinel_workflow_sha256", evidence)

    def test_oversized_default_workflow_records_bounded_evidence_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            write_default_workflow(
                tmp, "verify.yml", b"x" * (sentinel.MAX_WORKFLOW_BYTES + 1)
            )
            write_trust_config(tmp)
            evidence = sentinel.sentinel_trust_evidence(RUN, "o/r", "token", tmp)
        self.assertFalse(evidence["sentinel_trusted"])
        self.assertEqual(evidence["sentinel_workflow_evidence_error"], "ValueError")

    def test_missing_default_workflow_records_evidence_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(
                sentinel,
                "fetch_head_workflow",
                side_effect=AssertionError("must not fetch"),
            ):
                evidence = sentinel.sentinel_trust_evidence(RUN, "o/r", "token", tmp)
        self.assertFalse(evidence["sentinel_trusted"])
        self.assertEqual(
            evidence["sentinel_workflow_evidence_error"], "FileNotFoundError"
        )
        self.assertNotIn("sentinel_workflow_path", evidence)
        self.assertNotIn("sentinel_workflow_sha256", evidence)


if __name__ == "__main__":
    unittest.main()
