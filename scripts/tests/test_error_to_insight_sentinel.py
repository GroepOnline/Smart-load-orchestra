import importlib.util
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

REPO = Path(__file__).resolve().parents[2]
SENTINEL_PATH = REPO / "scripts" / "error_to_insight_sentinel.py"
spec = importlib.util.spec_from_file_location("error_to_insight_sentinel", SENTINEL_PATH)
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


class ExactSentinelShapeTests(unittest.TestCase):
    def test_trusted_exact_sentinel_is_suppressed(self):
        self.assertTrue(sentinel.classify_sentinel_only(RUN, [SENTINEL_JOB], True))

    def test_untrusted_exact_shape_fails_open(self):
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
        self.assertFalse(sentinel.classify_sentinel_only(RUN, [SENTINEL_JOB, other], True))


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
            sentinel.validate_jobs_payload({"jobs": [{"steps": None}], "total_count": 1})
        with self.assertRaises(ValueError):
            sentinel.validate_jobs_payload({"jobs": [{"steps": [None]}], "total_count": 1})
        with self.assertRaises(ValueError):
            sentinel.exact_failed_step_names({"name": "verify", "conclusion": "failure", "steps": None})
        with self.assertRaises(ValueError):
            sentinel.exact_failed_step_names({"name": "verify", "conclusion": "failure", "steps": [None]})

    def test_cli_writes_false_for_malformed_event_root(self):
        self.assert_cli_output(json.dumps([]), "false")

    def test_cli_writes_false_for_malformed_jobs_payload(self):
        event = {"workflow_run": dict(RUN)}
        with mock.patch.object(sentinel, "fetch_jobs", side_effect=ValueError("jobs response is incomplete")):
            self.assert_cli_output(json.dumps(event), "false")

    def test_cli_writes_true_only_for_trusted_exact_sentinel(self):
        event = {"workflow_run": dict(RUN)}
        with mock.patch.object(sentinel, "fetch_jobs", return_value=[SENTINEL_JOB]), mock.patch.object(
            sentinel, "sentinel_trust_for", return_value=True
        ):
            self.assert_cli_output(json.dumps(event), "true")
        with mock.patch.object(sentinel, "fetch_jobs", return_value=[SENTINEL_JOB]), mock.patch.object(
            sentinel, "sentinel_trust_for", return_value=False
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


def sentinel_workflow():
    fragments = sentinel.DRAFT_SENTINEL_STEP_FRAGMENTS
    return "\n".join(
        [
            "jobs:",
            "  verify:",
            "    steps:",
            "      " + fragments[0],
            "        " + fragments[1],
            "        run: |",
            "          " + fragments[2],
            "          " + fragments[3],
        ]
    ) + "\n"


class TrustedWorkflowTests(unittest.TestCase):
    def test_equal_head_blob_is_trusted_and_mutation_is_not(self):
        workflow = sentinel_workflow()
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, ".github", "workflows")
            os.makedirs(path)
            with open(os.path.join(path, "verify.yml"), "w", encoding="utf-8") as handle:
                handle.write(workflow)
            with mock.patch.object(sentinel, "fetch_head_workflow", return_value=workflow.encode()):
                self.assertTrue(sentinel.sentinel_trust_for(RUN, "o/r", "token", tmp))
            with mock.patch.object(sentinel, "fetch_head_workflow", return_value=(workflow + "# mutation\n").encode()):
                self.assertFalse(sentinel.sentinel_trust_for(RUN, "o/r", "token", tmp))

    def test_same_display_name_on_another_workflow_path_is_not_trusted(self):
        wrong_path = {**RUN, "path": ".github/workflows/copycat.yml"}
        workflow = sentinel_workflow()
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, ".github", "workflows")
            os.makedirs(path)
            with open(os.path.join(path, "verify.yml"), "w", encoding="utf-8") as handle:
                handle.write(workflow)
            with mock.patch.object(sentinel, "fetch_head_workflow", side_effect=AssertionError("must not fetch")):
                self.assertFalse(sentinel.sentinel_trust_for(wrong_path, "o/r", "token", tmp))
                evidence = sentinel.sentinel_trust_evidence(wrong_path, "o/r", "token", tmp)
        self.assertFalse(evidence["sentinel_trusted"])
        self.assertNotIn("sentinel_workflow_path", evidence)
        self.assertNotIn("sentinel_workflow_sha256", evidence)

    def test_commented_or_detached_sentinel_text_is_not_trusted(self):
        active = sentinel_workflow()
        commented = "".join("# " + line + "\n" for line in active.splitlines())
        detached = active.replace("        if: github.event_name", "        # if: github.event_name")
        scalar_only = active.replace("        " + sentinel.DRAFT_SENTINEL_STEP_FRAGMENTS[1] + "\n", "          " + sentinel.DRAFT_SENTINEL_STEP_FRAGMENTS[1] + "\n")
        scalar_fake_step = "\n".join(
            [
                "jobs:",
                "  verify:",
                "    steps:",
                "      - name: Prepare",
                "        run: |",
                "          " + sentinel.DRAFT_SENTINEL_STEP_FRAGMENTS[0],
                "            " + sentinel.DRAFT_SENTINEL_STEP_FRAGMENTS[1],
                "            run: |",
                "              " + sentinel.DRAFT_SENTINEL_STEP_FRAGMENTS[2],
                "              " + sentinel.DRAFT_SENTINEL_STEP_FRAGMENTS[3],
            ]
        ) + "\n"
        self.assertTrue(sentinel.active_draft_sentinel_shape(active))
        self.assertFalse(sentinel.active_draft_sentinel_shape(commented))
        self.assertFalse(sentinel.active_draft_sentinel_shape(detached))
        self.assertFalse(sentinel.active_draft_sentinel_shape(scalar_only))
        self.assertFalse(sentinel.active_draft_sentinel_shape(scalar_fake_step))

    def test_missing_default_workflow_records_evidence_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(sentinel, "fetch_head_workflow", side_effect=AssertionError("must not fetch")):
                evidence = sentinel.sentinel_trust_evidence(RUN, "o/r", "token", tmp)
        self.assertFalse(evidence["sentinel_trusted"])
        self.assertEqual(evidence["sentinel_workflow_evidence_error"], "FileNotFoundError")
        self.assertNotIn("sentinel_workflow_path", evidence)
        self.assertNotIn("sentinel_workflow_sha256", evidence)

    def test_refactored_default_workflow_is_not_trusted(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, ".github", "workflows")
            os.makedirs(path)
            with open(os.path.join(path, "verify.yml"), "w", encoding="utf-8") as handle:
                handle.write("- name: Reject draft pull request\n")
            with mock.patch.object(sentinel, "fetch_head_workflow", return_value=b"- name: Reject draft pull request\n"):
                self.assertFalse(sentinel.sentinel_trust_for(RUN, "o/r", "token", tmp))


if __name__ == "__main__":
    unittest.main()
