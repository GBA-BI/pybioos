import io
import json
import tempfile
import unittest
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from unittest.mock import Mock, call, patch

import pandas as pd

from bioos import bioos_workflow, bw_status_check
from bioos.cli.main import main
from bioos.config import Config
from bioos.resource.workflows import UNKNOWN, Run, Submission, Workflow


def invoke(*argv):
    stdout, stderr = io.StringIO(), io.StringIO()
    with redirect_stdout(stdout), redirect_stderr(stderr):
        code = main(argv)
    return code, stdout.getvalue(), stderr.getvalue()


class TestWorkflowSubmit(unittest.TestCase):
    argv = (
        "workflow", "submit", "--workspace-name", "workspace",
        "--workflow-name", "workflow", "--input-json", "unused.json", "--output", "json",
    )

    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.service = stack.enter_context(patch.object(Config, "service")).return_value
        self.service.create_submission.return_value = {"ID": self._testMethodName}
        self.service.list_submissions.return_value = {"Items": []}
        workflow = Workflow.__new__(Workflow)
        workflow.name = "workflow"
        workflow.workspace_id = "workspace-id"
        workflow.bucket = "bucket"
        stack.enter_context(patch.object(Workflow, "get_cluster", "cluster-id"))
        stack.enter_context(patch.object(Workflow, "id", "workflow-id"))

        adapter = object.__new__(bioos_workflow.Bioos_workflow)
        adapter.workflow_name = "workflow"
        adapter.workspace_id = workflow.workspace_id
        adapter.wf = workflow
        adapter.logger = Mock()
        self.params = {
            "inputs": "{}", "outputs": "{}", "submission_desc": "test", "call_caching": True,
        }
        adapter.params_submit = self.params
        self.workflow = workflow
        stack.enter_context(patch.object(type(adapter), "preprocess2"))
        self.postprocess = stack.enter_context(patch.object(type(adapter), "postprocess"))
        self.sleep = stack.enter_context(patch.object(bioos_workflow.time, "sleep"))
        stack.enter_context(patch.object(bioos_workflow, "login_to_bioos"))
        stack.enter_context(patch.object(bioos_workflow, "Bioos_workflow", return_value=adapter))

    def assert_receipt(self, code, stdout, stderr):
        self.assertEqual((code, stderr), (0, ""))
        receipt = json.loads(stdout)
        self.assertIn(f"Submission ID: {self._testMethodName}.", receipt)
        return receipt

    def test_submit_reports_id_before_runs_exist(self):
        for runs_response in ({}, {"Items": None}, {"Items": []}):
            with self.subTest(response=runs_response):
                self.service.reset_mock()
                self.service.list_runs.return_value = runs_response
                receipt = self.assert_receipt(*invoke(*self.argv))
                self.assertNotIn("Run IDs:", receipt)
                self.service.create_submission.assert_called_once()
                self.service.list_submissions.assert_not_called()

    def test_submit_includes_run_ids_when_available(self):
        self.service.list_runs.return_value = {"Items": [{"ID": "run-ready", "Status": "Running"}]}
        receipt = self.assert_receipt(*invoke(*self.argv))
        self.assertIn("Run IDs: run-ready.", receipt)
        self.service.create_submission.assert_called_once()

    def test_failed_lookup_keeps_successful_create_receipt(self):
        self.service.list_runs.side_effect = TimeoutError("ListRuns timed out")
        self.assert_receipt(*invoke(*self.argv))
        self.service.create_submission.assert_called_once()

    def test_failed_create_does_not_query_runs(self):
        self.service.create_submission.side_effect = PermissionError("CreateSubmission denied")
        code, stdout, stderr = invoke(*self.argv)
        self.assertEqual((code, stdout), (1, ""))
        self.assertEqual(json.loads(stderr)["error"], "CreateSubmission denied")
        self.service.create_submission.assert_called_once()
        self.service.list_runs.assert_not_called()

    def test_create_without_id_reports_ambiguous_receipt(self):
        self.service.create_submission.return_value = {}
        code, stdout, stderr = invoke(*self.argv)
        self.assertEqual((code, stdout), (1, ""))
        self.assertIn("Verify the submission before retrying", json.loads(stderr)["error"])
        self.service.list_runs.assert_not_called()

    def test_monitor_and_download_discover_late_runs(self):
        for flag in ("--monitor", "--download-results"):
            with self.subTest(flag=flag):
                self.service.reset_mock()
                self.sleep.reset_mock()
                self.postprocess.reset_mock()
                submissions = iter([{}, {"Items": None}, {"Items": [{"ID": flag, "Status": "Succeeded"}]}])

                def list_runs(params):
                    if params.get("PageSize") == 0:
                        return next(submissions)
                    return {"Items": [{"ID": flag, "Status": "Succeeded"}]}

                self.service.list_runs.side_effect = list_runs
                receipt = self.assert_receipt(*invoke(*self.argv, flag, "--monitor-interval", "2"))
                self.assertIn(f"Run IDs: {flag}.", receipt)
                self.assertEqual(self.sleep.call_args_list, [call(2), call(2), call(60)])
                self.postprocess.assert_called_once_with(download=flag == "--download-results", download_dir=".")
                self.service.create_submission.assert_called_once()

    def test_monitor_stops_when_terminal_submission_has_no_runs(self):
        self.service.list_runs.return_value = {}
        self.service.list_submissions.return_value = {"Items": [{"Status": "Failed"}]}
        self.assert_receipt(*invoke(*self.argv, "--monitor"))
        self.assertEqual(self.service.list_runs.call_count, 2)
        self.postprocess.assert_not_called()
        self.sleep.assert_not_called()

    def test_batch_monitor_waits_for_second_run_to_become_visible(self):
        self.params.update(data_model_name="batch", row_ids=["tmp_0", "tmp_1"])
        first = {"ID": "batch-run-1", "Status": "Succeeded"}
        second = {"ID": "batch-run-2", "Status": "Succeeded"}
        visible_runs = iter([[first], [first, second]])
        self.service.list_submissions.return_value = {"Items": [{"Status": "Running"}]}

        def list_runs(params):
            if params.get("PageSize") == 0:
                return {"Items": next(visible_runs)}
            return {"Items": [first if params["Filter"]["IDs"] == [first["ID"]] else second]}

        self.service.list_runs.side_effect = list_runs
        with patch.object(self.workflow, "query_data_model_id", return_value="model"):
            receipt = self.assert_receipt(*invoke(*self.argv, "--monitor", "--monitor-interval", "2"))
        self.assertIn("Run IDs: batch-run-1, batch-run-2.", receipt)
        self.assertEqual(self.sleep.call_args_list, [call(2), call(60)])
        self.postprocess.assert_called_once()
        self.service.create_submission.assert_called_once()

    def test_batch_monitor_reports_partial_runs_at_terminal_submission(self):
        self.params.update(data_model_name="batch", row_ids=["tmp_0", "tmp_1"])
        self.service.list_runs.return_value = {"Items": [{"ID": "only-run", "Status": "Succeeded"}]}
        self.service.list_submissions.return_value = {"Items": [{"Status": "Failed"}]}

        with patch.object(self.workflow, "query_data_model_id", return_value="model"):
            code, stdout, stderr = invoke(*self.argv, "--download-results")

        self.assertEqual((code, stdout), (1, ""))
        error = json.loads(stderr)["error"]
        self.assertIn(f"Submission ID: {self._testMethodName}.", error)
        self.assertIn("reached Failed, but only 1 of 2 expected runs are visible", error)
        self.sleep.assert_not_called()
        self.postprocess.assert_not_called()
        self.service.create_submission.assert_called_once()

    def test_monitor_recovers_from_initial_read_error_and_waits_until_runs_finish(self):
        status = "Running"

        def list_runs(params):
            if self.service.list_runs.call_count == 1:
                raise TimeoutError("first lookup failed")
            return {"Items": [{"ID": "run-after-timeout", "Status": status}]}

        def advance(interval):
            nonlocal status
            if self.sleep.call_count == 2:
                status = "Succeeded"
                Run.sync.cache_clear()

        self.service.list_runs.side_effect = list_runs
        self.sleep.side_effect = advance
        receipt = self.assert_receipt(*invoke(*self.argv, "--monitor", "--monitor-interval", "2"))
        self.assertIn("Run IDs: run-after-timeout.", receipt)
        self.assertEqual(self.sleep.call_args_list, [call(2), call(2), call(60)])
        self.postprocess.assert_called_once_with(download=False, download_dir=".")
        self.service.create_submission.assert_called_once()

    def test_monitor_error_identifies_the_created_submission(self):
        self.service.list_runs.side_effect = [{}, TimeoutError("ListRuns timed out")]
        code, _, stderr = invoke(*self.argv, "--monitor")
        self.assertEqual(code, 1)
        error = json.loads(stderr)["error"]
        self.assertIn(f"Workflow was submitted. Submission ID: {self._testMethodName}.", error)
        self.assertIn("ListRuns timed out", error)
        self.service.create_submission.assert_called_once()
        self.postprocess.assert_not_called()

    def test_sdk_submit_still_returns_run_list(self):
        self.service.list_runs.return_value = {"Items": [{"ID": "sdk-run", "Status": "Running"}]}
        runs = self.workflow.submit(**self.params)
        self.assertIsInstance(runs, list)
        self.assertIsInstance(runs[0], Run)
        self.assertEqual((runs[0].id, runs[0].submission), ("sdk-run", self._testMethodName))
        self.service.create_submission.assert_called_once()

    def test_sdk_preserves_read_error_type(self):
        self.service.list_runs.side_effect = TimeoutError("ListRuns timed out")
        with self.assertRaisesRegex(TimeoutError, "ListRuns timed out"):
            self.workflow.submit(**self.params)
        self.service.create_submission.assert_called_once()


class TestWorkflowEmptyItems(unittest.TestCase):
    def test_empty_items_in_run_and_submission_resources(self):
        responses = ({}, {"Items": None}, {"Items": []})
        for index, response in enumerate(responses):
            with self.subTest(response=response), patch.object(Config, "service") as service:
                service.return_value.list_runs.return_value = response
                service.return_value.list_submissions.return_value = response
                run = Run("workspace", f"empty-run-{index}", "submission")
                submission = Submission("workspace", f"empty-submission-{index}")
                self.assertEqual(run.status, UNKNOWN)
                self.assertEqual(submission.status, UNKNOWN)
                self.assertEqual(submission.runs, [])

                service.return_value.list_submissions.return_value = {
                    "Items": [{"Status": "Running", "DataModelID": "model"}],
                }
                service.return_value.list_data_models.return_value = response
                submission = Submission("workspace", f"empty-metadata-{index}")
                self.assertEqual(submission.status, "Running")
                self.assertEqual(submission.data_model_rows, [])
                self.assertEqual(submission.data_model, UNKNOWN)
                service.return_value.list_data_models.assert_called_once_with({"WorkspaceID": "workspace"})


class TestWorkflowDownloads(unittest.TestCase):
    def setUp(self):
        self.workflow = object.__new__(bioos_workflow.Bioos_workflow)
        self.workflow.submission_id = "submission"
        self.workflow.workspace_id = "workspace"
        self.workflow.logger = Mock()
        self.files = Mock(bucket="workspace-bucket")
        self.workflow.ws = Mock(files=self.files)
        service_patch = patch.object(Config, "service")
        service = service_patch.start().return_value
        self.addCleanup(service_patch.stop)
        self.list_submissions = service.list_submissions
        self.list_submissions.return_value = {
            "Items": [{
                "ID": "submission",
                "FinalExecutionDir": "s3://workspace-bucket/custom-runs/submission",
            }],
        }

    def test_download_recursively_lists_the_submission_prefix(self):
        key = "custom-runs/submission/workflow/task/execution/results.tsv"
        self.files.list.return_value = pd.DataFrame({"key": ["custom-runs/submission/", key]})
        self.files.download.return_value = True
        with tempfile.TemporaryDirectory() as target:
            self.workflow.postprocess(download=True, download_dir=target)
        self.list_submissions.assert_called_once_with({
            "WorkspaceID": "workspace", "Filter": {"IDs": ["submission"]},
        })
        self.files.list.assert_called_once_with(prefix="custom-runs/submission/", recursive=True)
        self.files.download.assert_called_once_with([key], target, flatten=False)

    def test_missing_execution_dir_matches_only_exact_submission_directory(self):
        wanted = "older-layout/submission/results.tsv"
        self.files.list.return_value = pd.DataFrame({"key": [
            wanted,
            "older-layout/submission-copy/results.tsv",
            "older-layout/other/submission",
            "older-layout/submission/",
        ]})
        self.files.download.return_value = True
        for response in (
            {"Items": [{"ID": "submission"}]},
            {"Items": [{"ID": "submission", "FinalExecutionDir": None}]},
            {"Items": [{"ID": "other", "FinalExecutionDir": "s3://workspace-bucket/other"}]},
            {"Items": []},
            {"Items": None},
            {},
        ):
            with self.subTest(response=response), tempfile.TemporaryDirectory() as target:
                self.list_submissions.return_value = response
                self.files.reset_mock()
                self.workflow.postprocess(download=True, download_dir=target)
                self.files.list.assert_called_once_with(recursive=True)
                self.files.download.assert_called_once_with([wanted], target, flatten=False)

    def test_relative_execution_directory_lists_files_without_downloading(self):
        self.list_submissions.return_value = {
            "Items": [{"ID": "submission", "FinalExecutionDir": "/nested/custom-layout/"}],
        }
        self.files.list.return_value = pd.DataFrame({"key": ["nested/custom-layout/results.tsv"]})
        self.workflow.postprocess()
        self.files.list.assert_called_once_with(prefix="nested/custom-layout/", recursive=True)
        self.files.download.assert_not_called()

    def test_invalid_execution_directory_prevents_download(self):
        for directory, error in (
            ("s3://other-bucket/custom-runs/submission", "workspace's S3 bucket"),
            ("s3://workspace-bucket/", "does not identify a submission directory"),
        ):
            with self.subTest(directory=directory):
                self.list_submissions.return_value = {
                    "Items": [{"ID": "submission", "FinalExecutionDir": directory}],
                }
                with self.assertRaisesRegex(RuntimeError, error):
                    self.workflow.postprocess(download=True)
        self.files.list.assert_not_called()
        self.files.download.assert_not_called()

    def test_empty_listing_does_not_attempt_a_download(self):
        self.files.list.return_value = pd.DataFrame({"key": ["custom-runs/submission/"]})
        self.workflow.postprocess(download=True)
        self.files.download.assert_not_called()

    def test_submission_lookup_error_does_not_scan_workspace(self):
        self.list_submissions.side_effect = PermissionError("ListSubmissions denied")
        with self.assertRaisesRegex(PermissionError, "ListSubmissions denied"):
            self.workflow.postprocess(download=True)
        self.files.list.assert_not_called()
        self.files.download.assert_not_called()

    def test_partial_download_is_reported_as_an_error(self):
        self.files.list.return_value = pd.DataFrame({"key": ["custom-runs/submission/results.tsv"]})
        self.files.download.return_value = False
        with tempfile.TemporaryDirectory() as target:
            with self.assertRaisesRegex(RuntimeError, "Could not download all submission files"):
                self.workflow.postprocess(download=True, download_dir=target)


class TestWorkflowRunStatus(unittest.TestCase):
    argv = ("workflow", "run-status", "--workspace-name", "workspace", "--submission-id", "submission")

    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.service = stack.enter_context(patch.object(Config, "service")).return_value
        stack.enter_context(patch.object(bw_status_check, "login_to_bioos"))
        stack.enter_context(patch.object(bw_status_check, "resolve_workspace", return_value=("wid", {})))

    def test_json_preserves_outputs_and_paginates(self):
        self.service.list_runs.return_value = {
            "Items": [
                {"ID": "r1", "Status": "Succeeded", "Outputs": '{"wf.report":"s3://bucket/report"}'},
                {"ID": "r2", "Status": "Failed", "Outputs": "malformed", "Message": "failed"},
                {"ID": "r3", "Status": "Running", "Outputs": {"wf.paths": ["a", "b"]}},
            ],
            "TotalCount": 5,
        }
        code, stdout, stderr = invoke(
            *self.argv, "--output", "json", "--pretty", "--page-number", "2", "--page-size", "3",
            "--run-id", "r1", "--run-id", "r2", "--run-id", "r3",
        )
        self.assertEqual((code, stderr), (0, ""))
        payload = json.loads(stdout)
        self.assertEqual(payload["TotalCount"], 5)
        self.assertEqual(payload["Items"][0]["Outputs"], {"wf.report": "s3://bucket/report"})
        self.assertEqual(payload["Items"][1], self.service.list_runs.return_value["Items"][1])
        self.assertEqual(payload["Items"][2]["Outputs"], {"wf.paths": ["a", "b"]})
        self.service.list_runs.assert_called_once_with({
            "WorkspaceID": "wid", "SubmissionID": "submission",
            "PageNumber": 2, "PageSize": 3, "Filter": {"IDs": ["r1", "r2", "r3"]},
        })

    def test_default_explicit_and_legacy_text_share_table(self):
        path = "s3://bucket/report"
        self.service.list_runs.return_value = {
            "Items": [{"ID": "run", "Status": "Succeeded", "Outputs": {"wf.report": path}}],
        }
        code, stdout, stderr = invoke(*self.argv)
        self.assertEqual((code, stderr), (0, ""))
        self.assertEqual(invoke(*self.argv, "--output", "text"), (code, stdout, stderr))
        legacy_stdout = io.StringIO()
        with patch("sys.argv", [
            "bw_status_check", "--workspace_name", "workspace", "--submission_id", "submission",
        ]), redirect_stdout(legacy_stdout), self.assertRaises(SystemExit) as exit:
            bw_status_check.bioos_workflow_status_check()
        self.assertEqual(exit.exception.code, 0)
        self.assertEqual(legacy_stdout.getvalue(), stdout)
        lines = stdout.splitlines()
        self.assertEqual(lines[3].index("Outputs"), lines[5].index(path))
        self.assertEqual(lines[5].split(maxsplit=3), ["run", "Succeeded", "Succeeded", path])
        self.service.list_runs.assert_called_with({
            "WorkspaceID": "wid", "SubmissionID": "submission", "PageSize": 0,
        })

    def test_empty_results_succeed_in_both_formats(self):
        for response in ({}, {"Items": None}, {"Items": [], "TotalCount": 7}):
            with self.subTest(response=response):
                self.service.list_runs.return_value = response
                code, stdout, stderr = invoke(*self.argv, "--output", "json")
                self.assertEqual((code, stderr), (0, ""))
                self.assertEqual(json.loads(stdout), {**response, "Items": []})
                code, stdout, stderr = invoke(*self.argv)
                self.assertEqual((code, stderr), (0, ""))
                self.assertIn("No runs found for submission submission", stdout)

    def test_status_service_failure_remains_an_error(self):
        self.service.list_runs.side_effect = PermissionError("ListRuns denied")
        code, stdout, stderr = invoke(*self.argv, "--output", "json")
        self.assertEqual((code, stdout), (1, ""))
        self.assertEqual(json.loads(stderr)["error"], "ListRuns denied")
