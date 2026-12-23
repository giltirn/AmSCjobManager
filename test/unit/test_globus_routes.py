"""Exercise Globus route selection, native requests, and durable submission IDs."""

from pathlib import Path
import json
import pickle
import time
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import call, patch

from amscjobmanager import globus
from amscjobmanager.actions_base import ActionClass
from amscjobmanager.globus_api_implementations import direct as direct_transfer
from amscjobmanager.globus_api_implementations import iri as iri_transfer
from amscjobmanager.globus_transfer_action import GlobusTransfer
from amscjobmanager.site_configuration import SiteConfiguration
from amscjobmanager.workflow_data import WorkflowData
from support.action_manager_helpers import admitAction


class GlobusRoutesTests(unittest.TestCase):
    """Use simulated provider responses with the real routing and workflow database."""

    def test_routes_require_an_explicit_choice_when_both_are_enabled(self):
        """Infer native Globus alone and reject ambiguity without authenticating."""
        with patch.object(iri_transfer, "_token_path", None):
            self.assertEqual(globus.resolveTransferImplementation(), "globus")
            with self.assertRaisesRegex(ValueError, "transferapi_key_path"):
                globus.resolveTransferImplementation("iri")
        with patch.object(iri_transfer, "_token_path", "transfer-secret.json"):
            with self.assertRaisesRegex(ValueError, "Multiple Globus transfer implementations"):
                globus.resolveTransferImplementation()
            self.assertEqual(globus.resolveTransferImplementation("IRI"), "iri")
            with patch.object(iri_transfer, "operation") as sdk_operation:
                self.assertIsNone(globus.getTransferSubmissionId(api_impl="iri"))
            sdk_operation.assert_not_called()

    def test_common_site_payload_maps_collections_independently_of_backend(self):
        """Resolve a configured alias and machine filesystem path from the shared schema."""
        collection = "3c99c2ce-fbea-47ac-a94e-c2aa57949f66"
        site = SiteConfiguration.model_validate({
            "schema_version": 2, "name": "example", "configuration": {"api_implementation": "local"},
            "globus": {"aliases": {"example-data": collection}, "machines": {
                "local": [{"endpoint": "example-data", "filesystem_roots": ["/files"], "globus_root": "/export"}],
            }},
        })
        with patch.object(globus, "_machine_routes", None), \
             patch.object(globus, "globus_personal_endpoint", None), patch.dict(globus.special_globus_endpoints):
            globus.configureCollections({"example": site})
            self.assertEqual(globus._resolve_transfer_path("local", "/files/job", "filesystem"),
                             (collection, "/export/job"))
            self.assertEqual(globus._resolve_transfer_path("example-data", "/export/job", "globus"),
                             (collection, "/export/job"))

    def test_standalone_aliases_reject_conflicts_before_publishing_routes(self):
        """Reject bundled and site alias conflicts, reserved names and invalid UUIDs."""
        first = "3c99c2ce-fbea-47ac-a94e-c2aa57949f66"
        second = "8797220e-a58f-4c26-96a0-07fe4b9951db"
        site = SiteConfiguration.model_validate({
            "schema_version": 2, "name": "example", "configuration": {"api_implementation": "local"},
            "globus": {"aliases": {"site-data": first}},
        })
        cases = [
            ({"BNL": second}, "Conflicting Globus collection IDs"),
            ({"SITE-DATA": second}, "Conflicting Globus collection IDs"),
            ({"alias": first, "ALIAS": second}, "Conflicting Globus collection IDs"),
            ({"PeRsOnAl": first}, "reserved"),
            ({"invalid": "not-a-uuid"}, "globus_aliases.json"),
        ]
        with TemporaryDirectory() as directory:
            path = Path(directory)
            for aliases, error in cases:
                with self.subTest(aliases=aliases), patch.dict(globus.special_globus_endpoints, {"previous": first}, clear=True):
                    (path / "globus_aliases.json").write_text(json.dumps(aliases))
                    with self.assertRaisesRegex(ValueError, error):
                        globus.configureCollections({"example": site}, site_directory=path)
                    self.assertEqual(globus.special_globus_endpoints, {"previous": first})

    def test_native_submit_uses_globus_paths_and_one_submission_id(self):
        """Submit files and directory contents with a submission ID and email disabled."""
        source = "3c99c2ce-fbea-47ac-a94e-c2aa57949f66"
        dest = "8797220e-a58f-4c26-96a0-07fe4b9951db"
        for source_type, output, recursive in [("file", "/out/input", False), ("dir", "/out/", True)]:
            with self.subTest(source_type=source_type), patch.object(
                direct_transfer, "operation", side_effect=[
                    {"type": source_type}, {"value": "sid"}, {"task_id": "task-1"},
                ],
            ) as operation:
                task = globus.globusCopy(dest, "/out", source, "/data/input", allow_unsafe=True, api_impl="globus")
                self.assertEqual(task, "task-1")
                self.assertEqual(operation.call_args_list[:2], [
                    call("operation_stat", source, path="/data/input"), call("get_submission_id"),
                ])
                request = operation.call_args.args[1]
                self.assertEqual(request["submission_id"], "sid")
                self.assertIs(request["notify_on_succeeded"], False)
                self.assertIs(request["notify_on_failed"], False)
                self.assertIs(request["notify_on_inactive"], False)
                self.assertEqual(request["DATA"][0]["destination_path"], output)
                self.assertIs(request["DATA"][0]["recursive"], recursive)

    def test_blocking_copy_uses_the_selected_backend_for_submission_and_polling(self):
        """Choose the IRI route once and poll the task through that same backend."""
        with patch.object(iri_transfer, "_token_path", "transfer.json"), \
             patch.object(iri_transfer, "submitTransfer", return_value="task-1") as submit, \
             patch.object(iri_transfer, "globusTransferStatus", return_value="SUCCEEDED") as status, \
             patch.object(globus, "resolveTransferImplementation", wraps=globus.resolveTransferImplementation) as resolve:
            task = globus.globusCopy("external-a", "/out", "external-b", "/in",
                                     allow_unsafe=True, block_until_complete=True, api_impl="iri")
        self.assertEqual(task, "task-1")
        resolve.assert_called_once_with("iri")
        self.assertIsNone(submit.call_args.kwargs["submission_id"])
        status.assert_called_once_with("task-1")

    def test_direct_route_reads_its_own_cached_oauth_token(self):
        """Poll Globus using its direct credential with the IRI route also configured."""
        with TemporaryDirectory() as directory:
            path = Path(directory) / "direct-token.json"
            path.write_text(json.dumps({"access_token": "fixture-direct", "expires_at_seconds": time.time() + 3600}))
            with patch.object(direct_transfer, "_token_path", path), patch.object(direct_transfer, "_token", None), \
                 patch.object(iri_transfer, "_token_path", "iri-secret.json"), \
                 patch.object(iri_transfer, "getTransferToken") as iri_token, \
                 patch.object(direct_transfer.globus_sdk, "TransferClient") as factory:
                factory.return_value.get_task.return_value = {"status": "SUCCEEDED"}
                self.assertEqual(globus.globusTransferStatus("task-1", api_impl="globus"), "SUCCEEDED")
            iri_token.assert_not_called()
            self.assertEqual(factory.call_args.kwargs["authorizer"].access_token, "fixture-direct")

    def test_old_transfer_definitions_retain_the_iri_route_on_upgrade(self):
        """Load a version-2 transfer whose definition predates route selection."""
        with TemporaryDirectory() as directory:
            filename = Path(directory) / "workflows.sqlite"
            definition = GlobusTransfer("external-a", "/out", "external-b", "/in")
            data = WorkflowData(filename)
            try:
                workflow = data.enqueueWorkflow(definition)
                action_id = data.listWorkflowActions(workflow)[0]["action_id"]
                with data.conn as conn:
                    conn.execute("UPDATE actions SET api_impl = NULL, details = ? WHERE action_id = ?",
                                 (pickle.dumps(definition), action_id))
                    conn.execute("PRAGMA user_version = 2")
            finally:
                data.stopWorkers()
                data.conn.close()
            recovered = WorkflowData(filename)
            try:
                self.assertEqual(recovered.getActionDetails(action_id).definition.api_impl, "iri")
            finally:
                recovered.stopWorkers()
                recovered.conn.close()

    def test_recovery_reuses_the_globus_submission_id(self):
        """Lose the first submission response then recover from the same on-disk record."""
        with TemporaryDirectory() as directory, patch.object(globus, "getTransferSubmissionId", return_value="sid") as allocate, \
             patch("amscjobmanager.globus_transfer_action.globusCopy", side_effect=[RuntimeError("lost response"), "accepted-id"]) as submit, \
             patch("amscjobmanager.globus_transfer_action.findGlobusTransferByLabel", return_value=None), \
             patch("amscjobmanager.globus_transfer_action.globusTransferStatus", return_value="ACTIVE"):
            filename = str(Path(directory) / "workflows.sqlite")
            data = WorkflowData(filename)
            workflow = data.enqueueWorkflow(GlobusTransfer("external-a", "/out", "external-b", "/in", api_impl="globus"))
            manager = data.getManager(ActionClass.TRANSFER)
            action_id = data.listWorkflowActions(workflow)[0]["action_id"]
            admitAction(manager, action_id)
            manager._reconcileScheduledAction(action_id)
            context = data.getActionDetails(action_id)
            self.assertEqual(context.definition.api_impl, "globus")
            data.stopWorkers()
            data.conn.close()
            data = WorkflowData(filename)
            try:
                data.stopWorkers()
                manager = data.getManager(ActionClass.TRANSFER)
                manager.scheduling_retry_delay = 0
                manager._reconcileScheduledAction(action_id)
                self.assertEqual(data.getActionDetails(action_id).execution.api_key, "accepted-id")
            finally:
                data.stopWorkers()
                data.conn.close()
        allocate.assert_called_once_with(api_impl="globus")
        self.assertEqual([request.kwargs["submission_id"] for request in submit.call_args_list], ["sid", "sid"])
