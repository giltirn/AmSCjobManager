"""Offline checks for explicit Globus namespaces, routing and sandbox safety."""

from contextlib import ExitStack
from pathlib import Path, PurePosixPath
import tempfile
import unittest
from unittest.mock import patch

from amscjobmanager import globals as manager_globals
from amscjobmanager import globus
from amscjobmanager.api_implementations.iri import state
from amscjobmanager.globus_api_implementations import direct as direct_transfer, iri as iri_transfer
from amscjobmanager.site_configuration import GlobusFilesystem


HOME_ENDPOINT = "9032dd3a-e841-4687-a163-2720da731b5b"
EAGLE_ENDPOINT = "05d2c76a-e867-4f67-aa57-76edeb0beda0"
FLARE_ENDPOINT = "f39a7a0f-5bfc-46ce-9615-ba9f8592814f"


class GlobusPathNamespaceTests(unittest.TestCase):
    def setUp(self):
        globus._collectionRoutes()
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.directory = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.staging = self.directory / "local-staging"
        self.stack.enter_context(patch.object(globus, "globus_personal_endpoint", {
            "endpoint_uuid": "personal-uuid", "staging_directory_local": str(self.staging),
            "staging_directory_globus": "/windows/staging",
        }))
        self.stack.enter_context(patch.dict(globus.special_globus_endpoints, {"personal": "personal-uuid"}))
        self.stack.enter_context(patch.object(manager_globals, "remote_workdir", {
            "local": [manager_globals.SandboxDirectory(str(self.directory), validated=True)],
            "polaris": [manager_globals.SandboxDirectory("/home/alice/safe", validated=True), manager_globals.SandboxDirectory("/eagle/project/safe", validated=True)],
            "aurora": [manager_globals.SandboxDirectory("/flare/project/safe", validated=True)],
            "perlmutter": [manager_globals.SandboxDirectory("/global/safe", validated=True)], "perlmutter_login": [manager_globals.SandboxDirectory("/global/login-safe", validated=True)],
        }))
        self.stack.enter_context(patch.object(state, "setupIRIapiCompute", side_effect=AssertionError("Must not authenticate with IRI")))
        self.stack.enter_context(patch.object(iri_transfer, "_token_path", "legacy.json"))
        self.stack.enter_context(patch.object(globus, "resolveTransferImplementation", return_value="iri"))
        self.submit = self.stack.enter_context(patch.object(iri_transfer, "submitTransfer", return_value="transfer-id"))

    def test_copy_checks_translated_sandbox_and_preserves_globus_namespace(self):
        self.assertEqual(globus.globusCopy(
            dest_endpoint=HOME_ENDPOINT, dest_path="/alice/safe/nested",
            source_endpoint="external-uuid", source_path="/input.txt",
        ), "transfer-id")
        request = self.submit.call_args.kwargs
        self.assertEqual(request["destination_uuid"], HOME_ENDPOINT)
        self.assertEqual(request["destination_path"], "/alice/safe/nested/")
        self.assertEqual(request["source_path"], "/input.txt")
        self.submit.reset_mock()
        # A filesystem path must not be compared against the filesystem sandbox
        # or translated silently when supplied to this Globus-path-only API.
        with self.assertRaisesRegex(Exception, "disallowed Globus"):
            globus.globusCopy(HOME_ENDPOINT, "/home/alice/safe/", "external-uuid", "/input.txt")
        self.submit.assert_not_called()

    def test_machine_tags_resolve_collection_without_aliasing_sandboxes(self):
        globus.globusCopy("perlmutter", "/global/safe/", "dtn", "/global/source.txt")
        request = self.submit.call_args.kwargs
        self.assertEqual(request["destination_uuid"], state.replaceSpecialGlobusEndpoint("dtn"))
        self.assertEqual(request["source_uuid"], state.replaceSpecialGlobusEndpoint("dtn"))
        with self.assertRaisesRegex(Exception, "disallowed Globus"):
            globus.globusCopy("perlmutter", "/global/login-safe/", "external-uuid", "/input.txt")
        with self.assertRaisesRegex(ValueError, "collection UUID"):
            globus.globusCopy("polaris", "/alice/safe/", "external-uuid", "/input.txt")

    def test_removing_last_sandbox_does_not_make_collection_unrestricted(self):
        """Revoke a machine's last root and reject writes using its raw collection UUID.

        Empty roots must continue identifying a known collection.
        """
        manager_globals.removeSandboxDirs({'polaris': ['/home/alice/safe', '/eagle/project/safe']})
        self.assertEqual(manager_globals.remote_workdir['polaris'], [])
        with self.assertRaisesRegex(Exception, 'disallowed Globus'):
            globus.globusCopy(HOME_ENDPOINT, '/alice/safe/', 'external-uuid', '/input.txt')
        self.submit.assert_not_called()

    def test_globus_authorization_validates_only_a_matching_machine_on_first_use(self):
        """Validate the filesystem root behind an allowed Globus path, once.

        Unknown collections and rejected destinations must not trigger directory
        probes or authenticate unrelated implementations.
        """
        with patch.object(manager_globals, 'remote_workdir', {
                'polaris': [manager_globals.SandboxDirectory('/home/alice/safe')],
                'aurora': [manager_globals.SandboxDirectory('/flare/project/safe')]}), \
             patch('amscjobmanager.api_general.isDirectory', return_value=True) as probe:
            self.assertTrue(globus.checkSafeGlobusPath('external-uuid', '/anything'))
            self.assertFalse(globus.checkSafeGlobusPath(HOME_ENDPOINT, '/alice/outside'))
            probe.assert_not_called()
            self.assertTrue(globus.checkSafeGlobusPath(HOME_ENDPOINT, '/alice/safe/output'))
            self.assertTrue(globus.checkSafeGlobusPath(HOME_ENDPOINT, '/alice/safe/another'))
            probe.assert_called_once_with('polaris', '/home/alice/safe')
            self.assertFalse(manager_globals.remote_workdir['aurora'][0].validated)

    def test_globus_validation_failure_blocks_transfer_and_is_retryable(self):
        """A failed directory probe cannot authorize a transfer; retry the outstanding root."""
        with patch.object(manager_globals, 'remote_workdir', {
                'polaris': [manager_globals.SandboxDirectory('/home/alice/safe')]}), \
             patch('amscjobmanager.api_general.isDirectory', return_value=False) as probe, \
             patch('amscjobmanager.utils.queryYesNo', return_value=False):
            with self.assertRaisesRegex(Exception, 'does not exist'):
                globus.globusCopy(HOME_ENDPOINT, '/alice/safe/', 'external-uuid', '/input')
            self.submit.assert_not_called()
            self.assertFalse(manager_globals.remote_workdir['polaris'][0].validated)
            probe.return_value = True
            globus.globusCopy(HOME_ENDPOINT, '/alice/safe/', 'external-uuid', '/input')
            self.assertEqual(probe.call_count, 2)
            self.submit.assert_called_once()

    def test_globus_root_removed_during_validation_cannot_authorize(self):
        """Revoke a root during its directory probe and refuse the now-stale Globus grant."""
        def probe(machine, directory):
            """Remove the captured machine/directory root (str arguments), then return True."""
            manager_globals.removeSandboxDirs({machine: directory})
            return True

        with patch.object(manager_globals, 'remote_workdir', {
                'polaris': [manager_globals.SandboxDirectory('/home/alice/safe')]}), \
             patch('amscjobmanager.api_general.isDirectory', side_effect=probe):
            self.assertFalse(globus.checkSafeGlobusPath(HOME_ENDPOINT, '/alice/safe/output'))

    def test_copy_translates_filesystem_paths_for_machine_and_collection(self):
        self.assertEqual(globus.globusCopy(
            "polaris", "/home/alice/safe/output", FLARE_ENDPOINT,
            "/lus/flare/projects/project/input.bin",
            dest_path_type="filesystem", source_path_type="filesystem",
        ), "transfer-id")
        request = self.submit.call_args.kwargs
        self.assertEqual(request["destination_uuid"], HOME_ENDPOINT)
        self.assertEqual(request["destination_path"], "/alice/safe/output/")
        self.assertEqual(request["source_uuid"], FLARE_ENDPOINT)
        self.assertEqual(request["source_path"], "/project/input.bin")

        globus.globusCopy(
            HOME_ENDPOINT, "/home/alice/safe/", "dtn", "/global/source.bin",
            dest_path_type="filesystem", source_path_type="filesystem",
        )
        request = self.submit.call_args.kwargs
        self.assertEqual(request["destination_path"], "/alice/safe/")
        self.assertEqual(request["source_uuid"], state.replaceSpecialGlobusEndpoint("dtn"))

    def test_filesystem_paths_require_a_known_unambiguous_route(self):
        for endpoint, path, options in (
            ("external-uuid", "/anywhere/file", {"source_path_type": "filesystem"}),
            (HOME_ENDPOINT, "/outside/file", {"source_path_type": "filesystem"}),
            ("aurora", "/home/alice/file", {"source_path_type": "filesystem"}),
            (HOME_ENDPOINT, "/home/alice/../file", {"source_path_type": "filesystem"}),
            (HOME_ENDPOINT, "/home/alice/file", {"source_path_type": "invalid"}),
        ):
            with self.subTest(endpoint=endpoint, path=path), self.assertRaises(ValueError):
                globus.globusCopy(HOME_ENDPOINT, "/alice/safe/", endpoint, path, **options)
        self.submit.assert_not_called()
        with self.assertRaisesRegex(ValueError, "No configured filesystem-to-Globus route"):
            globus.globusCopy(
                "external-uuid", "/home/alice/safe/", "dtn", "/global/input.bin",
                dest_path_type="filesystem",
            )
        self.submit.assert_not_called()

        ambiguous_routes = {"one": tuple(GlobusFilesystem(endpoint=HOME_ENDPOINT, filesystem_roots=["/home"], globus_root=root)
                                         for root in ("/first", "/second"))}
        with patch.object(globus, "_collectionRoutes", return_value=ambiguous_routes):
            with self.assertRaisesRegex(ValueError, "Ambiguous filesystem-to-Globus routes"):
                globus.globusCopy(
                    HOME_ENDPOINT, "/alice/safe/", HOME_ENDPOINT, "/home/alice/input.bin",
                    source_path_type="filesystem",
                )
        self.submit.assert_not_called()

    def test_known_roots_reject_sibling_prefixes_and_parent_traversal(self):
        for destination in ("/project/safe-elsewhere/", "/project/safe/../outside/", "relative/"):
            with self.subTest(destination=destination), self.assertRaises(Exception):
                globus.globusCopy(EAGLE_ENDPOINT, destination, "external-uuid", "/input.txt")
        self.submit.assert_not_called()

    def test_personal_paths_use_only_the_configured_staging_roots(self):
        with patch.object(globus, "createGlobusStagingDirectory", side_effect=AssertionError("No staging creation expected")), \
             patch.object(iri_transfer, "globusTransferStatus", side_effect=AssertionError("Nonblocking transfer must not poll")):
            globus.globusCopy("personal", "/windows/staging/results/", "external-uuid", "/input.txt")
            self.assertEqual(self.submit.call_args.kwargs["destination_uuid"], "personal-uuid")
            globus.globusCopy(
                "personal-uuid", str(self.staging / "results"), "external-uuid", "/input.txt",
                dest_path_type="filesystem",
            )
            self.assertEqual(self.submit.call_args.kwargs["destination_path"], "/windows/staging/results/")
            globus.globusCopy(
                "external-uuid", "/output/", "personal", str(self.staging / "input.txt"),
                source_path_type="filesystem",
            )
            self.assertEqual(self.submit.call_args.kwargs["source_path"], "/windows/staging/input.txt")
        self.assertFalse(self.staging.exists())

    def test_personal_paths_outside_staging_are_rejected_on_both_sides(self):
        for endpoint, path, options in (
            ("personal", "/other/visible/results/", {}),
            ("personal-uuid", str(self.directory / "output"), {"dest_path_type": "filesystem"}),
            ("personal", "/outside/output", {"allow_unsafe": True}),
        ):
            with self.subTest(endpoint=endpoint, path=path), self.assertRaisesRegex(ValueError, "outside the staging directory"):
                globus.globusCopy(endpoint, path, "external-uuid", "/input.txt", **options)
        for path, options in (
            ("/outside/input.txt", {}),
            (str(self.directory / "input.txt"), {"source_path_type": "filesystem"}),
        ):
            with self.subTest(path=path), self.assertRaisesRegex(ValueError, "outside the staging directory"):
                globus.globusCopy("external-uuid", "/output/", "personal", path, **options)
        self.submit.assert_not_called()

    def test_personal_filesystem_path_cannot_escape_staging_through_symlink(self):
        self.staging.mkdir()
        (self.staging / "escape").symlink_to(self.directory, target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "outside the staging directory"):
            globus.globusCopy(
                "personal", str(self.staging / "escape" / "output"),
                "external-uuid", "/input.txt", dest_path_type="filesystem",
            )
        self.submit.assert_not_called()

    def test_arbitrary_external_collections_transfer_without_permission_prompt(self):
        globus.globusCopy("unknown-destination", "/external/output/", "unknown-source", "/external/input.txt")
        self.assertEqual(self.submit.call_args.kwargs["destination_path"], "/external/output/")

    def test_upload_supports_both_namespaces_and_renames_staged_source(self):
        local_source = self.directory / "input.bin"
        local_source.write_bytes(b"payload")

        def transfer(backend, dest_endpoint, dest_globus_path, source_endpoint, source_globus_path, **kwargs):
            self.assertEqual(state.replaceSpecialGlobusEndpoint(dest_endpoint), HOME_ENDPOINT)
            self.assertEqual(dest_globus_path, "/alice/safe/")
            relative = PurePosixPath(source_globus_path).relative_to("/windows/staging")
            staged_file = self.staging / str(relative)
            self.assertEqual(staged_file.name, "result.bin")
            self.assertEqual(staged_file.read_bytes(), b"payload")
            return "transfer-id"

        with patch.object(globus, "_copyGlobus", side_effect=transfer):
            self.assertEqual(globus.uploadFileGlobus("polaris", "/home/alice/safe/result.bin", str(local_source)), "transfer-id")
            self.assertEqual(globus.uploadFileGlobus(
                "polaris", "/alice/safe/result.bin", str(local_source),
                remote_path_type="globus", remote_endpoint=HOME_ENDPOINT,
            ), "transfer-id")
        self.assertEqual(list(self.staging.iterdir()), [])
        with self.assertRaisesRegex(Exception, "disallowed"):
            globus.uploadFileGlobus("polaris", "/alice/outside/result.bin", str(local_source), remote_path_type="globus", remote_endpoint=HOME_ENDPOINT)
        with self.assertRaisesRegex(ValueError, "remote_endpoint"):
            globus.uploadFileGlobus("polaris", "/alice/safe/result.bin", str(local_source), remote_path_type="globus")

    def test_direct_upload_submits_known_file_without_stating_personal_collection(self):
        """Submit the staged file and poll its task without a synchronous source stat."""
        source = self.directory / "input.bin"
        source.write_bytes(b"payload")
        personal_uuid = "3c99c2ce-fbea-47ac-a94e-c2aa57949f66"
        personal = {**globus.globus_personal_endpoint, "endpoint_uuid": personal_uuid}
        with patch.object(globus, "resolveTransferImplementation", return_value="globus"), \
             patch.object(globus, "globus_personal_endpoint", personal), \
             patch.dict(globus.special_globus_endpoints, {"personal": personal_uuid}), \
             patch.object(direct_transfer, "operation", side_effect=[
                 {"value": "submission-id"}, {"task_id": "task-id"}, {"status": "SUCCEEDED"},
             ]) as operation:
            self.assertEqual(globus.uploadFileGlobus("polaris", "/home/alice/safe/result.bin",
                                                     str(source), api_impl="globus"), "task-id")
        self.assertEqual([call.args[0] for call in operation.call_args_list],
                         ["get_submission_id", "submit_transfer", "get_task"])
        item = operation.call_args_list[1].args[1]["DATA"][0]
        self.assertEqual(PurePosixPath(item["source_path"]).name, "result.bin")
        self.assertEqual(item["destination_path"], "/alice/safe/result.bin")
        self.assertFalse(item["recursive"])

    def test_download_supports_both_namespaces_and_local_destination_rename(self):
        output = self.directory / "renamed.bin"

        def transfer(backend, dest_endpoint, dest_globus_path, source_endpoint, source_globus_path, **kwargs):
            self.assertEqual(source_endpoint, FLARE_ENDPOINT)
            self.assertEqual(source_globus_path, "/project/safe/result.bin")
            relative = PurePosixPath(dest_globus_path).relative_to("/windows/staging")
            (self.staging / str(relative) / "result.bin").write_bytes(b"downloaded")
            return "transfer-id"

        with patch.object(globus, "_copyGlobus", side_effect=transfer):
            for remote_path, mode in (("/lus/flare/projects/project/safe/result.bin", "filesystem"), ("/project/safe/result.bin", "globus")):
                with self.subTest(mode=mode):
                    self.assertEqual(globus.downloadFileGlobus("aurora", str(output), remote_path, remote_path_type=mode), str(output))
                    self.assertEqual(output.read_bytes(), b"downloaded")
                    self.assertEqual(list(self.staging.iterdir()), [])

    def test_download_rejects_destinations_outside_configured_local_sandbox(self):
        # /tmp is authorized independently of the configured sandbox, so use
        # a non-temporary destination. Rejection must happen before any writes.
        outside = Path("/unconfigured-local-downloads")
        escaped = self.directory / "escape"
        escaped.symlink_to(outside, target_is_directory=True)
        for destination in (
            outside / "output.bin",
            outside,
            escaped / "output.bin",
        ):
            with self.subTest(destination=destination):
                with self.assertRaisesRegex(ValueError, "outside the configured local sandbox"):
                    globus.downloadFileGlobus(
                        "aurora", str(destination), "/project/safe/result.bin",
                        remote_path_type="globus",
                    )
        self.submit.assert_not_called()
        self.assertFalse((outside / "output.bin").exists())

    def test_download_accepts_tmp_without_a_configured_local_sandbox(self):
        output = self.directory / "output.bin"

        def transfer(backend, dest_endpoint, dest_path, source_endpoint, source_path, **kwargs):
            relative = PurePosixPath(dest_path).relative_to("/windows/staging")
            (self.staging / str(relative) / "result.bin").write_bytes(b"downloaded")

        with patch.object(manager_globals, "remote_workdir", {}), \
             patch.object(globus, "_copyGlobus", side_effect=transfer):
            self.assertEqual(globus.downloadFileGlobus(
                "aurora", str(output), "/project/safe/result.bin", remote_path_type="globus",
            ), str(output))
        self.assertEqual(output.read_bytes(), b"downloaded")

    def test_download_unsafe_override_authorizes_only_final_local_output(self):
        output = Path("/unconfigured-local-downloads/output.bin")

        def transfer(backend, dest_endpoint, dest_path, source_endpoint, source_path, **kwargs):
            # The transfer itself must still land in the configured staging area.
            self.assertEqual(dest_endpoint, "personal")
            relative = PurePosixPath(dest_path).relative_to("/windows/staging")
            (self.staging / str(relative) / "result.bin").write_bytes(b"downloaded")

        with patch.object(globus, "_copyGlobus", side_effect=transfer), \
             patch.object(Path, "mkdir"), \
             patch.object(globus, "createGlobusStagingDirectory") as staging, \
             patch.object(globus.shutil, "copy2") as copy:
            with self.assertRaises(ValueError):
                globus.downloadFileGlobus(
                    "aurora", str(output), "/project/safe/result.bin", remote_path_type="globus",
                )
            staging.assert_not_called()
            copy.assert_not_called()

            # Provide a staging path and mock filesystem mutations so the test
            # never creates files outside its temporary tree.
            staged = self.staging / "unsafe-transfer-staging"
            staging.return_value = (staged, "/windows/staging/unsafe-transfer-staging")
            with patch.object(Path, "write_bytes"):
                result = globus.downloadFileGlobus(
                    "aurora", str(output), "/project/safe/result.bin",
                    remote_path_type="globus", allow_unsafe=True,
                )
            self.assertEqual(result, str(output))
            copy.assert_called_once_with(staged / "result.bin", output)

    def test_download_accepts_directory_inside_configured_local_sandbox(self):
        output_directory = self.directory / "downloads"
        output_directory.mkdir()

        def transfer(backend, dest_endpoint, dest_path, source_endpoint, source_path, **kwargs):
            relative = PurePosixPath(dest_path).relative_to("/windows/staging")
            (self.staging / str(relative) / "result.bin").write_bytes(b"downloaded")

        with patch.object(globus, "_copyGlobus", side_effect=transfer):
            result = globus.downloadFileGlobus(
                "aurora", str(output_directory), "/project/safe/result.bin",
                remote_path_type="globus",
            )
        self.assertEqual(result, str(output_directory / "result.bin"))
        self.assertEqual((output_directory / "result.bin").read_bytes(), b"downloaded")

    def test_download_allows_configured_staging_outside_local_sandbox(self):
        outside = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        with patch.object(globus, "globus_personal_endpoint", {
            "endpoint_uuid": "personal-uuid",
            "staging_directory_local": str(outside / "staging"),
            "staging_directory_globus": "/windows/staging",
        }):
            def transfer(backend, dest_endpoint, dest_path, source_endpoint, source_path, **kwargs):
                relative = PurePosixPath(dest_path).relative_to("/windows/staging")
                (outside / "staging" / str(relative) / "result.bin").write_bytes(b"downloaded")

            with patch.object(globus, "_copyGlobus", side_effect=transfer):
                result = globus.downloadFileGlobus(
                    "aurora", str(self.directory / "output.bin"), "/project/safe/result.bin",
                    remote_path_type="globus",
                )
                with patch.object(globus, "checkSafePath", side_effect=AssertionError("Staging is authorized by configuration")):
                    staged_result = globus.downloadFileGlobus(
                        "aurora", str(outside / "staging" / "result.bin"),
                        "/project/safe/result.bin", remote_path_type="globus",
                    )
        self.assertEqual(result, str(self.directory / "output.bin"))
        self.assertEqual((self.directory / "output.bin").read_bytes(), b"downloaded")
        self.assertEqual(staged_result, str(outside / "staging" / "result.bin"))
        self.assertEqual((outside / "staging" / "result.bin").read_bytes(), b"downloaded")
        self.submit.assert_not_called()
        self.assertEqual(list((outside / "staging").iterdir()), [outside / "staging" / "result.bin"])

    def test_namespace_and_collection_selection_are_validated(self):
        for options in (
            {"remote_path_type": "invalid"},
            {"remote_path_type": "globus", "remote_endpoint": FLARE_ENDPOINT},
            {"remote_path_type": "filesystem", "remote_endpoint": HOME_ENDPOINT},
        ):
            with self.subTest(options=options), self.assertRaises(ValueError):
                globus.downloadFileGlobus("polaris", str(self.directory / "output.bin"), "/alice/safe/result.bin", **options)
        self.submit.assert_not_called()


if __name__ == "__main__":
    unittest.main()
