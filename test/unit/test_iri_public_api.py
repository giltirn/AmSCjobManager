"""Checks for explicit public exports and configuration-free operation inputs."""

from pathlib import Path, PurePosixPath
import tempfile
import unittest
from unittest.mock import patch

from amscjobmanager import api_general, spoof_api
from amscjobmanager.api_implementations import iri as iri_api
from amscjobmanager import globus
from amscjobmanager.api_implementations.iri import state
from amscjobmanager.manager_config_models import ManagerConfig


class IRIPublicAPITests(unittest.TestCase):
    def test_config_setup_forwards_all_fields_and_returns_sandboxes(self):
        """Pass the complete config to the coordinator from the direct IRI API."""
        config = ManagerConfig(
            implementations={"iri": {"providers": {"nersc": {"token_path": "nersc.json"}},
                                     "transferapi_key_path": "transfer.json"}},
            sandbox_directories={"perlmutter": ["/sandbox"]},
            globus_personal_endpoint={
                "endpoint_uuid": "fixture-endpoint", "staging_directory_local": "/local/staging",
                "staging_directory_globus": "/globus/staging",
            },
            site_configuration_directory="/config/cache",
        )
        with patch.object(api_general, "_initializeBackends", return_value=config.sandbox_directories) as setup:
            self.assertIs(iri_api.setupWorkflowAgentFromConfig(config), config.sandbox_directories)
            setup.assert_called_once_with(config, simulate=False)
        self.assertIs(iri_api.setupWorkflowAgentFromConfig, state.setupWorkflowAgentFromConfig)
        for name in ("setupWorkflowAgent", "setupWorkflowAgentFromConfig"):
            self.assertTrue(callable(getattr(iri_api, name)))
            self.assertFalse(hasattr(api_general, name))
            self.assertFalse(hasattr(spoof_api, name))

    def test_star_import_exposes_only_the_declared_public_api(self):
        namespace = {}
        exec("from amscjobmanager.api_implementations.iri import *", namespace)
        self.assertEqual(set(namespace) - {"__builtins__"}, set(iri_api.__all__))
        for name in ("json", "Path", "httpx", "tokens", "iri_compute_clients",
                     "setupImplementationClient", "setupIRIapiCompute",
                     "interactive_globus_login", "refresh_globus_tokens"):
            with self.subTest(name=name):
                self.assertFalse(hasattr(iri_api, name))
        self.assertIs(iri_api.executeJob, iri_api.compute.executeJob)

    def test_staging_directory_uses_configured_local_and_globus_paths(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(globus, "globus_personal_endpoint", {
            "endpoint_uuid": "fixture-endpoint",
            "staging_directory_local": directory,
            "staging_directory_globus": "/windows/staging",
        }):
            local_path, globus_path = iri_api.createGlobusStagingDirectory()
            try:
                self.assertTrue(local_path.is_dir())
                self.assertEqual(local_path.parent, Path(directory))
                self.assertEqual(globus_path, str(PurePosixPath("/windows/staging") / local_path.name))
            finally:
                local_path.rmdir()

    def test_staging_directory_reports_missing_personal_endpoint(self):
        with patch.object(globus, "globus_personal_endpoint", None):
            with self.assertRaisesRegex(RuntimeError, "globus_personal_endpoint"):
                iri_api.createGlobusStagingDirectory()


if __name__ == "__main__":
    unittest.main()
