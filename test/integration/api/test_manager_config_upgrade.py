"""Offline checks for the manager config upgrade and its original-file backup."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from amscjobmanager.manager_config import readManagerConfigFile
from amscjobmanager.site_configuration import SiteConfiguration
from utilities.upgrade_manager_config import upgradeManagerConfig


class ManagerConfigUpgradeTests(unittest.TestCase):
    def test_upgrade_preserves_user_settings_and_writes_unique_backup(self):
        """Upgrade a v1 file in place, preserving credentials, limits, and launcher."""
        with TemporaryDirectory() as directory:
            root = Path(directory)
            sites = root / "sites"
            path = root / "manager.json"
            original = json.dumps({
                "iri_config_cache_directory": str(sites),
                "local_mpi_launcher": "/usr/bin/mpiexec",
                "iri_implementations": {"nersc": {
                    "token_path": "/tokens/iri", "accounts": ["project"], "api_version": 1,
                    "api_url": "https://api.iri.nersc.gov/api/v1#/",
                }},
                "transferapi_key_path": "/tokens/transfer",
                "sandbox_directories": {"local": ["/tmp"]},
                "resource_limits": {"default_compute": 3},
                "globus_personal_endpoint": {
                    "endpoint_uuid": "example", "staging_directory_local": "/tmp",
                    "staging_directory_globus": "/staging",
                },
            }, indent=2).encode()
            path.write_bytes(original)
            path.chmod(0o640)
            backups = []
            for _ in range(2):
                backup, local = upgradeManagerConfig(path)
                backups.append(backup)
                self.assertEqual(backup.read_bytes(), original)
                self.assertEqual(backup.parent, root)
                self.assertEqual(local, sites / "local.json")
                self.assertEqual(path.stat().st_mode & 0o777, 0o640)
                current = readManagerConfigFile(path)
                self.assertEqual(current.schema_version, 2)
                self.assertEqual(current.site_configuration_directory, str(sites))
                self.assertEqual(current.implementations.iri.providers["nersc"].accounts, ["project"])
                self.assertNotIn("api_url", current.implementations.iri.providers["nersc"].model_dump())
                self.assertNotIn("api_version", current.implementations.iri.providers["nersc"].model_dump())
                self.assertEqual(current.implementations.iri.transferapi_key_path, "/tokens/transfer")
                self.assertEqual(current.resource_limits.default_compute, 3)
                self.assertEqual(current.globus_personal_endpoint.staging_directory_globus, "/staging")
                self.assertEqual(SiteConfiguration.fromFile(local).configuration.mpi_launcher, "/usr/bin/mpiexec")
                path.write_bytes(original)
            self.assertNotEqual(*backups)

    def test_disagreeing_legacy_api_url_keeps_original_file(self):
        """Avoid selecting the packaged endpoint for credentials configured for another URL."""
        with TemporaryDirectory() as directory:
            path = Path(directory) / "manager.json"
            original = json.dumps({"sandbox_directories": {}, "iri_implementations": {"nersc": {
                "token_path": "/tokens/iri", "api_url": "https://another.example/api/v1", "api_version": 1,
            }}})
            path.write_text(original)
            with self.assertRaisesRegex(ValueError, "disagree with its site definition"):
                upgradeManagerConfig(path)
            self.assertEqual(path.read_text(), original)
            self.assertEqual(list(path.parent.glob("*.bak")), [])

    def test_conflicting_local_site_keeps_original_files(self):
        """Reject a different local.json without writing a backup or replacing either file."""
        with TemporaryDirectory() as directory:
            root = Path(directory)
            original = b'{"iri_implementations": {}, "sandbox_directories": {}}'
            manager = root / "manager.json"
            manager.write_bytes(original)
            local = root / "site_configurations" / "local.json"
            local.parent.mkdir()
            local.write_text(json.dumps({
                "name": "local", "schema_version": 2,
                "configuration": {"api_implementation": "local", "mpi_launcher": "mpirun"},
            }))
            before = local.read_bytes()
            with self.assertRaisesRegex(ValueError, "different settings"):
                upgradeManagerConfig(manager)
            self.assertEqual(manager.read_bytes(), original)
            self.assertEqual(local.read_bytes(), before)
            self.assertEqual(list(root.glob("*.bak")), [])

    def test_failed_replacement_retains_backup_and_can_be_retried(self):
        """Simulate a failed final rename and retry using the same v1 manager file."""
        with TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "manager.json"
            original = b'{"iri_implementations": {}, "sandbox_directories": {}}'
            path.write_bytes(original)
            with patch("utilities.upgrade_manager_config.os.replace", side_effect=OSError("replace failed")):
                with self.assertRaisesRegex(OSError, "replace failed"):
                    upgradeManagerConfig(path)
            self.assertEqual(path.read_bytes(), original)
            (backup,) = root.glob("*.bak")
            self.assertEqual(backup.read_bytes(), original)
            self.assertFalse((root / "site_configurations" / "local.json").exists())
            _, local = upgradeManagerConfig(path)
            self.assertEqual(local.parent, root / "site_configurations")
            self.assertIsNone(SiteConfiguration.fromFile(local).configuration.mpi_launcher)
            with self.assertRaisesRegex(ValueError, "version-1"):
                upgradeManagerConfig(path)
