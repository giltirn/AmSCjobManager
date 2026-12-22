"""Check Slurm routing, submission arguments and delayed accounting without a scheduler."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from amscjobmanager import api_general
from amscjobmanager.api_implementations import local_slurm
from amscjobmanager.api_implementations.iri import globus
from amscjobmanager.api_implementations.local_slurm.configuration import LocalSlurmSiteConfiguration
from amscjobmanager.globals import addSandboxDirs, checkSafePath
from amscjobmanager.manager_config import ManagerConfig, setupManager
from amscjobmanager.site_configuration import SiteConfiguration


class LocalSlurmTests(unittest.TestCase):
    """Use temporary site definitions and mock Slurm clients and Globus submissions."""

    def test_submission_keeps_scheduler_options_outside_the_script(self):
        """Submit through sbatch, using literal executable arguments and explicit resource options."""
        with TemporaryDirectory() as directory, patch.object(local_slurm, "_run", return_value="123;laptop\n") as run:
            identifier = local_slurm.executeJob(
                "local", "program", ["spaces $HOME"], 2, 3, 0, "61", "debug", "",
                directory, exclusive=False, pre_launch="export STEP=pre", post_launch="date",
            )
        self.assertEqual(identifier, "123")
        command = run.call_args.args[0]
        script = run.call_args.kwargs["script"]
        self.assertIn("--ntasks=6", command)
        self.assertIn("--ntasks-per-node=3", command)
        self.assertIn("--partition=debug", command)
        self.assertIn("--time=2", command)
        self.assertFalse(any(option.startswith("--gpus") for option in command))
        self.assertNotIn("--wait", command)
        self.assertTrue(script.startswith("#!/bin/bash\n:\n"))
        self.assertIn("srun --ntasks 6 -- program 'spaces $HOME' || exit $?", script)
        self.assertLess(script.index("export STEP=pre"), script.index("srun"))
        self.assertLess(script.index("srun"), script.index("date"))

    def test_delayed_accounting_remains_retryable(self):
        """A job missing from the controller stays unresolved until its accounting record arrives."""
        with patch.object(local_slurm, "_run", side_effect=[
            "", "", "", "12|CANCELLED by 1000|0:15|2026-12-21T16:29:25\n",
        ]):
            with self.assertRaisesRegex(RuntimeError, "no terminal accounting record"):
                local_slurm.getJobState("mylaptop", "12")
            observation = local_slurm.getJobState("mylaptop", "12")
        self.assertEqual(observation["state"], "canceled")
        self.assertEqual(observation["exit_code"], -15)
        self.assertIsInstance(observation["exit_timestamp"], float)

    def test_live_status_comes_from_the_controller(self):
        """Use controller states for running and held jobs without querying accounting."""
        for response, expected in (("12|RUNNING|None\n", "active"), ("12|PENDING|JobHeldUser\n", "held")):
            with self.subTest(expected=expected), patch.object(local_slurm, "_run", return_value=response) as run:
                self.assertEqual(local_slurm.getJobState("mylaptop", "12"), {"state": expected})
                self.assertEqual(run.call_count, 1)
                self.assertEqual(run.call_args.args[0][0], "squeue")

    def test_name_lookup_uses_both_sources(self):
        """Recover a finished job by exact name and treat an accounting outage as a failed lookup."""
        with patch.object(local_slurm, "_run", side_effect=["", "17|amscjm_test\n"]):
            self.assertEqual(local_slurm.findJobByName("mylaptop", "amscjm_test"), "17")
        with patch.object(local_slurm, "_run", side_effect=["", RuntimeError("accounting offline")]):
            with self.assertRaisesRegex(RuntimeError, "accounting offline"):
                local_slurm.findJobByName("mylaptop", "amscjm_test")
        with patch.object(local_slurm, "_run", side_effect=["23|amscjm_test\n", "17|amscjm_test\n"]):
            with self.assertRaisesRegex(RuntimeError, "Multiple Slurm jobs"):
                local_slurm.findJobByName("mylaptop", "amscjm_test")

    def test_site_registers_alias_and_authorizes_only_mapped_sandbox(self):
        """Use one configured alias for local files, compute routing, and both Globus directions."""
        with TemporaryDirectory() as directory, patch.object(api_general, "_machine_backends", {}), \
             patch.object(api_general, "_slurm_globus_filesystems", {}), \
             patch.object(api_general.globals, "remote_workdir", None), \
             patch.object(api_general.iri_state, "initializeIRI"), \
             patch.object(api_general, "initializeLocal"), \
             patch.object(globus, "_transfer_post", return_value=({"transfer_uuid": "transfer-id"}, 200)) as transfer:
            base = Path(directory)
            safe = base / "safe"
            safe.mkdir()
            (safe / "escape").symlink_to(base)
            endpoint = "ffffffff-1234-4000-8000-123456789abc"
            site = SiteConfiguration(schema_version=2, name="slurm-test", configuration=LocalSlurmSiteConfiguration(
                api_implementation="local_slurm", machine="mylaptop", globus_filesystems=[
                    {"endpoint": endpoint, "filesystem_roots": [str(base)], "globus_root": "/exports"},
                ]))
            (base / "slurm-test.json").write_text(site.model_dump_json())
            setupManager(ManagerConfig(site_configuration_directory=directory, sandbox_directories={}))
            self.assertEqual(api_general.getMachineImplementations("MYLAPTOP"), ["slurm"])
            self.assertEqual(api_general.pathStat("mylaptop", str(safe))["type"], "dir")
            self.assertFalse(globus.checkSafeGlobusPath(endpoint, "/exports/safe"))
            addSandboxDirs({"mylaptop": str(safe)})

            globus.globusCopy("mylaptop", str(safe), "external-uuid", "/input", dest_path_type="filesystem")
            self.assertEqual(transfer.call_args.kwargs["data"]["destination_path"], "/exports/safe/")
            globus.globusCopy("external-uuid", "/output", "mylaptop", str(safe / "result"),
                              source_path_type="filesystem")
            self.assertEqual(transfer.call_args.kwargs["data"]["source_path"], "/exports/safe/result")
            self.assertTrue(globus.checkSafeGlobusPath(endpoint, "/exports/safe/nested"))
            self.assertFalse(globus.checkSafeGlobusPath(endpoint, "/exports/safe/escape"))
            self.assertFalse(globus.checkSafeGlobusPath(endpoint, "/exports/outside"))
            with self.assertRaisesRegex(ValueError, "No configured filesystem-to-Globus route"):
                globus._resolve_transfer_path("mylaptop", "/unmapped", "filesystem")

    def test_slurm_can_share_the_local_machine_name(self):
        """Keep exec selectable alongside Slurm and require explicit selection on ambiguity."""
        with TemporaryDirectory() as directory, patch.object(api_general, "_machine_backends", {}), \
             patch.object(api_general, "_slurm_globus_filesystems", {}), \
             patch.object(api_general.globals, "remote_workdir", None), \
             patch.object(api_general.iri_state, "initializeIRI"), \
             patch.object(api_general, "initializeLocal"):
            site = SiteConfiguration(schema_version=2, name="slurm-test", configuration=LocalSlurmSiteConfiguration(
                api_implementation="local_slurm", machine="local"))
            (Path(directory) / "slurm-test.json").write_text(site.model_dump_json())
            setupManager(ManagerConfig(site_configuration_directory=directory, sandbox_directories={"local": [directory]}))
            self.assertIn("exec", api_general.getMachineImplementations("local"))
            self.assertEqual(api_general.resolveMachineImplementation("local", "slurm"), "slurm")
            with self.assertRaisesRegex(api_general.MachineRouteError, "multiple"):
                api_general.resolveMachineImplementation("local")
            self.assertTrue(checkSafePath("local", Path(directory) / "file", allow_tmp=False))
