"""Check Slurm routing, submission arguments and delayed accounting without a scheduler."""

from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone
from io import StringIO
from pathlib import Path
from subprocess import CompletedProcess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import call, patch

from pydantic import ValidationError

from amscjobmanager import api_general
from amscjobmanager.api_implementations import local, local_slurm, slurm
from amscjobmanager.api_implementations.iri import state
from amscjobmanager import globus
from amscjobmanager.globus_api_implementations import iri as iri_transfer
from amscjobmanager.api_implementations.local_slurm.configuration import LocalSlurmSiteConfiguration
from amscjobmanager.globals import addSandboxDirs, checkSafePath
from amscjobmanager.manager_config import ManagerConfig, setupManager
from amscjobmanager.site_configuration import SiteConfiguration
from utilities import discover_local_slurm


class LocalSlurmTests(unittest.TestCase):
    """Use temporary site definitions and mock Slurm clients and Globus submissions."""

    def test_submission_keeps_scheduler_options_outside_the_script(self):
        """Submit through sbatch, using literal executable arguments and explicit resource options."""
        site = LocalSlurmSiteConfiguration(api_implementation="local_slurm", machine="local",
                                           queue_map="partition", queues=["debug"])
        with TemporaryDirectory() as directory, patch.object(local_slurm, "_sites", {"local": site}), \
             patch.object(local_slurm, "_run", return_value="123;laptop\n") as run:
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

    def test_qos_submission_and_saved_queue_list(self):
        """Send QoS rather than partition options, and read queue names without scheduler calls."""
        site = LocalSlurmSiteConfiguration(api_implementation="local_slurm", machine="local",
                                           queue_map="qos", queues=["debug"], constraint="cpu")
        with TemporaryDirectory() as directory, patch.object(local_slurm, "_sites", {"local": site}), \
             patch.object(local_slurm, "_run", return_value="123\n") as run:
            self.assertEqual(local_slurm.getMachineQueues("local"), [("debug", "Slurm QoS")])
            run.assert_not_called()
            for queue in ("debug", ""):
                local_slurm.executeBatchJobCompat("local", "true", 1, 1, 0, "60", queue, "", directory)
                flags = [arg for arg in run.call_args.args[0] if arg.startswith(("--qos", "--partition"))]
                self.assertEqual(flags, ["--qos=debug"] if queue else [])
                self.assertIn("--constraint=cpu", run.call_args.args[0])

    def test_queue_configuration_requires_a_valid_mapping_and_list(self):
        """Reject a missing or unsupported queue_map and a missing queues list."""
        for settings in ({}, {"queue_map": "qos"}, {"queue_map": "account", "queues": []}):
            with self.subTest(settings=settings), self.assertRaises(ValidationError):
                LocalSlurmSiteConfiguration(api_implementation="local_slurm", machine="local", **settings)

    def test_discover_queue_names_by_type(self):
        """Read partitions or the current user's QoS names, with an optional account filter."""
        with patch.object(local_slurm, "_run", return_value="debug\nshared\ndebug\n") as run:
            self.assertEqual(local_slurm.discoverQueueNames("local", "partition"), ["debug", "shared"])
            self.assertEqual(run.call_args.args[0][0], "sinfo")
        with patch.object(local_slurm, "_run", side_effect=["ClusterName = cluster\n", "debug,regular\ndebug\n"]) as run, \
             patch.object(local_slurm, "localUsername", return_value="caller"):
            self.assertEqual(local_slurm.discoverQueueNames("local", "qos", "project"), ["debug", "regular"])
            self.assertEqual(run.call_args.args[0], ["sacctmgr", "-nP", "show", "assoc", "where",
                                                    "cluster=cluster", "user=caller", "format=QOS", "account=project"])

    def test_probe_confirms_cancellation_after_delayed_accounting(self):
        """Hold a QoS job, verify the assignment, cancel it, and wait for accounting."""
        with patch.object(local_slurm, "_run", side_effect=["123\n", "debug\n", ""]) as run, \
             patch.object(local_slurm._operations, "getJobState", side_effect=[RuntimeError("not visible"), {"state": "canceled"}]), \
             patch.object(slurm.time, "sleep"):
            self.assertEqual(local_slurm.probeQueue("local", "qos", "debug", "project"), "123")
        command = run.call_args_list[0].args[0]
        self.assertIn("--hold", command)
        self.assertIn("--qos=debug", command)
        self.assertIn("--account=project", command)
        self.assertEqual(run.call_args_list[1].args[0][-1], "--format=%q")
        self.assertEqual(run.call_args_list[2].args[0], ["scancel", "--", "123"])

    def test_probe_cancels_after_failed_lookup(self):
        """Cancel the held job even when its assignment query fails."""
        with patch.object(local_slurm, "_run", side_effect=["123\n", RuntimeError("lookup failed"), ""]) as run, \
             patch.object(local_slurm._operations, "getJobState", return_value={"state": "canceled"}):
            with self.assertRaisesRegex(RuntimeError, "lookup failed"):
                local_slurm.probeQueue("local", "partition", "debug")
        self.assertEqual(run.call_args_list[-1].args[0], ["scancel", "--", "123"])

    def test_probe_allows_a_site_rewritten_qos(self):
        """Keep the submitted alias when Slurm reports a different assigned QoS."""
        with patch.object(local_slurm, "_run", side_effect=["123\n", "regular_0\n", ""]) as run, \
             patch.object(local_slurm._operations, "getJobState", return_value={"state": "canceled"}):
            self.assertEqual(local_slurm.probeQueue("local", "qos", "regular", "project", constraint="cpu"), "123")
        self.assertIn("--qos=regular", run.call_args_list[0].args[0])
        self.assertIn("--constraint=cpu", run.call_args_list[0].args[0])
        self.assertEqual(run.call_args_list[-1].args[0], ["scancel", "--", "123"])

    def test_rejected_probe_checks_the_live_queue_only(self):
        """Report the submission rejection without looking through accounting history."""
        with patch.object(local_slurm, "_run", side_effect=[RuntimeError("rejected by Slurm"), ""]) as run:
            with self.assertRaisesRegex(RuntimeError, "rejected by Slurm"):
                local_slurm.probeQueue("local", "qos", "regular")
        self.assertEqual([entry.args[0][0] for entry in run.call_args_list], ["sbatch", "squeue"])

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

    def test_accounting_search_uses_the_recorded_time_in_utc(self):
        """Recover an archived job using a UTC search boundary across a DST change."""
        submitted_at = int(datetime(2026, 11, 1, 6, 3, tzinfo=timezone.utc).timestamp())
        with patch.dict(local_slurm.os.environ, {"TZ": "America/New_York"}), \
             patch.object(local_slurm, "localUsername", return_value="caller"), \
             patch.object(local_slurm.subprocess, "run", side_effect=[
                 CompletedProcess([], 0, stdout=""),
                 CompletedProcess([], 0, stdout="17|amscjm_test\n"),
             ]) as run:
            self.assertEqual(local_slurm.findJobByName("mylaptop", "amscjm_test", submitted_at=submitted_at), "17")
            self.assertEqual(local_slurm.os.environ["TZ"], "America/New_York")
        self.assertIn("--starttime=2026-11-01T05:58:00", run.call_args.args[0])
        self.assertEqual(run.call_args.kwargs["env"]["TZ"], "UTC")

    def test_site_registers_alias_and_authorizes_only_mapped_sandbox(self):
        """Use one configured alias for local files, compute routing, and both Globus directions."""
        with TemporaryDirectory() as directory, \
             patch.object(local_slurm, "_sites", {}), \
             patch.object(globus, "_machine_routes", None), \
             patch.dict(globus.special_globus_endpoints), \
             patch.object(api_general.globals, "remote_workdir", None), \
             patch.object(state, "initializeIRI"), \
             patch.object(local, "initializeLocal"), \
             patch.object(globus, "resolveTransferImplementation", return_value="iri"), \
             patch.object(iri_transfer, "submitTransfer", return_value="transfer-id") as transfer:
            base = Path(directory)
            safe = base / "safe"
            safe.mkdir()
            (safe / "escape").symlink_to(base)
            endpoint = "ffffffff-1234-4000-8000-123456789abc"
            site = SiteConfiguration(schema_version=2, name="slurm-test", configuration=LocalSlurmSiteConfiguration(
                api_implementation="local_slurm", machine="mylaptop", queue_map="partition", queues=["debug"], globus_filesystems=[
                    {"endpoint": endpoint, "filesystem_roots": [str(base)], "globus_root": "/exports"},
                ]))
            (base / "slurm-test.json").write_text(site.model_dump_json())
            setupManager(ManagerConfig(site_configuration_directory=directory, sandbox_directories={}))
            self.assertEqual(api_general.getMachineImplementations("MYLAPTOP"), ["slurm"])
            self.assertTrue(api_general.supportsOperation("mylaptop", "slurm", "pathStat"))
            self.assertEqual(api_general.getMachineQueues("mylaptop"), [("debug", "Slurm partition")])
            self.assertEqual(api_general.pathStat("mylaptop", str(safe))["type"], "dir")
            self.assertFalse(globus.checkSafeGlobusPath(endpoint, "/exports/safe"))
            addSandboxDirs({"mylaptop": str(safe)})

            globus.globusCopy("mylaptop", str(safe), "external-uuid", "/input", dest_path_type="filesystem")
            self.assertEqual(transfer.call_args.kwargs["destination_path"], "/exports/safe/")
            globus.globusCopy("external-uuid", "/output", "mylaptop", str(safe / "result"),
                              source_path_type="filesystem")
            self.assertEqual(transfer.call_args.kwargs["source_path"], "/exports/safe/result")
            self.assertTrue(globus.checkSafeGlobusPath(endpoint, "/exports/safe/nested"))
            self.assertFalse(globus.checkSafeGlobusPath(endpoint, "/exports/safe/escape"))
            self.assertFalse(globus.checkSafeGlobusPath(endpoint, "/exports/outside"))
            with self.assertRaisesRegex(ValueError, "No configured filesystem-to-Globus route"):
                globus._resolve_transfer_path("mylaptop", "/unmapped", "filesystem")

    def test_slurm_can_share_the_local_machine_name(self):
        """Require a compute route but share one filesystem resolver for exec and Slurm."""
        with TemporaryDirectory() as directory, \
             patch.object(local_slurm, "_sites", {}), \
             patch.object(globus, "_machine_routes", None), \
             patch.dict(globus.special_globus_endpoints), \
             patch.object(api_general.globals, "remote_workdir", None), \
             patch.object(state, "initializeIRI"), \
             patch.object(local, "initializeLocal"):
            root = Path(directory)
            safe = root / "safe"
            safe.mkdir()
            (safe / "escape").symlink_to(root)
            endpoint = "ffffffff-1234-4000-8000-123456789abc"
            site = SiteConfiguration(schema_version=2, name="slurm-test", configuration=LocalSlurmSiteConfiguration(
                api_implementation="local_slurm", machine="local", queue_map="partition", queues=["local"],
                globus_filesystems=[{"endpoint": endpoint, "filesystem_roots": [directory], "globus_root": "/export"}]))
            (root / "slurm-test.json").write_text(site.model_dump_json())
            setupManager(ManagerConfig(site_configuration_directory=directory, sandbox_directories={"local": [str(safe)]}))
            self.assertIn("exec", api_general.getMachineImplementations("local"))
            self.assertEqual(api_general.resolveMachineImplementation("local", "slurm"), "slurm")
            with self.assertRaisesRegex(api_general.MachineRouteError, "multiple"):
                api_general.resolveMachineImplementation("local")
            self.assertTrue(checkSafePath("local", safe / "file", allow_tmp=False))
            self.assertTrue(globus.checkSafeGlobusPath(endpoint, "/export/safe/file"))
            self.assertFalse(globus.checkSafeGlobusPath(endpoint, "/export/safe/escape/file"))

    def test_discovery_saves_only_passing_queues_and_preserves_globus(self):
        """Probe every candidate and retain existing mappings when some queues pass."""
        with TemporaryDirectory() as directory, redirect_stdout(StringIO()) as messages, \
             patch.object(local_slurm._operations, "queryMachineStatus", return_value=True), \
             patch.object(local_slurm._operations, "discoverQueueNames", return_value=["debug", "denied", "regular"]), \
             patch.object(local_slurm._operations, "probeQueue", side_effect=["1", RuntimeError("denied by Slurm"), "2"]) as probe, \
             patch("builtins.input", return_value="yes"):
            base = Path(directory)
            config = base / "config.json"
            config.write_text(ManagerConfig(site_configuration_directory=directory, sandbox_directories={}).model_dump_json())
            site_path = base / "local-slurm.json"
            payload = LocalSlurmSiteConfiguration(api_implementation="local_slurm", machine="local",
                queue_map="partition", queues=["old"], globus_filesystems=[
                    {"endpoint": "ffffffff-1234-4000-8000-123456789abc", "filesystem_roots": ["/data"],
                     "globus_root": "/exports"},
                ])
            site_path.write_text(SiteConfiguration(schema_version=2, name="local-slurm", configuration=payload).model_dump_json())
            self.assertEqual(discover_local_slurm.main([str(config), "local", "qos", "--account", "project"]), 0)
            saved = SiteConfiguration.fromFile(site_path).configuration
            self.assertEqual(saved.queue_map, "qos")
            self.assertEqual(saved.queues, ["debug", "regular"])
            self.assertEqual(SiteConfiguration.fromFile(site_path).globus.machines["local"], payload.globus_filesystems)
            self.assertEqual(probe.call_args_list, [call("local", "qos", name, "project", constraint=None)
                                                   for name in ["debug", "denied", "regular"]])
            self.assertIn("denied: failed probe", messages.getvalue())

            # An all-rejected rerun must leave the previous result intact.
            previous = site_path.read_bytes()
            probe.side_effect = RuntimeError("denied by Slurm")
            with self.assertRaises(SystemExit), redirect_stderr(StringIO()) as errors:
                discover_local_slurm.main([str(config), "local", "qos"])
            self.assertIn("No Slurm qos queues passed", errors.getvalue())
            self.assertEqual(site_path.read_bytes(), previous)

    def test_discovery_probes_discovered_queues_and_explicit_extras(self):
        """Add a QoS alias absent from associations and probe duplicate names only once."""
        with TemporaryDirectory() as directory, redirect_stdout(StringIO()), \
             patch.object(local_slurm._operations, "queryMachineStatus", return_value=True), \
             patch.object(local_slurm._operations, "discoverQueueNames", return_value=["debug", "regular_0"]) as discover, \
             patch.object(local_slurm._operations, "probeQueue", return_value="1") as probe:
            config_path = Path(directory) / "config.json"
            config_path.write_text(ManagerConfig(site_configuration_directory=directory,
                                                 sandbox_directories={}).model_dump_json())
            self.assertEqual(discover_local_slurm.main([
                str(config_path), "perlmutter", "qos", "--account", "project",
                "--constraint", "cpu", "--queue", "debug", "--queue", "regular", "--queue", "regular",
            ]), 0)
            discover.assert_called_once_with("perlmutter", "qos", "project")
            self.assertEqual(probe.call_args_list, [call("perlmutter", "qos", name, "project", constraint="cpu")
                                                   for name in ["debug", "regular_0", "regular"]])
            saved = SiteConfiguration.fromFile(Path(directory) / "local-slurm.json").configuration
            self.assertEqual(saved.queues, ["debug", "regular_0", "regular"])
            self.assertEqual(saved.constraint, "cpu")

    def test_discovery_requires_queue_map(self):
        """Reject omission of the mode before reading the manager configuration."""
        with redirect_stderr(StringIO()) as errors, self.assertRaises(SystemExit) as failure:
            discover_local_slurm.main(["missing.json", "local"])
        self.assertEqual(failure.exception.code, 2)
        self.assertIn("queue_map", errors.getvalue())
