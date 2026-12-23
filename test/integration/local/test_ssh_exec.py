"""Exercise SSH job control with real Bash processes and a local test transport."""

import os
from pathlib import Path
import signal
import subprocess
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from amscjobmanager import api_general as api
from amscjobmanager import globals as sandbox
from amscjobmanager.action_manager import ActionStatus, SimulatedCrash
from amscjobmanager.actions_base import ActionClass
from amscjobmanager.api_implementations import ssh
from amscjobmanager.api_implementations.ssh import ssh_exec, transport
from amscjobmanager.api_implementations.ssh.configuration import SSHMachineConfiguration
from amscjobmanager.compute_actions import ExecuteJobComputeAction
from amscjobmanager.job_state import JobStateUnavailable
from amscjobmanager.workflow_data import WorkflowData
from support.action_manager_helpers import DirectComputeActions


class SSHExecTests(unittest.TestCase):
    def setUp(self):
        """Configure an SSH target and run its commands on this test host."""
        self.directory = Path(self.enterContext(TemporaryDirectory()))
        self.rundir = self.directory / "run directory"
        self.rundir.mkdir()
        self.state = self.directory / "state outside sandbox"
        self.machine = "ssh-fixture"
        self.foreign_host = False
        self.enterContext(patch.object(transport, "_targets", {}))
        self.enterContext(patch.object(transport, "_connections", {}))
        transport.initializeSSH({self.machine: SSHMachineConfiguration(host="fixture", job_state_directory=str(self.state))}, {})
        self.enterContext(patch.object(sandbox, "remote_workdir", {
            self.machine: [sandbox.SandboxDirectory(str(self.rundir), validated=True)],
        }))
        self.enterContext(patch.object(ssh, "runCommand", self.runCommand))
        self.enterContext(patch.object(ssh_exec, "runCommand", self.runCommand))

    def runCommand(self, machine, arguments, *, timeout=30, stdin=None):
        """Execute the SSH argument vector or shell text locally and return status and output bytes.

        machine is the configured fixture name. timeout is in seconds and stdin
        is optional bytes sent to the process.
        """
        self.assertEqual(machine, self.machine)
        if isinstance(arguments, str):
            arguments = ["/bin/bash", "-c", arguments]
        elif self.foreign_host and arguments[:2] == ["/bin/bash", "-c"] and arguments[3] == "amsc-ssh-job":
            # Share the job directory while simulating the host and boot IDs
            # of a different SSH login node.
            control = arguments[2].replace('host=$(uname -n)', 'host=another-login-node')
            control = control.replace('boot=$(< /proc/sys/kernel/random/boot_id)', 'boot=another-boot')
            arguments = [*arguments[:2], control, *arguments[3:]]
        result = subprocess.run(arguments, input=stdin, capture_output=True, timeout=timeout)
        return result.returncode, result.stdout, result.stderr

    def test_recover_accepted_job_without_resubmitting(self):
        """Reopen the workflow database after acceptance but before the ID is recorded.

        Run the actual supervisor and verify the reconstructed action reports the
        remote exit details. Check that the script appended its marker only once.
        """
        database = self.directory / "workflows.sqlite"
        factories = {ActionClass.COMPUTE: DirectComputeActions}
        workflows = WorkflowData(database, _test_action_manager_factories=factories)
        action = ExecuteJobComputeAction(self.machine, "", "", "60", "/bin/bash",
                                         ["-c", "printf '%s\\n' \"$1\" >> result", "bash", "literal $*"],
                                         1, 0, nodes=1, rundir=str(self.rundir), api_impl="ssh_exec",
                                         pre_launch="printf 'pre\\n' > result", post_launch="printf 'post\\n' >> result")
        try:
            workflow_id = workflows.enqueueWorkflow(action)
            workflows.startWorkflows([workflow_id])
            compute = workflows.getManager(ActionClass.COMPUTE)

            def interruptSubmission(phase):
                """Raise a simulated crash at the named remote acceptance phase."""
                if phase == "remote_submission_completed":
                    raise SimulatedCrash(phase)

            with patch.object(compute, "_maybeSimulateCrash", side_effect=interruptSubmission):
                with self.assertRaises(SimulatedCrash):
                    compute.progress()
            action_id = workflows.workflowState(workflow_id)["head_action_id"]
            execution = workflows.getActionDetails(action_id).execution
            self.assertIsNone(execution.api_key)
            self.assertEqual(execution.action_status, "SCHEDULING")
        finally:
            workflows.stopWorkers()
            workflows.conn.close()

        restored = WorkflowData(database, _test_action_manager_factories=factories)
        try:
            with patch.object(ssh_exec, "executeJob", side_effect=AssertionError("Duplicate SSH submission")):
                restored.progress()
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                status = restored.headActionStatus(workflow_id, force_poll=True)
                if status == ActionStatus.COMPLETED:
                    break
                time.sleep(.03)
            else:
                self.fail(f"SSH job did not complete: {status}")
            execution = restored.getActionDetails(action_id).execution
            self.assertIsNotNone(execution.api_key)
            self.assertEqual(execution.exit_code, 0)
            self.assertGreater(execution.exit_timestamp, 0)
            self.assertEqual(list(self.state.iterdir()), [self.state / execution.api_key])
            self.assertEqual((self.rundir / "result").read_text(), "pre\nliteral $*\npost\n")
        finally:
            restored.stopWorkers()
            restored.conn.close()

    def test_cancel_job_after_removing_its_sandbox(self):
        """Cancel a child in another process group from a second node after sandbox removal."""
        script = """set -m
/bin/bash -c 'trap "" TERM; printf "%s\\n" "$$" > child; exec /bin/sleep 60' &
wait
"""
        jobid = api.executeBatchJobCompat(self.machine, script,
                                          1, 1, 0, "60", "", "", str(self.rundir),
                                          name="cancel test", api_impl="ssh_exec")
        self.addCleanup(api.cancelJob, self.machine, jobid, api_impl="ssh_exec")
        child = self.rundir / "child"
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if child.exists() and (pid := child.read_text().strip()):
                break
            time.sleep(.03)
        else:
            self.fail("The job did not start its child process")
        self.assertEqual(api.getJobState(self.machine, jobid, api_impl="ssh_exec")["state"], "active")

        with patch.object(sandbox, "remote_workdir", {}):
            with patch.object(self, "foreign_host", True):
                self.assertEqual(api.findJobByName(self.machine, "cancel test", api_impl="ssh_exec"), jobid)
                self.assertEqual(api.getJobState(self.machine, jobid, api_impl="ssh_exec")["state"], "active")
                api.cancelJob(self.machine, jobid, api_impl="ssh_exec")
                api.cancelJob(self.machine, jobid, api_impl="ssh_exec")
                self.assertEqual(api.getJobState(self.machine, jobid, api_impl="ssh_exec")["state"], "canceled")
        child_stat = Path(f"/proc/{pid}/stat")
        try:
            stat = child_stat.read_text().rpartition(") ")[2]
        except FileNotFoundError:
            pass
        else:
            self.assertTrue(stat.startswith("Z "))

    def test_stale_heartbeat_leaves_workflow_canceling_and_publishes_request(self):
        """Pause a live supervisor, then retry cancellation after it can acknowledge."""
        factories = {ActionClass.COMPUTE: DirectComputeActions}
        workflows = WorkflowData(self.directory / "cancel.sqlite", _test_action_manager_factories=factories)
        try:
            workflow_id = workflows.enqueueWorkflow(ExecuteJobComputeAction(
                self.machine, "", "", "60", "/bin/sleep", ["60"], 1, 0,
                nodes=1, rundir=str(self.rundir), api_impl="ssh_exec",
            ))
            workflows.startWorkflows([workflow_id])
            manager = workflows.getManager(ActionClass.COMPUTE)
            manager.progress()
            action_id = workflows.listWorkflowActions(workflow_id)[0]["action_id"]
            jobid = workflows.getActionDetails(action_id).execution.api_key
            job = self.state / jobid
            pid = int((job / "state").read_text().split()[2])
            self.addCleanup(api.cancelJob, self.machine, jobid, api_impl="ssh_exec")
            os.kill(pid, signal.SIGSTOP)
            try:
                os.utime(job / "heartbeat", (0, 0))
                with patch.object(self, "foreign_host", True), patch.object(
                    ssh_exec, "_JOB_CONTROL", ssh_exec._JOB_CONTROL.replace("attempt<40", "attempt<2")
                ):
                    with self.assertRaisesRegex(JobStateUnavailable, "job state is unknown"):
                        api.getJobState(self.machine, jobid, api_impl="ssh_exec")
                    with self.assertRaisesRegex(RuntimeError, "not acknowledged"):
                        manager.requestCancellation(action_id)
                self.assertTrue((job / "cancel").exists())
                self.assertEqual(manager.queryRecordedStatus(action_id)[0], ActionStatus.CANCELING)
            finally:
                os.kill(pid, signal.SIGCONT)
            manager.progress()
            self.assertEqual(manager.queryRecordedStatus(action_id)[0], ActionStatus.CANCELED)
        finally:
            workflows.stopWorkers()
            workflows.conn.close()

    def test_pid_strategy_requires_original_node_after_config_change(self):
        """Retain a running job's PID strategy and refuse to signal it across nodes."""
        target = transport.getMachineConfiguration(self.machine)
        transport.initializeSSH({self.machine: target.model_copy(update={"supervisor_strategy": "pid"})}, {})
        jobid = api.executeBatchJobCompat(self.machine, "sleep 60", 1, 1, 0, "60", "", "",
                                          str(self.rundir), api_impl="ssh_exec")
        self.addCleanup(api.cancelJob, self.machine, jobid, api_impl="ssh_exec")
        transport.initializeSSH({self.machine: target}, {})
        job = self.state / jobid
        self.assertFalse((job / "heartbeat").exists())
        with patch.object(self, "foreign_host", True):
            with self.assertRaisesRegex(RuntimeError, "requires the original SSH host"):
                api.cancelJob(self.machine, jobid, api_impl="ssh_exec")
        self.assertFalse((job / "cancel").exists())
        api.cancelJob(self.machine, jobid, api_impl="ssh_exec")
        self.assertEqual(api.getJobState(self.machine, jobid, api_impl="ssh_exec")["state"], "canceled")

    def test_only_original_node_can_confirm_a_reboot(self):
        """A foreign boot ID proves nothing until the original hostname is reached."""
        jobid = "a" * 64
        job = self.state / jobid
        job.mkdir(parents=True)
        (job / "state").write_text(f"active old-boot 123 456 file {os.uname().nodename}\n")
        (job / "heartbeat").touch()
        with patch.object(self, "foreign_host", True):
            self.assertEqual(api.getJobState(self.machine, jobid, api_impl="ssh_exec")["state"], "active")
        state = api.getJobState(self.machine, jobid, api_impl="ssh_exec")
        self.assertEqual(state["state"], "failed")
        self.assertNotIn("exit_code", state)

    def test_failed_payload_and_sandbox_rejection(self):
        """Reject an out-of-sandbox run and preserve a failed script's exit details."""
        args = (self.machine, "exit 7", 1, 1, 0, "60", "", "")
        with self.assertRaisesRegex(ValueError, "outside the sandbox"):
            api.executeBatchJobCompat(*args, str(self.directory), api_impl="ssh_exec")
        self.assertFalse(self.state.exists())

        jobid = api.executeBatchJobCompat(*args, str(self.rundir), api_impl="ssh_exec")
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            state = api.getJobState(self.machine, jobid, api_impl="ssh_exec")
            if state["state"] == "failed":
                break
            time.sleep(.03)
        else:
            self.fail(f"SSH job did not fail: {state}")
        self.assertEqual(state["exit_code"], 7)
        self.assertGreater(state["exit_timestamp"], 0)

    def test_mpi_jobs_share_ssh_state_and_run_site_preamble(self):
        """Use a launcher found through the preamble and exercise both remote submission forms."""
        from shlex import quote

        launcher = self.directory / "test-mpiexec"
        launcher.write_text('#!/bin/bash\ntest "$MPI_SITE" = ready || exit 17\n'
                            'printf "%s\\n" "$2" >> ranks\nshift 2\nexec "$@"\n')
        launcher.chmod(0o700)
        preamble = f'export PATH={quote(str(launcher.parent))}:"$PATH"\nexport MPI_SITE=ready'
        target = SSHMachineConfiguration(host="fixture", routes={"ssh_exec", "ssh_mpi"},
                                         job_state_directory=str(self.state),
                                         mpi_launcher=launcher.name, mpi_preamble=preamble)
        transport.initializeSSH({self.machine: target}, {})
        self.assertTrue(api.supportsOperation(self.machine, "ssh_mpi", "executeJob"))

        for batch in (False, True):
            name = f"mpi-{batch}"
            if batch:
                jobid = api.executeBatchJobCompat(self.machine, '<MPIEXEC> -n 3 /bin/true', 1, 1, 0, "60",
                                                  "", "", str(self.rundir), name=name, api_impl="ssh_mpi")
            else:
                jobid = api.executeJob(self.machine, "/bin/true", [], 1, 1, 0, "60", "", "", str(self.rundir),
                                       pre_launch='test "$MPI_SITE" = ready', name=name, api_impl="ssh_mpi")
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                state = api.getJobState(self.machine, jobid, api_impl="ssh_mpi")
                if state["state"] != "active":
                    break
                time.sleep(.03)
            self.assertEqual(state.get("exit_code"), 0, state)
            self.assertEqual(api.findJobByName(self.machine, name, api_impl="ssh_mpi"), jobid)
        self.assertEqual((self.rundir / "ranks").read_text(), "1\n3\n")
