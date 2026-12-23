"""Exercise SSH job control with real Bash processes and a local test transport."""

from pathlib import Path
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
        """Cancel a script and its child using only the durable SSH state path."""
        jobid = api.executeBatchJobCompat(self.machine, "sleep 60 &\nprintf '%s\\n' \"$!\" > child\nwait\n",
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
            self.assertEqual(api.findJobByName(self.machine, "cancel test", api_impl="ssh_exec"), jobid)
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
