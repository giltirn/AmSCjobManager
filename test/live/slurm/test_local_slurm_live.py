"""Exercise real Slurm jobs through the local or SSH command transport."""

import argparse
from contextlib import ExitStack
from io import BytesIO
from pathlib import Path, PurePosixPath
import tempfile
import time
from uuid import uuid4

from amscjobmanager import api_general
from amscjobmanager.action_manager import ActionStatus
from amscjobmanager.compute_actions import ExecuteBatchScriptComputeAction, ExecuteJobComputeAction
from amscjobmanager.globals import addSandboxDirs, getSandboxDirs
from amscjobmanager.manager_config import setupManager
from amscjobmanager.workflow_data import WorkflowData


def waitFor(workflows: WorkflowData, workflow_id: int, expected: ActionStatus, timeout: float):
    """Wait timeout seconds for expected workflow status and return its execution details.

    workflows is the open WorkflowData instance and workflow_id is the database ID.
    Advance the manager between reads and fail early on an unexpected terminal state.
    """
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        workflows.progress()
        status = workflows.workflowStatus(workflow_id)
        if ((expected == ActionStatus.ACTIVE and workflows.headActionStatus(workflow_id)
             in (ActionStatus.ACTIVE, ActionStatus.PROVIDER_HELD))
                or (expected != ActionStatus.ACTIVE and status == expected)):
            action_id = workflows.listWorkflowActions(workflow_id)[0]["action_id"]
            return workflows.getActionDetails(action_id).execution
        if status in (ActionStatus.COMPLETED, ActionStatus.FAILED, ActionStatus.CANCELED):
            raise AssertionError(f"Workflow {workflow_id} ended as {status.name}; expected {expected.name}")
        time.sleep(0.25)
    raise TimeoutError(f"Workflow {workflow_id} did not reach {expected.name} within {timeout:g}s")


def main(argv: list[str] | None = None) -> int:
    """Run success, failure, recovery, and cancellation checks and return 0 on success."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="Manager config with a Slurm route")
    parser.add_argument("machine", help="Configured Slurm machine name")
    parser.add_argument("--api-impl", choices=("slurm", "ssh_slurm"), default="slurm",
                        help="Slurm command transport (default: local slurm)")
    parser.add_argument("--sandbox", help="Override the machine's first configured sandbox root")
    parser.add_argument("--queue", default="", help="Slurm partition or QoS (default scheduler queue)")
    parser.add_argument("--account", default="", help="Slurm account (default scheduler account)")
    parser.add_argument("--gpus-per-rank", type=int, default=0, help="GPUs per rank for each test job")
    parser.add_argument("--ranks-per-node", type=int, default=2, help="Ranks for the structured job")
    parser.add_argument("--poll-interval", type=float, default=2, help="Seconds between provider status polls")
    parser.add_argument("--timeout", type=float, default=90, help="Timeout per check in seconds")
    args = parser.parse_args(argv)
    if args.poll_interval <= 0:
        parser.error("--poll-interval must be positive")
    setupManager(args.config)
    route = api_general.resolveMachineImplementation(args.machine, args.api_impl)
    if not api_general.supportsOperation(args.machine, route, "executeJob"):
        parser.error(f"The live test requires compute support on {route}")
    if args.sandbox is None:
        configured = getSandboxDirs(args.machine).get(args.machine.lower(), [])
        if not configured:
            parser.error(f"Configure a sandbox for {args.machine!r} or supply --sandbox")
        sandbox = configured[0]
    else:
        sandbox = args.sandbox
        addSandboxDirs({args.machine: [sandbox]})

    # The manager database is local for both routes. SSH test artifacts remain
    # on the target, where the login host and compute nodes need to share them.
    with ExitStack() as cleanup:
        if route == "ssh_slurm":
            root = PurePosixPath(sandbox) / f"amsc-ssh-slurm-live-{uuid4().hex}"
            api_general.remoteMkdir(args.machine, str(root), api_impl=route)
            print(f"Retaining SSH Slurm artifacts in {args.machine}:{root}", flush=True)
            database_dir = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="amsc-slurm-db-"))
        else:
            database_dir = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="amsc-slurm-live-", dir=sandbox))
            root = PurePosixPath(database_dir)
        database = str(Path(database_dir) / "workflows.sqlite")
        settings = dict(machine=args.machine, api_impl=route, nodes=1, gpus_per_rank=args.gpus_per_rank,
                        time="60", queue=args.queue, account=args.account, exclusive=False)
        workflows = WorkflowData(database, poll_freq=args.poll_interval)
        live_job = None
        submission_name = None
        submitted_at = None
        try:
            # Run the requested ranks with hooks, then check the logs and terminal accounting fields.
            run = root / "success"
            api_general.remoteMkdir(args.machine, str(run), api_impl=route)
            # Upload through the selected transport, read on a compute node,
            # then read the resulting file back through the original transport.
            contents = b"shared Slurm filesystem\n"
            api_general.uploadBytes(args.machine, str(run / "input"), BytesIO(contents), api_impl=route)
            workflow_id = workflows.enqueueWorkflow(ExecuteJobComputeAction(
                **settings, rundir=str(run), ranks_per_node=args.ranks_per_node, executable="/bin/bash",
                arguments=["-c", 'test -r input || exit 8; '
                           'if [[ $SLURM_PROCID == 0 ]]; then cat input > result || exit 9; fi; '
                           'echo "rank=$SLURM_PROCID:$PHASE"'],
                pre_launch="export PHASE=pre", post_launch="echo post"))
            execution = waitFor(workflows, workflow_id, ActionStatus.COMPLETED, args.timeout)
            assert execution.exit_code == 0 and execution.exit_timestamp is not None
            expected_lines = {f"rank={rank}:pre" for rank in range(args.ranks_per_node)} | {"post"}
            logs = api_general.downloadFileContents(args.machine, str(run / "run.log"), api_impl=route)
            assert set(logs.splitlines()) == expected_lines
            result = api_general.downloadFileContents(args.machine, str(run / "result"), api_impl=route)
            assert result == contents.decode()
            scripts = [path for path in api_general.remoteLs(args.machine, str(run), api_impl=route)
                       if PurePosixPath(path).match("submit.*.sh")]
            assert len(scripts) == 1, scripts
            script = api_general.downloadFileContents(args.machine, scripts[0], api_impl=route)
            assert "# sbatch --parsable" in script and "--ntasks-per-node=" in script
            print(f"Structured job passed: {execution.api_key}")

            # Verify that a batch-script failure retains the process exit status and timestamp.
            run = root / "failure"
            api_general.remoteMkdir(args.machine, str(run), api_impl=route)
            workflow_id = workflows.enqueueWorkflow(ExecuteBatchScriptComputeAction(
                **settings, rundir=str(run), ranks_per_node=1, script_body="exit 7"))
            execution = waitFor(workflows, workflow_id, ActionStatus.FAILED, args.timeout)
            assert execution.exit_code == 7 and execution.exit_timestamp is not None
            print(f"Batch job failed as expected: {execution.api_key}, exit status 7")

            # Simulate a crash after Slurm accepted the job, before the manager
            # saves the job ID. Recover the original job by its recorded name.
            workflows.stopWorkers()
            workflows.conn.close()
            workflows = WorkflowData(database, poll_freq=args.poll_interval, _test_crash_at="remote_submission_completed")
            run = root / "recover"
            api_general.remoteMkdir(args.machine, str(run), api_impl=route)
            action = ExecuteBatchScriptComputeAction(
                **settings, rundir=str(run), ranks_per_node=1, script_body="sleep 45")
            workflow_id = workflows.enqueueWorkflow(action)
            action_id = workflows.listWorkflowActions(workflow_id)[0]["action_id"]
            deadline = time.monotonic() + args.timeout
            while time.monotonic() < deadline:
                workflows.progress()
                execution = workflows.getActionDetails(action_id).execution
                if execution is not None and execution.submission_attempts:
                    submission_name = execution.submission_name
                    submitted_at = execution.last_submission_attempt
                    break
                time.sleep(0.25)
            assert submission_name is not None and submitted_at is not None, "Slurm submission did not start"
            while live_job is None and time.monotonic() < deadline:
                live_job = api_general.findJobByName(args.machine, submission_name,
                                                     submitted_at=submitted_at, api_impl=route)
                if live_job is None:
                    time.sleep(min(args.poll_interval, 2))
            assert live_job is not None, "Slurm did not accept the job"
            workflows.stopWorkers()
            execution = workflows.getActionDetails(action_id).execution
            assert execution.api_key is None and execution.submission_attempts == 1
            workflows.conn.close()
            if route == "ssh_slurm":
                from amscjobmanager.api_implementations.ssh.transport import closeConnections

                closeConnections()
            workflows = WorkflowData(database, poll_freq=args.poll_interval)
            recovered = waitFor(workflows, workflow_id, ActionStatus.ACTIVE, args.timeout)
            assert recovered.api_key == live_job and recovered.submission_attempts == 1
            print(f"Reopened workflow and recovered Slurm job {live_job}")

            # Cancel the recovered job through the workflow and verify the provider state.
            workflows.cancelWorkflow(workflow_id)
            waitFor(workflows, workflow_id, ActionStatus.CANCELED, args.timeout)
            deadline = time.monotonic() + args.timeout
            while time.monotonic() < deadline:
                try:
                    if api_general.getJobState(args.machine, live_job, api_impl=route)["state"] == "canceled":
                        live_job = None
                        submission_name = None
                        break
                except RuntimeError:
                    pass
                time.sleep(args.poll_interval)
            assert live_job is None, "Slurm did not report cancellation"
            print("Recovered job canceled")
        finally:
            workflows.stopWorkers()
            workflows.conn.close()
            if submission_name is not None:
                try:
                    if live_job is None:
                        live_job = api_general.findJobByName(args.machine, submission_name,
                                                             submitted_at=submitted_at, api_impl=route)
                    if live_job is not None:
                        api_general.cancelJob(args.machine, live_job, api_impl=route)
                except RuntimeError as exc:
                    print(f"Slurm test job cleanup failed: {exc}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
