"""Submit and monitor jobs through the manager host's Slurm client."""

import os
from pathlib import Path
import subprocess
from datetime import datetime

from ...globals import checkSafePath
from ...job_state import JobState, TERMINAL_JOB_STATES
from ...local_api import getAbsoluteLocalPath, localUsername
from ...logging import wfapiLog
from ...utils import buildJobScript
from ..iri.globus import downloadFileGlobus, uploadFileGlobus


def _run(command: list[str], *, script: str | None = None) -> str:
    """Run a Slurm argument vector, optionally with Bash script stdin, and return stdout.

    Report command failures with their stderr. Each call has a finite timeout in seconds.
    """
    env = {**os.environ, "LC_ALL": "C", "SLURM_TIME_FORMAT": "standard"}
    if command[0] == "sbatch":
        # Keep the scheduler options supplied by the API authoritative.
        env = {key: value for key, value in env.items() if not key.startswith("SBATCH_")}
    try:
        return subprocess.run(command, input=script, text=True, capture_output=True,
                              check=True, timeout=30, env=env).stdout
    except subprocess.CalledProcessError as exc:
        raise RuntimeError(f"{command[0]} failed ({exc.returncode}): {exc.stderr.strip() or exc.stdout.strip()}") from exc
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError(f"{command[0]} failed: {exc}") from exc


def executeJob(machine: str, executable: str, arguments: list[str], nodes: int,
               ranks_per_node: int, gpus_per_rank: int, time: str, queue: str,
               account: str, job_run_dir: str, exclusive=True, allow_unsafe=False,
               name: str | None = None, *, pre_launch: str | None = None,
               post_launch: str | None = None) -> str:
    """Submit executable and its literal arguments through srun and return the Slurm job ID.

    machine selects the sandbox. nodes, ranks_per_node and gpus_per_rank are
    resource counts. time is walltime in seconds, queue and account select
    the Slurm partition and association (empty strings use scheduler defaults).
    job_run_dir is the working and log directory. exclusive requests exclusive
    nodes, allow_unsafe bypasses path checks, and name labels the job.
    Optional Bash pre_launch and post_launch hooks run before and after srun.
    A failed stage prevents later stages from running.
    """
    if "~" in executable:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    launch = ["srun", "--ntasks", str(nodes * ranks_per_node), "--", executable, *arguments]
    script = buildJobScript(launch, pre_launch, post_launch)
    return executeBatchJobCompat(machine, script, nodes, ranks_per_node, gpus_per_rank, time,
                                 queue, account, job_run_dir, exclusive, allow_unsafe, name)


def executeBatchJobCompat(machine: str, script_body: str, nodes: int, ranks_per_node: int,
                          gpus_per_rank: int, time: str, queue: str, account: str,
                          job_run_dir: str, exclusive=True, allow_unsafe=False,
                          name: str | None = None) -> str:
    """Submit a Bash script and return its Slurm job ID without waiting for execution.

    machine selects the sandbox. script_body provides the shell commands.
    nodes, ranks_per_node and gpus_per_rank are resource counts. time is
    positive walltime in seconds, rounded up to minutes. queue and account
    select a partition and account, or use defaults when empty. job_run_dir
    is the working directory and contains run.log and err.log. exclusive
    requests exclusive nodes, allow_unsafe bypasses the sandbox, and name
    labels the job. Submission arguments supply the scheduler directives.
    """
    if any(type(count) is not int or count < 1 for count in (nodes, ranks_per_node)):
        raise ValueError("Slurm nodes and ranks_per_node must be positive integers")
    if type(gpus_per_rank) is not int or gpus_per_rank < 0:
        raise ValueError("Slurm gpus_per_rank must be a nonnegative integer")
    try:
        seconds = int(time)
    except (ValueError, TypeError) as exc:
        raise ValueError("Slurm walltime must be a positive integer in seconds") from exc
    if seconds <= 0:
        raise ValueError("Slurm walltime must be a positive integer in seconds")

    rundir = Path(getAbsoluteLocalPath(job_run_dir))
    stdout, stderr = rundir / "run.log", rundir / "err.log"
    if not allow_unsafe and not all(checkSafePath(machine, path, allow_tmp=machine == "local", api_impl="slurm")
                                    for path in (rundir, stdout, stderr)):
        raise ValueError(f"Slurm working directory or job log is outside the sandbox on {machine!r}")
    if not rundir.is_dir():
        raise ValueError(f"Slurm working directory does not exist: {rundir}")

    # Slurm interprets '%' in log filenames. Escape it to keep each checked path literal.
    command = ["sbatch", "--parsable", f"--chdir={rundir}",
               "--output=" + str(stdout).replace("%", "%%"), "--error=" + str(stderr).replace("%", "%%"),
               f"--nodes={nodes}", f"--ntasks={nodes * ranks_per_node}", f"--ntasks-per-node={ranks_per_node}",
               f"--time={(seconds + 59) // 60}"]
    if queue:
        command.append(f"--partition={queue}")
    if account:
        command.append(f"--account={account}")
    if name:
        command.append(f"--job-name={name}")
    if exclusive:
        command.append("--exclusive")
    if gpus_per_rank:
        command.append(f"--gpus-per-task={gpus_per_rank}")

    # Slurm stops scanning #SBATCH directives at the first shell command.
    wfapiLog(f"Submitting Slurm job on {machine}:{rundir}")
    output = _run(command, script=f"#!/bin/bash\n:\n{script_body}\n")
    jobid = output.strip().split(";", 1)[0]
    if not jobid.isascii() or not jobid.isdecimal():
        raise RuntimeError(f"Unexpected Slurm submission response: {output!r}")
    return jobid


def _jobState(slurm_state: str, exit_code: str = "", end: str = "") -> JobState:
    """Translate a Slurm state and optional ExitCode and End strings into a JobState.

    ExitCode contains status and signal, and End is a scheduler-local timestamp.
    Return optional terminal details as the process return code and Unix seconds.
    """
    state = slurm_state.partition(" ")[0].rstrip("+").upper()
    states = {
        "PENDING": "queued", "REQUEUED": "queued", "REQUEUE_FED": "queued",
        "REQUEUE_HOLD": "held", "SPECIAL_EXIT": "held", "STOPPED": "active",
        "SUSPENDED": "active", "RUNNING": "active", "CONFIGURING": "active",
        "COMPLETING": "active", "SIGNALING": "active", "STAGE_OUT": "active",
        "RESIZING": "active", "POWER_UP_NODE": "queued", "RESV_DEL_HOLD": "held",
        "COMPLETED": "completed", "CANCELLED": "canceled", "BOOT_FAIL": "failed",
        "DEADLINE": "failed", "FAILED": "failed", "NODE_FAIL": "failed",
        "OUT_OF_MEMORY": "failed", "PREEMPTED": "failed", "TIMEOUT": "failed",
        "REVOKED": "failed",
    }
    if state not in states:
        raise RuntimeError(f"Unrecognized Slurm job state: {slurm_state!r}")
    observation: JobState = {"state": states[state]}
    if observation["state"] in TERMINAL_JOB_STATES:
        if exit_code and exit_code != "Unknown":
            code, signal = map(int, exit_code.split(":"))
            observation["exit_code"] = -signal if signal else code
        if end and end not in {"Unknown", "None", "N/A"}:
            observation["exit_timestamp"] = datetime.fromisoformat(end).timestamp()
    return observation


def getJobState(machine: str, jobid: str) -> JobState:
    """Return the state of jobid on machine, with terminal details when accounting has them."""
    # The controller is authoritative for live jobs; it may purge finished jobs.
    try:
        output = _run(["squeue", "--noheader", "--states=all", f"--jobs={jobid}", "--format=%i|%T|%r"])
    except RuntimeError as exc:
        if "Invalid job id specified" not in str(exc):
            raise
        output = ""
    for line in output.splitlines():
        identifier, state, reason = line.split("|", 2)
        if identifier == jobid:
            if state == "PENDING" and reason in {"JobHeldUser", "JobHeldAdmin", "Dependency", "DependencyNeverSatisfied"}:
                return {"state": "held"}
            observation = _jobState(state)
            if observation["state"] not in TERMINAL_JOB_STATES:
                return observation

    # Wait for the accounting record to capture the exit fields before recording completion.
    output = _run(["sacct", "-nPX", f"--jobs={jobid}", "--format=JobIDRaw,State,ExitCode,End"])
    for line in output.splitlines():
        identifier, state, exit_code, end = line.split("|")
        if identifier == jobid:
            observation = _jobState(state, exit_code, end)
            if observation["state"] in TERMINAL_JOB_STATES:
                return observation
    raise RuntimeError(f"Slurm job {machine}:{jobid} has no terminal accounting record yet")


def findJobByName(machine: str, name: str) -> str | None:
    """Return the unique ID for an exact submission name, or None after both queries succeed.

    machine identifies the configured target. Check jobs belonging to this OS user
    in the controller and in accounting, including jobs already purged from the queue.
    """
    user = localUsername()
    queue = _run(["squeue", "--noheader", "--states=all", f"--user={user}", f"--name={name}", "--format=%i|%j"])
    history = _run(["sacct", "-nPX", "--starttime=1970-01-02", f"--user={user}",
                    f"--name={name}", "--format=JobIDRaw,JobName%128"])
    identifiers = {identifier for line in (queue + "\n" + history).splitlines() if line
                   for identifier, job_name in [line.split("|", 1)] if job_name.strip() == name}
    if len(identifiers) > 1:
        raise RuntimeError(f"Multiple Slurm jobs on {machine!r} have the submission name {name!r}: {sorted(identifiers)}")
    return next(iter(identifiers), None)


def cancelJob(machine: str, jobid: str) -> None:
    """Request cancellation of jobid on machine, returning None when accepted."""
    wfapiLog(f"Canceling Slurm job {machine}:{jobid}")
    _run(["scancel", "--", jobid])


def queryMachineStatus(machine: str, rtype="compute") -> bool:
    """Report whether machine's local Slurm controller answers; rtype is the resource category."""
    if rtype != "compute":
        raise ValueError("Local Slurm supports compute resource status only")
    output = _run(["scontrol", "ping"])
    return any(line.rstrip().endswith(" is UP") for line in output.splitlines())


def getMachineQueues(machine: str) -> list[tuple[str, str]]:
    """Return partition name and availability pairs for machine's Slurm controller."""
    output = _run(["sinfo", "--noheader", "--format=%R|%a"])
    return sorted({(name, availability) for line in output.splitlines() if line
                   for name, availability in [line.split("|", 1)]})


def getUserAccountProjects(machine: str) -> list[str]:
    """Return the current OS user's distinct Slurm account names on machine's cluster."""
    output = _run(["scontrol", "show", "config"])
    cluster = next((value.strip() for line in output.splitlines()
                    for key, sep, value in [line.partition("=")] if sep and key.strip() == "ClusterName"), None)
    if not cluster:
        raise RuntimeError(f"Could not determine the Slurm cluster name for {machine!r}")
    output = _run(["sacctmgr", "-nP", "show", "assoc", "where", f"cluster={cluster}",
                   f"user={localUsername()}", "format=Account"])
    return sorted({line.strip() for line in output.splitlines() if line.strip()})
