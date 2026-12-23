"""Submit and monitor jobs through the manager host's Slurm client."""

import os
from pathlib import Path
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from types import ModuleType
from uuid import uuid4

from ...globals import checkSafePath
from ...job_state import JobState, TERMINAL_JOB_STATES
from ...local_api import getAbsoluteLocalPath, localUsername, resolveFilesystemPath
from ...logging import wfapiLog
from ...utils import buildJobScript
from ...site_configuration import SiteConfiguration
from ..registry import BackendSetup
from .configuration import LocalSlurmSiteConfiguration, SlurmQueueMap


_sites: dict[str, LocalSlurmSiteConfiguration] = {}
"""Validated local Slurm site payloads indexed by lowercase workflow machine."""


def initializeSlurm(sites: dict[str, LocalSlurmSiteConfiguration]) -> None:
    """Replace the local Slurm settings with copies of sites indexed by machine.

    Return None without calling the scheduler.
    """
    global _sites
    _sites = {machine.lower(): config.model_copy(deep=True) for machine, config in sites.items()}


def initializeBackend(sites: dict[str, SiteConfiguration], setup: BackendSetup) -> list[str]:
    """Replace Slurm settings using sites keyed by site name and return machine names.

    setup supplies shared initialization options. Both modes validate and index
    the same Slurm targets without contacting the scheduler.
    """
    machines = {}
    for site in sites.values():
        payload = site.configuration
        machine = payload.machine.lower()
        if machine in machines:
            raise ValueError(f"Multiple local Slurm site definitions for machine {machine!r}")
        machines[machine] = payload
    initializeSlurm(machines)
    return getKnownMachines()


def getKnownMachines() -> list[str]:
    """Return lowercase machine names with a configured local Slurm route."""
    return list(_sites)


def getMachineBackends(machine: str) -> dict[str, ModuleType]:
    """Return the Slurm operation module for a configured lowercase machine, if any."""
    return {"slurm": sys.modules[__name__]} if machine in _sites else {}


def _run(command: list[str], *, script: str | None = None, utc: bool = False) -> str:
    """Run a Slurm argument vector, optionally with Bash script stdin, and return stdout.

    utc uses UTC for the subprocess's input and output timestamps. Report command
    failures with their stderr. Each call has a finite timeout in seconds.
    """
    env = {**os.environ, "LC_ALL": "C", "SLURM_TIME_FORMAT": "standard"}
    if utc:
        env["TZ"] = "UTC"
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
    the configured Slurm partition or QoS and the account (empty strings use
    scheduler defaults).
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
    select a partition or QoS and an account, or use defaults when empty. job_run_dir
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
    site = _sites[machine.lower()]
    if queue:
        command.append(f"--{site.queue_map}={queue}")
    if site.constraint is not None:
        command.append(f"--constraint={site.constraint}")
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
    return _submit(command, script=f"#!/bin/bash\n:\n{script_body}\n")


def _submit(command: list[str], *, script: str | None = None) -> str:
    """Run an sbatch argument vector with optional Bash stdin and return its job ID."""
    output = _run(command, script=script)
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


def _findQueuedJobs(name: str, user: str) -> set[str]:
    """Return live Slurm job IDs whose name and submitting username match name and user."""
    queue = _run(["squeue", "--noheader", "--states=all", f"--user={user}", f"--name={name}", "--format=%i|%j"])
    return {identifier for line in queue.splitlines()
            for identifier, job_name in [line.split("|", 1)] if job_name.strip() == name}


def findJobByName(machine: str, name: str, *, submitted_at: int | None = None) -> str | None:
    """Return the unique ID for an exact submission name, or None after both queries succeed.

    machine identifies the configured target. Check jobs belonging to this OS user
    in the controller and in accounting, including jobs already purged from the queue.
    submitted_at is the recorded submission-attempt time in Unix seconds. Allow
    five minutes for clock differences. None limits accounting to the past day.
    """
    user = localUsername()
    identifiers = _findQueuedJobs(name, user)
    # Slurm parses this date in the client's timezone. Format and interpret it in UTC.
    start = (datetime.fromtimestamp(submitted_at, timezone.utc) - timedelta(minutes=5)
             if submitted_at is not None else datetime.now(timezone.utc) - timedelta(days=1))
    history = _run(["sacct", "-nPX", f"--starttime={start:%Y-%m-%dT%H:%M:%S}",
                    f"--user={user}", f"--name={name}", "--format=JobIDRaw,JobName%128"], utc=True)
    identifiers.update(identifier for line in history.splitlines() if line
                       for identifier, job_name in [line.split("|", 1)] if job_name.strip() == name)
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
    """Return the configured queue names and their Slurm type for machine (str)."""
    site = _sites[machine.lower()]
    description = "Slurm QoS" if site.queue_map == "qos" else "Slurm partition"
    return [(name, description) for name in site.queues]


def discoverQueueNames(machine: str, queue_map: SlurmQueueMap, account: str = "") -> list[str]:
    """Return distinct candidate queue names for the local Slurm target machine.

    queue_map selects partitions or the current user's QoS associations. An
    optional account filters the QoS associations. No jobs are submitted.
    """
    if queue_map == "partition":
        output = _run(["sinfo", "--noheader", "--format=%R"])
        return sorted({line.strip() for line in output.splitlines() if line.strip()})

    output = _queryAssociations(machine, "QOS", account=account)
    return sorted({name.strip() for line in output.splitlines()
                   for name in line.split(",") if name.strip()})


def probeQueue(machine: str, queue_map: SlurmQueueMap, queue: str, account: str = "", *,
               constraint: str | None = None) -> str:
    """Verify submission, lookup, and cancellation of a held job and return its job ID.

    machine is the workflow target. queue_map selects the Slurm option for queue,
    its name. account selects a Slurm account or leaves the scheduler default.
    constraint selects node features or leaves the scheduler default when None.
    Run as the current user and wait up to 15 seconds for cancellation to
    appear in accounting between status calls. Try to cancel even if lookup fails.
    """
    # Hold the probe at submission so it can be inspected without running on a node.
    name = f"amscjm_probe_{uuid4().hex}"
    command = ["sbatch", "--parsable", "--hold", "--nodes=1", "--ntasks=1", "--time=1",
               "--output=/dev/null", "--error=/dev/null", "--wrap=/bin/true",
               f"--job-name={name}", f"--{queue_map}={queue}"]
    if account:
        command.append(f"--account={account}")
    if constraint is not None:
        command.append(f"--constraint={constraint}")
    try:
        jobid = _submit(command)
    except RuntimeError as exc:
        # An accepted probe is held and should still be visible to the controller.
        # Checking accounting history adds no evidence for a freshly held job.
        try:
            identifiers = _findQueuedJobs(name, localUsername())
        except RuntimeError as lookup_error:
            raise RuntimeError(f"{exc}. Check for a held job named {name}: {lookup_error}") from exc
        if not identifiers:
            raise
        if len(identifiers) != 1:
            raise RuntimeError(f"{exc}. Multiple held jobs match {name}: {sorted(identifiers)}") from exc
        jobid = identifiers.pop()

    wfapiLog(f"Slurm accepted {queue_map} {queue!r} as held job {jobid}")
    try:
        queue_format = "%q" if queue_map == "qos" else "%P"
        output = _run(["squeue", "--noheader", f"--jobs={jobid}", f"--format={queue_format}"])
        assignments = {value.strip() for value in output.splitlines()} - {"", "N/A", "(null)"}
        if not assignments or (queue_map == "partition" and queue not in assignments):
            raise RuntimeError(f"Slurm job {jobid} did not use {queue_map} {queue!r}: {output.strip()!r}")
        if queue_map == "qos" and queue not in assignments:
            wfapiLog(f"Slurm assigned QoS {', '.join(sorted(assignments))} to job {jobid} requested with {queue!r}")
    finally:
        try:
            cancelJob(machine, jobid)
            deadline = time.monotonic() + 15
            last_status = "job is still visible"
            while True:
                try:
                    state = getJobState(machine, jobid)["state"]
                    if state == "canceled":
                        break
                    last_status = f"last state was {state}"
                except (RuntimeError, ValueError) as exc:
                    last_status = str(exc)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError(last_status)
                time.sleep(min(0.5, remaining))
        except RuntimeError as exc:
            raise RuntimeError(f"Could not confirm cancellation of Slurm job {jobid}: {exc}. "
                               f"Check the job and run scancel {jobid} if it is still live.") from exc
    return jobid


def _queryAssociations(machine: str, column: str, *, account: str = "") -> str:
    """Return Slurm's parsable association column for the current user on machine.

    column is a sacctmgr format field. account filters to one account if supplied.
    """
    output = _run(["scontrol", "show", "config"])
    cluster = next((value.strip() for line in output.splitlines()
                    for key, sep, value in [line.partition("=")] if sep and key.strip() == "ClusterName"), None)
    if not cluster:
        raise RuntimeError(f"Could not determine the Slurm cluster name for {machine!r}")
    command = ["sacctmgr", "-nP", "show", "assoc", "where", f"cluster={cluster}",
               f"user={localUsername()}", f"format={column}"]
    if account:
        command.append(f"account={account}")
    return _run(command)


def getUserAccountProjects(machine: str) -> list[str]:
    """Return distinct accounts for the current OS user on machine's Slurm cluster."""
    output = _queryAssociations(machine, "Account")
    return sorted({line.strip() for line in output.splitlines() if line.strip()})
