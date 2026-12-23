"""Slurm operations shared by the local and SSH command transports."""

from abc import ABC, abstractmethod
from datetime import datetime, timedelta, timezone
import shlex
import time
from typing import Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field

from ..job_state import JobState, TERMINAL_JOB_STATES
from ..logging import wfapiLog
from ..utils import buildJobScript


SlurmQueueMap = Literal["qos", "partition"]
"""Select which Slurm option receives a workflow's queue name."""


class SlurmSettings(BaseModel):
    """Hold the scheduler settings shared by both Slurm routes."""

    model_config = ConfigDict(extra="forbid")
    queue_map: SlurmQueueMap
    queues: list[str] = Field(description="Queue names that passed discovery or were supplied by the user.")
    constraint: str | None = Field(default=None, min_length=1,
                                   description="Slurm node feature expression passed as --constraint.")


class SlurmOperations(ABC):
    """Run scheduler operations through a backend's command and filesystem interfaces."""

    @abstractmethod
    def _run(self, machine: str, command: list[str], *, script: str | None = None,
             utc: bool = False, submission_path: str | None = None) -> str:
        """Run command on machine with optional script stdin and return stdout.

        utc requests UTC timestamps. submission_path is the checked path for
        retaining the complete script. Command and transport errors propagate.
        """

    @abstractmethod
    def getUsername(self, machine: str) -> str:
        """Return the OS username under which commands execute on machine."""

    @abstractmethod
    def _getSettings(self, machine: str) -> SlurmSettings:
        """Return queue and constraint settings for the named machine."""

    @abstractmethod
    def _preparePaths(self, machine: str, job_run_dir: str, allow_unsafe: bool) -> tuple[str, str, str, str]:
        """Return checked working, stdout, stderr and script paths on machine.

        job_run_dir is the requested working directory. allow_unsafe bypasses
        sandbox membership checks. The working directory must already exist.
        """

    def executeJob(self, machine: str, executable: str, arguments: list[str], nodes: int,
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
        return self.executeBatchJobCompat(machine, script, nodes, ranks_per_node, gpus_per_rank, time,
                                           queue, account, job_run_dir, exclusive, allow_unsafe, name)

    def executeBatchJobCompat(self, machine: str, script_body: str, nodes: int, ranks_per_node: int,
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

        rundir, stdout, stderr, submission_path = self._preparePaths(machine, job_run_dir, allow_unsafe)

        # Slurm interprets '%' in log filenames. Escape it to keep each checked path literal.
        command = ["sbatch", "--parsable", f"--chdir={rundir}",
                   "--output=" + str(stdout).replace("%", "%%"), "--error=" + str(stderr).replace("%", "%%"),
                   f"--nodes={nodes}", f"--ntasks={nodes * ranks_per_node}", f"--ntasks-per-node={ranks_per_node}",
                   f"--time={(seconds + 59) // 60}"]
        site = self._getSettings(machine)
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
        invocation = "\n# ".join(shlex.join(command).splitlines())
        script = f"#!/bin/bash\n:\n# Submission command (script supplied on stdin):\n# {invocation}\n{script_body}\n"
        return self._submit(machine, command, script=script, submission_path=submission_path)

    def _submit(self, machine: str, command: list[str], *, script: str | None = None, submission_path: str | None = None) -> str:
        """Return the job ID from sbatch on machine using command and optional script.

        command is the argument vector. Save the Bash script at submission_path
        when provided, or submit an inline held probe without a recorded script.
        """
        output = self._run(machine, command, script=script, submission_path=submission_path)
        jobid = output.strip().split(";", 1)[0]
        if not jobid.isascii() or not jobid.isdecimal():
            raise RuntimeError(f"Unexpected Slurm submission response: {output!r}")
        return jobid

    def _jobState(self, slurm_state: str, exit_code: str = "", end: str = "") -> JobState:
        """Translate a Slurm state and optional ExitCode and End strings into a JobState.

        ExitCode contains status and signal, and End is a UTC timestamp.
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
                timestamp = datetime.fromisoformat(end)
                observation["exit_timestamp"] = timestamp.replace(tzinfo=timestamp.tzinfo or timezone.utc).timestamp()
        return observation

    def getJobState(self, machine: str, jobid: str) -> JobState:
        """Return the state of jobid on machine, with terminal details when accounting has them."""
        # The controller is authoritative for live jobs; it may purge finished jobs.
        try:
            output = self._run(machine, ["squeue", "--noheader", "--states=all", f"--jobs={jobid}", "--format=%i|%T|%r"])
        except RuntimeError as exc:
            if "Invalid job id specified" not in str(exc):
                raise
            output = ""
        for line in output.splitlines():
            identifier, state, reason = line.split("|", 2)
            if identifier == jobid:
                if state == "PENDING" and reason in {"JobHeldUser", "JobHeldAdmin", "Dependency", "DependencyNeverSatisfied"}:
                    return {"state": "held"}
                observation = self._jobState(state)
                if observation["state"] not in TERMINAL_JOB_STATES:
                    return observation

        # Wait for the accounting record to capture the exit fields before recording completion.
        output = self._run(machine, ["sacct", "-nPX", f"--jobs={jobid}", "--format=JobIDRaw,State,ExitCode,End"], utc=True)
        for line in output.splitlines():
            identifier, state, exit_code, end = line.split("|")
            if identifier == jobid:
                observation = self._jobState(state, exit_code, end)
                if observation["state"] in TERMINAL_JOB_STATES:
                    return observation
        raise RuntimeError(f"Slurm job {machine}:{jobid} has no terminal accounting record yet")

    def _findQueuedJobs(self, machine: str, name: str, user: str) -> set[str]:
        """Return live Slurm job IDs whose name and submitting username match name and user."""
        queue = self._run(machine, ["squeue", "--noheader", "--states=all", f"--user={user}", f"--name={name}", "--format=%i|%j"])
        return {identifier for line in queue.splitlines()
                for identifier, job_name in [line.split("|", 1)] if job_name.strip() == name}

    def findJobByName(self, machine: str, name: str, *, submitted_at: int | None = None) -> str | None:
        """Return the unique ID for an exact submission name, or None after both queries succeed.

        machine identifies the configured target. Check jobs belonging to this OS user
        in the controller and in accounting, including jobs already purged from the queue.
        submitted_at is the recorded submission-attempt time in Unix seconds. Allow
        five minutes for clock differences. None limits accounting to the past day.
        """
        user = self.getUsername(machine)
        identifiers = self._findQueuedJobs(machine, name, user)
        # Slurm parses this date in the client's timezone. Format and interpret it in UTC.
        start = (datetime.fromtimestamp(submitted_at, timezone.utc) - timedelta(minutes=5)
                 if submitted_at is not None else datetime.now(timezone.utc) - timedelta(days=1))
        history = self._run(machine, ["sacct", "-nPX", f"--starttime={start:%Y-%m-%dT%H:%M:%S}",
                        f"--user={user}", f"--name={name}", "--format=JobIDRaw,JobName%128"], utc=True)
        identifiers.update(identifier for line in history.splitlines() if line
                           for identifier, job_name in [line.split("|", 1)] if job_name.strip() == name)
        if len(identifiers) > 1:
            raise RuntimeError(f"Multiple Slurm jobs on {machine!r} have the submission name {name!r}: {sorted(identifiers)}")
        return next(iter(identifiers), None)

    def cancelJob(self, machine: str, jobid: str) -> None:
        """Request cancellation of jobid on machine, returning None when accepted."""
        wfapiLog(f"Canceling Slurm job {machine}:{jobid}")
        self._run(machine, ["scancel", "--", jobid])

    def queryMachineStatus(self, machine: str, rtype="compute") -> bool:
        """Report whether machine's Slurm controller answers; rtype is the resource category."""
        if rtype != "compute":
            raise ValueError("Slurm supports compute resource status only")
        output = self._run(machine, ["scontrol", "ping"])
        return any(line.rstrip().endswith(" is UP") for line in output.splitlines())

    def getMachineQueues(self, machine: str) -> list[tuple[str, str]]:
        """Return the configured queue names and their Slurm type for machine (str)."""
        site = self._getSettings(machine)
        description = "Slurm QoS" if site.queue_map == "qos" else "Slurm partition"
        return [(name, description) for name in site.queues]

    def discoverQueueNames(self, machine: str, queue_map: SlurmQueueMap, account: str = "") -> list[str]:
        """Return distinct candidate queue names for the Slurm target machine.

        queue_map selects partitions or the current user's QoS associations. An
        optional account filters the QoS associations. No jobs are submitted.
        """
        if queue_map == "partition":
            output = self._run(machine, ["sinfo", "--noheader", "--format=%R"])
            return sorted({line.strip() for line in output.splitlines() if line.strip()})

        output = self._queryAssociations(machine, "QOS", account=account)
        return sorted({name.strip() for line in output.splitlines()
                       for name in line.split(",") if name.strip()})

    def probeQueue(self, machine: str, queue_map: SlurmQueueMap, queue: str, account: str = "", *,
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
            jobid = self._submit(machine, command)
        except RuntimeError as exc:
            # An accepted probe is held and should still be visible to the controller.
            # Checking accounting history adds no evidence for a freshly held job.
            try:
                identifiers = self._findQueuedJobs(machine, name, self.getUsername(machine))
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
            output = self._run(machine, ["squeue", "--noheader", f"--jobs={jobid}", f"--format={queue_format}"])
            assignments = {value.strip() for value in output.splitlines()} - {"", "N/A", "(null)"}
            if not assignments or (queue_map == "partition" and queue not in assignments):
                raise RuntimeError(f"Slurm job {jobid} did not use {queue_map} {queue!r}: {output.strip()!r}")
            if queue_map == "qos" and queue not in assignments:
                wfapiLog(f"Slurm assigned QoS {', '.join(sorted(assignments))} to job {jobid} requested with {queue!r}")
        finally:
            try:
                self.cancelJob(machine, jobid)
                deadline = time.monotonic() + 15
                last_status = "job is still visible"
                while True:
                    try:
                        state = self.getJobState(machine, jobid)["state"]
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

    def _queryAssociations(self, machine: str, column: str, *, account: str = "") -> str:
        """Return Slurm's parsable association column for the current user on machine.

        column is a sacctmgr format field. account filters to one account if supplied.
        """
        output = self._run(machine, ["scontrol", "show", "config"])
        cluster = next((value.strip() for line in output.splitlines()
                        for key, sep, value in [line.partition("=")] if sep and key.strip() == "ClusterName"), None)
        if not cluster:
            raise RuntimeError(f"Could not determine the Slurm cluster name for {machine!r}")
        command = ["sacctmgr", "-nP", "show", "assoc", "where", f"cluster={cluster}",
                   f"user={self.getUsername(machine)}", f"format={column}"]
        if account:
            command.append(f"account={account}")
        return self._run(machine, command)

    def probeQueues(self, machine: str, queue_map: SlurmQueueMap, *, account: str = "",
                    extra_queues: list[str], constraint: str | None = None) -> list[str]:
        """Return the Slurm queues that pass held-job probes on machine.

        queue_map selects partition or QoS discovery. account and constraint
        specify optional scheduler settings for the test jobs. extra_queues
        supplies additional candidate names. Log probe results and raise if
        the controller is down or no candidate succeeds.
        """
        if not self.queryMachineStatus(machine):
            raise RuntimeError("The Slurm controller is down")
        candidates = list(dict.fromkeys([*self.discoverQueueNames(machine, queue_map, account), *extra_queues]))
        wfapiLog(f"Slurm {queue_map} candidates: {', '.join(candidates) or 'none'}")
        passed = []
        for queue in candidates:
            try:
                jobid = self.probeQueue(machine, queue_map, queue, account, constraint=constraint)
            except RuntimeError as exc:
                wfapiLog(f"{queue}: failed probe ({exc})")
            else:
                passed.append(queue)
                wfapiLog(f"{queue}: accepted and canceled job {jobid}")
        if not passed:
            raise RuntimeError(f"No Slurm {queue_map} queues passed the setup test")
        wfapiLog(f"Verified Slurm queues: {', '.join(passed)}")
        return passed

    def getUserAccountProjects(self, machine: str) -> list[str]:
        """Return distinct accounts for the current OS user on machine's Slurm cluster."""
        output = self._queryAssociations(machine, "Account")
        return sorted({line.strip() for line in output.splitlines() if line.strip()})
