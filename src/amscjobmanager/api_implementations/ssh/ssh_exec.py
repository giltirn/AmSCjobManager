"""Run and recover direct jobs on an SSH host."""

from hashlib import sha256
from importlib.resources import files
import re
from uuid import uuid4

from ...job_state import JobState, JobStateUnavailable, TERMINAL_JOB_STATES
from ...logging import wfapiLog
from ...utils import buildJobScript
from . import (
    _checkResolveRemoteWritePath,
    downloadFile as downloadFile,
    downloadFileContents as downloadFileContents,
    getUsername as getUsername,
    pathStat as pathStat,
    pathType as pathType,
    remoteChmod as remoteChmod,
    remoteLs as remoteLs,
    remoteMkdir as remoteMkdir,
    remoteRun as remoteRun,
    resolveFilesystemPath as resolveFilesystemPath,
    uploadBytes as uploadBytes,
)
from .transport import getMachineConfiguration, runCommand


_JOB_CONTROL = files(__package__).joinpath("job_control.bash").read_text(encoding="utf-8")


def _jobControl(machine: str, operation: str, jobid: str, *args: str,
                stdin: bytes | None = None) -> str | None:
    """Run a job-record operation over SSH and return stdout, or None if absent.

    machine selects the host and configured state path. operation is submit,
    lookup, status, or cancel. jobid is a lowercase hexadecimal record key.
    args supplies the remote output paths and byte count for submit, and
    stdin contains the Bash payload bytes. Transport and command errors raise.
    """
    if re.fullmatch(r"[0-9a-f]{64}", jobid) is None:
        raise ValueError("Invalid SSH job ID")
    target = getMachineConfiguration(machine)
    if target is None or target.job_state_directory is None:
        raise ValueError(f"Set job_state_directory for SSH machine {machine!r} to run compute jobs")

    status, stdout, stderr = runCommand(
        machine, ["/bin/bash", "-c", _JOB_CONTROL, "amsc-ssh-job", operation,
                  target.job_state_directory, jobid, target.supervisor_strategy, *args], stdin=stdin,
    )
    if status == 3 and operation != "submit":
        return None
    if status == 4 and operation == "status":
        raise JobStateUnavailable(f"SSH job {jobid} on {machine}: {stderr.decode(errors='replace').strip()}")
    if status:
        raise RuntimeError(f"SSH job {operation} failed on {machine} ({status}): {stderr.decode(errors='replace').strip()}")
    return stdout.decode().strip()


def executeJob(machine: str, executable: str, arguments: list[str], nodes: int,
               ranks_per_node: int, gpus_per_rank: int, time: str, queue: str,
               account: str, job_run_dir: str, exclusive=True, allow_unsafe=False,
               name: str | None = None, *, pre_launch: str | None = None,
               post_launch: str | None = None) -> str:
    """Launch an executable directly on an SSH host and return its job ID.

    machine selects the host. executable and arguments are the command and
    its literal argument list. nodes and ranks_per_node must each be one.
    gpus_per_rank, time (seconds as a string), queue, account and exclusive
    are accepted for API compatibility. job_run_dir is the remote working
    directory for the job and its log. allow_unsafe bypasses output sandbox
    checks. name provides a stable submission key, or None for a new job.
    pre_launch and post_launch are optional Bash snippets before and after
    the command. A failed stage prevents later stages from running.
    """
    if "~" in executable:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    script = buildJobScript([executable, *arguments], pre_launch, post_launch)
    return executeBatchJobCompat(machine, script, nodes, ranks_per_node, gpus_per_rank, time,
                                 queue, account, job_run_dir, exclusive, allow_unsafe, name)


def executeBatchJobCompat(machine: str, script_body: str, nodes: int, ranks_per_node: int,
                          gpus_per_rank: int, time: str, queue: str, account: str,
                          job_run_dir: str, exclusive=True, allow_unsafe=False,
                          name: str | None = None) -> str:
    """Submit a detached Bash job on an SSH host and return its job ID.

    machine selects the host and script_body is the Bash source. nodes and
    ranks_per_node must each equal one. gpus_per_rank, time (seconds as a
    string), queue, account and exclusive are accepted for API compatibility.
    job_run_dir is the existing remote working directory and receives
    run.<jobid>.log. allow_unsafe bypasses output sandbox checks. Reuse name
    to recover the same job, or pass None to generate a unique submission key.
    """
    if type(nodes) is not int or nodes != 1:
        raise ValueError("Direct SSH execution requires nodes=1")
    if type(ranks_per_node) is not int or ranks_per_node != 1:
        raise ValueError("Direct SSH execution requires exactly one rank")

    return _submitJobScript(machine, script_body, job_run_dir, allow_unsafe=allow_unsafe, name=name)


def _submitJobScript(machine: str, script_body: str, job_run_dir: str, *, allow_unsafe: bool,
                     name: str | None) -> str:
    """Start a Bash job on machine (str) and return its durable SSH job ID.

    script_body is the complete Bash source. job_run_dir receives the job log
    and must be sandboxed unless allow_unsafe is True. name is the stable
    submission key, or None to allocate a new job.
    """
    jobid = sha256((uuid4().hex if name is None else name).encode()).hexdigest()
    rundir = _checkResolveRemoteWritePath(machine, job_run_dir, allow_unsafe)
    logfile = _checkResolveRemoteWritePath(machine, f"{rundir}/run.{jobid}.log", allow_unsafe)
    script = script_body.encode()
    wfapiLog(f"Submitting SSH job {machine}:{jobid}")
    _jobControl(machine, "submit", jobid, rundir, logfile, str(len(script)), stdin=script)
    return jobid


def queryMachineStatus(machine: str, rtype="compute") -> bool:
    """Check remote command access for machine (str) and resource type rtype (str).

    Return True when the SSH host can execute the direct-job tools. Connection
    and authentication errors propagate so the manager can retry.
    """
    remoteRun(machine, 'for tool in nohup setsid flock ps awk; do command -v "$tool" >/dev/null || exit 1; done')
    return True


def findJobByName(machine: str, name: str, *, submitted_at: int | None = None) -> str | None:
    """Return the accepted job ID for name on machine, or None if absent.

    name is the exact submission key (str). The optional Unix-seconds hint
    submitted_at is unused because the record is keyed by the full name.
    """
    jobid = sha256(name.encode()).hexdigest()
    return jobid if _jobControl(machine, "lookup", jobid) is not None else None


def getJobState(machine: str, jobid: str) -> JobState:
    """Return the status of jobid (str) on machine (str).

    Terminal records can include an exit code and Unix-seconds timestamp.
    Raise for an unknown job or when its state cannot be read reliably.
    """
    record = _jobControl(machine, "status", jobid)
    if record is None:
        raise ValueError(f"No SSH job {jobid!r} on {machine}")
    fields = record.split()
    if fields == ["active"]:
        return {"state": "active"}
    if len(fields) != 3 or fields[0] not in TERMINAL_JOB_STATES:
        raise RuntimeError(f"Invalid SSH job state for {machine}:{jobid}")
    result: JobState = {"state": fields[0], "exit_timestamp": float(fields[2])}
    if fields[1] != "-":
        result["exit_code"] = int(fields[1])
    return result


def cancelJob(machine: str, jobid: str) -> None:
    """Stop the recorded jobid (str) on machine (str) and return None.

    Wait for processes in the job session to stop. Terminal records are
    unchanged. Unknown jobs and unverified running sessions produce an error.
    """
    wfapiLog(f"Canceling SSH job {machine}:{jobid}")
    if _jobControl(machine, "cancel", jobid) is None:
        raise ValueError(f"No SSH job {jobid!r} on {machine}")
