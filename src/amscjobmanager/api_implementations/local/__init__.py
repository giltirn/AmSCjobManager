"""Adapt the manager-host filesystem and process helpers to the general API."""

import base64
import io
from functools import wraps
from pathlib import Path
from typing import Callable

from ... import local_api
from ...globals import checkSafePath
from ...job_state import JobState
from ...logging import wfapiLog
from ...utils import parseStatOutput


def withLocalFallback(operation: Callable) -> Callable:
    """Wrap an IRI operation for legacy direct calls with machine='local'.

    operation takes a machine followed by operation-specific arguments. Return
    a callable preserving its signature and routing only 'local' to this module.
    """
    local_operation = globals()[operation.__name__]

    @wraps(operation)
    def invoke(machine=None, *args, **kwargs):
        """Pass the machine and the original operation arguments to the selected callable."""
        backend_operation = local_operation if isinstance(machine, str) and machine.lower() == 'local' else operation
        return backend_operation(machine, *args, **kwargs)

    return invoke


def remoteLs(machine: str, path: str) -> list[str]:
    """Return sorted absolute child paths for path (str) on the manager host."""
    wfapiLog(f"Listing contents of directory {machine}:{path}")
    return local_api.localLs(path)


def remoteChmod(machine: str, path: str, mode: str, allow_unsafe=False) -> None:
    """Apply chmod mode (str) to path (str) under the machine's sandbox unless bypassed."""
    wfapiLog(f"Changing permissions of file {machine}:{path} to {mode}")
    local_api.localChmod(path, mode, allow_unsafe=allow_unsafe, machine=machine)


def remoteMkdir(machine: str, path: str, create_parents=True, allow_unsafe=False) -> int | None:
    """Create path (str) under the machine's sandbox, optionally creating parents.

    allow_unsafe bypasses the sandbox. Return 1 for an existing directory, or None.
    """
    return local_api.localMkdir(path, create_parents, allow_unsafe, machine=machine)


def uploadBytes(machine: str, remote_path: str, content: io.BytesIO, allow_unsafe=False) -> None:
    """Write content to remote_path (str) under the machine's sandbox unless bypassed."""
    local_api.writeBytes(remote_path, content, allow_unsafe, machine=machine)


def pathType(machine: str, remote_path: str) -> str:
    """Return the file command's description of remote_path (str) on the manager host."""
    return local_api.localPathType(remote_path)


def pathStat(machine: str, remote_path: str, dereference=True, *, raw=False) -> dict | str:
    """Return normalized stat metadata for remote_path (str) on the manager host.

    dereference selects target or symlink metadata. raw returns the original
    stat string instead of the dictionary.
    """
    output = local_api.localPathStat(remote_path, dereference=dereference)
    return output if raw else parseStatOutput(output)


def downloadFileContents(machine: str, remote_path: str) -> str:
    """Return UTF-8 text or ASCII Base64 for remote_path (str) on the manager host."""
    local_path = local_api.getAbsoluteLocalPath(remote_path)
    contents = local_api.readFileBinary(local_path)
    description = local_api.localPathType(local_path).lower()
    if 'text' in description or 'empty' in description:
        try:
            return contents.decode('utf-8')
        except UnicodeDecodeError:
            pass
    return base64.b64encode(contents).decode('ascii')


def downloadFile(machine: str, local_path_out: str, remote_path_in: str, *, allow_unsafe=False) -> str:
    """Copy remote_path_in (str) on the manager host and return the final local filename.

    local_path_out is a filename or an existing directory. allow_unsafe bypasses
    the local destination sandbox. Downloads always write on behalf of 'local'.
    """
    from ...api_general import isDirectory

    if '~' in remote_path_in:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    output = Path(local_api.getAbsoluteLocalPath(local_path_out))
    if isDirectory('local', str(output), check_exists=True):
        output /= Path(remote_path_in).name
    destination = str(output.resolve())
    if not allow_unsafe and not checkSafePath('local', destination):
        raise ValueError('Local download destination is outside the sandbox directories and /tmp')
    wfapiLog(f'Copying local file {remote_path_in} to {destination}')
    local_api.localCopyFile(destination, remote_path_in, allow_unsafe=allow_unsafe)
    return destination


def executeJob(machine: str, executable: str, arguments: list[str], nodes: int, ranks_per_node: int,
               gpus_per_rank: int, time: str, queue: str, account: str, job_run_dir: str,
               exclusive=True, allow_unsafe=False, name: str | None = None, *,
               pre_launch: str | None = None, post_launch: str | None = None) -> str:
    """Launch executable with arguments and optional shell phases on one local node.

    Return the local job ID. ranks_per_node is the positive MPI rank count.
    job_run_dir is checked unless allow_unsafe is True. name labels the job.
    GPU count, walltime in seconds, queue, account, and exclusive are accepted
    for API compatibility. machine identifies the local backend target.
    """
    if '~' in job_run_dir or '~' in executable:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    if type(nodes) is not int or nodes != 1:
        raise ValueError('Local execution requires nodes=1')
    if type(ranks_per_node) is not int or ranks_per_node < 1:
        raise ValueError('Local ranks_per_node must be a positive integer')
    return local_api.executeJob(
        executable, arguments, job_run_dir, allow_unsafe=allow_unsafe, name=name,
        ranks=ranks_per_node, pre_launch=pre_launch, post_launch=post_launch, machine=machine,
    )


def executeBatchJobCompat(machine: str, script_body: str, nodes: int, ranks_per_node: int,
                          gpus_per_rank: int, time: str, queue: str, account: str, job_run_dir: str,
                          exclusive=True, allow_unsafe=False, name: str | None = None) -> str:
    """Run script_body (str) in job_run_dir (str) and return the local job ID.

    name labels the job and allow_unsafe bypasses the run-directory sandbox.
    machine identifies the local target. Node/rank/GPU counts, walltime in
    seconds, queue, account, and exclusive are accepted for API compatibility.
    """
    return local_api.executeJobScript(script_body, job_run_dir, allow_unsafe, name=name, machine=machine)


def getJobState(machine: str, jobid: str) -> JobState:
    """Return recorded local JobState for jobid (str) on the selected machine."""
    return local_api.getJobState(jobid)


def findJobByName(machine: str, name: str) -> str | None:
    """Look up name (str) in the local job store and return its ID or None."""
    return local_api.findJobByName(name)


def cancelJob(machine: str, jobid: str) -> None:
    """Cancel local jobid (str) on the selected machine."""
    wfapiLog(f'Canceling job {machine}:{jobid}')
    local_api.cancelJob(jobid)


def queryMachineStatus(machine: str, rtype='compute') -> bool:
    """Return True for the manager host; rtype is accepted for API compatibility."""
    return True


def getUsername(machine: str, *, implementation: str | None = None) -> str:
    """Return the manager host username for machine; implementation must be None."""
    if implementation is not None:
        raise ValueError("Cannot specify an IRI implementation for machine='local'")
    return local_api.localUsername()


def getUserAccountProjects(machine: str, *, implementation: str | None = None) -> list[str]:
    """Return the local machine's empty project list; implementation must be None."""
    if implementation is not None:
        raise ValueError("Cannot specify an IRI implementation for machine='local'")
    return []


def getMachineQueues(machine: str) -> list[tuple[str, str]]:
    """Return the local machine's empty list of queue name and description pairs."""
    return []


def getProjectAllocation(machine: str, project_name: str | None = None, *, implementation: str | None = None) -> list[dict]:
    """Reject allocation queries for the local machine, which has no project accounting."""
    raise NotImplementedError(f'Project allocation is unavailable for {machine!r}')
