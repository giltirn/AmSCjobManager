"""Adapt the manager-host filesystem and process helpers to the general API."""

import io
from pathlib import Path
from types import ModuleType

from ... import local_api
from ...globals import checkSafePath
from ...job_state import JobState
from ...logging import wfapiLog
from ...utils import encodeFileContents, parseStatOutput
from ...site_configuration import SiteConfiguration
from ..registry import BackendSetup
from . import local_exec, local_mpi
from .configuration import initializeLocal


def initializeBackend(sites: dict[str, SiteConfiguration], setup: BackendSetup) -> list[str]:
    """Install the launcher from the named local site in sites.

    setup contains shared initialization settings. The launcher is configured
    the same way in both modes. Return the local machine name for inventory.
    """
    if "local" not in sites:
        raise ValueError("local.json must use api_implementation='local'")
    if len(sites) != 1:
        raise ValueError("The local implementation must be defined in local.json")
    initializeLocal(sites["local"].configuration)
    return getKnownMachines()


def getKnownMachines() -> list[str]:
    """Return the one machine name owned by the manager-host backend."""
    return ["local"]


def getMachineBackends(machine: str) -> dict[str, ModuleType]:
    """Return modules by enabled route for the lowercase local machine name.

    Other machine names return an empty mapping.
    """
    if machine != "local":
        return {}
    backends = {"exec": local_exec}
    if local_api.getMPILauncher() is not None:
        backends["mpi"] = local_mpi
    return backends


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
    return encodeFileContents(contents, local_api.localPathType(local_path))


def downloadFile(machine: str, local_path_out: str, remote_path_in: str, *, allow_unsafe=False) -> str:
    """Copy remote_path_in (str) on the manager host and return the final local filename.

    local_path_out is a filename or an existing directory. allow_unsafe bypasses
    the local destination sandbox. Downloads always write on behalf of 'local'.
    """
    from ...api_general import isDirectory

    if '~' in remote_path_in:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    output = Path(local_api.getAbsoluteLocalPath(local_path_out))
    if isDirectory('local', str(output), check_exists=True, api_impl="exec"):
        output /= Path(remote_path_in).name
    destination = str(output.resolve())
    if not allow_unsafe and not checkSafePath('local', destination):
        raise ValueError('Local download destination is outside the sandbox directories and /tmp')
    wfapiLog(f'Copying local file {remote_path_in} to {destination}')
    local_api.localCopyFile(destination, remote_path_in, allow_unsafe=allow_unsafe)
    return destination


def getJobState(machine: str, jobid: str) -> JobState:
    """Return recorded local JobState for jobid (str) on the selected machine."""
    return local_api.getJobState(jobid)


def findJobByName(machine: str, name: str, *, submitted_at: int | None = None) -> str | None:
    """Return the local job ID for name on machine, or None.

    The shared submission-time hint submitted_at (Unix seconds or None) is
    unused by the local job store.
    """
    return local_api.findJobByName(name)


def cancelJob(machine: str, jobid: str) -> None:
    """Cancel local jobid (str) on the selected machine."""
    wfapiLog(f'Canceling job {machine}:{jobid}')
    local_api.cancelJob(jobid)


def queryMachineStatus(machine: str, rtype='compute') -> bool:
    """Return True for the manager host; rtype is accepted for API compatibility."""
    return True


def getUsername(machine: str) -> str:
    """Return the manager host username for machine (str)."""
    return local_api.localUsername()


def getUserAccountProjects(machine: str) -> list[str]:
    """Return an empty project list for the local machine (str)."""
    return []


def getMachineQueues(machine: str) -> list[tuple[str, str]]:
    """Return the local machine's empty list of queue name and description pairs."""
    return []


def getProjectAllocation(machine: str, project_name: str | None = None) -> list[dict]:
    """Reject allocation queries for machine (str) and project_name (str | None) on the manager host."""
    raise NotImplementedError(f'Project allocation is unavailable for {machine!r}')
