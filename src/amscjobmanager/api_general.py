import pathlib
import io
import time
from functools import wraps
from types import ModuleType
from typing import Callable

from . import globals
from .api_implementations import local
from .logging import wfapiLog
from .job_state import TERMINAL_JOB_STATES

if globals.api_impl == "IRI":
    from .api_implementations import iri as _default_backend
    _machine_backends: dict[str, ModuleType] = {"local": local}
elif globals.api_impl == "SPOOF":
    from .api_implementations import spoof as _default_backend
    from .api_implementations.spoof import remoteRun
    # Preserve the process-wide simulation behavior for existing SPOOF callers.
    _machine_backends = {}
else:
    raise Exception("Unknown API implementation")

# Configuring credentials and moving data between collections are service operations.
setupWorkflowAgentFromConfig = _default_backend.setupWorkflowAgentFromConfig
setupWorkflowAgent = _default_backend.setupWorkflowAgent
uploadFileGlobus = _default_backend.uploadFileGlobus
downloadFileGlobus = _default_backend.downloadFileGlobus
globusCopy = _default_backend.globusCopy
globusTransferStatus = _default_backend.globusTransferStatus
cancelGlobusTransfer = _default_backend.cancelGlobusTransfer
findGlobusTransferByLabel = _default_backend.findGlobusTransferByLabel
findGlobusTransfersByLabel = _default_backend.findGlobusTransfersByLabel
listSpecialGlobusEndpoints = _default_backend.listSpecialGlobusEndpoints


def _routeMachine(operation: Callable) -> Callable:
    """Return a dispatch wrapper with the given machine operation's public signature.

    operation is the default backend callable. Resolve names case-insensitively.
    The default backend handles its configured machines and provider-scoped calls.
    """
    @wraps(operation)
    def invoke(machine=None, *args, **kwargs):
        """Return the backend result for machine (str or None), args, and kwargs."""
        key = machine.lower() if isinstance(machine, str) else machine
        backend = _machine_backends.get(key, _default_backend)
        return getattr(backend, operation.__name__)(key, *args, **kwargs)

    return invoke


remoteLs = _routeMachine(_default_backend.remoteLs)
remoteChmod = _routeMachine(_default_backend.remoteChmod)
remoteMkdir = _routeMachine(_default_backend.remoteMkdir)
pathStat = _routeMachine(_default_backend.pathStat)
pathType = _routeMachine(_default_backend.pathType)
uploadBytes = _routeMachine(_default_backend.uploadBytes)
downloadFileContents = _routeMachine(_default_backend.downloadFileContents)
downloadFile = _routeMachine(_default_backend.downloadFile)
executeJob = _routeMachine(_default_backend.executeJob)
executeBatchJobCompat = _routeMachine(_default_backend.executeBatchJobCompat)
getJobState = _routeMachine(_default_backend.getJobState)
findJobByName = _routeMachine(_default_backend.findJobByName)
cancelJob = _routeMachine(_default_backend.cancelJob)
queryMachineStatus = _routeMachine(_default_backend.queryMachineStatus)
getUsername = _routeMachine(_default_backend.getUsername)
getUserAccountProjects = _routeMachine(_default_backend.getUserAccountProjects)
getMachineQueues = _routeMachine(_default_backend.getMachineQueues)
getProjectAllocation = _routeMachine(_default_backend.getProjectAllocation)


def getKnownMachines() -> list[str]:
    """Return configured machine names, including registered and default backend targets."""
    return list(dict.fromkeys([*_default_backend.getKnownMachines(), *_machine_backends]))


def testExecutablePrivileges(machine: str)-> bool:
    try:
        ret = remoteRun(machine, ["echo","'TEST'"])
        if ret.strip() == "TEST":
            return True
        else:
            return False
    except Exception as e:
        return False    

def isDirectory(machine: str, remote_path: str, *, check_exists: bool = False)->bool:
    """Return whether a path names a directory on the selected machine.

    machine selects a configured remote machine or 'local'. remote_path must
    be absolute remotely; relative local paths are resolved on the manager host.
    With check_exists=False, a trailing '/' is accepted without querying its
    existence. Set check_exists=True to query even those paths. Local queries
    inspect filesystem metadata and follow symlinks; remote queries use pathType
    and may incur an API call. Query errors propagate to the caller.
    """
    machine = machine.lower()
    local_filesystem = machine == "local" or _machine_backends.get(machine) is local
    if "~" in remote_path:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    if not pathlib.Path(remote_path).is_absolute():
        if local_filesystem:
            remote_path = str(pathlib.Path(remote_path).resolve())
        else:
            raise Exception("Path must be absolute")

    if remote_path.endswith('/') and not check_exists:
        return True

    if local_filesystem:
        return pathlib.Path(remote_path).is_dir()

    pt = pathType(machine, remote_path)
    return "directory" in pt and "cannot open" not in pt

def pathExists(machine: str, remote_path: str)->bool:
    if "~" in remote_path:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    if not pathlib.Path(remote_path).is_absolute():
        raise Exception("Path must be absolute")

    pt = pathType(machine, remote_path)
    return "cannot open" not in pt
    
def uploadSmallFile(machine: str, remote_path: str, local_path: str, allow_unsafe = False, definitely_is_file = False):
    """
    Upload a small file to a remote path
    Args:
       machine - The name of the machine. Valid values are 'Perlmutter'
       remote_path - The absolute path on the remote machine
       local_path - The path on the local machine
       allow_unsafe - Allow uploading to directories other than within the sandbox
       definitely_is_file - Assert that the remote path is an absolute file path, not a directory. Use to skip checking the type of the remote path.
    """

    if "~" in remote_path or "~" in str(local_path):
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    if not pathlib.Path(remote_path).is_absolute():
        raise Exception("Path must be absolute")

    #uploadBytes needs a full filename, not just a directory
    if not definitely_is_file:
        if isDirectory(machine, remote_path):        
            fname = pathlib.Path(local_path).name
            remote_path += "/" + fname

    wfapiLog(f"Uploading small file {local_path} to {machine}:{remote_path}")
    with open(local_path, "rb") as fh:
        return uploadBytes(machine, remote_path, io.BytesIO( fh.read() ), allow_unsafe=allow_unsafe )


def watchJobStatus(machine, jobid, howlong=300, poll_freq=10):
    """Log polls of jobid (str) on machine (str) until terminal or time runs out.

    howlong (float) is the maximum wait and poll_freq (float) is the polling
    interval, both in seconds. Return None.
    """
    t0=int(time.time())
    while( int(time.time()) - t0 < howlong  ):
        state = getJobState(machine, jobid)
        wfapiLog(state)
        if state["state"] in TERMINAL_JOB_STATES:
            wfapiLog("Detected job completion")
            break    
        time.sleep(poll_freq)
        
