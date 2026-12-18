import random
import time as timemodule
import io
import shlex
from pathlib import Path, PurePosixPath
from ... import globals
from ...logging import wfapiLog
from ...job_state import JobState
from ...local_api import getAbsoluteLocalPath
from typing import Literal, Union, List, Optional, Tuple

def listSpecialGlobusEndpoints():
    return ["fake_endpoint1","fake_endpoint2"]

def getUsername(machine: str | None = None, *, implementation: str | None = None) -> str:
    """Return a simulated remote username, or run whoami for the local machine."""
    if machine is not None and machine.lower() == "local":
        if implementation is not None:
            raise ValueError("Cannot specify an IRI implementation for machine='local'")
        from ...local_api import localUsername
        return localUsername()
    if machine is None and implementation is None:
        raise ValueError("Specify machine or implementation")
    return "spoof_user"

def setupWorkflowAgentFromConfig(config) -> dict:
    """Initialize the spoof agent from a manager configuration and return sandboxes."""
    return setupWorkflowAgent(
        config.iri_implementations,
        config.transferapi_key_path,
        config.sandbox_directories,
        config.globus_personal_endpoint,
        iri_config_cache_directory=config.iri_config_cache_directory,
        local_mpi_launcher=config.local_mpi_launcher,
    )

def setupWorkflowAgent(iri_implementations: dict, iriapi_transfer_key_path: str,
                       work_dir: dict, globus_personal_endpoint_config=None,
                       iri_config_cache_directory: str | None = None,
                       local_mpi_launcher: str | None = None):
    """Configure simulated API state and register sandbox roots without directory probes.

    iri_implementations (dict), iriapi_transfer_key_path (str | None), and
    iri_config_cache_directory (str | None) are accepted for backend parity but
    unused. work_dir maps machine names to a path string or list of strings.
    globus_personal_endpoint_config (object | None) configures personal staging;
    local_mpi_launcher (str | None) selects the local launcher or single-rank mode.
    Return the lowercase-machine path mapping, without internal validation records.
    """
    from ...local_api import configureMPILauncher

    configureMPILauncher(local_mpi_launcher)
    globals.addSandboxDirs(work_dir, replace=True)
    from ..iri.state import _configure_personal_globus_endpoint
    _configure_personal_globus_endpoint(globus_personal_endpoint_config)
    paths = {machine.lower(): directory for machine, directory in work_dir.items()}
    wfapiLog("Using SPOOF api with workdir", paths)
    return paths

tid = 0
transfers = { }
transfer_labels = { }
transfer_details = { }
_canceled_transfers = set()
compute_jobs = { }
compute_job_names = { }
compute_job_details = { }
_canceled_compute_jobs = set()
spoof_action_history = []
_spoof_completion_delay = None

def resetSpoofActionState(completion_delay=None):
    """Reset SPOOF action state and make subsequent actions deterministic.

    This is intended for workflow tests which need to inspect submission and
    completion ordering without waiting for randomized fake action durations.
    """
    global tid, jid, _spoof_completion_delay
    tid = 0
    jid = 0
    _spoof_completion_delay = completion_delay
    transfers.clear()
    transfer_labels.clear()
    transfer_details.clear()
    _canceled_transfers.clear()
    compute_jobs.clear()
    compute_job_names.clear()
    compute_job_details.clear()
    _canceled_compute_jobs.clear()
    spoof_action_history.clear()

def getSpoofActionHistory():
    """Return the ordered remote action events recorded by the SPOOF API."""
    return list(spoof_action_history)

def _recordSpoofActionEvent(event, action_type, api_key, name=None, details=None):
    spoof_action_history.append({
        "sequence": len(spoof_action_history),
        "event": event,
        "action_type": action_type,
        "api_key": api_key,
        "name": name,
        "details": details,
    })

def _fakeGlobusCopy(label=None, details=None):
    #Assign the transfer a fake active time
    active_time = (
        random.randint(1, 3)
        if _spoof_completion_delay is None
        else _spoof_completion_delay
    )

    #Generate a unique_key
    global tid
    key = f"transfer_{tid}"
    tid +=1

    transfers[key] = timemodule.time() + active_time
    transfer_labels[key] = label
    transfer_details[key] = details
    _recordSpoofActionEvent("submitted", "transfer", key, label, details)
    wfapiLog("Fake transfer",key,"time",active_time)
    
    return key

def globusCopy(dest_endpoint: str, dest_path: str,
               source_endpoint: str, source_path: str,
               allow_unsafe=False,
               block_until_complete=False,
               label: str | None = None, *,
               source_path_type: Literal["filesystem", "globus"] = "globus",
               dest_path_type: Literal["filesystem", "globus"] = "globus") -> str:
    """Simulate a transfer, translating configured filesystem paths if selected.

    Endpoint arguments may be UUIDs or tags. SPOOF records the resolved request
    but does not enforce sandbox bounds.
    dest_path names a directory; source_path names a file or directory.
    """
    if "~" in source_path or "~" in dest_path:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    from ..iri.state import special_globus_endpoints
    personal_uuid = special_globus_endpoints.get("personal", "").lower()
    personal_endpoints = {"personal", personal_uuid} if personal_uuid else {"personal"}
    if (source_path_type != "globus" or dest_path_type != "globus"
            or source_endpoint.lower() in personal_endpoints or dest_endpoint.lower() in personal_endpoints):
        from ..iri.globus import _resolve_transfer_path
        dest_endpoint, dest_path = _resolve_transfer_path(dest_endpoint, dest_path, dest_path_type)
        source_endpoint, source_path = _resolve_transfer_path(source_endpoint, source_path, source_path_type)
    wfapiLog(f"Initiating globus copy from {source_endpoint}:{source_path} to {dest_endpoint}:{dest_path}")
    return _fakeGlobusCopy(label, {
        "source_endpoint": source_endpoint,
        "source_path": source_path,
        "dest_endpoint": dest_endpoint,
        "dest_path": dest_path,
    })

def uploadFileGlobus(machine: str, remote_path: str, local_filesystem_path: str, *,
                     remote_path_type: Literal["filesystem", "globus"] = "filesystem",
                     remote_endpoint: str | None = None) -> str:
    """Match IRI's selectable remote namespace; file staging is not spoofed."""
    raise NotImplementedError("Globus file staging is unavailable with the SPOOF API")

def downloadFileGlobus(machine: str, local_filesystem_path: str, remote_path: str, *,
                       remote_path_type: Literal["filesystem", "globus"] = "filesystem",
                       remote_endpoint: str | None = None, allow_unsafe=False) -> str:
    """Match IRI's selectable remote namespace; file staging is not spoofed."""
    raise NotImplementedError("Globus file staging is unavailable with the SPOOF API")
   
def globusTransferStatus(transfer_id):
    if transfer_id in _canceled_transfers:
        return "FAILED"
    if timemodule.time() >= transfers[transfer_id]:
        status = "SUCCEEDED"
    else:
        status = "ACTIVE"
    if status == "SUCCEEDED" and not any(
        event["event"] == "completed" and event["api_key"] == transfer_id
        for event in spoof_action_history
    ):
        _recordSpoofActionEvent(
            "completed", "transfer", transfer_id, transfer_labels[transfer_id],
            transfer_details[transfer_id],
        )
    return status

def cancelGlobusTransfer(transfer_id: str) -> None:
    """Mark a simulated Globus transfer canceled."""
    if transfer_id not in transfers:
        raise ValueError(f"Unknown transfer_id: {transfer_id}")
    _canceled_transfers.add(transfer_id)
    _recordSpoofActionEvent(
        "canceled", "transfer", transfer_id, transfer_labels[transfer_id],
        transfer_details[transfer_id],
    )

def findGlobusTransfersByLabel(label: str) -> str | None:
    matches = [transfer_id for transfer_id, task_label in transfer_labels.items() if task_label == label]
    if len(matches) > 1:
        raise RuntimeError(f"Multiple fake Globus transfers use submission label {label!r}")
    return None if not matches else matches[0]

def findGlobusTransferByLabel(label: str) -> str | None:
    """Compatibility wrapper for the singular form of the lookup helper."""
    return findGlobusTransfersByLabel(label)
    
def remoteMkdir(machine: str, path: str, create_parents = True, allow_unsafe = False)-> int:
    if "~" in path:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    wfapiLog(f"Creating directory {machine}:{path}")
    return 1

def remoteLs(machine: str, path: str) -> List[str]:
    """Return fixed illustrative filenames, regardless of earlier filesystem calls."""
    if "~" in path:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    wfapiLog(f"Listing fake directory {machine}:{path}")
    return [str(PurePosixPath(path) / name) for name in
            ("calculate.py", "settings.json", "result.txt", "run.log", "err.log")]

def remoteChmod(machine: str, path: str, mode: str, allow_unsafe=False):
    """Log a fake permission change without modifying any files."""
    if "~" in path:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    wfapiLog(f"Changing fake permissions of {machine}:{path} to {mode}")

def pathStat(machine: str, remote_path: str, dereference=True, *, raw=False) -> dict | str:
    """Return illustrative shared metadata, or native-style text with raw=True.

    machine/remote_path label the simulated file; dereference is accepted for
    API compatibility. No remote filesystem is inspected or modified.
    """
    if "~" in remote_path:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    wfapiLog(f"Inspecting fake file metadata {machine}:{remote_path}")
    if not raw:
        return {"type": "file", "size": 128, "permissions": "0644", "user": "1000",
                "group": "1000", "last_modified": "2000-01-01T00:00:00+00:00"}
    return f"File: {remote_path}\nSize: 128\nAccess: (0644/-rw-r--r--)\nUid: 1000\nGid: 1000"

def pathType(machine: str, remote_path: str) -> str:
    """Guess a fake remote type by suffix; use the real file command locally.

    Remote paths without a filename suffix are treated as directories. This
    deliberately does not track existence or represent actual file contents.
    """
    if "~" in remote_path:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    if machine.lower() == "local":
        from ...local_api import localPathType
        return localPathType(remote_path)
    wfapiLog(f"Identifying fake path {machine}:{remote_path}")
    kind = "ASCII text" if PurePosixPath(remote_path).suffix else "directory"
    return f"{remote_path}: {kind}"

def downloadFileContents(machine: str, remote_path: str) -> str:
    """Return placeholder contents, not data produced by the simulated compute job."""
    if "~" in remote_path:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    wfapiLog(f"Downloading fake file contents {machine}:{remote_path}")
    return "FAKE CONTENTS\n"

def uploadBytes(machine: str, remote_path: str, content: io.BytesIO, allow_unsafe = False) -> bool:
    if "~" in remote_path:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    wfapiLog(f"Uploading binary data to {machine}:{remote_path}")
    return True

def queryMachineStatus(machine: str, rtype="compute")-> bool:
    return True

def getKnownMachines():
    return list(globals.remote_workdir.keys()) + ["local"]

def getUserAccountProjects(machine: str) -> list[str]:
    """Return simulated account names for machine (str), or [] for case-insensitive local."""
    if machine.lower() == 'local':
        return []
    if machine not in getKnownMachines():
        raise Exception(f"Invalid machine: {machine}")
    
    return ["my_proj1", "my_proj2"]


def getProjectAllocation(machine: str, project_name: str) -> List[dict]:
    if project_name not in getUserAccountProjects(machine):
        raise Exception(f"Invalid project {project_name!r} for machine {machine!r}")
    return [{"allocation": 100000, "usage": 0, "unit": "node_hours"}]

def getMachineQueues(machine: str) -> List[Tuple[str, str]]:
    """Return simulated queue name and description pairs for machine (str).

    Match 'local' case-insensitively and return an empty list for that target.
    """
    if machine.lower() == 'local':
        return []
    return [ ("debug", "max runtime 0.5 hours, max nodes 8"), ("regular", "use for regular production jobs or those that are unsuitable for debug") ]


jid=0

def executeJob(machine: str, executable: str, arguments: List[str], nodes: int, ranks_per_node: int,
               gpus_per_rank: int, time: str, queue: str, account: str,
               job_run_dir: str, exclusive=True, allow_unsafe=False,
               name: str | None = None, *, pre_launch: str | None = None,
               post_launch: str | None = None) -> str:
    """Spoof the native IRI pre-launch/executable/post-launch workflow."""
    if "~" in job_run_dir or "~" in executable:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    script_body = "\n".join(
        command for command in (
            pre_launch, shlex.join([executable, *arguments]), post_launch
        ) if command
    )
    return executeBatchJobCompat(
        machine, script_body, nodes, ranks_per_node, gpus_per_rank, time,
        queue, account, job_run_dir, exclusive=exclusive,
        allow_unsafe=allow_unsafe, name=name,
    )

def executeBatchJobCompat(machine: str, script_body: str,
                    nodes : int, ranks_per_node : int, gpus_per_rank : int,
                    time : str, queue : str, account : str,
                    job_run_dir : str, exclusive=True, allow_unsafe=False,
                    name: str | None = None) -> str:
    if "~" in job_run_dir:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    wfapiLog(f"Executing batch job on machine {machine} with nodes:{nodes}, ranks/node:{ranks_per_node}, gpus/rank:{gpus_per_rank}, time:{time}, queue:{queue}, account:{account}")
   
    #Assign the job a fake active time
    active_time = (
        random.randint(1, 3)
        if _spoof_completion_delay is None
        else _spoof_completion_delay
    )

    #Generate a unique_key
    global jid
    key = f"compute_{jid}"
    jid +=1

    compute_jobs[key] = timemodule.time() + active_time
    compute_job_names[key] = name
    compute_job_details[key] = {
        "machine": machine,
        "script_body": script_body,
        "job_run_dir": job_run_dir,
    }
    _recordSpoofActionEvent(
        "submitted", "compute", key, name, compute_job_details[key]
    )
    wfapiLog("Fake compute",key,"time",active_time)
    
    return key

def getJobState(machine: str, jobid: str) -> JobState:
    """Return simulated state for machine/jobid (str), with exit details on success."""
    if jobid in _canceled_compute_jobs:
        return {"state": "canceled"}
    if timemodule.time() >= compute_jobs[jobid]:
        status = "completed"
    else:
        status = "active"
    if status == "completed" and not any(
        event["event"] == "completed" and event["api_key"] == jobid
        for event in spoof_action_history
    ):
        _recordSpoofActionEvent(
            "completed", "compute", jobid, compute_job_names[jobid],
            compute_job_details[jobid],
        )
    wfapiLog(f"Queried job state {machine}:{jobid}, got {status}")
    if status == 'completed':
        return {'state': status, 'exit_code': 0, 'exit_timestamp': compute_jobs[jobid]}
    return {'state': status}


def cancelJob(machine: str, jobid: str) -> None:
    """Mark a simulated compute job canceled."""
    if jobid not in compute_jobs:
        raise ValueError(f"Unknown jobid: {jobid}")
    _canceled_compute_jobs.add(jobid)
    _recordSpoofActionEvent(
        "canceled", "compute", jobid, compute_job_names[jobid],
        compute_job_details[jobid],
    )

def findJobByName(machine: str, name: str) -> str | None:
    for job_id, job_name in compute_job_names.items():
        if job_name == name:
            return job_id
    return None

def downloadFile(machine: str, local_path_out: str, remote_path_in: str, *,
                 allow_unsafe=False) -> str:
    """Write placeholder contents to a checked local destination, like IRI.

    Configured local sandboxes and /tmp are permitted by default; allow_unsafe
    explicitly bypasses this check on the real local write.
    """
    from ...api_general import isDirectory

    if "~" in remote_path_in:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    output_path = Path(getAbsoluteLocalPath(local_path_out))
    if isDirectory("local", str(output_path), check_exists=True):
        output_path /= PurePosixPath(remote_path_in).name
    output_path = output_path.resolve()
    if not allow_unsafe and not globals.checkSafePath("local", output_path):
        raise ValueError("Local download destination is outside the sandbox directories and /tmp")
    output_path.write_text(downloadFileContents(machine, remote_path_in), encoding="utf-8")
    return str(output_path)

def remoteRun(machine: str, args : str | List[str] ):
    cmd = "bash -c \""
    if isinstance(args, list):
        for c in args:
            cmd = cmd + c + ";"
    else:
        cmd = cmd + args
    cmd = cmd + "\""

    wfapiLog(f"Fake executing command {cmd} on machine {machine}")
