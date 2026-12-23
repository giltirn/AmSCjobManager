import pathlib
import io
import time
from functools import wraps
from inspect import Parameter, signature
from types import ModuleType
from typing import Callable, TYPE_CHECKING

from . import globals, globus, local_api
from .api_implementations import backends as _builtin_backends
from .api_implementations import iri, local, local_slurm, spoof
from .api_implementations.local import local_exec, local_mpi
from .api_implementations.registry import BackendSetup, machine_backends
from .logging import wfapiLog
from .job_state import TERMINAL_JOB_STATES
from .site_configuration import SiteConfiguration, getPackagedSiteConfigurations, loadSiteConfigurations

if TYPE_CHECKING:
    from .manager_config_models import ManagerConfig

_default_backend = spoof if globals.spoof_enabled else iri
"""Backend module selected at import from `AMSC_JOB_MANAGER_API_IMPL`.

Supplies the public signatures for machine-scoped operations.
"""

class MachineRouteError(ValueError):
    """A machine and implementation selector could not resolve to a backend."""

def _initializeBackends(config: "ManagerConfig", *, simulate: bool) -> dict[str, list[str]]:
    """Configure the machine backends, Globus, and sandboxes.

    config (ManagerConfig) supplies user settings and an optional site definition
    directory. simulate (bool) prepares the SPOOF inventory without configuring
    live IRI clients. Return the requested sandbox roots as lists of path
    strings keyed by lowercase machine name.
    """
    # Resolve overrides once, then pass each backend its own site definitions.
    site_directory = config.site_configuration_directory
    user_sites = {} if site_directory is None else loadSiteConfigurations(pathlib.Path(site_directory))
    sites = getPackagedSiteConfigurations() | user_sites
    backend_sites: dict[str, dict[str, SiteConfiguration]] = {tag: {} for tag in machine_backends}
    for name, site in sites.items():
        tag = site.configuration.api_implementation
        if tag not in backend_sites:
            raise ValueError(f"Site {name!r} uses {tag!r}, which has no registered machine backend")
        backend_sites[tag][name] = site

    setup = BackendSetup(config, frozenset(user_sites), simulate)
    configured_machines = []
    for tag, backend in machine_backends.items():
        configured_machines.extend(backend.initializeBackend(backend_sites[tag], setup))
    if simulate:
        spoof.initializeSpoof(tuple(configured_machines))

    # Globus uses the complete site inventory, independent of machine routes.
    globus.initializeGlobus(sites, config)
    # Detect ambiguous registrations before using the inventory for sandbox setup.
    for machine in dict.fromkeys([*configured_machines, *getKnownMachines()]):
        _getMachineBackends(machine)

    # Sandbox registration uses the newly initialized machine inventory.
    sandboxes = {machine.lower(): roots for machine, roots in config.sandbox_directories.items()}
    globals.addSandboxDirs(sandboxes, warn_unavailable=simulate, replace=True)
    return sandboxes


def _getMachineBackends(machine: str) -> dict[str, ModuleType]:
    """Return backend modules indexed by implementation for a lowercase machine name."""
    backends = {}
    for backend in machine_backends.values():
        additions = backend.getMachineBackends(machine)
        duplicate = backends.keys() & additions.keys()
        if duplicate:
            raise MachineRouteError(f'Duplicate general API implementations for {machine!r}: {", ".join(sorted(duplicate))}')
        backends.update(additions)
    return backends


def getMachineImplementations(machine: str) -> list[str]:
    """Return configured implementation names for machine (str).

    Names are matched case-insensitively. Unknown machines have no configured
    routes. The same configured routes are reported in real and simulated runs.
    """
    return list(_getMachineBackends(machine.lower()))


def resolveMachineImplementation(machine: str, api_impl: str | None = None) -> str:
    """Resolve the general API implementation for a named machine.

    machine (str) is the case-insensitive target name.
    api_impl (str | None) selects the general API implementation, or None for inference.
    Return a normalized name (str); ambiguous or unavailable routes raise ValueError.
    """
    if not isinstance(machine, str) or not machine:
        raise MachineRouteError('A machine name is required')
    if globals.spoof_enabled:
        return 'spoof'
    if api_impl is not None and not isinstance(api_impl, str):
        raise MachineRouteError('api_impl must be a general API implementation name or None')
    if api_impl is not None and api_impl.lower() == 'spoof':
        return 'spoof'
    machine = machine.lower()
    implementations = getMachineImplementations(machine)
    if api_impl is not None:
        api_impl = api_impl.lower()
        if api_impl in implementations:
            return api_impl
        if machine == 'local' and api_impl == 'mpi':
            raise MachineRouteError("General API implementation 'mpi' is unavailable for machine 'local'. "
                                    "Set mpi_launcher in the local.json site definition.")
        choices = ', '.join([*implementations, 'spoof'])
        raise MachineRouteError(f'General API implementation {api_impl!r} is unavailable for machine {machine!r}. Available: {choices}')
    if len(implementations) > 1:
        raise MachineRouteError(f'Machine {machine!r} has multiple general API implementations. Specify api_impl from: {", ".join(implementations)}')
    if implementations:
        return implementations[0]
    raise MachineRouteError(f'Unknown machine {machine!r}. For simulation, specify api_impl="spoof"')


def supportsOperation(machine: str, route: str, operation: str) -> bool:
    """Report whether a specific machine route provides a callable operation.

    machine and route are case-insensitive strings. operation is the exact
    backend method name, such as "executeJob". Return False for an unavailable
    route or operation. The check includes shared local operations and inspects
    the requested route directly, without applying the SPOOF override or
    contacting the backend.
    """
    route = route.lower()
    backend = spoof if route == 'spoof' else _getMachineBackends(machine.lower()).get(route)
    if backend is None:
        return False
    method = getattr(backend, operation, None)
    if method is None and backend in (local_exec, local_mpi, local_slurm):
        method = getattr(local, operation, None)
    return callable(method)


def _routeMachine(operation: Callable) -> Callable:
    """Return a machine dispatch wrapper with a keyword-only implementation selector.

    operation (Callable) supplies the method name and operation-specific arguments.
    Require a machine name and reserve provider selection for the IRI backend.
    The returned callable forwards the operation arguments and returns the backend result.
    """
    operation_signature = signature(operation)
    # An IRI backend operation can also accept a provider as its target.
    parameters = operation_signature.parameters
    machine_parameter = parameters['machine'].replace(default=Parameter.empty, annotation=str)
    operation_signature = operation_signature.replace(parameters=[
        machine_parameter, *(parameter for name, parameter in parameters.items()
                             if name not in ('machine', 'implementation')),
    ])

    @wraps(operation)
    def invoke(machine: str, *args, api_impl: str | None = None, **kwargs):
        """Route machine (str) using api_impl and return the result for args and kwargs."""
        operation_signature.bind(machine, *args, **kwargs)
        selected = resolveMachineImplementation(machine, api_impl)
        key = machine.lower()
        backend = spoof if selected == 'spoof' else _getMachineBackends(key)[selected]
        name = operation.__name__
        method = getattr(backend, name, None)
        if method is None and backend in (local_exec, local_mpi, local_slurm):
            method = getattr(local, name, None)
        if not callable(method):
            raise NotImplementedError(f'{name} is unavailable for implementation {selected!r}')
        return method(key, *args, **kwargs)

    invoke.__signature__ = operation_signature.replace(
        parameters=[*operation_signature.parameters.values(), Parameter('api_impl', Parameter.KEYWORD_ONLY, default=None,
                                                                       annotation=str | None)])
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
remoteRun = _routeMachine(spoof.remoteRun)


def getKnownMachines() -> list[str]:
    """Return configured machine names, including registered and default backend targets."""
    if globals.spoof_enabled:
        return spoof.getKnownMachines()
    return list(dict.fromkeys(machine for backend in machine_backends.values()
                              for machine in backend.getKnownMachines()))


def testExecutablePrivileges(machine: str, *, api_impl: str | None = None) -> bool:
    """Return whether an echo command succeeds on machine (str) through api_impl."""
    try:
        return remoteRun(machine, ["echo", "'TEST'"], api_impl=api_impl).strip() == "TEST"
    except Exception:
        return False


def isDirectory(machine: str, remote_path: str, *, check_exists: bool = False, api_impl: str | None = None) -> bool:
    """Return whether a path names a directory on the selected machine.

    machine selects a configured remote machine or 'local'. remote_path must
    be absolute remotely; relative local paths are resolved on the manager host.
    With check_exists=False, a trailing '/' is accepted without querying its
    existence. Set check_exists=True to query even those paths. Local queries
    inspect filesystem metadata and follow symlinks; remote queries use pathType
    and may incur an API call. Query errors propagate to the caller.
    """
    machine = machine.lower()
    selected = resolveMachineImplementation(machine, api_impl)
    local_filesystem = selected in ('exec', 'mpi') or (selected == 'spoof' and machine == 'local')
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

    pt = pathType(machine, remote_path, api_impl=selected)
    return "directory" in pt and "cannot open" not in pt


def checkSafeDestinationPaths(machine: str, paths: list[str], *, matching_sandbox_roots: list[str]) -> bool:
    """Check alternate filesystem names for one destination against registered sandboxes.

    machine names the target and paths lists the absolute filesystem aliases
    for the destination. matching_sandbox_roots lists registered roots that
    contain the destination in the caller's namespace. When a backend provides
    path resolution, require every alias to resolve inside a validated root.
    Otherwise use the caller's matched roots. Return True if authorized.
    Authorization may probe or create registered roots through normal sandbox validation.
    """
    if not paths:
        return False
    machine = machine.lower()
    resolvers = {route: backend.resolveFilesystemPath
                 for route, backend in _getMachineBackends(machine).items()
                 if hasattr(backend, 'resolveFilesystemPath')}
    if not resolvers:
        if not matching_sandbox_roots:
            return False
        globals.validateSandboxDirs(machine)
        return not set(matching_sandbox_roots).isdisjoint(
            globals.getSandboxDirs(machine, validated_only=True).get(machine, ()))

    # Compute backends sharing one filesystem can use the same resolver.
    if len(set(resolvers.values())) > 1:
        raise MachineRouteError(f'Multiple filesystem path resolvers for {machine!r}')
    route, resolve = next(iter(resolvers.items()))
    globals.validateSandboxDirs(machine, api_impl=route)
    roots = [pathlib.PurePosixPath(resolve(machine, root))
             for root in globals.getSandboxDirs(machine, validated_only=True).get(machine, ())]
    destinations = [pathlib.PurePosixPath(resolve(machine, path)) for path in paths]
    return all(any(path.is_relative_to(root) for root in roots) for path in destinations)


def pathExists(machine: str, remote_path: str, *, api_impl: str | None = None) -> bool:
    """Return whether remote_path (str) exists on machine (str) through api_impl or its sole route."""
    if "~" in remote_path:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    if not pathlib.Path(remote_path).is_absolute():
        raise Exception("Path must be absolute")

    pt = pathType(machine, remote_path, api_impl=api_impl)
    return "cannot open" not in pt
    
def uploadSmallFile(machine: str, remote_path: str, local_path: str, allow_unsafe=False, definitely_is_file=False, *, api_impl: str | None = None):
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

    api_impl = resolveMachineImplementation(machine, api_impl)
    #uploadBytes needs a full filename, not just a directory
    if not definitely_is_file:
        if isDirectory(machine, remote_path, api_impl=api_impl):
            fname = pathlib.Path(local_path).name
            remote_path += "/" + fname

    wfapiLog(f"Uploading small file {local_path} to {machine}:{remote_path}")
    with open(local_path, "rb") as fh:
        return uploadBytes(machine, remote_path, io.BytesIO( fh.read() ), allow_unsafe=allow_unsafe, api_impl=api_impl)


def watchJobStatus(machine, jobid, howlong=300, poll_freq=10, *, api_impl: str | None = None):
    """Log polls of jobid (str) on machine (str) until terminal or time runs out.

    howlong (float) is the maximum wait and poll_freq (float) is the polling
    interval, both in seconds. Return None.
    """
    api_impl = resolveMachineImplementation(machine, api_impl)
    t0=int(time.time())
    while( int(time.time()) - t0 < howlong  ):
        state = getJobState(machine, jobid, api_impl=api_impl)
        wfapiLog(state)
        if state["state"] in TERMINAL_JOB_STATES:
            wfapiLog("Detected job completion")
            break    
        time.sleep(poll_freq)
        
