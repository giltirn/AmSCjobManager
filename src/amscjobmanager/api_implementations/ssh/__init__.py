"""Filesystem operations shared by the SSH machine routes."""

import errno
from io import BytesIO
import os
import sys
from pathlib import Path, PurePosixPath
from tempfile import NamedTemporaryFile
from types import ModuleType

from ...globals import checkSafePath
from ...local_api import getAbsoluteLocalPath
from ...site_configuration import SiteConfiguration
from ...utils import parseStatOutput
from ..registry import BackendSetup
from .transport import getConfiguredMachines as getKnownMachines
from .transport import getMachineConfiguration, getConnection, initializeSSH, runCommand


def initializeBackend(sites: dict[str, SiteConfiguration], setup: BackendSetup) -> list[str]:
    """Install SSH target definitions from named sites and login settings from setup.

    Normalize machine names in both mappings. Replace cached connections
    without opening new ones, and return configured machine names for inventory.
    """
    machines = {}
    for site in sites.values():
        for machine, target in site.configuration.machines.items():
            key = machine.lower()
            if key == "local" or not key.strip():
                raise ValueError("SSH requires a named machine other than 'local'")
            if key in machines:
                raise ValueError(f"Multiple SSH definitions for machine {key!r}")
            machines[key] = target

    user_settings = setup.config.implementations.ssh
    settings = {machine.lower(): value for machine, value in user_settings.items()}
    if len(settings) != len(user_settings):
        raise ValueError("Duplicate case-insensitive SSH user settings")
    initializeSSH(machines, settings)
    return getKnownMachines()


def getMachineBackends(machine: str) -> dict[str, ModuleType]:
    """Return the backend module for each configured route of a lowercase machine."""
    target = getMachineConfiguration(machine)
    if target is None:
        return {}
    routes = {route: sys.modules[__name__] for route in sorted(target.routes)}
    if target.job_state_directory is not None:
        if "ssh_exec" in routes:
            from . import ssh_exec

            routes["ssh_exec"] = ssh_exec
        if "ssh_mpi" in routes and target.mpi_launcher is not None:
            from . import ssh_mpi

            routes["ssh_mpi"] = ssh_mpi
    if "ssh_slurm" in routes and target.slurm is not None:
        from . import ssh_slurm

        routes["ssh_slurm"] = ssh_slurm
    return routes


def _absolutePath(path: str) -> PurePosixPath:
    """Return the absolute remote POSIX path, rejecting ambiguous path components."""
    result = PurePosixPath(path)
    if not result.is_absolute() or ".." in result.parts or "~" in path or path.startswith("//"):
        raise ValueError("SSH paths must be absolute and contain no '~' or '..'")
    return result


def _commandText(machine: str, arguments: list[str]) -> str:
    """Run literal arguments on machine and return UTF-8 stdout, or raise on failure."""
    status, stdout, stderr = runCommand(machine, ["env", "LC_ALL=C", *arguments])
    if status != 0:
        raise RuntimeError(f"{arguments[0]} failed on {machine} ({status}): {stderr.decode(errors='replace').strip()}")
    return stdout.decode()


def _checkResolveRemoteWritePath(machine: str, path: str, allow_unsafe: bool) -> str:
    """Return the resolved remote write path after checking the registered sandbox."""
    from ...api_general import checkSafeDestinationPaths

    resolved = resolveFilesystemPath(machine, path)
    if not allow_unsafe and not checkSafeDestinationPaths(machine, [resolved], matching_sandbox_roots=[]):
        raise ValueError(f"SSH destination is outside the sandbox on {machine}: {path}")
    return resolved


def resolveFilesystemPath(machine: str, path: str) -> str:
    """Resolve an absolute path on machine, including symlinks and missing destination leaves."""
    output = _commandText(machine, ["realpath", "-m", "-z", "--", str(_absolutePath(path))])
    if not output.endswith("\0") or "\0" in output[:-1] or not output.startswith("/"):
        raise RuntimeError(f"Unexpected realpath output from {machine}")
    return output[:-1]


def remoteLs(machine: str, path: str) -> list[str]:
    """Return sorted absolute child path strings for the directory on machine."""
    root = _absolutePath(path)
    with getConnection(machine).open_sftp() as sftp:
        sftp.get_channel().settimeout(30)
        return sorted(str(root / name) for name in sftp.listdir(str(root)))


def remoteChmod(machine: str, path: str, mode: str, allow_unsafe=False) -> None:
    """Apply the chmod mode string to path on machine, checking the sandbox unless bypassed."""
    path = _checkResolveRemoteWritePath(machine, path, allow_unsafe)
    _commandText(machine, ["chmod", "--", mode, path])


def remoteMkdir(machine: str, path: str, create_parents=True, allow_unsafe=False) -> int | None:
    """Create path on machine in the sandbox, optionally creating parents.

    allow_unsafe bypasses the sandbox. Return 1 for an existing directory
    or None after creation.
    """
    path = _checkResolveRemoteWritePath(machine, path, allow_unsafe)
    status, _, _ = runCommand(machine, ["test", "-d", path])
    if status == 0:
        return 1
    if status != 1:
        raise RuntimeError(f"Could not test SSH directory {machine}:{path}")
    _commandText(machine, ["mkdir", *(["-p"] if create_parents else []), "--", path])


def pathType(machine: str, remote_path: str) -> str:
    """Return the remote file command's type description for remote_path on machine."""
    return _commandText(machine, ["file", "-Lb", "--", str(_absolutePath(remote_path))]).rstrip("\n")


def pathStat(machine: str, remote_path: str, dereference=True, *, raw=False) -> dict | str:
    """Return normalized metadata or raw stat text for a path on machine.

    dereference follows symlinks when True. raw returns the native text rather
    than the shared metadata dictionary.
    """
    path = str(_absolutePath(remote_path))
    with getConnection(machine).open_sftp() as sftp:
        sftp.get_channel().settimeout(30)
        # Use SFTP to distinguish a missing path from a failing shell command.
        try:
            (sftp.stat if dereference else sftp.lstat)(path)
        except OSError as exc:
            if exc.errno == errno.ENOENT:
                raise FileNotFoundError(exc.errno, exc.strerror, remote_path) from exc
            raise
    output = _commandText(machine, ["stat", *(["-L"] if dereference else []), "--", path])
    return output if raw else parseStatOutput(output)


def uploadBytes(machine: str, remote_path: str, content: BytesIO, allow_unsafe=False) -> None:
    """Write the complete content buffer to a sandboxed file on machine unless bypassed."""
    target = _checkResolveRemoteWritePath(machine, remote_path, allow_unsafe)
    with getConnection(machine).open_sftp() as sftp:
        sftp.get_channel().settimeout(30)
        sftp.putfo(BytesIO(content.getvalue()), target)


def downloadFileContents(machine: str, remote_path: str) -> str:
    """Read a remote file and return UTF-8 text or an ASCII Base64 representation."""
    from ...utils import encodeFileContents

    source = str(_absolutePath(remote_path))
    description = pathType(machine, source)
    with getConnection(machine).open_sftp() as sftp:
        sftp.get_channel().settimeout(30)
        with sftp.open(source, "rb") as file:
            return encodeFileContents(file.read(), description)


def downloadFile(machine: str, local_path_out: str, remote_path_in: str, *, allow_unsafe=False) -> str:
    """Copy remote_path_in from machine and return its final local filename.

    local_path_out is a local filename or existing directory. allow_unsafe
    bypasses the local sandbox. Publish the file after a complete download.
    """
    source = _absolutePath(remote_path_in)
    target = Path(getAbsoluteLocalPath(local_path_out))
    if target.is_dir():
        target = (target / source.name).resolve()
    if not allow_unsafe and not checkSafePath("local", target):
        raise ValueError("Local download destination is outside the sandbox directories and /tmp")
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with NamedTemporaryFile(dir=target.parent, delete=False) as file:
            temporary = Path(file.name)
            with getConnection(machine).open_sftp() as sftp:
                sftp.get_channel().settimeout(30)
                sftp.getfo(str(source), file)
        os.replace(temporary, target)
        return str(target)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def getUsername(machine: str) -> str:
    """Return the username reported by the remote operating system for this connection."""
    return _commandText(machine, ["id", "-un"]).strip()


def remoteRun(machine: str, args: str | list[str]) -> str:
    """Run a shell string or literal argument list via SSH and return stdout."""
    status, stdout, stderr = runCommand(machine, args)
    if status != 0:
        raise RuntimeError(f"Command failed on {machine} ({status}): {stderr.decode(errors='replace').strip()}")
    return stdout.decode()
