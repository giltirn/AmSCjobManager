"""Submit and monitor jobs through the manager host's Slurm client."""

import os
from pathlib import Path
import subprocess
import sys
from tempfile import NamedTemporaryFile
from types import ModuleType
from uuid import uuid4

from ...globals import checkSafePath
from ...local_api import getAbsoluteLocalPath, localUsername, resolveFilesystemPath
from ...site_configuration import SiteConfiguration
from ..registry import BackendSetup
from ..slurm import SlurmOperations
from .configuration import LocalSlurmSiteConfiguration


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


def _run(command: list[str], *, script: str | None = None, utc: bool = False,
         submission_path: str | None = None) -> str:
    """Run a Slurm argument vector, optionally with Bash script stdin, and return stdout.

    utc uses UTC for the subprocess's input and output timestamps. Report command
    failures with their stderr. submission_path retains a complete script when
    supplied. Each command has a 30-second timeout.
    """
    env = {**os.environ, "LC_ALL": "C", "SLURM_TIME_FORMAT": "standard"}
    if utc:
        env["TZ"] = "UTC"
    if command[0] == "sbatch":
        # Keep the scheduler options supplied by the API authoritative.
        env = {key: value for key, value in env.items() if not key.startswith("SBATCH_")}
    try:
        if submission_path is not None:
            path = Path(submission_path)
            with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent) as temporary:
                temporary.write(script)
                temporary.flush()
                os.link(temporary.name, path)
        return subprocess.run(command, input=script, text=True, capture_output=True,
                              check=True, timeout=30, env=env).stdout
    except subprocess.CalledProcessError as exc:
        raise RuntimeError(f"{command[0]} failed ({exc.returncode}): {exc.stderr.strip() or exc.stdout.strip()}") from exc
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError(f"{command[0]} failed: {exc}") from exc


class _LocalSlurmOperations(SlurmOperations):
    """Adapt the shared scheduler operations to the manager host."""

    def _run(self, machine: str, command: list[str], **options) -> str:
        """Run command locally with options forwarded to the local runner."""
        return _run(command, **options)

    def getUsername(self, machine: str) -> str:
        """Return the manager host's submitting username for machine."""
        return localUsername()

    def _getSettings(self, machine: str) -> LocalSlurmSiteConfiguration:
        """Return the local Slurm settings for machine (str)."""
        return _sites[machine.lower()]

    def _preparePaths(self, machine: str, job_run_dir: str, allow_unsafe: bool) -> tuple[str, str, str, str]:
        """Check the local job directory and outputs, returning absolute path strings."""
        rundir = Path(getAbsoluteLocalPath(job_run_dir))
        paths = (rundir, rundir / "run.log", rundir / "err.log", rundir / f"submit.{uuid4().hex}.sh")
        if not allow_unsafe and not all(checkSafePath(machine, path, allow_tmp=machine == "local", api_impl="slurm")
                                        for path in paths):
            raise ValueError(f"Slurm working directory or output is outside the sandbox on {machine!r}")
        if not rundir.is_dir():
            raise ValueError(f"Slurm working directory does not exist: {rundir}")
        return tuple(map(str, paths))


_operations = _LocalSlurmOperations()
executeJob = _operations.executeJob
executeBatchJobCompat = _operations.executeBatchJobCompat
getJobState = _operations.getJobState
findJobByName = _operations.findJobByName
cancelJob = _operations.cancelJob
queryMachineStatus = _operations.queryMachineStatus
getMachineQueues = _operations.getMachineQueues
discoverQueueNames = _operations.discoverQueueNames
probeQueue = _operations.probeQueue
probeQueues = _operations.probeQueues
getUserAccountProjects = _operations.getUserAccountProjects
