"""Run Slurm operations on the login host through the shared SSH transport."""

from pathlib import PurePosixPath
import shlex
from uuid import uuid4

from ..slurm import SlurmOperations, SlurmSettings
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


class _SSHSlurmOperations(SlurmOperations):
    """Supply remote command execution and filesystem access to Slurm."""

    def _run(self, machine: str, command: list[str], *, script: str | None = None,
             utc: bool = False, submission_path: str | None = None) -> str:
        """Run the Slurm argument vector on machine and return UTF-8 stdout.

        script is Bash source sent over stdin and retained at submission_path
        after verifying the complete upload. utc requests UTC on the SSH host.
        """
        setup = "set -e\nexport LC_ALL=C SLURM_TIME_FORMAT=standard\n"
        if utc:
            setup += "export TZ=UTC\n"
        if command[0] == "sbatch":
            setup += 'for variable in ${!SBATCH_@}; do unset "$variable"; done\n'
        invocation = shlex.join(command)
        payload = script.encode() if script is not None else None
        if submission_path is not None:
            template = str(PurePosixPath(submission_path).parent / ".amsc-slurm-XXXXXXXX")
            setup += f"""staged=$(mktemp -- {shlex.quote(template)})
trap 'rm -f -- "$staged"' EXIT
cat > "$staged"
if [[ $(wc -c < "$staged") -ne {len(payload)} ]]; then
    printf '%s\\n' 'Incomplete Slurm script upload' >&2
    exit 1
fi
ln -T -- "$staged" {shlex.quote(submission_path)}
"""
            invocation += ' < "$staged"'

        try:
            status, stdout, stderr = runCommand(machine, setup + invocation, stdin=payload)
        except OSError as exc:
            raise RuntimeError(f"{command[0]} failed on {machine}: {exc}") from exc
        if status:
            message = (stderr.strip() or stdout.strip()).decode(errors="replace")
            raise RuntimeError(f"{command[0]} failed on {machine} ({status}): {message}")
        return stdout.decode()

    def getUsername(self, machine: str) -> str:
        """Return the remote OS username for machine (str)."""
        return getUsername(machine)

    def _getSettings(self, machine: str) -> SlurmSettings:
        """Return the scheduler settings of the SSH machine (str)."""
        target = getMachineConfiguration(machine)
        if target is None or target.slurm is None:
            raise ValueError(f"Configure slurm settings for SSH machine {machine!r}")
        return target.slurm

    def _preparePaths(self, machine: str, job_run_dir: str, allow_unsafe: bool) -> tuple[str, str, str, str]:
        """Return resolved SSH paths after checking the job directory and outputs."""
        from ...api_general import isDirectory

        rundir = _checkResolveRemoteWritePath(machine, job_run_dir, allow_unsafe)
        if not isDirectory(machine, rundir, check_exists=True, api_impl="ssh_slurm"):
            raise ValueError(f"Slurm working directory does not exist on {machine}: {rundir}")
        stdout, stderr, script = (
            _checkResolveRemoteWritePath(machine, str(PurePosixPath(rundir) / name), allow_unsafe)
            for name in ("run.log", "err.log", f"submit.{uuid4().hex}.sh")
        )
        return rundir, stdout, stderr, script


_operations = _SSHSlurmOperations()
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
