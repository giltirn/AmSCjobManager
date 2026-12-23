"""Run single-node MPI jobs through the shared SSH job supervisor."""

from ...mpi import buildMPIBatchScript, prependBashPreamble
from ...utils import buildJobScript
from .ssh_exec import (
    _submitJobScript,
    cancelJob as cancelJob,
    downloadFile as downloadFile,
    downloadFileContents as downloadFileContents,
    findJobByName as findJobByName,
    getJobState as getJobState,
    getUsername as getUsername,
    pathStat as pathStat,
    pathType as pathType,
    queryMachineStatus as queryMachineStatus,
    remoteChmod as remoteChmod,
    remoteLs as remoteLs,
    remoteMkdir as remoteMkdir,
    remoteRun as remoteRun,
    resolveFilesystemPath as resolveFilesystemPath,
    uploadBytes as uploadBytes,
)
from .transport import getMachineConfiguration


def executeJob(machine: str, executable: str, arguments: list[str], nodes: int,
               ranks_per_node: int, gpus_per_rank: int, time: str, queue: str,
               account: str, job_run_dir: str, exclusive=True, allow_unsafe=False,
               name: str | None = None, *, pre_launch: str | None = None,
               post_launch: str | None = None) -> str:
    """Launch a single-node MPI job on machine and return the durable SSH job ID.

    executable and arguments are literal command words. nodes must be one and
    ranks_per_node is the positive MPI rank count. gpus_per_rank, time (seconds
    as a string), queue, account and exclusive are compatibility arguments.
    job_run_dir receives the log and must be sandboxed unless allow_unsafe.
    name is a stable submission key, or None for a new job. pre_launch and
    post_launch are optional Bash source run before and after the launcher.
    The site's preamble runs first, in the same shell as the launcher.
    """
    if "~" in executable:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    if type(nodes) is not int or nodes != 1:
        raise ValueError("SSH MPI execution requires nodes=1")
    if type(ranks_per_node) is not int or ranks_per_node < 1:
        raise ValueError("SSH MPI ranks_per_node must be a positive integer")
    target = getMachineConfiguration(machine)
    if target is None or target.mpi_launcher is None:
        raise ValueError(f"Set mpi_launcher for SSH machine {machine!r}")

    launch = [target.mpi_launcher, "-n", str(ranks_per_node), executable, *arguments]
    script = prependBashPreamble(buildJobScript(launch, pre_launch, post_launch), target.mpi_preamble)
    return _submitJobScript(machine, script, job_run_dir, allow_unsafe=allow_unsafe, name=name)


def executeBatchJobCompat(machine: str, script_body: str, nodes: int, ranks_per_node: int,
                          gpus_per_rank: int, time: str, queue: str, account: str,
                          job_run_dir: str, exclusive=True, allow_unsafe=False,
                          name: str | None = None) -> str:
    """Submit a Bash script with MPI environment setup and return its SSH job ID.

    machine selects the host. script_body chooses the rank count and may use
    <MPIEXEC> as a command word. nodes must be one. ranks_per_node,
    gpus_per_rank, time (seconds as a string), queue, account and exclusive
    are compatibility arguments. job_run_dir receives the log and must be
    sandboxed unless allow_unsafe. name is a stable submission key, or None
    for a new job.
    """
    if type(nodes) is not int or nodes != 1:
        raise ValueError("SSH MPI execution requires nodes=1")
    target = getMachineConfiguration(machine)
    if target is None or target.mpi_launcher is None:
        raise ValueError(f"Set mpi_launcher for SSH machine {machine!r}")
    script = buildMPIBatchScript(script_body, target.mpi_launcher, target.mpi_preamble)
    return _submitJobScript(machine, script, job_run_dir, allow_unsafe=allow_unsafe, name=name)
