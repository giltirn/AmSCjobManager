"""Run local jobs with the configured MPI launcher."""

from ... import local_api
from ...local_api import resolveFilesystemPath
from ...mpi import buildMPIBatchScript, prependBashPreamble


def executeJob(machine: str, executable: str, arguments: list[str], nodes: int,
               ranks_per_node: int, gpus_per_rank: int, time: str, queue: str,
               account: str, job_run_dir: str, exclusive=True, allow_unsafe=False,
               name: str | None = None, *, pre_launch: str | None = None,
               post_launch: str | None = None) -> str:
    """Launch executable through MPI, including for one rank, and return the job ID.

    Pass literal arguments to executable on one node, with ranks_per_node
    setting the positive rank count. gpus_per_rank, time (seconds as a string),
    queue, account, and exclusive are accepted for API compatibility.
    machine selects the sandbox for job_run_dir. allow_unsafe bypasses its
    sandbox checks, and name labels the job. pre_launch and post_launch are
    optional Bash hooks. The configured MPI preamble runs before both hooks.
    """
    if '~' in job_run_dir or '~' in executable:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    if type(nodes) is not int or nodes != 1:
        raise ValueError('Local execution requires nodes=1')
    if type(ranks_per_node) is not int or ranks_per_node < 1:
        raise ValueError('Local ranks_per_node must be a positive integer')
    launcher = local_api.getMPILauncher()
    if launcher is None:
        raise ValueError('MPI execution requires mpi_launcher in the local.json site definition')
    command = [launcher, '-n', str(ranks_per_node), executable, *arguments]
    pre_launch = prependBashPreamble(pre_launch or '', local_api.getMPIPreamble()) or None
    return local_api.executeCommand(command, job_run_dir, allow_unsafe=allow_unsafe, name=name,
                                    pre_launch=pre_launch, post_launch=post_launch, machine=machine)


def executeBatchJobCompat(machine: str, script_body: str, nodes: int, ranks_per_node: int,
                          gpus_per_rank: int, time: str, queue: str, account: str,
                          job_run_dir: str, exclusive=True, allow_unsafe=False,
                          name: str | None = None) -> str:
    """Submit an MPI batch script after expanding <MPIEXEC> and return the local job ID.

    script_body may use <MPIEXEC> as an unquoted command word. nodes must
    equal one, and the script chooses its own rank count. The configured
    MPI preamble runs before the script body. ranks_per_node,
    gpus_per_rank, time (seconds as a string), queue, account, and exclusive
    are accepted for API compatibility. machine selects the sandbox for
    job_run_dir. allow_unsafe bypasses the sandbox checks, and name labels the job.
    """
    if type(nodes) is not int or nodes != 1:
        raise ValueError('Local execution requires nodes=1')
    launcher = local_api.getMPILauncher()
    if launcher is None:
        raise ValueError('MPI execution requires mpi_launcher in the local.json site definition')
    script_body = buildMPIBatchScript(script_body, launcher, local_api.getMPIPreamble())
    return local_api.executeJobScript(script_body, job_run_dir, allow_unsafe, name=name, machine=machine)
