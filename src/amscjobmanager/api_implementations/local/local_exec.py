"""Run local jobs directly on the manager host."""

from ... import local_api
from ...local_api import resolveFilesystemPath


def executeJob(machine: str, executable: str, arguments: list[str], nodes: int,
               ranks_per_node: int, gpus_per_rank: int, time: str, queue: str,
               account: str, job_run_dir: str, exclusive=True, allow_unsafe=False,
               name: str | None = None, *, pre_launch: str | None = None,
               post_launch: str | None = None) -> str:
    """Run a local executable directly and return the local job ID.

    machine selects the sandbox. executable and arguments are the command and
    its literal arguments. nodes and ranks_per_node must each equal one.
    gpus_per_rank, time (seconds as a string), queue, account, and exclusive
    are accepted for API compatibility. job_run_dir holds the job files, and
    allow_unsafe bypasses its sandbox check. name labels the job. pre_launch
    and post_launch are optional Bash hooks.
    """
    if '~' in job_run_dir or '~' in executable:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    if type(nodes) is not int or nodes != 1:
        raise ValueError('Local execution requires nodes=1')
    if type(ranks_per_node) is not int or ranks_per_node < 1:
        raise ValueError('Local ranks_per_node must be a positive integer')
    if ranks_per_node != 1:
        raise ValueError('Direct local execution requires exactly one rank')
    return local_api.executeCommand([executable, *arguments], job_run_dir, allow_unsafe=allow_unsafe,
                                    name=name, pre_launch=pre_launch, post_launch=post_launch, machine=machine)


def executeBatchJobCompat(machine: str, script_body: str, nodes: int, ranks_per_node: int,
                          gpus_per_rank: int, time: str, queue: str, account: str,
                          job_run_dir: str, exclusive=True, allow_unsafe=False,
                          name: str | None = None) -> str:
    """Run script_body directly on the manager host and return the local job ID.

    machine selects the sandbox for job_run_dir. allow_unsafe bypasses the
    sandbox checks, and name labels the job. nodes and ranks_per_node must
    each equal one. gpus_per_rank, time (seconds as a string), queue, account,
    and exclusive are accepted for API compatibility.
    """
    if type(nodes) is not int or nodes != 1:
        raise ValueError('Local execution requires nodes=1')
    if type(ranks_per_node) is not int or ranks_per_node != 1:
        raise ValueError('Direct local execution requires exactly one rank')
    return local_api.executeJobScript(script_body, job_run_dir, allow_unsafe, name=name, machine=machine)
