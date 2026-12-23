"""Exercise direct compute, reconnect, and cancellation on a configured SSH host."""

import argparse
from pathlib import Path, PurePosixPath
import time
from uuid import uuid4

from amscjobmanager import api_general as api
from amscjobmanager.api_implementations.ssh.transport import closeConnections
from amscjobmanager.globals import getSandboxDirs
from amscjobmanager.job_state import TERMINAL_JOB_STATES
from amscjobmanager.manager_config import setupManager


def main() -> None:
    """Use the supplied config and SSH machine, retaining remote files and job records."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="Manager configuration JSON")
    parser.add_argument("machine", type=str.lower, help="SSH machine with ssh_exec and job_state_directory")
    args = parser.parse_args()
    setupManager(args.config)
    runComputeTest(args.machine, reconnect=True)


def runComputeTest(machine: str, *, reconnect: bool) -> None:
    """Test the configured SSH machine and retain remote files and job records.

    machine is the lowercase route target. reconnect deliberately drops the
    connection after submission to test recovery over a fresh connection.
    Return None on success.
    """
    route = "ssh_exec"
    if not api.supportsOperation(machine, route, "executeJob"):
        raise ValueError(f"Enable ssh_exec and set job_state_directory on {machine!r}")
    roots = getSandboxDirs(machine).get(machine, [])
    if not roots:
        raise ValueError(f"Configure a sandbox for {machine!r}")

    name = f"amsc-ssh-exec-test-{uuid4().hex}"
    directory = str(PurePosixPath(roots[0]) / name)
    api.remoteMkdir(machine, directory, api_impl=route)
    print(f"Retaining SSH job artifacts in {machine}:{directory}", flush=True)

    # Recover by name and replay submission to check that it returns the same
    # ID. The standalone test also checks recovery over a fresh connection.
    # Use a payload larger than the Linux limit for one command argument.
    script = "#" + " " * 150_000 + "\nprintf 'once\\n' >> result\nsleep 3\nexit 7\n"
    jobid = api.executeBatchJobCompat(machine, script, 1, 1, 0, "60", "", "", directory,
                                      name=name, api_impl=route)
    if reconnect:
        closeConnections()
    try:
        if api.findJobByName(machine, name, api_impl=route) != jobid:
            raise RuntimeError("Could not recover the accepted job by name")
        if api.executeBatchJobCompat(machine, script, 1, 1, 0, "60", "", "", directory,
                                     name=name, api_impl=route) != jobid:
            raise RuntimeError("Retry returned a different job ID")
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            state = api.getJobState(machine, jobid, api_impl=route)
            if state["state"] in TERMINAL_JOB_STATES:
                break
            time.sleep(.25)
        else:
            raise TimeoutError("SSH job did not reach a terminal state")
        if state["state"] != "failed" or state.get("exit_code") != 7 or "exit_timestamp" not in state:
            raise RuntimeError(f"Unexpected SSH job exit details: {state}")
        if api.downloadFileContents(machine, f"{directory}/result", api_impl=route) != "once\n":
            raise RuntimeError("SSH job did not run exactly once")
    finally:
        api.cancelJob(machine, jobid, api_impl=route)

    # Cancel a command that would otherwise run much longer than the test.
    jobid = api.executeJob(machine, "/bin/sleep", ["60"], 1, 1, 0, "60", "", "", directory,
                           api_impl=route)
    api.cancelJob(machine, jobid, api_impl=route)
    if api.getJobState(machine, jobid, api_impl=route)["state"] != "canceled":
        raise RuntimeError("SSH job did not cancel")
    recovery = "SSH job recovery after disconnect" if reconnect else "SSH job lookup"
    print(f"PASS: {recovery}, exactly-once launch, exit details, and cancellation")


if __name__ == "__main__":
    main()
