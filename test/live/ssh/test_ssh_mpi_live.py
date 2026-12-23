"""Exercise SSH MPI ranks, batch launch, and cancellation on a configured host."""

import argparse
from pathlib import Path, PurePosixPath
import shlex
import time
from uuid import uuid4

from amscjobmanager import api_general as api
from amscjobmanager.globals import getSandboxDirs
from amscjobmanager.job_state import TERMINAL_JOB_STATES
from amscjobmanager.manager_config import setupManager


def runMPITest(machine: str) -> None:
    """Run SSH MPI checks on a configured lowercase machine and retain artifacts."""
    route = "ssh_mpi"
    if not api.supportsOperation(machine, route, "executeJob"):
        raise ValueError(f"Enable ssh_mpi and configure mpi_launcher and job_state_directory on {machine!r}")
    roots = getSandboxDirs(machine).get(machine, [])
    if not roots:
        raise ValueError(f"Configure a sandbox for {machine!r}")
    working = str(PurePosixPath(roots[0]) / f"amsc-ssh-mpi-{uuid4().hex}")
    api.remoteMkdir(machine, working, api_impl=route)
    print(f"Retaining SSH MPI test artifacts in {machine}:{working}", flush=True)

    # Open MPI and PMI-based launchers expose a rank in these variables.
    rank = 'rank=${OMPI_COMM_WORLD_RANK:-${PMI_RANK:-${PMIX_RANK:?Missing MPI rank}}}'
    payload = rank + '\nprintf "%s\\n" "$rank"'
    for ranks, batch in ((1, False), (2, False), (2, True)):
        if batch:
            script = '<MPIEXEC> -n 2 /bin/bash -c ' + shlex.quote(payload)
            jobid = api.executeBatchJobCompat(machine, script, 1, 1, 0, "60", "", "", working, api_impl=route)
        else:
            jobid = api.executeJob(machine, "/bin/bash", ["-c", payload], 1, ranks, 0, "60", "", "", working,
                                   api_impl=route)
        try:
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                state = api.getJobState(machine, jobid, api_impl=route)
                if state["state"] in TERMINAL_JOB_STATES:
                    break
                time.sleep(.25)
            else:
                raise TimeoutError("SSH MPI job did not finish")
            output = api.downloadFileContents(machine, f"{working}/run.{jobid}.log", api_impl=route)
            if state.get("exit_code") != 0 or sorted(line for line in output.splitlines() if line.isdecimal()) != [
                str(index) for index in range(ranks)
            ]:
                raise RuntimeError(f"Unexpected SSH MPI result {state}: {output}")
        finally:
            api.cancelJob(machine, jobid, api_impl=route)

    # Record each rank's PID before it sleeps so cancellation can check each process.
    payload = rank + '\nprintf "%s\\n" "$$" > "rank-$rank.pid"\nexec /bin/sleep 45'
    jobid = api.executeJob(machine, "/bin/bash", ["-c", payload], 1, 2, 0, "60", "", "", working, api_impl=route)
    try:
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            paths = api.remoteLs(machine, working, api_impl=route)
            if all(f"{working}/rank-{index}.pid" in paths for index in range(2)):
                break
            time.sleep(.25)
        else:
            raise TimeoutError("SSH MPI ranks did not start")
    finally:
        api.cancelJob(machine, jobid, api_impl=route)
    if api.getJobState(machine, jobid, api_impl=route)["state"] != "canceled":
        raise RuntimeError("SSH MPI job was not canceled")
    remaining = api.remoteRun(
        machine, f"""cd -- {shlex.quote(working)}
for file in rank-*.pid; do
    read -r pid < "$file"
    if [[ $pid =~ ^[0-9]+$ ]] && read -r stat < "/proc/$pid/stat" 2>/dev/null; then
        [[ ${{stat##*) }} == "Z "* ]] || printf '%s\\n' "$pid"
    fi
done""", api_impl=route,
    )
    if remaining.strip():
        raise RuntimeError(f"SSH MPI ranks were still live after cancellation: {remaining.strip()}")
    print("PASS: SSH MPI one-rank and two-rank execution, batch launcher substitution, and rank cancellation")


def main() -> None:
    """Load a manager config and run the live SSH MPI test on its named machine."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="Manager configuration JSON")
    parser.add_argument("machine", type=str.lower, help="SSH machine configured for ssh_mpi")
    args = parser.parse_args()
    setupManager(args.config)
    runMPITest(args.machine)


if __name__ == "__main__":
    main()
