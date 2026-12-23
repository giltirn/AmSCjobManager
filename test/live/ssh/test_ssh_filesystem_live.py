"""Exercise SSH command execution and filesystem operations using a configured target."""

import argparse
from io import BytesIO
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from uuid import uuid4

from amscjobmanager import api_general as api
from amscjobmanager.globals import getSandboxDirs
from amscjobmanager.manager_config import setupManager


def main() -> None:
    """Read a config and target, verify SSH I/O, and retain the remote test directory."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="Manager configuration JSON")
    parser.add_argument("machine", type=str.lower, help="Configured SSH machine name")
    parser.add_argument("--api-impl", default="ssh_exec", choices=("ssh_exec", "ssh_mpi", "ssh_slurm"),
                        help="SSH filesystem route to exercise")
    parser.add_argument("--with-compute", action="store_true",
                        help="Run the ssh_exec job tests on the same connection after the filesystem test")
    parser.add_argument("--with-mpi", action="store_true",
                        help="Run the ssh_mpi job tests on the same connection after the filesystem test")
    args = parser.parse_args()
    setupManager(args.config)

    runFilesystemTest(args.machine, args.api_impl)
    if args.with_compute:
        from test_ssh_exec_live import runComputeTest

        runComputeTest(args.machine, reconnect=False)
    if args.with_mpi:
        from test_ssh_mpi_live import runMPITest

        runMPITest(args.machine)


def runFilesystemTest(machine: str, api_impl: str) -> None:
    """Check SSH I/O on machine and route api_impl, retaining the remote test files."""
    # SSH_CONNECTION confirms that the shell command ran in an SSH session.
    connection = api.remoteRun(machine, 'printf "%s" "$SSH_CONNECTION"', api_impl=api_impl)
    if len(connection.split()) != 4:
        raise RuntimeError("Expected an SSH session environment")
    roots = getSandboxDirs(machine).get(machine, [])
    if not roots:
        raise ValueError(f"Configure a sandbox for machine {machine!r}")
    directory = PurePosixPath(roots[0]) / f"amsc-ssh-test-{uuid4().hex}"
    api.remoteMkdir(machine, str(directory), api_impl=api_impl)
    print(f"Remote artifacts retained at {machine}:{directory}", flush=True)

    # Verify binary transfer, metadata, chmod and listing through the public API.
    filename = str(directory / "payload with spaces.bin")
    payload = b"SSH filesystem test\x00\xff\n"
    api.uploadBytes(machine, filename, BytesIO(payload), api_impl=api_impl)
    api.remoteChmod(machine, filename, "600", api_impl=api_impl)
    assert api.pathStat(machine, filename, api_impl=api_impl)["permissions"] == "0600"
    assert filename in api.remoteLs(machine, str(directory), api_impl=api_impl)
    with TemporaryDirectory() as local:
        output = api.downloadFile(machine, str(Path(local) / "download.bin"), filename, api_impl=api_impl)
        assert Path(output).read_bytes() == payload
    print("PASS: SSH commands, sandboxed directories, metadata and binary upload/download")


if __name__ == "__main__":
    main()
