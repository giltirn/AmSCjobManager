"""Generate an SSH site definition from a hostname or IP address."""

import argparse
from ipaddress import IPv6Address
import os
from pathlib import Path
import re
from runpy import run_path
import subprocess
import sys
import tempfile

from amscjobmanager.api_implementations.ssh.configuration import SSHMachineConfiguration, SSHSiteConfiguration
from amscjobmanager.api_implementations.slurm import SlurmSettings
from amscjobmanager.manager_config import readManagerConfigFile
from amscjobmanager.site_configuration import (
    GLOBUS_ALIASES_FILENAME, SiteConfiguration, getPackagedSiteConfigurations, loadSiteConfigurations,
)


def main(argv: list[str] | None = None) -> int:
    """Generate and save an SSH site file using argv or the process arguments.

    argv supplies the CLI arguments without the program name. Read the
    manager config to locate the site directory. Ask before running any live
    probes or tests. Return the first failing test's exit code, 1 if the user
    declines an update, or 0 when the file is saved and any tests pass.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="Version-2 manager configuration file")
    parser.add_argument("host", help="SSH hostname or IP address")
    parser.add_argument("--machine", help="Machine name used in workflows (default: host in lowercase)")
    parser.add_argument("--port", type=int, default=22, help="SSH port (default: 22)")
    parser.add_argument("--site-name", help="Site filename stem (defaults to ssh- plus a filename-safe machine name)")
    parser.add_argument("--job-state-directory", help="Absolute remote directory for direct SSH job records")
    parser.add_argument("--unique-host", action=argparse.BooleanOptionalAction, default=None,
                        help="Use PID supervision for a single fixed SSH host. Use --no-unique-host for shared-file supervision.")
    parser.add_argument("--mpi-launcher", help="Enable ssh_mpi with a remote executable name or absolute path")
    preamble_options = parser.add_mutually_exclusive_group()
    preamble_options.add_argument("--mpi-preamble", help="Bash setup snippet for remote MPI jobs")
    preamble_options.add_argument("--mpi-preamble-file", type=Path, help="Local file containing Bash setup for remote MPI jobs")
    parser.add_argument("--slurm-queue-map", choices=("partition", "qos"),
                        help="Enable SSH Slurm with the specified kind of queue")
    parser.add_argument("--slurm-queue", action="append", default=[], help="Additional Slurm queue to probe (repeatable)")
    parser.add_argument("--slurm-account", default="", help="Account used by the held Slurm probe jobs")
    parser.add_argument("--slurm-constraint", help="Node feature constraint for Slurm probe jobs and workflows")
    args = parser.parse_args(argv)
    if args.slurm_queue_map is None and (args.slurm_queue or args.slurm_account or args.slurm_constraint is not None):
        parser.error("Supply --slurm-queue-map to probe Slurm queues")

    # Derive a usable machine name and filename from a bare address.
    host = args.host
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    if not host or any(char.isspace() or char in "/@[]" for char in host):
        parser.error("Supply a hostname or IP address without a username or URL scheme")
    if ":" in host:
        try:
            IPv6Address(host)
        except ValueError:
            parser.error("Use --port to supply the SSH port separately from the address")
    machine = (host if args.machine is None else args.machine).strip().lower()
    if machine in {"", "local"}:
        parser.error("Choose a nonempty --machine name other than 'local'")
    site_name = args.site_name
    if site_name is None:
        site_name = "ssh-" + re.sub(r"[^a-z0-9_-]+", "-", machine).strip("-")
    if f"{site_name}.json" == GLOBUS_ALIASES_FILENAME or site_name in getPackagedSiteConfigurations():
        parser.error(f"{site_name!r} is reserved. Choose a different --site-name")
    try:
        preamble = args.mpi_preamble
        if args.mpi_preamble_file is not None:
            preamble = args.mpi_preamble_file.read_text(encoding="utf-8")
        target = SSHMachineConfiguration(host=host, port=args.port, job_state_directory=args.job_state_directory,
                                         supervisor_strategy="pid" if args.unique_host else "file",
                                         mpi_launcher=args.mpi_launcher, mpi_preamble=preamble)
        payload = SSHSiteConfiguration(api_implementation="ssh", machines={machine: target})
        definition = SiteConfiguration(schema_version=2, name=site_name, configuration=payload)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))

    # Load existing definitions to avoid duplicate SSH routes or replacing another backend.
    try:
        config = readManagerConfigFile(args.config)
    except Exception as exc:
        parser.error(str(exc))
    if config.site_configuration_directory is None:
        parser.error("Set site_configuration_directory in the manager configuration")
    directory = Path(config.site_configuration_directory)
    try:
        sites = loadSiteConfigurations(directory)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    output = directory / f"{definition.name}.json"
    existing = sites.get(definition.name)
    if existing is not None and not isinstance(existing.configuration, SSHSiteConfiguration):
        parser.error(f"{output} belongs to a different backend. Choose a different --site-name")
    for name, site in sites.items():
        if name != definition.name and isinstance(site.configuration, SSHSiteConfiguration):
            if any(key.lower() == machine for key in site.configuration.machines):
                parser.error(f"Machine {machine!r} already has an SSH definition in {name}.json")

    if existing is not None:
        try:
            answer = input(f"Update {output}? [y/N] ").strip().lower()
        except EOFError:
            answer = ""
        if answer not in {"y", "yes"}:
            return 1
        # Preserve the other machines, routes, and site-level Globus settings.
        definition = existing
        machines = definition.configuration.machines
        key = next((key for key in machines if key.lower() == machine), machine)
        if key in machines:
            target.routes = machines[key].routes
            if args.job_state_directory is None:
                target.job_state_directory = machines[key].job_state_directory
            if args.unique_host is None:
                target.supervisor_strategy = machines[key].supervisor_strategy
            if args.mpi_launcher is None:
                target.mpi_launcher = machines[key].mpi_launcher
            if preamble is None:
                target.mpi_preamble = machines[key].mpi_preamble
            target.slurm = machines[key].slurm
        machines[key] = target
    if args.mpi_launcher is not None:
        target.routes = target.routes | {"ssh_mpi"}
    slurm = args.slurm_queue_map is not None
    if slurm:
        previous = target.slurm
        constraint = args.slurm_constraint
        if constraint is None and previous is not None:
            constraint = previous.constraint
        queues = args.slurm_queue
        if previous is not None and previous.queue_map == args.slurm_queue_map and previous.constraint == constraint:
            queues = list(dict.fromkeys([*previous.queues, *queues]))
        try:
            target.slurm = SlurmSettings(queue_map=args.slurm_queue_map, queues=queues, constraint=constraint)
        except ValueError as exc:
            parser.error(str(exc))
        target.routes = target.routes | {"ssh_slurm"}

    # Obtain consent before connecting or submitting held Slurm jobs.
    compute = "ssh_exec" in target.routes and target.job_state_directory is not None
    mpi = args.mpi_launcher is not None and target.job_state_directory is not None
    test_kinds = ["filesystem"]
    if compute:
        test_kinds.append("ssh_exec")
    if mpi:
        test_kinds.append("ssh_mpi")
    if slurm:
        test_kinds.append("ssh_slurm queue probes")
    if target.job_state_directory is None:
        print("Supply --job-state-directory to enable and test direct SSH job execution.")
    if not mpi:
        print("To include the SSH MPI live test, supply --mpi-launcher and configure a job state directory.")
    try:
        answer = input(f"Run live tests on {machine} ({', '.join(test_kinds)})? [y/N] ").strip().lower()
    except EOFError:
        answer = ""
    run_tests = answer in {"y", "yes"}

    if run_tests and slurm:
        from amscjobmanager.api_implementations.ssh import ssh_slurm
        from amscjobmanager.api_implementations.ssh.transport import initializeSSH

        # Record only passing queues when the user opts into live discovery.
        settings = target.slurm
        try:
            initializeSSH({machine: target}, {key.lower(): value for key, value in config.implementations.ssh.items()})
            settings.queues = ssh_slurm.probeQueues(machine, settings.queue_map, account=args.slurm_account,
                                                   extra_queues=settings.queues, constraint=settings.constraint)
        except (RuntimeError, ValueError) as exc:
            parser.error(f"SSH Slurm discovery failed: {exc}")

    # Publish a complete file and avoid overwriting a newly created definition.
    temporary = None
    try:
        directory.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=directory,
                                         prefix=".ssh-", suffix=".tmp", delete=False) as handle:
            temporary = Path(handle.name)
            handle.write(definition.model_dump_json(indent=2) + "\n")
        if existing is None:
            os.link(temporary, output)
        else:
            os.replace(temporary, output)
    except OSError as exc:
        parser.error(f"Cannot write SSH site definition {output}: {exc}")
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    print(f"SSH site definition: {output}")
    print(f"Machine: {machine}")

    if not run_tests:
        return 0

    tests = Path(__file__).resolve().parents[1] / "test" / "live" / "ssh"
    route = "ssh_exec" if "ssh_exec" in target.routes else sorted(target.routes)[0]
    if slurm:
        # The queue probes already initialized SSH and authenticated. Register
        # this machine's sandbox without reinitializing its connection.
        from amscjobmanager.globals import addSandboxDirs

        addSandboxDirs({machine: paths for key, paths in config.sandbox_directories.items() if key.lower() == machine})
        run_path(str(tests / "test_ssh_filesystem_live.py"))["runFilesystemTest"](machine, route)
        if compute:
            run_path(str(tests / "test_ssh_exec_live.py"))["runComputeTest"](machine, reconnect=False)
        if mpi:
            run_path(str(tests / "test_ssh_mpi_live.py"))["runMPITest"](machine)
        return 0

    command = [sys.executable, str(tests / "test_ssh_filesystem_live.py"), str(args.config), machine,
               "--api-impl", route]
    if compute:
        command.append("--with-compute")
    if mpi:
        command.append("--with-mpi")
    return subprocess.run(command, check=False).returncode


if __name__ == "__main__":
    raise SystemExit(main())
