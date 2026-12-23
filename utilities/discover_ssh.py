"""Generate an SSH site definition from a hostname or IP address."""

import argparse
from ipaddress import IPv6Address
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from amscjobmanager.api_implementations.ssh.configuration import SSHMachineConfiguration, SSHSiteConfiguration
from amscjobmanager.manager_config import readManagerConfigFile
from amscjobmanager.site_configuration import (
    GLOBUS_ALIASES_FILENAME, SiteConfiguration, getPackagedSiteConfigurations, loadSiteConfigurations,
)


def main(argv: list[str] | None = None) -> int:
    """Generate and save an SSH site file using argv or the process arguments.

    argv supplies the CLI arguments without the program name. Read the
    manager config to locate the site directory. Offer to run live tests
    after saving. Return the first failing test's exit code, 1 if the user
    declines an update, or 0 when the file is saved and any tests pass.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="Version-2 manager configuration file")
    parser.add_argument("host", help="SSH hostname or IP address")
    parser.add_argument("--machine", help="Machine name used in workflows (default: host in lowercase)")
    parser.add_argument("--port", type=int, default=22, help="SSH port (default: 22)")
    parser.add_argument("--site-name", help="Site filename stem (defaults to ssh- plus a filename-safe machine name)")
    parser.add_argument("--job-state-directory", help="Absolute remote directory for direct SSH job records")
    parser.add_argument("--mpi-launcher", help="Enable ssh_mpi with a remote executable name or absolute path")
    preamble_options = parser.add_mutually_exclusive_group()
    preamble_options.add_argument("--mpi-preamble", help="Bash setup snippet for remote MPI jobs")
    preamble_options.add_argument("--mpi-preamble-file", type=Path, help="Local file containing Bash setup for remote MPI jobs")
    args = parser.parse_args(argv)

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
            if args.mpi_launcher is None:
                target.mpi_launcher = machines[key].mpi_launcher
            if preamble is None:
                target.mpi_preamble = machines[key].mpi_preamble
        machines[key] = target
    if args.mpi_launcher is not None:
        target.routes = target.routes | {"ssh_mpi"}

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

    # Test the saved configuration using the same interpreter and terminal.
    compute = "ssh_exec" in target.routes and target.job_state_directory is not None
    mpi = args.mpi_launcher is not None and target.job_state_directory is not None
    test_kinds = ["filesystem"]
    if compute:
        test_kinds.append("ssh_exec")
    if mpi:
        test_kinds.append("ssh_mpi")
    if target.job_state_directory is None:
        print("This test only checks SSH filesystem functionality. Supply --job-state-directory "
              "to enable remote job execution without Slurm on this machine.")
    if not mpi:
        print("To include the SSH MPI live test, supply --mpi-launcher and configure a job state directory.")
    try:
        answer = input(f"Run live tests on {machine} ({', '.join(test_kinds)})? [y/N] ").strip().lower()
    except EOFError:
        answer = ""
    if answer not in {"y", "yes"}:
        return 0

    tests = Path(__file__).resolve().parents[1] / "test" / "live" / "ssh"
    route = "ssh_exec" if "ssh_exec" in target.routes else sorted(target.routes)[0]
    command = [sys.executable, str(tests / "test_ssh_filesystem_live.py"), str(args.config), machine,
               "--api-impl", route]
    if compute:
        command.append("--with-compute")
    if mpi:
        command.append("--with-mpi")
    return subprocess.run(command, check=False).returncode


if __name__ == "__main__":
    raise SystemExit(main())
