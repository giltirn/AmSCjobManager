"""Probe the local Slurm controller and write an opt-in site configuration."""

import argparse
import os
from pathlib import Path
import subprocess
import tempfile

from amscjobmanager.api_implementations.local_slurm import getMachineQueues, queryMachineStatus
from amscjobmanager.api_implementations.local_slurm.configuration import LocalSlurmSiteConfiguration
from amscjobmanager.manager_config import readManagerConfigFile
from amscjobmanager.site_configuration import SiteConfiguration


def main(argv: list[str] | None = None) -> int:
    """Probe Slurm and write a validated site file using argv, or the process arguments.

    Return 0 on success or 1 if the user declines to replace the existing output.
    The probes only read scheduler and accounting state.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="Version-2 manager configuration file")
    parser.add_argument("machine", help="Machine name used in workflows")
    parser.add_argument("--site-name", default="local-slurm", help="Site filename stem (default local-slurm)")
    args = parser.parse_args(argv)

    config = readManagerConfigFile(args.config)
    if config.site_configuration_directory is None:
        parser.error("Set site_configuration_directory in the manager configuration")
    try:
        payload = LocalSlurmSiteConfiguration(api_implementation="local_slurm", machine=args.machine)
        definition = SiteConfiguration(schema_version=2, name=args.site_name, configuration=payload)
    except ValueError as exc:
        parser.error(str(exc))
    if definition.name == "local":
        parser.error("The site name 'local' is reserved for the exec and MPI configuration")

    # Confirm that the local controller and persistent job history are reachable.
    try:
        if not queryMachineStatus(args.machine):
            parser.error("The local Slurm controller is down")
        queues = getMachineQueues(args.machine)
        subprocess.run(["sacct", "-nPX", "--format=JobIDRaw,State,ExitCode,End"], check=True,
                       capture_output=True, text=True, timeout=15)
    except (RuntimeError, OSError, subprocess.SubprocessError) as exc:
        parser.error(f"Slurm discovery failed: {getattr(exc, 'stderr', None) or exc}")
    print("Slurm partitions: " + ", ".join(f"{name} ({state})" for name, state in queues))
    print("Slurm accounting is accessible.")

    # Confirm replacement and publish a complete file in the configured site directory.
    output = Path(config.site_configuration_directory) / f"{definition.name}.json"
    if output.exists():
        existing = SiteConfiguration.fromFile(output)
        if isinstance(existing.configuration, LocalSlurmSiteConfiguration):
            payload.globus_filesystems = existing.configuration.globus_filesystems
        try:
            answer = input(f"Replace {output}? [y/N] ").strip().lower()
        except EOFError:
            answer = ""
        if answer not in {"y", "yes"}:
            return 1
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=output.parent,
                                         prefix=".local-slurm-", suffix=".tmp", delete=False) as handle:
            temporary = Path(handle.name)
            handle.write(definition.model_dump_json(indent=2) + "\n")
        os.replace(temporary, output)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    print(f"Local Slurm site definition: {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
