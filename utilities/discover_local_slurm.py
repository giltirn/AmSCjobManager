"""Probe the local Slurm controller and write an opt-in site configuration."""

import argparse
import os
from pathlib import Path
import tempfile

from amscjobmanager.api_implementations.local_slurm import discoverQueueNames, probeQueue, queryMachineStatus
from amscjobmanager.api_implementations.local_slurm.configuration import LocalSlurmSiteConfiguration
from amscjobmanager.manager_config import readManagerConfigFile
from amscjobmanager.site_configuration import SiteConfiguration


def main(argv: list[str] | None = None) -> int:
    """Probe Slurm and write a validated site file using argv, or the process arguments.

    Return 0 on success or 1 if the user declines to replace the existing output.
    Submit and cancel one held job per candidate queue, then save passing names.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path,
                        help="Version-2 manager configuration file (relative to the current directory unless absolute)")
    parser.add_argument("machine", help="Machine name used in workflows")
    parser.add_argument("queue_map", choices=("qos", "partition"), help="Slurm option used for workflow queues")
    parser.add_argument("--account", default="", help="Account used by probe jobs (default scheduler account)")
    parser.add_argument("--constraint", help="Slurm node features to use in probe jobs and save for workflow jobs")
    parser.add_argument("--queue", action="append", default=[],
                        help="Also probe this queue name; repeat to add more candidates")
    parser.add_argument("--site-name", default="local-slurm", help="Site filename stem (default local-slurm)")
    args = parser.parse_args(argv)

    try:
        config = readManagerConfigFile(args.config)
    except FileNotFoundError:
        parser.error(f"Manager configuration file not found: {args.config.absolute()}. "
                     "Pass the path to an existing version-2 manager configuration.")
    except OSError as exc:
        parser.error(f"Cannot read manager configuration {str(args.config)!r}: {exc.strerror or exc}")
    if config.site_configuration_directory is None:
        parser.error("Set site_configuration_directory in the manager configuration")
    try:
        payload = LocalSlurmSiteConfiguration(api_implementation="local_slurm", machine=args.machine,
                                             queue_map=args.queue_map, queues=[], constraint=args.constraint)
        definition = SiteConfiguration(schema_version=2, name=args.site_name, configuration=payload)
    except ValueError as exc:
        parser.error(str(exc))
    if definition.name == "local":
        parser.error("The site name 'local' is reserved for the exec and MPI configuration")

    # Confirm replacement before submitting probes and retain configured Globus routes.
    output = Path(config.site_configuration_directory) / f"{definition.name}.json"
    if output.exists():
        try:
            existing = SiteConfiguration.fromFile(output)
        except (ValueError, OSError) as exc:
            parser.error(f"Cannot read existing site definition {output}: {exc}. "
                         "Move it aside or use a different --site-name.")
        if isinstance(existing.configuration, LocalSlurmSiteConfiguration):
            payload.globus_filesystems = existing.configuration.globus_filesystems
            if args.constraint is None:
                payload.constraint = existing.configuration.constraint
        try:
            answer = input(f"Replace {output}? [y/N] ").strip().lower()
        except EOFError:
            answer = ""
        if answer not in {"y", "yes"}:
            return 1

    # Continue after individual rejections. A queue is usable only after both
    # its assignment and its cancellation have been observed.
    try:
        if not queryMachineStatus(args.machine):
            parser.error("The local Slurm controller is down")
        discovered = discoverQueueNames(args.machine, args.queue_map, args.account)
        candidates = list(dict.fromkeys([*discovered, *args.queue]))
    except RuntimeError as exc:
        parser.error(f"Slurm discovery failed: {exc}")
    print(f"Slurm {args.queue_map} candidates: {', '.join(candidates) or 'none'}")
    for queue in candidates:
        try:
            jobid = probeQueue(args.machine, args.queue_map, queue, args.account, constraint=payload.constraint)
        except RuntimeError as exc:
            print(f"{queue}: failed probe ({exc})")
        else:
            payload.queues.append(queue)
            print(f"{queue}: accepted and canceled job {jobid}")
    if not payload.queues:
        parser.error(f"No Slurm {args.queue_map} queues passed the setup test")
    print(f"Verified Slurm queues: {', '.join(payload.queues)}")

    # Publish a complete site file only after at least one probe succeeds.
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
