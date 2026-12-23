"""Find a local MPI launcher and write its user site definition."""

import argparse
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile

from amscjobmanager.api_implementations.local.configuration import LocalSiteConfiguration
from amscjobmanager.manager_config import readManagerConfigFile
from amscjobmanager.mpi import prependBashPreamble
from amscjobmanager.site_configuration import SiteConfiguration


def main(argv: list[str] | None = None) -> int:
    """Select a launcher using argv or command-line arguments and return zero on success."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="Version-2 manager configuration file")
    parser.add_argument("--launcher", help="Executable name or absolute path")
    preamble_options = parser.add_mutually_exclusive_group()
    preamble_options.add_argument("--mpi-preamble", help="Bash setup snippet for local MPI jobs")
    preamble_options.add_argument("--mpi-preamble-file", type=Path, help="File containing Bash setup for local MPI jobs")
    parser.add_argument("--smoke-test", action="store_true", help="Verify that two local ranks launch before saving")
    args = parser.parse_args(argv)
    config = readManagerConfigFile(args.config)
    if config.site_configuration_directory is None:
        parser.error("Set site_configuration_directory in the manager configuration")
    output = Path(config.site_configuration_directory) / "local.json"

    # Identify launcher names in the job's Bash environment, including site setup.
    try:
        preamble = args.mpi_preamble
        if args.mpi_preamble_file is not None:
            preamble = args.mpi_preamble_file.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        parser.error(str(exc))
    launcher = args.launcher
    if launcher is None:
        probe = prependBashPreamble(
            'for name in mpiexec mpirun; do command -v "$name" >/dev/null && printf "MPI candidate: %s\\n" "$name"; done\n:',
            preamble,
        )
        try:
            result = subprocess.run(["/bin/bash", "-c", probe], capture_output=True, text=True, timeout=30, check=True)
        except (OSError, subprocess.SubprocessError) as exc:
            parser.error(f"MPI launcher discovery failed: {getattr(exc, 'stderr', None) or exc}")
        candidates = [name for name in ("mpiexec", "mpirun") if f"MPI candidate: {name}" in result.stdout.splitlines()]
        if not candidates:
            parser.error("No mpiexec or mpirun was found on PATH")
        if len(candidates) == 1:
            launcher = candidates[0]
        else:
            for index, path in enumerate(candidates, start=1):
                print(f"{index}. {path}")
            try:
                index = int(input("Select a launcher: "))
                if not 1 <= index <= len(candidates):
                    raise ValueError("Invalid choice")
                launcher = candidates[index - 1]
            except (ValueError, EOFError):
                parser.error("Select a listed launcher or supply --launcher")
    try:
        payload = LocalSiteConfiguration(api_implementation="local", mpi_launcher=launcher, mpi_preamble=preamble)
    except ValueError as exc:
        parser.error(str(exc))
    if output.exists():
        try:
            answer = input(f"Replace {output}? [y/N] ").strip().lower()
        except EOFError:
            answer = ""
        if answer not in {"y", "yes"}:
            return 1

    # Check resolution and run the optional two-rank probe in the initialized shell.
    quoted_launcher = shlex.quote(payload.mpi_launcher)
    probe = f"command -v -- {quoted_launcher} >/dev/null || exit 127"
    marker = "amscjobmanager-mpi-rank"
    if args.smoke_test:
        probe += "\n" + shlex.join([payload.mpi_launcher, "-n", "2", sys.executable, "-c", f"print({marker!r})"])
    try:
        result = subprocess.run(["/bin/bash", "-c", prependBashPreamble(probe, preamble)],
                                capture_output=True, text=True, timeout=30, check=True)
    except (OSError, subprocess.SubprocessError) as exc:
        parser.error(f"MPI launcher check for {payload.mpi_launcher!r} failed: {getattr(exc, 'stderr', None) or exc}")
    if args.smoke_test and result.stdout.splitlines().count(marker) != 2:
        parser.error("MPI smoke test did not report two processes")

    definition = SiteConfiguration(schema_version=2, name="local", configuration=payload)
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=output.parent,
                                         prefix=".local-", suffix=".tmp", delete=False) as handle:
            temporary = Path(handle.name)
            handle.write(definition.model_dump_json(indent=2) + "\n")
        os.replace(temporary, output)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    print(f"Local site definition: {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
