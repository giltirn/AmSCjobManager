"""Find a local MPI launcher and write its user site definition."""

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from amscjobmanager.api_implementations.local.configuration import LocalSiteConfiguration
from amscjobmanager.manager_config import readManagerConfigFile
from amscjobmanager.site_configuration import SiteConfiguration


def main(argv: list[str] | None = None) -> int:
    """Select a launcher using argv or command-line arguments and return zero on success."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="Version-2 manager configuration file")
    parser.add_argument("--launcher", help="Executable name or absolute path")
    parser.add_argument("--smoke-test", action="store_true", help="Verify that two local ranks launch before saving")
    args = parser.parse_args(argv)
    config = readManagerConfigFile(args.config)
    if config.site_configuration_directory is None:
        parser.error("Set site_configuration_directory in the manager configuration")
    output = Path(config.site_configuration_directory) / "local.json"

    # Check the available executables and ask for a choice when both are present.
    candidates = [path for name in ("mpiexec", "mpirun") if (path := shutil.which(name))]
    launcher = args.launcher
    if launcher is None:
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
        payload = LocalSiteConfiguration(api_implementation="local", mpi_launcher=launcher)
    except ValueError as exc:
        parser.error(str(exc))
    if shutil.which(payload.mpi_launcher) is None:
        parser.error(f"Launcher is not executable: {payload.mpi_launcher}")

    if output.exists():
        try:
            answer = input(f"Replace {output}? [y/N] ").strip().lower()
        except EOFError:
            answer = ""
        if answer not in {"y", "yes"}:
            return 1

    # Run an optional local two-process probe before creating or replacing a file.
    if args.smoke_test:
        marker = "amscjobmanager-mpi-rank"
        try:
            result = subprocess.run([payload.mpi_launcher, "-n", "2", sys.executable, "-c", f"print({marker!r})"],
                                    capture_output=True, text=True, timeout=30, check=True)
        except (OSError, subprocess.SubprocessError) as exc:
            parser.error(f"Two-rank MPI smoke test failed: {getattr(exc, 'stderr', None) or exc}")
        if result.stdout.splitlines().count(marker) != 2:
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
