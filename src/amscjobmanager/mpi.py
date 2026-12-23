"""Shared MPI launcher configuration and Bash script preparation."""

from pathlib import PurePosixPath
import shlex
from typing import Annotated

from pydantic import AfterValidator, StringConstraints


def _validateLauncher(launcher: str) -> str:
    """Return a single executable name or absolute POSIX path."""
    if "\0" in launcher or "\n" in launcher or "\r" in launcher or (
        not PurePosixPath(launcher).is_absolute() and ("/" in launcher or any(char.isspace() for char in launcher))
    ):
        raise ValueError("MPI launcher must be an executable name or absolute path")
    return launcher


MPILauncher = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, pattern=r"^[^~]*$"), AfterValidator(_validateLauncher),
]


def prependBashPreamble(script: str, preamble: str | None) -> str:
    """Return script with optional Bash preamble executed in the same shell.

    Both arguments are Bash source strings, with None disabling the preamble.
    Preserve an initial shebang. A nonzero final status stops execution before
    the script body. Environment and directory changes carry over to the body.
    """
    if not preamble or not preamble.strip():
        return script
    header = ""
    if script.startswith("#!"):
        header, _, script = script.partition("\n")
        header += "\n"
    return f"""{header}{preamble}
amsc_mpi_preamble_status=$?
if (( amsc_mpi_preamble_status != 0 )); then
    exit "$amsc_mpi_preamble_status"
fi
{script}"""


def buildMPIBatchScript(script: str, launcher: str, preamble: str | None) -> str:
    """Prepare a Bash batch script with environment setup and launcher substitution.

    script is the user-supplied Bash body, launcher is the executable name or
    path, and preamble is optional Bash source. Replace <MPIEXEC> in the body
    with a shell-quoted command word and return the complete Bash script.
    """
    return prependBashPreamble(script.replace("<MPIEXEC>", shlex.quote(launcher)), preamble)
