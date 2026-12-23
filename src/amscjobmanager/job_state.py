"""Shared job status contract for the IRI, local, and simulated compute APIs."""

from typing import NotRequired, TypedDict


TERMINAL_JOB_STATES = frozenset({'completed', 'failed', 'canceled'})


class JobStateUnavailable(RuntimeError):
    """A known job's current state is unavailable, but cancellation can still be requested."""


class JobState(TypedDict):
    """Recorded state and any available terminal process details.

    state is the provider status string. exit_code is the process return code.
    exit_timestamp is the terminal observation time in Unix seconds. The two
    exit fields are present only for terminal jobs and only when available.
    """

    state: str
    exit_code: NotRequired[int]
    exit_timestamp: NotRequired[float]
