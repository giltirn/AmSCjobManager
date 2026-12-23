"""Shared workers for interactive authentication."""

from .workers import Workers

authentication_workers = Workers(blocking=True)


def stopAuthenticationWorkers() -> None:
    """Abandon outstanding IRI/Globus authentication at server/application shutdown.

    Take no arguments; return None after signaling the shared authentication
    workers without waiting for provider calls or terminal input. Late responses
    are rejected at interruption checks. Saved credentials remain available;
    subsequent authentication calls can create fresh workers. Stopping an
    individual action or WorkflowManager does not call this function.
    """
    authentication_workers.stop()
