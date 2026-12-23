"""Lazy, shared SSH connections and command execution."""

import atexit
from getpass import getuser
from pathlib import Path
from shlex import join
from threading import RLock
import time

from ...auth_workers import authentication_workers
from ...logging import wfapiSecretQuery
from ...manager_config_models import SSHUserSettings
from ...workers import checkForThreadCurrentWorkerInterruption
from .configuration import SSHMachineConfiguration

_lock = RLock()
_targets = {}
_connections = {}
_generation = 0


def initializeSSH(machines: dict[str, SSHMachineConfiguration], settings: dict[str, SSHUserSettings]) -> None:
    """Install machine host definitions and per-machine login settings without connecting."""
    global _targets
    with _lock:
        closeConnections()
        _targets = {machine: (target, settings.get(machine, SSHUserSettings()))
                    for machine, target in machines.items()}


def getConfiguredMachines() -> list[str]:
    """Return a snapshot of lowercase machine names from the current SSH configuration."""
    with _lock:
        return list(_targets)


def getConfiguredRoutes(machine: str) -> list[str]:
    """Return sorted SSH route names for a lowercase machine, or an empty list."""
    with _lock:
        entry = _targets.get(machine)
        return sorted(entry[0].routes) if entry is not None else []


def closeConnections() -> None:
    """Close cached SSH clients and prevent in-flight logins publishing old connections."""
    global _generation
    with _lock:
        _generation += 1
        clients = [client for client, _ in _connections.values()]
        _connections.clear()
    for client in clients:
        client.close()


atexit.register(closeConnections)


def getConnection(machine: str):
    """Return an authenticated Paramiko SSHClient for the configured machine name.

    Reuse a connection for the same host, port and login identity. Concurrent
    callers share one authentication worker. A dropped connection is replaced
    on the next call, requesting a fresh secret if needed.
    """
    from importlib import import_module

    with _lock:
        target, settings = _targets[machine.lower()]
        generation = _generation
        username = settings.username or getuser()
        identity = (target.host, target.port, username, settings.identity_file, settings.known_hosts)
        cached = _connections.get(identity)
        if cached is not None:
            transport = cached[0].get_transport()
            if transport is not None and transport.is_authenticated():
                return cached[0]
            del _connections[identity]
            cached[0].close()

    def connect():
        """Authenticate the captured target and cache its client and login method."""
        try:
            paramiko = import_module("paramiko")
        except ModuleNotFoundError as exc:
            if exc.name != "paramiko":
                raise
            raise RuntimeError("SSH requires the optional dependency: pip install 'amsc-job-manager[ssh]'") from None

        with _lock:
            cached = _connections.get(identity)
            if cached is not None:
                transport = cached[0].get_transport()
                if transport is not None and transport.is_authenticated():
                    return cached[0]
                del _connections[identity]
                cached[0].close()

        client = paramiko.SSHClient()
        try:
            client.load_system_host_keys()
            if settings.known_hosts:
                client.load_system_host_keys(settings.known_hosts)
            client.set_missing_host_key_policy(paramiko.RejectPolicy())
            options = dict(hostname=target.host, port=target.port, username=username,
                           timeout=15, banner_timeout=15, auth_timeout=30, channel_timeout=30)
            class Authentication(paramiko.AuthStrategy):
                """Select keys or a private password prompt for this connection."""

                def authenticate(self, transport):
                    """Authenticate the verified transport and return 'key' or 'password'."""
                    # Use explicit auth calls so Paramiko never falls back to
                    # its terminal-based keyboard-interactive input handler.
                    agent = None
                    keys = []
                    if settings.identity_file:
                        try:
                            keys.append(paramiko.PKey.from_path(settings.identity_file))
                        except (TypeError, ValueError, paramiko.PasswordRequiredException) as exc:
                            if not isinstance(exc, paramiko.PasswordRequiredException) and "password" not in str(exc).lower():
                                raise
                            passphrase = wfapiSecretQuery("SSH key passphrase",
                                                        f"Unlock the SSH key for {username}@{target.host}:{target.port}.")
                            try:
                                keys.append(paramiko.PKey.from_path(settings.identity_file, password=passphrase.encode()))
                            finally:
                                del passphrase
                    else:
                        agent = paramiko.Agent()
                        keys.extend(agent.get_keys())
                        for name in ("id_ed25519", "id_ecdsa", "id_rsa"):
                            filename = Path.home() / ".ssh" / name
                            if filename.is_file():
                                try:
                                    keys.append(paramiko.PKey.from_path(filename))
                                except (TypeError, ValueError, paramiko.SSHException):
                                    continue

                    try:
                        for key in keys:
                            try:
                                allowed = transport.auth_publickey(username, key)
                            except paramiko.BadAuthenticationType as exc:
                                if "password" in exc.allowed_types:
                                    break
                                raise
                            except paramiko.AuthenticationException:
                                continue
                            if transport.is_authenticated():
                                return "key"
                            if "password" in allowed:
                                break
                            raise RuntimeError("SSH authentication requires an additional unsupported method")
                    finally:
                        if agent is not None:
                            agent.close()

                    while True:
                        password = wfapiSecretQuery("SSH password", f"Log in as {username}@{target.host}:{target.port}.")
                        try:
                            transport.auth_password(username, password, fallback=False)
                        except paramiko.BadAuthenticationType:
                            raise RuntimeError("The SSH server does not offer password authentication") from None
                        except paramiko.AuthenticationException:
                            if not transport.is_active():
                                raise
                            continue
                        finally:
                            del password
                        if transport.is_authenticated():
                            return "password"
                        raise RuntimeError("SSH authentication requires an additional unsupported method")

            method = client.connect(**options, auth_strategy=Authentication(ssh_config=None))
            if method == "password":
                client.get_transport().set_keepalive(30)
            checkForThreadCurrentWorkerInterruption()
            with _lock:
                if generation != _generation:
                    raise RuntimeError("SSH configuration changed while connecting")
                _connections[identity] = client, method
            return client
        except BaseException:
            client.close()
            raise

    _, client = authentication_workers.run(("ssh", generation, identity), connect)
    return client


def runCommand(machine: str, arguments: list[str] | str, *, timeout: float = 30) -> tuple[int, bytes, bytes]:
    """Execute via a fresh SSH channel and return exit code, stdout bytes and stderr bytes.

    machine names the target. An argument list is shell-quoted as literal
    arguments, while a string is an explicit shell command. timeout bounds
    command execution in seconds. An uncertain command is never replayed here.
    """
    command = join(arguments) if isinstance(arguments, list) else arguments
    client = getConnection(machine)
    with client.get_transport().open_session(timeout=timeout) as channel:
        channel.settimeout(timeout)
        channel.exec_command(command)
        channel.shutdown_write()
        stdout, stderr = bytearray(), bytearray()
        deadline = time.monotonic() + timeout
        while True:
            checkForThreadCurrentWorkerInterruption()
            if time.monotonic() >= deadline:
                raise TimeoutError(f"SSH command timed out on {machine}")
            if channel.recv_ready():
                stdout.extend(channel.recv(65536))
            if channel.recv_stderr_ready():
                stderr.extend(channel.recv_stderr(65536))
            if channel.exit_status_ready() and not (channel.recv_ready() or channel.recv_stderr_ready()):
                status = channel.recv_exit_status()
                if status < 0:
                    raise ConnectionError(f"SSH connection to {machine} closed before reporting an exit status")
                return status, bytes(stdout), bytes(stderr)
            if not (channel.recv_ready() or channel.recv_stderr_ready()):
                time.sleep(.01)
