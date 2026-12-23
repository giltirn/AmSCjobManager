"""Offline routing, authentication and sandbox checks for the SSH backend."""

from pathlib import Path
import json
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock, patch

from amscjobmanager import api_general as api, globals as sandbox, globus
from amscjobmanager.api_implementations import ssh
from amscjobmanager.api_implementations.ssh import transport
from amscjobmanager.api_implementations.ssh.configuration import SSHMachineConfiguration
from amscjobmanager.compute_actions import ExecuteJobComputeAction
from amscjobmanager.manager_config import setupManager
from amscjobmanager.manager_config_models import ManagerConfig, SSHUserSettings
from amscjobmanager.workflow_data import WorkflowData


class SSHTests(unittest.TestCase):
    def setUp(self):
        """Isolate SSH configuration and connections for each test."""
        self.enterContext(patch.object(transport, "_targets", {}))
        self.enterContext(patch.object(transport, "_connections", {}))
        self.addCleanup(transport.closeConnections)

    def test_named_site_registers_shared_filesystem_routes_without_login(self):
        """Configure two routes for a machine without opening a network connection."""
        with TemporaryDirectory() as directory, \
             patch.object(globus, "_machine_routes", None), patch.dict(globus.special_globus_endpoints), \
             patch.object(sandbox, "remote_workdir", None), patch.object(ssh, "getConnection") as connect:
            (Path(directory) / "ssh-demo.json").write_text(json.dumps({
                "name": "ssh-demo", "schema_version": 2,
                "configuration": {"api_implementation": "ssh", "machines": {
                    "test-host": {"host": "host.example", "port": 2222, "routes": ["ssh_exec", "ssh_slurm"]},
                }},
            }))
            setupManager(ManagerConfig(site_configuration_directory=directory, sandbox_directories={"test-host": ["/safe"]}))
            self.assertEqual(api.getMachineImplementations("TEST-HOST"), ["ssh_exec", "ssh_slurm"])
            with self.assertRaisesRegex(ValueError, "multiple"):
                api.resolveMachineImplementation("test-host")
            self.assertEqual(api.resolveMachineImplementation("test-host", "ssh_slurm"), "ssh_slurm")

            # Capability checks inspect the route without connecting, even in SPOOF mode.
            with patch.object(sandbox, "spoof_enabled", True):
                self.assertTrue(api.supportsOperation("TEST-HOST", "SSH_EXEC", "remoteLs"))
                self.assertFalse(api.supportsOperation("test-host", "ssh_exec", "executeJob"))
                self.assertFalse(api.supportsOperation("test-host", "exec", "executeJob"))
                self.assertTrue(api.supportsOperation("test-host", "spoof", "executeJob"))
            with self.assertRaisesRegex(NotImplementedError, "executeJob is unavailable"):
                api.executeJob("test-host", "/bin/true", [], 1, 1, 0, "60", "", "", "/safe", api_impl="ssh_exec")

            workflows = WorkflowData(Path(directory) / "workflows.sqlite")
            try:
                action = ExecuteJobComputeAction(machine="test-host", api_impl="ssh_exec", account="", queue="",
                                                 time="60", nodes=1, rundir="/safe", executable="/bin/true",
                                                 arguments=[], ranks_per_node=1, gpus_per_rank=0)
                with self.assertRaisesRegex(ValueError, "executeJob is unavailable"):
                    workflows.enqueueWorkflow(action)
            finally:
                workflows.stopWorkers()
                workflows.conn.close()
            connect.assert_not_called()

    def test_multiline_bash_command_and_stdin_bypass_login_shell(self):
        """Pass only a fixed command to the login shell and preserve the payload bytes."""
        client = MagicMock()
        channel = client.get_transport.return_value.open_session.return_value.__enter__.return_value
        channel.send.side_effect = len
        channel.recv_ready.return_value = False
        channel.recv_stderr_ready.return_value = False
        channel.exit_status_ready.return_value = True
        channel.recv_exit_status.return_value = 0
        body = "printf '%s\\n' \"quote: ' !\"\ncat"
        payload = b"batch\x00\xff\n"
        with patch.object(transport, "getConnection", return_value=client):
            transport.runCommand("test-host", body, stdin=payload)

        bootstrap = channel.exec_command.call_args.args[0]
        self.assertNotIn("\n", bootstrap)
        self.assertNotIn("!", bootstrap)
        self.assertNotIn(body, bootstrap)
        transmitted = b"".join(call.args[0] for call in channel.send.call_args_list)
        result = subprocess.run(["/bin/bash", "-c", bootstrap], input=transmitted, capture_output=True,
                                check=True, timeout=5)
        self.assertEqual(result.stdout, b"quote: ' !\n" + payload)

    def test_credentials_and_keepalive_follow_successful_authentication_method(self):
        """Reuse logins and enable SSH keepalives only after a password login."""
        class SSHException(Exception):
            """Stand-in for Paramiko's transport exception."""

        class AuthenticationException(SSHException):
            """Stand-in for Paramiko's rejected credentials."""

        class PasswordRequiredException(SSHException):
            """Stand-in for an encrypted private key requiring a passphrase."""

        for password_required in (False, True):
            with self.subTest(password_required=password_required):
                transport.initializeSSH({"a": SSHMachineConfiguration(host="host.example"),
                                         "b": SSHMachineConfiguration(host="host.example")},
                                        {"a": SSHUserSettings(username="user"), "b": SSHUserSettings(username="user")})
                class AuthStrategy:
                    """Minimal Paramiko strategy interface for the simulated connections."""

                    def __init__(self, ssh_config):
                        """Accept the ssh_config argument used by Paramiko's strategy."""

                client = Mock()
                authenticated = False
                peer = client.get_transport.return_value
                peer.is_authenticated.side_effect = lambda: authenticated

                def authenticateKey(username, key):
                    """Accept the key unless this fixture requires password authentication."""
                    nonlocal authenticated
                    if password_required:
                        raise AuthenticationException()
                    authenticated = True

                def authenticatePassword(username, password, *, fallback):
                    """Record a successful password login and ignore the synthetic inputs."""
                    nonlocal authenticated
                    authenticated = True

                peer.auth_publickey.side_effect = authenticateKey
                peer.auth_password.side_effect = authenticatePassword
                client.connect.side_effect = lambda **options: options['auth_strategy'].authenticate(transport=peer)
                agent = Mock()
                agent.get_keys.return_value = [Mock()]
                paramiko = SimpleNamespace(SSHClient=Mock(return_value=client), RejectPolicy=Mock(),
                                           AuthStrategy=AuthStrategy, Agent=Mock(return_value=agent), PKey=Mock(),
                                           SSHException=SSHException, AuthenticationException=AuthenticationException,
                                           PasswordRequiredException=PasswordRequiredException,
                                           BadAuthenticationType=type("BadAuthenticationType", (AuthenticationException,), {}))
                with patch.dict(sys.modules, {"paramiko": paramiko}), \
                     patch.object(transport, "wfapiSecretQuery", return_value="fixture password") as prompt:
                    self.assertIs(transport.getConnection("a"), client)
                    self.assertIs(transport.getConnection("b"), client)
                paramiko.SSHClient.assert_called_once()
                client.set_missing_host_key_policy.assert_called_once_with(paramiko.RejectPolicy.return_value)
                if password_required:
                    prompt.assert_called_once()
                    client.get_transport().set_keepalive.assert_called_once_with(30)
                    peer.auth_password.assert_called_once_with("user", "fixture password", fallback=False)
                else:
                    prompt.assert_not_called()
                    client.get_transport().set_keepalive.assert_not_called()

    def test_sandbox_uses_remote_canonical_paths(self):
        """Reject a remote symlink escape even when the manager host path looks safe."""
        roots = {"test-host": [sandbox.SandboxDirectory("/safe", validated=True)]}
        transport.initializeSSH({"test-host": SSHMachineConfiguration(host="host.example")}, {})
        with patch.object(sandbox, "remote_workdir", roots), \
             patch.object(ssh, "_commandText", side_effect=lambda machine, args:
                          "/outside/file\0" if args[-1] == "/safe/link/file" else args[-1] + "\0"), \
             patch.object(ssh, "getConnection") as connect:
            with self.assertRaisesRegex(ValueError, "outside the sandbox"):
                api.remoteChmod("test-host", "/safe/link/file", "600", api_impl="ssh_exec")
            connect.assert_not_called()
