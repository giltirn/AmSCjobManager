"""Exercise SSH Slurm command and filesystem handling with fake Slurm binaries."""

import os
from pathlib import Path
import shlex
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from amscjobmanager import api_general as api, globals as sandbox
from amscjobmanager.api_implementations import ssh
from amscjobmanager.api_implementations.slurm import SlurmSettings
from amscjobmanager.api_implementations.ssh import ssh_slurm, transport
from amscjobmanager.api_implementations.ssh.configuration import SSHMachineConfiguration


class SSHSlurmTests(unittest.TestCase):
    """Run the production Slurm command framing and path validation locally."""

    def setUp(self):
        """Isolate SSH targets and replace only the SSH channel and scheduler."""
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.rundir = self.root / "run with spaces"
        self.rundir.mkdir()
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.received = self.root / "received"
        self.cut_upload = False
        self.lose_reply = False
        self.enterContext(patch.object(transport, "_targets", {}))
        self.enterContext(patch.object(transport, "_connections", {}))
        transport.initializeSSH({"remote": SSHMachineConfiguration(
            host="fixture", routes={"ssh_slurm"}, slurm=SlurmSettings(queue_map="qos", queues=["debug"]),
        )}, {})
        self.enterContext(patch.object(sandbox, "remote_workdir", {
            "remote": [sandbox.SandboxDirectory(str(self.rundir), validated=True)],
        }))
        self.enterContext(patch.object(ssh, "runCommand", self.runCommand))
        self.enterContext(patch.object(ssh_slurm, "runCommand", self.runCommand))
        commands = {
            "sbatch": f'test -z "${{SBATCH_ACCOUNT+x}}" || exit 81\ncat > {shlex.quote(str(self.received))}\nprintf "123;test-cluster\\n"',
            "squeue": 'test "$3" = "--user=remote-user" || exit 82\nprintf "123|attempt\\n"',
            "sacct": 'test "$TZ" = UTC || exit 83\nprintf "123|attempt\\n"',
            "id": 'printf "remote-user\\n"',
        }
        for name, body in commands.items():
            executable = self.bin / name
            executable.write_text("#!/bin/bash\n" + body + "\n")
            executable.chmod(0o700)

    def runCommand(self, machine, arguments, *, timeout=30, stdin=None):
        """Run SSH arguments for the fixture machine and return status/stdout/stderr.

        timeout is seconds. stdin is the submitted bytes, optionally truncated
        to simulate a lost SSH channel before script transfer completes.
        """
        self.assertEqual(machine, "remote")
        if isinstance(arguments, str):
            arguments = ["/bin/bash", "-c", arguments]
        result = subprocess.run(
            arguments, input=stdin[:2] if self.cut_upload and stdin is not None else stdin,
            capture_output=True, timeout=timeout,
            env=dict(os.environ, PATH=f"{self.bin}:{os.environ['PATH']}", SBATCH_ACCOUNT="unexpected"),
        )
        if self.lose_reply and stdin is not None:
            self.assertEqual(result.returncode, 0, result.stderr)
            raise ConnectionError("Lost submission reply")
        return result.returncode, result.stdout, result.stderr

    def test_find_accepted_job_after_lost_reply(self):
        """Retain the exact script and find an accepted job under the remote login."""
        self.lose_reply = True
        with self.assertRaisesRegex(RuntimeError, "Lost submission reply"):
            api.executeBatchJobCompat("remote", "echo test", 1, 1, 0, "60", "debug", "",
                                     str(self.rundir), name="attempt", api_impl="ssh_slurm")
        script, = self.rundir.glob("submit.*.sh")
        self.assertEqual(script.read_bytes(), self.received.read_bytes())
        self.assertIn("# sbatch --parsable", script.read_text())
        self.assertIn("--qos=debug", script.read_text())
        self.assertEqual(api.findJobByName("remote", "attempt", api_impl="ssh_slurm"), "123")

    def test_reject_truncated_upload_and_unsafe_log(self):
        """Keep partial uploads and out-of-sandbox log destinations away from sbatch."""
        self.cut_upload = True
        submission = ("remote", "echo test", 1, 1, 0, "60", "", "", str(self.rundir))
        with self.assertRaisesRegex(RuntimeError, "Incomplete Slurm script upload"):
            api.executeBatchJobCompat(*submission, api_impl="ssh_slurm")
        self.assertFalse(self.received.exists())
        self.assertEqual(list(self.rundir.iterdir()), [])

        (self.rundir / "run.log").symlink_to(self.root / "outside")
        with self.assertRaisesRegex(ValueError, "outside the sandbox"):
            api.executeBatchJobCompat(*submission, api_impl="ssh_slurm")
        self.assertFalse(self.received.exists())
