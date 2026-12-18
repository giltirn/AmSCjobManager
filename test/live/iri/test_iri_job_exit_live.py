"""Verify terminal state, exit code, and exit timestamp for two real jobs."""

import argparse
import json
import math
from pathlib import PurePosixPath
import time
from uuid import uuid4

from amscjobmanager.api_implementations import iri as iri_api
from amscjobmanager.job_state import TERMINAL_JOB_STATES
from amscjobmanager.manager_config import readManagerConfigFile


def main(argv: list[str] | None = None) -> int:
    """Run two exit-status probes on one configured machine.

    argv supplies command-line arguments without the program name, or None to
    read the command line. Return 0 if both probes report the expected state,
    exit code and Unix timestamp, or 1 if any terminal report fails validation.
    Retain the job directories and logs in the configured sandbox.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('config', help='Manager configuration JSON')
    parser.add_argument('machine', help='Configured IRI target or local')
    parser.add_argument('--account', default='', help='Compute account or project')
    parser.add_argument('--queue', default='', help='Scheduler queue or partition')
    parser.add_argument('--ranks-per-node', type=int, default=1, help='Ranks on the single test node (default: 1)')
    parser.add_argument('--gpus-per-rank', type=int, default=0, help='GPUs per rank (default: 0)')
    parser.add_argument('--walltime', default='300', help='Requested walltime in seconds (default: 300)')
    parser.add_argument('--poll-interval', type=float, default=10, help='Seconds between status polls (default: 10)')
    args = parser.parse_args(argv)
    if not math.isfinite(args.poll_interval) or args.poll_interval <= 0:
        parser.error('--poll-interval must be finite and positive')

    # Use a unique child of the configured sandbox and print it for log inspection.
    machine = args.machine.lower()
    config = readManagerConfigFile(args.config)
    sandboxes = iri_api.setupWorkflowAgentFromConfig(config)
    if machine not in iri_api.getKnownMachines() or not sandboxes.get(machine):
        parser.error(f'{machine!r} must be configured with a sandbox directory')
    probe_id = uuid4().hex
    run_root = PurePosixPath(sandboxes[machine][0]) / f'amsc-job-exit-{probe_id}'
    print(f'Job logs will be retained under {run_root}', flush=True)

    # Submit an executable with a known exit code and let it finish through
    # the provider's usual launch path. Report both outcomes before failing.
    errors = []
    for label, code, expected in [('success', 0, 'completed'), ('failure', 1, 'failed')]:
        directory = run_root / label
        iri_api.remoteMkdir(machine, str(directory))
        started = time.time()
        job_id = iri_api.executeJob(
            machine, '/bin/sh', ['-c', f'exit {code}'], nodes=1,
            ranks_per_node=args.ranks_per_node, gpus_per_rank=args.gpus_per_rank,
            time=args.walltime, queue=args.queue, account=args.account,
            job_run_dir=str(directory), name=f'amsce_{probe_id[:7]}_{code}',
        )
        print(f'{label}: submitted {job_id}', flush=True)
        while True:
            report = iri_api.getJobState(machine, job_id)
            print(f'{label}: {job_id} {json.dumps(report, sort_keys=True)}', flush=True)
            if report['state'] in TERMINAL_JOB_STATES:
                break
            if 'exit_code' in report or 'exit_timestamp' in report:
                errors.append(f'{label}: exit details appeared before termination')
            time.sleep(args.poll_interval)

        if report['state'] != expected:
            errors.append(f'{label}: expected state {expected!r}, got {report["state"]!r}')
        if report.get('exit_code') != code:
            errors.append(f'{label}: expected exit_code {code}, got {report.get("exit_code")!r}')
        timestamp = report.get('exit_timestamp')
        # Allow one minute of clock skew between the scheduler and this client.
        if timestamp is None or not started - 60 <= timestamp <= time.time() + 60:
            errors.append(f'{label}: expected a terminal Unix timestamp, got {timestamp!r}')

    for error in errors:
        print(error)
    return int(bool(errors))


if __name__ == '__main__':
    raise SystemExit(main())
