"""Check Perlmutter CPU/GPU submission policy without waiting for jobs to run.

Run explicitly with NERSC credentials and a configured Perlmutter sandbox:

    python test/live/iri/test_perlmutter_resources_live.py manager-config.json

All jobs use /bin/true with one node/rank, debug, and a 300-second limit. Expect
server acceptance for zero GPUs with a base account, one GPU with a base account
(the library appends _g), and one GPU with a suffixed account. Expect the wrapper
to reject zero GPUs with a suffixed account before submission. Accepted jobs are
canceled immediately; no execution, polling, or log download is required.

Submission acceptance does not establish actual node placement. Remote directories
and a local /tmp summary.json are retained. Submissions are never retried, and
cancellation is possible only for jobs whose provider IDs have been returned.
"""

import argparse
import json
from pathlib import Path, PurePosixPath
import tempfile
import uuid

from amscjobmanager.api_implementations import iri as api
from amscjobmanager.manager_config import readManagerConfigFile


def create_parser() -> argparse.ArgumentParser:
    """Return the probe's ArgumentParser without performing API work.

    Configuration is positional. cpu-account (str) selects the base allocation;
    gpu-account (str) selects its explicitly suffixed form for comparison.
    """
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('config', help='Manager configuration JSON with NERSC credentials and a Perlmutter sandbox')
    parser.add_argument('--cpu-account', default='amsc013', help='Base account without _g (default: amsc013)')
    parser.add_argument('--gpu-account', default='amsc013_g', help='Account with _g (default: amsc013_g)')
    return parser


def main(argv: list[str] | None = None) -> int:
    """Check three accepted combinations and one wrapper rejection, canceling returned jobs.

    argv (list[str] | None) supplies CLI arguments, or None for sys.argv.
    Return 0 when every expectation and cancellation succeeds; otherwise raise
    after trying remaining cases. Interrupts propagate after retaining evidence.
    summary.json records machine/remote_directory (str), cases (list[dict]), and
    failures (list[str]). Cases contain label/account (str), gpus_per_rank (int),
    outcome (accepted/wrapper_rejected/error), and available job_id/error/
    cancellation_error (str) and cancellation_requested (bool) evidence. Accounts
    record caller inputs, before machine-specific preparation. No jobs are polled.
    """
    args = create_parser().parse_args(argv)

    # Use the normal configured API and sandbox checks for remote setup.
    sandboxes = api.setupWorkflowAgentFromConfig(readManagerConfigFile(args.config))
    if not sandboxes.get('perlmutter'):
        raise ValueError('Configuration must provide at least one Perlmutter sandbox directory')
    run_id = uuid.uuid4().hex[:12]
    remote_root = PurePosixPath(sandboxes['perlmutter'][0]) / f'amsc-perlmutter-resources-{run_id}'
    local_root = Path(tempfile.mkdtemp(prefix='amsc-perlmutter-resources-', dir='/tmp'))
    summary = dict(machine='perlmutter', remote_directory=str(remote_root), cases=[], failures=[])
    print(f'Remote artifacts: perlmutter:{remote_root}', flush=True)
    print(f'Local summary: {local_root}', flush=True)

    # Exercise the public wrappers; only the last case should fail locally.
    cases = (('cpu_zero', args.cpu_account, 0),
             ('gpu_base_one', args.cpu_account, 1),
             ('gpu_suffixed_one', args.gpu_account, 1),
             ('gpu_zero', args.gpu_account, 0))
    try:
        for label, account, gpus in cases:
            job_id = None
            observation = dict(label=label, account=account, gpus_per_rank=gpus, outcome='error')
            summary['cases'].append(observation)
            print(f'\n{label}: account={account}, nodes=1, ranks=1, GPUs/rank={gpus}, queue=debug, time=300s', flush=True)
            try:
                directory = remote_root / label
                api.remoteMkdir('perlmutter', str(directory))
                try:
                    job_id = api.executeJob(
                        'perlmutter', executable='/bin/true', arguments=[], nodes=1,
                        ranks_per_node=1, gpus_per_rank=gpus, time='300', queue='debug',
                        account=account, job_run_dir=str(directory), name=f'amscjm_pm_{label}_{run_id}',
                    )
                except ValueError as exc:
                    # A remote rejection or auth failure cannot substitute for
                    # the specific local policy check in the negative case.
                    if label == 'gpu_zero' and str(exc) == "Perlmutter CPU jobs require an account without '_g'":
                        observation.update(outcome='wrapper_rejected', error=f'ValueError: {exc}')
                        print(f'{label}: WRAPPER REJECTED: {exc}', flush=True)
                        continue
                    raise
                if not job_id:
                    raise AssertionError('Submission returned no provider job ID')
                observation.update(outcome='accepted', job_id=job_id)
                print(f'{label}: server ACCEPTED, provider job ID {job_id}', flush=True)
                if label == 'gpu_zero':
                    summary['failures'].append('gpu_zero: expected wrapper rejection, but the server accepted a job')
            except Exception as exc:
                observation['error'] = f'{type(exc).__name__}: {exc}'
                expectation = 'expected wrapper rejection; ' if label == 'gpu_zero' else ''
                summary['failures'].append(f'{label}: {expectation}{observation["error"]}')
                print(summary['failures'][-1], flush=True)
            finally:
                # Do not wait for execution. Cancel every job whose ID returned,
                # retaining failures and IDs so cleanup can be retried manually.
                if job_id:
                    try:
                        api.cancelJob('perlmutter', job_id)
                        observation['cancellation_requested'] = True
                        print(f'{label}: cancellation requested for {job_id}', flush=True)
                    except Exception as exc:
                        observation['cancellation_error'] = f'{type(exc).__name__}: {exc}'
                        summary['failures'].append(f'{label}: cancellation failed: {observation["cancellation_error"]}')
                        print(summary['failures'][-1], flush=True)
    finally:
        # Save partial evidence even when submission or cancellation is interrupted.
        (local_root / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
        print(f'\nResults retained in {local_root}; remote artifacts: perlmutter:{remote_root}', flush=True)

    for observation in summary['cases']:
        print(f'{observation["label"]}: {observation["outcome"].upper()}', flush=True)
    if summary['failures']:
        raise AssertionError('\n'.join(summary['failures']))
    print('PASS: three account/GPU combinations accepted; CPU request with _g rejected by the wrapper.', flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
