"""Run the Perlmutter acceptance probe through real wrappers with mocked HTTP and local evidence."""

from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import runpy
import tempfile
import unittest
from unittest.mock import Mock, call, patch

from amscjobmanager.api_implementations.iri import compute
from support import REPOSITORY_ROOT


class PerlmutterResourceProbeTests(unittest.TestCase):
    """Check submission policy, immediate cancellation and partial evidence without real jobs."""

    def setUp(self):
        """Load the script and real compute wrapper, isolating all transport and configuration I/O."""
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.main = runpy.run_path(str(REPOSITORY_ROOT / 'test/live/iri/test_perlmutter_resources_live.py'))['main']
        self.api = Mock(spec=['setupWorkflowAgentFromConfig', 'remoteMkdir', 'executeJob',
                              'getJobState', 'downloadFile', 'cancelJob'])
        self.api.setupWorkflowAgentFromConfig.return_value = {'perlmutter': ['/remote/sandbox']}
        self.api.executeJob.side_effect = compute.executeJob
        self.output = self.enterContext(redirect_stdout(io.StringIO()))
        self.read_config = Mock(return_value=object())
        self.enterContext(patch.dict(self.main.__globals__, {'api': self.api, 'readManagerConfigFile': self.read_config}))
        self.enterContext(patch.object(self.main.__globals__['tempfile'], 'mkdtemp', return_value=str(self.root)))
        self.enterContext(patch.object(compute, 'getMachineImplementation', return_value='nersc'))
        self.enterContext(patch.object(compute, 'getResourceID', return_value='compute-id'))
        self.enterContext(patch.object(compute, 'checkSafePath', return_value=True))
        self.enterContext(patch.object(compute, 'wfapiLog'))
        self.submit = self.enterContext(patch.object(compute, 'post'))
        self.submit.side_effect = [({'id': 'cpu-id'}, 200), ({'id': 'gpu-base-id'}, 200),
                                   ({'id': 'gpu-suffixed-id'}, 200)]

    def test_acceptance_matrix_uses_real_preparation_and_cancels_without_polling(self):
        """Submit three accepted jobs and reject the fourth locally, inspecting actual prepared payloads."""
        self.assertEqual(self.main(['config.json']), 0)
        self.read_config.assert_called_once_with('config.json')
        self.api.setupWorkflowAgentFromConfig.assert_called_once_with(self.read_config.return_value)
        requests = self.api.executeJob.call_args_list
        self.assertEqual([(item.kwargs['account'], item.kwargs['gpus_per_rank']) for item in requests],
                         [('amsc013', 0), ('amsc013', 1), ('amsc013_g', 1), ('amsc013_g', 0)])
        for item in requests:
            self.assertEqual(item.args, ('perlmutter',))
            for key, expected in {'nodes': 1, 'ranks_per_node': 1, 'time': '300', 'queue': 'debug',
                                  'executable': '/bin/true', 'arguments': []}.items():
                self.assertEqual(item.kwargs[key], expected)
            self.assertNotIn('allow_unsafe', item.kwargs)
        payloads = [item.kwargs['data'] for item in self.submit.call_args_list]
        self.assertEqual([payload['attributes']['account'] for payload in payloads],
                         ['amsc013', 'amsc013_g', 'amsc013_g'])
        self.assertNotIn('gpu_cores_per_process', payloads[0]['resources'])
        self.assertEqual([payload['resources']['gpu_cores_per_process'] for payload in payloads[1:]], [1, 1])
        self.assertEqual(self.api.cancelJob.call_args_list,
                         [call('perlmutter', 'cpu-id'), call('perlmutter', 'gpu-base-id'),
                          call('perlmutter', 'gpu-suffixed-id')])
        self.api.getJobState.assert_not_called()
        self.api.downloadFile.assert_not_called()
        summary = json.loads((self.root / 'summary.json').read_text())
        self.assertEqual([item['outcome'] for item in summary['cases']],
                         ['accepted', 'accepted', 'accepted', 'wrapper_rejected'])
        self.assertEqual(summary['failures'], [])
        self.assertIn('WRAPPER REJECTED', self.output.getvalue())

    def test_cpu_server_rejection_fails_but_remaining_cases_are_checked(self):
        """Require CPU acceptance now; preserve the server reason and still cancel later accepted jobs."""
        self.submit.side_effect = [({'detail': 'CPU account unsupported'}, 400),
                                   ({'id': 'gpu-base-id'}, 200), ({'id': 'gpu-suffixed-id'}, 200)]
        with self.assertRaisesRegex(AssertionError, 'CPU account unsupported'):
            self.main(['config.json'])
        summary = json.loads((self.root / 'summary.json').read_text())
        self.assertEqual([item['outcome'] for item in summary['cases']],
                         ['error', 'accepted', 'accepted', 'wrapper_rejected'])
        self.assertEqual(self.api.executeJob.call_count, 4)
        self.assertEqual(self.api.cancelJob.call_count, 2)

    def test_server_rejection_cannot_substitute_for_missing_wrapper_policy(self):
        """An old cached configuration with no snippet must not turn a remote 400 into a passing local check."""
        with patch.dict(compute.IRI_IMPLEMENTATIONS['nersc']['machines']['perlmutter'],
                        {'prepare_compute_arguments': None}):
            self.submit.side_effect = [({'id': str(index)}, 200) for index in range(3)] + [({'detail': 'server policy'}, 400)]
            with self.assertRaisesRegex(AssertionError, 'server policy'):
                self.main(['config.json'])
        self.assertEqual(self.submit.call_count, 4)
        self.assertEqual(json.loads((self.root / 'summary.json').read_text())['cases'][3]['outcome'], 'error')

    def test_unexpected_negative_acceptance_is_canceled_and_fails(self):
        """Cancel even the invalid fourth job if a missing policy lets the server accept it."""
        with patch.dict(compute.IRI_IMPLEMENTATIONS['nersc']['machines']['perlmutter'],
                        {'prepare_compute_arguments': None}):
            self.submit.side_effect = [({'id': str(index)}, 200) for index in range(4)]
            with self.assertRaisesRegex(AssertionError, 'expected wrapper rejection'):
                self.main(['config.json'])
        self.assertEqual(self.api.cancelJob.call_count, 4)
        self.assertEqual(json.loads((self.root / 'summary.json').read_text())['cases'][3]['outcome'], 'accepted')

    def test_authentication_outage_and_network_errors_are_failures(self):
        """Do not count any submission failure in the three positive cases as an acceptable result."""
        for failure in (({'detail': 'expired token'}, 401), ({'detail': 'forbidden'}, 403),
                        ({'detail': 'maintenance'}, 503), RuntimeError('Connection refused')):
            with self.subTest(failure=failure):
                self.submit.side_effect = [failure, failure, failure]
                self.api.cancelJob.reset_mock()
                with self.assertRaises(AssertionError):
                    self.main(['config.json'])
                summary = json.loads((self.root / 'summary.json').read_text())
                self.assertEqual([item['outcome'] for item in summary['cases']],
                                 ['error', 'error', 'error', 'wrapper_rejected'])
                self.api.cancelJob.assert_not_called()

    def test_interrupt_retains_partial_evidence_and_prior_job_was_canceled(self):
        """Interrupt preparation of the second case after the first accepted job was canceled immediately."""
        self.api.remoteMkdir.side_effect = [None, KeyboardInterrupt]
        with self.assertRaises(KeyboardInterrupt):
            self.main(['config.json'])
        self.api.cancelJob.assert_called_once_with('perlmutter', 'cpu-id')
        summary = json.loads((self.root / 'summary.json').read_text())
        self.assertEqual(summary['cases'][0]['job_id'], 'cpu-id')
        self.assertTrue(summary['cases'][0]['cancellation_requested'])

    def test_cancellation_errors_keep_acceptance_evidence_and_fail(self):
        """Retain every returned ID and cancellation error, checking all cases before reporting failure."""
        self.api.cancelJob.side_effect = RuntimeError('cancel API unavailable')
        with self.assertRaisesRegex(AssertionError, 'cancellation failed: RuntimeError: cancel API unavailable'):
            self.main(['config.json'])
        summary = json.loads((self.root / 'summary.json').read_text())
        self.assertEqual([item['outcome'] for item in summary['cases']],
                         ['accepted', 'accepted', 'accepted', 'wrapper_rejected'])
        self.assertTrue(all(item['cancellation_error'] for item in summary['cases'][:3]))
        self.assertEqual(self.api.cancelJob.call_count, 3)


if __name__ == '__main__':
    unittest.main()
