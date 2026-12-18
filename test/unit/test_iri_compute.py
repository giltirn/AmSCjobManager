"""IRI compute resource payloads, with submission and configuration dependencies mocked."""

from copy import deepcopy
from inspect import signature
import unittest
from unittest.mock import patch

from pydantic import ValidationError

from amscjobmanager.api_implementations.iri import compute
from amscjobmanager.api_implementations.iri.configuration_models import DiscoveredMachine


class IRIComputePayloadTests(unittest.TestCase):
    """Check outbound executable and compatibility-script requests without submitting jobs."""

    def test_zero_gpu_requests_omit_gpu_resource_and_positive_requests_preserve_it(self):
        """Omit the GPU field for CPU submissions and retain explicit positive GPU counts.

        Exercise both submission functions against NERSC and OLCF configuration
        shapes. Capture the actual POST payload, keeping node/rank settings and
        submission identifiers intact; no remote service or credentials are used.
        """
        configurations = {
            'nersc': {'machines': {'perlmutter': {}}},
            'olcf': {'machines': {'frontier': {}}},
        }
        operations = (
            (compute.executeJob, {'executable': '/bin/true', 'arguments': []}),
            (compute.executeBatchJobCompat, {'script_body': 'date'}),
        )
        with patch.dict(compute.IRI_IMPLEMENTATIONS, configurations, clear=True), \
                patch.object(compute, 'getMachineImplementation') as implementation, \
                patch.object(compute, 'getResourceID', return_value='resource-id'), \
                patch.object(compute, 'checkSafePath', return_value=True), \
                patch.object(compute, 'wfapiLog'), \
                patch.object(compute, 'post', return_value=({'id': 'provider-job-id'}, 200)) as submit:
            for site, machine in (('nersc', 'perlmutter'), ('olcf', 'frontier')):
                implementation.return_value = site
                for operation, arguments in operations:
                    self.assertEqual(signature(operation), signature(operation.__wrapped__))
                    self.assertEqual(operation.__name__, operation.__wrapped__.__name__)
                    for gpus in (0, 1, 4):
                        with self.subTest(machine=machine, operation=operation.__name__, gpus_per_rank=gpus):
                            submit.reset_mock()
                            job_id = operation(machine, **arguments, nodes=2, ranks_per_node=3,
                                gpus_per_rank=gpus, time='300', queue='debug', account='project',
                                job_run_dir='/sandbox/run', name='amscjm_test')
                            self.assertEqual(job_id, 'provider-job-id')
                            submit.assert_called_once()
                            self.assertEqual(submit.call_args.args, (machine, 'compute/job/resource-id'))
                            payload = submit.call_args.kwargs['data']
                            expected = {'node_count': 2, 'processes_per_node': 3, 'exclusive_node_use': True}
                            if gpus != 0:
                                expected['gpu_cores_per_process'] = gpus
                            self.assertEqual(payload['resources'], expected)
                            self.assertEqual(payload['name'], 'amscjm_test')
                            self.assertEqual(payload['attributes'], {
                                'duration': '300', 'account': 'project', 'queue_name': 'debug'})


    def test_perlmutter_preparation_handles_cpu_and_both_gpu_account_forms(self):
        """Use the packaged snippet for both wrappers; reject the invalid CPU account before API work."""
        machine = deepcopy(compute.IRI_IMPLEMENTATIONS['nersc']['machines']['perlmutter'])
        cases = ((0, 'project', 'project'), (1, 'project', 'project_g'),
                 (1, 'project_g', 'project_g'), (0, 'project_g', None))
        operations = ((compute.executeJob, {'executable': '/bin/true', 'arguments': []}),
                      (compute.executeBatchJobCompat, {'script_body': 'date'}))
        with patch.dict(compute.IRI_IMPLEMENTATIONS, {'nersc': {'machines': {'perlmutter': machine}}}, clear=True), \
                patch.object(compute, 'getMachineImplementation', return_value='nersc'), \
                patch.object(compute, 'getResourceID', return_value='resource-id') as resource, \
                patch.object(compute, 'checkSafePath', return_value=True) as safe_path, \
                patch.object(compute, 'wfapiLog'), \
                patch.object(compute, 'post', return_value=({'id': 'job-id'}, 200)) as submit:
            for operation, arguments in operations:
                for gpus, account, expected in cases:
                    with self.subTest(operation=operation.__name__, gpus=gpus, account=account):
                        submit.reset_mock()
                        safe_path.reset_mock()
                        resource.reset_mock()
                        options = dict(nodes=1, ranks_per_node=1, gpus_per_rank=gpus, time='300',
                            queue='debug', account=account, job_run_dir='/sandbox/run')
                        if expected is None:
                            with self.assertRaisesRegex(ValueError, "Perlmutter CPU jobs require an account without"):
                                operation('PERLMUTTER', **arguments, **options)
                            submit.assert_not_called()
                            safe_path.assert_not_called()
                            resource.assert_not_called()
                        else:
                            self.assertEqual(operation('PERLMUTTER', **arguments, **options), 'job-id')
                            payload = submit.call_args.kwargs['data']
                            self.assertEqual(payload['attributes']['account'], expected)
                            if gpus == 0:
                                self.assertNotIn('gpu_cores_per_process', payload['resources'])
                            else:
                                self.assertEqual(payload['resources']['gpu_cores_per_process'], gpus)
                        self.assertEqual(options['account'], account)

    def test_preparation_copies_arguments_and_uses_a_fresh_namespace_before_path_checks(self):
        """Apply a custom machine snippet twice without changing caller lists or leaking variables."""
        snippet = ("assert 'invocations' not in globals()\n"
                   "invocations = 1\n"
                   "assert job_args['exclusive'] is True and job_args['name'] is None\n"
                   "assert job_args['pre_launch'] is None and job_args['post_launch'] is None\n"
                   "assert 'machine' not in job_args and 'allow_unsafe' not in job_args\n"
                   "job_args['arguments'].append(machine)\n"
                   "job_args['job_run_dir'] = '/sandbox/prepared'\n"
                   "job_args['post_launch'] = 'echo prepared'\n")
        configuration = {'example': {'machines': {'target': {'prepare_compute_arguments': snippet}}}}
        arguments = ['original']
        with patch.dict(compute.IRI_IMPLEMENTATIONS, configuration, clear=True), \
                patch.object(compute, 'getMachineImplementation', return_value='example'), \
                patch.object(compute, 'getResourceID', return_value='resource-id'), \
                patch.object(compute, 'checkSafePath', return_value=True) as safe_path, \
                patch.object(compute, 'wfapiLog'), \
                patch.object(compute, 'post', return_value=({'id': 'job-id'}, 200)) as submit:
            for keyword_call in (False, True):
                if keyword_call:
                    compute.executeJob(machine='TARGET', executable='/bin/true', arguments=arguments,
                        nodes=1, ranks_per_node=1, gpus_per_rank=0, time='300', queue='debug',
                        account='project', job_run_dir='/original/run')
                else:
                    compute.executeJob('target', '/bin/true', arguments, 1, 1, 0,
                        '300', 'debug', 'project', '/original/run')
                self.assertEqual(submit.call_args.kwargs['data']['arguments'], ['original', 'target'])
                self.assertEqual(submit.call_args.kwargs['data']['post_launch'], 'echo prepared')
                safe_path.assert_called_with('target', '/sandbox/prepared', api_impl='iri')
                self.assertEqual(arguments, ['original'])

    def test_alcf_executable_to_script_translation_prepares_arguments_only_once(self):
        """A non-idempotent account transformation must run once on either ALCF submission path."""
        configuration = {'alcf': {'machines': {'aurora': {
            'prepare_compute_arguments': "job_args['account'] += '_prepared'"}}}}
        with patch.dict(compute.IRI_IMPLEMENTATIONS, configuration, clear=True), \
                patch.object(compute, 'getMachineImplementation', return_value='alcf'), \
                patch.object(compute, 'getResourceID', return_value='resource-id'), \
                patch.object(compute, 'checkSafePath', return_value=True), \
                patch.object(compute, 'wfapiLog'), \
                patch.object(compute, 'post', return_value=({'id': 'job-id'}, 200)) as submit:
            compute.executeJob('aurora', '/bin/true', [], 1, 1, 1, '300', 'debug', 'project', '/sandbox/run')
            self.assertEqual(submit.call_args.kwargs['data']['attributes']['account'], 'project_prepared')
            compute.executeBatchJobCompat('aurora', 'date', 1, 1, 1, '300', 'debug', 'project', '/sandbox/run')
            self.assertEqual(submit.call_args.kwargs['data']['attributes']['account'], 'project_prepared')

    def test_snippet_configuration_checks_syntax_and_types_without_executing_code(self):
        """Validate preparation strings at configuration load; defer execution until submission."""
        snippet = "raise RuntimeError('must not run while loading configuration')"
        self.assertEqual(DiscoveredMachine(iriapi_resource_name='compute',
            prepare_compute_arguments=snippet).prepare_compute_arguments, snippet)
        self.assertIsNone(DiscoveredMachine(iriapi_resource_name='compute').prepare_compute_arguments)
        for invalid in ('if :', 123):
            with self.subTest(invalid=invalid), self.assertRaises(ValidationError):
                DiscoveredMachine(iriapi_resource_name='compute', prepare_compute_arguments=invalid)


if __name__ == '__main__':
    unittest.main()
