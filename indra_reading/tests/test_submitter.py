from unittest.mock import MagicMock, patch

from indra_reading.batch.submitters.submitter import Submitter


class DummySubmitter(Submitter):
    _purpose = 'test'

    def __init__(self, num_jobs=3):
        self.num_jobs = num_jobs
        self.running = None
        self.max_jobs = None
        self.project_name = 'test-project'
        self.job_timeout_override = None
        self.job_lists = {'test-queue': []}
        self.monitors = {}

    def _iter_job_args(self, *args):
        for index in range(self.num_jobs):
            yield index,

    def _iter_job_queue_def_commands(self, index):
        yield ('test-job-%d' % index, ['run', str(index)],
               'test-definition', 'test-queue')


def _submit_jobs(num_tries=None):
    batch_client = MagicMock()
    batch_client.submit_job.side_effect = [
        {'jobId': 'job-%d' % index, 'jobName': 'test-job-%d' % index}
        for index in range(3)
    ]
    environment = [{'name': 'BASE', 'value': 'base-value'}]
    with patch('indra_reading.batch.submitters.submitter.boto3.client',
               return_value=batch_client), \
            patch('indra_reading.batch.submitters.submitter.get_environment',
                  return_value=environment), \
            patch('indra_reading.batch.submitters.submitter.get_batch_command',
                  side_effect=lambda command, **kwargs: command):
        DummySubmitter().submit_jobs(num_tries=num_tries)
    return batch_client, environment


def test_environment_is_not_accumulated_between_jobs():
    batch_client, environment = _submit_jobs()

    assert environment == [{'name': 'BASE', 'value': 'base-value'}]
    for call in batch_client.submit_job.call_args_list:
        submitted_environment = \
            call.kwargs['containerOverrides']['environment']
        assert [entry['name'] for entry in submitted_environment] == [
            'BASE', 'JOB_GROUP_ID', 'JOB_ID'
        ]


def test_job_definition_retry_strategy_is_used_by_default():
    batch_client, _ = _submit_jobs()

    for call in batch_client.submit_job.call_args_list:
        assert 'retryStrategy' not in call.kwargs


def test_explicit_retry_strategy_can_still_be_overridden():
    batch_client, _ = _submit_jobs(num_tries=4)

    for call in batch_client.submit_job.call_args_list:
        assert call.kwargs['retryStrategy'] == {'attempts': 4}
