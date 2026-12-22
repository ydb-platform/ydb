from contextlib import nullcontext

import pytest
from ydb.tests.library.stability.run_stress import StressRunExecutor
from ydb.tests.library.stability.workload_executor_parallel import ParallelWorkloadTestBase
from ydb.tests.library.stability.utils.utils import get_external_param
from all_workloads import get_all_stress_utils
from topic_partition_moves import scheduled_moves

import logging

LOGGER = logging.getLogger(__name__)


@pytest.mark.parametrize(
    'nemesis_enabled', [True, False],
    ids=['nemesis_true', 'nemesis_false']
)
class TestWorkloadParallel(ParallelWorkloadTestBase):
    timeout = int(get_external_param('workload_duration', 120))

    def test_all_workloads_parallel(self, nemesis_enabled: bool, stress_executor: StressRunExecutor, binary_deployer):

        runnable_workloads = get_all_stress_utils(["--database", f"/{self.ydb_database}"])

        # Additional experiment steps must never be enabled by an empty or negative filter.
        selected = {name.strip().lower() for name in get_external_param('stress-utils-to-run', '').split(',')}
        database = f"/{self.ydb_database}"
        moves = nullcontext()
        if 'backgroundkv500' in selected:
            args = ['--endpoint', 'grpc://{node_host}:2135', '--database', database,
                    '--prefix', 'background_kv_{test_run_uuid}']
            runnable_workloads['BackgroundKv500'] = {
                'local_path': 'ydb/tests/stability/tests/background_kv/workload_background_kv',
                'pre_nemesis_args': args + ['--phase', 'prepare'],
                'args': args + ['--phase', 'run'],
                'post_nemesis_args': args + ['--phase', 'clean'],
            }
        if 'pqmoves' in selected:
            if ('topickafka' not in selected or 'TopicKafka' not in runnable_workloads
                    or nemesis_enabled or self.timeout <= 390 or len(binary_deployer.hosts) >= 200):
                pytest.fail('PqMoves requires one TopicKafka instance, nemesis=false and duration > 390s')
            prefix = f"workload_source_topic_kafka_{stress_executor.test_run_uuid}"
            args = runnable_workloads['TopicKafka']['args']
            args[args.index('--topic_prefix') + 1] = prefix
            moves = scheduled_moves(database, prefix, self.timeout)

        with moves:
            self.execute_parallel_workloads_test(
                stress_executor,
                binary_deployer,
                workload_params=runnable_workloads,
                duration_value=self.timeout,
                nemesis_enabled=nemesis_enabled,
            )
