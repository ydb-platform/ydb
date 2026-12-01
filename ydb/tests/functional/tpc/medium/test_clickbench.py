import os
import subprocess

import ydb.tests.olap.load.lib.clickbench as clickbench
import pytest
import yatest.common
from ydb.tests.olap.lib.ydb_cli import YdbCliHelper
from ydb.tests.olap.lib.ydb_cluster import YdbCluster
from ydb.tests.functional.tpc.lib.conftest import FunctionalTestBase


@pytest.fixture(scope="module")
def clickbench_cluster():
    class ClusterOwner(FunctionalTestBase):
        pass

    try:
        ClusterOwner.setup_cluster()
        ClusterOwner.run_cli(['workload', 'clickbench', '-p', 'olap_yatests/clickbench/hits', 'init', '--store=column', '--datetime-types=dt64'])
        ClusterOwner.run_cli([
            'workload', 'clickbench', '-p', 'olap_yatests/clickbench/hits',
            'import', 'files', '--input',
            yatest.common.source_path("ydb/tests/functional/clickbench/data/hits.csv"),
        ])
        yield ClusterOwner.cluster
    finally:
        if ClusterOwner.cluster is not None:
            YdbCluster.get_ydb_driver().stop()
            ClusterOwner.cluster.stop()


class SharedClickbench(FunctionalTestBase):
    @classmethod
    def setup_class(cls):
        # Verification runs after the shared cluster is ready.
        pass

    @classmethod
    def do_teardown_class(cls):
        # The module fixture owns the cluster lifetime.
        pass

    @pytest.fixture(scope="class", autouse=True)
    def prepared_clickbench(self, request, clickbench_cluster):
        cls = request.cls
        cls.cluster = clickbench_cluster
        try:
            cls.perform_verification()
            yield
        finally:
            cls.cluster = None


class TestClickbench(SharedClickbench, clickbench.TestClickbench):
    iterations: int = 1
    verify_data: bool = False


class TestClickbenchParallel(SharedClickbench, clickbench.TestClickbenchParallel8):
    verify_data: bool = False
    iterations: int = 2


class TestClickbenchPg(SharedClickbench, clickbench.TestClickbenchPg):
    verify_data: bool = False
    iterations: int = 1


class TestClickbenchFileImport:
    def test_rejects_unsupported_file(self, clickbench_cluster, tmp_path):
        input_dir = tmp_path / 'input'
        input_dir.mkdir()
        (input_dir / 'hits.csv').symlink_to(yatest.common.source_path('ydb/tests/functional/clickbench/data/hits.csv'))
        (input_dir / 'README').write_text('Not benchmark data')

        result = yatest.common.execute(
            YdbCliHelper.get_cli_command() + [
                'workload', 'clickbench', '-p', 'olap_yatests/clickbench/hits',
                'import', 'files', '--input', str(input_dir), '--state', str(tmp_path / 'checkpoint.json'),
            ],
            check_exit_code=False,
            timeout=30,
        )

        assert result.returncode != 0
        assert 'Unsupported import file:' in result.stderr.decode()
        assert 'README' in result.stderr.decode()

    @pytest.mark.parametrize('scan_directory', [False, True])
    def test_imports_csv_fifo(self, clickbench_cluster, tmp_path, scan_directory):
        fifo = tmp_path / 'hits.csv'
        os.mkfifo(fifo)
        source = yatest.common.source_path('ydb/tests/functional/clickbench/data/hits.csv')

        with subprocess.Popen(['bash', '-c', 'exec cat -- "$1" > "$2"', 'fifo-writer', source, str(fifo)]) as writer:
            try:
                yatest.common.execute(
                    YdbCliHelper.get_cli_command() + [
                        'workload', 'clickbench', '-p', 'olap_yatests/clickbench/hits',
                        'import', 'files', '--input', str(tmp_path if scan_directory else fifo),
                    ],
                    timeout=90,
                )
                assert writer.wait(timeout=5) == 0
            finally:
                if writer.poll() is None:
                    writer.kill()
