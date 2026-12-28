import yatest.common
from ydb.tests.functional.tpc.lib.conftest import FunctionalTestBase
from ydb.tests.olap.lib.ydb_cli import YdbCliHelper
from ydb.tests.olap.lib.ydb_cluster import YdbCluster


class TestTpccOptions:
    def test_tpcc_requires_valid_transaction_mix(self):
        # Reject an invalid mix before trying to open a session or running any transactions.
        run = [YdbCliHelper.get_cli_path(), '-e', 'grpc://127.0.0.1:1', '-d', '/Root', 'workload', 'tpcc', 'run']
        for options, message in [
            (['--tx-mode=mixed'], b'requires at least one non-zero'),
            (['--tx-mode=mixed', '--tx-mode-weight-serializable=1', '--tx-mode-weight-snapshot=-0.5'], b'must be non-negative'),
            (['--tx-mode=snapshot-rw', '--tx-mode-weight-serializable=1'], b'only valid with --tx-mode mixed'),
        ]:
            result = yatest.common.execute(run + options, check_exit_code=False, timeout=30)
            assert result.exit_code == 1 and message in result.std_out, (options, result.std_out, result.std_err)


class TestDefaultPath(FunctionalTestBase):
    def test_stock_orders(self):
        workload = ['workload', 'stock']
        self.run_cli(workload + ['init', '--orders', '0', '--products', '10', '--min-partitions', '1'])

        def run_orders(args):
            output = self.run_cli(workload + ['run', *args, '--seconds', '3', '--threads', '1', '--rate', '5'])
            header, values = output.std_out.decode().splitlines()[-2:]
            totals = dict(zip(header.split(), values.split()))
            assert int(totals['Errors']) == 0, output.std_err
            assert int(totals['Txs']) > 0, output.std_err
            return int(totals['Txs'])

        inserted = run_orders(['add-rand-order', '--products', '10'])
        assert YdbCluster.execute_single_result_query('SELECT COUNT(*) FROM orders') == inserted
        run_orders(['rand-user-hist', '--executer', 'data'])

        self.run_cli(workload + ['clean', '--dry-run'])
        assert YdbCluster.execute_single_result_query('SELECT COUNT(*) FROM orders') == inserted
        self.run_cli(workload + ['clean'])

    def test_clickbench(self):
        self.run_cli(['workload', 'clickbench', 'init'])
        self.run_cli(['workload', 'clickbench', 'import', 'files', '--input', yatest.common.source_path("ydb/tests/functional/clickbench/data/hits.csv")])
        self.run_cli(['workload', 'clickbench', 'run', '--include', '1'])
        self.run_cli(['workload', 'clickbench', 'clean'])

    def test_tpcds(self):
        self.run_cli(['workload', 'tpcds', 'init'])
        self.run_cli(['workload', 'tpcds', 'import', 'generator', '--scale=0.1', '--tables', 'store_sales,date_dim,store,customer'])
        self.run_cli(['workload', 'tpcds', 'run', '--scale=0.1', '--include', '1'])
        self.run_cli(['workload', 'tpcds', 'clean'])

    def test_tpch(self):
        self.run_cli(['workload', 'tpch', 'init'])
        self.run_cli(['workload', 'tpch', 'import', 'generator', '--scale=0.1'])
        self.run_cli(['workload', 'tpch', 'run', '--scale=0.1', '--include', '1'])
        self.run_cli(['workload', 'tpch', 'clean'])

    @classmethod
    def setup_class(cls) -> None:
        cls.setup_cluster()

    @classmethod
    def teardown_class(cls) -> None:
        if cls.cluster is not None:
            cls.cluster.stop()
