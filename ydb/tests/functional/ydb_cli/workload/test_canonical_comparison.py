import csv
import pytest
import yatest.common

from ydb.tests.functional.tpc.lib.conftest import FunctionalTestBase
from ydb.tests.olap.lib.ydb_cli import YdbCliHelper


class TestQueryCanonicalComparison(FunctionalTestBase):
    @classmethod
    def setup_class(cls) -> None:
        cls.setup_cluster()

    @classmethod
    def teardown_class(cls) -> None:
        if cls.cluster is not None:
            cls.cluster.stop()

    @pytest.mark.parametrize('expression, expected, diffs_count', [
        pytest.param('""u', '', 0, id='utf8-empty'),
        pytest.param('""', '', 0, id='string-empty'),
        pytest.param('Just(""u)', '', 0, id='optional-utf8-empty'),
        pytest.param('Just(""u)', '""', 0, id='optional-utf8-quoted-empty'),
        pytest.param('Just("")', '', 0, id='optional-string-empty'),
        pytest.param('Just("")', '""', 0, id='optional-string-quoted-empty'),
        pytest.param('Just("hello"u)', 'hello', 0, id='optional-utf8-nonempty'),
        pytest.param('Just("hello")', 'hello', 0, id='optional-string-nonempty'),
        pytest.param('Nothing(Utf8?)', '', 0, id='null-utf8'),
        pytest.param('Nothing(String?)', '', 0, id='null-string'),
        pytest.param('Just("hello"u)', '', 1, id='nonempty-vs-empty'),
        pytest.param('Just(""u)', 'hello', 1, id='empty-vs-nonempty'),
        pytest.param('Nothing(Utf8?)', 'hello', 1, id='null-vs-nonempty'),
        pytest.param('Just(0u)', '', 1, id='zero-vs-empty'),
        pytest.param('Just(false)', '', 1, id='false-vs-empty'),
        pytest.param('Just(Decimal("0", 22, 9))', '', 1, id='decimal-vs-empty'),
    ])
    def test_compare_value(self, tmp_path, expression, expected, diffs_count):
        run_path = tmp_path / 'run'
        run_path.mkdir()
        (run_path / 'query.sql').write_text(f'SELECT 1 AS id, {expression} AS value;\n')
        # Keep a second column so an empty value does not become an empty CSV line.
        (run_path / 'query.sql.result').write_text(f'id,value\n1,{expected}\n')
        result, rows = self.run_suite(tmp_path)
        query_rows = [row for row in rows if row['Query #'] == 'query.sql']
        assert len(query_rows) == 1, rows
        row = query_rows[0]
        assert int(row['SuccessCount'] or 0) == 1, result.std_err
        assert int(row['FailsCount'] or 0) == 0, result.std_err
        assert int(row['DiffsCount'] or 0) == diffs_count, result.std_err
        assert result.exit_code == (1 if diffs_count else 0), result.std_err

    @staticmethod
    def run_suite(tmp_path, *options):
        report_path = tmp_path / 'report.csv'
        result = yatest.common.execute(YdbCliHelper.get_cli_command() + [
            'workload', 'query', 'run', '--suite-path', str(tmp_path),
            '--check-canonical', '--iterations', '1',
            '--csv', str(report_path), '--output', str(tmp_path / 'results'), *options,
        ], check_exit_code=False)

        with report_path.open() as report:
            rows = list(csv.DictReader(report))
        return result, rows

    def test_filtered_suite_continues_after_query_error(self, tmp_path):
        run = tmp_path / 'run'
        run.mkdir()
        (run / 'archive.sql').write_text('SELECT * FROM missing_archive;')
        (run / 'legacy.sql').write_text('SELECT * FROM legacy_events;')
        # An event crosses the Unix epoch. The reference report uses signed
        # epoch units before 1970 and an ISO timestamp for the end of the event.
        (run / 'events.sql').write_text("""
            SELECT Date32("1969-12-31") AS day, $started AS started,
                   Timestamp64("1970-01-01T00:00:00.500000Z") AS finished,
                   Interval64("PT1.5S") AS elapsed;
        """)
        (run / 'events.sql.result').write_text(
            'day,started,finished,elapsed\n-1,-1,1970-01-01T00:00:00.500000Z,1500000\n'
        )
        result, rows = self.run_suite(
            tmp_path, '--exclude', 'legacy.sql', '--verbose', '--stats', 'profile',
            '--query-prefix', '$started = Datetime64("1969-12-31T23:59:59Z");',
            '--tx-mode', 'snapshot-ro', '--global-timeout', '5m', '--request-timeout', '2m',
        )
        assert result.exit_code == 1, result.std_err
        assert b'archive.sql:' in result.std_err and b'missing_archive' in result.std_err
        assert b'legacy_events' not in result.std_out + result.std_err
        assert b'$started = Datetime64' in result.std_out
        counts = {
            row['Query #']: tuple(int(row[field] or 0) for field in ('SuccessCount', 'FailsCount', 'DiffsCount'))
            for row in rows
        }
        assert 'legacy.sql' not in counts
        assert counts['archive.sql'] == (0, 1, 0), result.std_err
        assert counts['events.sql'] == (1, 0, 0), result.std_err
        assert counts['Sum'] == (1, 1, 0), result.std_err

    def test_compare_sales_report(self, tmp_path):
        init = tmp_path / 'init'
        init.mkdir()
        (init / 'tables.sql').write_text("""
            CREATE TABLE sales (store Uint32 NOT NULL, amount String, rate Double, PRIMARY KEY(store));
        """)
        source = tmp_path / 'import' / 'sales'
        source.mkdir(parents=True)
        data = 'store,amount,rate\n1,100.05,1.004\n2,80.00,1.0\n'
        (source / 'daily.csv').write_text(data)
        workload = YdbCliHelper.get_cli_command() + ['workload', 'query']
        upload = workload + ['import', '--suite-path', str(tmp_path), '--bulk-size', '1', '--upload-threads', '1']

        # Inspect the batches before creating the table. The combined CSV must have a single header.
        preview = tmp_path / 'preview'
        yatest.common.execute(upload + ['--file-output-path', str(preview)])
        assert (preview / 'sales').read_text() == data
        yatest.common.execute(workload + ['init', '--suite-path', str(tmp_path)])
        yatest.common.execute(upload)

        run = tmp_path / 'run'
        run.mkdir()
        # A dashboard checks the leading stores and a daily adjustment in separate result sets.
        (run / 'sales.sql').write_text("""
            SELECT store, CAST(amount AS Decimal(12, 2)) AS amount, rate FROM sales ORDER BY store;
            SELECT Date("2025-01-01") AS day, Decimal("-20.10", 12, 2) AS refund,
                   CAST(0.125 AS Float) AS fee;
        """)
        (run / 'sales.sql.result').write_text(
            'store,rate,amount\n1,1+-0.5%,100+-0.05\n...\n\n'
            'day,refund,fee\n2025-01-01,-20+-1%,0.12+-0.01\n'
        )

        # A changed total and a missing column are comparison failures, not execution errors.
        (run / 'total.sql').write_text('SELECT SUM(CAST(amount AS Decimal(12, 2))) AS total FROM sales;')
        (run / 'total.sql.result').write_text('total\n180+-0.01\n')
        # The first result matches. The missing column must be detected in the second.
        (run / 'orders.sql').write_text('SELECT 1 AS id; SELECT 2 AS id;')
        (run / 'orders.sql.result').write_text('id\n1\n...\n\nid,customer\n2,alice\n')

        result, rows = self.run_suite(tmp_path)
        assert result.exit_code == 1, result.std_err
        for query, diffs in [('sales.sql', 0), ('total.sql', 1), ('orders.sql', 1)]:
            row, = [r for r in rows if r['Query #'] == query]
            assert int(row['SuccessCount'] or 0) == 1, result.std_err
            assert int(row['FailsCount'] or 0) == 0, result.std_err
            assert int(row['DiffsCount'] or 0) == diffs, result.std_err
        assert b'180.05' in result.std_err and b'180+-0.01' in result.std_err
        assert b'Result 1: incorrect scheme, column customer not found in result' in result.std_err
