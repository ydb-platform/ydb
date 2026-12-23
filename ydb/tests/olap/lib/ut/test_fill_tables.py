import shlex
import shutil
import subprocess
from pathlib import Path

import pytest

from ydb.tests.olap.lib.remote_execution import ExecutionResult

from ydb.tests.olap.lib.fill_tables import TableFiller, _FillInputs, _run_idempotent
from ydb.tests.olap.lib.ydb_cluster import YdbCluster


def _node(host, disconnected=False, **ports):
    return YdbCluster.Node({
        'Disconnected': disconnected,
        'SystemState': {
            'Host': host,
            'Roles': ['Storage'],
            'Endpoints': [{'Name': name, 'Address': f':{port}'} for name, port in ports.items()],
        },
    })


@pytest.mark.parametrize(('endpoint', 'scheme'), [
    ('grpc://seed:1234', 'grpc'),
    ('GRPC://seed:1234', 'grpc'),
    ('grpcs://seed:1234', 'grpcs'),
    ('seed:1234', 'grpcs'),
    ('seed', 'grpcs'),
])
def test_discover_static_nodes_uses_matching_port(monkeypatch, endpoint, scheme):
    nodes = [
        _node('dual', grpc=2135, grpcs=2136),
        _node('plain-only', grpc=3135),
        _node('tls-only', grpcs=3136),
        _node('disconnected', disconnected=True, grpc=4135, grpcs=4136),
    ]
    monkeypatch.setattr(YdbCluster, 'ydb_endpoint', endpoint)
    monkeypatch.setattr(YdbCluster, 'ydb_mon_port', 8765)
    monkeypatch.setattr(YdbCluster, 'get_cluster_nodes', lambda **kwargs: nodes)

    expected = (
        {'dual': 'grpc://dual:2135', 'plain-only': 'grpc://plain-only:3135'} if scheme == 'grpc' else
        {'dual': 'grpcs://dual:2136', 'tls-only': 'grpcs://tls-only:3136'}
    )
    assert TableFiller._discover_static_nodes() == expected


@pytest.mark.parametrize('ports', [(2136, 9136), (9136, 2136), (2136, 2136)])
def test_discovery_checks_ambiguous_worker_ports(monkeypatch, ports):
    node = YdbCluster.Node({'SystemState': {
        'Host': 'worker',
        'Endpoints': [{'Name': 'grpcs', 'Address': f':{port}'} for port in ports],
    }})
    monkeypatch.setattr(YdbCluster, 'ydb_endpoint', 'seed:2136')
    monkeypatch.setattr(YdbCluster, 'ydb_mon_port', 8765)
    monkeypatch.setattr(YdbCluster, 'get_cluster_nodes', lambda **kwargs: [node])

    if ports[0] == ports[1]:
        assert TableFiller._discover_static_nodes() == {'worker': 'grpcs://worker:2136'}
    else:
        with pytest.raises(ValueError, match=r'worker advertises multiple grpcs ports .*--static-node'):
            TableFiller._discover_static_nodes()


@pytest.mark.parametrize('remote', [False, True])
@pytest.mark.parametrize('input_kind', ['explicit', 'sandbox-multifile', 'sandbox-archive'])
@pytest.mark.parametrize('bundled', [False, True])
def test_query_import_uses_selected_data(monkeypatch, tmp_path, remote, input_kind, bundled):
    from ydb.tests.olap.lib import fill_tables

    suite = tmp_path / 'source'
    schema = suite / 'init' / 'schema.sql'
    schema.parent.mkdir(parents=True)
    schema.write_text('schema')
    bundled_data = suite / 'import' / 'bundled_table'
    if bundled:
        bundled_data.mkdir(parents=True)
    data = tmp_path / 'selected'
    (data / 'selected_table').mkdir(parents=True)
    (data / 'selected_table' / 'data.csv').write_text('1\n')
    monkeypatch.chdir(tmp_path)
    imports = []

    def check_import(command):
        staged = Path(command[command.index('--suite-path') + 1])
        assert staged != suite
        assert (staged / 'init' / 'schema.sql').read_text() == 'schema'
        assert [entry.name for entry in (staged / 'import').iterdir()] == ['selected_table']
        imports.append(staged)

    def execute(host, command, **kwargs):
        if command[:2] == ['sh', '-c']:
            mkdir, download = command[2].split(' && exec ', 1)
            subprocess.run(shlex.split(mkdir), check=True)
            command = shlex.split(download)
            options = ['--untar'] if input_kind == 'sandbox-archive' else []
            assert command[:-2] == ['ya', 'download', *options, '--output']
            assert command[-1] == 'sbr:42'
            shutil.copytree(data, command[-2])
        elif command[0] == 'ydb':
            check_import(command)
        else:
            result = subprocess.run(command, check=True, capture_output=True, text=True)
            return ExecutionResult(result.stdout, result.stderr, False, 0)
        return ExecutionResult('', '', False, 0)

    class RemoteImport:
        return_code = 0

        def __init__(self, host, *command, env=None):
            check_import(command)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            pass

        def wait(self):
            return 0

    monkeypatch.setattr(fill_tables, 'execute_command', execute)
    monkeypatch.setattr(fill_tables, 'LongRemoteExecution', RemoteImport)
    monkeypatch.setattr(fill_tables, 'copy_file', lambda src, host, dst, **kwargs: shutil.copytree(src, dst))
    worker = fill_tables.Worker('worker', 'grpc://worker:2135', str(tmp_path / 'worker'), 'ydb', (), remote)
    explicit = input_kind == 'explicit'
    dataset = fill_tables.Dataset('query', 'target', suite_path=str(suite), input_path='selected' if explicit else '')
    multifile = input_kind == 'sandbox-multifile'
    resource = None if explicit else {'id': 42, 'file_name': '0' if multifile else 'archive.tar.gz', 'multifile': multifile}
    TableFiller('ydb', attempts=1)._import_part(dataset, worker, 0, 0, 1, resource)

    assert len(imports) == 1
    assert bundled_data.is_dir() == bundled
    assert not (suite / 'import' / 'selected_table').exists()


@pytest.mark.parametrize(('workload', 'scale', 'count'), [
    ('tpcds', '1.5', 1),
    ('tpcds', 0.1, 1),
    ('tpcds', '2.0', 2),
    ('tpch', '0.1', 2),
])
def test_generator_worker_count(monkeypatch, workload, scale, count):
    from ydb.tests.olap.lib.fill_tables import Dataset

    filler = TableFiller('ydb')
    filler.workers = ['worker1', 'worker2']
    calls = []
    monkeypatch.setattr(filler, '_import_part', lambda dataset, worker, index, part, total, resource: calls.append((worker, part, total)))

    filler._fill(Dataset(workload, 'target', scale=scale), 0, None)

    assert sorted(calls) == [(f'worker{i + 1}', i, count) for i in range(count)]


@pytest.mark.parametrize('paths', [('data', '/Root/db/data'), ('/Root/db/data', 'data/child')])
def test_fill_rejects_overlapping_paths(monkeypatch, paths):
    from ydb.tests.olap.lib.fill_tables import Dataset

    monkeypatch.setattr(YdbCluster, 'ydb_database', '/Root/db')
    monkeypatch.setattr(YdbCluster, '_tables_path', 'test-prefix')
    with pytest.raises(ValueError, match='non-overlapping'):
        TableFiller('ydb').fill([Dataset('tpch', path) for path in paths])


def test_fill_normalizes_absolute_path(monkeypatch):
    from ydb.tests.olap.lib import fill_tables

    monkeypatch.setattr(YdbCluster, 'ydb_database', '/Root/db')
    monkeypatch.setattr(YdbCluster, '_tables_path', 'test-prefix')
    filler = TableFiller('ydb')
    filler.workers = []
    calls = []
    monkeypatch.setattr(filler, 'init', lambda dataset: calls.append(dataset.path))
    monkeypatch.setattr(filler, '_fill', lambda dataset, *args: calls.append(dataset.path))

    def execute(host, command, **kwargs):
        assert command[-1] == '/Root/db/data'
        return ExecutionResult('{"type":"directory"}', '', False, 0)

    monkeypatch.setattr(fill_tables, 'execute_command', execute)

    filler.fill([fill_tables.Dataset('tpch', '/Root/db/data/')])

    assert calls == ['data', 'data']


def test_wait_column_compaction_checks_all_tables_until_idle_together():
    from ydb.tests.olap.lib.compaction import wait_column_compaction

    tables = ['/Root/db/first', '/Root/db/second']
    pending_counts = iter([(0, 1), (1, 0), (0, 0)])

    def execute(query, remaining):
        assert all(f'{table}/.sys/' in query for table in tables)
        return [{'table_path': table, 'pending': pending} for table, pending in zip(tables, next(pending_counts))]

    wait_column_compaction(tables, execute, timeout=10, interval=0)
    assert next(pending_counts, None) is None


def test_compaction_poll_timeout_restarts_stability_window(monkeypatch):
    from types import SimpleNamespace
    from ydb.tests.olap.lib import compaction

    clock = [0]
    polls = []

    def advance(seconds):
        clock[0] += seconds

    monkeypatch.setattr(compaction, 'time', SimpleNamespace(monotonic=lambda: clock[0], sleep=advance))

    def execute(query, remaining):
        polls.append(clock[0])
        if len(polls) == 4:
            advance(60)
            raise subprocess.TimeoutExpired('ydb', 60)
        return [{'table_path': 'hits', 'pending': 0, 'portions': 2, 'fingerprint': 1}]

    compaction.wait_column_compaction(['hits'], execute, timeout=360, interval=30, stable_for=120)
    assert polls == [0, 30, 60, 90, 150, 180, 210, 240, 270]


def test_compaction_poll_timeouts_share_deadline(monkeypatch):
    from types import SimpleNamespace
    from ydb.tests.olap.lib import compaction

    clock = [0]
    budgets = []

    def advance(seconds):
        clock[0] += seconds

    monkeypatch.setattr(compaction, 'time', SimpleNamespace(monotonic=lambda: clock[0], sleep=advance))

    def execute(query, remaining):
        budgets.append(remaining)
        advance(min(60, remaining))
        raise subprocess.TimeoutExpired('ydb', min(60, remaining))

    with pytest.raises(TimeoutError, match='Compaction timed out for hits'):
        compaction.wait_column_compaction(['hits'], execute, timeout=75, interval=30)
    assert budgets == [75, 15]
    assert clock[0] == 75


@pytest.mark.parametrize(('timeout', 'error'), [
    (None, subprocess.TimeoutExpired('ydb', 60)),
    (120, subprocess.CalledProcessError(1, 'ydb')),
    (120, ValueError('invalid JSON')),
])
def test_compaction_poll_propagates_non_retryable_errors(timeout, error):
    from ydb.tests.olap.lib.compaction import wait_column_compaction

    def execute(query, remaining):
        raise error

    with pytest.raises(type(error)):
        wait_column_compaction(['hits'], execute, timeout=timeout)


def test_slow_poll_does_not_complete_stability_window(monkeypatch):
    from types import SimpleNamespace
    from ydb.tests.olap.lib import compaction

    clock = [0]

    def advance(seconds):
        clock[0] += seconds

    monkeypatch.setattr(compaction, 'time', SimpleNamespace(monotonic=lambda: clock[0], sleep=advance))

    def execute(query, remaining):
        start = clock[0]
        if start == 90:
            advance(40)
        return [{'table_path': 'a', 'pending': 0, 'portions': 2, 'fingerprint': int(start >= 110)}]

    compaction.wait_column_compaction(['a'], execute, timeout=360, interval=30, stable_for=120)
    assert clock[0] == 250


def test_column_compaction_polls_at_end_of_stability_window(monkeypatch):
    from types import SimpleNamespace
    from ydb.tests.olap.lib import compaction

    clock = [0]
    polls = []

    def advance(seconds):
        clock[0] += seconds

    monkeypatch.setattr(compaction, 'time', SimpleNamespace(monotonic=lambda: clock[0], sleep=advance))

    def execute(query, remaining):
        polls.append(clock[0])
        advance({0: 49, 94: 14}.get(clock[0], 0))
        return [{'table_path': 'a', 'pending': 0, 'portions': 2, 'fingerprint': 1}]

    compaction.wait_column_compaction(['a'], execute, timeout=120, interval=15, stable_for=60)
    assert polls == [0, 64, 79, 94, 109]


def test_base_statistics_skips_wait_when_cbo_is_disabled(monkeypatch, caplog):
    from concurrent.futures import Future
    from unittest.mock import MagicMock
    from ydb.tests.olap.lib import fill_tables

    pool = MagicMock()
    session = pool.checkout.return_value.__enter__.return_value
    session.last_query_stats.query_plan = '{"Plan":{"Operators":[{"Name":"TableFullScan"}]}}'
    monkeypatch.setattr(fill_tables, 'sleep', lambda delay: pytest.fail('Unexpected statistics wait'))
    fill_tables._wait_base_statistics(pool, ['table'], 300, Future())
    session.execute.assert_called_once()
    assert 'TableFullScan has no E-Size' in caplog.text


def test_base_statistics_retries_placeholder_with_remaining_timeout(monkeypatch):
    from concurrent.futures import Future
    from unittest.mock import MagicMock
    from ydb.tests.olap.lib import fill_tables

    clock = [0]
    pool = MagicMock()
    session = pool.checkout.return_value.__enter__.return_value
    plans = iter([
        '{"Plan":{"Operators":[{"Name":"TableFullScan","E-Size":"100000","E-Rows":"1000"}]}}',
        '{"Plan":{"Operators":[{"Name":"TableFullScan","E-Size":"100000","E-Rows":"999"}]}}',
    ])

    def advance(seconds):
        clock[0] += seconds

    def execute(query, **kwargs):
        assert kwargs['exec_mode'] == fill_tables.QueryExecMode.EXPLAIN
        session.last_query_stats.query_plan = next(plans)
        return []

    pool.checkout.side_effect = lambda **kwargs: (advance(1), pool.checkout.return_value)[1]
    session.execute.side_effect = execute
    monkeypatch.setattr(fill_tables, 'monotonic', lambda: clock[0])
    monkeypatch.setattr(fill_tables, 'sleep', advance)
    fill_tables._wait_base_statistics(pool, ['table'], 20, Future())
    assert [call.kwargs['settings'].timeout for call in session.execute.call_args_list] == [19, 13]


def test_failed_compaction_prevents_analysis(monkeypatch):
    from unittest.mock import MagicMock
    from ydb.tests.olap.lib import fill_tables

    pool = MagicMock()
    monkeypatch.setattr(fill_tables, '_cli_token_env', lambda: {})
    monkeypatch.setattr(YdbCluster, 'get_ydb_driver', lambda: object())
    monkeypatch.setattr(fill_tables.ydb, 'QuerySessionPool', lambda driver: pool)
    monkeypatch.setattr(fill_tables, 'execute_command', lambda *a, **k: ExecutionResult('{"type":"table"}', '', False, 0))

    def fail(*args, **kwargs):
        raise RuntimeError('Compact is not allowed')

    monkeypatch.setattr(fill_tables, 'force_datashard_compact_sdk', fail)
    monkeypatch.setattr(fill_tables, '_wait_base_statistics', lambda *a, compaction, **kw: compaction.exception(timeout=5))
    with pytest.raises(RuntimeError, match='Compact is not allowed'):
        TableFiller('ydb')._wait_compaction(fill_tables.Dataset('clickbench', 'hits'), 60, 'sdk')
    pool.__enter__.return_value.execute_with_retries.assert_not_called()


def test_column_compaction_waits_for_stable_active_portions(monkeypatch):
    from types import SimpleNamespace
    from ydb.tests.olap.lib import compaction

    clock = [0]

    def sleep(seconds):
        clock[0] += seconds

    monkeypatch.setattr(compaction, 'time', SimpleNamespace(monotonic=lambda: clock[0], sleep=sleep))

    def execute(query, remaining):
        assert 'primary_index_portion_stats' in query
        assert 'Activity = 1' in query
        return [
            {'table_path': 'a', 'pending': int(clock[0] == 60), 'portions': 2, 'fingerprint': 1},
            {'table_path': 'b', 'pending': 0, 'portions': 3, 'fingerprint': 2 if clock[0] < 180 else 3},
        ]

    compaction.wait_column_compaction(['a', 'b'], execute, timeout=360, interval=30, stable_for=120)
    assert clock[0] == 300
    clock[0] = 0
    with pytest.raises(TimeoutError, match='Compaction timed out'):
        compaction.wait_column_compaction(['a', 'b'], execute, timeout=200, interval=30, stable_for=120)


@pytest.mark.parametrize('workload', ['clickbench', 'query'])
def test_fill_validates_all_explicit_inputs_before_clear(monkeypatch, tmp_path, workload):
    from ydb.tests.olap.lib.fill_tables import Dataset

    invalid_input = tmp_path / 'invalid'
    if workload == 'query':
        invalid_input.write_text('A query suite requires an import directory')
    filler = TableFiller('ydb')
    filler.workers = []
    monkeypatch.setattr(filler, 'init', lambda dataset: pytest.fail(f'Unexpected init for {dataset.path}'))

    with pytest.raises(ValueError, match='input_path for second'):
        filler.fill([
            Dataset('clickbench', 'first', input_path=str(tmp_path), clear=True),
            Dataset(workload, 'second', input_path=str(invalid_input), clear=True),
        ])


@pytest.mark.parametrize(('workload', 'tables', 'invalid'), [
    ('tpch', 'order_line, nation order_lnie', 'order_lnie'),
    ('tpch', 'orders', 'orders'),
    ('tpcds', 'household_demo, store_sales store_retruns', 'store_retruns'),
    ('tpcds', 'catalog_returns', 'catalog_returns'),
])
def test_fill_validates_generator_selectors_before_any_init(monkeypatch, workload, tables, invalid):
    from ydb.tests.olap.lib.fill_tables import Dataset

    filler = TableFiller('ydb')
    monkeypatch.setattr(filler, 'init', lambda dataset: pytest.fail(f'Unexpected init for {dataset.path}'))

    with pytest.raises(ValueError, match=rf'Unknown {workload} --tables selectors for second: {invalid}$'):
        filler.fill([
            Dataset('tpch', 'first', tables='order_line, part_psupp', clear=True),
            Dataset(workload, 'second', tables=tables, clear=True),
        ])


@pytest.mark.parametrize(('workload', 'options', 'error'), [
    ('tpch', {'scale': 'sf1'}, 'scale for tpch dataset second'),
    ('tpcds', {'scale': 'NaN'}, 'scale for tpcds dataset second'),
    ('tpch', {'init_scale': 'sf1'}, 'init_scale for tpch dataset second'),
    ('tpch', {'datetime_types': 'dt16'}, 'Invalid datetime_types'),
    ('tpcds', {'float_mode': 'float'}, 'Invalid float_mode'),
    ('tpch', {'import_options': ('--bulk-size', 'oops')}, '--bulk-size .* positive integer'),
    ('tpcds', {'import_options': ('--max-in-flight', '4294967296')}, '--max-in-flight .* positive integer'),
    ('clickbench', {'tables': 'hits'}, '--tables is unsupported'),
    ('tpch', {'input_path': 'input.csv'}, 'input_path is unsupported for tpch dataset second'),
    ('tpcds', {'input_path': 'input.csv'}, 'input_path is unsupported for tpcds dataset second'),
    ('tpch', {'suite_path': 'suite'}, 'suite_path is unsupported for tpch dataset second'),
])
def test_fill_rejects_invalid_options_before_deploying_workers(monkeypatch, workload, options, error):
    from ydb.tests.olap.lib.fill_tables import Dataset

    filler = TableFiller('ydb')
    monkeypatch.setattr(filler, '_deploy_workers', lambda: pytest.fail('Unexpected deployment'))
    monkeypatch.setattr(filler, 'init', lambda dataset: pytest.fail(f'Unexpected init for {dataset.path}'))
    with pytest.raises(ValueError, match=error):
        filler.fill([Dataset('tpch', 'first', clear=True), Dataset(workload, 'second', clear=True, **options)])


@pytest.mark.parametrize(('with_table_data', 'tables', 'error'), [
    (False, '', 'No table import data'),
    (True, '', None),
    (True, 'populated', None),
    (True, 'populated, empty', 'for tables: empty'),
])
def test_validate_query_input(monkeypatch, tmp_path, with_table_data, tables, error):
    from ydb.tests.olap.lib import fill_tables

    import_path = tmp_path / 'import'
    (import_path / 'empty').mkdir(parents=True)
    (import_path / 'empty' / 'empty.csv').touch()
    (import_path / 'root.csv').write_text('1')
    if with_table_data:
        (import_path / 'populated').mkdir()
        (import_path / 'populated' / 'data.tsv').write_text('1')

    def execute(host, command, **kwargs):
        result = subprocess.run(command, check=True, capture_output=True, text=True)
        return ExecutionResult(result.stdout, result.stderr, False, 0)

    monkeypatch.setattr(fill_tables, 'execute_command', execute)
    if error:
        with pytest.raises(ValueError, match=error):
            TableFiller._validate_query_input('worker', str(tmp_path), tables)
    else:
        TableFiller._validate_query_input('worker', str(tmp_path), tables)


@pytest.mark.parametrize('workload', ['clickbench', 'query'])
@pytest.mark.parametrize('extra', ['README.txt', 'nested'])
def test_fill_rejects_unsupported_import_entries_before_clear(monkeypatch, tmp_path, workload, extra):
    from ydb.tests.olap.lib import fill_tables

    suite = tmp_path / 'suite'
    data = tmp_path / 'data'
    if workload == 'query':
        (suite / 'init').mkdir(parents=True)
        (suite / 'init' / 'schema.sql').write_text('CREATE TABLE hits (id Uint64, PRIMARY KEY (id));')
        data = suite / 'import' / 'hits'
    data.mkdir(parents=True)
    (data / 'rows.csv').write_text('1')
    if extra == 'nested':
        (data / extra).mkdir()
    else:
        (data / extra).write_text('documentation')

    def execute(host, command, **kwargs):
        result = subprocess.run(command, check=True, capture_output=True, text=True)
        return ExecutionResult(result.stdout, result.stderr, False, 0)

    monkeypatch.setattr(fill_tables, 'execute_command', execute)
    filler = TableFiller('ydb')
    filler.workers = [fill_tables.Worker('localhost', 'grpc://localhost:2135', str(tmp_path / 'worker'), 'ydb', (), False)]
    monkeypatch.setattr(filler, 'init', lambda dataset: pytest.fail('Unexpected init before file validation'))
    dataset_options = {'suite_path': str(suite)} if workload == 'query' else {'input_path': str(data)}
    with pytest.raises(ValueError, match=rf'Unsupported import entry on localhost: .*{extra}$'):
        filler.fill([fill_tables.Dataset(workload, 'hits', clear=True, **dataset_options)])


@pytest.mark.parametrize('auth', ['token-file', 'environment'])
def test_monitoring_token_reaches_viewer_and_legacy_compaction(monkeypatch, tmp_path, auth):
    from ydb.tests.olap.lib import compaction, ydb_cluster

    monkeypatch.setattr(ydb_cluster, 'get_external_param', lambda name, default: default)
    monkeypatch.setenv('YDB_TOKEN', 'test-token')
    token_file = None
    if auth == 'token-file':
        path = tmp_path / 'token'
        path.write_text('test-token\n')
        token_file = str(path)
        monkeypatch.setenv('YDB_TOKEN', 'unused-env-token')
        monkeypatch.setenv('OLAP_YDB_OAUTH', 'fallback-token')
    else:
        monkeypatch.delenv('OLAP_YDB_OAUTH', raising=False)
    monkeypatch.setattr(YdbCluster, 'ydb_endpoint', 'grpc://seed:2135')
    monkeypatch.setattr(YdbCluster, 'ydb_mon_port', 8765)
    monkeypatch.setattr(YdbCluster, '_monitoring_scheme', None)
    calls = []

    class Response:
        text = 'Table will be compacted in the near future'
        is_redirect = False

        def close(self):
            pass

        def raise_for_status(self):
            pass

        def json(self):
            return {'Nodes': [], 'PathDescription': {'TablePartitions': [{'DatashardId': 42}]}}

    def get(url, *, headers, **kwargs):
        assert kwargs['verify'] is True
        assert kwargs['allow_redirects'] is False
        assert url.startswith('https://')
        expected = {} if url == 'https://seed:8765/' else {'Authorization': 'Bearer test-token'}
        assert headers == expected
        calls.append(url)
        return Response()

    monkeypatch.setattr(ydb_cluster.requests, 'get', get)
    monkeypatch.setattr(compaction.time, 'sleep', lambda seconds: None)
    assert TableFiller._discover_static_nodes(token_file) == {}
    compaction.force_datashard_compact_legacy(['/Root/db/table'], 10, threads=1, token_file=token_file)

    assert calls.count('https://seed:8765/') == 1
    assert YdbCluster._get_service_url('worker', 8766, probe=True) == 'https://worker:8766'
    assert any('/viewer/json/nodes' in url for url in calls)
    assert any('/viewer/json/describe' in url for url in calls)
    assert any('force_compaction=' in url for url in calls)
    assert any('/tablets/executorInternals' in url and 'force_compaction=' not in url for url in calls)

    monkeypatch.setattr(ydb_cluster, 'get_external_param', lambda name, default: token_file if name == 'ydb-token-file' else default)
    assert YdbCluster.monitoring_headers() == {'Authorization': 'Bearer test-token'}


def test_monitoring_does_not_send_service_account_key(monkeypatch, tmp_path):
    key = tmp_path / 'key.json'
    key.write_text('{"private_key":"test-key"}')
    monkeypatch.delenv('OLAP_YDB_OAUTH', raising=False)
    monkeypatch.delenv('YDB_TOKEN', raising=False)
    monkeypatch.setattr(YdbCluster, 'ydb_iam_file', str(key))

    assert YdbCluster.monitoring_headers() == {}


@pytest.mark.parametrize(('workload', 'selection', 'row_names', 'column_names'), [
    ('tpch', 'nation, order_line', ['nation', 'orders'], ['lineitem']),
    ('tpcds', 'store_sales', [], ['store_sales', 'store_returns']),
    ('tpch', '', ['nation', 'orders', 'supplier'], ['lineitem']),
    ('query', '', ['nation'], []),
])
def test_compaction_uses_import_table_selection(monkeypatch, workload, selection, row_names, column_names):
    import json
    from ydb.tests.olap.lib import fill_tables

    monkeypatch.setattr(YdbCluster, 'ydb_database', 'Root/db')
    monkeypatch.setattr(YdbCluster, 'ydb_mon_port', 8765)
    entries = [
        {'path': name, 'type': kind}
        for kind, names in [
            ('table', ['nation', 'orders', 'supplier', 'other/nation']),
            ('column-table', ['lineitem', 'store_sales', 'store_returns']),
        ]
        for name in names
    ]
    observed = {}
    queries = []

    from unittest.mock import MagicMock

    from threading import Event

    analysis_started = Event()

    def wait_for_columns(tables, *args, **kwargs):
        observed['column'] = tables
        assert analysis_started.wait(timeout=5)

    def execute_query(query, **kwargs):
        analysis_started.set()
        queries.append(query)

    pool = MagicMock()
    session = pool.__enter__.return_value.checkout.return_value.__enter__.return_value
    session.last_query_stats.query_plan = '{"Plan":{"Operators":[{"Name":"TableFullScan","E-Size":123}]}}'
    pool.__enter__.return_value.execute_with_retries.side_effect = execute_query
    monkeypatch.setattr(fill_tables, '_cli_token_env', lambda: {})
    monkeypatch.setattr(YdbCluster, 'get_ydb_driver', lambda: object())
    monkeypatch.setattr(fill_tables.ydb, 'QuerySessionPool', lambda driver: pool)
    monkeypatch.setattr(fill_tables, 'execute_command', lambda *args, **kwargs: ExecutionResult(json.dumps(entries), '', False, 0))
    monkeypatch.setattr(fill_tables, 'force_datashard_compact_legacy', lambda tables, *a, **k: observed.update(row=tables))
    monkeypatch.setattr(fill_tables, 'wait_column_compaction', wait_for_columns)

    filler = TableFiller('ydb')
    filler._wait_compaction(fill_tables.Dataset(workload, 'data', tables=selection), 60, 'legacy',
                            imported_tables={'nation'} if workload == 'query' else None)

    assert observed.get('row', []) == [f'/Root/db/data/{name}' for name in row_names]
    assert observed.get('column', []) == [f'/Root/db/data/{name}' for name in column_names]
    assert sorted(queries) == sorted(f'ANALYZE `/Root/db/data/{name}`;' for name in row_names + column_names)
    assert sorted(call.args[0] for call in session.execute.call_args_list) == sorted(
        f'SELECT * FROM `/Root/db/data/{name}`' for name in row_names + column_names
    )


def test_cli_zero_compaction_timeout_skips_compaction(monkeypatch):
    import sys
    from ydb.tests.olap.lib import fill_tables

    monkeypatch.setattr(sys, 'argv', [
        'fill-tables', '--cli', 'ydb', '--endpoint', 'grpc://localhost:2135', '--database', '/Root/db',
        '--dataset', '{"workload":"tpch","path":"data"}', '--compaction-timeout', '0',
    ])
    monkeypatch.setattr(YdbCluster, 'reset', lambda *args: None)
    monkeypatch.setattr(TableFiller, '__enter__', lambda self: self)
    monkeypatch.setattr(TableFiller, '__exit__', lambda *args: None)
    monkeypatch.setattr(TableFiller, '_deploy_workers', lambda self: None)
    monkeypatch.setattr(TableFiller, 'init', lambda self, dataset: None)
    monkeypatch.setattr(TableFiller, '_wait_compaction', lambda *args: pytest.fail('Unexpected compaction'))
    loaded = []
    monkeypatch.setattr(TableFiller, '_fill', lambda self, dataset, *args: loaded.append(dataset.path))

    fill_tables.main()

    assert loaded == ['data']


def test_monitoring_confirms_plain_http_and_omits_authorization(monkeypatch):
    from ydb.tests.olap.lib import ydb_cluster

    calls = []

    def get(url, *, headers, **options):
        assert headers == {}
        calls.append(url)
        if url.startswith('https://'):
            raise ydb_cluster.requests.exceptions.SSLError('WRONG_VERSION_NUMBER')
        return type('Response', (), {'close': lambda self: None, 'is_redirect': False})()

    monkeypatch.setattr(ydb_cluster.requests, 'get', get)
    monkeypatch.setattr(YdbCluster, 'ydb_endpoint', 'grpc://[2001:db8::1]:2135')
    monkeypatch.setattr(YdbCluster, 'ydb_mon_port', 8765)
    monkeypatch.setattr(YdbCluster, '_monitoring_scheme', None)

    url = YdbCluster._get_service_url('2001:db8::2', 8766, probe=True)
    monkeypatch.setenv('YDB_TOKEN', 'test-token')
    monkeypatch.delenv('OLAP_YDB_OAUTH', raising=False)
    YdbCluster.monitoring_get(url + '/counters/json', headers=YdbCluster.monitoring_headers())
    assert YdbCluster._get_service_url(probe=True) == 'http://[2001:db8::1]:8765'
    assert calls == ['https://[2001:db8::1]:8765/', 'http://[2001:db8::1]:8765/', 'http://[2001:db8::2]:8766/counters/json']


@pytest.mark.parametrize('error_name', ['SSLError', 'ConnectTimeout'])
def test_monitoring_never_downgrades_on_certificate_failure_or_timeout(monkeypatch, error_name):
    from ydb.tests.olap.lib import ydb_cluster

    error_type = getattr(ydb_cluster.requests.exceptions, error_name)

    def get(url, **kwargs):
        assert url.startswith('https://')
        raise error_type('certificate verification failed or timed out')

    monkeypatch.setattr(ydb_cluster.requests, 'get', get)
    monkeypatch.setattr(YdbCluster, '_monitoring_scheme', None)
    with pytest.raises(error_type):
        YdbCluster._get_service_url(probe=True)
    assert YdbCluster._monitoring_scheme is None


@pytest.mark.parametrize('location', ['/viewer/nodes', 'http://seed:8765/viewer/nodes', 'https://other:8765/viewer/nodes'])
def test_monitoring_redirect_keeps_scheme_and_authority(monkeypatch, location):
    from ydb.tests.olap.lib import ydb_cluster

    calls = []

    def get(url, *, headers, **options):
        assert headers == {'Authorization': 'Bearer test-token'}
        calls.append(url)
        response = ydb_cluster.requests.Response()
        response.status_code = 307 if len(calls) == 1 else 200
        response.headers['Location'] = location
        response._content = b''
        response._content_consumed = True
        return response

    monkeypatch.setattr(ydb_cluster.requests, 'get', get)
    url = 'https://seed:8765/viewer/json/nodes'
    headers = {'Authorization': 'Bearer test-token'}
    if location.startswith('/'):
        assert YdbCluster.monitoring_get(url, headers=headers).status_code == 200
        assert calls == [url, 'https://seed:8765/viewer/nodes']
    else:
        with pytest.raises(ValueError, match='changed the scheme or authority'):
            YdbCluster.monitoring_get(url, headers=headers)
        assert calls == [url]


def test_query_replacement_is_validated_before_init(monkeypatch, tmp_path):
    from ydb.tests.olap.lib import fill_tables

    suite = tmp_path / 'suite'
    (suite / 'init').mkdir(parents=True)
    (suite / 'init' / 'schema.sql').write_text('CREATE TABLE first (id Uint64, PRIMARY KEY (id));')
    table = suite / 'import' / 'first'
    table.mkdir(parents=True)
    (table / 'rows.csv').write_text('1')
    filler = TableFiller('ydb')
    filler.workers = [fill_tables.Worker('localhost', 'grpc://localhost:2135', str(tmp_path / 'worker'), 'ydb', (), False)]

    def execute(host, command, **kwargs):
        result = subprocess.run(command, check=True, capture_output=True, text=True)
        return ExecutionResult(result.stdout, result.stderr, False, 0)

    monkeypatch.setattr(fill_tables, 'execute_command', execute)
    monkeypatch.setattr(filler, 'init', lambda dataset: pytest.fail('Init must not run before import validation'))
    with pytest.raises(ValueError, match='for tables: second'):
        filler.fill([fill_tables.Dataset('query', 'data', suite_path=str(suite), tables='first,second', clear=True)])


@pytest.mark.parametrize(('iam_token', 'expected_token'), [(None, 'ydb-token'), ('iam-token', 'iam-token')])
def test_sdk_compaction_uses_cli_environment_token(monkeypatch, iam_token, expected_token):
    from unittest.mock import MagicMock, Mock
    from ydb.tests.olap.lib import fill_tables

    monkeypatch.setenv('YDB_TOKEN', 'ydb-token')
    monkeypatch.delenv('IAM_TOKEN', raising=False)
    if iam_token:
        monkeypatch.setenv('IAM_TOKEN', iam_token)
    driver = Mock()
    connect = Mock(return_value=driver)
    compact = Mock()
    pool = MagicMock()
    session = pool.__enter__.return_value.checkout.return_value.__enter__.return_value
    session.last_query_stats.query_plan = '{"Plan":{"Operators":[{"Name":"TableFullScan","E-Size":123}]}}'
    sessions = Mock(return_value=pool)
    monkeypatch.setattr(fill_tables.ydb, 'QuerySessionPool', sessions)
    monkeypatch.setattr(YdbCluster, '_create_ydb_driver', connect)
    monkeypatch.setattr(fill_tables, 'force_datashard_compact_sdk', compact)
    monkeypatch.setattr(fill_tables, 'execute_command', lambda *a, **k: ExecutionResult('{"type":"table"}', '', False, 0))
    filler = TableFiller('ydb')

    filler._wait_compaction(fill_tables.Dataset('clickbench', 'hits'), 60, 'sdk')

    connect.assert_called_once_with(YdbCluster.ydb_endpoint, filler.database, oauth=expected_token, iam_file=None)
    assert compact.call_args.args[0] is driver
    sessions.assert_called_once_with(driver)
    pool.__enter__.return_value.execute_with_retries.assert_called_once()
    driver.stop.assert_called_once_with()


def test_legacy_compaction_does_not_start_queued_tablets_after_deadline(monkeypatch):
    from types import SimpleNamespace
    from ydb.tests.olap.lib import compaction

    clock = [0]
    started = []
    monkeypatch.setattr(compaction, 'time', SimpleNamespace(monotonic=lambda: clock[0], ctime=compaction.time.ctime))
    monkeypatch.setattr(compaction.YdbCluster, 'monitoring_headers', lambda *a: {})
    monkeypatch.setattr(compaction.YdbCluster, '_get_service_url', lambda **k: 'http://localhost:8765')
    monkeypatch.setattr(compaction, 'describe_table', lambda *a, **k: {
        'PathDescription': {'TablePartitions': [{'DatashardId': 1}, {'DatashardId': 2}]},
    })
    monkeypatch.setattr(compaction, 'tablet_internals', lambda *a, **k: '')

    def compact(tablet_id, deadline, **kwargs):
        assert deadline == 5
        started.append(tablet_id)
        clock[0] = 5

    monkeypatch.setattr(compaction, 'force_compact', compact)
    with pytest.raises(TimeoutError, match='deadline'):
        compaction.force_datashard_compact_legacy(['table'], 5, threads=1)
    assert started == [1]


@pytest.mark.parametrize(('remote', 'auth', 'expected_env'), [
    (True, (), {'YDB_TOKEN': 'test-token'}),
    (True, ('--token-file', '/tmp/token'), None),
    (False, (), None),
])
def test_import_passes_environment_token_only_to_remote_cli_without_auth_file(monkeypatch, remote, auth, expected_env):
    from ydb.tests.olap.lib import fill_tables

    monkeypatch.setenv('YDB_TOKEN', 'test-token')
    monkeypatch.delenv('IAM_TOKEN', raising=False)
    calls = []

    class RemoteImport:
        return_code = 0

        def __init__(self, host, *command, env):
            calls.append(env)
            assert 'test-token' not in command

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            pass

        def wait(self):
            return 0

    def execute(host, command, **options):
        assert host == 'localhost'
        calls.append(None)
        return ExecutionResult('', '', False, 0)

    monkeypatch.setattr(fill_tables, 'LongRemoteExecution', RemoteImport)
    monkeypatch.setattr(fill_tables, 'execute_command', execute)
    worker = fill_tables.Worker('worker', 'grpc://worker:2135', '/tmp/worker', 'ydb', auth, remote)
    dataset = fill_tables.Dataset('tpch', 'data')
    TableFiller('ydb')._import_part(dataset, worker, 0, 0, 1, None, prepared=(['ydb'], '/tmp/worker', set()))
    assert calls == [expected_env]


def test_discovery_retries_transient_monitoring_probe(monkeypatch):
    from ydb.tests.olap.lib import ydb_cluster

    calls = []
    now = [0]

    def get(url, *, timeout, **options):
        calls.append((url, timeout))
        if len(calls) == 1:
            raise ydb_cluster.requests.exceptions.ConnectTimeout('try again')
        response = ydb_cluster.requests.Response()
        response.status_code = 200
        response._content = b'{"Nodes": []}'
        response._content_consumed = True
        return response

    monkeypatch.setenv('WAIT_CLUSTER_ALIVE_TIMEOUT', '4')
    monkeypatch.setattr(ydb_cluster, 'time', lambda: now[0])
    monkeypatch.setattr(ydb_cluster, 'sleep', lambda delay: now.__setitem__(0, now[0] + delay))
    monkeypatch.setattr(ydb_cluster.requests, 'get', get)
    monkeypatch.setattr(YdbCluster, 'ydb_endpoint', 'grpc://seed:2135')
    monkeypatch.setattr(YdbCluster, 'ydb_mon_port', 8765)
    monkeypatch.setattr(YdbCluster, '_monitoring_scheme', None)

    assert YdbCluster.get_cluster_nodes(headers={}) == []
    assert YdbCluster.get_cluster_nodes(headers={}) == []
    assert calls == [
        ('https://seed:8765/', 4),
        ('https://seed:8765/', 2),
        ('https://seed:8765/viewer/json/nodes?', 2),
        ('https://seed:8765/viewer/json/nodes?', 4),
    ]


@pytest.mark.parametrize('recovers', [True, False])
def test_remote_import_rechecks_same_process_after_ssh_failure(monkeypatch, recovers):
    from ydb.tests.olap.lib import fill_tables, remote_execution

    now = [0]
    starts = []
    polls = []
    cleanups = []
    home = '/tmp/import-worker'
    run_dir = '/tmp/remote-process'

    def start(execution):
        starts.append(execution)
        execution._directory = run_dir
        execution._pid_path = f'{run_dir}/pid'
        execution._return_code_path = f'{run_dir}/rc'
        execution._out_path = f'{run_dir}/out'
        execution._err_path = f'{run_dir}/err'

    def execute(host, command, **options):
        assert host == 'worker'
        if isinstance(command, str):
            assert f'{run_dir}/pid' in command
            assert options['timeout'] <= 30
            assert options['capture_with_pipes']
            polls.append(command)
            if len(polls) == 1:
                return ExecutionResult('', 'connection lost', False, 255)
            if len(polls) == 2 or not recovers:
                now[0] += options['timeout']
                return ExecutionResult('', 'connection timed out', True, None)
            return ExecutionResult('0', '', False, 0)
        if command[0] == 'rm':
            cleanups.append(command[-1])
        else:
            assert command == ['cat', f'{run_dir}/out'] or command == ['cat', f'{run_dir}/err']
        return ExecutionResult('', '', False, 0)

    monkeypatch.setattr(remote_execution.LongRemoteExecution, 'start', start)
    monkeypatch.setattr(remote_execution, 'execute_command', execute)
    monkeypatch.setattr(remote_execution, 'monotonic', lambda: now[0])
    monkeypatch.setattr(remote_execution, 'sleep', lambda delay: now.__setitem__(0, now[0] + delay))
    filler = TableFiller('ydb')
    monkeypatch.setattr(filler, '_cleanup', lambda host, directory: cleanups.append(directory))
    worker = fill_tables.Worker('worker', 'grpc://worker:2135', home, 'ydb', (), True)
    dataset = fill_tables.Dataset('tpch', 'data')

    def import_part():
        with _FillInputs() as inputs:
            inputs.callback(filler._cleanup_worker, worker.host, '/dev/shm/first', home, inputs.pending_workers)
            filler._import_part(dataset, worker, 0, 0, 1, None, prepared=(['ydb'], home, set()), inputs=inputs)

    if recovers:
        import_part()
        assert len(polls) == 3
        assert cleanups == [run_dir, '/dev/shm/first']
    else:
        with pytest.raises(remote_execution.RemoteProcessStatusError, match=f'Remote logs: {run_dir}'):
            import_part()
        assert now[0] == 60
        assert not cleanups
    with _FillInputs() as inputs:
        inputs.callback(filler._cleanup_worker, worker.host, '/dev/shm/second', home, inputs.pending_workers)
    assert '/dev/shm/second' in cleanups
    filler._cleanup_worker('worker', home)
    assert (home in cleanups) == recovers
    assert len(set(polls)) == len(starts) == 1


@pytest.mark.parametrize(('value', 'error'), [
    ('null', 'JSON object'),
    ('{"workload":"tpch"}', 'Missing dataset fields: path'),
    ('{"workload":"tpch","path":"data","unknown":true}', 'Unknown dataset field: unknown'),
    ('{"workload":"tpch","path":"data","clear":"false"}', 'clear.*JSON boolean'),
    ('{"workload":"tpch","path":"data","scale":true}', 'scale.*JSON string or number'),
    ('{"workload":"tpch","path":"data","tables":null}', 'tables.*JSON string'),
    ('{"workload":"tpch","path":"data","import_options":["--bulk-size",100]}', 'only strings'),
    ('{"path":}', 'Invalid dataset JSON'),
])
def test_parse_invalid_dataset_json(value, error):
    from argparse import ArgumentTypeError
    from ydb.tests.olap.lib.fill_tables import _parse_dataset

    with pytest.raises(ArgumentTypeError, match=error):
        _parse_dataset(value)


def test_parse_dataset_preserves_boolean_and_numeric_values():
    from ydb.tests.olap.lib.fill_tables import Dataset, _parse_dataset

    assert _parse_dataset(
        '{"workload":"tpch","path":"data","clear":false,"scale":0.1,"import_options":["--bulk-size","100"]}'
    ) == Dataset('tpch', 'data', clear=False, scale=0.1, import_options=('--bulk-size', '100'))


@pytest.mark.parametrize('scripts', [None, [], ['README.txt'], ['nested/schema.yql']])
def test_query_checks_initialization_scripts_before_deploying(monkeypatch, tmp_path, scripts):
    from ydb.tests.olap.lib.fill_tables import Dataset

    if scripts is not None:
        init = tmp_path / 'init'
        init.mkdir()
        for name in scripts:
            path = init / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text('CREATE TABLE hits (id Uint64, PRIMARY KEY (id));')
    dataset = Dataset('query', 'hits', suite_path=str(tmp_path), clear=True)
    if scripts == ['nested/schema.yql']:
        TableFiller._validate_dataset(dataset, initialize=True)
    else:
        filler = TableFiller('ydb')
        monkeypatch.setattr(filler, '_deploy_workers', lambda: pytest.fail('Unexpected deployment'))
        with pytest.raises(ValueError, match='No readable .* initialization scripts'):
            filler.fill([dataset])
        TableFiller._validate_dataset(dataset, initialize=False)


@pytest.mark.parametrize(('store', 'initialize', 'timeout', 'method', 'reject'), [
    ('row', True, 60, 'legacy', True),
    ('row', True, 0, 'legacy', False),
    ('row', True, 60, 'sdk', False),
    ('row', False, 60, 'legacy', False),
    ('column', True, 60, 'legacy', False),
])
def test_fill_checks_monitoring_port_for_legacy_row_compaction(monkeypatch, store, initialize, timeout, method, reject):
    from ydb.tests.olap.lib.fill_tables import Dataset

    class DeploymentStarted(Exception):
        pass

    def deploy():
        raise DeploymentStarted

    monkeypatch.setattr(YdbCluster, 'ydb_mon_port', 0)
    filler = TableFiller('ydb')
    monkeypatch.setattr(filler, '_deploy_workers', deploy)
    datasets = [Dataset('tpch', 'first', clear=True), Dataset('tpch', 'second', store=store, clear=True)]
    if reject:
        with pytest.raises(ValueError, match='Legacy DataShard compaction requires a monitoring port for second'):
            filler.fill(datasets, initialize=initialize, compaction_timeout=timeout, datashard_compaction=method)
    else:
        with pytest.raises(DeploymentStarted):
            filler.fill(datasets, initialize=initialize, compaction_timeout=timeout, datashard_compaction=method)


def test_short_process_captures_output_with_pipes():
    from ydb.tests.olap.lib.remote_execution import execute_command

    result = execute_command('localhost', "printf out; printf err >&2; exit 3",
                             raise_on_error=False, timeout=5, capture_with_pipes=True)
    assert result == ExecutionResult('out', 'err', False, 3)


def test_short_process_reports_timeout_with_partial_output():
    from ydb.tests.olap.lib.remote_execution import execute_command

    result = execute_command('localhost', "printf out; printf err >&2; exec sleep 10",
                             raise_on_timeout=False, timeout=1, capture_with_pipes=True)
    assert result == ExecutionResult('out', 'err', True, None)


@pytest.mark.parametrize('missing', [False, True])
def test_query_table_selection_spans_resource_parts(monkeypatch, tmp_path, missing):
    from ydb.tests.olap.lib import fill_tables

    suite = tmp_path / 'suite'
    (suite / 'init').mkdir(parents=True)
    (suite / 'init' / 'schema.sql').write_text('schema')
    part_tables = ['orders', 'unselected' if missing else 'customer', 'unselected']
    imports = []
    initialized = []

    def execute(host, command, **options):
        if command[:2] == ['sh', '-c']:
            mkdir, download = command[2].split(' && exec ', 1)
            subprocess.run(shlex.split(mkdir), check=True)
            download = shlex.split(download)
            table = Path(download[-2]) / part_tables[int(download[-1].split(':')[1])]
            table.mkdir(parents=True)
            (table / 'rows.csv').write_text('1')
            return ExecutionResult('', '', False, 0)
        if command == ['ya', 'download', '--help']:
            return ExecutionResult('', '', False, 0)
        if command[0] == 'ydb':
            imports.append(command[command.index('--tables') + 1])
            return ExecutionResult('', '', False, 0)
        result = subprocess.run(command, check=True, capture_output=True, text=True)
        return ExecutionResult(result.stdout, result.stderr, False, 0)

    monkeypatch.setattr(fill_tables, 'execute_command', execute)
    monkeypatch.setattr(fill_tables, 'find_resources', lambda workload, count: [
        {'id': index, 'multifile': True} for index in range(count)
    ])
    filler = TableFiller('ydb', resource_parts=3)
    filler.workers = [fill_tables.Worker('localhost', 'grpc://localhost:2135', str(tmp_path / 'worker'), 'ydb', (), False)]
    monkeypatch.setattr(filler, 'init', lambda dataset: initialized.append(dataset.path))
    dataset = fill_tables.Dataset('external_a1', 'data', suite_path=str(suite), tables='orders, customer', clear=True)
    if missing:
        with pytest.raises(ValueError, match='No import data for data for tables: customer'):
            filler.fill([dataset], compaction_timeout=0)
        assert initialized == imports == []
    else:
        filler.fill([dataset], compaction_timeout=0)
        assert initialized == ['data']
        assert imports == ['orders', 'customer']


@pytest.mark.parametrize('success', [True, False])
def test_sdk_compaction_forgets_terminal_operations(monkeypatch, success):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from ydb.tests.olap.lib import compaction

    session = SimpleNamespace(session_id='session', _state=SimpleNamespace(endpoint='worker'))
    pool = SimpleNamespace(checkout=lambda **kwargs: nullcontext(session))
    monkeypatch.setattr(compaction.ydb, 'SessionPool', lambda driver: nullcontext(pool))
    monkeypatch.setattr(compaction.time, 'sleep', lambda delay: None)
    calls = []

    def driver(request, stub, rpc, **kwargs):
        calls.append(rpc)
        if rpc == compaction._apis.TableService.AlterTable:
            return SimpleNamespace(operation=SimpleNamespace(id='compaction-id', ready=False, success=True))
        assert request.id == 'compaction-id'
        if rpc == compaction._apis.OperationService.GetOperation:
            return SimpleNamespace(operation=SimpleNamespace(id='compaction-id', ready=True, success=success))
        return SimpleNamespace(success=True)

    def check(response):
        if not response.success:
            raise RuntimeError('compaction failed')

    monkeypatch.setattr(compaction.issues, '_process_response', check)
    if success:
        compaction.force_datashard_compact_sdk(driver, ['/Root/db/table'], 10)
    else:
        with pytest.raises(RuntimeError, match='compaction failed'):
            compaction.force_datashard_compact_sdk(driver, ['/Root/db/table'], 10)
    assert calls == [
        compaction._apis.TableService.AlterTable,
        compaction._apis.OperationService.GetOperation,
        compaction._apis.OperationService.ForgetOperation,
    ]


@pytest.mark.parametrize('hosts', [('worker-a',), ('worker-a', 'worker-b')])
def test_preparation_runs_concurrently_and_preserves_part_order(monkeypatch, hosts):
    from threading import Barrier
    from ydb.tests.olap.lib.fill_tables import Dataset, Worker

    filler = TableFiller('ydb')
    filler.workers = [Worker(host, '', '', 'ydb', (), True) for host in hosts]
    barrier = Barrier(4)

    downloads = []

    def download(worker, run_id, resource):
        downloads.append((worker.host, resource['id']))
        barrier.wait(timeout=5)
        return str(resource['id'])

    def prepare(dataset, worker, index, part, count, data_path):
        return part, worker.host, data_path

    monkeypatch.setattr(filler, '_download_resource', download)
    monkeypatch.setattr(filler, '_prepare_part', prepare)
    datasets = [Dataset('external_a1', 'first'), Dataset('external_a1', 'second')]
    with _FillInputs() as inputs:
        result = filler._prepare_inputs(datasets, {'external_a1': [{'id': part} for part in range(4)]}, 'test', inputs)
    expected = [(part, hosts[part % len(hosts)], str(part)) for part in range(4)]
    assert result == {0: expected, 1: expected}
    assert sorted(downloads) == sorted((host, part) for part, host, _ in expected)


@pytest.mark.parametrize('standalone', [True, False])
def test_process_capture_respects_yatest_runtime(monkeypatch, standalone):
    from types import SimpleNamespace
    from ydb.tests.olap.lib import remote_execution

    def params():
        if standalone:
            raise remote_execution.yatest.common.NoRuntimeFormed
        return {}

    def execute(command, **options):
        assert not standalone
        assert 'check_sanitizer' not in options
        assert 'collect_cores' not in options
        return SimpleNamespace(exit_code=0, std_out=b'pytest', std_err=b'')

    monkeypatch.setattr(remote_execution.runtime, 'get_param_dict_copy', params)
    monkeypatch.setattr(remote_execution.yatest.common, 'execute', execute)
    result = remote_execution.execute_command('localhost', ['printf', 'standalone'], timeout=5)
    assert result == ExecutionResult('standalone' if standalone else 'pytest', '', False, 0)


def test_yatest_sanitizer_failure_is_not_treated_as_success(monkeypatch):
    from types import SimpleNamespace
    from ydb.tests.olap.lib import remote_execution

    def execute(command, **options):
        execution = SimpleNamespace(command=command, exit_code=0, std_out=b'', std_err=b'sanitizer report', backtrace=None)
        raise remote_execution.yatest.common.ExecutionError(execution)

    monkeypatch.setattr(remote_execution.runtime, 'get_param_dict_copy', dict)
    monkeypatch.setattr(remote_execution.yatest.common, 'execute', execute)
    with pytest.raises(remote_execution.yatest.common.ExecutionError):
        remote_execution.execute_command('localhost', ['ydb'], raise_on_error=False)


def test_shared_ssh_connection_reuses_master_for_commands_and_copies(monkeypatch, tmp_path):
    from ydb.tests.olap.lib import remote_execution

    calls = []

    def run(command, **options):
        calls.append(command)
        return subprocess.CompletedProcess(command, 0, b'', b'')

    monkeypatch.setattr(remote_execution.subprocess, 'run', run)
    monkeypatch.setattr(remote_execution, '_execute_process', run)
    monkeypatch.setattr(remote_execution.RemoteExecutor, '_is_localhost', staticmethod(lambda host: False))
    host = 'worker'
    with remote_execution.shared_ssh_connection(host), remote_execution.shared_ssh_connection(host):
        remote_execution.execute_command(host, ['true'])
        remote_execution._scp(str(tmp_path / 'file'), host, '/tmp/file')

    start, ssh, scp, stop = calls
    assert start[-3:] == ['-MNf', '--', host]
    socket = start[start.index('-S') + 1]
    assert ssh[0] == 'ssh'
    assert scp[0] == 'scp'
    for command in (ssh, scp):
        assert f'ControlPath={socket}' in command
        assert 'ProxyCommand=false' in command
    assert stop[-4:] == ['-O', 'exit', '--', host]
    assert not Path(socket).parent.exists()


@pytest.mark.parametrize('missing_part', [False, True])
def test_sandbox_resource_search_selects_newest_per_part_across_pages(monkeypatch, missing_part):
    import json
    from types import SimpleNamespace
    from ydb.tests.olap.lib import fill_tables

    first = [
        {'id': 42, 'attributes': {'part': '1'}, 'multifile': True},
        {'id': 41, 'attributes': {'part': '1'}},
        {'id': 40, 'attributes': {'part': '99'}},
    ]
    second = [{'id': 39, 'attributes': {'part': '0'}, 'file_name': 'part0'}] if not missing_part else []
    calls = []

    def get(url, *, params, **kwargs):
        assert json.loads(params['attrs']) == {'benchmark_type': 'clickbench'}
        assert params['order'] == '-id'
        calls.append(params['offset'])
        items = first if params['offset'] == 0 else second
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: {'items': items, 'total': len(first) + 1})

    monkeypatch.setattr(fill_tables.requests, 'get', get)
    if missing_part:
        with pytest.raises(RuntimeError, match='clickbench, part 0'):
            fill_tables.find_resources('clickbench', 2)
    else:
        assert fill_tables.find_resources('clickbench', 2) == [second[0], first[0]]
    assert calls == [0, len(first)]


@pytest.mark.parametrize('code, attempts', [(None, 3), (255, 3), (1, 1)])
def test_idempotent_command_retry(monkeypatch, code, attempts):
    calls = []

    def fail(host, command, timeout):
        calls.append(timeout)
        if code is None:
            raise subprocess.TimeoutExpired(command, timeout)
        raise subprocess.CalledProcessError(code, command)

    monkeypatch.setattr('ydb.tests.olap.lib.fill_tables.execute_command', fail)
    monkeypatch.setattr('ydb.tests.olap.lib.fill_tables.sleep', lambda _: None)
    monkeypatch.setattr('ydb.tests.olap.lib.fill_tables.is_localhost', lambda _: False)
    with pytest.raises(subprocess.TimeoutExpired if code is None else subprocess.CalledProcessError):
        _run_idempotent('worker', ['mkdir', '-p', '/tmp/test'])
    assert calls == [120] * attempts


@pytest.mark.parametrize('size, free, ram, use_shm, multifile', [
    (1024, 4096, 8192, True, False),
    (1024, 4096, 8192, False, True),
    (1024, 10240, 20480, True, True),
    (1024, 10239, 20480, False, True),
    (1024, 10240, 19456, False, True),
    (1024, 4095, 8192, False, False),
    (1024, 4096, 7168, False, False),
    (None, 4096, 8192, False, False),
])
def test_download_worker_tmpfs(monkeypatch, size, free, ram, use_shm, multifile):
    from ydb.tests.olap.lib import fill_tables

    worker = fill_tables.Worker('worker', '', '/tmp/worker', 'ydb', (), True)
    directory = '/dev/shm/ydb-fill-tables.ABC12345'
    removed = []

    def execute(host, command, **kwargs):
        if command[0] == 'sh':
            return ExecutionResult(f'tmpfs {free} 1 {ram // 1024}', '', False, 0)
        assert command[0] == 'mktemp'
        return ExecutionResult(directory, '', False, 0)

    monkeypatch.setattr(fill_tables, 'execute_command', execute)
    with TableFiller('ydb') as filler:
        monkeypatch.setattr(filler, '_cleanup', lambda host, path: removed.append(path))
        with _FillInputs() as inputs:
            target = filler._download_worker(worker, [{'size': size, 'multifile': multifile}] * 2, inputs)
            assert target.directory == (directory if use_shm else worker.directory)
            assert filler._download_worker(worker, [{'size': 1, 'file_name': 'data.tar.gz'}], inputs) == worker
            commands = []
            monkeypatch.setattr(fill_tables, 'execute_command', lambda host, cmd, **kw: commands.append(cmd[2]))
            filler._download_resource(target, 'run', {'id': 42})
            assert (f'TMPDIR={directory}/resources-run/42 ya --no-tmp-dir download' in commands[0]) == use_shm
            assert 'YA_CACHE_DIR' not in commands[0]
            assert not removed
        assert removed == ([directory] if use_shm else [])


def test_cleanup_retries_transient_ssh_errors(monkeypatch):
    from ydb.tests.olap.lib import fill_tables

    calls = []

    def execute(host, command, timeout):
        calls.append(command)
        if len(calls) == 1:
            raise subprocess.TimeoutExpired(command, timeout)
        if len(calls) == 2:
            raise subprocess.CalledProcessError(255, command)
        return ExecutionResult('', '', False, 0)

    monkeypatch.setattr(fill_tables, 'execute_command', execute)
    monkeypatch.setattr(fill_tables, 'is_localhost', lambda host: False)
    monkeypatch.setattr(fill_tables, 'sleep', lambda delay: None)
    TableFiller._cleanup('worker', '/dev/shm/inputs')
    assert calls == [['rm', '-rf', '--', '/dev/shm/inputs']] * 3


@pytest.mark.parametrize('code, stderr, use_shm, retry', [
    (1, 'No space left on device', True, True),
    (1, 'ENOSPC', True, True),
    (1, '[Errno 28]', True, True),
    (1, 'Permission denied', True, False),
    (255, 'ENOSPC', True, False),
    (1, 'ENOSPC', False, False),
])
def test_download_fallback(monkeypatch, code, stderr, use_shm, retry):
    from ydb.tests.olap.lib import fill_tables

    worker = fill_tables.Worker('worker', '', '/tmp/worker', 'ydb', (), True)
    target = fill_tables.replace(worker, directory='/dev/shm/inputs') if use_shm else worker
    calls = []

    def execute(host, command, timeout):
        calls.append(command)
        if len(calls) == 1:
            raise subprocess.CalledProcessError(code, command, stderr=stderr)
        return ExecutionResult('', '', False, 0)

    monkeypatch.setattr(fill_tables, 'execute_command', execute)
    filler = TableFiller('ydb')
    if retry:
        path = filler._download_with_fallback(worker, target, 'run', {'id': 42})
        assert path == '/tmp/worker/resources-run/42/data/42'
        assert calls[1] == ['rm', '-rf', '--', '/dev/shm/inputs/resources-run/42']
        assert 'TMPDIR' not in calls[2][2]
        assert len(calls) == 3
    else:
        with pytest.raises(subprocess.CalledProcessError):
            filler._download_with_fallback(worker, target, 'run', {'id': 42})
        assert len(calls) == 1
