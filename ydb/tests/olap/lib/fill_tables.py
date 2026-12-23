"""Prepare benchmark tables and import their parts from static YDB nodes."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import dataclass, replace
from decimal import Decimal
import json
import logging
import math
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import shutil
import subprocess
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from urllib.parse import urlsplit
from uuid import uuid4

import requests
import ydb
from ydb.query.base import QueryExecMode

from .compaction import compaction_time_left, force_datashard_compact_legacy, force_datashard_compact_sdk, wait_column_compaction
from .remote_execution import (
    LongRemoteExecution, RemoteProcessStatusError, copy_file, execute_command, is_localhost, shared_ssh_connection,
)
from .ydb_cluster import YdbCluster


LOGGER = logging.getLogger(__name__)
SANDBOX_RESOURCE_API = 'https://sandbox.yandex-team.ru/api/v1.0/resource'


def _run_idempotent(host, command):
    # A timed-out SSH client can leave its command running on the server.
    for attempt in range(1, 4):
        try:
            return execute_command(host, command, timeout=120)
        except (subprocess.TimeoutExpired, subprocess.CalledProcessError) as exc:
            if isinstance(exc, subprocess.CalledProcessError) and exc.returncode != 255:
                raise
            if attempt == 3 or is_localhost(host):
                raise
            LOGGER.warning('Retrying %s on %s after SSH failure (attempt %d/3): %s', command[0], host, attempt, exc)
            sleep(2 * attempt)


# Native generators can write more than one destination table per selection.
GENERATOR_TABLES = {
    'tpch': {'order_line': ('orders', 'lineitem'), 'part_psupp': ('part', 'partsupp')},
    'tpcds': {
        'household_demo': ('household_demographics',),
        'catalog_sales': ('catalog_sales', 'catalog_returns'),
        'store_sales': ('store_sales', 'store_returns'),
        'web_sales': ('web_sales', 'web_returns'),
    },
}


BENCHMARK_TABLES = {
    'tpch': set('customer lineitem nation orders part partsupp region supplier'.split()),
    'tpcds': set('''
        call_center catalog_page catalog_returns catalog_sales customer customer_address customer_demographics
        date_dim household_demographics income_band inventory item promotion reason ship_mode store store_returns
        store_sales time_dim warehouse web_page web_returns web_sales web_site
    '''.split()),
}


SUPPORTED_WORKLOADS = {'tpch', 'tpcds', 'clickbench', 'query', 'external_a1', 'external_x1', 'external_m1', 'external_b1'}
IMPORT_TUNING_OPTIONS = {
    '--upload-threads': 2**32 - 1,
    '-t': 2**32 - 1,
    '--bulk-size': 2**64 - 1,
    '--max-in-flight': 2**32 - 1,
}

GENERATOR_SELECTORS = {
    workload: (BENCHMARK_TABLES[workload] - {table for tables in aliases.values() for table in tables}) | aliases.keys()
    for workload, aliases in GENERATOR_TABLES.items()
}


@dataclass(frozen=True)
class Dataset:
    workload: str
    path: str
    scale: str | int | float = '1'
    init_scale: str = ''
    store: str = 'column'
    float_mode: str = ''
    datetime_types: str = 'dt64'
    clear: bool = False
    tables: str = ''
    input_path: str = ''
    suite_path: str = ''
    import_options: tuple[str, ...] = ()

    @property
    def command(self) -> list[str]:
        workload = 'query' if self.workload.startswith('external_') else self.workload
        return ['workload', workload, '-p', self.path]

    @property
    def uses_generator(self) -> bool:
        return self.workload in ('tpch', 'tpcds')

    @property
    def table_selectors(self) -> set[str]:
        return set(filter(None, re.split('[, ]+', self.tables)))

    @property
    def selected_tables(self) -> set[str]:
        generators = GENERATOR_TABLES.get(self.workload, {})
        return {
            table
            for name in self.table_selectors
            for table in generators.get(name, (name,))
        }

    @property
    def needs_resources(self) -> bool:
        return not (self.uses_generator or self.input_path or self.workload == 'query')


@dataclass(frozen=True)
class Worker:
    host: str
    endpoint: str
    directory: str
    cli: str
    auth: tuple[str, ...]
    remote: bool


def _normalize_cli_endpoint(endpoint: str) -> str:
    scheme, separator, address = endpoint.partition('://')
    if not separator:
        scheme, address = 'grpcs', endpoint
    scheme = scheme.lower()
    if scheme not in ('grpc', 'grpcs') or not address:
        raise ValueError(f'Expected a YDB gRPC endpoint: {endpoint}')
    if ':' not in address:
        address += ':2135'
    return f'{scheme}://{address}'


def _needs_untar(resource):
    return not resource.get('multifile') and (resource.get('file_name') or '').endswith(('.tar', '.tar.gz', '.tgz', '.tar.zst'))


def find_resources(workload: str, count: int) -> list[dict]:
    headers = {}
    if os.getenv('SANDBOX_TOKEN'):
        headers['Authorization'] = f"OAuth {os.environ['SANDBOX_TOKEN']}"
    parts = {str(part): part for part in range(count)}
    resources = {}
    limit = 100
    offset = 0
    while len(resources) < count:
        response = requests.get(SANDBOX_RESOURCE_API, headers=headers, timeout=(5, 90), params={
            'type': 'OTHER_RESOURCE', 'state': 'READY', 'limit': limit, 'offset': offset, 'order': '-id',
            'attrs': json.dumps({'benchmark_type': workload}),
        })
        response.raise_for_status()
        page = response.json()
        items = page['items']
        for item in items:
            part = parts.get(str((item.get('attributes') or {}).get('part')))
            if part is not None and item.get('id'):
                resources.setdefault(part, item)
        offset += len(items)
        if not items or offset >= page['total']:
            break
    for part in range(count):
        if part not in resources:
            raise RuntimeError(f'No downloadable Sandbox resource for {workload}, part {part}')
    return [resources[part] for part in range(count)]


def _cli_token_env():
    # The CLI checks IAM_TOKEN before YDB_TOKEN.
    for name in ('IAM_TOKEN', 'YDB_TOKEN'):
        value = os.getenv(name)
        if value:
            return {name: value}
    return {}


def _quote_table(table):
    quoted_table = table.replace('\\', '\\\\').replace('`', '\\`')
    return f'`{quoted_table}`'


def _has_base_statistics(plan):
    nodes = [plan.get('Plan', {})]
    while nodes:
        node = nodes.pop()
        for op in node.get('Operators', []):
            if op.get('Name') == 'TableFullScan':
                # KQP substitutes these estimates when the table size is unknown.
                if 'E-Size' not in op:
                    raise ValueError('TableFullScan has no E-Size, cost-based optimization may be disabled')
                size = float(op['E-Size'])
                return size > 0 and not (size == 100000 and float(op.get('E-Rows', 0)) == 1000)
        nodes.extend(node.get('Plans', []))
    return False


def _wait_base_statistics(pool, tables, timeout, compaction):
    # Without a size estimate ANALYZE can scan every shard separately, even for small tables.
    deadline = monotonic() + timeout
    pending = set(tables)
    LOGGER.info('Waiting for base statistics for %d tables', len(pending))
    while pending and monotonic() < deadline:
        for table in list(pending):
            if compaction.done():
                compaction.result()
            remaining = deadline - monotonic()
            if remaining <= 0:
                break
            try:
                with pool.checkout(timeout=remaining) as session:
                    remaining = deadline - monotonic()
                    if remaining <= 0:
                        break
                    # QuerySession.explain does not expose RPC settings.
                    results = session.execute(
                        f'SELECT * FROM {_quote_table(table)}',
                        exec_mode=QueryExecMode.EXPLAIN,
                        settings=ydb.BaseRequestSettings().with_timeout(remaining),
                    )
                    for _ in results:
                        pass
                    plan = json.loads(session.last_query_stats.query_plan)
                if _has_base_statistics(plan):
                    pending.remove(table)
            except (ydb.Error, ValueError, TypeError) as error:
                LOGGER.warning('Cannot estimate size of %s via EXPLAIN: %s', table, error)
                pending.remove(table)
        if pending:
            sleep(max(0, min(5, deadline - monotonic())))
    if pending:
        LOGGER.warning('Starting ANALYZE without confirmed base statistics for %s', sorted(pending))


class _FillInputs(ExitStack):
    """Keep inputs only for workers whose import status was lost during this fill."""

    def __init__(self):
        super().__init__()
        self.pending_workers = set()


class TableFiller:
    def __init__(self, cli: str, *, static_nodes=None, key_file='', token_file='', resource_parts=16, attempts=3):
        self.cli = os.path.abspath(cli)
        self.static_nodes = static_nodes
        self.database = '/' + YdbCluster.ydb_database.strip('/')
        self.auth = ()
        self.token_file = None
        if key_file:
            self.auth = ('--sa-key-file', os.path.abspath(key_file))
        elif token_file:
            self.token_file = os.path.abspath(token_file)
            self.auth = ('--token-file', self.token_file)
        if resource_parts < 1 or attempts < 1:
            raise ValueError('Resource part count and import attempts must be positive')
        self.resource_parts = resource_parts
        self.attempts = attempts
        self._workers_with_unknown_import_status = set()

    @staticmethod
    def _discover_static_nodes(token_file=None) -> dict[str, str]:
        endpoint = _normalize_cli_endpoint(YdbCluster.ydb_endpoint)
        if YdbCluster.ydb_mon_port == 0:
            return {'localhost': endpoint}
        scheme = urlsplit(endpoint).scheme
        nodes = YdbCluster.get_cluster_nodes(
            role=YdbCluster.Node.Role.STORAGE, db_only=False, headers=YdbCluster.monitoring_headers(token_file),
        )
        endpoints = {}
        for node in sorted(nodes, key=lambda node: (node.host, min(node.grpc_ports[scheme], default=0))):
            if not node.host or node.disconnected:
                continue
            ports = node.grpc_ports[scheme]
            if len(ports) > 1:
                listed = ', '.join(map(str, sorted(ports)))
                raise ValueError(f'{node.host} advertises multiple {scheme} ports ({listed}); specify --static-node HOST=ENDPOINT')
            if ports:
                port, = ports
                address = f'[{node.host}]' if ':' in node.host else node.host
                endpoints.setdefault(node.host, f'{scheme}://{address}:{port}')
        return endpoints

    def __enter__(self):
        self._stack = ExitStack()
        return self

    def _deploy_workers(self):
        if hasattr(self, 'workers'):
            return
        if not os.access(self.cli, os.X_OK) or not os.path.isfile(self.cli):
            raise ValueError(f'YDB CLI is not an executable file: {self.cli}')
        endpoints = self.static_nodes or self._discover_static_nodes(self.token_file)
        if not endpoints:
            raise RuntimeError('No connected static nodes with a gRPC endpoint')
        with ExitStack() as stack:
            workers = []
            for host, endpoint in endpoints.items():
                remote = not is_localhost(host)
                target = host if remote else 'localhost'
                if remote:
                    stack.enter_context(shared_ssh_connection(host))
                directory = execute_command(
                    target, ['mktemp', '-d', '/tmp/ydb-fill-tables.XXXXXXXX'], timeout=120,
                ).stdout.strip()
                if not re.fullmatch(r'/tmp/ydb-fill-tables\.[A-Za-z0-9]{8}', directory):
                    raise RuntimeError(f'Unexpected temporary directory on {host}: {directory!r}')
                stack.callback(self._cleanup_worker, target, directory)
                cli, auth = self.cli, self.auth
                if remote:
                    cli = f'{directory}/ydb'
                    copy_file(self.cli, host, cli, prepare_destination=False)
                    _run_idempotent(host, ['chmod', 'u+x', cli])
                    if auth:
                        key_path = f'{directory}/credentials'
                        copy_file(auth[1], host, key_path, prepare_destination=False)
                        auth = (auth[0], key_path)
                workers.append(Worker(host, endpoint, directory, cli, auth, remote))
            self._stack.enter_context(stack.pop_all())
            self.workers = workers

    def __exit__(self, *exc):
        try:
            self._stack.close()
        finally:
            self.__dict__.pop('workers', None)

    def _cleanup_worker(self, host, directory, worker_directory=None, pending_workers=None):
        if pending_workers is None:
            pending_workers = self._workers_with_unknown_import_status
        if (worker_directory or directory) in pending_workers:
            LOGGER.warning('Preserving worker files on %s at %s because an import may still be using them', host, directory)
            return
        self._cleanup(host, directory)

    @staticmethod
    def _cleanup(host, directory):
        try:
            _run_idempotent(host, ['rm', '-rf', '--', directory])
        except (OSError, subprocess.SubprocessError):
            LOGGER.warning('Failed to remove %s on %s', directory, host or 'localhost', exc_info=True)

    @staticmethod
    def _execute_local_cli(command, *, stage, path, **kwargs):
        try:
            return execute_command('localhost', command, **kwargs)
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
            reason = (
                f'timed out after {error.timeout} seconds'
                if isinstance(error, subprocess.TimeoutExpired)
                else f'exit code {error.returncode}'
            )
            LOGGER.error('%s failed for %s: %s', stage, path, reason)
            for name in ('stdout', 'stderr'):
                output = getattr(error, name, None)
                if isinstance(output, bytes):
                    output = output.decode(errors='replace')
                if output:
                    LOGGER.error('CLI %s:\n%s', name, output)
            raise

    def _read_cli_json(self, command, *, stage, path, timeout):
        result = self._execute_local_cli(command, stage=stage, path=path, timeout=timeout)
        try:
            return json.loads(result.stdout)
        except json.JSONDecodeError:
            LOGGER.error('%s returned invalid JSON for %s\nCLI stdout:\n%s\nCLI stderr:\n%s',
                         stage, path, result.stdout, result.stderr)
            raise

    def init(self, dataset: Dataset):
        self._validate_dataset(dataset, initialize=True)
        if not dataset.store:
            return
        self._deploy_workers()
        command = [self.cli, '-e', YdbCluster.ydb_endpoint, '-d', self.database,
                   *self.auth, *dataset.command, 'init']
        if dataset.command[1] == 'query':
            command += ['--suite-path', dataset.suite_path]
        else:
            command += ['--store', dataset.store]
            if dataset.datetime_types:
                command += ['--datetime-types', dataset.datetime_types]
            if dataset.uses_generator:
                if dataset.init_scale:
                    command += ['--scale', str(dataset.init_scale)]
                if dataset.float_mode:
                    command += ['--float-mode', dataset.float_mode]
        if dataset.clear:
            command.append('--clear')
        self._execute_local_cli(command, stage='Initialize dataset', path=dataset.path)

    @staticmethod
    def _stage_query_suite(suite_path, data_path, directory, host, remote):
        if not remote and not data_path:
            return suite_path

        source = Path(suite_path).absolute()
        staged = f'{directory}/suite'
        if not data_path:
            copy_file(str(source), host, staged, prepare_destination=False)
            return staged

        def exclude_bundled_data(path, names):
            return {'import'} if Path(path) == source and 'import' in names else set()

        _run_idempotent(host, ['test', '-d', data_path])
        if remote:
            with TemporaryDirectory() as temp:
                prepared = shutil.copytree(source, Path(temp) / 'suite', ignore=exclude_bundled_data)
                copy_file(str(prepared), host, staged, prepare_destination=False)
        else:
            shutil.copytree(source, staged, ignore=exclude_bundled_data)
        execute_command(host, ['ln', '-sT', '--', data_path, f'{staged}/import'], timeout=120)
        return staged

    @staticmethod
    def _import_entries(host, path, max_depth):
        result = _run_idempotent(host, [
            'find', '-L', path, '-maxdepth', str(max_depth), '-printf', r'%y\0%s\0%p\0',
        ])
        fields = result.stdout.split('\0')
        return zip(fields[0::3], fields[1::3], map(Path, fields[2::3]))

    @staticmethod
    def _validate_import_entry(host, kind, size, path):
        text_file = path.name.endswith(('.csv', '.csv.gz', '.tsv', '.tsv.gz'))
        if kind == 'p' and text_file:
            return True
        if kind == 'f' and (text_file or path.name.endswith('.parquet')):
            return int(size) > 0
        raise ValueError(f'Unsupported import entry on {host}: {path}')

    @classmethod
    def _validate_query_input(cls, host, suite_path, tables, *, multipart=False):
        import_path = Path(suite_path) / 'import'
        selected = {table for table in re.split('[, ]+', tables) if table}
        available = set()
        for kind, size, path in cls._import_entries(host, str(import_path), 2):
            if path.parent.parent != import_path:
                continue
            table = path.parent.name
            if selected and table not in selected:
                continue
            if cls._validate_import_entry(host, kind, size, path):
                available.add(table)
        if multipart and selected:
            return available
        missing = selected - available
        if missing:
            raise ValueError(f'No import data on {host} in {import_path} for tables: {", ".join(sorted(missing))}')
        if not available:
            raise ValueError(f'No table import data on {host} in {import_path}')
        return selected or available

    def _download_worker(self, worker, parts, inputs):
        # Keep executables and credentials outside tmpfs (which may be mounted noexec).
        if not worker.remote or not parts:
            return worker
        required = 0
        for part in parts:
            size = part.get('size')
            if not isinstance(size, int) or size <= 0 or _needs_untar(part):
                return worker
            # Ya may hold both the archive and extracted files during a multifile download.
            # Budget 2.5 times the reported size, rounding up to whole bytes.
            required += (5 * size + 1) // 2 if part.get('multifile') else size

        probe = ('stat -f -c "%T %a %S" /dev/shm && '
                 "awk '/^MemAvailable:/ {print $2}' /proc/meminfo")
        try:
            fs, blocks, block_size, available_kib = _run_idempotent(worker.host, ['sh', '-c', probe]).stdout.split()
            free = int(blocks) * int(block_size)
            # Leave half of shared memory and three quarters of available RAM for other processes.
            if fs != 'tmpfs' or required > min(free // 2, int(available_kib) * 1024 // 4):
                LOGGER.info('Using disk on %s for %d bytes of input', worker.host, required)
                return worker
            directory = execute_command(
                worker.host, ['mktemp', '-d', '/dev/shm/ydb-fill-tables.XXXXXXXX'], timeout=120,
            ).stdout.strip()
        except (OSError, ValueError, subprocess.SubprocessError):
            LOGGER.warning('Cannot use tmpfs on %s, using disk', worker.host, exc_info=True)
            return worker
        if not re.fullmatch(r'/dev/shm/ydb-fill-tables\.[A-Za-z0-9]{8}', directory):
            raise RuntimeError(f'Unexpected tmpfs directory on {worker.host}: {directory!r}')
        inputs.callback(self._cleanup_worker, worker.host, directory, worker.directory, inputs.pending_workers)
        LOGGER.info('Using %s on %s for %d bytes of input', directory, worker.host, required)
        return replace(worker, directory=directory)

    @staticmethod
    def _download_resource(worker, run_id, resource):
        host = worker.host if worker.remote else 'localhost'
        resource_id = resource['id']
        if not re.fullmatch(r'[0-9]+', str(resource_id)):
            raise ValueError(f'Invalid Sandbox resource id: {resource_id!r}')
        directory = f'{worker.directory}/resources-{run_id}/{resource_id}'
        name = Path(resource.get('file_name') or '').name
        data_path = f'{directory}/data'
        options = []
        if not resource.get('multifile'):
            if _needs_untar(resource):
                options.append('--untar')
            else:
                data_path += f'/{name or resource_id}'
        mkdir = shlex.join(['mkdir', '-p', str(PurePosixPath(data_path).parent)])
        ya = ['ya']
        if worker.remote and worker.directory.startswith('/dev/shm/'):
            # Stage beside the output without changing Ya's config or executable cache.
            ya = ['env', f'TMPDIR={directory}', 'ya', '--no-tmp-dir']
        download = shlex.join([*ya, 'download', *options, '--output', data_path, f'sbr:{resource_id}'])
        execute_command(host, ['sh', '-c', f'{mkdir} && exec {download}'], timeout=7200)
        return data_path

    def _download_with_fallback(self, worker, target, run_id, resource):
        try:
            return self._download_resource(target, run_id, resource)
        except subprocess.CalledProcessError as exc:
            if target == worker or exc.returncode == 255:
                raise
            if not re.search(r'ENOSPC|No space left on device|\[Errno 28\]', exc.stderr or '', re.IGNORECASE):
                raise
        # Other downloads may still be using the same tmpfs worker directory.
        resource_id = resource['id']
        LOGGER.warning('No space in tmpfs on %s for resource %s, retrying on disk', worker.host, resource_id)
        self._cleanup(worker.host, f'{target.directory}/resources-{run_id}/{resource_id}')
        return self._download_resource(worker, run_id, resource)

    def _prepare_part(self, dataset, worker, index, part, count, data_path):
        host = worker.host if worker.remote else 'localhost'
        directory = f'{worker.directory}/dataset-{index}/part-{part}'
        if dataset.input_path and worker.remote:
            input_directory = f'{directory}/input'
            data_path = f'{input_directory}/{Path(dataset.input_path).name}'
            _run_idempotent(host, ['mkdir', '-p', input_directory])
            copy_file(dataset.input_path, host, data_path, prepare_destination=False)
        else:
            _run_idempotent(host, ['mkdir', '-p', directory])
            if not data_path:
                data_path = os.path.abspath(dataset.input_path) if dataset.input_path else ''
        command = [worker.cli, '-e', worker.endpoint, '-d', self.database, *worker.auth,
                   *dataset.command, 'import', *dataset.import_options]

        tables = set()
        if dataset.uses_generator:
            command += ['generator', '--scale', str(dataset.scale), '-C', str(count), '-i', str(part)]
        elif dataset.workload == 'clickbench':
            if not self._has_clickbench_data(host, data_path):
                raise ValueError(f'No ClickBench import data on {host} at {data_path}')
            command += ['files', '--input', data_path]
        else:
            suite_path = self._stage_query_suite(dataset.suite_path, data_path, directory, host, worker.remote)
            tables = self._validate_query_input(host, suite_path, dataset.tables, multipart=count > 1)
            command += ['--suite-path', suite_path]
        if dataset.table_selectors:
            if dataset.command[1] == 'query':
                if tables:
                    command += ['--tables', ','.join(sorted(tables))]
            else:
                command += ['--tables', dataset.tables]
        command += ['--state', f'{directory}/state.json']
        return command, directory, tables

    @classmethod
    def _has_clickbench_data(cls, host, data_path):
        has_data = False
        for kind, size, path in cls._import_entries(host, data_path, 1):
            if path == Path(data_path) and kind == 'd':
                continue
            if cls._validate_import_entry(host, kind, size, path):
                has_data = True
        return has_data

    def _import_part(self, dataset, worker, index, part, count, resource, *, prepared=None, inputs=None):
        host = worker.host if worker.remote else 'localhost'
        if prepared is None:
            data_path = self._download_resource(worker, index, resource) if resource else None
            prepared = self._prepare_part(dataset, worker, index, part, count, data_path)
        command, directory, _ = prepared
        token_env = _cli_token_env() if worker.remote and not worker.auth else {}
        for attempt in range(1, self.attempts + 1):
            LOGGER.info('Import %s, part %s/%s on %s (attempt %s)',
                        dataset.path, part + 1, count, worker.host, attempt)
            if worker.remote:
                try:
                    with LongRemoteExecution(host, *command, env=token_env or None) as execution:
                        return_code = execution.wait()
                        if return_code != 0:
                            LOGGER.warning('Import of %s part %s failed on %s (exit %s)\nCLI stdout:\n%s\nCLI stderr:\n%s',
                                           dataset.path, part, host, return_code, execution.stdout, execution.stderr)
                except RemoteProcessStatusError:
                    self._workers_with_unknown_import_status.add(worker.directory)
                    if inputs is not None:
                        inputs.pending_workers.add(worker.directory)
                    raise
            else:
                result = execute_command('localhost', command, raise_on_error=False)
                return_code = result.exit_code
                if return_code != 0:
                    LOGGER.warning('Import of %s part %s failed on %s (exit %s)\nCLI stdout:\n%s\nCLI stderr:\n%s',
                                   dataset.path, part, host, return_code, result.stdout, result.stderr)
            if return_code == 0:
                if resource:
                    self._cleanup(host, directory)
                return
            if attempt < self.attempts:
                sleep(5)
        raise RuntimeError(f'Import of {dataset.path} part {part} on {worker.host} failed: exit {return_code}')

    def _dataset_path(self, path: str) -> PurePosixPath:
        if not isinstance(path, str) or not path.strip('/'):
            raise ValueError('Specify a non-empty dataset table path')
        if path.startswith('/'):
            full_path = '/' + path.lstrip('/')
        else:
            full_path = YdbCluster.get_full_tables_path(path, use_tables_prefix=False)
        absolute = PurePosixPath(full_path)
        if not absolute.is_relative_to(self.database) or absolute == PurePosixPath(self.database) or '..' in absolute.parts:
            raise ValueError(f'Dataset path {path!r} must identify a table or folder under {self.database}')
        return absolute

    def _fill(self, dataset, index, resources, *, prepared=None, inputs=None):
        count = len(resources) if resources else 1
        if dataset.uses_generator:
            count = len(self.workers)
            if dataset.workload == 'tpcds':
                scale = Decimal(str(dataset.scale))
                if scale != scale.to_integral_value():
                    # TPC-DS partitions the rounded-up scale before truncating row counts.
                    count = 1
        with ThreadPoolExecutor(max_workers=min(count, len(self.workers))) as executor:
            # Keep one active import per worker for this dataset, even when there are more resource parts.
            def import_parts(worker_index, worker):
                for part in range(worker_index, count, len(self.workers)):
                    if prepared is not None and dataset.command[1] == 'query' and not prepared[part][2]:
                        continue
                    options = {'prepared': prepared[part], 'inputs': inputs} if prepared is not None else {}
                    self._import_part(dataset, worker, index, part, count, resources[part] if resources else None, **options)

            jobs = [executor.submit(import_parts, i, worker) for i, worker in enumerate(self.workers[:count])]
            for job in jobs:
                job.result()

    def _wait_compaction(self, dataset: Dataset, timeout: float, datashard_compaction: str, *, imported_tables=None):
        deadline = monotonic() + timeout
        cli = [self.cli, '-e', YdbCluster.ydb_endpoint, '-d', self.database, *self.auth]
        path = str(self._dataset_path(dataset.path))
        entries = self._read_cli_json(
            cli + ['scheme', 'ls', '--format', 'json', '-l', '-R', path],
            stage='List tables for compaction', path=path, timeout=min(60, compaction_time_left(deadline)),
        )
        selected = dataset.selected_tables or imported_tables or BENCHMARK_TABLES.get(dataset.workload)
        if isinstance(entries, dict):
            tables = [(path, entries['type'])] if not selected or PurePosixPath(path).name in selected else []
        else:
            tables = [
                (f'{path}/{entry["path"]}', entry['type'])
                for entry in entries if not selected or entry['path'] in selected
            ]
        row_tables = [table for table, kind in tables if kind == 'table']
        column_tables = [table for table, kind in tables if kind == 'column-table']
        if not (row_tables or column_tables):
            return

        with ExitStack() as stack:
            token_env = _cli_token_env()
            if self.auth or token_env:
                option, credentials_path = self.auth or ('', '')
                oauth = Path(credentials_path).read_text().strip() if option == '--token-file' else None
                if not self.auth:
                    oauth = next(iter(token_env.values()))
                iam_file = credentials_path if option == '--sa-key-file' else None
                driver = YdbCluster._create_ydb_driver(YdbCluster.ydb_endpoint, self.database, oauth=oauth, iam_file=iam_file)
                stack.callback(driver.stop)
            else:
                driver = YdbCluster.get_ydb_driver()

            def compact():
                if row_tables:
                    LOGGER.info('Compacting %d DataShard tables under %s using %s', len(row_tables), path, datashard_compaction)
                    if datashard_compaction == 'legacy':
                        if not YdbCluster.ydb_mon_port:
                            raise ValueError('Legacy DataShard compaction requires a monitoring port')
                        force_datashard_compact_legacy(row_tables, compaction_time_left(deadline), token_file=self.token_file, deadline=deadline)
                    else:
                        force_datashard_compact_sdk(driver, row_tables, compaction_time_left(deadline))

                if column_tables:
                    def execute_query(query, remaining):
                        return self._read_cli_json(
                            cli + ['sql', '--format', 'json-unicode-array', '-s', query],
                            stage='Read compaction statistics', path=path, timeout=min(60, remaining),
                        )

                    LOGGER.info('Waiting for compaction of %s (%d column tables)', path, len(column_tables))
                    remaining = compaction_time_left(deadline)
                    stable_for = min(120, remaining / 2)
                    wait_column_compaction(column_tables, execute_query, timeout=remaining,
                                           interval=stable_for / 4, stable_for=stable_for)

            def analyze(table):
                if compaction.done():
                    compaction.result()
                LOGGER.info('Analyzing %s', table)
                settings = ydb.BaseRequestSettings().with_timeout(timeout)
                pool.execute_with_retries(f'ANALYZE {_quote_table(table)};', settings=settings)

            with ydb.QuerySessionPool(driver) as pool, ThreadPoolExecutor() as executor:
                compaction = executor.submit(compact)
                tables = row_tables + column_tables
                _wait_base_statistics(pool, tables, timeout=min(timeout, 300), compaction=compaction)
                if compaction.done():
                    compaction.result()
                jobs = [executor.submit(analyze, table) for table in tables]
                compaction.result()
                for job in jobs:
                    job.result()

    @staticmethod
    def _validate_dataset(dataset: Dataset, *, initialize):
        location = f'{dataset.workload} dataset {dataset.path}'
        if dataset.workload not in SUPPORTED_WORKLOADS:
            raise ValueError(f'Unsupported workload: {dataset.workload}')
        if dataset.store not in ('', 'column', 'row'):
            raise ValueError(f'Invalid store for {location}: {dataset.store!r}')
        if not isinstance(dataset.tables, str):
            raise ValueError(f'tables for {location} must be a string')
        query = dataset.command[1] == 'query'
        if dataset.suite_path and not query:
            raise ValueError(f'suite_path is unsupported for {location}')
        if dataset.uses_generator:
            if dataset.input_path:
                raise ValueError(f'input_path is unsupported for {location}')
            scales = {'scale': dataset.scale}
            if initialize and dataset.store and dataset.init_scale != '':
                scales['init_scale'] = dataset.init_scale
            for name, value in scales.items():
                try:
                    scale = float(str(value))
                    if '_' in str(value) or not math.isfinite(scale) or scale <= 0:
                        raise ValueError
                except (TypeError, ValueError):
                    raise ValueError(f'{name} for {location} must be a positive finite number: {value!r}') from None
            unknown = dataset.table_selectors - GENERATOR_SELECTORS[dataset.workload]
            if unknown:
                raise ValueError(f'Unknown {dataset.workload} --tables selectors for {dataset.path}: {", ".join(sorted(unknown))}')
        elif not query and dataset.tables:
            raise ValueError(f'--tables is unsupported for {location}')
        if dataset.input_path:
            source = Path(dataset.input_path)
            if not source.is_dir() and (query or not source.is_file()):
                expected = 'a directory' if query else 'a file or directory'
                raise ValueError(f'input_path for {dataset.path} must be {expected}: {source}')
        if query:
            suite = Path(dataset.suite_path)
            if not dataset.suite_path or not suite.is_dir():
                raise ValueError(f'Specify a valid suite_path for {location}')
            if initialize and dataset.store:
                init_path = suite / 'init'
                if not any(path.suffix in ('.sql', '.yql') and path.is_file() and os.access(path, os.R_OK)
                           for path in init_path.rglob('*')):
                    raise ValueError(f'No readable .sql or .yql initialization scripts for {location} in {init_path}')
        elif initialize and dataset.store:
            if dataset.datetime_types not in ('', 'dt32', 'dt64'):
                raise ValueError(f'Invalid datetime_types for {location}: {dataset.datetime_types!r}')
            if dataset.uses_generator and dataset.float_mode not in ('', 'double', 'decimal'):
                raise ValueError(f'Invalid float_mode for {location}: {dataset.float_mode!r}')

        options = dataset.import_options
        if not isinstance(options, (list, tuple)) or len(options) % 2:
            raise ValueError(f'Expected option/value pairs in import_options for {location}')
        for option, value in zip(options[::2], options[1::2]):
            if not isinstance(option, str) or option not in IMPORT_TUNING_OPTIONS:
                raise ValueError(f'Unsupported import option for {location}: {option!r}')
            if not isinstance(value, str) or not re.fullmatch(r'[0-9]+', value) or not 0 < int(value) <= IMPORT_TUNING_OPTIONS[option]:
                raise ValueError(f'{option} for {location} must be a positive integer: {value!r}')

    def _prepare_inputs(self, datasets, resources, run_id, inputs):
        download_workers = [
            self._download_worker(worker, [
                part for group in resources.values() for part in group[i::len(self.workers)]
            ], inputs)
            for i, worker in enumerate(self.workers)
        ] if resources else []
        with ThreadPoolExecutor() as executor:
            downloads = {}
            parts = {}
            for index, dataset in enumerate(datasets):
                if dataset.uses_generator:
                    continue
                dataset_resources = resources.get(dataset.workload) if dataset.needs_resources else None
                parts[index] = []
                for part, resource in enumerate(dataset_resources or [None]):
                    worker = self.workers[part % len(self.workers)]
                    download = None
                    if resource is not None:
                        key = (worker.directory, worker.host, resource['id'])
                        if key not in downloads:
                            target = download_workers[part % len(self.workers)]
                            downloads[key] = executor.submit(
                                self._download_with_fallback, worker, target, run_id, resource,
                            )
                        download = downloads[key]
                    parts[index].append((worker, download))

            def prepare(index, part, worker, download):
                data_path = download.result() if download is not None else None
                return self._prepare_part(datasets[index], worker, f'{run_id}-{index}', part, len(parts[index]), data_path)

            preparation = {
                index: [executor.submit(prepare, index, part, worker, download)
                        for part, (worker, download) in enumerate(dataset_parts)]
                for index, dataset_parts in parts.items()
            }
            return {index: [job.result() for job in jobs] for index, jobs in preparation.items()}

    def fill(self, datasets: list[Dataset], *, initialize=True, compaction_timeout=3600, datashard_compaction='sdk'):
        if datashard_compaction not in ('sdk', 'legacy'):
            raise ValueError(f'Unknown DataShard compaction method: {datashard_compaction}')
        if not math.isfinite(compaction_timeout) or compaction_timeout < 0:
            raise ValueError('Compaction timeout must be nonnegative and finite')
        normalized = [(dataset, self._dataset_path(dataset.path)) for dataset in datasets]
        paths = sorted(path.parts for _, path in normalized)
        if not paths or any(b[:len(a)] == a for a, b in zip(paths, paths[1:])):
            raise ValueError('Specify datasets with distinct, non-overlapping table paths')
        datasets = [replace(dataset, path=str(path.relative_to(self.database))) for dataset, path in normalized]
        for dataset in datasets:
            self._validate_dataset(dataset, initialize=initialize)
            if (initialize and dataset.store == 'row' and dataset.command[1] != 'query'
                    and compaction_timeout and datashard_compaction == 'legacy' and not YdbCluster.ydb_mon_port):
                raise ValueError(f'Legacy DataShard compaction requires a monitoring port for {dataset.path}')
        self._deploy_workers()
        resources = {
            workload: find_resources(workload, self.resource_parts)
            for workload in sorted({d.workload for d in datasets if d.needs_resources})
        }
        for worker in self.workers[:self.resource_parts] if resources else ():
            execute_command(worker.host if worker.remote else 'localhost', ['ya', 'download', '--help'], timeout=120)
        # A new namespace also allows successive fills using the same deployed CLI.
        run_id = uuid4().hex
        # Validate every replacement before any dataset can be cleared.
        with _FillInputs() as inputs, ThreadPoolExecutor(max_workers=len(datasets)) as executor:
            prepared = self._prepare_inputs(datasets, resources, run_id, inputs)
            imported_tables = {index: set().union(*(part[2] for part in parts)) for index, parts in prepared.items()}
            for index, available in imported_tables.items():
                dataset = datasets[index]
                if dataset.command[1] == 'query':
                    missing = dataset.table_selectors - available
                    if missing:
                        raise ValueError(f'No import data for {dataset.path} for tables: {", ".join(sorted(missing))}')
            jobs = []
            for index, dataset in enumerate(datasets):
                if initialize:
                    # CLI init --clear can remove empty parent directories shared by datasets.
                    self.init(dataset)
                dataset_resources = resources[dataset.workload] if dataset.needs_resources else None
                options = {'prepared': prepared[index], 'inputs': inputs} if index in prepared else {}
                jobs.append(executor.submit(self._fill, dataset, f'{run_id}-{index}', dataset_resources, **options))
            for job in jobs:
                job.result()
            inputs.close()
            if compaction_timeout:
                jobs = []
                for index, dataset in enumerate(datasets):
                    jobs.append(executor.submit(self._wait_compaction, dataset, compaction_timeout, datashard_compaction,
                                                imported_tables=imported_tables.get(index)))
                for job in jobs:
                    job.result()


def _parse_dataset(value: str) -> Dataset:
    try:
        spec = json.loads(value)
    except json.JSONDecodeError as error:
        raise argparse.ArgumentTypeError(f'Invalid dataset JSON: {error.msg}') from error
    if not isinstance(spec, dict):
        raise argparse.ArgumentTypeError('Expected a dataset JSON object')

    schema = {
        'workload': (str,),
        'path': (str,),
        'scale': (str, int, float),
        'init_scale': (str, int, float),
        'store': (str,),
        'float_mode': (str,),
        'datetime_types': (str,),
        'clear': (bool,),
        'tables': (str,),
        'input_path': (str,),
        'suite_path': (str,),
        'import_options': (list,),
    }
    missing = {'workload', 'path'} - spec.keys()
    if missing:
        raise argparse.ArgumentTypeError(f'Missing dataset fields: {", ".join(sorted(missing))}')
    for name, field in spec.items():
        if name not in schema:
            raise argparse.ArgumentTypeError(f'Unknown dataset field: {name}')
        expected = schema[name]
        if type(field) not in expected:
            labels = {str: 'string', int: 'number', float: 'number', bool: 'boolean', list: 'array'}
            types = ' or '.join(dict.fromkeys(labels[kind] for kind in expected))
            raise argparse.ArgumentTypeError(f'Dataset field {name!r} must be a JSON {types}')
    if 'import_options' in spec:
        if any(not isinstance(option, str) for option in spec['import_options']):
            raise argparse.ArgumentTypeError("Dataset field 'import_options' must contain only strings")
        spec['import_options'] = tuple(spec['import_options'])
    return Dataset(**spec)


def main():
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cli', required=True, help='Path to the built YDB CLI')
    parser.add_argument('--endpoint', required=True)
    parser.add_argument('--database', required=True)
    parser.add_argument('--mon-port', type=int, default=8765)
    parser.add_argument('--static-node', action='append', default=[], metavar='HOST[=ENDPOINT]',
                        help='SSH host with optional gRPC endpoint. Repeat for explicit static nodes')
    parser.add_argument('--resource-parts', type=int, default=16)
    parser.add_argument('--attempts', type=int, default=3)
    parser.add_argument('--compaction-timeout', type=int, default=3600,
                        help='Timeout in seconds for compaction and for each table ANALYZE request. Use 0 to skip both (default: 3600)')
    parser.add_argument('--datashard-compaction', choices=('sdk', 'legacy'), default='sdk',
                        help='DataShard compaction method (default: sdk)')
    auth = parser.add_mutually_exclusive_group()
    auth.add_argument('--sa-key-file', default='')
    auth.add_argument('--token-file', default='')
    parser.add_argument('--dataset', action='append', required=True, type=_parse_dataset,
                        help='JSON object with workload and path, plus dataset options such as scale, store, clear and suite_path')
    args = parser.parse_args()
    try:
        seed = _normalize_cli_endpoint(args.endpoint)
    except ValueError as error:
        parser.error(str(error))
    static_nodes = {}
    for spec in args.static_node:
        host, _, endpoint = spec.partition('=')
        if not re.fullmatch(r'[A-Za-z0-9:][A-Za-z0-9.:%_-]*', host) or host in static_nodes:
            parser.error(f'Invalid or duplicate static node: {host}')
        try:
            static_nodes[host] = _normalize_cli_endpoint(endpoint) if endpoint else seed
        except ValueError as error:
            parser.error(str(error))
    if args.compaction_timeout < 0:
        parser.error('Compaction timeout must be nonnegative')
    if args.mon_port < 0:
        parser.error('Monitoring port must be nonnegative')
    YdbCluster.reset(seed, args.database.lstrip('/'), args.mon_port, None)
    with TableFiller(args.cli, static_nodes=static_nodes, key_file=args.sa_key_file, token_file=args.token_file,
                     resource_parts=args.resource_parts, attempts=args.attempts) as filler:
        filler.fill(args.dataset, compaction_timeout=args.compaction_timeout, datashard_compaction=args.datashard_compaction)
