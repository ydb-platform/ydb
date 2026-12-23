import hashlib
import json
import os
import re
import shutil
import signal
import time
from pathlib import Path
from types import SimpleNamespace
from urllib.request import urlopen

import pytest
import yatest.common
from library.python.port_manager import PortManager, PortManagerException


TLS_FILES = ('ca.pem', 'cert.pem', 'key.pem')
LOCAL_YDB_TIMEOUT = 180
READY_TIMEOUT = 90
QUERY_TIMEOUT = 30
RESERVED_PORT_COUNT = 32
TEST_CPU_COUNT = 2


def _binary_path(environment_variable):
    return yatest.common.binary_path(os.environ[environment_variable])


def _command_environment(**overrides):
    environment = os.environ.copy()
    for name in (
        'FQ_CONNECTOR_ENDPOINT',
        'GRPC_PORT',
        'GRPC_TLS_PORT',
        'MON_PORT',
        'POSTGRES_PASSWORD',
        'POSTGRES_USER',
        'YDB_ADDITIONAL_LOG_CONFIGS',
        'YDB_DEFAULT_LOG_LEVEL',
        'YDB_ENABLE_COLUMN_TABLES',
        'YDB_ENABLE_STRICT_SERIALIZABLE_ISOLATION',
        'YDB_ENABLE_PQCD',
        'YDB_ENFORCE_USER_TOKEN_REQUIREMENT',
        'YDB_ERASURE',
        'YDB_FEATURE_FLAGS',
        'YDB_GRPC_ENABLE_TLS',
        'YDB_GRPC_SERVICES',
        'YDB_GRPC_TLS_DATA_PATH',
        'YDB_PQ_CLIENT_SERVICE_TYPES',
        'YDB_REPORT_MONITORING_INFO',
        'YDB_TEST_FIXED_PORT',
        'YDB_USE_IN_MEMORY_PDISKS',
    ):
        environment.pop(name, None)
    environment.update(overrides)
    return environment


def _limit_cpu_affinity():
    # Keep auto-config tied to the CPUs assigned to this test, rather than all
    # host CPUs visible on runners without a dedicated CPU cgroup.
    if hasattr(os, 'sched_getaffinity'):
        cpus = sorted(os.sched_getaffinity(0))[:TEST_CPU_COUNT]
        os.sched_setaffinity(0, cpus)


def _run(command, environment, check=True, timeout=LOCAL_YDB_TIMEOUT):
    return yatest.common.execute(
        [str(argument) for argument in command],
        env=environment,
        check_exit_code=check,
        text=True,
        timeout=timeout,
        preexec_fn=_limit_cpu_affinity,
    )


def _pid_is_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    process_stat = Path('/proc/{}/stat'.format(pid))
    if process_stat.is_file() and process_stat.read_text().split()[2] == 'Z':
        return False
    return True


def _wait_for_pid_exit(pid):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if not _pid_is_alive(pid):
            return
        time.sleep(0.1)
    raise AssertionError('YDB process {} is still alive after local_ydb stop'.format(pid))


def _is_expected_ydb_process(pid):
    command_line = Path('/proc/{}/cmdline'.format(pid))
    try:
        content = command_line.read_bytes()
    except OSError:
        return False
    return str(_binary_path('YDB_DRIVER_BINARY')).encode('utf-8') in content


def _bundle_hash(directory):
    digest = hashlib.sha256()
    for filename in TLS_FILES:
        digest.update(filename.encode('utf-8'))
        digest.update((directory / filename).read_bytes())
    return digest.hexdigest()


def _json_rows(result):
    return [line for line in result.stdout.splitlines() if line.strip()]


def _set_default_log_level(config_path, level):
    content = config_path.read_text()
    section_match = re.search(r'(?m)^log_config:\s*$', content)
    assert section_match is not None, 'log_config is absent from generated config'

    next_section = re.search(r'(?m)^[^\s#][^\n]*:\s*$', content[section_match.end():])
    section_end = section_match.end() + next_section.start() if next_section else len(content)
    section = content[section_match.end():section_end]
    level_match = re.search(
        r'(?m)^([ \t]+default_level:[ \t]*)([0-9]+)([ \t]*(?:#.*)?)$',
        section,
    )
    assert level_match is not None, 'log_config.default_level is absent from generated config'
    assert int(level_match.group(2)) != level

    section = (
        section[:level_match.start()]
        + level_match.group(1)
        + str(level)
        + level_match.group(3)
        + section[level_match.end():]
    )
    config_path.write_text(content[:section_match.end()] + section + content[section_end:])


def _set_shared_actor_threads(config_path, enabled):
    content = config_path.read_text()
    setting = '  use_shared_threads: {}'.format(str(enabled).lower())
    existing = re.search(r'(?m)^  use_shared_threads: (?:true|false)$', content)
    if existing:
        content = content[:existing.start()] + setting + content[existing.end():]
    else:
        header = 'actor_system_config:\n'
        assert content.count(header) == 1
        content = content.replace(header, header + setting + '\n', 1)
    config_path.write_text(content)


def _actor_pool_names(local_ydb):
    prefix = '--mon-port='
    ports = [
        argument[len(prefix):]
        for argument in local_ydb._first_node()['command']
        if argument.startswith(prefix)
    ]
    assert len(ports) == 1
    url = 'http://localhost:{}/viewer/json/sysinfo'.format(ports[0])
    deadline = time.monotonic() + 30
    names = None
    while time.monotonic() < deadline:
        try:
            with urlopen(url, timeout=5) as response:
                nodes = json.load(response)['SystemStateInfo']
            names = {pool['Name'] for pool in nodes[0]['PoolStats']}
        except (OSError, json.JSONDecodeError, IndexError, KeyError):
            pass
        if names:
            return names
        time.sleep(0.5)
    raise AssertionError('Actor pool stats did not become available')


class LocalYdb:
    def __init__(self, working_directory, environment=None):
        self.working_directory = Path(working_directory)
        self.environment = dict(environment if environment is not None else _command_environment())
        # Keep the global reservation across CLI exits and server restarts. The
        # child allocates individual ports inside this range using its own locks.
        self.port_manager = PortManager()
        first_port = self.port_manager.get_port_range(0, RESERVED_PORT_COUNT)
        # PortManager interprets the upper bound as exclusive.
        self.environment['VALID_PORT_RANGE'] = '{}:{}'.format(first_port, first_port + RESERVED_PORT_COUNT)
        self.environment['PORT_SYNC_PATH'] = str(self.working_directory / 'port-sync')

    def _command(self, action, *extra_arguments, check=True):
        return _run(
            [
                _binary_path('LOCAL_YDB_BINARY'),
                action,
                '--ydb-working-dir',
                self.working_directory,
                '--ydb-binary-path',
                _binary_path('YDB_DRIVER_BINARY'),
                '--suppress-version-check',
                *extra_arguments,
            ],
            self.environment,
            check=check,
        )

    def deploy(self, check=True):
        return self._command('deploy', check=check)

    def stop(self):
        return self._command('stop')

    def start(self):
        return self._command('start')

    def update(self):
        return self._command('update')

    def cleanup(self):
        return self._command('cleanup')

    @property
    def recipe_path(self):
        return self.working_directory / 'ydb_recipe.json'

    @property
    def config_path(self):
        return self.working_directory / 'cluster' / 'kikimr_configs' / 'config.yaml'

    def recipe(self):
        return json.loads(self.recipe_path.read_text())

    def _first_node(self):
        nodes = self.recipe()['nodes']
        return nodes[sorted(nodes)[0]]

    def pid(self):
        return int(self._first_node()['pid'])

    def _connection(self, tls=False):
        endpoint = (self.working_directory / 'ydb_endpoint.txt').read_text().strip()
        database = (self.working_directory / 'ydb_database.txt').read_text().strip()
        if tls:
            prefix = '--grpcs-port='
            tls_ports = [
                argument[len(prefix):]
                for argument in self._first_node()['command']
                if argument.startswith(prefix)
            ]
            assert len(tls_ports) == 1, 'Unable to determine the local YDB TLS port'
            endpoint = '{}:{}'.format(endpoint.rsplit(':', 1)[0], tls_ports[0])
        return endpoint, '/' + database.lstrip('/')

    def query(self, statement, tls_ca=None, output_format=None, check=True, timeout=QUERY_TIMEOUT):
        endpoint, database = self._connection(tls=tls_ca is not None)
        command = [
            _binary_path('YDB_CLI_BINARY'),
            '--endpoint',
            '{}://{}'.format('grpcs' if tls_ca else 'grpc', endpoint),
            '--database',
            database,
            '--no-discovery',
        ]
        if tls_ca:
            command.extend(['--ca-file', tls_ca])
        command.extend(['sql', '-s', statement])
        if output_format:
            command.extend(['--format', output_format])
        return _run(command, self.environment, check=check, timeout=timeout)

    def wait_for_query(self, statement, tls_ca=None, output_format=None):
        deadline = time.monotonic() + READY_TIMEOUT
        last_result = None
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                last_result = self.query(
                    statement,
                    tls_ca=tls_ca,
                    output_format=output_format,
                    check=False,
                    timeout=min(QUERY_TIMEOUT, remaining),
                )
            except yatest.common.ExecutionTimeoutError as error:
                last_result = error.execution_result
            else:
                if last_result.returncode == 0:
                    return last_result
            time.sleep(min(0.5, max(0, deadline - time.monotonic())))
        raise AssertionError(
            'YDB did not accept a query in {} seconds:\nstdout:\n{}\nstderr:\n{}\nserver logs:\n{}'.format(
                READY_TIMEOUT,
                last_result.stdout if last_result else '',
                last_result.stderr if last_result else '',
                self.log_tails(),
            )
        )

    def log_tails(self):
        chunks = []
        for path in self._log_paths():
            if path.is_file():
                with path.open('rb') as stream:
                    stream.seek(max(0, path.stat().st_size - 65536))
                    chunks.append('{}:\n{}'.format(path, stream.read().decode('utf-8', errors='replace')))
        return '\n'.join(chunks)

    def log_offsets(self):
        result = {}
        for path in self._log_paths():
            if path.is_file():
                result[path] = path.stat().st_size
        return result

    def logs_since(self, offsets):
        chunks = []
        for path in self._log_paths():
            if not path.is_file():
                continue
            offset = offsets.get(path, 0)
            with path.open('rb') as stream:
                stream.seek(offset)
                chunks.append(stream.read().decode('utf-8', errors='replace'))
        return '\n'.join(chunks)

    def _log_paths(self):
        paths = set(self.working_directory.rglob('logfile_*'))
        if self.recipe_path.exists():
            for node in self.recipe()['nodes'].values():
                for key in ('stdout_file', 'stderr_file'):
                    if node.get(key):
                        paths.add(Path(node[key]))
        return sorted(paths)

    def close(self):
        pid = self.pid() if self.recipe_path.exists() else None
        try:
            if pid is not None:
                self._command('cleanup', check=False)
        finally:
            if pid is not None and _pid_is_alive(pid) and _is_expected_ydb_process(pid):
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            shutil.rmtree(self.working_directory, ignore_errors=True)
            self.port_manager.release()


@pytest.mark.parametrize('available,expected', [({3, 5, 7}, [3, 5]), ({7}, [7])])
def test_limit_cpu_affinity(monkeypatch, available, expected):
    calls = []
    monkeypatch.setattr(os, 'sched_getaffinity', lambda pid: available, raising=False)
    monkeypatch.setattr(os, 'sched_setaffinity', lambda pid, cpus: calls.append((pid, cpus)), raising=False)
    _limit_cpu_affinity()
    assert calls == [(0, expected)]


@pytest.mark.parametrize('ready', [True, False])
def test_wait_for_query_retries_timeouts(tmp_path, monkeypatch, ready):
    clock = [0]
    timeouts = []
    result = SimpleNamespace(returncode=0, stdout='query result', stderr='')
    instance = LocalYdb(tmp_path / 'ydb')

    def query(*args, timeout, **kwargs):
        timeouts.append(timeout)
        if ready and len(timeouts) == 2:
            return result
        clock[0] += timeout
        raise yatest.common.ExecutionTimeoutError(result, 'query timed out')

    monkeypatch.setattr(time, 'monotonic', lambda: clock[0])
    monkeypatch.setattr(time, 'sleep', lambda seconds: clock.__setitem__(0, clock[0] + seconds))
    monkeypatch.setattr(instance, 'query', query)
    monkeypatch.setattr(instance, 'log_tails', lambda: 'server recovery diagnostics')
    try:
        if ready:
            assert instance.wait_for_query('SELECT 1') is result
            assert len(timeouts) == 2
        else:
            with pytest.raises(AssertionError, match='server recovery diagnostics'):
                instance.wait_for_query('SELECT 1')
            assert len(timeouts) == 3
            assert timeouts[-1] < QUERY_TIMEOUT
            assert clock[0] == READY_TIMEOUT
    finally:
        instance.close()


def test_ports_are_reserved_until_close(tmp_path, monkeypatch):
    monkeypatch.setenv('PORT_SYNC_PATH', str(tmp_path / 'global-port-sync'))
    instance = LocalYdb(tmp_path / 'ydb')
    monkeypatch.setenv('VALID_PORT_RANGE', instance.environment['VALID_PORT_RANGE'])
    try:
        with PortManager() as competitor:
            with pytest.raises(PortManagerException):
                competitor.get_port()
        # The CLI must be able to allocate inside the globally reserved range.
        with PortManager(sync_dir=instance.environment['PORT_SYNC_PATH']) as child:
            child.get_port()
    finally:
        instance.close()
    with PortManager() as competitor:
        competitor.get_port()


@pytest.fixture
def local_ydb(tmp_path):
    instance = LocalYdb(tmp_path / 'ydb')
    try:
        yield instance
    finally:
        instance.close()


@pytest.fixture(scope='module')
def generated_tls_bundle(tmp_path_factory):
    root = tmp_path_factory.mktemp('generated-tls')
    certificates = root / 'certificates'
    certificates.mkdir()
    instance = LocalYdb(
        root / 'ydb',
        _command_environment(
            YDB_GRPC_ENABLE_TLS='1',
            YDB_GRPC_TLS_DATA_PATH=str(certificates),
        ),
    )
    try:
        instance.deploy()
        result = instance.wait_for_query(
            'SELECT 1;',
            tls_ca=certificates / 'ca.pem',
            output_format='json-unicode',
        )
        assert _json_rows(result) == ['{"column0":1}']
        for filename in TLS_FILES:
            assert (certificates / filename).is_file()
        instance.cleanup()
        yield certificates
    finally:
        instance.close()


@pytest.mark.parametrize('flag_value', [None, 'true', 'false'])
def test_deploy_strict_serializable_is_opt_in(tmp_path, flag_value):
    environment = _command_environment(YDB_GRPC_ENABLE_TLS='false')
    if flag_value is not None:
        environment['YDB_ENABLE_STRICT_SERIALIZABLE_ISOLATION'] = flag_value
    instance = LocalYdb(tmp_path / 'ydb', environment)
    try:
        instance.deploy()
        config = instance.config_path.read_text()
        table_service = config.split('\ntable_service_config:\n', 1)[1]
        table_service = re.split(r'\n\S', table_service, maxsplit=1)[0]
        assert ('  enable_strict_serializable_isolation: true' in table_service.splitlines()) == (flag_value == 'true')
    finally:
        instance.close()


def test_deploy_stop_start_update_and_cleanup_preserve_data(local_ydb):
    local_ydb.deploy()
    local_ydb.wait_for_query(
        'CREATE TABLE acceptance ('
        'id Uint64, value Utf8, PRIMARY KEY (id));'
    )
    local_ydb.query(
        'UPSERT INTO acceptance (id, value) VALUES (1, "lifecycle-ok");'
    )
    result = local_ydb.query(
        'SELECT value FROM acceptance WHERE id = 1;',
        output_format='json-unicode',
    )
    assert _json_rows(result) == ['{"value":"lifecycle-ok"}']

    first_pid = local_ydb.pid()
    local_ydb.stop()
    _wait_for_pid_exit(first_pid)

    local_ydb.start()
    second_pid = local_ydb.pid()
    assert second_pid != first_pid
    result = local_ydb.wait_for_query(
        'SELECT value FROM acceptance WHERE id = 1;',
        output_format='json-unicode',
    )
    assert _json_rows(result) == ['{"value":"lifecycle-ok"}']

    local_ydb.update()
    third_pid = local_ydb.pid()
    assert third_pid != second_pid
    result = local_ydb.wait_for_query(
        'SELECT value FROM acceptance WHERE id = 1;',
        output_format='json-unicode',
    )
    assert _json_rows(result) == ['{"value":"lifecycle-ok"}']

    local_ydb.cleanup()
    assert not local_ydb.working_directory.exists()


def test_modified_config_is_applied_after_restart(local_ydb):
    local_ydb.deploy()
    local_ydb.stop()

    _set_default_log_level(local_ydb.config_path, 6)
    log_offsets = local_ydb.log_offsets()
    local_ydb.start()
    local_ydb.wait_for_query(
        'CREATE TABLE config_acceptance ('
        'id Uint64, PRIMARY KEY (id));'
    )
    local_ydb.query(
        'UPSERT INTO config_acceptance (id) VALUES (1), (2), (3);'
    )
    result = local_ydb.query(
        'SELECT id FROM config_acceptance ORDER BY id;',
        output_format='json-unicode',
    )
    assert _json_rows(result) == ['{"id":1}', '{"id":2}', '{"id":3}']
    local_ydb.stop()
    assert ' INFO:' in local_ydb.logs_since(log_offsets)


def test_actor_system_config_changes_after_restart(local_ydb):
    local_ydb.deploy()
    local_ydb.wait_for_query('SELECT 1;')
    default_pools = _actor_pool_names(local_ydb)

    local_ydb.stop()
    _set_shared_actor_threads(local_ydb.config_path, False)
    local_ydb.start()
    local_ydb.wait_for_query('SELECT 1;')
    assert _actor_pool_names(local_ydb) != default_pools

    local_ydb.stop()
    _set_shared_actor_threads(local_ydb.config_path, True)
    local_ydb.start()
    local_ydb.wait_for_query('SELECT 1;')
    assert _actor_pool_names(local_ydb) == default_pools


def test_generated_tls_bundle_is_reused_from_read_only_directory(
    tmp_path,
    generated_tls_bundle,
):
    certificates = tmp_path / 'certificates'
    shutil.copytree(generated_tls_bundle, certificates)
    expected_hash = _bundle_hash(certificates)
    for path in certificates.iterdir():
        path.chmod(0o444)
    certificates.chmod(0o555)

    instance = LocalYdb(
        tmp_path / 'ydb',
        _command_environment(
            YDB_GRPC_ENABLE_TLS='1',
            YDB_GRPC_TLS_DATA_PATH=str(certificates),
        ),
    )
    try:
        instance.deploy()
        result = instance.wait_for_query(
            'SELECT 1;',
            tls_ca=certificates / 'ca.pem',
            output_format='json-unicode',
        )
        assert _json_rows(result) == ['{"column0":1}']
        assert _bundle_hash(certificates) == expected_hash
    finally:
        instance.close()
        if certificates.exists():
            certificates.chmod(0o755)
            for path in certificates.iterdir():
                path.chmod(0o644)


def test_partial_tls_bundle_is_rejected(tmp_path, generated_tls_bundle):
    certificates = tmp_path / 'certificates'
    certificates.mkdir()
    shutil.copyfile(generated_tls_bundle / 'ca.pem', certificates / 'ca.pem')
    instance = LocalYdb(
        tmp_path / 'ydb',
        _command_environment(
            YDB_GRPC_ENABLE_TLS='1',
            YDB_GRPC_TLS_DATA_PATH=str(certificates),
        ),
    )
    try:
        result = instance.deploy(check=False)
        assert result.returncode != 0
        assert 'cert.pem' in result.stderr
        assert 'key.pem' in result.stderr
        assert not instance.recipe_path.exists()
    finally:
        instance.close()


def test_numeric_zero_disables_tls_and_does_not_generate_certificates(tmp_path):
    certificates = tmp_path / 'certificates'
    certificates.mkdir()
    instance = LocalYdb(
        tmp_path / 'ydb',
        _command_environment(
            YDB_GRPC_ENABLE_TLS='0',
            YDB_GRPC_TLS_DATA_PATH=str(certificates),
        ),
    )
    try:
        instance.deploy()
        result = instance.wait_for_query('SELECT 1;', output_format='json-unicode')
        assert _json_rows(result) == ['{"column0":1}']
        assert list(certificates.iterdir()) == []
    finally:
        instance.close()
