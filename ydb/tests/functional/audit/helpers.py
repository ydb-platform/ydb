# -*- coding: utf-8 -*-
import json
import os
import re
import time

import yatest

from ydb.tests.library.common.helpers import plain_or_under_sanitizer


NO_RECORDS_TIMEOUT = plain_or_under_sanitizer(2, 30)


def cluster_endpoint(cluster):
    return f'{cluster.nodes[1].host}:{cluster.nodes[1].grpc_port}'


def cluster_http_endpoint(cluster):
    return f'{cluster.nodes[1].host}:{cluster.nodes[1].mon_port}'


def make_test_file_with_content(human_readable_file_name, content):
    file_path = os.path.join(yatest.common.output_path(), human_readable_file_name)

    if os.path.exists(file_path):
        name, ext = os.path.splitext(human_readable_file_name)
        name, num = os.path.splitext(name)
        if num:
            num = str(int(num[1:]) + 1)  # '.1' -> '2'
        else:
            num = '1'
        return make_test_file_with_content(f'{name}.{num}{ext}', content)

    with open(file_path, 'w') as w:
        w.write(content)
    return file_path


def execute_ydbd(cluster, token, cmd, check_exit_code=True):
    ydbd_binary_path = cluster.nodes[1].binary_path
    full_cmd = [ydbd_binary_path, '-s', f'grpc://{cluster_endpoint(cluster)}']
    full_cmd += cmd

    proc_result = yatest.common.process.execute(full_cmd, check_exit_code=False, env={'YDB_TOKEN': token})
    if check_exit_code and proc_result.exit_code != 0:
        assert False, f'Command\n{full_cmd}\n finished with exit code {proc_result.exit_code}, stderr:\n\n{proc_result.std_err.decode("utf-8")}\n\nstdout:\n{proc_result.std_out.decode("utf-8")}'


def get_dstool_binary_path():
    return yatest.common.binary_path(os.getenv('YDB_DSTOOL_BINARY'))


def execute_dstool_grpc(
    cluster,
    token,
    cmd,
    check_exit_code=True,
    allowed_failure=None,
    expected_stderr_substrings=(),
):
    full_cmd = [get_dstool_binary_path(), '--endpoint', f'grpc://{cluster_endpoint(cluster)}']
    full_cmd += cmd

    proc_result = yatest.common.process.execute(full_cmd, check_exit_code=False, env={'YDB_TOKEN': token})
    stderr = proc_result.std_err.decode('utf-8')
    failure_allowed = allowed_failure is not None and allowed_failure in stderr
    if check_exit_code and proc_result.exit_code != 0 and not failure_allowed:
        assert False, f'Command\n{full_cmd}\n finished with exit code {proc_result.exit_code}, stderr:\n\n{stderr}\n\nstdout:\n{proc_result.std_out.decode("utf-8")}'
    for substring in expected_stderr_substrings:
        assert substring in stderr, f'Expected {substring!r} in stderr:\n\n{stderr}'
    return proc_result.std_out


def execute_dstool_http(cluster, token, cmd, check_exit_code=True):
    full_cmd = [get_dstool_binary_path(), '--endpoint', f'http://{cluster_http_endpoint(cluster)}']
    full_cmd += cmd

    proc_result = yatest.common.process.execute(full_cmd, check_exit_code=False, env={'YDB_TOKEN': token})
    if check_exit_code and proc_result.exit_code != 0:
        assert False, f'Command\n{full_cmd}\n finished with exit code {proc_result.exit_code}, stderr:\n\n{proc_result.std_err.decode("utf-8")}\n\nstdout:\n{proc_result.std_out.decode("utf-8")}'
    return proc_result.std_out


def parse_audit_line(line):
    # Audit records start with an ISO 8601 timestamp followed by a JSON object.
    record_start = line.find('{')
    if record_start == -1:
        return None
    return json.loads(line[record_start:])


class CaptureFileOutput:
    def __init__(self, filename, *, expected_console_records=None):
        self.filename = filename
        self.expected_console_records = expected_console_records

    def __enter__(self):
        self.saved_pos = os.path.getsize(self.filename)
        return self

    def _read_capture(self):
        with open(self.filename, 'rb', buffering=0) as f:
            f.seek(self.saved_pos)
            return f.read()

    def __exit__(self, exc_type, *_):
        if self.expected_console_records is None or exc_type is not None:
            time.sleep(0.1)
            self.captured = self._read_capture().decode('utf-8')
            return

        operation, count = self.expected_console_records

        def capture_complete_records():
            captured = self._read_capture()
            if not captured.endswith(b'\n'):
                return False
            self.captured = captured.decode('utf-8')
            return sum(1 for _ in self.records_for(operation, component='console')) >= count

        yatest.common.wait_for(
            capture_complete_records,
            timeout=30,
            sleep_time=0.1,
            fail_message=f'Expected {count} Console {operation!r} audit records',
        )

    def records_for(self, operation, *, component=None):
        for line in self.captured.splitlines():
            record = parse_audit_line(line)
            assert record is not None, line
            if record.get('operation') == operation and (component is None or record.get('component') == component):
                yield record


class CanonicalCaptureAuditFileOutput:
    def __init__(self, filename, components=[]):
        self.filename = filename
        self.captured = ''
        self.read_lines = 0
        self.components = components

    def __enter__(self):
        size = os.path.getsize(self.filename)
        last_read_time = time.time()
        with open(self.filename, 'rb', buffering=0) as f:
            f.seek(size)
            # Wait until we stop getting new asyncronous messages from log
            while time.time() - last_read_time <= NO_RECORDS_TIMEOUT:
                time.sleep(0.1)
                line = f.readline()
                if len(line) > 0:
                    last_read_time = time.time()

        self.saved_pos = os.path.getsize(self.filename)
        return self

    def __canonize_field(self, json_record, field_name, placeholder_value=None):
        value = json_record.get(field_name)
        if value and value != '{none}':
            json_record[field_name] = placeholder_value if placeholder_value else f'<canonized_{field_name}>'

    def __canonize_apply_regex(self, json_record, regex_str, replace_str):
        for k, v in json_record.items():
            replace_result = re.sub(regex_str, replace_str, v)
            if replace_result != v:
                json_record[k] = replace_result

    def __canonize_audit_line(self, output):
        json_record = parse_audit_line(output)
        if json_record is None:
            return output
        if len(self.components) > 0:
            component = json_record.get('component')
            if component not in self.components:
                return None
        self.__validate_audit_record(json_record)
        self.__canonize_field(json_record, 'start_time')
        self.__canonize_field(json_record, 'end_time')
        self.__canonize_field(json_record, 'remote_address')
        self.__canonize_field(json_record, 'tx_id')
        self.__canonize_field(json_record, 'tablet_id')
        self.__canonize_apply_regex(json_record, r'txid=\d+', 'txid=<canonized_txid>')
        self.__canonize_apply_regex(json_record, r'cmstid=\d+', 'txid=<canonized_cmstid>')
        self.__canonize_apply_regex(json_record, r'OwnerId: \d+', 'OwnerId: <canonized_owner_id>')
        self.__canonize_apply_regex(json_record, r'LocalPathId: \d+', 'LocalPathId: <canonized_local_path_id>')
        self.__canonize_apply_regex(json_record, r'Host: \"[^\"]+\"', 'Host: \"<canonized_host_name>\"')
        self.__canonize_apply_regex(json_record, r'RestartTabletID=\d+', 'RestartTabletID=<canonized_tablet_id>')
        # source_location is used only in debug builds like relwithdebinfo and debug
        self.__canonize_apply_regex(json_record, r', source_location: [A-Za-z0-9_\-\\/.]+\.(cpp|h):\d+', '')
        return json.dumps(json_record, sort_keys=True) + '\n'

    def __validate_field(self, json_record, field_name):
        value = json_record.get(field_name)
        assert value is not None, f'Field "{field_name}" is expected to be in audit log. Line: {json.dumps(json_record, sort_keys=True)}'
        assert isinstance(value, str), f'Field "{field_name}" is expected to be string. Line: {json.dumps(json_record, sort_keys=True)}'
        assert value, f'Field "{field_name}" is empty. Line: {json.dumps(json_record, sort_keys=True)}'
        return value

    def __validate_field_exists_and_not_empty(self, json_record, field_name):
        value = self.__validate_field(json_record, field_name)
        assert value != '{none}', f'Field "{field_name}" is expected to have nontrivial value. Line: {json.dumps(json_record, sort_keys=True)}'

    def __validate_field_has_value(self, json_record, field_name, values):
        value = self.__validate_field(json_record, field_name)
        assert value in values, f'Field "{field_name}" is expected to have one of the following values: {values}, but has value "{value}". Line: {json.dumps(json_record, sort_keys=True)}'

    def __validate_audit_record(self, json_record):
        self.__validate_field_exists_and_not_empty(json_record, 'component')
        self.__validate_field_exists_and_not_empty(json_record, 'operation')
        self.__validate_field_exists_and_not_empty(json_record, 'subject')
        self.__validate_field_has_value(json_record, 'status', ['SUCCESS', 'ERROR', 'IN-PROCESS'])
        if json_record.get('subject') != 'metadata@system':
            self.__validate_field_exists_and_not_empty(json_record, 'sanitized_token')
            self.__validate_field_exists_and_not_empty(json_record, 'remote_address')

    def __exit__(self, *exc):
        last_read_time = time.time()
        with open(self.filename, 'rb', buffering=0) as f:
            f.seek(self.saved_pos)
            while time.time() - last_read_time <= NO_RECORDS_TIMEOUT:
                # Unreliable way to get all due audit records into the file
                time.sleep(0.1)
                line = f.readline()
                if len(line) > 0:
                    canonized_line = self.__canonize_audit_line(line.decode('utf-8'))
                    if canonized_line:
                        self.captured += canonized_line
                        self.read_lines += 1
                    last_read_time = time.time()

    def canonize(self):
        return yatest.common.canonical_file(
            local=True,
            universal_lines=True,
            path=make_test_file_with_content('audit_log.json', self.captured)
        )


def capture_dstool_evict_vdisk_audit(cluster, token, allowed_failure=None, expect_fallback=False):
    list_result = json.loads(execute_dstool_grpc(cluster, token, ['vdisk', 'list', '--format', 'json']))
    assert len(list_result) > 0
    vdisk_id = list_result[0]['VDiskId']
    assert vdisk_id

    evict_cmd = [
        'vdisk', 'evict', '--vdisk-ids', vdisk_id, '--ignore-degraded-group-check',
        '--ignore-failure-model-group-check',
    ]
    expected_stderr_substrings = ()
    if expect_fallback:
        evict_cmd.insert(0, '--verbose')
        expected_stderr_substrings = (
            'gRPC method StreamStorageState is unavailable at ',
            'falling back to BlobStorageConfig',
        )

    capture_audit = CanonicalCaptureAuditFileOutput(cluster.config.audit_file_path)
    with capture_audit:
        execute_dstool_grpc(
            cluster,
            token,
            evict_cmd,
            allowed_failure=allowed_failure,
            expected_stderr_substrings=expected_stderr_substrings,
        )
    return capture_audit.canonize()
