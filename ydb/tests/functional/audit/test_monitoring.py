import json
import time
import unittest

import requests

from ydb.tests.library.common.helpers import plain_or_under_sanitizer
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.kikimr_runner import KiKiMR


class TestMonitoringAudit(unittest.TestCase):
    def _start_cluster(self):
        config = KikimrConfigGenerator(
            nodes=1,
            erasure=Erasure.NONE,
            enforce_user_token_requirement=True,
            default_clusteradmin='root@builtin',
            default_users={'root': ''},
            enable_audit_log=True,
            audit_log_config={
                'file_backend': {'format': 'JSON_LOG_COMPATIBLE'},
                'log_class_config': [{
                    'log_class': 'ClusterAdmin',
                    'enable_logging': True,
                    'log_phase': ['Received', 'Completed'],
                }],
            },
        )
        self.cluster = KiKiMR(config)
        self.addCleanup(self.cluster.stop)
        self.cluster.start()
        node = self.cluster.nodes[1]
        self.base_url = f'http://{node.host}:{node.mon_port}'

    def _wait_for_records(self, path):
        deadline = time.monotonic() + plain_or_under_sanitizer(30, 120)
        records = []
        while time.monotonic() < deadline:
            records = []
            with open(self.cluster.config.audit_file_path) as audit_file:
                for line in audit_file:
                    if not line.endswith('\n'):
                        continue
                    record = json.loads(line)
                    if record.get('component') == 'monitoring' and record.get('url') == path:
                        records.append(record)
            if len(records) >= 2:
                return records
            time.sleep(0.1)
        self.fail(f'Expected both monitoring audit phases for {path}, got {records}')

    def test_password_is_masked_in_login_body(self):
        self._start_cluster()
        path = '/login'
        payload = {'user': 'root', 'password': 'invalid-password', 'database': '/Root'}
        masked_payload = {**payload, 'password': '***'}
        response = requests.post(self.base_url + path, json=payload, timeout=30)
        self.assertEqual(response.status_code, 403, response.text)
        records = self._wait_for_records(path)
        self.assertEqual([r['status'] for r in records], ['IN-PROCESS', 'ERROR'])
        for record in records:
            self.assertEqual(json.loads(record['body']), masked_payload)
