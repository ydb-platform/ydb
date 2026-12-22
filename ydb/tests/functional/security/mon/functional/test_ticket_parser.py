# -*- coding: utf-8 -*-
import json
import re

import pytest
import requests

from ydb.tests.library.common.types import Erasure
from ydb.tests.library.common.wait_for import retry_assertions
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.kikimr_runner import KiKiMR


ADMIN = 'root@builtin'
VIEWER = 'monitoring@builtin'
CLEAR_CACHE = {'action': 'clear_cache'}


@pytest.fixture
def ticket_parser_cluster():
    config = KikimrConfigGenerator(
        nodes=1,
        erasure=Erasure.NONE,
        enforce_user_token_requirement=True,
        default_clusteradmin=ADMIN,
        enable_audit_log=True,
        audit_log_config={
            'file_backend': {'format': 'JSON_LOG_COMPATIBLE'},
            'log_class_config': [{
                'log_class': 'ClusterAdmin',
                'enable_logging': True,
                'log_phase': ['Completed'],
            }],
        },
    )
    config.yaml_config['domains_config']['security_config']['monitoring_allowed_sids'] = [ADMIN, VIEWER]
    cluster = KiKiMR(config)
    cluster.start()
    yield cluster
    cluster.stop()


def _cache_stats(page):
    return dict(re.findall(r'<td>(User Tokens|Refresh Queue|Refresh Queue Time)</td><td>([^<]+)</td>', page))


def _check_audit(cluster):
    expected = [
        (VIEWER, 'ERROR', '0', 'Access denied'),
        (ADMIN, 'SUCCESS', '2', None),
        (ADMIN, 'SUCCESS', '0', None),
    ]

    def read_records():
        with open(cluster.config.audit_file_path) as audit_file:
            records = [json.loads(line) for line in audit_file if line.endswith('\n')]
        records = [r for r in records if r.get('operation') == 'CLEAR CACHED TICKET ERRORS']
        assert len(records) >= len(expected), records
        return records

    records = retry_assertions(read_records, step_seconds=0.1)
    assert len(records) == len(expected), records
    for record, (subject, status, removed, reason) in zip(records, expected):
        assert record['component'] == 'ticket-parser'
        assert record['subject'] == subject
        assert record['node_id'] == str(cluster.nodes[1].node_id)
        assert record['remote_address'] not in ('', '{none}')
        assert record['status'] == status
        assert record['removed'] == removed
        assert record['marked'] == '0'
        assert record.get('reason') == reason
        assert f'Builtin {subject}' not in json.dumps(record)


def test_monitoring_clear_ticket_cache(ticket_parser_cluster):
    node = ticket_parser_cluster.nodes[1]
    base_url = f'http://{node.host}:{node.mon_port}'
    ticket_parser_path = '/actors/ticket_parser'

    def request(user, status=200, method='GET', path=ticket_parser_path, **kwargs):
        response = requests.request(
            method, base_url + path, headers={'Authorization': f'Builtin {user}'},
            allow_redirects=False, timeout=10, **kwargs
        )
        assert response.status_code == status, response.text
        return response

    def cache_misses():
        return node.monitor.sensor('auth', 'TicketsCacheMiss', subsystem='TicketParser')

    # Both monitoring users have successful tickets with different refresh times.
    page = request(ADMIN).text
    assert '<form method="post">' in page
    assert 'name="action" value="clear_cache"' in page
    assert 'Clear cached ticket errors on this node' in page
    viewer_page = request(VIEWER).text
    assert 'clear_cache' not in viewer_page

    # With five entries, pushing the permanent error moves the earliest ticket to index 2.
    # Erasing the root without rebuilding the heap would leave a later ticket at the front.
    initial_queue_size = int(_cache_stats(viewer_page)['Refresh Queue'])
    for i in range(initial_queue_size, 5):
        # The ticket is valid, but its SID has no monitoring access.
        request(f'other-{i}@builtin', 403)
    before = _cache_stats(request(ADMIN).text)
    assert before['Refresh Queue'] == '5'

    # Only the permanent error gets a refresh queue entry.
    request('user@system', 403)
    request('user@error', 503)
    misses = cache_misses()
    assert misses is not None
    cached = _cache_stats(request(ADMIN, params=CLEAR_CACHE).text)
    assert int(cached['User Tokens']) == int(before['User Tokens']) + 2
    assert int(cached['Refresh Queue']) == int(before['Refresh Queue']) + 1
    assert cached['Refresh Queue Time'] < before['Refresh Queue Time']

    # Only the POST form can trigger a clear, and only for an administrator.
    assert _cache_stats(request(ADMIN, method='POST', params=CLEAR_CACHE).text) == cached
    request(VIEWER, 403, 'POST', data=CLEAR_CACHE)
    request('user@system', 403)
    assert cache_misses() == misses

    for path in (f'/node/{node.node_id}{ticket_parser_path}', ticket_parser_path):
        response = request(ADMIN, 303, 'POST', path=path, data=CLEAR_CACHE)
        assert response.headers['Location'] == path
        assert _cache_stats(request(ADMIN, path=response.headers['Location']).text) == before

    request(VIEWER)
    assert cache_misses() == misses

    request('user@system', 403)
    assert cache_misses() == misses + 1
    request('user@error', 503)
    assert cache_misses() == misses + 2
    _check_audit(ticket_parser_cluster)
