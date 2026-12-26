# -*- coding: utf-8 -*-
import json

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


def _check_audit(cluster):
    summary_op = 'CLEAR CACHED TICKET ERRORS SUMMARY'
    ticket_op = 'CLEAR CACHED TICKET ERROR'
    expected = [
        (VIEWER, 'ERROR', '0', 'Access denied'),
        (ADMIN, 'SUCCESS', '2', None),
        (ADMIN, 'SUCCESS', '0', None),
    ]

    def read_records():
        with open(cluster.config.audit_file_path) as audit_file:
            records = [json.loads(line) for line in audit_file if line.endswith('\n')]
        summaries = [r for r in records if r.get('operation') == summary_op]
        tickets = [r for r in records if r.get('operation') == ticket_op]
        assert len(summaries) >= len(expected), summaries
        assert len(tickets) >= 2, tickets
        return summaries, tickets

    summaries, tickets = retry_assertions(read_records, step_seconds=0.1)
    assert len(summaries) == len(expected), summaries
    assert len({r['clear_id'] for r in summaries}) == len(expected)
    for record, (subject, status, removed, reason) in zip(summaries, expected):
        assert record['clear_id']
        assert record['component'] == 'ticket-parser'
        assert record['subject'] == subject
        assert record['node_id'] == str(cluster.nodes[1].node_id)
        assert record['remote_address'] not in ('', '{none}')
        assert record['status'] == status
        assert record['removed'] == removed
        assert record['marked'] == '0'
        assert record.get('reason') == reason
        assert f'Builtin {subject}' not in json.dumps(record)

    # Only the first successful POST clears entries.
    cleared = summaries[1]
    assert len(tickets) == int(cleared['removed'])
    assert len({r['ticket'] for r in tickets}) == 2
    assert {r['error_retryable'] for r in tickets} == {'true', 'false'}
    for ticket in tickets:
        for field in ('component', 'clear_id', 'subject', 'remote_address', 'node_id', 'status'):
            assert ticket[field] == cleared[field]
        assert ticket['action'] == 'REMOVED'
        assert ticket['auth_type'] == 'Builtin'
        assert ticket['responses_left'] == '0'
        assert ticket['ticket'].startswith('****')
    for secret in ('user@error', 'user@system', f'Builtin {ADMIN}', 'Builtin error simulation'):
        assert secret not in json.dumps(tickets)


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

    page = request(ADMIN).text
    assert '<form method="post">' in page
    assert 'name="action" value="clear_cache"' in page
    assert 'Clear cached ticket errors on this node' in page
    viewer_page = request(VIEWER).text
    assert 'clear_cache' not in viewer_page

    request('user@system', 403)
    request('user@error', 503)
    misses = cache_misses()
    assert misses is not None

    # Neither query parameters nor a non-admin POST should invalidate cached errors.
    request(ADMIN, params=CLEAR_CACHE)
    request(ADMIN, method='POST', params=CLEAR_CACHE)
    request(VIEWER, 403, 'POST', data=CLEAR_CACHE)
    request('user@system', 403)
    request('user@error', 503)
    assert cache_misses() == misses

    for path in (f'/node/{node.node_id}{ticket_parser_path}', ticket_parser_path):
        response = request(ADMIN, 303, 'POST', path=path, data=CLEAR_CACHE)
        assert response.headers['Location'] == path
        page = request(ADMIN, path=response.headers['Location']).text
        assert 'name="action" value="clear_cache"' in page

    # Successful tickets remain cached. Only the two failed tickets cause new misses.
    request(VIEWER)
    assert cache_misses() == misses

    request('user@system', 403)
    assert cache_misses() == misses + 1
    request('user@error', 503)
    assert cache_misses() == misses + 2
    _check_audit(ticket_parser_cluster)
