# -*- coding: utf-8 -*-
"""Client for the partition chaos monitoring page.

Fault rules are armed on the tablet that owns the DBG, so targeting is
tablet id plus the ``node:pdisk:slot`` triple — the storage node's mon
port is not required.
"""

import logging

import requests

from ydb.tests.functional.nbs.lib.fixtures.mon import find_table

logger = logging.getLogger(__name__)


def _cell(headers, row, name, default=''):
    name = name.lower()
    for i, header in enumerate(headers):
        if header.lower() == name:
            return row[i] if i < len(row) else default
    return default


def _parse_int(value, default=0):
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return default


class ChaosPage:
    """POST/GET helper for ``/tablets/app?page=chaos``."""

    def __init__(self, nbs_cluster):
        self._cluster = nbs_cluster.cluster

    def arm(
        self,
        tablet_id,
        node_id,
        pdisk_id,
        slot_id,
        role,
        count=1,
        status='ERROR',
        op=None,
        reason=None,
        dbg='all',
    ):
        """Arm a per-request fault rule on one slot."""
        params = {
            'action': 'fail',
            'node': node_id,
            'pdisk': pdisk_id,
            'slot': slot_id,
            'role': role,
            'count': count,
            'status': status,
            'dbg': dbg,
        }
        if op:
            params['op'] = op
        if reason:
            params['reason'] = reason
        logger.info(
            'chaos arm tablet=%s slot=%s:%s:%s role=%s count=%s status=%s',
            tablet_id,
            node_id,
            pdisk_id,
            slot_id,
            role,
            count,
            status,
        )
        return self._post(tablet_id, params)

    def clear(self, tablet_id, dbg='all'):
        """Drop armed fault rules on one DBG or every DBG."""
        logger.info('chaos clear tablet=%s dbg=%s', tablet_id, dbg)
        return self._post(tablet_id, {'action': 'clearfaults', 'dbg': dbg})

    def page(self, tablet_id):
        """Return the chaos page HTML."""
        url = '{}/tablets/app?TabletID={}&page=chaos'.format(
            self._base(), tablet_id
        )
        response = requests.get(url, timeout=10)
        assert response.status_code == 200, (
            'chaos GET failed: {} status={} body={}'.format(
                url, response.status_code, response.text[:500]
            )
        )
        return response.text

    def fault_rules(self, tablet_id):
        """Parse the Fault rules table, identified by the Remaining header."""
        headers, rows = find_table(self.page(tablet_id), 'Remaining')
        if not headers:
            return []
        rules = []
        for row in rows:
            rules.append(
                {
                    'dbg': _cell(headers, row, 'DBG'),
                    'role': _cell(headers, row, 'Role').lower(),
                    'slot': _cell(headers, row, 'Slot'),
                    'operation': _cell(headers, row, 'Operation'),
                    'status': _cell(headers, row, 'Status'),
                    'remaining': _parse_int(_cell(headers, row, 'Remaining')),
                    'hits': _parse_int(_cell(headers, row, 'Hits')),
                }
            )
        return rules

    def rule_for_slot(self, tablet_id, node_id, pdisk_id, slot_id, role):
        """Return the first rule for ``role`` on ``node:pdisk:slot``, or None."""
        wanted = '{}:{}:{}'.format(node_id, pdisk_id, slot_id)
        for rule in self.fault_rules(tablet_id):
            if rule['slot'] == wanted and rule['role'] == role:
                return rule
        return None

    def _base(self):
        node = self._cluster.nodes[1]
        return 'http://{}:{}'.format(node.host, node.mon_port)

    def _post(self, tablet_id, params):
        query = {'TabletID': tablet_id, 'page': 'chaos'}
        query.update(params)
        url = '{}/tablets/app'.format(self._base())
        qs = '&'.join('{}={}'.format(k, v) for k, v in query.items())
        # The tablet reads URL parameters; the monitoring proxy routes POST
        # requests using the same parameters from the request body.
        response = requests.post(
            '{}?{}'.format(url, qs), data=query, timeout=10
        )
        assert response.status_code == 200, (
            'chaos POST failed: {} status={} body={}'.format(
                url, response.status_code, response.text[:500]
            )
        )
        return response.text
