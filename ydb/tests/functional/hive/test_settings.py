import concurrent.futures
from html.parser import HTMLParser
import unittest
from pathlib import Path

import yatest.common

import requests

from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.kikimr_runner import KiKiMR


class SettingsInputs(HTMLParser):
    def __init__(self, html):
        super().__init__()
        self.inputs = {}
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == 'input' and 'id' in attrs:
            self.inputs[attrs['id']] = attrs


class TestHiveSettings(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        config = KikimrConfigGenerator(nodes=1)
        config.yaml_config['hive_config'] = {
            'balancer_ignore_tablet_types': [8],  # Dummy is inherited, local edits add to it.
            'default_tablet_limit': [{'type': 12, 'max_count': 0}],
        }
        config.yaml_config.setdefault('feature_flags', {})['enable_tablet_dev_ui_secure_path'] = True
        cls.cluster = KiKiMR(config)
        cls.cluster.start()
        node = cls.cluster.nodes[1]
        cls.url = f'http://{node.host}:{node.mon_port}/tablets/app/secure?TabletID=72057594037968897&page=Settings'
        # Keep the real rendered controls available for browser regression checks.
        for name, url in (
            ('hive-settings.html', cls.url),
            ('hive-landing.html', cls.url.replace('&page=Settings', '')),
        ):
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            Path(yatest.common.output_path(name)).write_text(response.text)

    @classmethod
    def tearDownClass(cls):
        cls.cluster.stop()

    def read(self):
        response = requests.get(self.url, params={'format': 'json'}, timeout=30)
        response.raise_for_status()
        return response.json()

    def update(self, params, status=200):
        response = requests.post(self.url, params=params, timeout=30)
        self.assertEqual(response.status_code, status, response.text)
        result = response.json()
        self.assertEqual(result['status'], 'ok' if status == 200 else 'error', result)
        return result

    def test_numeric_and_inherited_readback(self):
        for value in ('1e+0', '0.001'):
            self.update({'MinScatterToBalance': value})
            self.assertEqual(float(self.read()['settings']['MinScatterToBalance']['value']), float(value))
        self.update({'MaxBootBatchSize': '77'})
        self.assertEqual(self.read()['settings']['MaxBootBatchSize'], {'value': '77', 'overridden': True})
        cleared = self.update({'MaxBootBatchSize': ''})
        self.assertEqual(cleared['settings']['MaxBootBatchSize'], {'value': '1000', 'overridden': False})
        self.assertEqual(self.read()['settings']['MaxBootBatchSize'], cleared['settings']['MaxBootBatchSize'])
        for field in ('TabletEventHistorySize', 'NodeEventHistorySize'):
            self.update({field: '5000'})
            self.update({field: '5001'}, 400)
            self.assertEqual(self.read()['settings'][field]['value'], '5000')
            html = requests.get(self.url, timeout=30)
            html.raise_for_status()
            self.assertEqual(SettingsInputs(html.text).inputs[field]['value'], '5000')

    def test_repeated_types_are_local_additions_and_invalid_updates_are_atomic(self):
        self.update({'BalancerIgnoreTabletTypes': 'Hive'})
        actual = self.read()['settings']['BalancerIgnoreTabletTypes']
        self.assertEqual(actual, {'value': 'Hive', 'effective': 'Dummy;Hive', 'overridden': True})
        self.update({'BalancerIgnoreTabletTypes': 'Hive'})  # no-op response must be JSON
        original = self.read()
        for key, value in (
            ('BalancerIgnoreTabletTypes', 'DataShard;CoordTypo'),
            ('BalancerIgnoreTabletTypes', 'CoordTypo'),
            ('DefaultTabletLimit', '23:0;Bad:0'),
            ('allowedMetrics', 'DS:000;H:x00'),
            ('MinScatterToBalance', '1e 0'),
        ):
            with self.subTest(key=key, value=value):
                self.update({key: value, 'MaxBootBatchSize': '23', 'resetAllowedMetrics': '1'}, 400)
                self.assertEqual(self.read(), original)
        self.update({'BalancerIgnoreTabletTypes': ''})
        self.assertEqual(self.read()['settings']['BalancerIgnoreTabletTypes'],
                         {'value': '', 'effective': 'Dummy', 'overridden': False})

    def test_concurrent_cell_patches_survive_same_and_different_rows(self):
        original = self.read()['allowedMetrics']
        ds = list(original['DS'])
        hive = list(original['H'])
        ds[0] = str(1 - int(ds[0]))
        ds[1] = str(1 - int(ds[1]))
        hive[2] = str(1 - int(hive[2]))
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(self.update, {'allowedMetrics': f'DS:{ds[0]}--'})
            second = pool.submit(self.update, {'allowedMetrics': f'DS:-{ds[1]}-;H:--{hive[2]}'})
            first.result()
            second.result()
        actual = self.read()['allowedMetrics']
        self.assertEqual(actual['DS'], ''.join(ds))
        self.assertEqual(actual['H'], ''.join(hive))
        self.update({'allowedMetrics': f'DS:{ds[0]}--'})  # stale same-value patch
        self.assertEqual(self.read()['allowedMetrics'], actual)
        self.update({'resetAllowedMetrics': '1'})
        self.assertEqual(self.read()['allowedMetrics'], original)
        self.assertFalse(self.read()['allowedMetricsOverridden'])

    def test_numeric_enum_limits_and_cms_release(self):
        self.update({'DefaultTabletLimit': '23:0'})
        self.assertEqual(self.read()['tabletLimits']['23'], '0')
        self.update({'DefaultTabletLimit': 'TxAllocator:1000000'})
        self.assertNotIn('23', self.read()['tabletLimits'])
        self.update({'DefaultTabletLimit': 'KV:0'})
        self.update({'DefaultTabletLimit': '12:1000000'})
        self.assertEqual(self.read()['tabletLimits']['12'], '0')
