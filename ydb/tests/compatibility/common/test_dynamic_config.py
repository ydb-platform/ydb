import pytest
import requests
import yaml

from ydb.core.protos.console_config_pb2 import TConfigItem
from ydb.draft import DynamicConfigClient
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.compatibility import fixtures


class TestDynamicConfig(fixtures.RollingUpgradeAndDowngradeFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        yield from self.setup_cluster(erasure=Erasure.NONE, nodes=2)

    def get_main_config_history(self, **filters):
        response = requests.get(
            f'http://localhost:{self.cluster.nodes[1].mon_port}/cms/api/json/console/log',
            params={'affected-kinds': TConfigItem.MainYamlConfigChangeItem, **filters},
            timeout=30,
        )
        response.raise_for_status()
        history = response.json()
        assert history['Status']['Code'] == 'SUCCESS'
        return history.get('LogRecords', [])

    def replace_config(self, client, current, s3_client, *, read_history):
        config = {
            'metadata': {'kind': 'MainConfig', 'cluster': current.cluster, 'version': current.version},
            'config': {'yaml_config_enabled': True, 'column_shard_config': {'s3_client': s3_client}},
            'allowed_labels': {},
            'selector_config': [],
        }
        client.replace_config(yaml.safe_dump(config), dry_run=False, allow_unknown_fields=False)

        if not read_history:
            return None

        version = current.version + 1
        records = []
        for record in self.get_main_config_history():
            yaml_text = record['Data']['MainYamlConfigChange']['NewYamlConfig']
            config = yaml.safe_load(yaml_text)
            if config['metadata']['version'] == version:
                assert config['config']['column_shard_config']['s3_client']['bucket'] == s3_client['bucket']
                records.append(record)
        assert len(records) == 1, f'Expected one Console history row for configuration version {version}'
        return int(records[0]['Id'])

    def assert_history_redacted(self, record_id, new, old=None):
        records = self.get_main_config_history(limit=1, **{'from-id': record_id})
        assert len(records) == 1, f'Missing Console history row {record_id}'
        record = records[0]
        assert int(record['Id']) == record_id
        change = record['Data']['MainYamlConfigChange']
        record_text = str(record)
        configs = {'NewYamlConfig': new}
        if old is not None:
            configs['OldYamlConfig'] = old
        for field, expected in configs.items():
            assert expected['access_key'] not in record_text
            assert expected['secret_key'] not in record_text
            config = yaml.safe_load(change[field])
            assert config['config']['column_shard_config']['s3_client'] == {
                'bucket': expected['bucket'],
                'access_key': '[REDACTED]',
                'secret_key': '[REDACTED]',
            }

    def test_rotate_s3_credentials(self):
        initial = {'bucket': 'initial-bucket', 'access_key': 'initial-access', 'secret_key': 'initial-secret'}
        rotated = {'bucket': 'rotated-bucket', 'access_key': 'rotated-access', 'secret_key': 'rotated-secret'}
        node_count = len(self.cluster.nodes)
        # A binary built from the checkout is required to exercise history redaction.
        check_history = self.versions[1] == fixtures.string_version_to_tuple('current')

        for step, _ in enumerate(self.roll()):
            client = DynamicConfigClient(self.driver)
            current = client.get_config()
            if step:
                expected = initial if step <= node_count else rotated
                config = yaml.safe_load(current.config)
                assert config['config']['column_shard_config']['s3_client'] == expected

            if step == 0:
                initial_record_id = self.replace_config(client, current, initial, read_history=check_history)
            elif step == node_count:
                if check_history:
                    self.assert_history_redacted(initial_record_id, new=initial)
                rotated_record_id = self.replace_config(client, current, rotated, read_history=check_history)
            elif step == 2 * node_count and check_history:
                self.assert_history_redacted(rotated_record_id, new=rotated, old=initial)

        assert step == 2 * node_count
