import pytest
import yaml

from ydb.draft import DynamicConfigClient
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.compatibility.fixtures import RollingUpgradeAndDowngradeFixture


class TestDynamicConfig(RollingUpgradeAndDowngradeFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        yield from self.setup_cluster(erasure=Erasure.NONE, nodes=2)

    def test_rotate_s3_credentials(self):
        initial = {'access_key': 'initial-access', 'secret_key': 'initial-secret'}
        rotated = {'access_key': 'rotated-access', 'secret_key': 'rotated-secret'}
        node_count = len(self.cluster.nodes)
        expected = None

        for step, _ in enumerate(self.roll()):
            client = DynamicConfigClient(self.driver)
            current = client.get_config()
            if expected is not None:
                config = yaml.safe_load(current.config)
                assert config['config']['column_shard_config']['s3_client'] == expected

            if step in (0, node_count):
                expected = initial if step == 0 else rotated
                config = {
                    'metadata': {'kind': 'MainConfig', 'cluster': current.cluster, 'version': current.version},
                    'config': {'yaml_config_enabled': True, 'column_shard_config': {'s3_client': expected}},
                    'allowed_labels': {},
                    'selector_config': [],
                }
                client.replace_config(yaml.safe_dump(config), dry_run=False, allow_unknown_fields=False)

        assert step == 2 * node_count
