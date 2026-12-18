import os
import yatest.common
import logging
import hashlib


from ydb.tests.library.harness.daemon import SeveralDaemonErrors
from ydb.tests.library.harness.kikimr_runner import KiKiMR
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.harness.util import LogLevels

logger = logging.getLogger(__name__)


class MulticlusterTestBase():
    DEFAULT_CLUSTERADMIN = None

    @classmethod
    def setup_class(cls):
        ydb_path = yatest.common.build_path(os.environ.get(
            "YDB_DRIVER_BINARY", "ydb/apps/ydbd/ydbd"))
        logger.error(yatest.common.execute(
            [ydb_path, "-V"], wait=True).stdout.decode("utf-8"))

        cls.ydb_cli_path = yatest.common.build_path("ydb/apps/ydb/ydb")

        cls.database = "/Root"
        cls.clusters = [cls.build_cluster(), cls.build_cluster()]

    @classmethod
    def build_cluster(cls):
        cluster = KiKiMR(KikimrConfigGenerator(erasure=cls.get_cluster_configuration(),
                                               default_clusteradmin=cls.DEFAULT_CLUSTERADMIN,
                                               extra_feature_flags=cls.get_extra_feature_flags(),
                                               disabled_feature_flags=cls.get_disabled_feature_flags(),
                                               extra_grpc_services=cls.get_extra_grpc_services(),
                                               replication_config=cls.get_replication_config(),
                                               column_shard_config={
            'disabled_on_scheme_shard': False,
            'lag_for_compaction_before_tierings_ms': 0,
            'compaction_actualization_lag_ms': 0,
            'optimizer_freshness_check_duration_ms': 0,
            'small_portion_detect_size_limit': 0,
        },
            additional_log_configs={
            'TX_TIERING': LogLevels.DEBUG, **cls.get_additional_log_configs()}))
        cluster.start()
        return cluster

    @staticmethod
    def get_cluster_configuration():
        return Erasure.NONE

    @classmethod
    def get_database(cls):
        return cls.database

    @staticmethod
    def get_endpoint(cluster):
        return "%s:%s" % (
            cluster.nodes[1].host, cluster.nodes[1].port
        )

    @classmethod
    def get_extra_feature_flags(cls):
        return [
            "enable_resource_pools",
            "enable_external_data_sources",
            "enable_tiering_in_column_shard",
        ]

    @classmethod
    def get_disabled_feature_flags(cls):
        return []

    @classmethod
    def get_extra_grpc_services(cls):
        return []

    @classmethod
    def get_replication_config(cls):
        return None

    @classmethod
    def get_additional_log_configs(cls):
        return {}

    @classmethod
    def teardown_class(cls):
        exceptions = []
        for cluster in cls.clusters:
            try:
                cluster.stop()
            except SeveralDaemonErrors as daemon_exceptions:
                exceptions.append(str(daemon_exceptions))

        if exceptions:
            raise SeveralDaemonErrors(exceptions)

    def setup_method(self):
        current_test_full_name = os.environ.get("PYTEST_CURRENT_TEST")
        self.table_path = "insert_table_" + \
            current_test_full_name.replace("::", ".").removesuffix(" (setup)")
        self.hash = hashlib.md5(self.table_path.encode()).hexdigest()
        self.hash_short = self.hash[:8]
