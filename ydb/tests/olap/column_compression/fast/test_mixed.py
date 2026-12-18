import logging
import os
import pytest
import yatest.common
from datetime import datetime, timedelta
import ydb

from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.kikimr_runner import KiKiMR
from ydb.tests.olap.common.ydb_client import YdbClient

logger = logging.getLogger(__name__)


class TestMixedCompression(object):
    ''' Implements https://github.com/ydb-platform/ydb/issues/13626 '''
    test_name = "mixed_compression"

    @classmethod
    def setup_class(cls):
        ydb_path = yatest.common.build_path(os.environ.get("YDB_DRIVER_BINARY"))
        logger.info(yatest.common.execute([ydb_path, "-V"], wait=True).stdout.decode("utf-8"))
        config = KikimrConfigGenerator(
            extra_feature_flags=[
                "enable_olap_compression"
            ]
        )
        cls.cluster = KiKiMR(config)
        cls.cluster.start()
        node = cls.cluster.nodes[1]
        cls.ydb_client = YdbClient(database=f"/{config.domain_name}", endpoint=f"grpc://{node.host}:{node.port}")
        cls.ydb_client.wait_connection()

        cls.test_dir = f"{cls.ydb_client.database}/{cls.test_name}"

    @classmethod
    def teardown_class(cls):
        cls.ydb_client.stop()
        cls.cluster.stop()

    @pytest.mark.parametrize("suffix, compression_settings", [
        ("reset", ""),
        ("off", "algorithm=off"),
        ("lz4", "algorithm=lz4"),
        ("zstd", "algorithm=zstd"),
        ("zstd_zero", "algorithm=zstd, level=0"),
        ("zstd_max", "algorithm=zstd, level=22"),
        ("upper_off", "algorithm=OFF"),
        ("mixed_lz4", "algorithm=Lz4"),
        ("upper_zstd", "algorithm=ZSTD, level=3"),
    ])
    def test_create_and_alter_with_same_compression(self, suffix, compression_settings):
        table_path = f"{self.test_dir}/same_compression_{suffix}"
        self.ydb_client.query(
            f"""
                CREATE TABLE `{table_path}` (
                    key Uint64 NOT NULL,
                    created Utf8 COMPRESSION({compression_settings}),
                    altered Utf8,
                    PRIMARY KEY(key)
                )
                WITH (STORE = COLUMN)
            """
        )
        self.ydb_client.query(
            f"""
                ALTER TABLE `{table_path}`
                    ADD COLUMN added Utf8 COMPRESSION({compression_settings});
            """
        )
        self.ydb_client.query(
            f"""
                ALTER TABLE `{table_path}`
                    ALTER COLUMN altered SET COMPRESSION({compression_settings});
            """
        )

    def test_create_with_mixed_value_compression(self):
        table_path = f"{self.test_dir}/create_mixed_value_table"

        self.ydb_client.query(
            f"""
                CREATE TABLE `{table_path}` (
                    key Uint64 NOT NULL COMPRESSION(algorithm=off),
                    vInt Int32 COMPRESSION(algorithm=lz4),
                    vStr Utf8 COMPRESSION(algorithm=zstd),
                    vFlt Float COMPRESSION(algorithm=zstd, level=5),
                    vTs Timestamp COMPRESSION(algorithm=zstd, level=22),
                    PRIMARY KEY(key),
                )
                WITH (
                    STORE = COLUMN
                )
            """
        )

        now = datetime.now()
        data = []
        for i in range(100):
            data.append({
                'key': i,
                'vInt': i,
                'vStr': str(i),
                'vFlt': i * 0.1 - 1,
                'vTs': (now + timedelta(seconds=i)),  # .isoformat(),
            })

        column_types = ydb.BulkUpsertColumns()
        column_types.add_column("key", ydb.PrimitiveType.Uint64)
        column_types.add_column("vInt", ydb.PrimitiveType.Int32)
        column_types.add_column("vStr", ydb.PrimitiveType.Utf8)
        column_types.add_column("vFlt", ydb.PrimitiveType.Float)
        column_types.add_column("vTs", ydb.PrimitiveType.Timestamp)

        self.ydb_client.bulk_upsert(table_path, column_types, data)

        result_sets = self.ydb_client.query(f"SELECT * FROM `{table_path}` WHERE key = 42")

        assert len(result_sets[0].rows) == 1
        row = result_sets[0].rows[0]
        assert row['key'] == 42
        assert row['vInt'] == 42
        assert row['vStr'] == '42'
        assert 3.19 < row['vFlt'] < 3.21
        assert (now + timedelta(seconds=41)) < row['vTs'] < (now + timedelta(seconds=43))

    def test_create_with_mixed_key_compression(self):
        table_path = f"{self.test_dir}/create_mixed_key_table"

        self.ydb_client.query(
            f"""
                CREATE TABLE `{table_path}` (
                    key1 Uint16 NOT NULL COMPRESSION(algorithm=off),
                    key2 Uint16 NOT NULL COMPRESSION(algorithm=lz4),
                    key3 Uint16 NOT NULL COMPRESSION(algorithm=zstd),
                    val Int32,
                    PRIMARY KEY(key1, key2, key3),
                )
                WITH (
                    STORE = COLUMN
                )
            """
        )

        data = []
        for i in range(100):
            data.append({
                'key1': i,
                'key2': i + 5,
                'key3': i * 3,
                'val': i + 7,
            })

        column_types = ydb.BulkUpsertColumns()
        column_types.add_column("key1", ydb.PrimitiveType.Uint16)
        column_types.add_column("key2", ydb.PrimitiveType.Uint16)
        column_types.add_column("key3", ydb.PrimitiveType.Uint16)
        column_types.add_column("val", ydb.PrimitiveType.Int32)

        self.ydb_client.bulk_upsert(table_path, column_types, data)

        result_sets = self.ydb_client.query(f"SELECT * FROM `{table_path}` WHERE key1 = 10")

        assert len(result_sets[0].rows) == 1
        row = result_sets[0].rows[0]
        assert row['key1'] == 10
        assert row['key2'] == 15
        assert row['key3'] == 30
        assert row['val'] == 17
