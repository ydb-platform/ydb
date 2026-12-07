import logging
import os
import pytest
import yatest.common
import ydb

from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.kikimr_runner import KiKiMR
from ydb.tests.olap.common.ydb_client import YdbClient

logger = logging.getLogger(__name__)


class TestIncorrectCompression(object):
    ''' Implements https://github.com/ydb-platform/ydb/issues/13626 '''
    test_name = "try_incorrect_compression"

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

    COMPRESSION_CASES = [
        ("just_text", 'qwerty', "mismatched input", ydb.issues.Error),
        ("unknown_key", 'codec=lz4', "Only algorithm and level settings supported", ydb.issues.Error),
        ("unknown_algorithm", 'algorithm=rar', "Unknown compression algorithm", ydb.issues.BadRequest),
        ("only_level", 'level=3', "specified without an algorithm", ydb.issues.BadRequest),
        ("negative_level", 'algorithm=zstd, level=-1', "extraneous input", ydb.issues.Error),
        ("too_big_level", 'algorithm=zstd, level=99', "Compression level 99 is out of range", ydb.issues.BadRequest),
        ("overflowing_level", 'algorithm=zstd, level=4294967299', "Compression level 4294967299 is out of range", ydb.issues.BadRequest),
        ("off_with_level", 'algorithm=off, level=0', "Compression level is only supported for zstd", ydb.issues.BadRequest),
        ("lz4_with_level", 'algorithm=lz4, level=0', "Compression level is only supported for zstd", ydb.issues.BadRequest),
        ("double_algorithm", 'algorithm=lz4,algorithm=zstd', "algorithm\\\' setting can be specified only once", ydb.issues.Error),
        ("double_level", 'algorithm=zstd,level=1,level=9', "level\\\' setting can be specified only once", ydb.issues.Error),
    ]

    @pytest.mark.parametrize("suffix, compression_settings, error_text, error_type", COMPRESSION_CASES)
    def test_create_with_wrong_compression(self, suffix, compression_settings, error_text, error_type):
        compressed_table_path = f"{self.test_dir}/create_{suffix}"

        with pytest.raises(error_type) as ex:
            self.ydb_client.query(
                f"""
                    CREATE TABLE `{compressed_table_path}` (
                        key Uint64 NOT NULL COMPRESSION({compression_settings}),
                        vStr Utf8 COMPRESSION({compression_settings}),
                        PRIMARY KEY(key),
                    )
                    WITH (
                        STORE = COLUMN
                    )
                """
            )

        assert error_text in ex.value.message

    @pytest.mark.parametrize("suffix, compression_settings, error_text, error_type", COMPRESSION_CASES)
    def test_alter_to_wrong_compression(self, suffix, compression_settings, error_text, error_type):
        table_path = f"{self.test_dir}/alter_{suffix}"

        self.ydb_client.query(
            f"""
                CREATE TABLE `{table_path}` (
                    key Uint64 NOT NULL,
                    vStr Utf8,
                    PRIMARY KEY(key),
                )
                WITH (
                    STORE = COLUMN
                )
            """
        )

        with pytest.raises(error_type) as ex:
            self.ydb_client.query(
                f"""
                    ALTER TABLE `{table_path}`
                        ALTER COLUMN `vStr` SET COMPRESSION({compression_settings});
                """
            )

        assert error_text in ex.value.message

    @pytest.mark.parametrize("suffix, compression_settings, error_text, error_type", COMPRESSION_CASES)
    def test_add_with_wrong_compression(self, suffix, compression_settings, error_text, error_type):
        table_path = f"{self.test_dir}/add_{suffix}"

        self.ydb_client.query(
            f"""
                CREATE TABLE `{table_path}` (
                    key Uint64 NOT NULL,
                    vStr Utf8,
                    PRIMARY KEY(key),
                )
                WITH (
                    STORE = COLUMN
                )
            """
        )

        with pytest.raises(error_type) as ex:
            self.ydb_client.query(
                f"""
                    ALTER TABLE `{table_path}`
                        ADD COLUMN `vStr2` Utf8 COMPRESSION({compression_settings});
                """
            )

        assert error_text in ex.value.message

    def test_create_row_based_table_with_column_compression(self):
        table_path = f"{self.test_dir}/create_row_table"

        with pytest.raises(ydb.issues.Error) as ex:
            self.ydb_client.query(
                f"""
                    CREATE TABLE `{table_path}` (
                        key Uint64 NOT NULL,
                        vStr Utf8 COMPRESSION(algorithm=lz4),
                        PRIMARY KEY(key),
                    )
                """
            )

        assert "Column Compression is not supported in row tables" in ex.value.message

    def test_alter_row_based_table_alter_column_compression(self):
        table_path = f"{self.test_dir}/alter_row_table_alter_column"

        self.ydb_client.query(
            f"""
                CREATE TABLE `{table_path}` (
                    key Uint64 NOT NULL,
                    vStr Utf8,
                    PRIMARY KEY(key),
                )
            """
        )

        with pytest.raises(ydb.issues.Error) as ex:
            self.ydb_client.query(
                f"""
                    ALTER TABLE `{table_path}` ALTER COLUMN  vStr SET COMPRESSION(algorithm=lz4);
                """
            )

        assert "Column Compression is not supported in row tables" in ex.value.message

    def test_alter_row_based_table_add_column_with_compression(self):
        table_path = f"{self.test_dir}/alter_row_table_add_column"

        self.ydb_client.query(
            f"""
                CREATE TABLE `{table_path}` (
                    key Uint64 NOT NULL,
                    vStr Utf8,
                    PRIMARY KEY(key),
                )
            """
        )

        with pytest.raises(ydb.issues.Error) as ex:
            self.ydb_client.query(
                f"""
                    ALTER TABLE `{table_path}` ADD COLUMN  vStr2 Utf8 COMPRESSION(algorithm=zstd);
                """
            )

        assert "Column Compression is not supported in row tables" in ex.value.message
