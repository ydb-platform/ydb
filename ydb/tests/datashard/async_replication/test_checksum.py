from contextlib import ExitStack

import pytest
import ydb

from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from ydb.tests.datashard.lib.multicluster_test_base import MulticlusterTestBase
from ydb.tests.library.replication.checksum import (
    FEATURE_FLAGS, HASH_LENGTHS, ReplicationTarget, checkout_session, checksum, create_replication,
    describe_table, wait_for,
)


class TestReplicationChecksum(MulticlusterTestBase):
    # SWITCHOVER can only attach an existing table when requested by a cluster administrator.
    DEFAULT_CLUSTERADMIN = "root@builtin"

    @classmethod
    def build_cluster(cls):
        return super().build_cluster(default_clusteradmin=cls.DEFAULT_CLUSTERADMIN)

    @classmethod
    def get_extra_feature_flags(cls):
        return super().get_extra_feature_flags() + FEATURE_FLAGS + [
            "enable_async_replication_schema_changes",
            "enable_cdc_key_range_partitioning",  # Required for GLOBAL replication.
        ]

    @classmethod
    def get_extra_grpc_services(cls):
        return ["replication"]

    @classmethod
    def get_replication_config(cls):
        return {"checksum_history_limit": 2}

    @pytest.fixture(autouse=True)
    def connections(self):
        with ExitStack() as stack:
            drivers = []
            for cluster in self.clusters:
                driver = stack.enter_context(ydb.Driver(
                    endpoint=self.get_endpoint(cluster), database=self.database,
                    credentials=ydb.AccessTokenCredentials(self.DEFAULT_CLUSTERADMIN),
                ))
                driver.wait(timeout=30)
                drivers.append(driver)
            self.src_driver, self.dst_driver = drivers
            self.src = stack.enter_context(ydb.QuerySessionPool(self.src_driver))
            self.dst = stack.enter_context(ydb.QuerySessionPool(self.dst_driver))
            self.replication = f"{self.database}/checksum_{self.hash_short}"
            self.source = f"{self.database}/source_{self.hash_short}"
            self.destination = f"{self.database}/destination_{self.hash_short}"
            self.create_table(self.src, self.source)
            yield

    @staticmethod
    def create_table(pool, path):
        pool.execute_with_retries(f"""
            CREATE TABLE `{path}` (id Uint64 NOT NULL, value Utf8, PRIMARY KEY (id))
            WITH (PARTITION_AT_KEYS = (10, 20))
        """)

    def start(self, *, second=False, **options):
        tables = [(self.source, self.destination)]
        if second:
            self.create_table(self.src, self.source + "_other")
            tables.append((self.source + "_other", self.destination + "_other"))
        create_replication(self.dst, self.replication, self.get_endpoint(self.clusters[0]),
                           self.database, tables, **options)
        targets = [ReplicationTarget(self.dst_driver, self.replication, src, dst) for src, dst in tables]
        for target in targets:
            target.wait_ready(self.src_driver)
        return targets

    def wait_rows(self, expected, extra=False):
        def read():
            columns = "id, value, extra" if extra else "id, value"
            rows = self.dst.execute_with_retries(f"SELECT {columns} FROM `{self.destination}` ORDER BY id")[0].rows
            return [(row.id, row.value, row.extra) if extra else (row.id, row.value) for row in rows]

        wait_for(f"destination rows {expected}", read, lambda rows: rows == expected)

    def test_empty_table(self):
        target, = self.start()
        result = target.check(self.src)
        assert result.source.row_count == 0
        assert result.source.hash == "0" * 16

    @pytest.mark.parametrize("algorithm", HASH_LENGTHS)
    def test_checksum_with_data(self, algorithm):
        self.src.execute_with_retries(f"""
            UPSERT INTO `{self.source}` (id, value) VALUES (1, 'one'), (2, 'two'), (11, NULL), (21, 'three')
        """)
        target, = self.start()
        self.src.execute_with_retries(f"UPDATE `{self.source}` SET value = 'changed' WHERE id = 21")
        self.src.execute_with_retries(f"DELETE FROM `{self.source}` WHERE id = 2")
        previous = target.status()
        with checkout_session(self.src) as session:
            published = target.publish_checksum(session, algorithm)
        # These writes must reach the destination without entering the retained snapshot.
        self.src.execute_with_retries(f"UPSERT INTO `{self.source}` (id, value) VALUES (1, 'new'), (22, 'later')")
        result = target.wait_result(previous, published)
        assert result.source.row_count == 3
        self.wait_rows([(1, "new"), (11, None), (21, "changed"), (22, "later")])
        assert target.check(self.src, algorithm).source.row_count == 4

    def test_mismatch_and_recovery(self):
        self.create_table(self.dst, self.destination)
        self.src.execute_with_retries(f"UPSERT INTO `{self.source}` (id, value) VALUES (1, 'source')")
        self.dst.execute_with_retries(f"UPSERT INTO `{self.destination}` (id, value) VALUES (1, 'different')")
        target, = self.start(switchover=True)
        mismatch = target.check(self.src, matches=False)
        assert mismatch.source.row_count == mismatch.destination.row_count == 1
        assert mismatch.source.hash != mismatch.destination.hash
        assert mismatch.destination.hash == checksum(self.dst, self.destination).hash

        self.src.execute_with_retries(f"UPSERT INTO `{self.source}` (id, value) VALUES (1, 'repaired')")
        match = target.check(self.src)
        self.wait_rows([(1, "repaired")])
        assert list(target.status().last_results) == [match, mismatch]

    def test_checksum_history(self):
        target, = self.start()
        history = []
        for key, algorithm in enumerate(HASH_LENGTHS):
            self.src.execute_with_retries(f"UPSERT INTO `{self.source}` (id, value) VALUES ({key}, 'row')")
            history.insert(0, target.check(self.src, algorithm))
            assert list(target.status().last_results) == history[:2]

    def test_target_isolation(self):
        first, second = self.start(second=True)
        self.src.execute_with_retries(f"UPSERT INTO `{self.source}` (id, value) VALUES (1, 'first')")
        assert first.check(self.src).source.row_count == 1
        saved = first.status()
        assert not second.item(second.describe()).HasField("checksum_status")
        assert second.check(self.src, "Sha256").source.row_count == 0
        assert first.status() == saved

    def test_checksum_across_schema_changes(self):
        target, = self.start()
        self.src.execute_with_retries(f"UPSERT INTO `{self.source}` (id, value) VALUES (1, 'before')")
        before = target.check(self.src)
        self.wait_rows([(1, "before")])
        self.src.execute_with_retries(f"ALTER TABLE `{self.source}` ADD COLUMN extra Uint64")
        self.src.execute_with_retries(f"UPSERT INTO `{self.source}` (id, extra) VALUES (1, 42)")
        added = target.check(self.src)
        assert added.source.hash != before.source.hash
        self.wait_rows([(1, "before", 42)], extra=True)
        self.src.execute_with_retries(f"ALTER TABLE `{self.source}` DROP COLUMN extra")
        assert target.check(self.src).source == before.source
        assert {c.name for c in describe_table(self.dst_driver, self.destination).columns} == {"id", "value"}
        self.wait_rows([(1, "before")])

    def test_global_unsupported(self):
        target, = self.start(consistency="GLOBAL")
        previous = target.status()
        with checkout_session(self.src) as session:
            target.publish_checksum(session, "CityHash64")
        status = target.wait_attempt(previous)
        assert status.status == StatusIds.UNSUPPORTED, status
        assert "GLOBAL" in str(status.issues), status
        assert not status.last_results, status
        self.src.execute_with_retries(f"UPSERT INTO `{self.source}` (id, value) VALUES (1, 'after')")
        self.wait_rows([(1, "after")])
