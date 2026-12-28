import base64
import hashlib
import struct

import pytest
import requests

from ydb.core.tablet_flat.protos.flat_table_part_pb2 import TRoot
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.common.wait_for import retry_assertions
from ydb.tests.library.compatibility.fixtures import (
    RestartToAnotherVersionFixture,
    init_stable_binary_path,
    inter_stable_binary_path,
)
from ydb.tests.oss.ydb_sdk_import import ydb


TABLE = "btree_v2_rollback"
ROW_COUNT = 512
DELETED_KEYS = (13, 257, 490)


def _read_tablet_ids(pool, table_path, count):
    results = pool.execute_with_retries(
        "DECLARE $path AS Utf8; "
        "SELECT PartIdx, TabletId FROM `.sys/partition_stats` WHERE Path = $path AND FollowerId = 0;",
        {"$path": table_path},
    )
    tablets = {row["PartIdx"]: row["TabletId"] for row in results[0].rows if row["TabletId"]}
    assert tablets.keys() == set(range(count)), f"Expected {count} data shards for {table_path}, found {tablets}"
    return [tablets[index] for index in range(count)]


class _PageCollectionReader:
    def __init__(self, cluster, tablet_id):
        vslots = cluster.client.query_base_config().BaseConfig.VSlot
        assert vslots, "Expected at least one VSlot in the local cluster"
        self.slots = [vslot.VSlotId for vslot in vslots]
        node = cluster.nodes[1]
        self.base_url = f"http://{node.host}:{node.mon_port}"
        self.tablet_id = tablet_id

    def _get_blobs(self, slot, start, end, **options):
        response = requests.get(
            self.base_url + "/vdisk/getblob",
            params={
                "node_id": slot.NodeId,
                "pdisk_id": slot.PDiskId,
                "vslot_id": slot.VSlotId,
                "from": start,
                "to": end,
                **options,
            },
            timeout=10,
        )
        response.raise_for_status()
        result = response.json()
        assert not result.get("error_msg"), result["error_msg"]
        return result.get("logoblobs", [])

    def list_metadata_blobs(self):
        start = f"[{self.tablet_id}:0:0:0:0:0:0]"
        end = f"[{self.tablet_id + 1}:0:0:0:0:0:0]"
        metadata = {}
        for slot in self.slots:
            for blob in self._get_blobs(slot, start, end):
                blob_id = blob["id"]
                fields = blob_id.strip("[]").split(":")
                tablet_id = int(fields[0])
                cookie = int(fields[4])
                # TCookie::EIdx::Pack in flat_boot_cookie.h identifies page collection metadata.
                if tablet_id == self.tablet_id and ((cookie & 0x3FF000) >> 12) == 3:
                    metadata[blob_id] = slot
        return metadata

    def read_part_root(self, slot, blob_id):
        parts = self._get_blobs(slot, blob_id, blob_id, need_data=1)
        if not parts or (len(parts) == 1 and parts[0]["status"] == "NODATA"):
            # Compaction can supersede a page collection between listing and reading.
            return None
        assert len(parts) == 1 and parts[0]["status"] == "OK", f"Could not read pack {blob_id}: {parts}"
        data = base64.b64decode(parts[0]["data_base64"], validate=True)

        # flat_sausage_layout.h defines a header, an array of 24-byte blob IDs,
        # an entry (16 bytes) and extra (8 bytes) per page, and a 4-byte CRC.
        # The part writer places TRoot in the inline metadata between the arrays and the CRC.
        header = struct.Struct("<QII")
        magic, blob_count, page_count = header.unpack_from(data)
        assert magic == 0x44320999F0037888, f"Invalid page collection magic in {blob_id}"
        root_offset = header.size + 24 * (blob_count + page_count)
        assert root_offset <= len(data) - 4, f"Truncated page collection metadata in {blob_id}"
        return TRoot.FromString(data[root_offset:-4])

    def _tablet_internals(self, **params):
        response = requests.get(
            self.base_url + "/tablets/executorInternals",
            params={"TabletID": self.tablet_id, **params},
            timeout=10,
        )
        response.raise_for_status()
        return response.text

    def force_compaction(self):
        # 1001 is the local table ID of the first user table on this data shard.
        status = self._tablet_internals(force_compaction=1001)
        assert "Table will be compacted in the near future" in status, f"Could not compact tablet {self.tablet_id}"

    def assert_live(self, blob_id):
        assert f"Base: {blob_id}" in self._tablet_internals(), f"SST {blob_id} is no longer live"

    def find_compacted_part(
        self, previous_blobs, expected_rows, *, v1=None, v2=True, require_live=False, replaced_blob=None,
    ):
        require_live = require_live or replaced_blob is not None
        internals = self._tablet_internals() if require_live else ""
        assert "Forced compaction:" not in internals, f"Compaction is still running on tablet {self.tablet_id}"
        if replaced_blob is not None:
            assert f"Base: {replaced_blob}" not in internals, f"Compaction has not replaced SST {replaced_blob}"
        observed = {}
        metadata = self.list_metadata_blobs()
        for blob_id in sorted(metadata.keys() - previous_blobs):
            if require_live and f"Base: {blob_id}" not in internals:
                continue
            root = self.read_part_root(metadata[blob_id], blob_id)
            if root is None or not root.Layout.BTreeGroupIndexes:
                continue
            index = root.Layout.BTreeGroupIndexes[0]
            live_rows = index.RowCount - index.ErasedRowCount
            matches_v1 = v1 is None or (
                index.HasField("RootPageId") == v1 and (not v1 or index.LevelCount > 0)
            )
            matches_v2 = index.HasField("RootOffset") == v2 and (
                not v2 or (index.RootSize > 0 and index.LevelCountV2 > 0)
            )
            observed[blob_id] = (live_rows, matches_v1, matches_v2)
            if live_rows == expected_rows and matches_v1 and matches_v2:
                return blob_id
        raise AssertionError(
            f"No new SST on tablet {self.tablet_id} has {expected_rows} live rows "
            f"and the requested B-tree roots (V1={v1}, V2={v2}). "
            f"Observed (live rows, V1 matches, V2 matches) by blob ID: {observed}"
        )


def _create_single_shard_table(pool, *, table=TABLE):
    pool.execute_with_retries(
        f"""
        CREATE TABLE `{table}` (
            id Uint64 NOT NULL,
            payload String NOT NULL,
            PRIMARY KEY (id)
        ) WITH (AUTO_PARTITIONING_BY_SIZE = DISABLED, AUTO_PARTITIONING_BY_LOAD = DISABLED);
        """,
    )


def _upsert(pool, rows, *, table=TABLE):
    row_type = ydb.StructType().add_member("id", ydb.PrimitiveType.Uint64).add_member("payload", ydb.PrimitiveType.String)
    pool.execute_with_retries(
        f"""
        DECLARE $rows AS List<Struct<id: Uint64, payload: String>>;
        UPSERT INTO `{table}` (id, payload) SELECT id, payload FROM AS_TABLE($rows);
        """,
        {"$rows": ([{"id": key, "payload": value} for key, value in rows.items()], ydb.ListType(row_type))},
    )


def _assert_reads(pool, expected, point_keys, *, table=TABLE):
    def check(predicate, expected_keys):
        result = pool.execute_with_retries(f"SELECT id, payload FROM `{table}` {predicate} ORDER BY id;")
        rows = result[0].rows
        assert [row["id"] for row in rows] == expected_keys, predicate
        for row in rows:
            assert row["payload"] == expected[row["id"]], f"Wrong payload for id={row['id']}"

    for key in point_keys:
        check(f"WHERE id = {key}", [key] if key in expected else [])
    check("WHERE id >= 211 AND id < 317", sorted(key for key in expected if 211 <= key < 317))
    check("", sorted(expected))


class TestBTreeV2Rollback(RestartToAnotherVersionFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self, base_setup):
        if self.versions != [(26, 4, 1), (26, 3, 1)]:
            pytest.skip("This test covers the 26.4.1 to 26.3.1 downgrade")
        yield from self.setup_cluster(
            nodes=1,
            erasure=Erasure.NONE,
            extra_feature_flags=[
                "enable_local_dbbtree_index",
                "enable_local_dbbtree_index_v2",
                "enable_forced_compactions",
            ],
        )

    def test_reads_after_downgrade(self):
        # Keep the values deterministic and large enough to span many data pages.
        expected = {key: hashlib.shake_128(str(key).encode()).digest(1024) for key in range(ROW_COUNT)}
        updates = {key: hashlib.shake_128(f"update:{key}".encode()).digest(1024) for key in (0, 256, ROW_COUNT - 1)}
        point_keys = (*updates, *DELETED_KEYS)
        with ydb.QuerySessionPool(self.driver) as pool:
            _create_single_shard_table(pool)
            _upsert(pool, expected)

            [tablet_id] = retry_assertions(lambda: _read_tablet_ids(pool, f"{self.database_path}/{TABLE}", count=1))
            reader = _PageCollectionReader(self.cluster, tablet_id)
            # A compaction of just the initial writes has more live rows than the part we need.
            previous_blobs = set(reader.list_metadata_blobs())

            _upsert(pool, updates)
            expected.update(updates)
            deleted_keys = ", ".join(map(str, DELETED_KEYS))
            pool.execute_with_retries(f"DELETE FROM `{TABLE}` WHERE id IN ({deleted_keys});")
            for key in DELETED_KEYS:
                del expected[key]

            pool.execute_with_retries(f"ALTER TABLE `{TABLE}` COMPACT;")
            retry_assertions(lambda: reader.find_compacted_part(previous_blobs, len(expected)))
            _assert_reads(pool, expected, point_keys)

        del self.config.yaml_config["feature_flags"]["enable_local_dbbtree_index_v2"]
        self.change_cluster_version()

        # 26.4.1 omits the flat index when writing V2. The 26.3.1 reader uses the V1 B-tree.
        with ydb.QuerySessionPool(self.driver) as pool:
            _assert_reads(pool, expected, point_keys)


def _assert_mixed_format_ssts(fixture, *, initial_v2):
    split_key = ROW_COUNT // 2
    left_rows = {key: hashlib.shake_128(str(key).encode()).digest(1024) for key in range(split_key)}
    right_rows = {key: hashlib.shake_128(str(key).encode()).digest(1024) for key in range(split_key, ROW_COUNT)}
    point_keys = (0, split_key - 1, split_key, ROW_COUNT - 1)

    with ydb.QuerySessionPool(fixture.driver) as pool:
        pool.execute_with_retries(
            f"""
            CREATE TABLE `{TABLE}` (
                id Uint64 NOT NULL,
                payload String NOT NULL,
                PRIMARY KEY (id)
            ) WITH (
                PARTITION_AT_KEYS = ({split_key}),
                AUTO_PARTITIONING_BY_SIZE = DISABLED,
                AUTO_PARTITIONING_BY_LOAD = DISABLED
            );
            """,
        )
        left_tablet, right_tablet = retry_assertions(
            lambda: _read_tablet_ids(pool, f"{fixture.database_path}/{TABLE}", count=2)
        )
        left_reader = _PageCollectionReader(fixture.cluster, left_tablet)
        before_left = set(left_reader.list_metadata_blobs())
        _upsert(pool, left_rows)
        pool.execute_with_retries(f"ALTER TABLE `{TABLE}` COMPACT;")
        left_blob = retry_assertions(
            lambda: left_reader.find_compacted_part(
                before_left, len(left_rows), v1=not initial_v2, v2=initial_v2, require_live=True,
            )
        )

    flags = fixture.config.yaml_config["feature_flags"]
    flags["enable_local_dbbtree_index_v2"] = not initial_v2
    flags["enable_local_dbbtree_index"] = True
    fixture.change_cluster_version()

    with ydb.QuerySessionPool(fixture.driver) as pool:
        left_reader = _PageCollectionReader(fixture.cluster, left_tablet)
        retry_assertions(lambda: left_reader.assert_live(left_blob))
        _assert_reads(pool, left_rows, point_keys)

        # Compact only the right tablet so that the original SST stays live.
        right_reader = _PageCollectionReader(fixture.cluster, right_tablet)
        before_right = set(right_reader.list_metadata_blobs())
        _upsert(pool, right_rows)
        right_reader.force_compaction()
        right_blob = retry_assertions(
            lambda: right_reader.find_compacted_part(
                before_right, len(right_rows), v1=True, v2=not initial_v2, require_live=True,
            )
        )

        _assert_reads(pool, {**left_rows, **right_rows}, point_keys)
        left_reader.assert_live(left_blob)
        right_reader.assert_live(right_blob)


class TestBTreeV2Disable(RestartToAnotherVersionFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self, base_setup):
        if self.versions != [(26, 4, 1), (26, 4, 1)]:
            pytest.skip("This test changes B-tree feature flags within 26.4.1")
        yield from self.setup_cluster(
            nodes=1,
            erasure=Erasure.NONE,
            extra_feature_flags=["enable_local_dbbtree_index_v2", "enable_forced_compactions"],
            disabled_feature_flags=["enable_local_dbbtree_index", "enable_local_dbflat_index"],
        )

    def test_v2_only_sst_survives_disabling_v2(self):
        _assert_mixed_format_ssts(self, initial_v2=True)


@pytest.mark.parametrize(
    "base_setup",
    [[inter_stable_binary_path, inter_stable_binary_path, init_stable_binary_path]],
    indirect=True,
    ids=["rewrite_v2_to_v1_then_downgrade"],
)
class TestBTreeV2Rewrite(RestartToAnotherVersionFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self, base_setup):
        if self.versions != [(26, 4, 1), (26, 4, 1), (26, 3, 1)]:
            pytest.skip("This test rewrites a V2 SST on 26.4.1 before downgrading to 26.3.1")
        yield from self.setup_cluster(
            nodes=1,
            erasure=Erasure.NONE,
            extra_feature_flags=["enable_local_dbbtree_index_v2", "enable_forced_compactions"],
            disabled_feature_flags=["enable_local_dbbtree_index", "enable_local_dbflat_index"],
        )

    def test_v2_only_sst_rewritten_before_downgrade(self):
        expected = {key: hashlib.shake_128(str(key).encode()).digest(1024) for key in range(ROW_COUNT)}
        with ydb.QuerySessionPool(self.driver) as pool:
            _create_single_shard_table(pool)
            [tablet_id] = retry_assertions(lambda: _read_tablet_ids(pool, f"{self.database_path}/{TABLE}", count=1))
            reader = _PageCollectionReader(self.cluster, tablet_id)
            previous_blobs = set(reader.list_metadata_blobs())
            _upsert(pool, expected)
            pool.execute_with_retries(f"ALTER TABLE `{TABLE}` COMPACT;")
            v2_blob = retry_assertions(
                lambda: reader.find_compacted_part(previous_blobs, len(expected), v1=False, require_live=True)
            )

        flags = self.config.yaml_config["feature_flags"]
        flags["enable_local_dbbtree_index_v2"] = False
        flags["enable_local_dbbtree_index"] = True
        self.change_cluster_version()

        new_key = ROW_COUNT
        point_keys = (0, ROW_COUNT // 2, ROW_COUNT - 1, new_key)
        with ydb.QuerySessionPool(self.driver) as pool:
            reader = _PageCollectionReader(self.cluster, tablet_id)
            retry_assertions(lambda: reader.assert_live(v2_blob))
            previous_blobs = set(reader.list_metadata_blobs())

            # Make the replacement distinguishable from either input part by its row count.
            new_row = {new_key: hashlib.shake_128(str(new_key).encode()).digest(1024)}
            _upsert(pool, new_row)
            expected.update(new_row)
            reader.force_compaction()
            retry_assertions(
                lambda: reader.find_compacted_part(
                    previous_blobs, len(expected), v1=True, v2=False, replaced_blob=v2_blob,
                )
            )
            _assert_reads(pool, expected, point_keys)

        del self.config.yaml_config["feature_flags"]["enable_local_dbbtree_index_v2"]
        self.change_cluster_version()

        with ydb.QuerySessionPool(self.driver) as pool:
            _assert_reads(pool, expected, point_keys)


def _read_compacted_meta_bytes(monitor, tablet_id, expected_rows, blob_id):
    payload = monitor.tabletcounters(tablet_id)
    counters = payload.get("TabletCounters", {}).get("ExecutorCounters", {}).get("SimpleCounters", [])
    values = {counter["Name"]: int(counter["Value"]) for counter in counters}
    rows = values.get("DbRowsTotal", 0)
    parts = values.get("DbPartsCount", 0)
    meta_bytes = values.get("DbMetaBytes", 0)
    # The periodic counter sample must match the one verified compacted SST.
    pack_bytes = int(blob_id.split(":")[-2])
    assert rows == expected_rows and parts == 1 and meta_bytes == pack_bytes, (
        f"Tablet {tablet_id} has not reported its compacted data yet "
        f"(DbRowsTotal={rows}, DbPartsCount={parts}, DbMetaBytes={meta_bytes}, pack bytes={pack_bytes})"
    )
    return meta_bytes


@pytest.mark.parametrize(
    "base_setup", [[inter_stable_binary_path, inter_stable_binary_path]], indirect=True, ids=["restart_26_4_1"],
)
class TestBTreeV2Enable(RestartToAnotherVersionFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self, base_setup):
        if self.versions != [(26, 4, 1), (26, 4, 1)]:
            pytest.skip("This test changes B-tree feature flags within 26.4.1")
        yield from self.setup_cluster(
            nodes=1,
            erasure=Erasure.NONE,
            extra_feature_flags=["enable_local_dbbtree_index", "enable_forced_compactions"],
            disabled_feature_flags=["enable_local_dbbtree_index_v2", "enable_local_dbflat_index"],
        )

    def test_v1_only_and_dual_written_ssts_coexist(self):
        _assert_mixed_format_ssts(self, initial_v2=False)

    def _measure_compacted_meta_bytes(self, table, expected, *, v2):
        with ydb.QuerySessionPool(self.driver) as pool:
            _create_single_shard_table(pool, table=table)
            [tablet_id] = retry_assertions(lambda: _read_tablet_ids(pool, f"{self.database_path}/{table}", count=1))
            reader = _PageCollectionReader(self.cluster, tablet_id)
            previous_blobs = set(reader.list_metadata_blobs())
            _upsert(pool, expected, table=table)
            pool.execute_with_retries(f"ALTER TABLE `{table}` COMPACT;")
            blob_id = retry_assertions(
                lambda: reader.find_compacted_part(
                    previous_blobs, len(expected), v1=not v2, v2=v2, require_live=True,
                )
            )
            _assert_reads(pool, expected, (0, ROW_COUNT // 2, ROW_COUNT - 1), table=table)
            monitor = self.cluster.nodes[1].monitor
            return retry_assertions(lambda: _read_compacted_meta_bytes(monitor, tablet_id, len(expected), blob_id))

    def test_v2_only_sst_uses_less_db_meta_bytes(self):
        expected = {key: hashlib.shake_128(str(key).encode()).digest(1024) for key in range(ROW_COUNT)}
        v1_meta_bytes = self._measure_compacted_meta_bytes(f"{TABLE}_v1", expected, v2=False)

        flags = self.config.yaml_config["feature_flags"]
        flags["enable_local_dbbtree_index_v2"] = True
        flags["enable_local_dbbtree_index"] = False
        self.change_cluster_version()

        v2_meta_bytes = self._measure_compacted_meta_bytes(f"{TABLE}_v2", expected, v2=True)
        assert 0 < v2_meta_bytes < v1_meta_bytes, f"DbMetaBytes: V1={v1_meta_bytes}, V2={v2_meta_bytes}"
