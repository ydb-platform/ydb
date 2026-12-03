import json
import logging
import time
import urllib.request
from datetime import datetime, timezone

import pytest
import yatest.common
import ydb

from ydb.tests.library.common.wait_for import wait_for
from ydb.tests.library.harness.util import LogLevels
from ydb.tests.datashard.lib.multicluster_test_base import MulticlusterTestBase
from ydb.tests.sql.lib.test_query import Query

logger = logging.getLogger(__name__)

POLL_INTERVAL_SECONDS = 1
TIMEOUT = 120
NO_RETRY = ydb.RetrySettings(max_retries=0)


def parse_timestamp(value):
    if not value:
        return None
    value = value.rstrip("Z")
    if "." in value:
        head, frac = value.split(".")
        value = f"{head}.{frac[:6].ljust(6, '0')}"
    else:
        value += ".000000"
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%f").replace(tzinfo=timezone.utc)


class SchemaSyncTestBase(MulticlusterTestBase):
    @classmethod
    def get_extra_feature_flags(cls):
        return super().get_extra_feature_flags() + [
            "enable_async_replication_schema_changes",
            "enable_async_replication_schema_sync",
            "enable_topic_replication",
            # Mirroring between local clusters without TLS.
            "enable_insecure_mirror_factory",
        ]

    @classmethod
    def get_extra_grpc_services(cls):
        return ["replication"]

    @classmethod
    def get_replication_config(cls):
        return {"schema_sync_poll_interval_seconds": POLL_INTERVAL_SECONDS}

    @classmethod
    def get_additional_log_configs(cls):
        return {"REPLICATION_CONTROLLER": LogLevels.DEBUG}

    @classmethod
    def setup_class(cls):
        super().setup_class()
        cls.src = Query.create(cls.database, cls.get_endpoint(cls.clusters[0]))
        cls.dst = Query.create(cls.database, cls.get_endpoint(cls.clusters[1]))
        # The version needs DescribeSchema on the source database root; a replication without credentials runs as root@builtin.
        admin = Query.create(cls.database, cls.get_endpoint(cls.clusters[0]), "root", "1234")
        try:
            admin.query(f"GRANT DESCRIBE SCHEMA ON `{cls.database}` TO `root@builtin`")
        finally:
            admin.pool.stop()
            admin.driver.stop()

    @classmethod
    def teardown_class(cls):
        for q in (cls.src, cls.dst):
            q.pool.stop()
            q.driver.stop()
        super().teardown_class()

    def setup_method(self):
        super().setup_method()
        self.name = f"ss_{self.hash_short}"
        self.src_dir = f"{self.database}/src_{self.name}"
        self.dst_dir = f"{self.database}/dst_{self.name}"
        self.replication = f"{self.database}/r_{self.name}"
        self.src.driver.scheme_client.make_directory(self.src_dir)

    # Helpers

    def create_replication(self):
        self.dst.query(f"""
            CREATE ASYNC REPLICATION `{self.replication}`
            FOR `{self.src_dir}` AS `{self.dst_dir}`
            WITH (CONNECTION_STRING = 'grpc://{self.get_endpoint(self.clusters[0])}/?database={self.database}')
        """)
        desc = self.describe()
        assert "schema_sync" in desc, f"Schema sync is off: {desc}"

    def run_cli(self, cluster, *args):
        return yatest.common.execute([
            self.ydb_cli_path,
            "--endpoint", f"grpc://{self.get_endpoint(cluster)}",
            "--database", self.database,
            *args,
        ]).stdout

    def describe(self):
        return json.loads(self.run_cli(
            self.clusters[1], "scheme", "describe", self.replication, "--format", "proto-json-base64"))

    def schema_sync(self):
        return self.describe().get("schema_sync", {})

    def assert_healthy(self, desc=None):
        desc = desc or self.describe()
        assert "running" in desc, desc
        state = desc.get("schema_sync", {})
        assert not state.get("round_issues"), desc
        assert not state.get("objects"), desc
        return desc

    def wait_initial_round(self):
        assert wait_for(lambda: self.schema_sync().get("initial_round_done", False), timeout_seconds=TIMEOUT), \
            f"Initial round did not complete: {self.describe()}"

    def items_for(self, desc, src_path):
        return [i for i in desc.get("items", []) if i.get("source_path") == src_path]

    def create_table(self, rel, index=False):
        idx = ", INDEX by_value GLOBAL SYNC ON (value)" if index else ""
        self.src.query(f"""
            CREATE TABLE `{self.src_dir}/{rel}` (
                key Uint64, value Utf8, PRIMARY KEY (key){idx}
            )
        """)

    def upsert(self, rel, keys, tag):
        values = ", ".join(f"({k}, '{tag}{k}')" for k in keys)
        self.src.query(f"UPSERT INTO `{self.src_dir}/{rel}` (key, value) VALUES {values}")

    @staticmethod
    def expected(keys, tag):
        return [(k, f"{tag}{k}") for k in keys]

    def read_dst(self, rel, view=None):
        view_clause = f" VIEW {view}" if view else ""
        try:
            rows = self.dst.query(
                f"SELECT key, value FROM `{self.dst_dir}/{rel}`{view_clause} ORDER BY key",
                retry_settings=NO_RETRY)
        except ydb.Error as e:
            logger.info("read %s%s: %s", rel, view_clause, e)
            return None
        return [(r.key, r.value) for r in rows]

    def wait_dst_rows(self, rel, expected, view=None):
        last = None

        def check():
            nonlocal last
            last = self.read_dst(rel, view)
            return last == expected
        assert wait_for(check, timeout_seconds=TIMEOUT), \
            f"{self.dst_dir}/{rel} (view {view}): expected {len(expected)} rows, got {last if last is None else len(last)}"

    def dst_exists(self, rel):
        try:
            self.dst.driver.scheme_client.describe_path(f"{self.dst_dir}/{rel}")
            return True
        except ydb.SchemeError:
            return False

    def mon_url(self, cluster):
        node = cluster.nodes[1]
        return f"http://{node.host}:{node.mon_port}"

    def http_get(self, url):
        with urllib.request.urlopen(url, timeout=30) as response:
            return response.read().decode("utf-8", errors="replace")


class TestSchemaSync(SchemaSyncTestBase):
    def test_empty_scope(self):
        self.create_replication()
        self.wait_initial_round()
        desc = self.assert_healthy()
        assert int(desc["schema_sync"].get("object_count", 0)) == 0, desc
        assert not desc.get("items"), desc

    def test_new_table(self):
        self.create_replication()
        self.wait_initial_round()

        self.create_table("t")
        self.upsert("t", range(1, 11), "a")
        self.wait_dst_rows("t", self.expected(range(1, 11), "a"))

        self.upsert("t", range(5, 21), "b")
        self.wait_dst_rows("t", self.expected(range(1, 5), "a") + self.expected(range(5, 21), "b"))

        desc = self.assert_healthy()
        assert int(desc["schema_sync"]["object_count"]) == 1, desc
        assert len(self.items_for(desc, f"{self.src_dir}/t")) == 1, desc

    def test_nested_directory(self):
        self.create_replication()
        self.wait_initial_round()

        self.create_table("a/b/t")
        self.upsert("a/b/t", range(1, 6), "n")
        self.wait_dst_rows("a/b/t", self.expected(range(1, 6), "n"))
        self.assert_healthy()

    def test_table_with_sync_index(self):
        self.create_replication()
        self.wait_initial_round()

        self.create_table("t", index=True)
        self.upsert("t", range(1, 101), "i")
        expected = self.expected(range(1, 101), "i")
        self.wait_dst_rows("t", expected)
        self.wait_dst_rows("t", expected, view="by_value")

        self.upsert("t", [200], "j")
        rows = self.dst_rows_via_index_lookup("t", "j200")
        assert rows == [(200, "j200")], rows

        desc = self.assert_healthy()
        # The table and its index impl table.
        assert len(desc.get("items", [])) == 2, desc

    def dst_rows_via_index_lookup(self, rel, value):
        result = None

        def check():
            nonlocal result
            try:
                rows = self.dst.query(
                    f"SELECT key, value FROM `{self.dst_dir}/{rel}` VIEW by_value WHERE value = '{value}'",
                    retry_settings=NO_RETRY)
            except ydb.Error:
                return False
            result = [(r.key, r.value) for r in rows]
            return bool(result)
        assert wait_for(check, timeout_seconds=TIMEOUT), f"{value} not found through the index"
        return result

    def test_index_added_later(self):
        self.create_replication()
        self.wait_initial_round()

        keys = range(1, 2001)
        self.create_table("t")
        for start in range(1, 2001, 500):
            self.upsert("t", range(start, start + 500), "v")
        expected = self.expected(keys, "v")
        self.wait_dst_rows("t", expected)

        self.src.query(f"ALTER TABLE `{self.src_dir}/t` ADD INDEX by_value GLOBAL SYNC ON (value)")

        # Readable only when filled: every read through the index that succeeds sees every row.
        partial = []

        def filled():
            rows = self.read_dst("t", view="by_value")
            if rows is None:
                return False
            if rows != expected:
                partial.append(len(rows))
                return False
            return True
        assert wait_for(filled, timeout_seconds=TIMEOUT, step_seconds=0.2, multiply=1), f"Index never became readable: {self.describe()}"
        assert not partial, f"Index was readable before it was filled: {partial}"

        self.upsert("t", [5000], "w")
        assert self.dst_rows_via_index_lookup("t", "w5000") == [(5000, "w5000")]
        desc = self.assert_healthy()
        assert len(desc.get("items", [])) == 2, desc

    def test_drop(self):
        self.create_replication()
        self.wait_initial_round()

        self.create_table("t")
        self.upsert("t", range(1, 6), "d")
        self.wait_dst_rows("t", self.expected(range(1, 6), "d"))

        self.src.query(f"DROP TABLE `{self.src_dir}/t`")
        assert wait_for(lambda: not self.dst_exists("t"), timeout_seconds=TIMEOUT), \
            f"Destination table was not dropped: {self.describe()}"

        def gone():
            desc = self.describe()
            return int(desc["schema_sync"].get("object_count", 0)) == 0 and not desc.get("items")
        assert wait_for(gone, timeout_seconds=TIMEOUT), self.describe()
        self.assert_healthy()

    def test_drop_and_recreate(self):
        self.create_replication()
        self.wait_initial_round()

        self.create_table("t")
        self.upsert("t", range(1, 11), "old")
        self.wait_dst_rows("t", self.expected(range(1, 11), "old"))

        # Same DDL, faster than a poll interval: only the creation transaction differs.
        self.src.query(f"DROP TABLE `{self.src_dir}/t`")
        self.create_table("t")
        self.upsert("t", range(100, 106), "new")

        self.wait_dst_rows("t", self.expected(range(100, 106), "new"))
        self.upsert("t", [106], "new")
        self.wait_dst_rows("t", self.expected(range(100, 107), "new"))

        def settled():
            desc = self.describe()
            return "running" in desc and int(desc["schema_sync"].get("object_count", 0)) == 1 \
                and not desc["schema_sync"].get("objects") and len(desc.get("items", [])) == 1
        assert wait_for(settled, timeout_seconds=TIMEOUT), self.describe()
        self.assert_healthy()

    def controller_id(self):
        desc = json.loads(self.http_get(
            f"{self.mon_url(self.clusters[1])}/viewer/json/describe?database={self.database}&path={self.replication}"))
        return int(desc["PathDescription"]["ReplicationDescription"]["ControllerId"])

    def restart_tablet(self, tablet_id):
        self.http_get(f"{self.mon_url(self.clusters[1])}/tablets?RestartTabletID={tablet_id}")

    def test_restart_during_join(self):
        self.create_replication()
        self.wait_initial_round()
        controller = self.controller_id()

        tables = [f"t{i}" for i in range(5)]
        for t in tables:
            self.src.query(f"""
                CREATE TABLE `{self.src_dir}/{t}` (key Uint64, value Utf8, PRIMARY KEY (key))
                WITH (UNIFORM_PARTITIONS = 8)
            """)
            self.upsert(t, range(1, 21), t)

        # Restart the controller as each destination table appears, while its create may be in flight.
        restarts = 0
        restarted = set()
        deadline = time.time() + TIMEOUT
        while len(restarted) < len(tables) and time.time() < deadline:
            for t in tables:
                if t not in restarted and self.dst_exists(t):
                    self.restart_tablet(controller)
                    restarts += 1
                    restarted.add(t)
            time.sleep(0.05)
        logger.info("controller restarts: %d", restarts)
        assert restarts > 0

        for t in tables:
            self.wait_dst_rows(t, self.expected(range(1, 21), t))
        for t in tables:
            self.upsert(t, [100], t)
        for t in tables:
            self.wait_dst_rows(t, self.expected(list(range(1, 21)) + [100], t))

        desc = self.assert_healthy()
        assert int(desc["schema_sync"]["object_count"]) == len(tables), desc
        assert len(desc.get("items", [])) == len(tables), desc
        for t in tables:
            assert len(self.items_for(desc, f"{self.src_dir}/{t}")) == 1, desc

    def test_refused_renames(self):
        self.create_replication()
        self.wait_initial_round()

        self.create_table("t", index=True)
        self.upsert("t", range(1, 11), "r")
        expected = self.expected(range(1, 11), "r")
        self.wait_dst_rows("t", expected)
        self.wait_dst_rows("t", expected, view="by_value")

        with pytest.raises(ydb.Error) as table_rename:
            self.src.query(f"ALTER TABLE `{self.src_dir}/t` RENAME TO `{self.src_dir}/t2`", retry_settings=NO_RETRY)
        logger.info("table rename: %s", table_rename.value)
        assert "Cannot move table with cdc streams" in str(table_rename.value), table_rename.value
        with pytest.raises(ydb.Error) as index_rename:
            self.src.query(f"ALTER TABLE `{self.src_dir}/t` RENAME INDEX by_value TO by_value2", retry_settings=NO_RETRY)
        logger.info("index rename: %s", index_rename.value)
        assert "Cannot move index with cdc streams" in str(index_rename.value), index_rename.value

        names = [c.name for c in self.src.driver.scheme_client.list_directory(self.src_dir).children]
        assert names == ["t"], names

        self.upsert("t", [11], "r")
        expected = self.expected(range(1, 12), "r")
        self.wait_dst_rows("t", expected)
        self.wait_dst_rows("t", expected, view="by_value")
        self.assert_healthy()


class TestSchemaSyncIdleRound(SchemaSyncTestBase):
    IDLE_SECONDS = 10

    def grpc_counters(self):
        data = json.loads(self.http_get(
            f"{self.mon_url(self.clusters[0])}/counters/counters=grpc/subsystem=serverStats/json"))
        result = {}
        for sensor in data.get("sensors", []):
            labels = sensor.get("labels", {})
            if labels.get("sensor") == "total" and "request" in labels:
                result[labels["request"]] = sensor.get("value", 0)
        return result

    def test_idle_round_makes_one_call(self):
        self.create_replication()
        self.wait_initial_round()
        self.create_table("t")
        self.upsert("t", range(1, 6), "x")
        self.wait_dst_rows("t", self.expected(range(1, 6), "x"))

        # The controller's own changefeed and initial scan move the version for a while.
        last_walk = None
        stable_since = None

        def idle():
            nonlocal last_walk, stable_since
            walk = self.schema_sync().get("last_walk_time")
            now = time.time()
            if walk != last_walk:
                last_walk, stable_since = walk, now
                return False
            return now - stable_since >= 5 * POLL_INTERVAL_SECONDS
        assert wait_for(idle, timeout_seconds=TIMEOUT, step_seconds=0.5, multiply=1), self.describe()

        before_state = self.schema_sync()
        before = self.grpc_counters()
        rounds = set()
        deadline = time.time() + self.IDLE_SECONDS
        while time.time() < deadline:
            rounds.add(self.schema_sync().get("last_round_time"))
            time.sleep(0.3)
        after_state = self.schema_sync()
        after = self.grpc_counters()

        delta = {k: after.get(k, 0) - before.get(k, 0) for k in set(before) | set(after)}
        delta = {k: v for k, v in delta.items() if v}
        logger.info("idle window %ds: rounds seen %d, last_round %s -> %s, last_walk %s -> %s, grpc delta %s",
                    self.IDLE_SECONDS, len(rounds), before_state.get("last_round_time"), after_state.get("last_round_time"),
                    before_state.get("last_walk_time"), after_state.get("last_walk_time"), delta)

        assert after_state.get("last_walk_time") == before_state.get("last_walk_time"), (before_state, after_state)
        assert parse_timestamp(after_state["last_round_time"]) > parse_timestamp(before_state["last_round_time"])
        assert len(rounds) >= self.IDLE_SECONDS // (2 * POLL_INTERVAL_SECONDS), rounds
        assert before, "No grpc request counters on the source"
        assert delta.get("ListDirectory", 0) == 0, delta
        assert delta.get("DescribeTable", 0) == 0, delta
        assert delta.get("DescribePath", 0) >= len(rounds) - 1, (delta, len(rounds))
        assert delta.get("DescribePath", 0) <= 2 * (self.IDLE_SECONDS // POLL_INTERVAL_SECONDS + 2), delta
        self.assert_healthy()


class TestSchemaSyncTopics(SchemaSyncTestBase):
    CONSUMER = "reader"

    @staticmethod
    def messages(tag, count):
        return [f"{tag}-{i}".encode() for i in range(count)]

    def create_topic(self, rel, partitions=1):
        self.src.driver.topic_client.create_topic(
            f"{self.src_dir}/{rel}", min_active_partitions=partitions, consumers=[self.CONSUMER])

    def write(self, rel, payloads, partition_id=0):
        with self.src.driver.topic_client.writer(f"{self.src_dir}/{rel}", partition_id=partition_id) as writer:
            writer.write_with_ack(payloads, timeout=TIMEOUT)

    def dst_offsets(self, rel):
        try:
            desc = self.dst.driver.topic_client.describe_topic(f"{self.dst_dir}/{rel}", include_stats=True)
        except ydb.Error as e:
            logger.info("describe %s: %s", rel, e)
            return None
        partitions = sorted(desc.partitions, key=lambda p: p.partition_id)
        return [p.partition_stats.partition_end if p.partition_stats else None for p in partitions]

    def wait_dst_offsets(self, rel, expected):
        last = None

        def check():
            nonlocal last
            last = self.dst_offsets(rel)
            return last == expected
        assert wait_for(check, timeout_seconds=TIMEOUT), \
            f"{self.dst_dir}/{rel}: expected end offsets {expected}, got {last}: {self.describe()}"

    def read_dst_topic(self, rel, count):
        result = {}
        with self.dst.driver.topic_client.reader(f"{self.dst_dir}/{rel}", consumer=self.CONSUMER) as reader:
            for _ in range(count):
                message = reader.receive_message(timeout=TIMEOUT)
                result.setdefault(message.partition_id, []).append(message.data)
        return result

    def wait_mirrored(self, rel, partitions):
        self.wait_dst_offsets(rel, [len(partitions.get(i, [])) for i in range(len(partitions))])
        assert self.read_dst_topic(rel, sum(len(p) for p in partitions.values())) == partitions

    def wait_settled(self, objects):
        def settled():
            desc = self.describe()
            state = desc.get("schema_sync", {})
            return "running" in desc and int(state.get("object_count", 0)) == objects \
                and not state.get("objects") and len(desc.get("items", [])) == objects
        assert wait_for(settled, timeout_seconds=TIMEOUT), self.describe()
        return self.assert_healthy()

    def test_new_topic(self):
        self.create_replication()
        self.wait_initial_round()
        assert self.schema_sync().get("follow_topics"), self.describe()
        assert "Follow topics: yes" in self.run_cli(
            self.clusters[1], "scheme", "describe", self.replication).decode()

        self.create_topic("q")
        first = self.messages("a", 10)
        self.write("q", first)
        self.wait_mirrored("q", {0: first})

        second = self.messages("b", 5)
        self.write("q", second)
        self.wait_dst_offsets("q", [15])

        desc = self.wait_settled(1)
        assert len(self.items_for(desc, f"{self.src_dir}/q")) == 1, desc

    def test_nested_directory(self):
        self.create_replication()
        self.wait_initial_round()

        self.create_topic("a/b/q")
        payloads = self.messages("n", 5)
        self.write("a/b/q", payloads)
        self.wait_mirrored("a/b/q", {0: payloads})
        self.wait_settled(1)

    def test_drop(self):
        self.create_replication()
        self.wait_initial_round()

        self.create_topic("q")
        self.write("q", self.messages("d", 3))
        self.wait_dst_offsets("q", [3])

        self.src.driver.topic_client.drop_topic(f"{self.src_dir}/q")
        assert wait_for(lambda: not self.dst_exists("q"), timeout_seconds=TIMEOUT), \
            f"Destination topic was not dropped: {self.describe()}"
        self.wait_settled(0)

    def test_drop_and_recreate(self):
        self.create_replication()
        self.wait_initial_round()

        self.create_topic("q")
        self.write("q", self.messages("old", 5))
        self.wait_dst_offsets("q", [5])

        self.src.driver.topic_client.drop_topic(f"{self.src_dir}/q")
        self.create_topic("q")
        new = self.messages("new", 3)
        self.write("q", new)

        self.wait_mirrored("q", {0: new})
        more = self.messages("more", 2)
        self.write("q", more)
        self.wait_mirrored("q", {0: new + more})
        self.wait_settled(1)

    def test_partition_increase(self):
        self.create_replication()
        self.wait_initial_round()

        self.create_topic("q")
        p0 = self.messages("p0", 4)
        self.write("q", p0)
        self.wait_dst_offsets("q", [4])

        self.src.query(f"ALTER TOPIC `{self.src_dir}/q` SET (min_active_partitions = 3)")
        p1 = self.messages("p1", 2)
        p2 = self.messages("p2", 3)
        self.write("q", p1, partition_id=1)
        self.write("q", p2, partition_id=2)

        self.wait_mirrored("q", {0: p0, 1: p1, 2: p2})
        self.wait_settled(1)

    def test_mixed_directory(self):
        self.create_replication()
        self.wait_initial_round()

        self.create_table("t")
        self.create_topic("q")
        self.upsert("t", range(1, 6), "m")
        payloads = self.messages("m", 4)
        self.write("q", payloads)

        self.wait_dst_rows("t", self.expected(range(1, 6), "m"))
        self.wait_mirrored("q", {0: payloads})
        desc = self.wait_settled(2)
        assert len(self.items_for(desc, f"{self.src_dir}/t")) == 1, desc
        assert len(self.items_for(desc, f"{self.src_dir}/q")) == 1, desc
