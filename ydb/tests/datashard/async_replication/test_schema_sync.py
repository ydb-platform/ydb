import json
import logging
import time
import urllib.request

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

    def wait_unchanged(self, field, seconds):
        last = None
        since = None

        def check():
            nonlocal last, since
            value = self.schema_sync().get(field)
            now = time.time()
            if since is None or value != last:
                last, since = value, now
                return False
            return now - since >= seconds
        assert wait_for(check, timeout_seconds=TIMEOUT, step_seconds=0.5, multiply=1), self.describe()

    def set_state(self, state, expected):
        self.dst.query(f"ALTER ASYNC REPLICATION `{self.replication}` SET (STATE = '{state}')")
        assert wait_for(lambda: expected in self.describe(), timeout_seconds=TIMEOUT), self.describe()

    def pause(self):
        self.set_state("PAUSED", "paused")
        # A round polled before the pause may still apply.
        self.wait_unchanged("last_round_time", 3 * POLL_INTERVAL_SECONDS)

    def resume(self):
        self.set_state("STANDBY", "running")

    def wait_replaced(self, rel):
        lines = []

        def check():
            nonlocal lines
            with open(self.clusters[1].nodes[1].ydbd_log_file_path, errors="replace") as f:
                lines = [line for line in f if "Schema object drop path" in line and f"srcPath={self.src_dir}/{rel}" in line]
            return lines
        assert wait_for(check, timeout_seconds=TIMEOUT), f"No drop decision for {rel}"
        assert all("was re-created" in line for line in lines), lines

    def item_ids(self, desc=None):
        return {i["id"] for i in (desc or self.describe()).get("items", [])}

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

        old_ids = self.item_ids()
        # No round may see the path absent: the next one must find the replacement by identity.
        self.pause()
        self.src.query(f"DROP TABLE `{self.src_dir}/t`")
        self.create_table("t")
        self.upsert("t", range(100, 106), "new")
        self.resume()

        self.wait_dst_rows("t", self.expected(range(100, 106), "new"))
        self.upsert("t", [106], "new")
        self.wait_dst_rows("t", self.expected(range(100, 107), "new"))

        def settled():
            desc = self.describe()
            return "running" in desc and int(desc["schema_sync"].get("object_count", 0)) == 1 \
                and not desc["schema_sync"].get("objects") and len(desc.get("items", [])) == 1
        assert wait_for(settled, timeout_seconds=TIMEOUT), self.describe()
        desc = self.assert_healthy()
        assert not self.item_ids(desc) & old_ids, (old_ids, desc)
        self.wait_replaced("t")

    def controller_id(self):
        desc = json.loads(self.http_get(
            f"{self.mon_url(self.clusters[1])}/viewer/json/describe?database={self.database}&path={self.replication}"))
        return int(desc["PathDescription"]["ReplicationDescription"]["ControllerId"])

    def restart_tablet(self, tablet_id):
        self.http_get(f"{self.mon_url(self.clusters[1])}/tablets?RestartTabletID={tablet_id}")

    def tablet_generation(self, tablet_id):
        info = json.loads(self.http_get(
            f"{self.mon_url(self.clusters[1])}/viewer/json/tabletinfo?enums=true&filter=(TabletId={tablet_id})"))
        active = [int(t["Generation"]) for t in info.get("TabletStateInfo", []) if t.get("State") == "Active"]
        return max(active) if active else None

    def fill(self, rel, rows, tag, batch=50000):
        for lo in range(1, rows + 1, batch):
            hi = min(lo + batch, rows + 1)
            self.src.query(f"""
                $rows = ListMap(ListFromRange({lo}ul, {hi}ul), ($k) -> (AsStruct(
                    $k AS key, '{tag}'u || Unwrap(CAST($k AS Utf8)) AS value)));
                UPSERT INTO `{self.src_dir}/{rel}` SELECT * FROM AS_TABLE($rows);
            """)

    def dst_summary(self, rel, tag):
        try:
            rows = self.dst.query(f"""
                SELECT COUNT(*) AS c, COUNT_IF(value = '{tag}'u || Unwrap(CAST(key AS Utf8))) AS ok
                FROM `{self.dst_dir}/{rel}`
            """, retry_settings=NO_RETRY)
        except ydb.Error as e:
            logger.info("summary %s: %s", rel, e)
            return None
        return (rows[0].c, rows[0].ok)

    def test_restart_during_join(self):
        # t0 is the designated held join: big enough that its initial scan cannot finish before the PAUSE lands.
        sizes = {"t0": 400000, "t1": 100000, "t2": 100000}
        self.create_replication()
        self.wait_initial_round()
        controller = self.controller_id()

        # Fill the tables while no round runs: every row predates the join, so only the initial scan can copy it.
        self.pause()
        tables = list(sizes)
        for t in tables:
            self.src.query(f"""
                CREATE TABLE `{self.src_dir}/{t}` (key Uint64, value Utf8, PRIMARY KEY (key))
                WITH (UNIFORM_PARTITIONS = 8)
            """)
            self.fill(t, sizes[t], t)
        assert not self.describe().get("items"), self.describe()
        assert not any(self.dst_exists(t) for t in tables)
        self.resume()

        # Hold the joins: once a round has created the targets, PAUSE stops them before t0's initial scan finishes.
        assert wait_for(lambda: len(self.describe().get("items", [])) == len(tables), timeout_seconds=TIMEOUT), \
            self.describe()
        self.set_state("PAUSED", "paused")
        held = {t: self.dst_summary(t, t) for t in tables}
        incomplete = sorted(t for t, h in held.items() if h is None or h[0] < sizes[t])
        logger.info("held joins: %s, incomplete: %s", held, incomplete)
        assert "t0" in incomplete, held

        generation = self.tablet_generation(controller)
        assert generation is not None
        self.restart_tablet(controller)
        assert wait_for(lambda: (self.tablet_generation(controller) or 0) > generation, timeout_seconds=TIMEOUT), \
            f"Controller {controller} was not restarted from generation {generation}"
        assert wait_for(lambda: "paused" in self.describe(), timeout_seconds=TIMEOUT), self.describe()
        assert {t: self.dst_summary(t, t) for t in tables} == held

        self.resume()
        for t in tables:
            assert wait_for(lambda: self.dst_summary(t, t) == (sizes[t], sizes[t]), timeout_seconds=TIMEOUT), \
                (t, self.dst_summary(t, t))
        for t in tables:
            self.upsert(t, [sizes[t] + 1], t)
        for t in tables:
            assert wait_for(lambda: self.dst_summary(t, t) == (sizes[t] + 1, sizes[t] + 1), timeout_seconds=TIMEOUT), \
                (t, self.dst_summary(t, t))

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

    def last_round_time(self):
        desc = json.loads(self.http_get(
            f"{self.mon_url(self.clusters[1])}/viewer/describe_replication?database={self.database}&path={self.replication}"))
        state = desc.get("schema_sync") or desc.get("schemaSync")
        assert state, desc
        return state.get("last_round_time") or state.get("lastRoundTime")

    def test_idle_round_makes_one_call(self):
        self.create_replication()
        self.wait_initial_round()
        self.create_table("t")
        self.upsert("t", range(1, 6), "x")
        self.wait_dst_rows("t", self.expected(range(1, 6), "x"))

        # The controller's own changefeed and initial scan move the version for a while.
        self.wait_unchanged("last_walk_time", 5 * POLL_INTERVAL_SECONDS)

        # Sample faster than rounds can follow each other, so every completed round is seen.
        rounds = []
        max_span = 0
        prev_start = None

        def sample():
            nonlocal max_span, prev_start
            start = time.time()
            value = self.last_round_time()
            if prev_start is not None:
                max_span = max(max_span, time.time() - prev_start)
            prev_start = start
            if rounds and value != rounds[-1]:
                rounds.append(value)
            return value

        # Counters read while no round completes; a retry means one did.
        def counters():
            for _ in range(5):
                first = sample()
                result = self.grpc_counters()
                if sample() == first:
                    return first, result
            raise AssertionError("A round completed during every counter read")

        before_state = self.schema_sync()
        base, before = counters()
        rounds.append(base)
        deadline = time.time() + self.IDLE_SECONDS
        while time.time() < deadline:
            sample()
            time.sleep(0.05)
        _, after = counters()
        after_state = self.schema_sync()
        completed = len(rounds) - 1

        delta = {k: after.get(k, 0) - before.get(k, 0) for k in set(before) | set(after)}
        delta = {k: v for k, v in delta.items() if v}
        logger.info("idle window %ds: rounds completed %d, max sample span %.3fs, rounds %s, last_walk %s -> %s, grpc delta %s",
                    self.IDLE_SECONDS, completed, max_span, rounds,
                    before_state.get("last_walk_time"), after_state.get("last_walk_time"), delta)

        assert max_span < POLL_INTERVAL_SECONDS, f"Sampling too slow to see every round: {max_span:.3f}s"
        assert after_state.get("last_walk_time") == before_state.get("last_walk_time"), (before_state, after_state)
        assert completed >= self.IDLE_SECONDS // (2 * POLL_INTERVAL_SECONDS), rounds
        assert before, "No grpc request counters on the source"
        assert delta.get("ListDirectory", 0) == 0, delta
        assert delta.get("DescribeTable", 0) == 0, delta
        # One call per completed round; a call in flight at either counter read is seen on one side only.
        assert completed - 1 <= delta.get("DescribePath", 0) <= completed + 1, (delta, completed)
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

        old_ids = self.item_ids()
        # No round may see the path absent: the next one must find the replacement by identity.
        self.pause()
        self.src.driver.topic_client.drop_topic(f"{self.src_dir}/q")
        self.create_topic("q")
        new = self.messages("new", 3)
        self.write("q", new)
        self.resume()

        self.wait_mirrored("q", {0: new})
        more = self.messages("more", 2)
        self.write("q", more)
        self.wait_mirrored("q", {0: new + more})
        desc = self.wait_settled(1)
        assert not self.item_ids(desc) & old_ids, (old_ids, desc)
        self.wait_replaced("q")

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
