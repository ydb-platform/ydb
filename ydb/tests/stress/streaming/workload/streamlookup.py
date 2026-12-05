"""Local streamlookup probes, independent of the windowed streaming workload.

The small named matrix is deliberate: every query has a Python result oracle and
its own sensor group. MultiGet is outside the scope of this workload.
"""

from collections import Counter
from dataclasses import dataclass
import json
import logging
import random
import time
from urllib.request import urlopen

logger = logging.getLogger(__name__)
TABLE_ROWS = 128
TTL = 1
PROBE_TIMEOUT = 120
MAX_TRACKED_WINDOWS = 64


@dataclass(frozen=True)
class Scenario:
    name: str
    store: str = "row"
    options: str = "FullscanLimit 0 MaxCachedRows 8"
    any_match: bool = False
    multi_match: bool = False
    error_table: bool = False


# Vary selected dimensions rather than taking their Cartesian product. Both
# stores get composite-PK lookups and non-PK multi-match/ANY lookups.
SCENARIOS = (
    Scenario("row_default", options=""),
    Scenario("column_default", "column", options=""),
    Scenario("cache0", options="FullscanLimit 0 MaxCachedRows 0"),
    Scenario("cache1", "column", options="FullscanLimit 0 MaxCachedRows 1"),
    Scenario("fullscan_below", options="FullscanLimit 127 MaxCachedRows 8"),
    Scenario("fullscan_at", "column", options="FullscanLimit 128 MaxCachedRows 8"),
    Scenario("fullscan_above", options="FullscanLimit 129 MaxCachedRows 8"),
    Scenario("ordered", options="FullscanLimit 0 MaxCachedRows 8 MaxDelayedRows 0"),
    Scenario("map", "column", options="FullscanLimit 0 MaxCachedRows 8 ShuffleMode Map"),
    Scenario("hash", options="FullscanLimit 0 MaxCachedRows 8 ShuffleMode Hash"),
    Scenario("row_many", multi_match=True),
    Scenario("column_many", "column", multi_match=True),
    Scenario("row_any", any_match=True, multi_match=True),
    Scenario("column_any", "column", any_match=True, multi_match=True),
    Scenario("lookup_error", options="FullscanLimit 0 MaxCachedRows 0", error_table=True),
)


def table_rows():
    return {i: (i % 2, i // 2, None if i % 7 == 0 else f"payload-{i}") for i in range(TABLE_ROWS)}


def expected_rows(scenario, event, rows):
    """Return (right id, payload) pairs, including LEFT JOIN's unmatched row."""
    key = event["key"]
    if key is None:
        return {(None, None)}
    if scenario.multi_match:
        matches = {(i, payload) for i, (_, group, payload) in rows.items() if group == key}
    else:
        row = rows.get(key)
        matches = {(key, row[2])} if row is not None and row[0] == event["tenant"] else set()
    return matches or {(None, None)}


def validate_result(scenario, event, result, rows):
    actual = (result["right_id"], result["payload"])
    expected = expected_rows(scenario, event, rows)
    if actual not in expected:
        raise AssertionError(f"SLJ {scenario.name}, input={event}: expected one of {expected}, got {actual}")
    return actual


class StreamLookupWorkload:
    def __init__(self, workload, monitoring_endpoints=(), seed=0):
        self.workload = workload
        self.pool = workload.pool
        self.driver = workload.driver
        self.prefix = workload.prefix
        self.database = workload.database
        self.input_topic = f"{self.prefix}/slj_input"
        self.output_topic = f"{self.prefix}/slj_output"
        self.consumer = "slj_validator"
        self.window_table = f"{self.prefix}/slj_windows"
        self.monitoring_endpoints = monitoring_endpoints
        self.random = random.Random(seed)
        self.rows = table_rows()
        self.expected_windows = Counter()
        self.unchecked_windows = set()
        self.changing = False
        self.sequence = 0
        self.batch = 0
        self.reader = None
        self.writers = []
        logger.info("SLJ seed=%s, scenarios=%s", seed, [s.name for s in SCENARIOS])

    def query_path(self, scenario):
        return f"{self.database}/{self.prefix}/slj_{scenario.name}"

    def table_path(self, scenario):
        return f"{self.prefix}/slj_{'error' if scenario.error_table else scenario.store}_table"

    def create_table(self, scenario):
        store = " WITH (STORE=COLUMN)" if scenario.store == "column" else ""
        self.pool.execute_with_retries(f"""
            CREATE TABLE `{self.table_path(scenario)}` (
                tenant Uint32 NOT NULL, id Uint32 NOT NULL,
                grp Uint32, payload Utf8, PRIMARY KEY (tenant, id)
            ){store};
        """)
        self.upsert_rows(scenario, self.rows)

    def table_scenarios(self):
        return tuple({self.table_path(s): s for s in SCENARIOS}.values())

    def upsert_rows(self, scenario, rows):
        values = []
        for key, (tenant, group, payload) in rows.items():
            value = "NULL" if payload is None else json.dumps(payload)
            values.append(f"({tenant}, {key}, {group}, {value})")
        if values:
            self.pool.execute_with_retries(f"""
                UPSERT INTO `{self.table_path(scenario)}` (tenant, id, grp, payload)
                VALUES {', '.join(values)};
            """)

    def setup(self):
        self.pool.execute_with_retries(f"""
            CREATE TOPIC `{self.input_topic}` WITH (
                min_active_partitions = {self.workload.partitions_count});
            CREATE TOPIC `{self.output_topic}` (CONSUMER {self.consumer});
            CREATE TABLE `{self.window_table}` (
                scenario Utf8 NOT NULL, window_start Uint64 NOT NULL,
                row_count Uint64, PRIMARY KEY (scenario, window_start));
        """)
        for scenario in self.table_scenarios():
            self.create_table(scenario)
        for scenario in SCENARIOS:
            condition = "i.key = r.grp" if scenario.multi_match else "i.tenant = r.tenant AND i.key = r.id"
            # Allow partition skew during lookup/checkpoint recovery before
            # closing windows; check_windows keeps probing until they close.
            self.pool.execute_with_retries(f"""
                CREATE STREAMING QUERY `{self.prefix}/slj_{scenario.name}` AS DO BEGIN
                    $input = SELECT * FROM `{self.input_topic}` WITH (
                        FORMAT='json_each_row',
                        SCHEMA (seq Uint64 NOT NULL, batch Uint64 NOT NULL,
                                key Uint32, tenant Uint32 NOT NULL, time Uint64 NOT NULL),
                        WATERMARK = CAST(time AS Timestamp) - Interval('PT30S'),
                        WATERMARK_IDLE_TIMEOUT = "PT1M",
                        WATERMARK_GRANULARITY = "PT1S");
                    $joined = SELECT i.seq AS seq, i.batch AS batch, i.time AS time,
                        "{scenario.name}" AS scenario, r.id AS right_id, r.payload AS payload
                        FROM $input AS i
                        LEFT JOIN /*+ streamlookup(TTL {TTL} {scenario.options}) */
                        {"ANY" if scenario.any_match else ""} `{self.table_path(scenario)}` AS r
                        ON {condition};
                    INSERT INTO `{self.output_topic}`
                    SELECT Unwrap(Yson::SerializeJson(Yson::From(TableRow()))) FROM $joined;
                    $windows = SELECT CAST(HOP_START() AS Uint64) AS window_start, COUNT(*) AS row_count
                        FROM $joined GROUP BY HoppingWindow(CAST(time AS Timestamp), 'PT1S', 'PT1S');
                    UPSERT INTO `{self.window_table}`
                    SELECT Utf8("{scenario.name}") AS scenario, Unwrap(window_start) AS window_start, row_count
                        FROM $windows;
                END DO;
            """)
        self.reader = self.driver.topic_client.reader(self.output_topic, self.consumer)
        self.writers = [
            self.driver.topic_client.writer(self.input_topic, partition_id=i)
            for i in range(self.workload.partitions_count)
        ]
        self.probe()

    def send_batch(self):
        # Hot/repeated keys, a cold sweep exceeding the tiny caches, misses,
        # null keys, wrong composite-key components, and null payloads.
        keys = [0, 1, 1, 1, 7, None, TABLE_ROWS, TABLE_ROWS + 1]
        keys += list(range(16))
        keys += self.random.sample(range(TABLE_ROWS), 16)
        events = {}
        timestamp = time.time_ns() // 1000
        for key in keys:
            self.sequence += 1
            event = dict(seq=self.sequence, batch=self.batch, key=key, tenant=(key or 0) % 2, time=timestamp)
            events[self.sequence] = event
        self.sequence += 1
        events[self.sequence] = dict(seq=self.sequence, batch=self.batch, key=1, tenant=0, time=timestamp)
        messages = [[] for _ in self.writers]
        for event in events.values():
            messages[event["seq"] % len(messages)].append(json.dumps(event))
        for writer, batch in zip(self.writers, messages):
            if batch:
                writer.write(batch, timeout=PROBE_TIMEOUT)
                writer.flush(timeout=PROBE_TIMEOUT)
        window = timestamp // 1000000 * 1000000
        if self.changing:
            self.unchecked_windows.add(window)
        for scenario in SCENARIOS:
            self.expected_windows[scenario.name, window] += sum(
                1 if scenario.any_match else len(expected_rows(scenario, event, self.rows)) for event in events.values()
            )
        # Keep memory bounded during multi-hour stress runs.
        windows = sorted({key[1] for key in self.expected_windows})
        if len(windows) > MAX_TRACKED_WINDOWS:
            oldest = windows[-MAX_TRACKED_WINDOWS]
            self.expected_windows = Counter(
                {key: count for key, count in self.expected_windows.items() if key[1] >= oldest}
            )
            self.unchecked_windows = {window for window in self.unchecked_windows if window >= oldest}
        return events

    def read_result(self):
        message = self.reader.receive_message(timeout=1)
        result = json.loads(message.data)
        self.reader.commit(message)
        return result

    def receive_batch(self, events):
        scenarios = {s.name: s for s in SCENARIOS}
        remaining = {
            (s.name, seq): expected_rows(s, event, self.rows) for s in SCENARIOS for seq, event in events.items()
        }
        deadline = time.monotonic() + PROBE_TIMEOUT
        while remaining and time.monotonic() < deadline:
            try:
                result = self.read_result()
            except TimeoutError:
                continue
            # Topic output can replay after recovery. Validate contents, but do
            # not interpret identical replay as an extra SQL match.
            if result["batch"] < self.batch:
                continue
            assert result["batch"] == self.batch, result
            seq = result["seq"]
            name = result["scenario"]
            assert seq in events and name in scenarios, result
            scenario = scenarios[name]
            actual = validate_result(scenario, events[seq], result, self.rows)
            pair = (name, seq)
            if scenario.any_match:
                remaining.pop(pair, None)
            elif pair in remaining:
                remaining[pair].discard(actual)
                if not remaining[pair]:
                    del remaining[pair]
        assert not remaining, f"SLJ stalled/missing results in batch {self.batch}: {list(remaining.items())[:20]}"
        self.batch += 1

    def probe(self):
        self.receive_batch(self.send_batch())

    def mutate(self):
        # Mutate payloads only after draining the previous probes. Readers may
        # legitimately keep old positive/negative cache entries until expiry.
        # Poll through that interval, then validate a fresh batch strictly.
        updated = dict(self.rows)
        updated[1] = (1, 0, "updated-1")
        del updated[2]
        updated[TABLE_ROWS] = (0, TABLE_ROWS // 2, "inserted-128")
        for scenario in self.table_scenarios():
            self.upsert_rows(scenario, {1: updated[1], TABLE_ROWS: updated[TABLE_ROWS]})
            self.pool.execute_with_retries(f"DELETE FROM `{self.table_path(scenario)}` WHERE tenant=0 AND id=2;")
        self.rows = updated
        self.changing = True
        try:
            self.wait_for_refresh()
        finally:
            self.changing = False
        self.probe()

    def wait_for_refresh(self):
        # Each round accepts either old or new values while requiring an entire
        # fresh batch to match the new model before declaring convergence.
        old_rows = table_rows()
        scenarios = {s.name: s for s in SCENARIOS}
        stable_since = None
        deadline = time.monotonic() + PROBE_TIMEOUT
        while time.monotonic() < deadline:
            events = self.send_batch()
            needed = {(s.name, seq): expected_rows(s, e, self.rows) for s in SCENARIOS for seq, e in events.items()}
            current = {key: set() for key in needed}
            done = set()
            round_deadline = min(deadline, time.monotonic() + 10)
            while len(done) < len(needed) and time.monotonic() < round_deadline:
                try:
                    result = self.read_result()
                except TimeoutError:
                    continue
                if result["batch"] != self.batch:
                    continue
                name, seq = result["scenario"], result["seq"]
                scenario = scenarios[name]
                pair = (name, seq)
                actual = (result["right_id"], result["payload"])
                allowed = expected_rows(scenario, events[seq], old_rows) | needed[pair]
                assert actual in allowed, (name, events[seq], allowed, actual)
                current[pair].add(actual)
                # Completion counts either version, so old cache hits do not
                # consume the entire convergence deadline in one round.
                if (
                    scenario.any_match
                    or current[pair] >= expected_rows(scenario, events[seq], old_rows)
                    or current[pair] >= needed[pair]
                ):
                    done.add(pair)
            converged = len(done) == len(needed) and all(
                bool(current[pair] & expected) if scenarios[pair[0]].any_match else current[pair] == expected
                for pair, expected in needed.items()
            )
            self.batch += 1
            if converged:
                if stable_since is None:
                    stable_since = time.monotonic()
                elif time.monotonic() - stable_since >= 2 * TTL:
                    logger.info("SLJ positive and negative cache refresh verified")
                    return
            else:
                stable_since = None
            time.sleep(TTL)
        raise AssertionError("SLJ table updates did not converge before deadline")

    def check_lookup_error(self):
        scenario = next(s for s in SCENARIOS if s.error_table)
        path = self.query_path(scenario)

        def state():
            rows = self.pool.execute_with_retries(
                f"SELECT RetryCount, Issues FROM `.sys/streaming_queries` WHERE Path='{path}'"
            )[0].rows
            assert len(rows) == 1, rows
            return rows[0]

        before = state()
        self.pool.execute_with_retries(f"DROP TABLE `{self.table_path(scenario)}`;")
        try:
            events = self.send_batch()
            deadline = time.monotonic() + PROBE_TIMEOUT
            while time.monotonic() < deadline:
                after = state()
                table_error = any(
                    text in after.Issues.lower() for text in ("table", "path does not exist", "scheme", "schema")
                )
                if after.RetryCount > before.RetryCount and table_error:
                    logger.info("SLJ expected lookup failure: %s", after.Issues)
                    break
                time.sleep(1)
            else:
                raise AssertionError(f"SLJ missing table did not cause a query retry: {after}")
        finally:
            self.create_table(scenario)
        self.receive_batch(events)
        self.probe()
        logger.info("SLJ lookup error and recovery verified")

    def check_windows(self):
        # Freeze the closed windows to check. Further probes advance watermarks
        # on every input partition while checkpoints make the UPSERTs visible.
        now = time.time_ns() // 1000
        expected = {
            key: count
            for key, count in self.expected_windows.items()
            if key[1] < now // 1000000 * 1000000 and key[1] not in self.unchecked_windows
        }
        assert {key[0] for key in expected} == {s.name for s in SCENARIOS}, expected
        deadline = time.monotonic() + PROBE_TIMEOUT
        while time.monotonic() < deadline:
            self.probe()
            rows = self.pool.execute_with_retries(
                f"SELECT scenario, window_start, row_count FROM `{self.window_table}` "
                f"WHERE window_start >= {min(key[1] for key in expected)}"
            )[0].rows
            actual = {(row.scenario, row.window_start): row.row_count for row in rows}
            mismatches = {key: (count, actual.get(key)) for key, count in expected.items() if actual.get(key) != count}
            if not mismatches:
                logger.info("SLJ window counts and checkpointed writes verified (%s windows)", len(expected))
                return
            time.sleep(1)
        raise AssertionError(f"SLJ window counts (expected, actual): {mismatches}")

    def check_sensors(self):
        totals = {s.name: {"Lookup": Counter(), "LookupSrc": Counter()} for s in SCENARIOS}
        paths = {self.query_path(s): s.name for s in SCENARIOS}
        for endpoint in self.monitoring_endpoints:
            with urlopen(endpoint.rstrip("/") + "/counters/counters=kqp/json", timeout=10) as response:
                data = json.load(response)
            for metric in data.get("metrics", data.get("sensors", [])):
                labels = metric["labels"]
                name = paths.get(labels.get("tx_id"))
                component = labels.get("component")
                if labels.get("subsystem") == "DqLookup" and name and component in totals[name]:
                    totals[name][component][labels["sensor"]] += metric.get("value", 0)
        for scenario in SCENARIOS:
            counters = totals[scenario.name]
            logger.info("SLJ sensors %s: %s", scenario.name, counters)
            if not self.monitoring_endpoints:
                continue
            assert counters["Lookup"]["Hits"] + counters["Lookup"]["Miss"] > 0, (scenario.name, counters)
            assert counters["LookupSrc"]["Reqs"] > 0, (scenario.name, counters)
            if "FullscanLimit 0" in scenario.options:
                assert counters["LookupSrc"]["Fullscans"] == 0, (scenario.name, counters)
            else:
                # Includes incomplete fullscans at/below the table cardinality.
                assert counters["LookupSrc"]["Fullscans"] > 0, (scenario.name, counters)

    def close(self):
        for writer in self.writers:
            writer.close(flush=False, timeout=10)
        if self.reader is not None:
            self.reader.close(flush=False, timeout=10)
