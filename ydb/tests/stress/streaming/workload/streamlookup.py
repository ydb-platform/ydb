"""Local streamlookup probes, independent of the windowed streaming workload.

The small named matrix is deliberate: every query has a Python result oracle and
its own sensor group. MultiGet is outside the scope of this workload.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
import json
import logging
import random
import time
from typing import TYPE_CHECKING, Iterable, Mapping, TypedDict
from urllib.request import urlopen

if TYPE_CHECKING:
    from ydb.topic import TopicReader, TopicWriter

    from . import Workload

logger = logging.getLogger(__name__)
TABLE_ROWS = 128
TTL = 1
PROBE_TIMEOUT = 120
TableRow = tuple[int, int, str | None]
Rows = dict[int, TableRow]


class Event(TypedDict):
    key: int | None
    tenant: int


class InputEvent(Event):
    seq: int
    batch: int


class Match(TypedDict):
    right_id: int | None
    payload: str | None


class Result(Match):
    seq: int
    batch: int
    scenario: str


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


def table_rows() -> Rows:
    return {i: (i % 2, i // 2, None if i % 7 == 0 else f"payload-{i}") for i in range(TABLE_ROWS)}


def expected_rows(scenario: Scenario, event: Event, rows: Mapping[int, TableRow]) -> set[tuple[int | None, str | None]]:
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


def validate_result(
    scenario: Scenario, event: Event, result: Match, rows: Mapping[int, TableRow]
) -> tuple[int | None, str | None]:
    actual = (result["right_id"], result["payload"])
    expected = expected_rows(scenario, event, rows)
    if actual not in expected:
        raise AssertionError(f"SLJ {scenario.name}, input={event}: expected one of {expected}, got {actual}")
    return actual


class StreamLookupWorkload:
    def __init__(self, workload: Workload, monitoring_endpoints: Iterable[str] = (), seed: int = 0):
        self.workload = workload
        self.pool = workload.pool
        self.driver = workload.driver
        self.prefix = workload.prefix
        self.database = workload.database
        self.input_topic = f"{self.prefix}/slj_input"
        self.output_topic = f"{self.prefix}/slj_output"
        self.consumer = "slj_validator"
        self.monitoring_endpoints = monitoring_endpoints
        self.random = random.Random(seed)
        self.rows = table_rows()
        self.sequence = 0
        self.batch = 0
        self.batch_history: dict[int, tuple[Mapping[int, Event], tuple[Rows, ...], str | None]] = {}
        self.reader: TopicReader | None = None
        self.writers: list[TopicWriter] = []
        logger.info("SLJ seed=%s, scenarios=%s", seed, [s.name for s in SCENARIOS])

    def query_path(self, scenario: Scenario) -> str:
        return f"{self.database}/{self.prefix}/slj_{scenario.name}"

    def table_path(self, scenario: Scenario) -> str:
        return f"{self.prefix}/slj_{'error' if scenario.error_table else scenario.store}_table"

    def create_table(self, scenario: Scenario) -> None:
        store = " WITH (STORE=COLUMN)" if scenario.store == "column" else ""
        self.pool.execute_with_retries(f"""
            CREATE TABLE `{self.table_path(scenario)}` (
                tenant Uint32 NOT NULL, id Uint32 NOT NULL,
                grp Uint32, payload Utf8, PRIMARY KEY (tenant, id)
            ){store};
        """)
        self.upsert_rows(scenario, self.rows)

    def table_scenarios(self) -> tuple[Scenario, ...]:
        return tuple({self.table_path(s): s for s in SCENARIOS}.values())

    def upsert_rows(self, scenario: Scenario, rows: Mapping[int, TableRow]) -> None:
        values = []
        for key, (tenant, group, payload) in rows.items():
            value = "NULL" if payload is None else json.dumps(payload)
            values.append(f"({tenant}, {key}, {group}, {value})")
        if values:
            self.pool.execute_with_retries(f"""
                UPSERT INTO `{self.table_path(scenario)}` (tenant, id, grp, payload)
                VALUES {', '.join(values)};
            """)

    def setup(self) -> None:
        self.pool.execute_with_retries(f"""
            CREATE TOPIC `{self.input_topic}` WITH (
                min_active_partitions = {self.workload.partitions_count});
            CREATE TOPIC `{self.output_topic}` (CONSUMER {self.consumer});
        """)
        for scenario in self.table_scenarios():
            self.create_table(scenario)
        for scenario in SCENARIOS:
            condition = "i.key = r.grp" if scenario.multi_match else "i.tenant = r.tenant AND i.key = r.id"
            self.pool.execute_with_retries(f"""
                CREATE STREAMING QUERY `{self.prefix}/slj_{scenario.name}` AS DO BEGIN
                    $input = SELECT * FROM `{self.input_topic}` WITH (
                        FORMAT='json_each_row',
                        SCHEMA (seq Uint64 NOT NULL, batch Uint64 NOT NULL,
                                key Uint32, tenant Uint32 NOT NULL));
                    $joined = SELECT i.seq AS seq, i.batch AS batch,
                        "{scenario.name}" AS scenario, r.id AS right_id, r.payload AS payload
                        FROM $input AS i
                        LEFT JOIN /*+ streamlookup(TTL {TTL} {scenario.options}) */
                        {"ANY" if scenario.any_match else ""} `{self.table_path(scenario)}` AS r
                        ON {condition};
                    INSERT INTO `{self.output_topic}`
                    SELECT Unwrap(Yson::SerializeJson(Yson::From(TableRow()))) FROM $joined;
                END DO;
            """)
        self.reader = self.driver.topic_client.reader(self.output_topic, self.consumer)
        self.writers = [
            self.driver.topic_client.writer(self.input_topic, partition_id=i)
            for i in range(self.workload.partitions_count)
        ]
        self.probe()

    def send_batch(self) -> dict[int, InputEvent]:
        # Hot/repeated keys, a cold sweep exceeding the tiny caches, misses,
        # null keys, wrong composite-key components, and null payloads.
        keys = [0, 1, 1, 1, 7, None, TABLE_ROWS, TABLE_ROWS + 1]
        keys += list(range(16))
        keys += self.random.sample(range(TABLE_ROWS), 16)
        events: dict[int, InputEvent] = {}
        for key in keys:
            self.sequence += 1
            event: InputEvent = dict(seq=self.sequence, batch=self.batch, key=key, tenant=(key or 0) % 2)
            events[self.sequence] = event
        self.sequence += 1
        events[self.sequence] = dict(seq=self.sequence, batch=self.batch, key=1, tenant=0)
        messages: list[list[str]] = [[] for _ in self.writers]
        for event in events.values():
            messages[event["seq"] % len(messages)].append(json.dumps(event))
        for writer, batch in zip(self.writers, messages):
            if batch:
                writer.write(batch, timeout=PROBE_TIMEOUT)
                writer.flush(timeout=PROBE_TIMEOUT)
        return events

    def read_result(self) -> Result:
        message = self.reader.receive_message(timeout=1)
        result = json.loads(message.data)
        self.reader.commit(message)
        return result

    def receive_batch(self, events: Mapping[int, Event], restoring: Scenario | None = None) -> None:
        # CREATE and population are separate requests. Only this pending batch
        # may observe the restored table while it is still empty.
        assert restoring is None or not restoring.multi_match
        self.remember_batch(events, (self.rows,), restoring)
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
                self.validate_late_result(result)
                continue
            assert result["batch"] == self.batch, result
            seq = result["seq"]
            name = result["scenario"]
            assert seq in events and name in scenarios, result
            scenario = scenarios[name]
            if restoring is not None and name == restoring.name:
                actual = (result["right_id"], result["payload"])
                allowed = expected_rows(scenario, events[seq], self.rows) | {(None, None)}
                assert actual in allowed, (name, events[seq], allowed, actual)
            else:
                actual = validate_result(scenario, events[seq], result, self.rows)
            pair = (name, seq)
            if scenario.any_match or (restoring is not None and name == restoring.name):
                remaining.pop(pair, None)
            elif pair in remaining:
                remaining[pair].discard(actual)
                if not remaining[pair]:
                    del remaining[pair]
        assert not remaining, f"SLJ stalled/missing results in batch {self.batch}: {list(remaining.items())[:20]}"
        self.batch += 1

    def probe(self) -> None:
        self.receive_batch(self.send_batch())

    def remember_batch(
        self, events: Mapping[int, Event], versions: tuple[Rows, ...], restoring: Scenario | None = None
    ) -> None:
        # Keep compact inputs and shared table snapshots, rather than a result
        # set per scenario. Recovery may replay any previously completed batch.
        self.batch_history[self.batch] = (events, versions, restoring.name if restoring is not None else None)

    def validate_late_result(self, result: Result) -> None:
        assert result["batch"] in self.batch_history, result
        events, versions, restoring = self.batch_history[result["batch"]]
        seq, name = result["seq"], result["scenario"]
        scenarios = {s.name: s for s in SCENARIOS}
        assert seq in events and name in scenarios, result
        # A replay can perform a fresh lookup against the current RHS. Delayed
        # output can still contain values from the batch's original versions.
        allowed = set().union(*(expected_rows(scenarios[name], events[seq], rows) for rows in (*versions, self.rows)))
        if name == restoring:
            allowed.add((None, None))
        actual = (result["right_id"], result["payload"])
        assert actual in allowed, (name, events[seq], allowed, actual)

    def mutate(self) -> None:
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
        self.wait_for_refresh()
        self.probe()

    def wait_for_refresh(self) -> None:
        # Each round accepts either old or new values while requiring an entire
        # fresh batch to match the new model before declaring convergence.
        old_rows = table_rows()
        scenarios = {s.name: s for s in SCENARIOS}
        stable_since = None
        deadline = time.monotonic() + PROBE_TIMEOUT
        while time.monotonic() < deadline:
            events = self.send_batch()
            self.remember_batch(events, (old_rows, self.rows))
            needed = {(s.name, seq): expected_rows(s, e, self.rows) for s in SCENARIOS for seq, e in events.items()}
            current = {key: set() for key in needed}
            done = set()
            while len(done) < len(needed) and time.monotonic() < deadline:
                try:
                    result = self.read_result()
                except TimeoutError:
                    continue
                if result["batch"] < self.batch:
                    self.validate_late_result(result)
                    continue
                assert result["batch"] == self.batch, result
                name, seq = result["scenario"], result["seq"]
                assert seq in events and name in scenarios, result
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

    def check_lookup_error(self) -> None:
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
        self.receive_batch(events, restoring=scenario)
        self.probe()
        logger.info("SLJ lookup error and recovery verified")

    def check_sensors(self) -> None:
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

    def close(self) -> None:
        for writer in self.writers:
            writer.close(flush=False, timeout=10)
        if self.reader is not None:
            self.reader.close(flush=False, timeout=10)
