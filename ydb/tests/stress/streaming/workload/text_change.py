import json
import logging
import time
from collections import Counter, defaultdict
from contextlib import ExitStack
from datetime import datetime, timezone

from .read_from import ReadFromTraffic

logger = logging.getLogger(__name__)

WATERMARK_DELAY = 5
PHASE_SECONDS = 12
DATA_SECONDS = 3 * PHASE_SECONDS
OUTPUT_FROM = 2 * PHASE_SECONDS - WATERMARK_DELAY - 2


class TextChangeTraffic(ReadFromTraffic):
    """Keep writing while the test holds event time fixed across a checkpoint and a DDL change."""

    def __init__(self, workload, window_writer):
        super().__init__(
            workload.driver.topic_client,
            workload.input_topic,
            [workload.output_topic],
            consumer=workload.consumer_name,
            partitions_count=workload.partitions_count,
        )
        self.window_writer = window_writer
        self.base = int(time.time()) + 60
        self.second = 0
        self.counts = Counter()
        self.revisions = defaultdict(set)
        self.checkpointed = {0: 0}

    def _write_batch(self, writer, sequence, partition):
        super()._write_batch(writer, sequence, partition)
        with self.lock:
            second = self.second
        # A single ordered stream keeps partition skew from turning replayed rows into late events.
        messages = [
            json.dumps({"id": sequence + i, "ts": (self.base + second) * 1_000_000, "marker": second >= DATA_SECONDS})
            for i in range(self.BATCH_SIZE)
        ]
        self.window_writer.write_with_ack(messages, timeout=30)
        if second < DATA_SECONDS:
            with self.lock:
                self.counts[second] += len(messages)

    def _decode(self, data):
        prefix, _, payload = data.partition(b":")
        revision = int(prefix)
        message = super()._decode(payload)
        assert (
            message["id"] >= self.checkpointed[revision]
        ), f"Revision {revision} replayed ID {message['id']} below checkpointed prefix {self.checkpointed[revision]}"
        self.revisions[revision].add(message["partition"])
        return message

    def advance(self, until, duration):
        for second in range(self.second, until):
            started = time.monotonic()
            self.wait_for_backlog()
            self.stop_producer.wait(timeout=max(0, duration / PHASE_SECONDS - (time.monotonic() - started)))
            with self.lock:
                self.second = second + 1
                if self.second == DATA_SECONDS:
                    # Flush both levels of open windows using watermark-only messages.
                    self.second += WATERMARK_DELAY + 4
        self.wait_for_backlog()

    def verify_delivery(self, revision, workload, queries):
        end = self.acknowledged()
        self.wait_for_delivery(first=0, end=end)
        # A barrier already in flight may precede the last output. Wait for two completions.
        workload.wait_for_checkpoints(queries)
        with self.lock:
            assert self.revisions[revision] == set(range(self.partitions_count)), self.revisions
            self.checkpointed[revision + 1] = end


def window_count(counts, end, width, nested):
    # The outer window receives inner results timestamped with their exclusive end.
    ends = range(end - 2, end) if nested else [end]
    return sum(counts[second] for inner_end in ends for second in range(inner_end - width, inner_end))


class WindowResults:
    def __init__(self, reader, traffic):
        self.reader = reader
        self.traffic = traffic
        self.seen = defaultdict(set)
        self.offset = 0

    def read(self):
        try:
            batch = self.reader.receive_batch(timeout=0.5)
        except TimeoutError:
            return
        if batch is None:
            return
        for message in batch.messages:
            row = json.loads(message.data)
            revision = row["revision"]
            assert revision in (0, 1, 2), row
            end = row["window_end"] - self.traffic.base
            if revision == 2:
                assert end >= OUTPUT_FROM, f"Window {end} precedes OUTPUT_FROM {OUTPUT_FROM}"
            expected = window_count(self.traffic.counts, end, width=3 if revision == 0 else 2, nested=revision == 2)
            assert row["n"] == expected, f"Revision {revision}, end {end}: expected {expected}, got {row}"
            self.seen[revision].add(end)
            self.offset = max(self.offset, message.offset + 1)
        self.reader.commit(batch)

    def expect(self, revision, first, last):
        required = set(range(first, last + 1))
        deadline = time.monotonic() + 90
        while missing := required - self.seen[revision]:
            self.traffic._check_workers()
            assert time.monotonic() < deadline, f"Revision {revision}: missing {sorted(missing)}, got {self.seen}"
            self.read()
        logger.info("Verified revision %d through window %d", revision, last)

    def drain(self, end):
        deadline = time.monotonic() + 90
        while self.offset < end:
            assert time.monotonic() < deadline, f"Window output stalled at offset {self.offset} of {end}"
            self.read()


def window_body(source, output_topic, revision):
    width = 3 if revision == 0 else 2
    outer = "$outer = $inner;"
    if revision == 2:
        outer = """
            $outer = SELECT HOP_END() AS ts, SUM(n) AS n FROM $inner
                GROUP BY HoppingWindow(ts, 'PT1S', 'PT2S');
        """
    return f"""
        $input = SELECT CAST(ts AS Timestamp) AS event_time, marker FROM {source} WITH (
            FORMAT = json_each_row, SCHEMA (ts Uint64 NOT NULL, marker Bool NOT NULL),
            WATERMARK = CAST(ts AS Timestamp) - Interval('PT{WATERMARK_DELAY}S'),
            WATERMARK_IDLE_TIMEOUT = "PT1H"
        );
        $inner = SELECT HOP_END() AS ts, COUNT(*) AS n FROM $input WHERE NOT marker
            GROUP BY HoppingWindow(event_time, 'PT1S', 'PT{width}S');
        {outer}
        $rows = SELECT {revision}u AS revision, DateTime::ToSeconds(ts) AS window_end, n FROM $outer;
        INSERT INTO `{output_topic}`
        SELECT ToBytes(Unwrap(Yson::SerializeJson(Yson::From(TableRow())))) FROM $rows;
    """


def run_text_change(workload, duration):
    execute = workload.pool.execute_with_retries
    client = workload.driver.topic_client
    partitions = workload.partitions_count
    source = f"{workload.prefix}/source"
    events = f"{workload.prefix}/events"
    windows = f"{workload.prefix}/windows"
    results = f"{workload.prefix}/results"
    queries = [workload.query_name, windows]
    with ExitStack() as cleanup:
        execute(f"""
            CREATE EXTERNAL DATA SOURCE `{source}` WITH (
                SOURCE_TYPE = "Ydb", LOCATION = "{workload.endpoint}",
                DATABASE_NAME = "{workload.database}", AUTH_METHOD = "NONE"
            );
        """)
        cleanup.callback(execute, f"DROP EXTERNAL DATA SOURCE `{source}`;")
        execute(f"CREATE TOPIC `{events}` WITH (MIN_ACTIVE_PARTITIONS = 1, MAX_ACTIVE_PARTITIONS = 1);")
        cleanup.callback(execute, f"DROP TOPIC `{events}`;")
        execute(f"""
            CREATE TOPIC `{workload.input_topic}` WITH (
                MIN_ACTIVE_PARTITIONS = {partitions}, MAX_ACTIVE_PARTITIONS = {partitions}
            );
        """)
        cleanup.callback(execute, f"DROP TOPIC `{workload.input_topic}`;")
        for topic in (workload.output_topic, results):
            execute(f"CREATE TOPIC `{topic}` (CONSUMER {workload.consumer_name});")
            cleanup.callback(execute, f"DROP TOPIC `{topic}`;")

        def change(revision, operation, output_from=None):
            bodies = [
                f'INSERT INTO `{workload.output_topic}` SELECT "{revision}:" || Data FROM `{workload.input_topic}`;',
                window_body(f"`{source}`.`{events}`", results, revision),
            ]
            for name, body in zip(queries, bodies):
                options = 'CHECKPOINT_INTERVAL = "PT2S"'
                if name == windows and output_from:
                    options += f', OUTPUT_FROM = Timestamp("{output_from}")'
                keyword = "SET" if operation == "ALTER" else "WITH"
                execute(f"""
                    {operation} STREAMING QUERY `{name}` {keyword} ({options})
                    AS DO BEGIN {body} END DO;
                """)
                if revision == 0:
                    cleanup.callback(execute, f"DROP STREAMING QUERY IF EXISTS `{name}`;")

        change(revision=0, operation="CREATE")
        workload.wait_for_checkpoints(queries, count=1)
        writer = client.writer(events, partition_id=0)
        cleanup.callback(writer.close, flush=False, timeout=30)
        reader = client.reader(results, consumer=workload.consumer_name)
        cleanup.callback(reader.close, flush=False, timeout=30)
        with TextChangeTraffic(workload, writer) as traffic:
            windows_out = WindowResults(reader, traffic)
            traffic.advance(until=PHASE_SECONDS, duration=duration / 3)
            first_end = traffic.second - WATERMARK_DELAY
            windows_out.expect(revision=0, first=1, last=first_end)
            traffic.verify_delivery(revision=0, workload=workload, queries=queries)

            # This window consists entirely of input consumed by the previous query.
            change(revision=1, operation="ALTER")
            windows_out.expect(revision=1, first=first_end, last=first_end)
            traffic.advance(until=2 * PHASE_SECONDS, duration=duration / 3)
            last_end = traffic.second - WATERMARK_DELAY
            windows_out.expect(revision=1, first=first_end, last=last_end)
            traffic.verify_delivery(revision=1, workload=workload, queries=queries)

            cutoff = datetime.fromtimestamp(traffic.base + OUTPUT_FROM - 0.5, tz=timezone.utc)
            timestamp = cutoff.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
            change(revision=2, operation="CREATE OR REPLACE", output_from=timestamp)
            windows_out.expect(revision=2, first=OUTPUT_FROM, last=last_end)
            traffic.advance(until=DATA_SECONDS, duration=duration / 3)
            windows_out.expect(revision=2, first=OUTPUT_FROM, last=DATA_SECONDS + 3)
            traffic.verify_delivery(revision=2, workload=workload, queries=queries)

        execute(f"ALTER STREAMING QUERY `{windows}` SET (RUN = FALSE);")
        output = client.describe_topic(results, include_stats=True)
        windows_out.drain(output.partitions[0].partition_stats.partition_end)
        logger.info(
            "Verified %d input IDs across text changes, duplicates: %s", traffic.acknowledged(), traffic.duplicates
        )
