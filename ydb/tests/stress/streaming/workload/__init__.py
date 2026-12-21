# -*- coding: utf-8 -*-
from concurrent.futures import Future, ThreadPoolExecutor
from threading import Event

import ydb
from ydb.tests.stress.common.instrumented_pools import InstrumentedQuerySessionPool, maybe_extended_retry_settings
import time
import random
import logging
from typing import Iterable, Optional

from .streamlookup import StreamLookupWorkload

logger = logging.getLogger(__name__)


# The runner starts its timer before the process starts. Leave time for startup
# and driver shutdown as well as a separate window for schema cleanup.
SHUTDOWN_RESERVE = 10
CLEANUP_RESERVE = 45


class Workload:
    def __init__(
        self,
        endpoint: str,
        database: str,
        duration: int,
        partitions_count: int,
        prefix: str,
        monitoring_endpoints: Iterable[str] = (),
        seed: int = 0,
        streamlookup: bool = False,
        row_only_joins: bool = False,
        cleanup_prefix: bool = False,
        runner_grace_seconds: Optional[int] = None,
    ):
        self.created = {"STREAMING QUERY": [], "TABLE": [], "EXTERNAL DATA SOURCE": [], "TOPIC": []}
        self.cleanup_prefix = cleanup_prefix
        self.runner_managed = runner_grace_seconds is not None
        self.cleanup_deadline = float("inf")
        if self.runner_managed:
            self.cleanup_deadline = time.monotonic() + duration + runner_grace_seconds - SHUTDOWN_RESERVE
        self.work_deadline = self.cleanup_deadline - CLEANUP_RESERVE
        self.database = database
        self.endpoint = endpoint
        self.driver = ydb.Driver(ydb.DriverConfig(endpoint, database))
        self.pool = InstrumentedQuerySessionPool(self.driver)
        self.duration = duration
        self.prefix = prefix
        self.lookup_store = 'ROW' if row_only_joins else 'COLUMN'
        self.lookup_table = f'{prefix}/second_row_table' if row_only_joins else f'{prefix}/join_column_table'
        self.input_topic = f'{prefix}/input_topic'
        self.output_topic = f'{prefix}/output_topic'
        self.query_name = f'{prefix}/query_name'
        self.consumer_name = 'consumer_name'
        self.partitions_count = partitions_count
        self.receive_message_timeout_sec = 1
        self.slj = StreamLookupWorkload(self, monitoring_endpoints, seed) if streamlookup else None
        logger.info("Workload::init")

    def work_timeout(self, limit=float("inf")):
        remaining = self.work_deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Streaming workload deadline reached, reserving time for cleanup")
        return min(limit, remaining)

    def execute(self, sql):
        if not self.runner_managed:
            return self.pool.execute_with_retries(sql)

        # Preserve the stress retry policy while there is room for another
        # backoff, session checkout and RPC. The SDK calls this hook before sleep.
        retries = maybe_extended_retry_settings() or ydb.RetrySettings()
        timeout = self.work_timeout(60) / 2
        retries.max_session_acquire_timeout = min(5, timeout)
        attempt = 0

        def check_retry(error):
            nonlocal attempt
            backoff = max(
                policy.slot_duration * (1 << min(attempt, policy.ceiling))
                for policy in (retries.fast_backoff, retries.slow_backoff)
            )
            attempt += 1
            if time.monotonic() + backoff + retries.max_session_acquire_timeout + timeout >= self.work_deadline:
                raise error

        retries.on_ydb_error_callback = check_retry
        return self.pool.execute_with_retries(
            sql, retry_settings=retries, settings=ydb.BaseRequestSettings().with_timeout(timeout)
        )

    def create_object(self, kind, path, definition):
        # Only drop confirmed topics. In shared directories this applies to every object.
        paths = self.created[kind]
        register_before_create = self.cleanup_prefix and kind != "TOPIC"
        if register_before_create and path not in paths:
            paths.append(path)
        self.execute(f"CREATE {kind} `{path}` {definition}")
        if not register_before_create and path not in paths:
            paths.append(path)

    def create_topics(self):
        logger.info("Workload::create_topics")
        self.create_object(
            "TOPIC",
            self.input_topic,
            f"WITH (min_active_partitions = {self.partitions_count}, retention_period = Interval('PT1H'));",
        )
        self.create_object(
            "TOPIC", self.output_topic, f"(CONSUMER {self.consumer_name}) WITH (retention_period = Interval('PT12H'));"
        )

    def create_external_data_source(self):
        logger.info("Workload::create_external_data_source")
        self.create_object(
            "EXTERNAL DATA SOURCE",
            f"{self.prefix}/source_name",
            f"""WITH (
                    SOURCE_TYPE="Ydb",
                    LOCATION="{self.endpoint}",
                    DATABASE_NAME="{self.database}",
                    AUTH_METHOD="NONE");
            """,
        )

    def create_table(self):
        logger.info("Workload::create_table")
        self.create_object(
            "TABLE",
            f"{self.prefix}/table_name",
            """(
                    key Utf8,
                    value Utf8,
                    PRIMARY KEY (key)
                );
            """,
        )
        self.execute(f"""
                UPSERT INTO `{self.prefix}/table_name` (key, value) VALUES ('key1', 'value1');
            """)

    def create_join_tables(self):
        logger.info("Workload::create_join_tables")
        self.create_object(
            "TABLE",
            f"{self.prefix}/join_row_table",
            """(
                    level Utf8,
                    descr Utf8,
                    PRIMARY KEY (level)
                );
            """,
        )
        self.create_object(
            "TABLE",
            self.lookup_table,
            f"""(
                    level Utf8 NOT NULL,
                    descr Utf8,
                    PRIMARY KEY (level)
                ) WITH (
                    STORE = {self.lookup_store}
                );
            """,
        )
        self.execute(f"""
                UPSERT INTO `{self.prefix}/join_row_table` (level, descr) VALUES ('error', 'row-descr');
            """)
        self.execute(f"""
                UPSERT INTO `{self.lookup_table}` (level, descr) VALUES ('error', 'col-descr');
            """)

    def create_output_tables(self):
        logger.info("Workload::create_output_tables")
        for suffix in ('ext', 'loc'):
            self.create_object(
                "TABLE",
                f"{self.prefix}/output_table_{suffix}",
                """(
                        ts Utf8 NOT NULL,
                        error_count Uint64,
                        PRIMARY KEY (ts)
                    );
                """,
            )

    def create_streaming_query(self, external):
        logger.info("Workload::create_streaming_query")
        source = f"`{self.prefix}/source_name`." if external else ""
        suffix = 'ext' if external else 'loc'
        output_table = f"{self.prefix}/output_table_{suffix}"
        query_name = f"{self.prefix}/query_name_{suffix}"
        self.create_object(
            "STREAMING QUERY",
            query_name,
            f"""AS DO BEGIN
                $precompute_data = SELECT value FROM `{self.prefix}/table_name` LIMIT 1;

                $input = (
                    SELECT * FROM
                        {source}`{self.input_topic}` WITH (
                            FORMAT = 'json_each_row',
                            SCHEMA (time Uint64 NOT NULL, level String NOT NULL),
                            WATERMARK = CAST(time AS Timestamp) - Interval('PT0S'),
                            WATERMARK_GRANULARITY = "PT1S"
                        )
                );
                $filtered = (SELECT * FROM $input WHERE level = 'error');

                $joined = (
                    SELECT f.time AS time, f.level AS level, jr.descr AS row_descr, jc.descr AS col_descr
                    FROM $filtered AS f
                    LEFT JOIN `{self.prefix}/join_row_table` AS jr ON f.level = jr.level
                    LEFT JOIN `{self.lookup_table}` AS jc ON f.level = jc.level
                );

                $number_errors = (
                    SELECT COUNT(*) AS error_count, CAST(HOP_START() AS String) AS ts, SOME(row_descr) AS row_descr, SOME(col_descr) AS col_descr
                    FROM $joined
                    GROUP BY
                        HoppingWindow(CAST(time AS Timestamp), 'PT1S', 'PT1S')
                );

                $json = (SELECT ToBytes(Unwrap(Yson::SerializeJson(Yson::From(TableRow())))) || Unwrap($precompute_data)
                    FROM $number_errors
                );

                INSERT INTO {source}`{self.output_topic}`
                SELECT * FROM $json;

                UPSERT INTO `{output_table}`
                SELECT Unwrap(CAST(ts || "{suffix}" AS Utf8)) AS ts, error_count FROM $number_errors;
                END DO;
            """,
        )

    def check_status(self):
        result_sets = self.execute(
            f"SELECT Status FROM `.sys/streaming_queries` WHERE Path LIKE '{self.database}/{self.prefix}/query_name%'"
        )
        assert len(result_sets) == 1
        assert len(result_sets[0].rows) == 2

        for row in result_sets[0].rows:
            status = row.Status
            if status != 'RUNNING':
                raise Exception(f"Unexpected query status: expected 'RUNNING', got '{status}'")

    def write_to_input_topic(self) -> None:
        deadline = time.monotonic() + self.duration
        if deadline > self.work_deadline:
            raise TimeoutError("Streaming setup left insufficient time for traffic and cleanup")
        if self.slj is None:
            self.produce_input(deadline)
            return
        stop = Event()
        with ThreadPoolExecutor(max_workers=1) as executor:
            lookup = executor.submit(self.slj.run, stop, deadline)
            try:
                self.produce_input(deadline, lookup)
            except BaseException:
                stop.set()
                try:
                    lookup.result()
                except Exception:
                    logger.exception("SLJ worker also failed")
                raise
            finally:
                stop.set()
            lookup.result()

    def produce_input(self, deadline: float, lookup: Future[None] | None = None) -> None:
        logger.info("Workload::write_to_input_topic")

        writers = []
        for i in range(self.partitions_count):
            writers.append(self.driver.topic_client.writer(self.input_topic, partition_id=i))

        try:
            while time.monotonic() < deadline:
                self.work_timeout()
                if lookup is not None and lookup.done():
                    lookup.result()
                for writer in writers:
                    messages = []
                    for i in range(100):
                        level = "error" if random.choice([True, False]) else "warn"
                        messages.append(f'{{"time": {int(time.time() * 1000000)}, "level": "{level}"}}')
                    try:
                        writer.write(messages, timeout=0.5)
                        writer.flush(timeout=self.work_timeout() if self.runner_managed else None)
                    except Exception:
                        pass

                direct_level = "error" if random.choice([True, False]) else "warn"
                direct_message = f'{{"time": {int(time.time() * 1000000)}, "level": "{direct_level}"}}'
                try:
                    self.execute(f"INSERT INTO `{self.input_topic}` SELECT @@{direct_message}@@;")
                except Exception as e:
                    logger.error(f"Failed to write into local topic: {e}")

                external_level = "error" if random.choice([True, False]) else "warn"
                external_message = f'{{"time": {int(time.time() * 1000000)}, "level": "{external_level}"}}'
                try:
                    self.execute(
                        f"INSERT INTO `{self.prefix}/source_name`.`{self.input_topic}` SELECT @@{external_message}@@;"
                    )
                except Exception as e:
                    logger.error(f"Failed to write into external topic: {e}")

        finally:
            for writer in writers:
                writer.close(flush=False, timeout=2 if self.runner_managed else None)

        logger.info("Workload::write_to_input_topic end")

    def read_from_output_topic(self):
        logger.info("Workload::read_from_output_topic")
        count = 0
        with self.driver.topic_client.reader(self.output_topic, self.consumer_name) as reader:
            while True:
                timeout = self.work_timeout(self.receive_message_timeout_sec)
                try:
                    reader.receive_message(timeout=timeout)
                    count += 1
                except TimeoutError:
                    break
        expected = 2 * self.duration  # Group by HOP 1s X two queries
        if count < expected * 0.7:
            raise Exception(f"Insufficient data in output topic: expected ~{expected} messages, got {count}")

    def check_output_tables(self):
        logger.info("Workload::check_output_tables")
        for suffix in ('ext', 'loc'):
            result_sets = self.execute(f"SELECT COUNT(*) AS cnt FROM `{self.prefix}/output_table_{suffix}`")
            count = result_sets[0].rows[0].cnt
            expected = self.duration - 30  # Group by HOP 1s - checkpoint duration
            if count < expected * 0.7:
                raise Exception(f"Insufficient data in output table: expected ~{expected} messages, got {count}")

    def loop(self):
        self.create_topics()
        self.create_external_data_source()
        self.create_table()
        self.create_join_tables()
        self.create_output_tables()
        self.create_streaming_query(external=True)
        self.create_streaming_query(external=False)
        self.check_status()
        if self.slj is not None:
            self.slj.setup()
        self.write_to_input_topic()
        self.work_timeout()
        if self.slj is not None:
            self.slj.check_lookup_error()
            self.slj.finish()
            self.work_timeout()
            self.slj.check_sensors()
        self.read_from_output_topic()
        self.check_output_tables()
        self.work_timeout()

    def cleanup_timeout(self, limit):
        remaining = self.cleanup_deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Streaming cleanup deadline exceeded")
        return min(limit, remaining)

    def execute_drop(self, statement):
        # A slow drop must leave time for the rest, even with extended stress retries enabled.
        timeout = self.cleanup_timeout(6) / 2
        self.pool.execute_with_retries(
            statement,
            retry_settings=ydb.RetrySettings(max_retries=1, max_session_acquire_timeout=min(1, timeout)),
            settings=ydb.BaseRequestSettings().with_timeout(timeout),
        )

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        try:
            first_error = None
            # Stop all queries (including SLJ) before spending time on handles or data.
            for kind, paths in self.created.items():
                for path in reversed(paths):
                    statement = f"DROP {kind} IF EXISTS `{path}`;"
                    try:
                        self.execute_drop(statement)
                    except Exception as error:
                        logger.exception("Cleanup failed for %s", statement)
                        first_error = first_error or error
                if kind == "STREAMING QUERY" and self.slj is not None:
                    try:
                        self.slj.close()
                    except Exception as error:
                        first_error = first_error or error
            if self.cleanup_prefix:
                try:
                    self.driver.scheme_client.remove_directory(
                        f"{self.database.rstrip('/')}/{self.prefix}",
                        settings=ydb.BaseRequestSettings().with_timeout(self.cleanup_timeout(5)),
                    )
                except Exception as error:
                    logger.exception("Failed to remove attempt directory %s", self.prefix)
                    first_error = first_error or error
            if exc_type is None and first_error is not None:
                raise first_error
        finally:
            try:
                self.pool.stop()
            finally:
                self.driver.stop()
