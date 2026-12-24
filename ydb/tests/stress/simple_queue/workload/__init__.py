# -*- coding: utf-8 -*-
from concurrent.futures import ThreadPoolExecutor, as_completed
import copy
import os
import random
import time
import string
import threading
import socket
import collections
import itertools
import ydb
from ydb.tests.stress.common.instrumented_pools import InstrumentedQuerySessionPool
from library.python.monlib.metric_registry import MetricRegistry

BLOB_MIN_SIZE = 128 * 1024


def random_string(size):
    return ''.join(random.choices(string.ascii_lowercase, k=size))


def generate_blobs(count=32, blob_min_size=BLOB_MIN_SIZE):
    return [random_string(idx * blob_min_size) for idx in range(1, count + 1)]


class EventKind(object):
    CREATE_TABLE = 'create_table'
    ADD_COLUMN = 'add_column'
    DROP_TABLE = 'drop_table'

    ADD_COLUMN_DEFAULT = 'add_column_default'
    DROP_COLUMN = 'drop_column'

    SET_DEFAULT = 'set_default'
    DROP_DEFAULT = 'drop_default'

    READ_TABLE = 'read_table'

    WRITE = 'write'
    REMOVE_OUTDATED = 'remove_outdated'
    FIND_OUTDATED = 'find_outdated'

    BATCH_UPDATE = 'batch_update'
    BATCH_DELETE = 'batch_delete'

    COMPACT = 'compact_table'

    @classmethod
    def periodic_tasks_column(cls):
        return (
            cls.READ_TABLE,
        )

    @classmethod
    def periodic_tasks_row(cls):
        return (
            cls.READ_TABLE,

            cls.BATCH_DELETE,
            cls.BATCH_UPDATE,
        )

    @classmethod
    def basic_schema_row(cls):
        return (
            cls.ADD_COLUMN_DEFAULT,
            cls.DROP_COLUMN,
            cls.SET_DEFAULT,
            cls.DROP_DEFAULT,
        )

    @classmethod
    def basic_schema_column(cls):
        return ()

    @classmethod
    def rare(cls):
        return (
            cls.ADD_COLUMN,
            cls.DROP_TABLE,
            cls.COMPACT,
        )

    @classmethod
    def list(cls):
        return (
            cls.DROP_TABLE,
            cls.ADD_COLUMN,

            cls.ADD_COLUMN_DEFAULT,
            cls.DROP_COLUMN,

            cls.SET_DEFAULT,
            cls.DROP_DEFAULT,

            cls.READ_TABLE,

            cls.FIND_OUTDATED,
            cls.REMOVE_OUTDATED,
            cls.WRITE,

            cls.BATCH_DELETE,
            cls.BATCH_UPDATE,

            cls.COMPACT,

            cls.CREATE_TABLE
        )


def get_table_description(table_name, mode, in_memory):
    if mode == "row":
        store_entry = "STORE = ROW,"
        ttl_entry = """TTL = Interval("PT240S") ON `timestamp` AS SECONDS,"""
        # Keep LZ4 compression for row tables only.
        value_entry = "value Utf8 FAMILY lz4_family NOT NULL,"
        if in_memory:
            families_entry = """
            FAMILY default (
                CACHE_MODE = "in_memory"
            ),
            FAMILY lz4_family (
                CACHE_MODE = "in_memory",
                COMPRESSION = "lz4"
            ),"""
        else:
            families_entry = """
            FAMILY lz4_family (
                COMPRESSION = "lz4"
            ),"""
    elif mode == "column":
        store_entry = "STORE = COLUMN,"
        ttl_entry = ""
        # Column tables do not support a FAMILY clause, so neither LZ4
        # compression nor in_memory CACHE_MODE can be expressed here.
        value_entry = "value Utf8 NOT NULL,"
        families_entry = ""
    else:
        raise RuntimeError("Unkown mode: {}".format(mode))

    return f"""
        CREATE TABLE `{table_name}` (
            key Uint64 NOT NULL,
            `timestamp` Uint64 NOT NULL,
            {value_entry}
            PRIMARY KEY (key),
            {families_entry}
            INDEX by_timestamp GLOBAL ON (`timestamp`)
        )
        WITH (
            {store_entry}
            {ttl_entry}
            AUTO_PARTITIONING_BY_SIZE = ENABLED,
            AUTO_PARTITIONING_BY_LOAD = ENABLED,
            AUTO_PARTITIONING_PARTITION_SIZE_MB = 128,
            READ_REPLICAS_SETTINGS = "PER_AZ:1",
            KEY_BLOOM_FILTER = ENABLED
        );
    """.format(table_name=table_name)


def timestamp():
    return int(time.time())


def extract_keys(response):
    try:
        result_sets = response.result()
        return result_sets[0].rows
    except Exception:
        return []


def status_code_to_label(status=None):
    if status is None:
        return 'Success'
    return status.name.lower().capitalize()


class WorkloadStats(object):
    def __init__(self, *evs):
        self.lock = threading.Lock()
        self.registry = MetricRegistry()
        self.by_events_stats = {}
        for ev in evs:
            self.init_kind(ev)

    def int_gauge(self, sensor, **labels):
        all_labels = copy.deepcopy(labels)
        all_labels.update({'sensor': sensor})
        return self.registry.int_gauge(all_labels)

    def rate(self, sensor, **labels):
        all_labels = copy.deepcopy(labels)
        all_labels.update({'sensor': sensor})
        return self.registry.rate(all_labels)

    def init_kind(self, ev_kind):
        self.by_events_stats[ev_kind] = {}
        for status in list(ydb.StatusCode):
            if status == ydb.StatusCode.STATUS_CODE_UNSPECIFIED:
                continue

            label = status_code_to_label(status)
            self.by_events_stats[ev_kind][label] = self.rate(
                label, event=ev_kind)

    def save_event(self, ev_kind, details=None):
        label = status_code_to_label(details)
        if ev_kind not in self.by_events_stats:
            return

        self.by_events_stats[ev_kind][label].inc()

    def print_stats(self):
        report = ["=" * 120]
        for event_kind, stats in self.by_events_stats.items():
            something_appended = False
            total_response_count = sum([responses_count.get() for responses_count in stats.values()])
            if total_response_count == 0:
                continue

            for response_kind, responses_count in stats.items():
                value = responses_count.get()
                is_success = response_kind == status_code_to_label()
                if value > 0 or is_success:
                    something_appended = True
                    line = "EventKind: {event_kind}, {response_kind} responses count: {responses_count}".format(
                        event_kind=event_kind,
                        response_kind=response_kind,
                        responses_count=value,
                    )
                    if is_success:
                        line += " ({:.2f}%)".format(100.0 * value / total_response_count)
                    report.append(line)
            if something_appended:
                report.append("")
        report.append("=" * 120)
        print("\n".join(report))


class YdbQueue(object):
    def __init__(self, idx, database, stats, driver, pool, mode, in_memory, blob_min_size=BLOB_MIN_SIZE, table_name=None):
        self.working_dir = os.path.join(database, socket.gethostname().split('.')[0].replace('-', '_') + f"_{mode}_" + str(idx))
        self.copies_dir = os.path.join(self.working_dir, 'copies')
        self.table_name = table_name if table_name is not None else self.table_name_with_timestamp()
        self.queries = {}
        self.write_scheme_error = False
        self.pool = pool
        self.driver = driver
        self.stats = stats
        self.blobs = generate_blobs(16, blob_min_size)
        self.blobs_iter = itertools.cycle(self.blobs)
        self.outdated_period = 60 * 2
        self.database = database
        self.ops = ydb.BaseRequestSettings().with_operation_timeout(19).with_timeout(20)
        self._make_directory(self.working_dir)
        self._make_directory(self.copies_dir)
        self.mode = mode
        self.in_memory = in_memory
        print("Working dir %s" % self.working_dir)
        if table_name is None:
            self.prepare_new_queue(self.table_name)
        # a queue with tables to drop
        self.drop_queue = collections.deque()
        # a set with keys that are ready to be removed
        self.outdated_keys = collections.deque()
        self.outdated_keys_max_size = 50
        # Per table, track successfully added columns and whether they accept NULL.
        self.column_nullable = {}
        # The writer omits dynamic columns, so only nullable columns may lose their default.
        self.nullable_columns_with_default = {}
        self._lock = threading.Lock()

    def _make_directory(self, path):
        # Several workloads (or standalone instances) on the same host share this
        # directory and may create it concurrently; schemeshard then reports a
        # transient "path exists but creating right now" (Overloaded). make_directory
        # is otherwise idempotent, so retry briefly until the concurrent create settles.
        deadline = time.time() + 60
        while True:
            try:
                self.driver.scheme_client.make_directory(path, settings=self.ops)
                return
            except ydb.issues.Overloaded:
                if time.time() > deadline:
                    raise
                time.sleep(0.2)

    def table_name_with_timestamp(self, working_dir=None):
        if working_dir is not None:
            return os.path.join(working_dir, "queue_" + str(timestamp()))
        return os.path.join(self.working_dir, "queue_" + str(timestamp()))

    def prepare_new_queue(self, table_name=None):
        table_name = self.table_name_with_timestamp() if table_name is None else table_name
        self.send_query(get_table_description(table_name, self.mode, self.in_memory), parameters=None, event_kind=EventKind.CREATE_TABLE)

    def switch(self, switch_to):
        self.table_name = switch_to
        self.outdated_keys.clear()

    def update_stats(self, event):
        self.stats.save_event(event)

    def send_query(self, query, parameters, event_kind):
        try:
            result_list = self.pool.execute_with_retries(query, parameters=parameters, retry_settings=ydb.RetrySettings(max_retries=0), settings=self.ops, operation_name=event_kind)
            self.update_stats(event_kind)
            return result_list
        except ydb.Error as e:
            self.stats.save_event(event_kind, e.status)
            if event_kind == EventKind.WRITE and isinstance(e, ydb.SchemeError):
                self.write_scheme_error = True
            return None
        except Exception as e:
            # print(f'{event_kind}: produced an unxpected error {e}')
            self.stats.save_event(event_kind, e.status)

    def process_dir_content(self, base, response, switch=True):
        tables = []
        for child in response.children:
            if child.is_directory():
                continue

            tables.append(
                os.path.join(
                    base, child.name
                )
            )

        candidates = list(sorted(tables))

        if switch and len(candidates) > 0:
            switch_to = candidates.pop()
            self.switch(switch_to)
        self.drop_queue.extend(candidates)

    def list_copies_dir(self):
        response = self.driver.scheme_client.list_directory(self.copies_dir, settings=self.ops)
        self.process_dir_content(
            self.copies_dir, response, switch=False
        )

    def list_working_dir(self):
        response = self.driver.scheme_client.list_directory(self.working_dir, settings=self.ops)
        self.process_dir_content(
            self.working_dir, response, switch=True,
        )
        self.write_scheme_error = False

    def generate_alter_column_id(self):
        val = random.randint(1, 100000)
        with self._lock:
            while val in self.column_nullable.get(self.table_name, {}):
                val = random.randint(1, 100000)
        return val

    def read_table(self):
        self.send_query("SELECT `key` FROM `{}`".format(self.table_name), None, EventKind.READ_TABLE)

    def remove_outdated(self):
        try:
            keys_set = self.outdated_keys.popleft()
            if len(keys_set) == 0:
                return
        except IndexError:
            return

        query = """
            --!syntax_v1
            DECLARE $keys as List<Struct<key: Uint64>>;
            DELETE FROM `{}` ON SELECT `key` FROM AS_TABLE($keys);
            """.format(self.table_name)

        parameters = {
            '$keys': (keys_set, ydb.ListType(ydb.StructType().add_member('key', ydb.PrimitiveType.Uint64)).proto)
        }

        self.send_query(query=query, event_kind=EventKind.REMOVE_OUTDATED, parameters=parameters)

    def update_outdated_keys(self, resp):
        if resp is not None:
            self.outdated_keys.append(resp[0].rows)

    def find_outdated(self):
        # ensure queue is not large enough
        if len(self.outdated_keys) > self.outdated_keys_max_size:
            return

        outdated_timestamp = timestamp() - self.outdated_period
        query = """
            --!syntax_v1
            SELECT `key` FROM `{table_name}`
            WHERE `key` <= {outdated_timestamp}
            ORDER BY `key`
            LIMIT 50;
            """.format(table_name=self.table_name, outdated_timestamp=outdated_timestamp)
        parameters = None
        response = self.send_query(query=query, event_kind=EventKind.FIND_OUTDATED, parameters=parameters)
        self.update_outdated_keys(response)

    def write(self):
        current_timestamp = timestamp()
        blob = next(self.blobs_iter)
        query = """
            --!syntax_v1
            DECLARE $key as Uint64;
            DECLARE $value as Utf8;
            DECLARE $timestamp as Uint64;
            UPSERT INTO `{}` (`key`, `timestamp`, `value`) VALUES ($key, $timestamp, $value);
            """.format(self.table_name)

        parameters = {
            '$key': (current_timestamp, ydb.PrimitiveType.Uint64.proto),
            '$value': (blob, ydb.PrimitiveType.Utf8.proto),
            '$timestamp': (current_timestamp, ydb.PrimitiveType.Uint64.proto),
        }

        self.send_query(query=query, event_kind=EventKind.WRITE, parameters=parameters)

    def _add_column(self, *, nullable, with_default):
        col_id = self.generate_alter_column_id()
        definition = "Utf8" if nullable else "Utf8 NOT NULL"
        if with_default:
            definition += f" DEFAULT '{random_string(10)}'"
        query = f"ALTER TABLE `{self.table_name}` ADD COLUMN column_{col_id} {definition}"
        event = EventKind.ADD_COLUMN_DEFAULT if with_default else EventKind.ADD_COLUMN
        if self.send_query(query, parameters=None, event_kind=event) is not None:
            with self._lock:
                self.column_nullable.setdefault(self.table_name, {})[col_id] = nullable
                if nullable and with_default:
                    self.nullable_columns_with_default.setdefault(self.table_name, set()).add(col_id)

    def add_column(self):
        self._add_column(nullable=True, with_default=False)

    def add_column_default(self):
        self._add_column(nullable=random.choice((True, False)), with_default=True)

    def drop_column(self):
        with self._lock:
            candidates = list(self.column_nullable.get(self.table_name, {}))
        if not candidates:
            return

        val = random.choice(candidates)
        query = "ALTER TABLE `{table_name}` DROP COLUMN column_{val}".format(
            table_name=self.table_name,
            val=val,
        )
        result = self.send_query(query, parameters=None, event_kind=EventKind.DROP_COLUMN)
        if result is not None:
            with self._lock:
                self.column_nullable.get(self.table_name, {}).pop(val, None)
                self.nullable_columns_with_default.get(self.table_name, set()).discard(val)

    def set_default(self):
        with self._lock:
            candidates = list(self.column_nullable.get(self.table_name, {}))
        if not candidates:
            return

        val = random.choice(candidates)
        query = "ALTER TABLE `{table_name}` ALTER COLUMN column_{val} SET DEFAULT '{default_value}'".format(
            table_name=self.table_name,
            val=val,
            default_value=random_string(10),
        )
        result = self.send_query(query, parameters=None, event_kind=EventKind.SET_DEFAULT)
        if result is not None:
            with self._lock:
                if self.column_nullable.get(self.table_name, {}).get(val):
                    self.nullable_columns_with_default.setdefault(self.table_name, set()).add(val)

    def drop_default(self):
        with self._lock:
            candidates = list(self.nullable_columns_with_default.get(self.table_name, set()))
        if not candidates:
            return

        val = random.choice(candidates)
        query = "ALTER TABLE `{table_name}` ALTER COLUMN column_{val} DROP DEFAULT".format(
            table_name=self.table_name,
            val=val,
        )
        result = self.send_query(query, parameters=None, event_kind=EventKind.DROP_DEFAULT)
        if result is not None:
            with self._lock:
                self.nullable_columns_with_default.get(self.table_name, set()).discard(val)

    def compact_table(self):
        query = "ALTER TABLE `{}` COMPACT WITH (CASCADE = true)".format(self.table_name)
        self.send_query(query, parameters=None, event_kind=EventKind.COMPACT)

    def drop_table(self):
        duplicates = set()
        while len(self.drop_queue) > 0:
            candidate = self.drop_queue.popleft()
            if candidate in duplicates:
                continue

            duplicates.add(candidate)
            self.send_query("DROP TABLE `{}`".format(candidate), None, EventKind.DROP_TABLE)

    def batch_update(self):
        blob = next(self.blobs_iter)
        parameters = {
            "$value": blob,
            "$timestamp": timestamp() - 10
        }
        self.send_query("BATCH UPDATE `{}` SET value = $value WHERE `timestamp` >= $timestamp;".format(self.table_name), parameters, EventKind.BATCH_UPDATE)

    def batch_delete(self):
        parameters = {
            "$timestamp": timestamp() - 20
        }
        self.send_query("BATCH DELETE FROM `{}` WHERE `timestamp` <= $timestamp;".format(self.table_name), parameters, EventKind.BATCH_DELETE)


class WorkloadWorker:
    def __init__(self, workload, blob_min_size, table_names=None):
        self.round_size = 1000
        self.duration = workload.duration
        self.workload_stats = workload.workload_stats
        self.mode = workload.mode
        self.stop_event = workload.stop_event
        in_memory_modes = [False, False]
        if self.mode == "row":
            in_memory_modes.append(True)
        self.ydb_queues = [
            YdbQueue(idx, workload.database, self.workload_stats, workload.driver, workload.pool,
                     self.mode, in_memory, blob_min_size, table_names[idx] if table_names is not None else None)
            for idx, in_memory in enumerate(in_memory_modes)
        ]

    def random_points(self, size=1):
        return set([random.randint(0, self.round_size) for _ in range(size)])

    def loop(self):
        started_at = time.time()
        round_id_it = itertools.count(start=1)
        queue_it = itertools.cycle(self.ydb_queues)

        while not self.stop_event.is_set() and time.time() - started_at < self.duration:

            for ydb_queue in self.ydb_queues:
                yield ydb_queue.list_working_dir
                yield ydb_queue.list_copies_dir
                print("Table name: %s" % ydb_queue.table_name)

            round_id = next(round_id_it)
            if round_id % 10 == 0:
                for ydb_queue in self.ydb_queues:
                    yield ydb_queue.prepare_new_queue

            self.workload_stats.print_stats()

            schedule = []
            for op in EventKind.rare():
                schedule.extend([(point, op) for point in self.random_points()])

            for op in EventKind.basic_schema_row() if self.mode == 'row' else EventKind.basic_schema_column():
                schedule.extend([(point, op) for point in self.random_points(size=30)])

            for op in EventKind.periodic_tasks_row() if self.mode == 'row' else EventKind.periodic_tasks_column():
                schedule.extend([(point, op) for point in self.random_points(size=50)])

            schedule = collections.deque(list(sorted(schedule)))

            print(f"Starting round_id {round_id}")
            print("Round schedule %s" % schedule)
            for step_id in range(self.round_size):

                if self.stop_event.is_set() or time.time() - started_at > self.duration:
                    break

                ydb_queue = next(queue_it)

                if step_id % 100 == 0:
                    print("step_id %d" % step_id)

                yield ydb_queue.write
                if ydb_queue.write_scheme_error:
                    # Another worker may have dropped the table. Start a new round to rescan the queues.
                    break
                yield ydb_queue.find_outdated
                yield ydb_queue.remove_outdated

                while len(schedule) > 0:
                    scheduled_at, op = schedule[0]
                    if scheduled_at != step_id:
                        break

                    schedule.popleft()
                    yield getattr(ydb_queue, op)

    def start(self):
        for operation in self.loop():
            if self.stop_event.is_set():
                break
            operation()


class Workload:
    def __init__(self, endpoint, database, duration, mode, *, stop_event=None):
        self.database = database
        self.duration = duration
        self.mode = mode
        self.stop_event = stop_event if stop_event is not None else threading.Event()
        self.workload_stats = WorkloadStats(*EventKind.list())
        self.driver = ydb.Driver(ydb.DriverConfig(endpoint, database))
        self.driver.wait(timeout=30, fail_fast=True)
        self.pool = InstrumentedQuerySessionPool(self.driver, size=10, unique_suffix=mode)
        self.workers = []
        table_names = None
        for blob_min_size in (128, 128, BLOB_MIN_SIZE, BLOB_MIN_SIZE):
            worker = WorkloadWorker(self, blob_min_size, table_names)
            self.workers.append(worker)
            if table_names is None:
                table_names = [ydb_queue.table_name for ydb_queue in worker.ydb_queues]

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.stop()
        self.pool.stop()
        self.driver.stop()

    def stop(self):
        self.stop_event.set()

    def start(self):
        with ThreadPoolExecutor(max_workers=len(self.workers)) as pool:
            futures = [pool.submit(worker.start) for worker in self.workers]
            try:
                for future in as_completed(futures):
                    future.result()
            finally:
                self.stop()
        self.workload_stats.print_stats()


def exercise_expression_defaults(pool, table, add_column):
    settings = ydb.BaseRequestSettings().with_timeout(20)

    def execute(query):
        return pool.execute_with_retries(query, settings=settings)

    def read_rows(columns):
        return execute(f"SELECT {columns} FROM {table} ORDER BY key;")[0].rows

    altered_column = "" if add_column else "altered_value Uint64,"
    execute(f"""
        CREATE TABLE {table} (
            key Int32 NOT NULL,
            created_value Uint64 DEFAULT (RandomNumber(1) % 100ul + 100ul),
            {altered_column}
            PRIMARY KEY (key)
        ) WITH (PARTITION_AT_KEYS = (16, 48));
    """)

    def insert_batch(start, stop):
        values = ", ".join(f"({key})" for key in range(start, stop))
        execute(f"INSERT INTO {table} (key) VALUES {values};")

    insert_batch(0, 32)
    original_rows = read_rows("key, created_value")
    assert [row.key for row in original_rows] == list(range(32))
    assert all(100 <= row.created_value < 200 for row in original_rows)

    expression = "(RandomNumber(2) % 100ul + 200ul)"
    if add_column:
        execute(f"ALTER TABLE {table} ADD COLUMN altered_value Uint64 DEFAULT {expression};")
    else:
        execute(f"ALTER TABLE {table} ALTER COLUMN altered_value SET DEFAULT {expression};")

    insert_batch(32, 64)
    execute(f"""
        INSERT INTO {table} (key, created_value, altered_value)
        VALUES (64, 10ul, 20ul), (65, NULL, NULL);
    """)
    rows = read_rows("key, created_value, altered_value")
    assert [row.key for row in rows] == list(range(66))
    assert [row.created_value for row in rows[:32]] == [row.created_value for row in original_rows]
    assert all(100 <= row.created_value < 200 for row in rows[32:64])
    if not add_column:
        assert all(row.altered_value is None for row in rows[:32])
    assert all(200 <= row.altered_value < 300 for row in rows[0 if add_column else 32:64])
    assert [(row.created_value, row.altered_value) for row in rows[64:]] == [(10, 20), (None, None)]
    execute(f"DROP TABLE {table};")
