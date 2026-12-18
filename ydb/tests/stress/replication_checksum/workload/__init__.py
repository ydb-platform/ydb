import logging
import random
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from itertools import cycle

import ydb

from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from ydb.tests.library.replication.checksum import (
    HASH_LENGTHS, TIMEOUT, TRANSIENT_ERRORS, ReplicationTarget, checksum, create_replication, describe_table, wait_for,
)
from ydb.tests.stress.common.common import WorkloadBase, run_thread_workloads
from ydb.tests.stress.common.instrumented_pools import extended_retries_enabled


logger = logging.getLogger(__name__)
ROWS = 50_000
WRITERS = 2
# Leave room for an in-flight Describe RPC and session checkout within the 90s worker join.
RACE_TIMEOUT = 75
SCHEMA_ERRORS = {
    StatusIds.PRECONDITION_FAILED: (
        "Checksum table schema changed",
        "Checksum table changed",
        "Table schema is changing",
        "Checksum target changed before result publication",
    ),
    # A shard can reject the scan itself before the publisher revalidates the schema.
    StatusIds.ABORTED: ("Wrong schemaversion", "schema version changed at"),
}


def remaining(deadline):
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError("Replication checksum deadline expired")
    return seconds


class Workload(WorkloadBase):
    def __init__(self, src, dst, endpoint, path):
        super().__init__(src, path, "replication_checksum", threading.Event())
        self.src = src
        self.dst = dst
        self.endpoint = endpoint
        self.target = ReplicationTarget(dst.driver, f"{dst.database}/{path}_replication",
                                        f"{src.database}/{path}_source", f"{dst.database}/{path}_destination")
        self.writes = [0] * WRITERS
        self.algorithms = cycle(HASH_LENGTHS)
        self.alters = self.pending = self.attempts = self.matches = self.conflicts = 0
        self.check_seconds = 0.0

    def get_stat(self):
        return (f"writes={self.writes} alters={self.alters} pending_at_alter={self.pending} "
                f"attempts={self.attempts} matches={self.matches} schema_conflicts={self.conflicts} "
                f"mean_check_seconds={self.check_seconds / max(1, self.matches):.3f}")

    def get_workload_thread_funcs(self):
        return [lambda i=i: self.write(i) for i in range(WRITERS)] + [self.check_loop]

    def write(self, worker):
        table = self.target.source
        statements = [
            f"UPSERT INTO `{table}` (id, value) VALUES ($id, $value)",
            f"UPDATE `{table}` SET value = $value WHERE id = $id",
            f"DELETE FROM `{table}` WHERE id = $id",
        ]
        rng = random.Random(worker)
        while not self.is_stop_requested():
            # Keep key zero for writes to the optional column. Each writer owns disjoint keys.
            params = {"$id": (rng.randrange(worker + 1, ROWS, WRITERS), ydb.PrimitiveType.Uint64)}
            statement = rng.choice(statements)
            declarations = "DECLARE $id AS Uint64;"
            if "$value" in statement:
                declarations += " DECLARE $value AS Utf8;"
                params["$value"] = f"{worker}-{self.writes[worker]}"
            self.src.query(f"{declarations} {statement}", False, parameters=params, operation_name="write")
            self.writes[worker] += 1

    def publish_checksum(self, algorithm, deadline):
        retry = extended_retries_enabled()
        with ExitStack() as stack:
            def checkout():
                return stack.enter_context(self.src.session_pool.checkout(timeout=min(5, remaining(deadline))))

            session = wait_for("checksum session", checkout, deadline=deadline) if retry else checkout()
            try:
                return self.target.publish_checksum(session, algorithm, timeout=remaining(deadline))
            except TRANSIENT_ERRORS as error:
                if not retry:
                    raise
                # Once the RPC starts, only a new comparison can resolve a lost reply.
                logger.warning("Lost %s publication response, checking replication status: %s", algorithm, error)
                return None

    def check_result(self, start, previous, algorithm, published, deadline):
        if published is None:
            result = self.target.wait_comparison(previous, algorithm, deadline=deadline)
        else:
            result = self.target.wait_result(previous, published, deadline=deadline)
        self.check_seconds += time.monotonic() - start
        self.matches += 1
        return result

    def stable_check(self, *, deadline=None):
        start = time.monotonic()
        if deadline is None:
            deadline = start + TIMEOUT
        self.attempts += 1
        previous = self.target.status(deadline=deadline)
        algorithm = next(self.algorithms)
        published = self.publish_checksum(algorithm, deadline)
        return self.check_result(start, previous, algorithm, published, deadline)

    def race(self, executor, add):
        start = time.monotonic()
        deadline = start + RACE_TIMEOUT
        previous = self.target.status(deadline=deadline)
        self.attempts += 1
        algorithm = next(self.algorithms)
        future = executor.submit(self.publish_checksum, algorithm, deadline)
        # Wait until the checkpoint has crossed CDC. The scan can finish before we see
        # the pending state, in which case the comparison still has to match.
        poll_interval = 0.01
        while True:
            status = self.target.status(deadline=deadline)
            if status != previous:
                self.pending += int(status.status == StatusIds.STATUS_CODE_UNSPECIFIED)
                break
            if future.done():
                future.result()
            time.sleep(min(poll_interval, remaining(deadline)))
            poll_interval = min(poll_interval * 2, 1.0)

        alter = "ADD COLUMN extra Uint64" if add else "DROP COLUMN extra"
        self.race_query(f"ALTER TABLE `{self.target.source}` {alter}", deadline)
        self.alters += 1
        try:
            published = future.result(timeout=remaining(deadline))
        except (ydb.PreconditionFailed, ydb.Aborted) as error:
            # The shard diagnostic can be nested. Replication only keeps top-level messages.
            reason = next((issue.message for issue in error.issues
                           if any(text in str(issue) for text in SCHEMA_ERRORS[error.status])), None)
            if not reason:
                raise
            failed = self.target.wait_attempt(previous, deadline=deadline)
            if (failed.status != error.status or reason not in [issue.message for issue in failed.issues]
                    or failed.last_results != previous.last_results):
                raise AssertionError(f"Unexpected result after {alter}: {failed}") from error
            self.conflicts += 1
        else:
            self.check_result(start, previous, algorithm, published, deadline)

        if add:
            self.race_query(f"UPSERT INTO `{self.target.source}` (id, extra) VALUES (0, {self.alters})", deadline)
        wait_for(f"destination {alter}", lambda: describe_table(self.dst.driver, self.target.destination),
                 lambda table: any(c.name == "extra" for c in table.columns) == add, deadline=deadline)
        self.stable_check(deadline=deadline)

    def race_query(self, query, deadline):
        # Recompute the request timeout on each SDK retry.
        def execute(session):
            list(session.execute(query, settings=ydb.BaseRequestSettings().with_timeout(remaining(deadline))))

        self.src.session_pool.retry_operation_sync(execute)

    def check_loop(self):
        # A previous process may have stopped between ADD and DROP during fault injection.
        source = wait_for(self.target.source, lambda: describe_table(self.src.driver, self.target.source),
                          deadline=time.monotonic() + RACE_TIMEOUT)
        add = not any(c.name == "extra" for c in source.columns)
        with ThreadPoolExecutor(max_workers=1) as executor:
            while not self.is_stop_requested():
                self.race(executor, add=add)
                add = not add

    def drop_replication(self):
        self.dst.query(f"DROP ASYNC REPLICATION `{self.target.replication}` CASCADE", True)

    def prepare(self, cleanup):
        target = self.target
        logger.info("Starting replication %s from %s to %s", target.replication, target.source, target.destination)
        self.src.query(f"""
            CREATE TABLE `{target.source}` (id Uint64 NOT NULL, value Utf8, PRIMARY KEY (id))
            WITH (PARTITION_AT_KEYS = (12500, 25000, 37500))
        """, True)
        cleanup.callback(self.src.drop_table, target.source)
        self.src.query(f"""
            $rows = ListMap(ListFromRange(0ul, {ROWS}ul), ($k) -> (AsStruct(
                $k AS id, Unwrap(CAST($k AS Utf8)) AS value)));
            UPSERT INTO `{target.source}` SELECT * FROM AS_TABLE($rows)
        """, False)
        create_replication(self.dst.session_pool, target.replication, self.endpoint, self.src.database,
                           [(target.source, target.destination)])
        cleanup.callback(self.drop_replication)
        target.wait_ready(self.src.driver)
        if self.stable_check().source.row_count != ROWS:
            raise AssertionError("Wrong initial row count")

    def verify(self):
        target = self.target
        final = self.stable_check()
        src = checksum(self.src.session_pool, target.source, final.algorithm)
        dst = checksum(self.dst.session_pool, target.destination, final.algorithm)
        if src != dst or (src.count, src.hash) != (final.source.row_count, final.source.hash):
            raise AssertionError(f"Final checksums differ: {src}, {dst}, {final}")

    def resume(self):
        self.target.wait_ready(self.src.driver)
        # A checkpoint may still be in CDC, invisible to DescribeReplication. Every partition
        # reports the checkpoint before applying later writes. Use a fresh value outside the
        # writers' key range so an interrupted resume cannot satisfy this wait.
        marker = uuid.uuid4().hex
        self.src.session_pool.execute_with_retries(
            f"UPSERT INTO `{self.target.source}` (id, value) VALUES ({ROWS}, '{marker}')")

        def read_marker():
            result, = self.dst.session_pool.execute_with_retries(
                f"SELECT value FROM `{self.target.destination}` WHERE id = {ROWS}")
            return result.rows[0].value if result.rows else None

        wait_for("replicated recovery marker", read_marker, lambda value: value == marker)
        self.src.session_pool.execute_with_retries(f"DELETE FROM `{self.target.source}` WHERE id = {ROWS}")
        status = self.target.status()
        if status.status == StatusIds.STATUS_CODE_UNSPECIFIED:
            status = self.target.wait_attempt(status)
        if not status.last_results or any(not result.matches for result in status.last_results):
            raise AssertionError(f"Missing or mismatched comparison from previous run: {status}")
        self.verify()

    def clean(self, cleanup):
        target = self.target
        source = self.src.describe(target.source)
        if source is not None:
            cleanup.callback(self.src.drop_table, target.source)
        if self.dst.describe(target.replication) is not None:
            cleanup.callback(self.drop_replication)
            if source is not None and self.dst.describe(target.destination) is not None:
                self.resume()
        elif self.dst.describe(target.destination) is not None:
            self.dst.drop_table(target.destination)

    def run(self, duration, phase=None):
        with ExitStack() as cleanup:
            if phase in (None, "prepare"):
                self.prepare(cleanup)
                if phase == "prepare":
                    cleanup.pop_all()  # The stability runner starts a separate process for each phase.
                    return
            elif phase == "clean":
                self.clean(cleanup)
                return
            else:
                self.resume()

            try:
                run_thread_workloads([self], self.stop, duration)
            finally:
                if self.is_alive():
                    # The runner timed out. Never drop tables under a live worker.
                    cleanup.pop_all()
            if not all(self.writes) or self.alters < 2:
                raise AssertionError(f"Insufficient progress: {self.get_stat()}")
            # The runner records the run exit code but only logs failures of post-Nemesis commands.
            self.verify()
            logger.info("Completed %s", self.get_stat())
