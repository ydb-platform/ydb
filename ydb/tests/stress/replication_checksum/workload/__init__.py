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
    HASH_LENGTHS, TIMEOUT, ReplicationTarget, checksum, create_replication, describe_table, wait_for,
)
from ydb.tests.stress.common.common import WorkloadBase, run_thread_workloads


logger = logging.getLogger(__name__)
ROWS = 50_000
WRITERS = 2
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


class Workload(WorkloadBase):
    def __init__(self, src, dst, endpoint, path):
        super().__init__(src, path, "replication_checksum", threading.Event())
        self.src = src
        self.dst = dst
        self.endpoint = endpoint
        prefix = f"{path}_{uuid.uuid4().hex}"
        self.target = ReplicationTarget(dst.driver, f"{dst.database}/{prefix}_replication",
                                        f"{src.database}/{prefix}_source", f"{dst.database}/{prefix}_destination")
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

    def matched(self, start):
        self.check_seconds += time.monotonic() - start
        self.matches += 1

    def stable_check(self):
        start = time.monotonic()
        self.attempts += 1
        result = self.target.check(self.src.session_pool, next(self.algorithms))
        self.matched(start)
        return result

    def race(self, executor, add):
        previous = self.target.status()
        start = time.monotonic()
        self.attempts += 1
        future = executor.submit(self.target.publish, self.src.session_pool, next(self.algorithms))
        # Wait until the checkpoint has crossed CDC. The scan can finish before we see
        # the pending state, in which case the comparison still has to match.
        while True:
            status = self.target.status()
            if status != previous:
                self.pending += int(status.status == StatusIds.STATUS_CODE_UNSPECIFIED)
                break
            if future.done():
                future.result()
            if time.monotonic() - start >= TIMEOUT:
                raise AssertionError(f"Checkpoint did not arrive: {self.target.describe()}")
            time.sleep(0.01)

        alter = "ADD COLUMN extra Uint64" if add else "DROP COLUMN extra"
        self.src.query(f"ALTER TABLE `{self.target.source}` {alter}", True, operation_name="alter")
        self.alters += 1
        try:
            published = future.result()
        except (ydb.PreconditionFailed, ydb.Aborted) as error:
            # The shard diagnostic can be nested. Replication only keeps top-level messages.
            reason = next((issue.message for issue in error.issues
                           if any(text in str(issue) for text in SCHEMA_ERRORS[error.status])), None)
            if not reason:
                raise
            failed = self.target.wait_attempt(previous)
            if (failed.status != error.status or reason not in [issue.message for issue in failed.issues]
                    or failed.last_results != previous.last_results):
                raise AssertionError(f"Unexpected result after {alter}: {failed}") from error
            self.conflicts += 1
        else:
            self.target.wait_result(previous, published)
            self.matched(start)

        if add:
            self.src.query(f"UPSERT INTO `{self.target.source}` (id, extra) VALUES (0, {self.alters})", False)
        wait_for(f"destination {alter}", lambda: describe_table(self.dst.driver, self.target.destination),
                 lambda table: any(c.name == "extra" for c in table.columns) == add)
        self.stable_check()

    def check_loop(self):
        with ThreadPoolExecutor(max_workers=1) as executor:
            while not self.is_stop_requested():
                self.race(executor, add=True)
                self.race(executor, add=False)

    def run(self, duration):
        target = self.target
        logger.info("Starting replication %s from %s to %s", target.replication, target.source, target.destination)
        with ExitStack() as cleanup:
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
            cleanup.callback(self.dst.query, f"DROP ASYNC REPLICATION `{target.replication}` CASCADE", True)
            target.wait_ready(self.src.driver)
            if self.stable_check().source.row_count != ROWS:
                raise AssertionError("Wrong initial row count")

            run_thread_workloads([self], self.stop, duration)
            if not all(self.writes) or self.alters < 2 or not self.pending:
                raise AssertionError(f"Insufficient progress: {self.get_stat()}")
            final = self.stable_check()
            src = checksum(self.src.session_pool, target.source, final.algorithm)
            dst = checksum(self.dst.session_pool, target.destination, final.algorithm)
            if src != dst or (src.count, src.hash) != (final.source.row_count, final.source.hash):
                raise AssertionError(f"Final checksums differ: {src}, {dst}, {final}")
            logger.info("Completed %s", self.get_stat())
