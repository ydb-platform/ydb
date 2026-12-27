import logging
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from functools import partial
from itertools import cycle

import ydb

from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from ydb.tests.library.replication.checksum import (
    HASH_LENGTHS, SESSION_ERRORS, TIMEOUT, TRANSIENT_ERRORS, ReplicationTarget, checkout_session, create_replication,
    describe_table, replication_connection_string, source_snapshot, validate_comparison, wait_for,
)
from ydb.tests.stress.common.common import WorkloadBase, run_thread_workloads
from ydb.tests.stress.common.instrumented_pools import maybe_extended_retry_settings


logger = logging.getLogger(__name__)
ROWS = 50_000
WRITERS = 2
CREATE_RECONCILIATION_TIMEOUT = 10
DESCRIBE_PATH_TIMEOUT = 5
# Leave room for an in-flight Describe RPC and session checkout within the 90s worker join.
RACE_TIMEOUT = 75
PUBLISH_TIMEOUT = 15
REPUBLISH_INTERVAL = 5
QUERY_RETRY_ERRORS = (*TRANSIENT_ERRORS, *SESSION_ERRORS, ydb.issues.SessionPoolEmpty, ydb.Undetermined, ydb.Aborted)
# A scan interrupted by ALTER can report its failure after the schemas have converged.
EXPECTED_CHECKSUM_FAILURES = (
    StatusIds.PRECONDITION_FAILED, StatusIds.ABORTED, StatusIds.CANCELLED,
    StatusIds.UNAVAILABLE, StatusIds.OVERLOADED, StatusIds.TIMEOUT,
)


def remaining(deadline):
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError("Replication checksum deadline expired")
    return seconds


def has_extra(table):
    return any(column.name == "extra" for column in table.columns)


def describe_path(client, path, deadline):
    timeout = min(DESCRIBE_PATH_TIMEOUT, remaining(deadline))
    settings = ydb.BaseRequestSettings().with_timeout(timeout)
    return client.driver.scheme_client.describe_path(path, settings=settings)


def path_exists(client, path):
    deadline = time.monotonic() + TIMEOUT
    try:
        return wait_for(path, partial(describe_path, client, path, deadline), deadline=deadline) is not None
    except ydb.SchemeError as error:
        if "Path not found" in error.message:
            return False
        raise


@contextmanager
def reconcile_create(client, path):
    try:
        yield
    except (*TRANSIENT_ERRORS, *SESSION_ERRORS, ydb.Undetermined,
            ydb.AlreadyExists, ydb.SchemeError, ydb.GenericError) as error:
        # A timed-out CREATE may still commit after the first lookup.
        deadline = time.monotonic() + CREATE_RECONCILIATION_TIMEOUT

        try:
            wait_for(path, partial(describe_path, client, path, deadline), lambda entry: entry is not None,
                     allow_missing=True, deadline=deadline)
        except (AssertionError, TimeoutError) as cause:
            raise error from cause
        logger.warning("Confirmed creation of %s after %s", path, error)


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
        self.latest_snapshot = None
        self.last_failure = None
        self.alters = self.pending = self.attempts = self.publish_errors = self.conflicts = 0
        self.matches = self.failures = 0

    def get_stat(self):
        return (f"writes={self.writes} alters={self.alters} pending_at_alter={self.pending} "
                f"attempts={self.attempts} publish_errors={self.publish_errors} schema_conflicts={self.conflicts} "
                f"matches={self.matches} comparison_failures={self.failures}")

    def get_workload_thread_funcs(self):
        return [lambda i=i: self.write(i) for i in range(WRITERS)] + [self.check_loop]

    def write_retry_settings(self):
        def check_stop(error):
            if self.is_stop_requested():
                raise error

        # A stop during backoff can leave one more checkout and write within the 90s join.
        settings = maybe_extended_retry_settings() or ydb.RetrySettings(
            max_session_acquire_timeout=5, backoff_ceiling=3, on_ydb_error_callback=check_stop,
        )
        # Each writer owns its keys and replays the same statement and values.
        settings.idempotent = True
        return settings

    def write(self, worker):
        retries = self.write_retry_settings()
        settings = ydb.BaseRequestSettings().with_timeout(60)
        table = self.target.source
        statements = [
            f"UPSERT INTO `{table}` (id, value) VALUES ($id, $value)",
            f"UPDATE `{table}` SET value = $value WHERE id = $id",
            f"DELETE FROM `{table}` WHERE id = $id",
        ]
        rng = random.Random(worker)
        while not self.is_stop_requested():
            # Reserve key zero for writes to the optional column.
            params = {"$id": (rng.randrange(worker + 1, ROWS, WRITERS), ydb.PrimitiveType.Uint64)}
            statement = rng.choice(statements)
            declarations = "DECLARE $id AS Uint64;"
            if "$value" in statement:
                declarations += " DECLARE $value AS Utf8;"
                params["$value"] = f"{worker}-{self.writes[worker]}"
            try:
                self.src.session_pool.execute_with_retries(
                    f"{declarations} {statement}", parameters=params, settings=settings,
                    retry_settings=retries, operation_name="write",
                )
            except (*QUERY_RETRY_ERRORS, ydb.NotFound):
                # The last ALTER can abort a write just as shutdown disables SDK retries.
                if self.is_stop_requested():
                    return
                raise
            self.writes[worker] += 1

    def publish_checksum(self, algorithm, deadline, *, racing=False):
        self.attempts += 1
        try:
            with checkout_session(self.src.session_pool, deadline=deadline) as session:
                self.target.publish_checksum(session, algorithm, timeout=min(PUBLISH_TIMEOUT, remaining(deadline)))
        except (*QUERY_RETRY_ERRORS, ydb.PreconditionFailed) as error:
            if isinstance(error, ydb.PreconditionFailed) and not racing:
                raise
            # A lost reply can still produce a comparison. Count the two outcomes independently.
            self.publish_errors += 1
            if racing and isinstance(error, (ydb.PreconditionFailed, ydb.Aborted)):
                self.conflicts += 1
            else:
                logger.warning("%s publication failed: %s", algorithm, error)

    def checksum_status(self, deadline):
        status = self.target.status(deadline=deadline)
        # A newer failed or pending attempt can obscure a completed mismatch.
        for result in status.last_results:
            validate_comparison(result, result.algorithm)

        snapshot = source_snapshot(status.last_results[0]) if status.last_results else (0, 0)
        if self.latest_snapshot is None:
            self.latest_snapshot = snapshot
        elif snapshot > self.latest_snapshot:
            self.latest_snapshot = snapshot
            self.matches += 1

        if status.status not in (StatusIds.SUCCESS, StatusIds.STATUS_CODE_UNSPECIFIED):
            if status.status not in EXPECTED_CHECKSUM_FAILURES:
                raise AssertionError(f"Unexpected checksum failure for {self.target.source}: {status}")
            failure = (status.status, status.finished_at)
            if failure != self.last_failure:
                self.last_failure = failure
                self.failures += 1
                logger.debug("Checksum failed with %s: %s", StatusIds.StatusCode.Name(status.status), status.issues)
        return status

    def wait_for_progress(self, deadline=None):
        if deadline is None:
            deadline = time.monotonic() + TIMEOUT
        self.checksum_status(deadline)
        baseline = self.latest_snapshot
        algorithm = next(self.algorithms)
        retry_at = 0

        def observe():
            nonlocal retry_at
            # A pending checkpoint can be abandoned. Keep publishing until a newer comparison arrives.
            if time.monotonic() >= retry_at:
                self.publish_checksum(algorithm, deadline)
                retry_at = time.monotonic() + REPUBLISH_INTERVAL
            return self.checksum_status(deadline)

        # A delayed publication also counts as progress if its source snapshot is newer.
        status = wait_for(f"matching checksum after {baseline}", observe,
                          lambda _: self.latest_snapshot > baseline, deadline=deadline)
        return status.last_results[0]

    def race(self, executor, add):
        deadline = time.monotonic() + RACE_TIMEOUT
        future = executor.submit(self.publish_checksum, next(self.algorithms), deadline, racing=True)
        # Try to interrupt the scan. A fast scan can finish before the ALTER.
        poll_interval = 0.01
        while not future.done():
            if self.checksum_status(deadline).status == StatusIds.STATUS_CODE_UNSPECIFIED:
                self.pending += 1
                break
            time.sleep(min(poll_interval, remaining(deadline)))
            poll_interval = min(poll_interval * 2, 1.0)

        alter = self.alter_column(add, deadline)
        self.alters += 1
        future.result(timeout=remaining(deadline))
        if add:
            self.write_extra(deadline)
        wait_for(f"destination {alter}", lambda: describe_table(self.dst.driver, self.target.destination),
                 lambda table: has_extra(table) == add, deadline=deadline)
        # Take the baseline after the schema has converged, with the writers still running.
        self.wait_for_progress(deadline)

    def alter_column(self, add, deadline):
        source = self.target.source
        alter = "ADD COLUMN extra Uint64" if add else "DROP COLUMN extra"
        query = f"ALTER TABLE `{source}` {alter}"
        retrying = False

        def applied():
            return has_extra(describe_table(self.src.driver, source)) == add

        def attempt():
            nonlocal retrying
            # Only this worker changes the schema. A lost reply can hide a committed ALTER.
            if retrying and applied():
                return
            with checkout_session(self.src.session_pool, deadline=deadline) as session:
                try:
                    list(session.execute(query, settings=ydb.BaseRequestSettings().with_timeout(remaining(deadline))))
                except QUERY_RETRY_ERRORS as error:
                    retrying = True
                    return error
                except (ydb.SchemeError, ydb.GenericError, ydb.AlreadyExists, ydb.BadRequest):
                    # The first attempt may have committed between DescribeTable and the retry.
                    if not retrying or not applied():
                        raise

        wait_for(f"source {alter}", attempt, lambda error: error is None, deadline=deadline)
        return alter

    def write_extra(self, deadline):
        query = f"UPSERT INTO `{self.target.source}` (id, extra) VALUES (0, {self.alters})"

        # Recompute the request timeout on each SDK retry.
        def execute(session):
            list(session.execute(query, settings=ydb.BaseRequestSettings().with_timeout(remaining(deadline))))

        try:
            self.src.session_pool.retry_operation_sync(execute, retry_settings=self.write_retry_settings())
        except (*QUERY_RETRY_ERRORS, ydb.NotFound):
            if not self.is_stop_requested():
                raise

    def check_loop(self):
        # A previous process may have stopped between ADD and DROP during fault injection.
        source = wait_for(self.target.source, lambda: describe_table(self.src.driver, self.target.source),
                          deadline=time.monotonic() + RACE_TIMEOUT)
        add = not has_extra(source)
        with ThreadPoolExecutor(max_workers=1) as executor:
            while not self.is_stop_requested():
                self.race(executor, add=add)
                add = not add

    def drop_replication(self, *, created_here):
        target = self.target
        connection = replication_connection_string(self.endpoint, self.src.database)

        def discovered(description):
            # Schema sync can add targets after this check.
            if description.HasField("schema_sync") or description.connection_params.connection_string != connection:
                raise AssertionError(f"Refusing to clean {target.replication}: unexpected source or schema sync")
            # CREATE can return before the controller discovers any targets.
            return bool(description.items) or description.WhichOneof("state") not in ("running", "paused")

        description = wait_for(f"targets of {target.replication}", partial(target.describe, require_running=False),
                               discovered)
        mappings = [(item.source_path, item.destination_path) for item in description.items]
        if mappings == [(target.source, target.destination)]:
            cascade = " CASCADE"
        elif created_here and not mappings and description.WhichOneof("state") == "error":
            # Discovery failed before any targets were created. Only the creator can verify ownership.
            cascade = ""
        else:
            raise AssertionError(f"Refusing to clean {target.replication}: unexpected mappings {mappings}")
        self.dst.query(f"DROP ASYNC REPLICATION `{target.replication}`{cascade}", True)

    def prepare(self, cleanup):
        target = self.target
        logger.info("Starting replication %s from %s to %s", target.replication, target.source, target.destination)
        # Assume exclusive access after checking all three paths before the first CREATE.
        for client, path in ((self.src, target.source), (self.dst, target.replication), (self.dst, target.destination)):
            if path_exists(client, path):
                raise AssertionError(f"Path already in use: {path}")

        # Readiness and cleanup both require the destination's replication gRPC service.
        try:
            wait_for("DescribeReplication", partial(target.describe, require_running=False))
        except (ydb.SchemeError, ydb.NotFound):
            pass  # The service responded for the expected missing path.
        else:
            raise AssertionError(f"Path already in use: {target.replication}")

        with reconcile_create(self.src, target.source):
            self.src.query(f"""
                CREATE TABLE `{target.source}` (id Uint64 NOT NULL, value Utf8, PRIMARY KEY (id))
                WITH (PARTITION_AT_KEYS = (12500, 25000, 37500))
            """, True, log_error=False)
        with ExitStack() as seed_cleanup:
            seed_cleanup.callback(self.src.drop_table, target.source)
            self.src.query(f"""
                $rows = ListMap(ListFromRange(0ul, {ROWS}ul), ($k) -> (AsStruct(
                    $k AS id, Unwrap(CAST($k AS Utf8)) AS value)));
                UPSERT INTO `{target.source}` SELECT * FROM AS_TABLE($rows)
            """, False)
            # Once replication creation starts, a lost reply can leave the source in use.
            seed_cleanup.pop_all()
        # A path lookup after a lost reply cannot establish ownership on its own.
        created_here = False
        with reconcile_create(self.dst, target.replication):
            try:
                create_replication(self.dst.session_pool, target.replication, self.endpoint, self.src.database,
                                   [(target.source, target.destination)])
            except (ydb.BadRequest, ydb.PreconditionFailed, ydb.Unsupported, ydb.Unauthorized, ydb.Unauthenticated):
                # With stable permissions and feature flags, these rejections apply to every CREATE attempt.
                cleanup.callback(self.src.drop_table, target.source)
                raise
            created_here = True
        cleanup.callback(self.clean, created_here=created_here)
        target.wait_ready(self.src.driver)
        if self.wait_for_progress().source.row_count != ROWS:
            raise AssertionError("Wrong initial row count")

    def clean(self, *, created_here=False):
        source = created_here or path_exists(self.src, self.target.source)
        if created_here or path_exists(self.dst, self.target.replication):
            self.drop_replication(created_here=created_here)
        elif path_exists(self.dst, self.target.destination):
            self.dst.drop_table(self.target.destination)
        # Keep the source if validation or the replication drop fails.
        if source:
            self.src.drop_table(self.target.source)

    def run(self, duration, phase=None):
        with ExitStack() as cleanup:
            if phase in (None, "prepare"):
                self.prepare(cleanup)
                if phase == "prepare":
                    cleanup.pop_all()  # The stability runner starts a separate process for each phase.
                    return
            elif phase == "clean":
                self.clean()
                return
            else:
                self.target.wait_ready(self.src.driver)
                self.wait_for_progress()

            try:
                run_thread_workloads([self], self.stop, duration)
            finally:
                if self.is_alive():
                    # The runner timed out. Never drop tables under a live worker.
                    cleanup.pop_all()
            if not all(self.writes) or self.alters < 2:
                raise AssertionError(f"Insufficient progress: {self.get_stat()}")
            # The runner records the run exit code but only logs failures of post-Nemesis commands.
            self.wait_for_progress()
            logger.info("Completed %s", self.get_stat())
