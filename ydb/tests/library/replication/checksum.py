"""Publish a checksum to a replication changefeed and verify its checkpoint."""

import re
import time
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass

import ydb

from ydb.public.api.grpc import ydb_table_v1_pb2_grpc
from ydb.public.api.grpc.draft import ydb_replication_v1_pb2_grpc
from ydb.public.api.protos import ydb_table_pb2
from ydb.public.api.protos.draft import ydb_replication_pb2
from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds


FEATURE_FLAGS = ["enable_checksum_table", "enable_async_replication_checksum_check"]
HASH_LENGTHS = {"CityHash64": 16, "CityHash128": 32, "Sha256": 64}
TIMEOUT = 100
TRANSIENT_ERRORS = (ydb.Unavailable, ydb.Overloaded, ydb.Timeout, ydb.ConnectionLost,
                    ydb.ConnectionFailure, ydb.DeadlineExceed)
SESSION_ERRORS = (ydb.BadSession, ydb.SessionExpired)


def wait_for(description, observe, ready=None, *, allow_missing=False, deadline=None, retry_on=()):
    if deadline is None:
        deadline = time.monotonic() + TIMEOUT
    if allow_missing:
        retry_on = (*retry_on, ydb.SchemeError, ydb.NotFound)
    last = None
    while time.monotonic() < deadline:
        try:
            last = observe()
            if ready is None or ready(last):
                return last
        except (*TRANSIENT_ERRORS, ydb.issues.SessionPoolEmpty, *retry_on) as error:
            last = error
        time.sleep(min(0.2, max(0, deadline - time.monotonic())))
    raise AssertionError(f"Timed out waiting for {description}, last observation: {last}")


@contextmanager
def checkout_session(pool, *, deadline=None):
    if deadline is None:
        deadline = time.monotonic() + 10

    with ExitStack() as stack:
        def acquire():
            timeout = max(0, min(5, deadline - time.monotonic()))
            return stack.enter_context(pool.checkout(timeout=timeout))

        # A session can close before attachment. Retry NOT_FOUND only during checkout.
        session = wait_for("query session", acquire, deadline=deadline, retry_on=(*SESSION_ERRORS, ydb.NotFound))
        yield session


def _describe(driver, stub, method, request, result):
    response = driver(request, stub, method, settings=ydb.BaseRequestSettings().with_timeout(5))
    operation = response.operation
    ydb.issues._process_response(operation)
    if not operation.ready or not operation.result.Unpack(result):
        raise AssertionError(f"Unexpected {method} response: {operation}")
    return result


def describe_table(driver, path):
    return _describe(driver, ydb_table_v1_pb2_grpc.TableServiceStub, "DescribeTable",
                     ydb_table_pb2.DescribeTableRequest(path=path), ydb_table_pb2.DescribeTableResult())


def replication_connection_string(source_endpoint, source_database):
    endpoint = source_endpoint.rstrip("/")
    if "://" not in endpoint:
        endpoint = f"grpc://{endpoint}"
    return f"{endpoint}/?database={source_database}"


def create_replication(pool, path, source_endpoint, source_database, tables, *, consistency="ROW", switchover=False):
    connection = replication_connection_string(source_endpoint, source_database)
    mappings = ", ".join(f"`{src}` AS `{dst}`" for src, dst in tables)
    bootstrap = "BOOTSTRAP = 'SWITCHOVER'" if switchover else "INITIAL_SCAN = TRUE"
    pool.execute_with_retries(f"""
        CREATE ASYNC REPLICATION `{path}` FOR {mappings} WITH (
            CONNECTION_STRING = '{connection}',
            CONSISTENCY_LEVEL = '{consistency}', {bootstrap}
        )
    """)


@dataclass(frozen=True)
class Checksum:
    algorithm: str
    count: int
    hash: str


def _parse_checksum(result, algorithm):
    row, = result.rows
    digest = row["hash"].decode("ascii")
    if (row["version"] != 1 or row["algorithm"] != algorithm
            or not re.fullmatch(f"[0-9A-F]{{{HASH_LENGTHS[algorithm]}}}", digest)):
        raise AssertionError(f"Invalid {algorithm} checksum: {row}")
    return Checksum(algorithm, row["count"], digest)


def checksum(pool, path, algorithm="CityHash64"):
    result, = pool.execute_with_retries(
        f"CHECKSUM TABLE `{path}` WITH (ALGORITHM = '{algorithm}')",
        settings=ydb.BaseRequestSettings().with_timeout(TIMEOUT),
    )
    return _parse_checksum(result, algorithm)


def source_snapshot(result):
    return result.source_snapshot.plan_step, result.source_snapshot.tx_id


def attempt_changed(previous, status):
    # Older comparisons can finish late and change history without advancing the latest attempt.
    if status.status != StatusIds.SUCCESS:
        return status.status != previous.status or status.finished_at != previous.finished_at
    if not status.last_results:
        raise AssertionError(f"Missing comparison: {status}")
    if not previous.last_results:
        return True
    before = source_snapshot(previous.last_results[0])
    after = source_snapshot(status.last_results[0])
    if after < before:
        raise AssertionError(f"Stale comparison: {status}")
    return after > before


def validate_comparison(result, algorithm, *, matches=True):
    if (result.matches != matches or (result.source == result.destination) != matches
            or result.algorithm != algorithm or algorithm not in HASH_LENGTHS or not result.source_snapshot.plan_step
            or not re.fullmatch(f"[0-9A-F]{{{HASH_LENGTHS[algorithm]}}}", result.source.hash)
            or not result.destination_snapshot.plan_step or not result.HasField("finished_at")):
        raise AssertionError(f"Unexpected {algorithm} comparison: {result}")


class ReplicationTarget:
    def __init__(self, destination_driver, replication, source, destination):
        self.driver = destination_driver
        self.replication = replication
        self.source = source
        self.destination = destination
        self.feed = None

    def describe(self, *, require_running=True):
        description = _describe(
            self.driver, ydb_replication_v1_pb2_grpc.ReplicationServiceStub, "DescribeReplication",
            ydb_replication_pb2.DescribeReplicationRequest(path=self.replication),
            ydb_replication_pb2.DescribeReplicationResult(),
        )
        if require_running and description.WhichOneof("state") != "running":
            raise AssertionError(f"Replication {self.replication} stopped: {description}")
        return description

    def item(self, description):
        return next((item for item in description.items if item.source_path == self.source
                     and item.destination_path == self.destination), None)

    def wait_ready(self, source_driver):
        def has_feed(description):
            item = self.item(description)
            return item is not None and item.source_changefeed_name

        desc = wait_for(f"replication of {self.source}", self.describe, has_feed, allow_missing=True)
        self.feed = self.item(desc).source_changefeed_name
        wait_for(f"enabled changefeed {self.source}/{self.feed}",
                 lambda: describe_table(source_driver, self.source),
                 lambda table: any(feed.name == self.feed and feed.state == ydb_table_pb2.ChangefeedDescription.STATE_ENABLED
                                   for feed in table.changefeeds))
        wait_for(self.destination, lambda: describe_table(self.driver, self.destination), bool, allow_missing=True)

    def status(self, *, deadline=None):
        desc = wait_for(self.replication, self.describe, deadline=deadline)
        item = self.item(desc)
        if item is None or item.source_changefeed_name != self.feed:
            raise AssertionError(f"Replication target changed for {self.source}: {desc}")
        return item.checksum_status

    def publish_checksum(self, session, algorithm, *, timeout=TIMEOUT):
        if not self.feed:
            raise RuntimeError("Wait for the replication changefeed before publishing")
        # Send once on an acquired session. Retrying the query could create a second checkpoint.
        parts = session.execute(
            f"CHECKSUM TABLE `{self.source}` WITH (ALGORITHM = '{algorithm}', PUBLISH_TO_CHANGEFEEDS = ('{self.feed}'))",
            settings=ydb.BaseRequestSettings().with_timeout(timeout),
        )
        result, = ydb.convert.aggregate_result_sets_by_index(parts)
        return _parse_checksum(result, algorithm)

    def wait_attempt(self, previous, *, deadline=None):
        # A pending attempt can still show the last completed comparison.
        def finished(desc):
            item = self.item(desc)
            if item is None or item.source_changefeed_name != self.feed:
                raise AssertionError(f"Replication target changed for {self.source}: {desc}")
            status = item.checksum_status
            if status.status == StatusIds.STATUS_CODE_UNSPECIFIED or not attempt_changed(previous, status):
                return False
            if not status.HasField("finished_at"):
                raise AssertionError(f"Missing completion time: {desc}")
            return True

        desc = wait_for(f"new checksum for {self.source}", self.describe, finished, deadline=deadline)
        return self.item(desc).checksum_status

    def wait_comparison(self, previous, algorithm, *, matches=True, deadline=None):
        status = self.wait_attempt(previous, deadline=deadline)
        if status.status != StatusIds.SUCCESS or status.issues:
            raise AssertionError(f"Checksum failed for {self.source}: {status}")
        result = status.last_results[0]
        validate_comparison(result, algorithm, matches=matches)
        if result.finished_at != status.finished_at:
            raise AssertionError(f"Inconsistent checksum completion time for {self.source}: {status}")
        return result

    def wait_result(self, previous, published, *, matches=True, deadline=None):
        result = self.wait_comparison(previous, published.algorithm, matches=matches, deadline=deadline)
        if result.source.row_count != published.count or result.source.hash != published.hash:
            raise AssertionError(f"Unexpected source checksum for {self.source}, published {published}: {result}")
        return result

    def check(self, pool, algorithm="CityHash64", *, matches=True):
        previous = self.status()
        with checkout_session(pool) as session:
            published = self.publish_checksum(session, algorithm)
        return self.wait_result(previous, published, matches=matches)
