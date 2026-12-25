"""Exercise a reproducible mix of random and fixed tables with idx_test stress."""

import json
import logging
import os
import random
import shlex
import subprocess
import tempfile
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Optional

import ydb
from library.python import resource

from ydb.tests.stress.common.common import (
    _WORKER_SHUTDOWN_TIMEOUT, WorkloadBase, drop_table_if_exists, idempotent_ddl_retry_settings,
)
from ydb.tests.stress.oltp_workload.workload.type.secondary_index_schema import (
    DEFAULT_ONLINE_PROBABILITY, generate_table, schema_schedule,
)

logger = logging.getLogger(__name__)

# Stability allows 180s beyond the workload duration. Leave room for the 90s
# worker join, directory cleanup and driver shutdown.
_DROP_TIMEOUT = 60

# Dedicated exit codes from ydb/tests/tools/idx_test/main.cpp.
_CHECKER_ERRORS = {3: "IndexMismatch", 4: "CheckerReadFailed"}


@dataclass
class WorkloadConfig:
    tables_inflight: int = 8
    workers_per_table: int = 1
    transactions_per_table: int = 512
    idx_test_path: Optional[str] = None
    timeout_seconds: int = 600
    online_probability: float = DEFAULT_ONLINE_PROBABILITY
    disable_unique: bool = False
    enable_column_expressions: bool = False

    def __post_init__(self):
        if min(self.tables_inflight, self.workers_per_table, self.transactions_per_table) < 1:
            raise ValueError("Secondary index table, worker and transaction counts must be positive")
        if self.timeout_seconds <= 0:
            raise ValueError("idx_test timeout must be positive")
        if not 0 <= self.online_probability <= 1:
            raise ValueError("--idx-online-probability must be between 0 and 1 inclusive")


@contextmanager
def _idx_test_binary(path):
    if path:
        yield path
        return
    # Unpack once per workload, only when this workload is enabled.
    with tempfile.TemporaryDirectory(dir=".", prefix="secondary_index_") as tmp:
        binary = Path(tmp).resolve() / "idx_test"
        data = resource.find("idx_test")
        if data is None:
            raise FileNotFoundError("idx_test is not bundled, specify idx_test_path")
        binary.write_bytes(data)
        del data
        binary.chmod(0o700)
        yield binary


def _run_process(command, stop, stop_file, log, timeout, on_started):
    # A file keeps verbose checker diagnostics from filling a pipe while we wait.
    with subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT) as process:
        try:
            on_started()
            logger.info("Started idx_test pid=%d", process.pid)
            deadline = time.monotonic() + timeout
            while process.poll() is None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise subprocess.TimeoutExpired(command, timeout)
                if stop.wait(min(remaining, 0.2)):
                    # A marker also works if stop arrives before idx_test finishes startup.
                    # Reserve time for terminate/kill and joining the table threads.
                    stop_file.touch()
                    grace = min(_WORKER_SHUTDOWN_TIMEOUT - 10, deadline - time.monotonic())
                    return process.wait(timeout=max(0, grace))
            return process.returncode
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


class WorkloadSecondaryIndex(WorkloadBase):
    def __init__(self, client, prefix, stop, config=None, seed=None):
        super().__init__(client, prefix, "secondary_index", stop)
        self.config = config or WorkloadConfig()
        self.seed = seed if seed is not None else random.getrandbits(64)
        self.stats = Counter()
        self.schema_runs = Counter()
        self._committed_total = 0
        self._stats_lock = threading.Lock()
        self._pending_drops = set()

    def get_stat(self):
        with self._stats_lock:
            return f"seed={self.seed} schema_runs={dict(self.schema_runs)} {dict(self.stats)}"

    def get_summary(self):
        with self._stats_lock:
            return (
                f"Secondary index summary: tables checked={self.stats['tables']}, "
                f"SUCCESS transactions={self._committed_total}"
            )

    def _record_start(self, schema):
        # Successful Popen counts as a launch even if the checker subsequently fails.
        with self._stats_lock:
            self.schema_runs[schema] += 1

    def drop_remaining_tables(self):
        # Called only after all table threads have joined. Keep the final batch
        # parallel and out of the owner's unbounded recursive DROP retries.
        if not self._pending_drops:
            return
        # Reserve one second for SDK backoff across the three attempts.
        deadline = time.monotonic() + _DROP_TIMEOUT - 1
        retries = ydb.RetrySettings(max_retries=2, backoff_slot_duration=0.1, idempotent=True)

        def settings():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Secondary index cleanup deadline reached")
            return ydb.BaseRequestSettings().with_timeout(remaining)

        def drop_once(path):
            # Table API lets us bound each RPC, including session creation.
            # Query Service has a separate timeout for attaching a new session.
            session = self.client.driver.table_client.session().create(settings=settings())
            try:
                # Either CREATE or a previous DROP may have had an uncertain outcome.
                drop_table_if_exists(path, lambda sql: session.execute_scheme(sql, settings=settings()))
            finally:
                try:
                    session.delete(settings=settings())
                except (ydb.Error, TimeoutError):
                    logger.warning("Cannot close cleanup session for %s", path, exc_info=True)

        def drop(path):
            operation = partial(ydb.retry_operation_sync, drop_once, retries, path)
            collector = getattr(self.client, "metrics_collector", None)
            if collector is None:
                operation()
            else:
                collector.wrap_call(operation, "drop_table", __name__)

        with ThreadPoolExecutor(max_workers=len(self._pending_drops)) as pool:
            list(pool.map(drop, self._pending_drops))
        self._pending_drops.clear()

    def table_seeds(self, table_name):
        # Derive both seeds from the name so scheduling cannot change the workload.
        rng = random.Random(f"{self.seed}/{table_name}")
        return rng.getrandbits(64), rng.getrandbits(64)

    def _record_report(self, path, table, dml_seed, counters, *, checked=True):
        if counters.pop("seed") != dml_seed:
            raise ValueError(f"Unexpected idx_test seed for {path}")
        if (any(type(value) is not int or value < 0 for value in counters.values())
                or counters["successful_dml"] > counters["dml"]):
            raise ValueError(f"Invalid idx_test counters for {path}")
        stopped = counters.get("stopped_early", 0)
        if stopped and (stopped != 1 or not self.is_stop_requested()):
            raise ValueError(f"Unexpected early stop for {path}")
        total = counters["committed"] + counters["key_conflicts"]
        requested = self.config.transactions_per_table
        attempts = counters["attempts"]
        if attempts != total or total > requested or (total < requested and not stopped):
            raise ValueError(
                f"Unexpected idx_test transaction count for {path}: "
                f"attempts={attempts}, commits and conflicts={total}, requested={requested}, stopped={stopped}"
            )
        # The checker sees the actual schema. Compare it with the requested
        # schema too, so a missing index cannot silently reduce coverage.
        initial = counters["initial_sync_indexes"]
        if initial != len(table.indexes):
            raise ValueError(f"{path}: expected {len(table.indexes)} initial indexes, found {initial}")
        built = counters["built_indexes"]
        rejected = counters["rejected_unique_builds"]
        # Only the UNIQUE build can be rejected, the ordinary build must succeed.
        expected = {(0, 0)}
        if table.online:
            expected = {(1, 0)} if self.config.disable_unique else {(2, 0), (1, 1)}
            if stopped:
                # The ordinary index is built first, so either build may still be pending.
                expected.update(((0, 0), (1, 0)))
        if (built, rejected) not in expected:
            raise ValueError(f"{path}: online={table.online}, built={built}, rejected={rejected}")

        with self._stats_lock:
            # idx_test writes the commit count before running the checker.
            self._committed_total += counters["committed"]
            if checked:
                self.stats.update(table.coverage())
                self.stats.update(counters)

        # Keep retries separate so idx_test_transaction matches the workload limit.
        collector = getattr(self.client, "metrics_collector", None)
        if collector is not None:
            for operation, count, error in (
                ("idx_test_transaction", counters["committed"], None),
                ("idx_test_transaction", counters["key_conflicts"], "KeyConflict"),
                ("idx_test_transaction_retry", counters["aborted_attempts"], "Aborted"),
                ("idx_test_transaction_retry", counters.get("unknown_commit_attempts", 0), "UnknownCommit"),
                ("idx_test_dml", counters["successful_dml"], None),
                ("idx_test_dml", counters["dml"] - counters["successful_dml"], "FailedDml"),
            ):
                collector.record_query(operation, error is None, error, __name__, count=count)

    def _record_failure_metrics(self, path, table, dml_seed, report, *, exit_code: Optional[int]):
        collector = getattr(self.client, "metrics_collector", None)
        operation = "idx_test_process"
        error = "TimeoutExpired" if exit_code is None else "ProcessFailed"
        try:
            if exit_code in _CHECKER_ERRORS:
                operation, error = "idx_test_checker", _CHECKER_ERRORS[exit_code]
            if report.is_file():
                self._record_report(path, table, dml_seed, json.loads(report.read_text()), checked=False)
                # Generic failures and older binaries have no dedicated exit code.
                if exit_code == 1:
                    operation, error = "idx_test_checker", "CheckerFailed"
        except Exception:
            logger.exception("Cannot read idx_test failure report for %s", path)
        if collector is None:
            return
        try:
            collector.record_query(operation, False, error, __name__)
        except Exception:
            # Metrics must not mask the original process failure.
            logger.exception("Cannot collect idx_test failure metrics for %s", path)

    def run_for_table(self, table_name, binary, fixed_schema=None, *, keep_table=False):
        if self.is_stop_requested():
            return
        schema_seed, dml_seed = self.table_seeds(table_name)
        # Randomize the physical name only after deriving the reproducible seeds.
        table_name = f"{table_name}_{uuid.uuid4().hex}"
        table = generate_table(
            schema_seed, fixed_schema, online_probability=self.config.online_probability,
            disable_unique=self.config.disable_unique, enable_column_expressions=self.config.enable_column_expressions,
        )
        schema = fixed_schema or "random"
        path = self.get_table_path(table_name)
        ddl = table.create_sql(path)
        with tempfile.TemporaryDirectory(prefix="idx_test_") as tmp:
            report = Path(tmp) / "report.json"
            stop_file = Path(tmp) / "stop"
            log = Path(tmp) / "idx_test.log"
            # Only persistent workload arguments belong in the replay commands.
            command = [
                "-e", self.client.endpoint,
                "-d", self.client.database, "-p", self.table_prefix, "-t", table_name,
                "--infly", str(self.config.workers_per_table),
                "--rows", str(self.config.transactions_per_table),
                "--seed", str(dml_seed),
            ]
            if self.config.enable_column_expressions:
                command.append("--column-expressions")
            if table.online:
                command.extend(["--online-indexes", "1"])
                if not self.config.disable_unique:
                    command.extend(["--online-unique-indexes", "1"])
            command.append("stress")
            logger.info("Starting %s schema=%s schema_seed=%d dml_seed=%d", path, schema, schema_seed, dml_seed)
            try:
                with self._stats_lock:
                    self._pending_drops.add(path)
                self.client.query(ddl, is_ddl=True, retry_settings=idempotent_ddl_retry_settings())
                if self.is_stop_requested():
                    return
                try:
                    with log.open("wb") as output:
                        args = [
                            str(binary), "--subprocess", str(os.getpid()),
                            "--json", str(report), "--stop-file", str(stop_file), *command,
                        ]
                        code = _run_process(args, self.stop, stop_file, output, self.config.timeout_seconds,
                                            partial(self._record_start, schema))
                except subprocess.TimeoutExpired:
                    self._record_failure_metrics(path, table, dml_seed, report, exit_code=None)
                    raise
                if code:
                    self._record_failure_metrics(path, table, dml_seed, report, exit_code=code)
                    raise RuntimeError(f"idx_test exited with code {code} for {path}")
                self._record_report(path, table, dml_seed, json.loads(report.read_text()))
                # On failure or shutdown the owner cleans up after all workers join.
                # A slow or failing DROP must not delay propagation of a checker error.
                if not keep_table and not self.is_stop_requested():
                    self.client.drop_table(path)
                    with self._stats_lock:
                        self._pending_drops.remove(path)
                return path
            except Exception:
                # Stability filters physical lines by severity and shows the last
                # ten by default. Keep the failure and replay steps together at the end.
                if log.exists():
                    try:
                        output = log.read_text(errors="replace")
                        progress, marker, failure = output.partition("Test failed:")
                        if marker:
                            logger.error("idx_test output for %s:\n%s", path, progress)
                            output = marker + failure
                        logger.error("idx_test for %s: %s", path, " | ".join(output.splitlines()))
                    except OSError:
                        logger.exception("Cannot read idx_test output for %s", path)
                # The bundled executable disappears with the workload's temp directory.
                replay = str(self.config.idx_test_path or "idx_test")
                logger.error("Failed %s schema=%s schema_seed=%d dml_seed=%d", path, schema, schema_seed, dml_seed)
                logger.error("Table DDL for %s: %s", path, " ".join(line.strip() for line in ddl.splitlines()))
                logger.error("Print generated queries for %s: %s", path, shlex.join([replay, "--print-queries", *command]))
                logger.error("Run stress for %s: %s", path, shlex.join([replay, *command]))
                raise

    def _loop(self):
        with _idx_test_binary(self.config.idx_test_path) as binary:
            iteration = 0
            schemas = schema_schedule(self.seed)
            while not self.is_stop_requested():
                threads = []
                try:
                    for i in range(self.config.tables_inflight):
                        if self.is_stop_requested():
                            break
                        name = f"test_{iteration}_{i}"
                        thread = threading.Thread(
                            target=self.run_with_fatal_handler,
                            args=(partial(self.run_for_table, name, binary, next(schemas)),),
                            name=name,
                        )
                        thread.start()
                        threads.append(thread)
                except Exception:
                    self.stop.set()
                    raise
                finally:
                    # Keep the executable and schema alive even after a partial launch.
                    for thread in threads:
                        thread.join()
                iteration += 1
                logger.info("Secondary index iteration %d finished: %s", iteration, self.get_stat())

    def get_workload_thread_funcs(self):
        return [self._loop]
