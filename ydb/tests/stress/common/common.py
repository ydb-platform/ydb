# -*- coding: utf-8 -*-
import ydb
import os
import threading
import multiprocessing
import queue
import time
import logging
from typing import Optional

from .instrumented_pools import worker_stop

ydb.interceptor.monkey_patch_event_handler()

logger = logging.getLogger(__name__)

_WORKER_SHUTDOWN_TIMEOUT = 90


class YdbClient:
    def __init__(self, endpoint, database, use_query_service=False, sessions=100):
        self.driver = ydb.Driver(endpoint=endpoint, database=database, oauth=None)
        self.database = database
        self.use_query_service = use_query_service
        self.session_pool = ydb.QuerySessionPool(self.driver, size=sessions) if use_query_service else ydb.SessionPool(self.driver, size=sessions)

    def wait_connection(self, timeout=5):
        self.driver.wait(timeout, fail_fast=True)

    def _query_with_deadline(self, statement, is_ddl, parameters, retry_settings, deadline):
        stop = worker_stop.get() or threading.Event()
        retries = retry_settings or ydb.RetrySettings()
        acquire_timeout = retries.max_session_acquire_timeout if self.use_query_service else retries.get_session_client_timeout

        def execute():
            remaining = deadline - time.monotonic()
            if remaining <= 0 or stop.is_set():
                return None
            timeout = remaining if acquire_timeout is None else min(remaining, acquire_timeout)
            with self.session_pool.checkout(timeout=timeout) as session:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or stop.is_set():
                    return None
                settings = ydb.BaseRequestSettings().with_timeout(remaining)
                if self.use_query_service:
                    stream = session.execute(statement, parameters, settings=settings)
                    return ydb.convert.aggregate_result_sets_by_index(stream)
                if is_ddl:
                    return session.execute_scheme(statement, settings=settings)
                return session.transaction().execute(statement, parameters=parameters, commit_tx=True, settings=settings)

        # Keep the SDK retry policy, but bound each attempt and backoff by the same deadline.
        for step in ydb.retry_operation_impl(execute, retries):
            if not isinstance(step, ydb.YdbRetryOperationSleepOpt):
                return step.result
            remaining = deadline - time.monotonic()
            if remaining <= 0 or stop.wait(min(step.timeout, remaining)):
                return None

    def query(self, statement, is_ddl, parameters=None, retry_settings=None, log_error=True, *, deadline=None):
        """With an absolute time.monotonic() deadline, return None on expiry or worker stop."""
        if self.use_query_service or deadline is not None:
            try:
                if deadline is not None:
                    return self._query_with_deadline(statement, is_ddl, parameters, retry_settings, deadline)
                return self.session_pool.execute_with_retries(query=statement, parameters=parameters, retry_settings=retry_settings)
            except Exception as error:
                if isinstance(error, (ydb.DeadlineExceed, ydb.SessionPoolEmpty)) and deadline is not None and time.monotonic() >= deadline:
                    return None
                if log_error:
                    logger.error(f"Error: {error} while executing query: {statement}")
                raise
        else:
            if is_ddl:
                return self.session_pool.retry_operation_sync(lambda session: session.execute_scheme(statement))
            else:
                return self.session_pool.retry_operation_sync(lambda session: session.transaction().execute(statement, parameters=parameters, commit_tx=True))

    def drop_table(self, path_to_table):
        if self.use_query_service:
            self.query(f"DROP TABLE `{path_to_table}`", True)
        else:
            self.session_pool.retry_operation_sync(lambda session: session.drop_table(path_to_table))

    def replace_index(self, table, src, dst):
        self.driver.table_client.alter_table(path=table, rename_indexes=[
            ydb.RenameIndexItem(source_name=src, destination_name=dst, replace_destination=True)
        ])

    def describe(self, path):
        try:
            return self.driver.scheme_client.describe_path(path)
        except ydb.issues.SchemeError as e:
            if "Path not found" in e.message:
                return None
            raise e

    def _remove_recursively(self, path):
        deleted = 0
        d = self.driver.scheme_client.list_directory(path)
        for entry in d.children:
            entry_path = "/".join([path, entry.name])
            if entry.is_directory():
                deleted += self._remove_recursively(entry_path)
            elif entry.is_column_table() or entry.is_table():
                self.drop_table(entry_path)
                deleted += 1
            else:
                raise f"Scheme entry {entry_path} of unexpected type"
        self.driver.scheme_client.remove_directory(path)
        return deleted

    def remove_recursively(self, path):
        d = self.describe(path)
        if d is None:
            return
        if not d.is_directory():
            raise f"{path} has unexpected type"
        return self._remove_recursively(path)

    def close(self):
        self.session_pool.stop()
        self.driver.stop()


class WorkloadBase:
    def __init__(self, client, tables_prefix, workload_name, stop):
        self.client = client
        self.table_prefix = tables_prefix + '/' + workload_name
        self.name = workload_name
        self.stop = stop
        self.workload_entities = []
        self._thread_errors = None
        self.use_multiprocessing = False

    def name(self):
        return self.name

    def get_table_path(self, table_name):
        return "/".join([self.client.database, self.table_prefix, table_name])

    def is_stop_requested(self):
        return self.stop.is_set()

    def start(self, use_multiprocessing: bool = False, *, thread_errors=None):
        self._thread_errors = thread_errors
        self.use_multiprocessing = use_multiprocessing

        if hasattr(self, '_pre_start'):
            if not self._pre_start():
                return False

        funcs = self.get_workload_thread_funcs()

        entity_factory = multiprocessing.Process if self.use_multiprocessing else threading.Thread
        for f in funcs:
            p = entity_factory(target=lambda f=f: self.run_with_fatal_handler(f))
            if thread_errors is not None and not use_multiprocessing:
                p.daemon = True
            p.start()
            self.workload_entities.append(p)

        return True

    def run_with_fatal_handler(self, f):
        if self._thread_errors is not None:
            worker_stop.set(self.stop)
        try:
            f()
        except Exception as e:
            logger.exception(f"FATAL: {e}")
            if self._thread_errors is None:
                os._exit(1)
            self._thread_errors.put(e)
            self.stop.set()

    def join(self, timeout: Optional[float] = None):
        for t in self.workload_entities:
            t.join(timeout)

    def wait_stop(self, timeout: Optional[float] = None) -> bool:
        self.join(timeout)
        if hasattr(self, '_post_stop'):
            if not self._post_stop():
                return False
        return True

    def is_alive(self) -> bool:
        return any(t.is_alive() for t in self.workload_entities)

    def terminate(self):
        if self.use_multiprocessing:
            for p in self.workload_entities:
                if p.is_alive():
                    p.terminate()


def run_thread_workloads(workloads, stop, duration):
    """Stop peers on the first worker error and let the owner clean its schema after they exit."""
    errors = queue.SimpleQueue()
    try:
        for workload in workloads:
            if stop.is_set():
                break
            workload.start(thread_errors=errors)
        started = time.monotonic()
        deadline = started + duration
        while not stop.is_set() and (remaining := deadline - time.monotonic()) > 0:
            print(f"Elapsed {int(time.monotonic() - started)} seconds, stat:")
            for workload in workloads:
                print(f"\t{workload.name}: {workload.get_stat()}")
            stop.wait(min(remaining, 10))
    finally:
        stop.set()
        shutdown_deadline = time.monotonic() + _WORKER_SHUTDOWN_TIMEOUT
        for workload in workloads:
            for thread in workload.workload_entities:
                thread.join(max(0, shutdown_deadline - time.monotonic()))
    if not errors.empty():
        raise errors.get()
    if any(workload.is_alive() for workload in workloads):
        raise TimeoutError("Stress workers did not stop before the cleanup deadline")
