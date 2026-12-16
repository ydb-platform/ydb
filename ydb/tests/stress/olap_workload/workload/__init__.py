# -*- coding: utf-8 -*-
import ydb
import threading

from ydb.tests.stress.common.common import run_thread_workloads
from ydb.tests.stress.common.instrumented_client import InstrumentedYdbClient
from ydb.tests.stress.common.instrumented_pools import extended_retries_enabled, extended_retry_settings

from ydb.tests.stress.olap_workload.workload.type.tables_create_drop import WorkloadTablesCreateDrop
from ydb.tests.stress.olap_workload.workload.type.insert_delete import WorkloadInsertDelete
from ydb.tests.stress.olap_workload.workload.type.transactions import WorkloadTransactions
from ydb.tests.stress.olap_workload.workload.type.rename_tables import WorkloadRenameTables
from ydb.tests.stress.olap_workload.workload.type.encodings import WorkloadEncodings


class OlapClient(InstrumentedYdbClient):
    def __init__(self, endpoint, database):
        super().__init__(endpoint, database, use_query_service=True)
        settings = extended_retry_settings if extended_retries_enabled() else ydb.RetrySettings
        self._idempotent_retries = settings(idempotent=True)

    def idempotent_query(self, statement, *, parameters=None, log_error=True):
        """Only for DML safe to replay after an unknown commit outcome."""
        return self.query(
            statement, is_ddl=False, parameters=parameters, log_error=log_error,
            retry_settings=self._idempotent_retries,
        )


class WorkloadRunner:
    def __init__(self, client, path, duration, allow_nullables_in_pk, enable_create_drop=False):
        self.client = client
        self.name = path
        self.tables_prefix = "/".join([self.client.database, self.name])
        self.duration = duration
        self.enable_create_drop = enable_create_drop
        self.allow_nullables_in_pk = allow_nullables_in_pk
        ydb.interceptor.monkey_patch_event_handler()

    def __enter__(self):
        self._cleanup()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self._cleanup()

    def _cleanup(self):
        print(f"Cleaning up {self.tables_prefix}...")
        deleted = self.client.remove_recursively(self.tables_prefix)
        print(f"Cleaning up {self.tables_prefix}... done, {deleted} tables deleted")

    def run(self):
        stop = threading.Event()
        workloads = [
            WorkloadInsertDelete(self.client, self.name, stop),
            WorkloadTransactions(self.client, self.name, stop),
            WorkloadRenameTables(self.client, self.name, stop, 10),
            WorkloadEncodings(self.client, self.name, stop),
        ]
        if self.enable_create_drop:
            workloads.append(WorkloadTablesCreateDrop(self.client, self.name, stop, self.allow_nullables_in_pk))
        run_thread_workloads(workloads, stop, self.duration)
