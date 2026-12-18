from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import json
import shutil
import sys
from threading import Event
import time
import uuid

import grpc
from botocore.exceptions import ClientError

from ydb import StatusCode
from ydb.operation import OperationClient
from ydb.settings import BaseRequestSettings
from ydb.tests.library.backup import BackupStorage, checksum_metadata


def redact_s3_settings(message, options):
    for value in sorted(filter(None, options.values()), key=len, reverse=True):
        message = message.replace(value, "<redacted>")
    return message


@dataclass
class BackupAttempt:
    prefix: str
    destination: str
    import_attempted: bool = False
    operation_ids: list[str] = field(default_factory=list)
    operation_pending: bool = False
    pending_operation_id: str = ""

    def start_operation(self, call):
        self.operation_pending = True
        self.pending_operation_id = ""
        response = call()
        operation = response.operation
        self.operation_pending = not operation.ready
        self.pending_operation_id = operation.id
        if operation.id:
            self.operation_ids.append(operation.id)
        return response


class WorkloadRunner:
    def __init__(self, client, endpoint, duration, storage, output_dir, fs_path, s3_options):
        self.client = client
        self.endpoint = endpoint.removeprefix("grpc://")
        self.duration = duration
        self.storage = storage
        self.s3_options = s3_options
        self.run_id = f"checksum_{uuid.uuid4().hex}"
        self.source = f"{client.database.rstrip('/')}/{self.run_id}_source"
        self.artifacts = output_dir / self.run_id
        self.fs_directory = fs_path / f"{self.run_id}_fs" if storage == "fs" else None
        self.stop = Event()
        self.write_during_export = Event()
        self.operations = OperationClient(client.driver)
        self.attempts = [None] * 3

    def run(self):
        print(f"Checksum source: {self.source}, diagnostics: {self.artifacts}")
        if self.fs_directory is not None:
            self.fs_directory.mkdir(parents=True)
        with grpc.insecure_channel(self.endpoint) as channel:
            backup = BackupStorage(self.storage, self.fs_directory, channel, self.client.database, **self.s3_options)
            if self.storage == "s3":
                bucket = "<configured bucket>" if self.s3_options["s3_bucket"] else backup.bucket
                location = f"s3://{bucket}/{self.run_id}/"
                if self.s3_options["s3_bucket"] is not None:
                    backup.s3.head_bucket(Bucket=backup.bucket)
            else:
                location = self.fs_directory
            print(f"Checksum backups: {location}")
            try:
                completed = self._run_workers(backup)
                self._drop_table(self.source, "drop_source")
                self._remove_empty_storage(backup)
            except BaseException:
                print(f"Checksum failure diagnostics: {self.artifacts}, backup location: {location}", file=sys.stderr)
                self._cleanup_failed_attempts(backup)
                raise

        print(f"Completed checksum backup and restore cycles per worker: {completed}")

    def _run_workers(self, backup):
        # A final export and import can finish after the workload deadline.
        expiration = datetime.now(timezone.utc) + timedelta(seconds=self.duration, hours=1)
        expire_at = f'Timestamp("{expiration:%Y-%m-%dT%H:%M:%SZ}")'
        self.client.query(
            f"CREATE TABLE `{self.source}` (key Uint64 NOT NULL, value Utf8, expire_at Timestamp, PRIMARY KEY (key)) "
            'WITH (PARTITION_AT_KEYS = (256ul, 512ul, 768ul), TTL = Interval("PT0S") ON expire_at);',
            True, operation_name="create_source",
        )
        for start in range(0, 1024, 64):
            values = ",".join(f'({key}ul, "initial_{key}"u, {expire_at})' for key in range(start, start + 64))
            self.client.query(
                f"UPSERT INTO `{self.source}` (key, value, expire_at) VALUES {values};",
                False, operation_name="seed_source",
            )
        deadline = time.monotonic() + self.duration
        with ThreadPoolExecutor(max_workers=4) as executor:
            try:
                writer = executor.submit(self._mutate, deadline, expire_at)
                workers = [
                    executor.submit(self._backup_worker, backup, worker, deadline, expire_at)
                    for worker in range(len(self.attempts))
                ]
                for future in as_completed([writer, *workers]):
                    future.result()
            finally:
                self.stop.set()

        completed = [worker.result() for worker in workers]
        assert all(count > 0 for count in completed), completed
        assert self.write_during_export.is_set(), "No source write committed while an export was in progress"
        return completed

    def _mutate(self, deadline, expire_at):
        iteration = 0
        while not self.stop.is_set() and time.monotonic() < deadline:
            first = (iteration * 16) % 1024
            values = ",".join(f'({key}ul, "version_{iteration}"u, {expire_at})' for key in range(first, first + 16))
            self.client.query(
                f"UPSERT INTO `{self.source}` (key, value, expire_at) VALUES {values}; "
                f"DELETE FROM `{self.source}` WHERE key >= {first}ul AND key < {first + 4}ul;",
                False, operation_name="mutate_source",
            )
            iteration += 1

    def _verify_concurrent_write(self, backup, operation, worker, prefix, expire_at):
        if self.write_during_export.is_set() or operation.ready or not operation.id:
            return
        # This key is outside the range used by the background writer.
        self.client.query(
            f'UPSERT INTO `{self.source}` (key, value, expire_at) VALUES ({1024 + worker}ul, "{prefix}"u, {expire_at});',
            False, operation_name="write_during_export",
        )
        try:
            current = backup.get_operation(operation.id)
        except grpc.RpcError as error:
            if error.code() not in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
                raise
            return
        if current.id == operation.id and not current.ready:
            self.write_during_export.set()

    def _backup_worker(self, backup, worker, deadline, expire_at):
        diagnostics_dir = self.artifacts / str(worker)
        if self.fs_directory is not None:
            (self.fs_directory / str(worker)).mkdir()
        completed = 0
        while not self.stop.is_set() and (completed == 0 or time.monotonic() < deadline):
            prefix = f"{worker}/iteration_{completed}"
            if self.storage == "s3":
                prefix = f"{self.run_id}/{prefix}"
            destination = f"{self.client.database.rstrip('/')}/{self.run_id}_restored_{worker}_{completed}"
            attempt = BackupAttempt(prefix, destination)
            self.attempts[worker] = attempt
            expected = None
            try:
                self._measure(lambda: self._export(backup, worker, attempt, expire_at), "export")
                expected = self._measure(lambda: self._read_checksum(backup, prefix), "read_checksum")
                self._measure(lambda: self._import(backup, prefix, attempt), "import")
                self._measure(lambda: self._compare_checksum(destination, expected), "compare_checksum")
            except Exception as error:
                self._best_effort(
                    lambda error=error: self._write_diagnostics(diagnostics_dir, attempt, prefix, expected, error),
                    f"write diagnostics in {diagnostics_dir}",
                )
                raise

            self._drop_table(destination, "drop_restored")
            attempt.import_attempted = False
            while attempt.operation_ids:
                self.operations.forget(attempt.operation_ids[-1])
                attempt.operation_ids.pop()
            self._remove_backup(backup, prefix)
            self.attempts[worker] = None
            completed += 1
        return completed

    def _drop_table(self, table, operation_name):
        self.client.query(f"DROP TABLE IF EXISTS `{table}`;", True, operation_name=operation_name)

    def _best_effort(self, action, description):
        try:
            action()
        except Exception as error:
            print(redact_s3_settings(f"Could not {description}: {error}", self.s3_options), file=sys.stderr)
            return False
        return True

    def _cleanup_failed_attempts(self, backup):
        all_archives_removed = True
        for attempt in self.attempts:
            if attempt is None:
                continue
            stopped = self._best_effort(
                lambda: self._stop_operation(backup, attempt), f"verify operations stopped for {attempt.prefix}",
            )
            if attempt.import_attempted:
                self._best_effort(
                    lambda: self._drop_table(attempt.destination, "drop_restored"),
                    f"drop restored table {attempt.destination}",
                )
            for operation_id in reversed(attempt.operation_ids):
                self._best_effort(lambda: self.operations.forget(operation_id), f"forget operation {operation_id}")
            if stopped:
                removed = self._best_effort(
                    lambda: self._remove_backup(backup, attempt.prefix), f"remove archive {attempt.prefix}",
                )
                all_archives_removed = all_archives_removed and removed
            else:
                all_archives_removed = False
                print(f"Retaining archive {attempt.prefix}", file=sys.stderr)
        self._best_effort(lambda: self._drop_table(self.source, "drop_source"), f"drop source table {self.source}")
        if all_archives_removed:
            self._best_effort(lambda: self._remove_empty_storage(backup), "remove empty backup storage")

    def _stop_operation(self, backup, attempt):
        if not attempt.operation_pending:
            return
        operation_id = attempt.pending_operation_id
        if not operation_id:
            raise RuntimeError("The start request did not return an operation ID")
        current = backup.get_operation(operation_id, timeout=5)
        if current.id == operation_id and current.ready and current.status != StatusCode.UNAVAILABLE:
            return
        self._best_effort(
            lambda: self.operations.cancel(operation_id, BaseRequestSettings().with_timeout(5)),
            f"cancel operation {operation_id}",
        )
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            current = backup.get_operation(operation_id, timeout=5)
            if current.id == operation_id and current.ready and current.status != StatusCode.UNAVAILABLE:
                return
            time.sleep(0.2)
        raise RuntimeError(f"Operation {operation_id} did not reach a terminal state")

    def _measure(self, call, operation):
        return self.client.metrics_collector.wrap_call(call, operation, self.client.full_name)

    def _export(self, backup, worker, attempt, expire_at):
        export = attempt.start_operation(lambda: backup.start_export([(self.source, attempt.prefix)]))
        self._verify_concurrent_write(backup, export.operation, worker, attempt.prefix, expire_at)
        backup.wait(export)
        attempt.operation_pending = False

    @staticmethod
    def _read_checksum(backup, prefix):
        expected = backup.read_table_checksum(prefix)
        assert expected is not None and set(expected) == {"version", "algorithm", "count", "hash"}, expected
        return expected

    @staticmethod
    def _import(backup, prefix, attempt):
        attempt.import_attempted = True
        imported = attempt.start_operation(lambda: backup.start_import(attempt.destination, prefix=prefix))
        backup.wait(imported)
        attempt.operation_pending = False

    def _compare_checksum(self, destination, expected):
        result = self.client.query(
            f"CHECKSUM TABLE `{destination}`;", False, operation_name="checksum_table"
        )
        actual = checksum_metadata(result[0].rows[0])
        assert actual == expected, {"expected": expected, "actual": actual}

    def _write_diagnostics(self, directory, attempt, prefix, expected, error):
        diagnostics = {
            "destination": attempt.destination, "prefix": prefix, "expected": expected,
            "error": redact_s3_settings(str(error), self.s3_options),
            "operation_ids": attempt.operation_ids,
        }
        if attempt.import_attempted:
            try:
                result = self.client.query(
                    f"SELECT key, value FROM `{attempt.destination}` ORDER BY key;", False, operation_name="read_restored"
                )
                diagnostics["restored_rows"] = [(row.key, row.value) for row in result[0].rows]
            except Exception as read_error:
                diagnostics["read_error"] = redact_s3_settings(str(read_error), self.s3_options)
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "failure.json").write_text(json.dumps(diagnostics, indent=2))

    def _remove_backup(self, backup, prefix):
        if self.storage == "fs":
            directory = backup.directory / prefix
            if directory.exists():
                shutil.rmtree(directory)
            return
        object_prefix = f"{prefix}/"
        if self.s3_options["s3_bucket"] is not None:
            try:
                versioning = backup.s3.get_bucket_versioning(Bucket=backup.bucket)
            except ClientError as error:
                code = error.response.get("Error", {}).get("Code")
                if code not in (
                    "AccessDenied", "Forbidden", "403", "MethodNotAllowed", "405",
                    "NotImplemented", "UnsupportedOperation", "501",
                ):
                    raise
                print(
                    "Warning: S3 bucket versioning is unavailable. Historical versions may remain after cleanup.",
                    file=sys.stderr,
                )
                versioning = {}
            if versioning.get("Status") in ("Enabled", "Suspended"):
                pages = backup.s3.get_paginator("list_object_versions").paginate(
                    Bucket=backup.bucket, Prefix=object_prefix
                )
                versions = [
                    item
                    for page in pages
                    for kind in ("Versions", "DeleteMarkers")
                    for item in page.get(kind, [])
                ]
                for item in versions:
                    backup.s3.delete_object(Bucket=backup.bucket, Key=item["Key"], VersionId=item["VersionId"])
                return
        pages = backup.s3.get_paginator("list_objects_v2").paginate(Bucket=backup.bucket, Prefix=object_prefix)
        keys = [item["Key"] for page in pages for item in page.get("Contents", [])]
        for key in keys:
            backup.s3.delete_object(Bucket=backup.bucket, Key=key)

    def _remove_empty_storage(self, backup):
        if self.fs_directory is not None:
            for worker in range(len(self.attempts)):
                directory = self.fs_directory / str(worker)
                if directory.exists():
                    directory.rmdir()
            if self.fs_directory.exists():
                self.fs_directory.rmdir()
        elif self.s3_options["s3_bucket"] is None:
            backup.s3.delete_bucket(Bucket=backup.bucket)
