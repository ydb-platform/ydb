from contextlib import contextmanager
import json
import os
from threading import Thread
import time
import uuid
from urllib.parse import urlsplit

import boto3
import grpc
from library.python.port_manager import PortManager

from ydb.public.api.grpc import ydb_export_v1_pb2_grpc, ydb_import_v1_pb2_grpc, ydb_operation_v1_pb2_grpc
from ydb.public.api.protos import ydb_export_pb2, ydb_import_pb2, ydb_operation_pb2, ydb_status_codes_pb2
from ydb.tests.library.common.s3_upload_proxy import S3UploadProxy

SUCCESS = ydb_status_codes_pb2.StatusIds.SUCCESS
CANCELLED = ydb_status_codes_pb2.StatusIds.CANCELLED


def checksum_metadata(row):
    hash_value = row["hash"]
    if isinstance(hash_value, bytes):
        hash_value = hash_value.decode("ascii")
    return {
        "version": row["version"],
        "algorithm": row["algorithm"],
        "count": str(row["count"]),
        "hash": hash_value,
    }


class BackupStorage:
    def __init__(
        self, kind, directory, channel, database, *,
        s3_endpoint=None, s3_bucket=None, s3_access_key=None, s3_secret_key=None,
    ):
        self.kind = kind
        self.directory = directory
        self.metadata = (("x-ydb-database", database),)
        self.exporter = ydb_export_v1_pb2_grpc.ExportServiceStub(channel)
        self.importer = ydb_import_v1_pb2_grpc.ImportServiceStub(channel)
        self.operations = ydb_operation_v1_pb2_grpc.OperationServiceStub(channel)
        if kind == "s3":
            self.endpoint = s3_endpoint if s3_endpoint is not None else os.environ["S3_ENDPOINT"]
            self.bucket = s3_bucket if s3_bucket is not None else f"backup-table-checksum-{uuid.uuid4().hex}"
            self.access_key = s3_access_key if s3_access_key is not None else "minio"
            self.secret_key = s3_secret_key if s3_secret_key is not None else "minio123"
            self.s3 = boto3.client(
                "s3", endpoint_url=self.endpoint, aws_access_key_id=self.access_key, aws_secret_access_key=self.secret_key
            )
            if s3_bucket is None:
                self.s3.create_bucket(Bucket=self.bucket)

    def get_operation(self, operation_id, *, timeout=60):
        return self.operations.GetOperation(
            ydb_operation_pb2.GetOperationRequest(id=operation_id), metadata=self.metadata, timeout=timeout
        ).operation

    def _poll_operation(self, operation_id, previous_operation):
        try:
            result = self.get_operation(operation_id)
        except grpc.RpcError as error:
            if error.code() not in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
                raise
            return previous_operation
        if result.status == ydb_status_codes_pb2.StatusIds.UNAVAILABLE:
            return previous_operation
        return result

    def wait(self, response, expected=SUCCESS, issue=None):
        operation = response.operation
        operation_id = operation.id
        deadline = time.monotonic() + 300
        while not operation.ready and time.monotonic() < deadline:
            time.sleep(0.2)
            operation = self._poll_operation(operation_id, operation)
        assert operation.ready, f"Backup operation did not finish: {operation_id}"
        assert operation.status == expected, str(operation.issues)
        if issue is not None:
            assert issue in str(operation.issues)
        return operation

    def s3_settings(self):
        endpoint = urlsplit(self.endpoint)
        return dict(
            endpoint=endpoint.netloc,
            scheme=(
                ydb_export_pb2.ExportToS3Settings.HTTPS
                if endpoint.scheme == "https"
                else ydb_export_pb2.ExportToS3Settings.HTTP
            ),
            bucket=self.bucket,
            access_key=self.access_key,
            secret_key=self.secret_key,
        )

    def wait_for_transfer(self, response):
        operation = response.operation
        operation_id = operation.id
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            assert not operation.ready, str(operation.issues)
            metadata = ydb_export_pb2.ExportToS3Metadata()
            operation.metadata.Unpack(metadata)
            if metadata.progress == ydb_export_pb2.ExportProgress.PROGRESS_TRANSFER_DATA:
                return
            time.sleep(0.2)
            operation = self._poll_operation(operation_id, operation)
        raise AssertionError("Export did not finish creating its table copy")

    def start_export(self, items, endpoint=None, data_format="csv", include_index_data=False):
        if self.kind == "fs":
            assert data_format == "csv", "ExportToFs has no Parquet format setting"
            request = ydb_export_pb2.ExportToFsRequest()
            request.settings.base_path = str(self.directory)
            request.settings.include_index_data = include_index_data
            for source, prefix in items:
                request.settings.items.add(source_path=source, destination_path=prefix)
            response = self.exporter.ExportToFs(request, metadata=self.metadata, timeout=60)
        else:
            request = ydb_export_pb2.ExportToS3Request()
            request.settings.CopyFrom(ydb_export_pb2.ExportToS3Settings(**self.s3_settings()))
            if endpoint is not None:
                request.settings.endpoint = endpoint
            request.settings.include_index_data = include_index_data
            if data_format == "parquet":
                request.settings.parquet.row_group_size = 64
            for source, prefix in items:
                request.settings.items.add(source_path=source, destination_prefix=prefix)
            response = self.exporter.ExportToS3(request, metadata=self.metadata, timeout=60)
        return response

    def export(self, source, data_format="csv"):
        return self.wait(self.start_export([(source, "table")], data_format=data_format))

    @contextmanager
    def pause_uploads(self):
        assert self.kind == "s3"
        with PortManager() as ports:
            port = ports.get_port()
            with S3UploadProxy(port, paused=True) as proxy:
                server = Thread(target=proxy.serve_forever, daemon=True)
                server.start()
                try:
                    yield proxy, f"127.0.0.1:{port}"
                finally:
                    proxy.release.set()
                    proxy.shutdown()
                    server.join(timeout=60)

    def start_import(self, destination, skip=False, prefix="table", index_population_mode=None):
        if self.kind == "fs":
            request = ydb_import_pb2.ImportFromFsRequest()
            request.settings.base_path = str(self.directory)
            request.settings.skip_checksum_validation = skip
            if index_population_mode is not None:
                request.settings.index_population_mode = index_population_mode
            request.settings.items.add(source_path=prefix, destination_path=destination)
            response = self.importer.ImportFromFs(request, metadata=self.metadata, timeout=60)
        else:
            request = ydb_import_pb2.ImportFromS3Request()
            request.settings.CopyFrom(ydb_import_pb2.ImportFromS3Settings(**self.s3_settings()))
            request.settings.skip_checksum_validation = skip
            if index_population_mode is not None:
                request.settings.index_population_mode = index_population_mode
            request.settings.items.add(source_prefix=prefix, destination_path=destination)
            response = self.importer.ImportFromS3(request, metadata=self.metadata, timeout=60)
        return response

    def restore(
        self, destination, skip=False, expected=SUCCESS, prefix="table", issue="table checksum mismatch",
        index_population_mode=None,
    ):
        response = self.start_import(destination, skip, prefix, index_population_mode)
        return self.wait(response, expected, issue if expected == CANCELLED else None)

    def read(self, name, prefix="table"):
        if self.kind == "fs":
            return (self.directory / prefix / name).read_bytes()
        return self.s3.get_object(Bucket=self.bucket, Key=f"{prefix}/{name}")["Body"].read()

    def read_table_checksum(self, prefix="table"):
        if not json.loads(self.read("metadata.json", prefix)).get("table_checksum_enabled"):
            return None
        return json.loads(self.read("table_checksum.json", prefix))

    def write(self, name, content, prefix="table"):
        if self.kind == "fs":
            (self.directory / prefix / name).write_bytes(content)
        else:
            self.s3.put_object(Bucket=self.bucket, Key=f"{prefix}/{name}", Body=content)
