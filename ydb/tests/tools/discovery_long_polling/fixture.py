"""A loopback DiscoveryService with two advertised TLS endpoints and controlled snapshots."""
import asyncio
from pathlib import Path
import subprocess
import tempfile

import grpc
from ydb._grpc.common import ydb_discovery_v1_pb2_grpc as service
from ydb._grpc.common.protos import ydb_discovery_pb2 as pb, ydb_status_codes_pb2 as codes


class Fixture(service.DiscoveryServiceServicer):
    def __init__(self):
        self.enabled = True
        self.site = 0
        self.changed = asyncio.Event()
        self.temp = tempfile.TemporaryDirectory()
        self.ca = Path(self.temp.name) / "cert.pem"
        key = self.ca.with_name("key.pem")
        subprocess.run([
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
            "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost",
            "-keyout", key, "-out", self.ca,
        ], check=True, stderr=subprocess.PIPE)
        credentials = grpc.ssl_server_credentials([(key.read_bytes(), self.ca.read_bytes())])
        self.server = grpc.aio.server(options=[
            ("grpc.http2.min_ping_interval_without_data_ms", 5000),
            ("grpc.http2.max_ping_strikes", 0),
        ])
        service.add_DiscoveryServiceServicer_to_server(self, self.server)
        self.ports = [self.server.add_secure_port("127.0.0.1:0", credentials) for _ in range(3)]
        self.address = f"127.0.0.1:{self.ports[0]}"

    def change(self, action):
        if action == "switch":
            self.site ^= 1
        else:
            self.enabled = action == "on"
        self.changed.set()
        self.changed = asyncio.Event()

    @property
    def snapshot(self):
        return [b"site-A", b"site-B"][self.site] if self.enabled else b""

    async def ListEndpoints(self, request, context):
        if request.database != "/local":
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "Expected /local")
        while self.enabled and request.snapshot_hash == self.snapshot:
            await self.changed.wait()
        result = pb.ListEndpointsResult(snapshot_hash=self.snapshot, self_location="local")
        result.endpoints.add(address="127.0.0.1", port=self.ports[self.site + 1],
                             node_id=self.site + 1, ssl=True, location="local")
        response = pb.ListEndpointsResponse()
        response.operation.ready = True
        response.operation.status = codes.StatusIds.SUCCESS
        response.operation.result.Pack(result)
        return response

    async def close(self):
        await self.server.stop(None)
        self.temp.cleanup()
