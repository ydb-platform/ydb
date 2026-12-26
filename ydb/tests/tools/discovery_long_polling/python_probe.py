"""Observe only the native driver's ListEndpoints RPCs, including its retry decisions."""
import asyncio
import base64
import itertools
import os
from pathlib import Path
import sys

import grpc
import ydb
import ydb.aio
from ydb import _apis

ids = itertools.count(1)


def emit(seq, kind, message):
    data = base64.b64encode(message.SerializeToString()).decode()
    print("LP", seq, kind, data, flush=True)


class ObserveCall:
    def __init__(self, original):
        self.original = original

    def with_call(self, request, *args, **kwargs):
        seq = next(ids)
        emit(seq, "send", request)
        try:
            response, call = self.original.with_call(request, *args, **kwargs)
        except grpc.RpcError as exc:
            print("LP", seq, "error", exc.code().value[0], flush=True)
            raise
        emit(seq, "recv", response)
        return response, call

    def __call__(self, request, *args, **kwargs):
        seq = next(ids)
        emit(seq, "send", request)
        call = self.original(request, *args, **kwargs)

        async def observe():
            try:
                emit(seq, "recv", await call)
            except grpc.RpcError as exc:
                print("LP", seq, "error", exc.code().value[0], flush=True)
            except asyncio.CancelledError:
                print("LP", seq, "error", 1, flush=True)

        # Return the original call so the pool still controls cancellation and metadata.
        asyncio.create_task(observe())
        return call


class DiscoveryStub(_apis.DiscoveryService.Stub):
    def __init__(self, channel):
        super().__init__(channel)
        self.ListEndpoints = ObserveCall(self.ListEndpoints)


_apis.DiscoveryService.Stub = DiscoveryStub
token = os.getenv("YDB_TOKEN")
ca = os.getenv("LP_CA")
config = dict(
    endpoint=("grpcs://" if ca else "grpc://") + os.environ["LP_ADDR"],
    database=os.environ["LP_DB"],
    root_certificates=Path(ca).read_bytes() if ca else None,
    credentials=ydb.AccessTokenCredentials(token) if token else ydb.AnonymousCredentials(),
)


async def run():
    driver = ydb.aio.Driver(**config)
    try:
        await asyncio.to_thread(sys.stdin.readline)
    finally:
        await driver.stop()


if sys.argv[1] == "aio":
    asyncio.run(run())
else:
    driver = ydb.Driver(**config)
    try:
        sys.stdin.readline()
    finally:
        driver.stop()
