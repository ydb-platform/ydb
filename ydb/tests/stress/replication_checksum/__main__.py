import argparse
import logging
import re
import sys
import uuid
from contextlib import ExitStack

from ydb.tests.stress.common.instrumented_client import InstrumentedYdbClient
from ydb.tests.stress.replication_checksum.workload import Workload


def main():
    parser = argparse.ArgumentParser(description="Race replicated column changes with CDC checksum comparisons")
    parser.add_argument("--endpoint", default="localhost:2135")
    parser.add_argument("--database", default="/Root")
    parser.add_argument("--destination-endpoint", help="Defaults to --endpoint")
    parser.add_argument("--destination-database", help="Defaults to --database")
    parser.add_argument(
        "--path",
        help="Relative prefix for an exclusively reserved, disposable namespace. "
             "Use the same prefix for prepare, run and clean. "
             "A unique prefix is recommended for each run. "
             "Cleanup drops the _source and _destination tables and the _replication object. "
             "One-shot runs append a UUID automatically.",
    )
    parser.add_argument("--phase", choices=["prepare", "run", "clean"], help="Omit to run all phases together")
    parser.add_argument("--duration", type=int, default=10 ** 9, help="Load duration in seconds")
    args = parser.parse_args()
    if args.duration <= 0:
        parser.error("--duration must be positive")
    if args.phase and not args.path:
        parser.error("--path is required with --phase")
    path = args.path or "replication_checksum"
    if not all(re.fullmatch(r"[a-zA-Z0-9_-][a-zA-Z0-9_.-]*", part) for part in path.split("/")):
        parser.error("--path must be a relative path with valid table name components")
    if not args.phase:
        path = f"{path}_{uuid.uuid4().hex}"

    with ExitStack() as stack:
        def connect(endpoint, database):
            client = InstrumentedYdbClient(endpoint, database.rstrip("/"), use_query_service=True)
            stack.callback(client.close)
            client.wait_connection(timeout=30)
            return client

        src = connect(args.endpoint, args.database)
        dst = connect(args.destination_endpoint or args.endpoint, args.destination_database or args.database)
        Workload(src, dst, args.endpoint, path).run(args.duration, args.phase)


if __name__ == "__main__":
    # The stability runner treats any stderr output as a failed run.
    logging.basicConfig(level=logging.INFO, stream=sys.stdout)
    main()
