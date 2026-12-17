import argparse
import logging
import re
from contextlib import ExitStack

from ydb.tests.stress.common.instrumented_client import InstrumentedYdbClient
from ydb.tests.stress.replication_checksum.workload import Workload


def main():
    parser = argparse.ArgumentParser(description="Race replicated column changes with CDC checksum comparisons")
    parser.add_argument("--endpoint", default="localhost:2135")
    parser.add_argument("--database", default="/Root")
    parser.add_argument("--destination-endpoint", help="Defaults to --endpoint")
    parser.add_argument("--destination-database", help="Defaults to --database")
    parser.add_argument("--path", default="replication_checksum", help="Relative path prefix for a unique run")
    parser.add_argument("--duration", type=int, default=10 ** 9, help="Load duration in seconds")
    args = parser.parse_args()
    if args.duration <= 0:
        parser.error("--duration must be positive")
    if not re.fullmatch(r"[a-zA-Z0-9_-]+(?:/[a-zA-Z0-9_-]+)*", args.path):
        parser.error("--path must be a relative path containing letters, digits, underscores or hyphens")

    with ExitStack() as stack:
        def connect(endpoint, database):
            client = InstrumentedYdbClient(endpoint, database.rstrip("/"), use_query_service=True)
            stack.callback(client.close)
            client.wait_connection(timeout=30)
            return client

        src = connect(args.endpoint, args.database)
        dst = connect(args.destination_endpoint or args.endpoint, args.destination_database or args.database)
        Workload(src, dst, args.endpoint, args.path).run(args.duration)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
