# -*- coding: utf-8 -*-
import argparse
from ydb.tests.stress.common.instrumented_client import InstrumentedYdbClient
from ydb.tests.stress.ctas.workload import WorkloadRunner


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="ctas stability workload", formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--endpoint", default="localhost:2135", help="An endpoint to be used")
    parser.add_argument("--database", default="Root/test", help="A database to connect")
    parser.add_argument("--path", default="ctas_workload", help="A path prefix for tables")
    parser.add_argument("--duration", default=10 ** 9, type=lambda x: int(x), help="A duration of workload in seconds.")
    parser.add_argument("--max-table-rows", type=int, help="Restart the CTAS sequence before a table exceeds this many rows")
    args = parser.parse_args()
    if args.max_table_rows is not None and args.max_table_rows < 1:
        parser.error("--max-table-rows must be positive")
    client = InstrumentedYdbClient(args.endpoint, args.database, True)
    client.wait_connection()
    try:
        with WorkloadRunner(client, args.path, args.duration, max_table_rows=args.max_table_rows) as runner:
            runner.run()
    finally:
        client.close()
