# -*- coding: utf-8 -*-
import argparse
import logging
import os
import signal

from ydb.tests.stress.common.instrumented_client import InstrumentedYdbClient
from ydb.tests.stress.oltp_workload.workload import WorkloadRunner
from ydb.tests.stress.oltp_workload.workload.type.secondary_index import WorkloadConfig

logging.basicConfig(level=os.getenv('LOG_LEVEL', 'INFO'))

_terminated = False


def _request_stop(signum, frame):
    # Event.set() can deadlock if SIGTERM interrupted Event.wait() on the main thread.
    global _terminated
    _terminated = True


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="oltp stability workload", formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--endpoint", default="localhost:2135", help="An endpoint to be used")
    parser.add_argument("--database", default="/Root/test", help="A database to connect")
    parser.add_argument("--path", default="oltp_workload", help="A path prefix for tables")
    parser.add_argument("--duration", default=10 ** 9, type=lambda x: int(x), help="A duration of workload in seconds.")
    parser.add_argument("--seed", type=lambda value: int(value, 0), help="Workload seed")
    parser.add_argument("--idx-test-path", help="Use an external idx_test instead of the bundled executable")
    parser.add_argument("--only-secondary-index", action="store_true", help="Run just the secondary index workload")
    parser.add_argument("--idx-tables", type=int, default=WorkloadConfig.tables_inflight)
    parser.add_argument("--idx-workers", type=int, default=WorkloadConfig.workers_per_table)
    parser.add_argument("--idx-transactions", type=int, default=WorkloadConfig.transactions_per_table)
    parser.add_argument("--idx-online-probability", type=float, default=WorkloadConfig.online_probability,
                        help="Probability per table of building a regular index and, unless disabled, a UNIQUE index online "
                             "(0 to 1, default: %(default)s)")
    parser.add_argument("--idx-disable-unique", action="store_true",
                        help="Use regular indexes in place of UNIQUE indexes and skip online UNIQUE builds")
    parser.add_argument("--idx-column-expressions", action=argparse.BooleanOptionalAction,
                        default=WorkloadConfig.enable_column_expressions,
                        help="Include indexed DEFAULT expressions and STORED generated columns")
    parser.add_argument("--idx-timeout", type=int, default=WorkloadConfig.timeout_seconds,
                        help="Maximum runtime of each idx_test process in seconds (default: %(default)s)")
    args = parser.parse_args()
    index_config = WorkloadConfig(
        tables_inflight=args.idx_tables,
        workers_per_table=args.idx_workers,
        transactions_per_table=args.idx_transactions,
        online_probability=args.idx_online_probability,
        disable_unique=args.idx_disable_unique,
        enable_column_expressions=args.idx_column_expressions,
        idx_test_path=args.idx_test_path,
        timeout_seconds=args.idx_timeout,
    )
    client = InstrumentedYdbClient(args.endpoint, args.database, True, sessions=3000)
    signal.signal(signal.SIGTERM, _request_stop)
    try:
        client.wait_connection()
        with WorkloadRunner(client, args.path, args.duration, seed=args.seed, secondary_index_config=index_config) as runner:
            runner.run(enabled_workloads={"secondary_index"} if args.only_secondary_index else None,
                       stop_requested=lambda: _terminated)
    finally:
        client.close()
