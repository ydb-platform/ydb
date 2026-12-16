# -*- coding: utf-8 -*-
import argparse
from ydb.tests.stress.streaming.workload import Workload
import logging

logger = logging.getLogger("logger")

if __name__ == '__main__':

    logging.basicConfig(
        format='%(asctime)s,%(msecs)d %(name)s %(levelname)s %(message)s', datefmt='%H:%M:%S', level=logging.INFO
    )

    text = """\033[92mStreaming workload\x1b[0m"""
    parser = argparse.ArgumentParser(description=text, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--endpoint', default='localhost:2135', type=str, help="An endpoint to be used")
    parser.add_argument('--database', default=None, type=str, required=True, help='A database to connect')
    parser.add_argument('--duration', default=60, type=int, help='A duration of workload in seconds.')
    parser.add_argument('--partitions-count', default=10, type=int, help='Partitions count.')
    parser.add_argument('--prefix', default=None, type=str, help='Topic/source name prefix')
    parser.add_argument(
        '--row-only-joins',
        action='store_true',
        help='Use row tables for both lookups when mixed-storage write transactions are disabled',
    )
    args = parser.parse_args()

    with Workload(
        args.endpoint,
        args.database,
        args.duration,
        args.partitions_count,
        args.prefix,
        row_only_joins=args.row_only_joins,
    ) as workload:
        workload.loop()
