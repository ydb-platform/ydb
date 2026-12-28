# -*- coding: utf-8 -*-
import argparse
import logging
import os

from ydb.tests.stress.streaming.workload import Workload
from ydb.tests.stress.streaming.workload.exactly_once import run_exactly_once
from ydb.tests.stress.streaming.workload.read_from import run_read_from
from ydb.tests.stress.streaming.workload.text_change import run_text_change

logger = logging.getLogger("logger")

if __name__ == '__main__':

    logging.basicConfig(
        format='%(asctime)s,%(msecs)d %(name)s %(levelname)s %(message)s', datefmt='%H:%M:%S', level=logging.INFO
    )

    text = """\033[92mStreaming workload\x1b[0m"""
    parser = argparse.ArgumentParser(description=text, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--endpoint', default='localhost:2135', type=str, help="An endpoint to be used")
    parser.add_argument('--database', default=None, type=str, required=True, help='A database to connect')
    parser.add_argument('--duration', default=10**9, type=int, help='A duration of workload in seconds.')
    parser.add_argument('--partitions-count', default=10, type=int, help='Partitions count.')
    parser.add_argument(
        '--path', '--prefix', dest='prefix', default='streaming_stress', help='Topic/table/source name prefix'
    )
    parser.add_argument(
        '--mon-endpoint',
        '--monitoring-endpoint',
        dest='mon_endpoints',
        action='append',
        default=[],
        help='Node monitoring URL (repeat for all execution nodes)',
    )
    modes = parser.add_mutually_exclusive_group()
    for mode, run, help_text in (
        ('--exactly-once', run_exactly_once, 'Exercise exactly-once topic writes'),
        ('--read-from', run_read_from, 'Exercise streaming query replay positions'),
        ('--text-change', run_text_change, 'Change streaming query text under load'),
    ):
        modes.add_argument(mode, dest='run', action='store_const', const=run, help=help_text)
    modes.add_argument(
        '--streamlookup',
        action='store_true',
        help='Enable local SLJ probes (requires SLJ feature flags and monitoring URLs for all execution nodes)',
    )
    parser.add_argument('--seed', default=0, type=int, help='SLJ probe random seed')
    args = parser.parse_args()

    if args.run and not args.mon_endpoints:
        parser.error("--exactly-once, --read-from and --text-change require --mon-endpoint for each execution node")

    with Workload(
        args.endpoint,
        args.database,
        args.duration,
        args.partitions_count,
        args.prefix,
        monitoring_endpoints=args.mon_endpoints,
        seed=args.seed,
        streamlookup=args.streamlookup,
        auth_token=os.getenv("YDB_ACCESS_TOKEN_CREDENTIALS") if args.run is run_exactly_once else None,
    ) as workload:
        if args.run:
            # Bound the ID history and replay size for long-running workloads.
            remaining = args.duration
            while remaining > 0:
                duration = min(remaining, 300)
                args.run(workload, duration)
                remaining -= duration
        else:
            workload.loop()
