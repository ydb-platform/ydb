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
    parser.add_argument(
        '--streamlookup',
        action='store_true',
        help='Enable local SLJ probes (requires SLJ feature flags and monitoring URLs for all execution nodes)',
    )
    parser.add_argument('--seed', default=0, type=int, help='SLJ probe random seed')
    parser.add_argument(
        '--row-only-joins',
        action='store_true',
        help='Use row tables for both lookups when mixed-storage write transactions are disabled',
    )
    parser.add_argument(
        '--cleanup-prefix',
        action='store_true',
        help='The prefix belongs exclusively to this attempt. Remove it on exit.',
    )
    parser.add_argument(
        '--runner-grace-seconds',
        type=int,
        help='Extra time allowed by the external runner for setup, validation and cleanup',
    )
    args = parser.parse_args()

    with Workload(
        args.endpoint,
        args.database,
        args.duration,
        args.partitions_count,
        args.prefix,
        monitoring_endpoints=args.mon_endpoints,
        seed=args.seed,
        streamlookup=args.streamlookup,
        row_only_joins=args.row_only_joins,
        cleanup_prefix=args.cleanup_prefix,
        runner_grace_seconds=args.runner_grace_seconds,
    ) as workload:
        workload.loop()
