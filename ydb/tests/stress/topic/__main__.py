# -*- coding: utf-8 -*-
import argparse
import logging
import os
import signal
import subprocess
import sys
import uuid
from ydb.tests.stress.topic.workload import YdbTopicWorkload


def run_attempt(workload):
    # A scenario can exit the worker immediately on failure. Keep the owner of
    # the attempt directory outside its process group so it can still clean up.
    def terminate(signum, frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, terminate)
    workload.create_directory()
    try:
        command = [sys.executable, *sys.argv[1:], '--topic_prefix', workload.topic_directory,
                   '--worker-cli', workload.cli_path]
        process = subprocess.Popen(command, start_new_session=True)
        try:
            if process.wait() != 0:
                raise subprocess.CalledProcessError(process.returncode, command)
        finally:
            # Some CLI subprocesses may have outlived a failed worker.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()
    finally:
        workload.remove_directory()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(
        description="Workload topic wrapper", formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument('--endpoint', default='grpc://localhost:2135', help="YDB endpoint")
    parser.add_argument('--database', default=None, required=True, help='A database to connect')
    parser.add_argument('--duration', default=120, type=lambda x: int(x), help='A duration of workload in seconds')
    parser.add_argument('--consumers', default=50, type=lambda x: int(x), help='Consumers of the topic')
    parser.add_argument('--producers', default=100, type=lambda x: int(x), help='Producers of the topic')
    parser.add_argument('--topic_prefix', default='topic', help='Topic name')
    parser.add_argument('--log_file', default=None, help='Append log into specified file')
    parser.add_argument('--limit-memory-usage', action='store_true', help='Try to use less memory for intermediate buffers')
    parser.add_argument('--chunk-index', default=None, type=lambda x: int(x), help='Test chunk index')
    parser.add_argument('--chunk-size', default=None, type=lambda x: int(x), help='Test chunk size')

    parser.add_argument('--worker-cli', help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.log_file:
        logging.basicConfig(
            filename=args.log_file,
            filemode='a',
            format='%(asctime)s,%(msecs)03d %(name)s %(levelname)s %(message)s',
            datefmt='%H:%M:%S',
            level=logging.DEBUG
        )

    workload = YdbTopicWorkload(
        args.endpoint,
        args.database,
        duration=args.duration,
        consumers=args.consumers,
        producers=args.producers,
        tables_prefix=args.topic_prefix if args.worker_cli else f'{args.topic_prefix}_{uuid.uuid4().hex}',
        cli_path=args.worker_cli,
        limit_memory_usage=args.limit_memory_usage,
        chunk_index=args.chunk_index,
        chunk_size=args.chunk_size
    )
    if not args.worker_cli:
        run_attempt(workload)
    elif args.chunk_index is None or args.chunk_size is None:
        workload.run_with_shared_duration()
    else:
        workload.start()
        workload.join()
