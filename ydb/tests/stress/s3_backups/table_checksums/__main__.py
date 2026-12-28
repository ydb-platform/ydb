import argparse
import json
import os
from pathlib import Path
import sys
import traceback
from urllib.parse import urlsplit

from ydb.tests.stress.common.instrumented_client import InstrumentedYdbClient
from ydb.tests.stress.s3_backups.table_checksums.workload import WorkloadRunner, redact_s3_settings


def s3_options_from_args(parser, config_path):
    if config_path is None:
        endpoint = os.getenv("S3_ENDPOINT")
        bucket = os.getenv("S3_BUCKET") or None
        access_key = os.getenv("S3_ACCESS_KEY_ID") or None
        secret_key = os.getenv("S3_ACCESS_KEY_SECRET") or None
        if bool(access_key) != bool(secret_key) or (bucket and not access_key):
            parser.error("Set both S3_ACCESS_KEY_ID and S3_ACCESS_KEY_SECRET when using S3 credentials or S3_BUCKET")
    else:
        keys = ("endpoint", "bucket", "access_key", "secret_key")
        try:
            config = json.loads(config_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            parser.error("--s3-config must point to a readable JSON file")
        if not isinstance(config, dict) or not all(
            isinstance(config.get(key), str) and config[key].strip() for key in keys
        ):
            parser.error("--s3-config requires nonempty endpoint, bucket, access_key and secret_key strings")
        endpoint, bucket, access_key, secret_key = (config[key] for key in keys)
    try:
        parsed_endpoint = urlsplit(endpoint or "")
        valid_endpoint = (
            parsed_endpoint.scheme in ("http", "https")
            and parsed_endpoint.hostname
            and parsed_endpoint.username is None
            and parsed_endpoint.path in ("", "/")
            and not parsed_endpoint.query
            and not parsed_endpoint.fragment
        )
    except ValueError:
        valid_endpoint = False
    if not valid_endpoint:
        parser.error("The S3 endpoint must be an HTTP or HTTPS service URL without credentials or a path prefix")
    return dict(s3_endpoint=endpoint, s3_bucket=bucket, s3_access_key=access_key, s3_secret_key=secret_key)


def main():
    parser = argparse.ArgumentParser(description="Concurrent table checksum backup and restore workload")
    parser.add_argument("--endpoint", default="localhost:2135", help="YDB endpoint using anonymous, plain gRPC")
    parser.add_argument("--database", default="/Root/test", help="YDB database path")
    parser.add_argument("--duration", default=120, type=int, help="Workload duration in seconds")
    parser.add_argument(
        "--storage", choices=("s3", "fs"), required=True,
        help="Backup storage. S3 uses S3_ENDPOINT and optionally S3_BUCKET, S3_ACCESS_KEY_ID and S3_ACCESS_KEY_SECRET.",
    )
    parser.add_argument("--output-dir", type=Path, default=Path("."), help="Directory for workload diagnostics")
    parser.add_argument("--fs-path", type=Path, help="Absolute backup directory shared with the YDB server")
    parser.add_argument("--s3-config", type=Path, help="Host-local JSON file with endpoint, bucket, access_key and secret_key")
    args = parser.parse_args()

    if "://" in args.endpoint and not args.endpoint.startswith("grpc://"):
        parser.error("--endpoint must use plain gRPC")
    if args.duration < 0:
        parser.error("--duration must be nonnegative")

    s3_options = {}
    if args.storage == "fs":
        if args.fs_path is None or not args.fs_path.is_absolute():
            parser.error("--storage fs requires an absolute --fs-path shared with YDB")
        if args.s3_config is not None:
            parser.error("--s3-config requires --storage s3")
    else:
        s3_options = s3_options_from_args(parser, args.s3_config)

    client = InstrumentedYdbClient(args.endpoint, args.database, use_query_service=False, sessions=8)
    client.session_pool.enable_metrics = False
    try:
        client.wait_connection(timeout=60)
        WorkloadRunner(
            client, args.endpoint, args.duration, args.storage, args.output_dir, args.fs_path, s3_options
        ).run()
    except Exception:
        print(redact_s3_settings(traceback.format_exc(), s3_options), file=sys.stderr, end="")
        return 1
    finally:
        try:
            print(client.get_metrics_summary())
        finally:
            client.close()


if __name__ == "__main__":
    raise SystemExit(main())
