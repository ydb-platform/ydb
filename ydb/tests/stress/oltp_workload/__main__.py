# -*- coding: utf-8 -*-
import argparse
import json
import logging
from urllib.parse import urlencode
from urllib.request import urlopen
import os

from ydb.tests.stress.common.instrumented_client import InstrumentedYdbClient
from ydb.tests.stress.oltp_workload.workload import WorkloadRunner

logging.basicConfig(level=os.getenv('LOG_LEVEL', 'INFO'))


def read_index_features(endpoint, database):
    features = ("EnableFulltextIndexTtl", "EnableVectorIndexTtl", "EnableLocalIndexAsSchemeObject")
    query = urlencode({"database": database, "features": ",".join(features)})
    with urlopen(f"{endpoint.rstrip('/')}/viewer/json/feature_flags?{query}", timeout=10) as response:
        databases = json.load(response)["Databases"]
    for entry in databases:
        if entry.get("Name") == database:
            return {flag["Name"]: flag.get("Current", flag.get("Default")) for flag in entry.get("FeatureFlags", [])}
    raise ValueError(f"Viewer returned no feature flags for {database}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="oltp stability workload", formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--endpoint", default="localhost:2135", help="An endpoint to be used")
    parser.add_argument("--database", default="Root/test", help="A database to connect")
    parser.add_argument("--path", default="oltp_workload", help="A path prefix for tables")
    parser.add_argument("--duration", default=10 ** 9, type=lambda x: int(x), help="A duration of workload in seconds.")
    parser.add_argument("--optional-tli-span", action="store_true", help="Allow lock conflicts without a victim span when TLI logging is disabled")
    parser.add_argument("--monitoring-endpoint", help="Read database index capabilities from the viewer")
    args = parser.parse_args()
    unsupported_ttl = []
    named_bloom_indexes = True
    if args.monitoring_endpoint:
        features = read_index_features(args.monitoring_endpoint, args.database)
        named_bloom_indexes = features.get("EnableLocalIndexAsSchemeObject") is True
        # Older servers omit flags for index types whose TTL support has not shipped.
        for flag, index_type in (("EnableFulltextIndexTtl", "EIndexTypeGlobalFulltextCompact"),
                                 ("EnableVectorIndexTtl", "EIndexTypeGlobalVectorKmeansTree")):
            if features.get(flag) is not True:
                unsupported_ttl.append(index_type)
    client = InstrumentedYdbClient(args.endpoint, args.database, True, sessions=3000)
    client.wait_connection()
    try:
        with WorkloadRunner(client, args.path, args.duration) as runner:
            runner.run(require_tli_span=not args.optional_tli_span, unsupported_ttl=unsupported_ttl,
                       named_bloom_indexes=named_bloom_indexes)
    finally:
        client.close()
