"""Local TPC-C comparison for the 26.3.1 and 26.4.1 B-tree write modes.

Defaults to 100 warehouses with standard TPC-C keying and think times,
a 300-second warmup, and a 600-second measurement per mode.
Run with ./ya make --build relwithdebinfo -tA ydb/tests/stress/tpcc/benchmark
--test-tag ya:manual -F '*test_tpcc_btree_write_modes*'.
Override tpcc-btree-warehouses, tpcc-btree-threads, tpcc-btree-max-sessions,
tpcc-btree-seconds, or tpcc-btree-warmup-seconds with --test-param NAME=VALUE.
"""

import json
import os
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import requests
import yatest.common

from ydb.tests.library.common.types import Erasure
from ydb.tests.library.common.wait_for import retry_assertions
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.kikimr_runner import KiKiMR
from ydb.tests.oss.ydb_sdk_import import ydb


DATABASE = "/Root"
WORKLOAD_PATH = "tpcc"
TABLES = (
    "warehouse", "district", "customer", "history", "new_order", "oorder", "order_line", "item", "stock",
)
INDEX_TABLES = ("customer/idx_customer_name/indexImplTable", "oorder/idx_order/indexImplTable")
V1 = "enable_local_dbbtree_index"
V2 = "enable_local_dbbtree_index_v2"
COUNTER_PUBLISH_SECONDS = 15
SETUP_TIMEOUT_SECONDS = 1800


def _release_binary(bundle, expected_ref):
    binary = yatest.common.binary_path(f"ydb/tests/library/compatibility/binaries/ydbd-{bundle}")
    ref = Path(f"{binary}-name").read_text().strip()
    assert ref == expected_ref, f"Expected {expected_ref} for {bundle}, got {ref}"
    return binary


@contextmanager
def _local_server(binary, flags):
    with TemporaryDirectory(prefix="tpcc-btree-server-", dir=yatest.common.work_path()) as directory:
        pdisks = Path(directory) / "pdisks"
        pdisks.mkdir()
        cluster = KiKiMR(KikimrConfigGenerator(
            binary_paths=[binary],
            nodes=1,
            erasure=Erasure.NONE,
            use_in_memory_pdisks=False,
            pdisk_store_path=str(pdisks),
            output_path=directory,
            extra_feature_flags=[flag for flag, enabled in flags.items() if enabled],
            disabled_feature_flags=[flag for flag, enabled in flags.items() if not enabled],
        ))
        try:
            cluster.start()
            yield cluster.nodes[1]
        finally:
            cluster.stop(kill=True)


def _endpoint(node):
    return f"grpc://localhost:{node.port}"


def _cli(cli, node, *args, timeout=SETUP_TIMEOUT_SECONDS):
    command = [*cli, "-e", _endpoint(node), "-d", DATABASE, *args]
    result = subprocess.run(command, capture_output=True, text=True, timeout=timeout)
    assert result.returncode == 0, f"{args} returned {result.returncode}\n{result.stderr[-4000:]}\n{result.stdout[-4000:]}"
    return result.stdout


def _compact(node):
    settings = ydb.BaseRequestSettings().with_timeout(SETUP_TIMEOUT_SECONDS)
    with ydb.Driver(endpoint=_endpoint(node), database=DATABASE) as driver:
        driver.wait(timeout=60)
        with ydb.QuerySessionPool(driver) as pool:
            for table in TABLES:
                pool.execute_with_retries(
                    f"ALTER TABLE `{WORKLOAD_PATH}/{table}` COMPACT WITH (CASCADE = true, PARALLEL = 2);",
                    settings=settings,
                )


def _monitoring_json(node, route, **params):
    response = requests.get(f"http://localhost:{node.mon_port}{route}", params=params, timeout=10)
    response.raise_for_status()
    return response.json()


def _data_tablets(node):
    tablets = set()
    for table in (*TABLES, *INDEX_TABLES):
        path = f"{DATABASE}/{WORKLOAD_PATH}/{table}"
        description = _monitoring_json(node, "/viewer/json/describe", path=path, enums="true")
        partitions = description.get("PathDescription", {}).get("TablePartitions")
        assert partitions, f"No data shards found for {path}"
        tablets.update(int(partition["DatashardId"]) for partition in partitions)
    return sorted(tablets)


def _compacted_counters(node, tablets):
    monitor = node.monitor
    meta_bytes = btree_bytes = 0
    for tablet in tablets:
        payload = monitor.tabletcounters(tablet)
        counters = payload.get("TabletCounters", {}).get("ExecutorCounters", {}).get("SimpleCounters", [])
        values = {counter["Name"]: int(counter["Value"]) for counter in counters}
        assert values.get("DbPartsCount", 0) > 0 and values.get("DbMetaBytes", 0) > 0, (
            f"Compacted counters have not been published for data shard {tablet}"
        )
        meta_bytes += values["DbMetaBytes"]
        btree_bytes += values["DbBTreeIndexBytes"]
    return {"tablet_count": len(tablets), "db_meta_bytes": meta_bytes, "db_btree_index_bytes": btree_bytes}


def _memory(node):
    status = Path(f"/proc/{node.pid}/status").read_text().splitlines()
    rss = next(line for line in status if line.startswith("VmRSS:")).split()
    assert rss[2] == "kB", f"Unexpected VmRSS format {rss}"
    cache_names = {"ActiveBytes", "PassiveBytes", "LoadInFlyBytes"}
    counters = _monitoring_json(node, "/counters/counters=tablets/type=S_CACHE/json")
    cache = [
        (sensor["labels"]["sensor"], int(sensor["value"]))
        for sensor in counters["sensors"]
        if sensor["labels"].get("sensor") in cache_names
    ]
    missing = cache_names - {name for name, _ in cache}
    assert not missing, f"Missing shared-cache counters {missing}"
    return {"rss_bytes": int(rss[1]) * 1024, "shared_page_cache_bytes": sum(value for _, value in cache)}


def _workload_results(output):
    payload = json.loads(output)
    summary = payload["summary"]
    duration = summary["time_seconds"]
    assert duration > 0, "TPC-C did not report a positive measurement duration"
    transactions = {
        name: {
            "ok_count": stats["ok_count"],
            "failed_count": stats["failed_count"],
            "p95_ms_including_queue": stats["percentiles"]["95"] if stats["ok_count"] else None,
            "p99_ms_including_queue": stats["percentiles"]["99"] if stats["ok_count"] else None,
        }
        for name, stats in payload["transactions"].items()
    }
    successful = sum(stats["ok_count"] for stats in transactions.values())
    assert successful > 0, f"TPC-C completed no successful transactions: {transactions}"
    return {
        "summary": summary,
        "successful_transactions_per_second": successful / duration,
        "transactions": transactions,
    }


def test_tpcc_btree_write_modes(monkeypatch):
    warehouses = int(yatest.common.get_param("tpcc-btree-warehouses", 100))
    threads = int(yatest.common.get_param("tpcc-btree-threads", 4))
    max_sessions = int(yatest.common.get_param("tpcc-btree-max-sessions", 64))
    seconds = int(yatest.common.get_param("tpcc-btree-seconds", 600))
    warmup = int(yatest.common.get_param("tpcc-btree-warmup-seconds", 300))
    assert warehouses > 0 and threads > 0 and max_sessions > 0 and seconds > 0 and warmup >= 0
    monkeypatch.delenv("YDB_USE_IN_MEMORY_PDISKS", raising=False)
    monkeypatch.delenv("YDB_PDISKS_DIRECTORY", raising=False)
    for variable in ("no_proxy", "NO_PROXY", "no_grpc_proxy"):
        monkeypatch.setenv(variable, "localhost,127.0.0.1")
    cli_binary = yatest.common.binary_path(os.environ["YDB_CLI_BINARY"])
    release_26_3 = "stable-26-3-1"
    release_26_4 = "stable-26-4-1"
    binary_26_3 = _release_binary("init", release_26_3)
    binary_26_4 = _release_binary("inter", release_26_4)
    common_flags = {"enable_local_dbflat_index": False, "enable_forced_compactions": True}
    modes = (
        ("26.3_v1", release_26_3, binary_26_3, {**common_flags, V1: True}),
        ("26.4_v1", release_26_4, binary_26_4, {**common_flags, V1: True, V2: False}),
        ("26.4_dual", release_26_4, binary_26_4, {**common_flags, V1: True, V2: True}),
        ("26.4_v2_only", release_26_4, binary_26_4, {**common_flags, V1: False, V2: True}),
    )
    tpcc = ("workload", "tpcc", "-p", WORKLOAD_PATH)
    warehouse_args = ("--warehouses", str(warehouses))
    thread_args = ("--threads", str(threads))
    results = {
        "parameters": {
            "warehouses": warehouses,
            "threads": threads,
            "max_sessions": max_sessions,
            "seconds": seconds,
            "warmup_seconds": warmup,
            "transaction_mode": "serializable-rw",
            "terminal_delays": True,
            "high_resolution_histograms": True,
            "cli_binary": os.environ["YDB_CLI_BINARY"],
            "seed_release": release_26_3,
            "nodes": 1,
            "erasure": "none",
            "pdisk": "file-backed",
        },
        "modes": {},
    }
    with TemporaryDirectory(prefix="tpcc-btree-seed-", dir=yatest.common.work_path()) as directory:
        profile = Path(directory) / "ydb-profile.yaml"
        profile.write_text("profiles:\n  local:\n    authentication:\n      method: anonymous-auth\n", encoding="utf-8")
        cli = [cli_binary, "--profile-file", str(profile), "--profile", "local"]
        dump = str(Path(directory) / "dump")
        with _local_server(binary_26_3, {**common_flags, V1: True}) as node:
            _cli(cli, node, *tpcc, "init", *warehouse_args)
            _cli(cli, node, *tpcc, "import", *warehouse_args, *thread_args, "--no-tui")
            _cli(cli, node, "tools", "dump", "--path", f"{DATABASE}/{WORKLOAD_PATH}",
                 "--output", dump, "--avoid-copy", "--ordered")

        for mode, release, binary, flags in modes:
            with _local_server(binary, flags) as node:
                _cli(cli, node, "tools", "restore", "--path", f"{DATABASE}/{WORKLOAD_PATH}",
                     "--input", dump, "--restore-acl", "0")
                _compact(node)
                tablets = retry_assertions(lambda: _data_tablets(node))
                # Let the periodic executor counters publish a sample after the last compaction.
                time.sleep(COUNTER_PUBLISH_SECONDS + 1)
                storage = retry_assertions(lambda: _compacted_counters(node, tablets), step_seconds=2)
                before = _memory(node)
                output = _cli(
                    cli, node, *tpcc, "run", *warehouse_args, *thread_args, "--time", f"{seconds}s",
                    "--warmup", f"{warmup}s", "--no-tui", "--format", "Json", "--tx-mode", "serializable-rw",
                    "--max-sessions", str(max_sessions), "--highres-histogram",
                    timeout=seconds + warmup + 120,
                )
                after = _memory(node)
                results["modes"][mode] = {
                    "server_release": release,
                    "feature_flags": flags,
                    "storage_after_compaction_before_workload": storage,
                    "memory_after_compaction_before_workload": before,
                    "memory_immediately_after_workload": after,
                    **_workload_results(output),
                }

    output_path = Path(yatest.common.test_output_path("tpcc_btree_write_modes.json"))
    output_path.write_text(json.dumps(results, indent=2) + "\n")
