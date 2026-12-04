#!/usr/bin/env python3
r"""Compare backing-table replication with a replica-local indexing prototype.

Run from the root of a YDB checkout on Linux with at least nine logical CPUs.
Build ydbd with ./ya make --build relwithdebinfo ydb/apps/ydbd. Use Python 3.11
or newer with ydb==3.35.0 and PyYAML installed in an isolated environment.

    python3 ydb/core/tx/replication/benchmarks/fulltext_replica_local/benchmark.py \
        --ydbd ydb/apps/ydbd/ydbd --output /tmp/fulltext-ab \
        --rows 50000 --batch-size 1000 --batches 60 --interval 0.75 --repeats 3

Each trial starts two fresh clusters. It writes JSON metrics, raw latencies,
and per-cluster logs under the output directory. The local arm uses a Python
CDC consumer to replay committed upserts through SQL on a writable replica.
CPU counters cover the source and replica ydbd processes and the Python
process. An index probe checks when a committed source marker becomes visible
in replica search.
"""

import argparse
import contextlib
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import random
import socket
import statistics
import subprocess
import threading
import time
from uuid import uuid4

import grpc
import yaml
import ydb
from ydb._grpc.v6 import ydb_table_v1_pb2_grpc as table_rpc
from ydb._grpc.v6.protos import ydb_operation_pb2 as operations
from ydb._grpc.v6.protos import ydb_status_codes_pb2 as status
from ydb._grpc.v6.protos import ydb_table_pb2 as table


ROOT = "/Root/bench"
SOURCE = f"{ROOT}/source"
DESTINATION = f"{ROOT}/replica"
TOPIC = f"{SOURCE}/documents"
SOURCE_TABLES = [SOURCE, *(f"{SOURCE}/idx/{name}" for name in
                          ("indexImplTable", "indexImplDocsTable", "indexImplStatsTable"))]
INDEX = "idx GLOBAL USING fulltext_relevance ON (value) WITH (tokenizer=standard)"
ROW_TYPE = ydb.ListType(ydb.StructType().add_member("key", ydb.PrimitiveType.Uint64)
                        .add_member("value", ydb.PrimitiveType.Utf8))
REQUEST = ydb.BaseRequestSettings().with_timeout(30)


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_until(description, check, timeout, interval=0.5):
    deadline = time.monotonic() + timeout
    while True:
        if check():
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(description)
        time.sleep(interval)


def cpu_seconds(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


class Server:
    def __init__(self, binary, template, directory, cores, feature_flags):
        self.binary = str(binary)
        self.template = template
        self.directory = directory
        self.cores = cores
        self.feature_flags = feature_flags
        self.processes = []

    def launch(self, stack, command, name, rpc):
        log = stack.enter_context((self.directory / f"{name}.log").open("w"))
        process = subprocess.Popen(
            ["taskset", "-c", ",".join(map(str, self.cores)), self.binary, "server", *command],
            stdout=log, stderr=subprocess.STDOUT, cwd=self.directory,
        )
        self.processes.append(process)
        stack.callback(self.stop, process)

        def listening():
            if process.poll() is not None:
                raise RuntimeError(f"{name} exited, see {log.name}")
            with socket.socket() as sock:
                sock.settimeout(0.2)
                return sock.connect_ex(("127.0.0.1", rpc)) == 0

        wait_until(f"waiting for {name}, see {log.name}", listening, 60)

    def admin(self, rpc, name, args):
        command = [self.binary, "-s", f"grpc://localhost:{rpc}", "admin", *args]
        log = self.directory / f"{name}.log"
        with log.open("w") as stream:
            def completed():
                result = subprocess.run(command, stdout=stream, stderr=subprocess.STDOUT, timeout=30)
                stream.flush()
                return result.returncode == 0

            wait_until(f"{name} failed, see {log}", completed, 60, 1)

    def start(self, stack):
        self.directory.mkdir(parents=True)
        disk = self.directory / "pdisk.dat"
        with disk.open("wb") as stream:
            stream.truncate(12 * 1024**3)
        static_rpc, static_ic, static_mon, rpc, ic, mon = [port() for _ in range(6)]
        config = yaml.safe_load(self.template.read_text())
        config["hosts"][0]["port"] = static_ic
        config["host_configs"][0]["drive"][0]["path"] = str(disk)
        config["blob_storage_config"]["service_set"]["groups"][0]["rings"][0]["fail_domains"][0]["vdisk_locations"][0]["path"] = str(disk)
        config["feature_flags"] = self.feature_flags
        cfg = self.directory / "config.yaml"
        cfg.write_text(yaml.safe_dump(config))
        common = ["--yaml-config", str(cfg)]
        self.launch(stack, [*common, "--node", "1", "--grpc-port", str(static_rpc),
                            "--ic-port", str(static_ic), "--mon-port", str(static_mon)], "static", static_rpc)
        self.admin(static_rpc, "storage-init", ["blobstorage", "config", "init", "--yaml-file", str(cfg)])
        self.admin(static_rpc, "database-create", ["database", ROOT, "create", "ssd:1"])
        self.launch(stack, [*common, "--tenant", ROOT, "--node-broker", f"localhost:{static_rpc}",
                            "--grpc-port", str(rpc), "--ic-port", str(ic), "--mon-port", str(mon)], "tenant", rpc)

        self.endpoint = f"grpc://localhost:{rpc}"
        self.driver = stack.enter_context(ydb.Driver(endpoint=self.endpoint, database=ROOT))
        self.driver.wait(timeout=60)
        self.pool = stack.enter_context(ydb.QuerySessionPool(self.driver))
        wait_until(f"waiting for SQL at {self.endpoint}",
                   lambda: available(lambda: self.sql("SELECT 1")), 60)

    @staticmethod
    def stop(process):
        if process.poll() is not None:
            return
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()

    def sql(self, sql, parameters=None, settings=REQUEST):
        with self.pool.checkout() as session:
            return [row for result in session.execute(sql, parameters, settings=settings) for row in result.rows]

    def upsert(self, path, rows):
        statement = (f"DECLARE $rows AS List<Struct<key:Uint64,value:Utf8>>; "
                     f"UPSERT INTO `{path}` SELECT * FROM AS_TABLE($rows)")
        params = {"$rows": ydb.TypedValue(rows, ROW_TYPE)}
        deadline = time.monotonic() + 30
        attempt = 0
        delay = 0.02
        while True:
            try:
                self.sql(statement, params)
                return attempt
            except (ydb.issues.Aborted, ydb.issues.Overloaded, ydb.issues.Unavailable):
                if time.monotonic() >= deadline:
                    raise
                time.sleep(delay)
                delay = min(delay * 2, 1)
                attempt += 1

    def describe_changefeeds(self, paths):
        options = {"metadata": (("x-ydb-database", ROOT),), "timeout": 10}
        params = operations.OperationParams(operation_mode=operations.OperationParams.SYNC)

        def unpack(response, cls):
            operation = response.operation
            if operation.status != status.StatusIds.SUCCESS:
                raise RuntimeError(f"Table service request failed: {operation.issues}")
            result = cls()
            if not operation.result.Unpack(result):
                raise RuntimeError(f"Expected {cls.__name__} from the Table service")
            return result

        with grpc.insecure_channel(self.endpoint.removeprefix("grpc://")) as channel:
            service = table_rpc.TableServiceStub(channel)
            opened = service.CreateSession(table.CreateSessionRequest(operation_params=params), **options)
            session_id = unpack(opened, table.CreateSessionResult).session_id
            try:
                result = {}
                for path in paths:
                    response = service.DescribeTable(table.DescribeTableRequest(
                        session_id=session_id, path=path, operation_params=params), **options)
                    description = unpack(response, table.DescribeTableResult)
                    result[path] = {feed.name: table.ChangefeedDescription.State.Name(feed.state)
                                    for feed in description.changefeeds}
                return result
            finally:
                service.DeleteSession(table.DeleteSessionRequest(session_id=session_id), **options)

    def cpu(self):
        return sum(cpu_seconds(process.pid) for process in self.processes)


def create_table(server, path, index=False):
    index_sql = f", INDEX {INDEX}" if index else ""
    server.sql(
        f"CREATE TABLE `{path}` (key Uint64 NOT NULL, value Utf8, PRIMARY KEY (key){index_sql}) "
        "WITH (AUTO_PARTITIONING_BY_SIZE=DISABLED, AUTO_PARTITIONING_BY_LOAD=DISABLED, "
        "UNIFORM_PARTITIONS=1)"
    )


def documents(keys, revision, proof_key):
    # Deterministic varied text with roughly the review workload's 800 bytes per document.
    for key in keys:
        rng = random.Random((key << 24) + revision)
        prefix = "benchmarkproof " if key == proof_key else ""
        value = (prefix + " ".join(f"term{rng.randrange(512):04d}" for _ in range(100)))[:800]
        yield {"key": key, "value": value}


class Relay(threading.Thread):
    def __init__(self, primary, replica, seed_rows):
        super().__init__(daemon=True)
        self.primary = primary
        self.replica = replica
        self.seed_rows = seed_rows
        self.seed_seen = set()
        self.snapshot_done = threading.Event()
        self.stop_requested = threading.Event()
        self.apply_lock = threading.Lock()
        self.error = None

    def run(self):
        try:
            with self.primary.driver.topic_client.reader(TOPIC, consumer="benchmark") as reader:
                while not self.stop_requested.is_set():
                    try:
                        batch = reader.receive_batch(max_messages=1000, timeout=0.5)
                    except TimeoutError:
                        continue
                    if not batch:
                        continue
                    rows = {}
                    for message in batch.messages:
                        change = json.loads(message.data)
                        if "key" not in change:
                            continue
                        key = int(change["key"][0])
                        rows[key] = {"key": key, "value": change["update"]["value"]}
                    if rows:
                        with self.apply_lock:
                            self.replica.upsert(DESTINATION, list(rows.values()))
                    reader.commit(batch)
                    if not self.snapshot_done.is_set():
                        self.seed_seen.update(key for key in rows if key < self.seed_rows)
                        if len(self.seed_seen) == self.seed_rows:
                            self.snapshot_done.set()
        except Exception as error:
            self.error = error

    def check(self):
        if self.error is not None:
            raise RuntimeError("document relay failed") from self.error

    def stop(self):
        self.stop_requested.set()
        self.join(timeout=40)
        if self.is_alive():
            raise RuntimeError("document relay did not stop")
        self.check()


class Writer(threading.Thread):
    def __init__(self, primary, rows, batch, interval, first_key, key_count, batches=None):
        super().__init__(daemon=True)
        self.primary = primary
        self.stop_requested = threading.Event()
        self.samples = []
        self.rows, self.batch, self.interval = rows, batch, interval
        self.first_key, self.key_count, self.batches = first_key, key_count, batches
        self.error = None

    def run(self):
        due = time.monotonic()
        index = 0
        try:
            while not self.stop_requested.is_set() and (self.batches is None or index < self.batches):
                start_key = (index * self.batch) % self.key_count
                keys = [self.first_key + (start_key + offset) % self.key_count for offset in range(self.batch)]
                rows = list(documents(keys, index + 1, self.rows - 1))
                if self.stop_requested.wait(max(0, due - time.monotonic())):
                    break
                start = time.monotonic()
                retries = self.primary.upsert(SOURCE, rows)
                self.samples.append((start, time.monotonic(), retries))
                index += 1
                due += self.interval
        except Exception as error:
            self.error = error

    def collect(self, stop=False):
        if stop:
            self.stop_requested.set()
        self.join()
        if self.error is not None:
            raise RuntimeError("source workload failed") from self.error
        return self.samples


def probe_index(server, key, term="benchmarkproof"):
    rows = server.sql(f"SELECT key FROM `{DESTINATION}` VIEW idx "
                      f"WHERE FulltextMatch(value, '{term}')")
    return len(rows) == 1 and rows[0].key == key


def available(fn):
    try:
        return fn()
    except (ydb.issues.SchemeError, ydb.issues.NotFound, ydb.issues.Unavailable):
        return False
    except ydb.issues.BadRequest as error:
        if "Fulltext index is not specified" not in str(error) and "fulltext index 'idx' was not found" not in str(error):
            raise
        return False


def feeds_ready(primary, expected):
    feeds = primary.describe_changefeeds(SOURCE_TABLES)
    return [len(feeds[path]) for path in SOURCE_TABLES] == expected and all(
        state == "STATE_ENABLED" for table_feeds in feeds.values() for state in table_feeds.values()
    )


def counters(primary, replica):
    return time.monotonic(), primary.cpu(), replica.cpu(), time.process_time()


def summarize(start, end, samples, batch):
    samples = [(sent, done, retries) for sent, done, retries in samples
               if sent >= start[0] and done <= end[0]]
    latencies = sorted((done - sent) * 1000 for sent, done, _ in samples)
    seconds = end[0] - start[0]
    rows = len(latencies) * batch
    result = {
        "elapsed_seconds": seconds, "confirmed_rows": rows, "write_batches": len(latencies),
        "write_retries": sum(retries for _, _, retries in samples),
        "source_cpu_seconds": end[1] - start[1], "replica_cpu_seconds": end[2] - start[2],
        "python_cpu_seconds": end[3] - start[3],
        "source_average_cores": (end[1] - start[1]) / seconds,
        "replica_average_cores": (end[2] - start[2]) / seconds,
        "source_cpu_seconds_per_1000_rows": (end[1] - start[1]) * 1000 / rows if rows else None,
        "p50_ms": statistics.median(latencies) if rows else None,
        "p95_ms": latencies[math.ceil(0.95 * len(latencies)) - 1] if rows else None,
        "p99_ms": latencies[math.ceil(0.99 * len(latencies)) - 1] if rows else None,
        "write_latency_ms": latencies,
    }
    return result


def run_trial(args, mode, directory, masks):
    with contextlib.ExitStack() as stack:
        primary = Server(args.ydbd, args.config_template, directory / "primary", masks[0], args.feature_flags)
        replica = Server(args.ydbd, args.config_template, directory / "replica", masks[1], args.feature_flags)
        primary.start(stack)
        replica.start(stack)
        create_table(primary, SOURCE, index=True)
        if mode == "local":
            create_table(replica, DESTINATION)
        print(f"Seeding {args.rows} source documents", flush=True)
        for key in range(0, args.rows, args.batch_size):
            primary.upsert(SOURCE, list(documents(range(key, min(key + args.batch_size, args.rows)),
                                                  0, args.rows - 1)))
        time.sleep(args.warmup)
        print(f"Measuring {mode} bootstrap", flush=True)

        bootstrap_keys = (args.rows - 1) // 2
        writer = Writer(primary, args.rows, args.batch_size, args.interval, 0, bootstrap_keys)
        begin = counters(primary, replica)
        writer.start()
        relay = None
        local_build_seconds = None
        expected = [1, 1, 1, 1] if mode == "backing" else [1, 0, 0, 0]
        try:
            if mode == "backing":
                replica.sql(f"CREATE ASYNC REPLICATION `{ROOT}/replication` FOR `{SOURCE}` AS `{DESTINATION}` "
                            f"WITH (CONNECTION_STRING='{primary.endpoint}/?database={ROOT}', "
                            "TOKEN='root@builtin', INITIAL_SCAN=TRUE, CONSISTENCY_LEVEL='ROW')")
            else:
                primary.sql(f"ALTER TABLE `{SOURCE}` ADD CHANGEFEED documents "
                            "WITH (MODE='UPDATES', FORMAT='JSON', INITIAL_SCAN=TRUE)")
                primary.driver.topic_client.alter_topic(TOPIC, add_consumers=["benchmark"])
                relay = Relay(primary, replica, args.rows)
                relay.start()
                stack.callback(relay.stop)

                def copied():
                    relay.check()
                    return relay.snapshot_done.is_set() and feeds_ready(primary, expected)

                wait_until("copying initial rows via the document feed", copied, args.timeout)
                with relay.apply_lock:
                    build_start = time.monotonic()
                    replica.sql(f"ALTER TABLE `{DESTINATION}` ADD INDEX {INDEX}",
                                settings=ydb.BaseRequestSettings().with_timeout(args.timeout))
                    local_build_seconds = time.monotonic() - build_start
            wait_until("waiting for the initial document to appear in the replica index",
                       lambda: available(lambda: probe_index(replica, args.rows - 1)), args.timeout)
            first_index_query_seconds = time.monotonic() - begin[0]
            if mode == "backing":
                wait_until("waiting for all source initial scans to finish",
                           lambda: feeds_ready(primary, expected), args.timeout)
        finally:
            samples = writer.collect(stop=True)
        # Write the catch-up marker after the last bootstrap workload request.
        marker = 10**12
        primary.upsert(SOURCE, [{"key": marker, "value": "benchmarkcatchup"}])
        wait_until("waiting for the bootstrap catch-up marker",
                   lambda: probe_index(replica, marker, "benchmarkcatchup"), args.timeout, interval=0.1)
        bootstrap = summarize(begin, counters(primary, replica), samples, args.batch_size)
        bootstrap["first_index_query_seconds"] = first_index_query_seconds
        bootstrap["local_index_build_seconds"] = local_build_seconds
        time.sleep(args.warmup)

        # The bootstrap duration can differ. The timed steady-state workload has
        # identical pacing, row keys, text and request count in both variants.
        print(f"Measuring {args.batches} steady-state writes", flush=True)
        fixed_start = bootstrap_keys
        writer = Writer(primary, args.rows, args.batch_size, args.interval, fixed_start,
                        args.rows - 1 - fixed_start, args.batches)
        begin = counters(primary, replica)
        writer.start()
        samples = writer.collect()
        write_window_seconds = time.monotonic() - begin[0]

        final_key = fixed_start
        primary.upsert(SOURCE, [{"key": final_key, "value": "benchmarkfinal"}])
        marker_ack = time.monotonic()
        wait_until("waiting for the steady-state index update",
                   lambda: probe_index(replica, final_key, "benchmarkfinal"), args.timeout, interval=0.1)
        end = counters(primary, replica)
        steady = summarize(begin, end, samples, args.batch_size)
        steady["write_window_seconds"] = write_window_seconds
        steady["marker_visibility_seconds"] = end[0] - marker_ack
        if relay:
            relay.check()
        count = replica.sql(f"SELECT COUNT(*) AS n FROM `{DESTINATION}`")[0].n
        if count != args.rows + 1:
            raise RuntimeError(f"replica has {count} rows, expected {args.rows + 1}")
        feeds = primary.describe_changefeeds(SOURCE_TABLES)
        if [len(feeds[path]) for path in SOURCE_TABLES] != expected:
            raise RuntimeError(f"unexpected source changefeeds: {feeds}")
        return {"mode": mode, "bootstrap": bootstrap, "steady": steady,
                "verified_rows": count, "source_changefeeds": feeds}


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--ydbd", type=Path, required=True)
    parser.add_argument("--revision", help="source revision used to build ydbd")
    parser.add_argument("--config-template", type=Path, default=Path("ydb/deploy/local_binary/linux/config/ram.yaml"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--batch-size", type=int, default=1000)
    parser.add_argument("--batches", type=int, default=30)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--warmup", type=float, default=5)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=240)
    parser.add_argument("--mode", choices=("both", "backing", "local"), default="both")
    args = parser.parse_args()
    args.ydbd = args.ydbd.resolve(strict=True)
    args.config_template = args.config_template.resolve(strict=True)
    args.feature_flags = {
        "enable_compact_fulltext_index": True,
        "enable_async_replication_schema_changes": True,
        "enable_change_feed_driven_index_builds": True,
    }
    if min(args.rows, args.batch_size, args.batches, args.repeats) < 1:
        parser.error("row, batch and repeat counts must be positive")
    if args.rows < 2 * args.batch_size + 1:
        parser.error("seed rows must hold two disjoint write batches and the probe row")
    if args.interval <= 0 or args.timeout <= 0 or args.warmup < 0:
        parser.error("interval and timeout must be positive and warmup must be nonnegative")

    cores = sorted(os.sched_getaffinity(0))
    if len(cores) < 9:
        parser.error("the experiment needs at least nine logical CPUs")
    masks = cores[:4], cores[4:8]
    client_cores = cores[8:10]
    os.sched_setaffinity(0, set(client_cores))
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    run_id = uuid4().hex[:8]
    with args.ydbd.open("rb") as binary:
        digest = hashlib.file_digest(binary, "sha256").hexdigest()
    cpu_model = next((line.partition(":")[2].strip()
                      for line in Path("/proc/cpuinfo").read_text().splitlines()
                      if line.startswith("model name")), None)
    results = {
        "cpu_model": cpu_model,
        "host_logical_cpus": len(cores),
        "python_version": platform.python_version(),
        "settings": {key: value for key, value in vars(args).items()
                     if key not in {"ydbd", "config_template", "output"}},
        "ydbd_sha256": digest,
        "config_template_sha256": hashlib.sha256(args.config_template.read_bytes()).hexdigest(),
        "server_cpu_sets": masks,
        "client_cpu_set": client_cores,
        "trials": [],
    }
    for repeat in range(args.repeats):
        order = ["backing", "local"] if repeat % 2 == 0 else ["local", "backing"]
        if args.mode != "both":
            order = [args.mode]
        for mode in order:
            print(f"Starting pair {repeat + 1}, {mode}", flush=True)
            trial = run_trial(args, mode, output / f"{run_id}-{repeat + 1}-{mode}", masks)
            trial["pair"] = repeat + 1
            results["trials"].append(trial)
            (output / f"results-{run_id}.json").write_text(json.dumps(results, indent=2) + "\n")
            print(json.dumps({k: {n: v for n, v in trial[k].items() if n != "write_latency_ms"}
                              for k in ("bootstrap", "steady")}), flush=True)


if __name__ == "__main__":
    main()
