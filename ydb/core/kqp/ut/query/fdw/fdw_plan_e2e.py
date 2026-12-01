#!/usr/bin/env python3
r"""Exercise the KQP FDW plan cache on an isolated, single-node test database.

    python3 fdw_plan_e2e.py --test-binary ydb/core/kqp/ut/query/ydb-core-kqp-ut-query

    python3 fdw_plan_e2e.py --connection grpc://host.containers.internal:32571/Root \
        --monitor http://127.0.0.1:32572 --forward-loopback 32571

The connection is relative to the PostgreSQL container. The monitoring URL is
relative to this script. The node must run the branch with the legacy optimizer.
For an older YDB, --baseline validates data and pushdown without the counter.
"""
import argparse
import contextlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid

IMAGE = ("cr.yandex/crpoqci69l9h8qvt13s2/ydb-pg-extension"
         "@sha256:d20b8343efbfe0ee7e1acf03a67aeba0eae28823e44fe44823e49290366f003c")
COUNTER = "table.query.compilation.fdw_temp_table_plan_hits"
TEMP = ("fdw_e2e_a", "fdw_e2e_b", "fdw_e2e_c", "fdw_e2e_d")


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def counter(monitor):
    url = monitor.rstrip("/") + "/counters/counters=ydb/json"
    with urllib.request.urlopen(url, timeout=10) as response:
        sensors = json.load(response)["sensors"]
    values = [s["value"] for s in sensors if s["labels"].get("name") == COUNTER]
    require(len(values) == 1, f"Expected one {COUNTER} at {url}, got {values}")
    return int(values[0])


@contextlib.contextmanager
def postgres(args):
    name = "fdw-plan-e2e-" + uuid.uuid4().hex[:12]
    cmd = ["podman", "run", "--detach", "--name", name, "--user", "postgres"]
    if args.network:
        cmd += ["--network", args.network]
    cmd += ["--entrypoint", "sh", args.image, "-ec",
            'initdb -D /tmp/fdw-pgdata -A trust >/dev/null; exec postgres -D /tmp/fdw-pgdata "$@"',
            "postgres"]
    for setting in ["listen_addresses=", "shared_preload_libraries=ydb_fdw",
                    "ydb_fdw.send_settings_on_start=off", "ydb.wait_initialization_on_connect=off",
                    "ydb.scheme_sync_interval_seconds=0", "ydb_fdw.run_ydb_analyze=off",
                    "ydb_fdw.query_tag_info=off", "ydb_fdw.enable_own_notices=off"]:
        cmd += ["-c", setting]
    subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL)
    try:
        for _ in range(120):
            if subprocess.run(["podman", "exec", name, "pg_isready", "-q"]).returncode == 0:
                break
            time.sleep(0.5)
        else:
            subprocess.run(["podman", "logs", "--tail", "20", name])
            raise RuntimeError("PostgreSQL failed to start")
        if args.forward_loopback:
            # TKikimrRunner advertises localhost in endpoint discovery. Inside the
            # macOS VM, forward that address to the same gRPC port on the host.
            for address in ("127.0.0.1", "::1"):
                subprocess.run(["podman", "exec", "-d", name, "perl", "-MIO::Socket::IP",
                                "-MIO::Select", "-e", LOOPBACK_PROXY, address,
                                str(args.forward_loopback)], check=True, stdout=subprocess.DEVNULL)
        yield name
    finally:
        subprocess.run(["podman", "rm", "--force", "--volumes", name],
                       stdout=subprocess.DEVNULL, check=False)


LOOPBACK_PROXY = r"""
my ($host, $port) = @ARGV;
my $listener = IO::Socket::IP->new(LocalHost => $host, LocalPort => $port,
                                    Listen => 16, ReuseAddr => 1) or die $@;
$SIG{CHLD} = 'IGNORE';
while (my $client = $listener->accept) {
    my $pid = fork; defined $pid or die $!;
    next if $pid;
    close $listener;
    my $peer = IO::Socket::IP->new(PeerHost => 'host.containers.internal', PeerPort => $port) or exit 1;
    my $readable = IO::Select->new($client, $peer);
    while ($readable->count) {
        for my $src ($readable->can_read) {
            my $dst = fileno($src) == fileno($peer) ? $client : $peer;
            my $length = sysread($src, my $buffer, 65536);
            exit 1 unless defined $length;
            if (!$length) { $readable->remove($src); shutdown($dst, 1); next; }
            for (my $pos = 0; $pos < $length;) {
                my $sent = syswrite($dst, $buffer, $length - $pos, $pos) or exit 1;
                $pos += $sent;
            }
        }
    }
    exit 0;
}
"""


class Session:
    def __init__(self, process):
        self.process = process
        self.marker = "end_" + uuid.uuid4().hex

    def sql(self, sql):
        self.process.stdin.write(sql + ";\n\\echo " + self.marker + "\n")
        self.process.stdin.flush()
        result = []
        for line in self.process.stdout:
            line = line.rstrip("\n")
            if line == self.marker:
                return result
            result.append(line)
        raise RuntimeError(f"psql exited {self.process.wait()} while running {sql}")

    def check_plan(self, query, paths):
        plan = json.loads("\n".join(self.sql("EXPLAIN (COSTS OFF, VERBOSE, FORMAT JSON) " + query)))[0]["Plan"]
        require(plan["Node Type"] == "Foreign Scan", f"Join was not pushed down: {plan}")
        yql = plan.get("YDB Query", "")
        for path in paths:
            require("`" + path + "`" in yql, f"No physical table {path} in FDW query: {yql}")
        require(" JOIN " in yql, f"No JOIN in FDW query: {yql}")
        print(yql, flush=True)


def run(args, container):
    regular = "fdw_plan_e2e_" + uuid.uuid4().hex[:12]
    command = ["podman", "exec", "-i", container, "psql", "-XAtq", "-U", "postgres",
               "-v", "ON_ERROR_STOP=1", "-v", "connection=" + args.connection]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True, bufsize=1) as proc:
        session = Session(proc)
        created = False
        try:
            session.sql("CREATE EXTENSION ydb_fdw")
            session.sql("CREATE SERVER ydb FOREIGN DATA WRAPPER ydb_fdw OPTIONS "
                        "(connection_string :'connection', redirect_ddl 'shadow')")
            session.sql("SET statement_timeout = '45s'")
            for setting in ["temp_tables_mode = 'temp_to_ydb'", "temp_table_pool = on",
                            "temp_table_pool_storage = local", "transaction_mode = 'serializable_rw'",
                            "synthetic_pk_bigserial = on", "query_tag_info = off",
                            "enable_own_notices = off", "temp_table_gc_threads = 0"]:
                session.sql("SET ydb_fdw." + setting)
            print("PostgreSQL", *session.sql("SHOW server_version"), "FDW",
                  *session.sql("SELECT extversion FROM pg_extension WHERE extname='ydb_fdw'"), flush=True)
            for table, value in zip(TEMP, [11, 22, 33, 44]):
                session.sql(f"CREATE TEMP TABLE {table} (k integer PRIMARY KEY, v integer)")
                session.sql(f"INSERT INTO {table} VALUES (1, {value})")
            paths = [session.sql(f"SELECT ydb_fdw_temp_pool_path('{table}'::regclass)")[0]
                     for table in TEMP]
            require(len(set(paths)) == 4 and all(re.fullmatch(r"(?:.*/)?_temp/_pool_\d+", p) for p in paths),
                    f"Expected four distinct physical FDW tables, got {paths}")
            print("Physical tables", dict(zip(TEMP, paths)), flush=True)
            session.sql(f"CREATE TABLE {regular} (k integer PRIMARY KEY, v integer)")
            created = True
            session.sql(f"INSERT INTO {regular} VALUES (1, 77)")
            a, b, c, d = TEMP

            def check(label, left, right, expected, table_paths, delta):
                query = f"SELECT l.v, r.v FROM {left} l JOIN {right} r ON l.k = r.k"
                session.check_plan(query, table_paths)
                check_read(label, query, expected, delta)

            def check_read(label, query, expected, delta):
                before = counter(args.monitor) if args.monitor else None
                actual = session.sql(query)
                require(actual == [expected], f"{label} returned {actual}, expected {expected}")
                if args.monitor:
                    after = counter(args.monitor)
                    print(f"{label}: {actual[0]}, hits {before} -> {after}", flush=True)
                    if delta is not None:
                        require(after - before == delta,
                                f"{label}: expected hit delta {delta}, got {after-before}")
                else:
                    print(f"{label}: {actual[0]}", flush=True)

            check("A JOIN B", a, b, "11|22", paths[:2], None)
            check("C JOIN D", c, d, "33|44", paths[2:], 1)
            regular_path = "public/" + regular
            check("A JOIN regular", a, regular, "11|77", (paths[0], regular_path), 0)
            check("C JOIN regular", c, regular, "33|77", (paths[2], regular_path), 1)
            check_read("Regular SELECT", f"SELECT v FROM {regular} WHERE k=1", "77", 0)
        finally:
            if created:
                subprocess.run(command[:-2] + ["-c", f"DROP TABLE IF EXISTS {regular}"],
                               check=False, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL)
            proc.stdin.close()
    print("PASS" if args.monitor else "BASELINE PASS (data and FDW pushdown)", flush=True)


@contextlib.contextmanager
def endpoint(args):
    if not args.test_binary:
        yield
        return
    with tempfile.TemporaryDirectory(prefix="fdw-endpoint-") as workdir:
        ready = Path(workdir) / "ready.json"
        launcher = Path(__file__).with_name("start_kqp_test_node.py")
        cmd = [sys.executable, str(launcher), str(args.test_binary), "--ready-file", str(ready)]
        if args.baseline:
            cmd.append("--baseline")
        with subprocess.Popen(cmd) as node:
            try:
                while not ready.exists():
                    require(node.poll() is None, "YDB test node exited during startup")
                    time.sleep(0.25)
                ports = json.loads(ready.read_text())
                args.forward_loopback = ports["grpc_port"]
                args.connection = f"grpc://host.containers.internal:{args.forward_loopback}/Root"
                if not args.baseline:
                    args.monitor = f"http://127.0.0.1:{ports['monitor_port']}"
                yield
            finally:
                node.terminate()


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--test-binary", type=Path, help="Start a native KQP test node from this binary (macOS)")
    target.add_argument("--connection", help="FDW connection string to the test database")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--monitor", help="YDB monitoring HTTP base URL on the host")
    mode.add_argument("--baseline", action="store_true", help="Only check SQL results and join pushdown")
    parser.add_argument("--network", help="Podman network for the PostgreSQL container")
    parser.add_argument("--forward-loopback", type=int, metavar="PORT",
                        help="Relay the native TKikimrRunner localhost gRPC endpoint on macOS")
    parser.add_argument("--image", default=IMAGE, help="PostgreSQL with ydb_fdw, defaults to stock c503bef")
    args = parser.parse_args()
    if args.connection and not (args.baseline or args.monitor):
        parser.error("--connection requires --monitor or --baseline")
    if args.test_binary and (args.monitor or args.forward_loopback):
        parser.error("--test-binary discovers gRPC and monitoring ports automatically")
    with endpoint(args):
        if args.monitor:
            counter(args.monitor)
        with postgres(args) as container:
            run(args, container)


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        sys.exit(str(error))
