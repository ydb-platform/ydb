import json
import shlex

import pytest
import yatest.common

from ydb.tests.functional.ydb_cli.ydb_cli_helpers import ydb_bin


@pytest.fixture
def experimental_cli(ydb_endpoint, ydb_database):
    binary = ydb_bin()
    return [binary, "-e", "grpc://" + ydb_endpoint, "-d", ydb_database, "experimental"]


def test_generate_and_fetch_sales_report(experimental_cli, ydb_database, ydb_client_session, tmp_path):
    """Generate example sales in batches, then submit and retrieve a report as an asynchronous script."""
    def cli(*args):
        return yatest.common.execute(experimental_cli + list(args))

    with ydb_client_session(ydb_database).checkout() as session:
        session.execute_scheme("""
            CREATE TABLE sales (
                id Uint64 NOT NULL, quantity Uint64, category Utf8, details Json,
                PRIMARY KEY (id)
            );
        """)
    cli("generate", "numbers", "--path", f"{ydb_database}/sales", "--num-rows", "6", "--batch-rows", "2",
        "--threads", "2", "--max-in-flight", "2")

    query = tmp_path / "sales report.yql"
    query.write_text("""
        DECLARE $first AS Uint64;
        SELECT id, quantity, category, JSON_VALUE(details, "$.a") AS label
        FROM sales WHERE id >= $first ORDER BY id;
    """)
    started = cli("sql-operation", "execute", "--file", str(query), "--param", "$first=3")
    hint = next(line for line in started.std_err.decode().splitlines() if line.startswith("To wait for completion only: "))
    wait = shlex.split(hint.split(": ", 1)[1])
    operation_id = wait[-1]
    assert wait[:-1] == experimental_cli + ["sql-operation", "wait"]
    assert b"Operation completed." in yatest.common.execute(wait).std_err
    status = json.loads(cli("sql-operation", "get", operation_id, "--format", "proto-json-base64").std_out)
    assert (status["id"], status["ready"], status["status"]) == (operation_id, True, "SUCCESS")
    rows = cli("sql-operation", "fetch", operation_id, "--format", "json-unicode").std_out.splitlines()
    assert [json.loads(row) for row in rows] == [
        {"id": i, "quantity": i, "category": str(i), "label": str(i)} for i in range(3, 6)
    ]
    cli("sql-operation", "forget", operation_id)
    remaining = json.loads(cli("sql-operation", "list", "--format", "proto-json-base64").std_out)
    assert all(item["id"] != operation_id for item in remaining.get("operations", []))


def test_inspect_and_profile_scan(experimental_cli, ydb_database, ydb_client_session, tmp_path):
    with ydb_client_session(ydb_database).checkout() as session:
        session.execute_scheme("CREATE TABLE ledger (id Uint64, amount Int32, PRIMARY KEY (id));")
        session.transaction().execute("UPSERT INTO ledger (id, amount) VALUES (1, 10), (2, 13);", commit_tx=True)
    query = tmp_path / "ledger.sql"
    query.write_text("SELECT SUM(amount) AS total FROM ledger;")

    def cli(*args):
        return yatest.common.execute(experimental_cli + list(args)).std_out.decode()

    explain = ["explain", "--type", "scan", "--file", str(query)]
    pretty = cli(*explain, "--format", "pretty")
    assert "ledger" in pretty and "Aggregate" in pretty
    dot = cli(*explain, "--format", "dot")
    assert "digraph Query" in dot and 'label="ResultSet' in dot and " -> " in dot
    profile = tmp_path / "profile.txt"
    result = cli("streamquery", "--file", str(query), "--profile", str(profile))
    assert result.splitlines()[0].strip() == "total;"
    assert result.splitlines()[1].strip() == "[23];"
    assert "ledger" in profile.read_text()
    analyzed = json.loads(cli("sql", "--file", str(query), "--explain-analyze", "--format", "json-unicode"))
    assert analyzed["meta"]["type"] == "query"
    stages = [analyzed["Plan"]]
    reads = []
    while stages:
        stage = stages.pop()
        stages.extend(stage.get("Plans", []))
        reads.extend(table["ReadRows"]["Sum"] for table in stage.get("Stats", {}).get("Table", [])
                     if table["Path"] == f"{ydb_database}/ledger")
    assert sum(reads) == 2, reads
