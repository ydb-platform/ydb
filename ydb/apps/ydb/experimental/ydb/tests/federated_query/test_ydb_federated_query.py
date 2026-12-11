import json
import os

import pytest
import yatest.common
from google.protobuf import text_format

from ydb.public.api.protos.draft import fq_pb2 as fq
from ydb.tests.tools.fq_runner.kikimr_utils import DefaultConfigExtension, start_kikimr


@pytest.fixture(scope="module")
def yq(request):
    with start_kikimr(request, [DefaultConfigExtension("")]) as cluster:
        cluster.control_plane.wait_bootstrap(1)

        def run(*args):
            cmd = [
                yatest.common.binary_path("ydb/apps/ydb/experimental/ydb/ydb"),
                "-e", "grpc://" + cluster.endpoint(), "-d", cluster.control_plane.tenant_name,
                "--y-scope", "yandexcloud://my_folder", "experimental", "yq", *args,
            ]
            return yatest.common.execute(cmd, env=dict(os.environ, YDB_TOKEN="root@builtin"), timeout=90).std_out.decode()

        yield run


def response(output, message):
    body = output.split("Response:\nSuccess\n", 1)
    assert len(body) == 2, output
    return text_format.Parse(body[1], message)


def test_run_saved_report(yq, tmp_path):
    draft = tmp_path / "report.sql"
    draft.write_text("SELECT 1 AS total;")
    created = yq("query", "create", "--name", "weekly", "--file", str(draft), "--mode", "SAVE")
    query_id = response(created, fq.CreateQueryResult()).query_id
    saved = response(yq("query", "describe", "--id", query_id), fq.DescribeQueryResult()).query
    assert saved.content.text == draft.read_text()
    assert saved.content.name == "weekly"
    assert saved.content.acl.visibility == fq.Acl.PRIVATE

    published = "SELECT * FROM AS_TABLE([<|total:'week-46'|>, <|total:'week-47'|>]) ORDER BY total;"
    completed = yq("query", "modify", "--id", query_id, "--name", "weekly", "--script", published,
                   "--visibility", "SCOPE", "--revision", str(saved.meta.common.revision), "--wait")
    assert query_id in completed and "week-46" in completed and "week-47" in completed
    page = yq("query", "result", "data", "--id", query_id, "--index", "0", "--offset", "1", "--limit", "1", "--wait")
    assert "week-47" in page and "week-46" not in page
    status = response(yq("query", "status", "--id", query_id), fq.GetQueryStatusResult())
    assert status.status == fq.QueryMeta.COMPLETED
    jobs = response(yq("query", "job", "list", "--id", query_id, "--created-by-me"), fq.ListJobsResult()).job
    job, = jobs
    execution = response(yq("job", "describe", "--id", job.meta.id), fq.DescribeJobResult()).job
    assert execution.text == published
    response(yq("query", "delete", "--id", query_id), fq.DeleteQueryResult())
    assert not response(yq("query", "list"), fq.ListQueriesResult()).query


def test_publish_and_remove_object_storage_binding(yq, tmp_path):
    created = yq("connection", "create", "objectstorage", "--name", "archive", "--bucket", "old-bucket", "--current-iam")
    connection_id = response(created, fq.CreateConnectionResult()).connection_id
    info = response(yq("connection", "describe", "--id", connection_id), fq.DescribeConnectionResult()).connection
    assert info.content.setting.object_storage.bucket == "old-bucket"

    response(yq("connection", "modify", "objectstorage", "--id", connection_id, "--name", "archive",
                "--bucket", "sales-bucket", "--current-iam", "--revision", str(info.meta.revision)),
             fq.ModifyConnectionResult())
    info = response(yq("connection", "describe", "--id", connection_id), fq.DescribeConnectionResult()).connection
    assert info.content.setting.object_storage.bucket == "sales-bucket"
    definition = tmp_path / "binding.json"
    definition.write_text(json.dumps({"content": {
        "connectionId": connection_id,
        "setting": {"objectStorage": {"subset": [{
            "pathPattern": "sales/*.csv", "format": "csv_with_names",
            "schema": {"column": [{"name": "amount", "type": {"typeId": "UINT64"}}]},
        }]}},
    }}))
    created = yq("binding", "create", "--name", "sales", "--json", str(definition))
    binding_id = response(created, fq.CreateBindingResult()).binding_id
    response(yq("binding", "modify", "--id", binding_id, "--name", "annual_sales", "--json", str(definition)),
             fq.ModifyBindingResult())
    listed = yq("connection", "binding", "list", "--id", connection_id, "--name", "annual", "--created-by-me")
    entry, = response(listed, fq.ListBindingsResult()).binding
    assert (entry.meta.id, entry.name, entry.connection_id) == (binding_id, "annual_sales", connection_id)
    info = response(yq("binding", "describe", "--id", binding_id), fq.DescribeBindingResult()).binding
    subset, = info.content.setting.object_storage.subset
    assert (subset.path_pattern, subset.format, subset.schema.column[0].name) == ("sales/*.csv", "csv_with_names", "amount")
    response(yq("binding", "delete", "--id", binding_id, "--revision", str(info.meta.revision)), fq.DeleteBindingResult())
    response(yq("connection", "delete", "--id", connection_id), fq.DeleteConnectionResult())
    assert not response(yq("connection", "list", "--name", "archive"), fq.ListConnectionsResult()).connection


def test_rotate_reporting_connection(yq):
    options = ["--name", "reporting", "--current-iam", "--db-name", "metrics", "--login", "reader"]
    created = yq("connection", "create", "clickhouse", *options, "--db-id", "old-cluster", "--pwd", "first-secret")
    assert "first-secret" not in created
    connection_id = response(created, fq.CreateConnectionResult()).connection_id
    before = response(yq("connection", "describe", "--id", connection_id), fq.DescribeConnectionResult()).connection
    assert before.content.setting.clickhouse_cluster.database_id == "old-cluster"
    modified = yq("connection", "modify", "clickhouse", *options, "--id", connection_id,
                  "--db-id", "new-cluster", "--pwd", "second-secret", "--revision", str(before.meta.revision))
    assert "second-secret" not in modified
    response(modified, fq.ModifyConnectionResult())
    output = yq("connection", "describe", "--id", connection_id)
    assert "second-secret" not in output
    after = response(output, fq.DescribeConnectionResult()).connection
    assert after.meta.revision > before.meta.revision
    assert after.content.setting.clickhouse_cluster.database_id == "new-cluster"
    assert after.content.setting.clickhouse_cluster.database_name == "metrics"
    response(yq("connection", "delete", "--id", connection_id), fq.DeleteConnectionResult())


def test_verify_stream_connection_before_sharing(yq):
    endpoint = os.environ["YDB_ENDPOINT"]
    database = os.environ["YDB_DATABASE"]
    location = ["--endpoint", endpoint, "--database", database]
    response(yq("connection", "test", "datastreams", "--current-iam", *location), fq.TestConnectionResult())
    created = yq("connection", "create", "datastreams", "--name", "events", "--current-iam",
                 "--shared-reading", *location)
    connection_id = response(created, fq.CreateConnectionResult()).connection_id
    before = response(yq("connection", "describe", "--id", connection_id), fq.DescribeConnectionResult()).connection
    assert before.content.acl.visibility == fq.Acl.PRIVATE
    assert before.content.setting.data_streams.shared_reading
    response(yq("connection", "modify", "datastreams", "--id", connection_id, "--name", "events",
                "--revision", str(before.meta.revision), "--sa", "event-reader", "--visibility", "SCOPE", *location),
             fq.ModifyConnectionResult())
    after = response(yq("connection", "describe", "--id", connection_id), fq.DescribeConnectionResult()).connection
    assert after.content.acl.visibility == fq.Acl.SCOPE
    settings = after.content.setting.data_streams
    assert (settings.endpoint, settings.database, settings.auth.service_account.id) == (endpoint, database, "event-reader")
    response(yq("connection", "delete", "--id", connection_id), fq.DeleteConnectionResult())
