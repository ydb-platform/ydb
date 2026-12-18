import json
import logging
import os
from contextlib import ExitStack

import boto3
import grpc
import pytest
import ydb

from ydb.public.api.grpc import ydb_keyvalue_v1_pb2_grpc, ydb_table_v1_pb2_grpc
from ydb.public.api.grpc.draft import ydb_replication_v1_pb2_grpc
from ydb.public.api.protos import ydb_keyvalue_pb2, ydb_operation_pb2, ydb_table_pb2
from ydb.public.api.protos.draft import ydb_replication_pb2
from ydb.tests.functional.replication.data_read_only.fixtures import (
    ADMIN,
    AUTH,
    DESTINATION,
    FROZEN_WRITES,
    RPC_TIMEOUT,
    SOURCE,
    TIMEOUT,
    database,
    query,
    run_s3_operation,
    set_data_read_only,
    wait_for_cms_operation,
)
from ydb.tests.library.common.wait_for import wait_for

logger = logging.getLogger(__name__)

RECORDS = "objects/nested/records"
SERIALS = "objects/serials"
LOCAL_COPY = "objects/local_copy"
TRANSFER_OUTPUT = "objects/transfer_output"
EVENTS = "objects/events"
OUTPUT = "objects/output"
CDC = "audit_feed"
CONSUMER = "app"
REPLICATION = f"{DESTINATION}/migration"
COLLECTION = ".backups/collections/migration_collection"
POOL = ".metadata/workload_manager/pools/migration_pool"
CLASSIFIER_QUERY = (
    'SELECT ResourcePool FROM `.sys/resource_pool_classifiers` WHERE Name = "migration_classifier"u;'
)
FROZEN_SCHEMA = "Database is frozen for schema changes"

INDEX_READS = {
    "by_value": 'WHERE value = "record-1"',
    "by_unique": 'WHERE tag = "tag-1"',
    "by_async": 'WHERE value = "record-1"',
    "by_json": "WHERE JSON_EXISTS(doc, '$.marker')",
    "by_text": 'WHERE FulltextMatch(body, "migrationmarker")',
    "by_relevance": 'WHERE FulltextMatch(body, "migrationmarker")',
    "by_vector": "ORDER BY Knn::EuclideanDistance(embedding, Knn::ToBinaryStringFloat([1.0f, 0.0f])) LIMIT 1",
    "by_hnsw": "ORDER BY Knn::EuclideanDistance(embedding, Knn::ToBinaryStringFloat([1.0f, 0.0f])) LIMIT 1",
}
INDEX_NAMES = INDEX_READS.keys() | {"__ydb_unique_row_id"}
# Async replication support: https://st.yandex-team.ru/KIKIMR-27545.
# Backup/restore support and selection by the CLI: https://st.yandex-team.ru/KIKIMR-28302.
NON_TARGET_OBJECTS = {
    "catalog_view",
    "coordination",  # KIKIMR-25711, KIKIMR-27791: backup disabled by default.
    "empty",  # KIKIMR-25712: empty directories are not backed up.
    # KIKIMR-27791: the legacy recursive CLI selection omits these objects.
    "external_records",
    "ingest",
    "local_replication",
    "object_storage",
    # Secret backup/import: https://st.yandex-team.ru/KIKIMR-28001 and KIKIMR-28003.
    "s3_access_key",
    "s3_secret_key",
    "streaming",
}


def unpack(operation, result):
    assert operation.ready, operation
    ydb.issues._process_response(operation)
    assert operation.result.Unpack(result), operation
    return result


def describe_table(channel, database_path, table):
    stub = ydb_table_v1_pb2_grpc.TableServiceStub(channel)
    operation = stub.DescribeTable(
        ydb_table_pb2.DescribeTableRequest(path=f"{database_path}/{table}"),
        metadata=AUTH + (("x-ydb-database", database_path),),
        timeout=RPC_TIMEOUT,
    ).operation
    return unpack(operation, ydb_table_pb2.DescribeTableResult())


def describe_replication(channel, database_path, path):
    stub = ydb_replication_v1_pb2_grpc.ReplicationServiceStub(channel)
    operation = stub.DescribeReplication(
        ydb_replication_pb2.DescribeReplicationRequest(path=path),
        metadata=AUTH + (("x-ydb-database", database_path),),
        timeout=RPC_TIMEOUT,
    ).operation
    result = unpack(operation, ydb_replication_pb2.DescribeReplicationResult())
    if result.WhichOneof("state") == "error":
        logger.error("Replication %s entered Error: %s", path, result)
        pytest.fail(f"Replication {path} entered Error: {result.error.issues}")
    for item in result.items:
        for issue in item.issues:
            # The controller can explicitly report skipping an index it cannot copy.
            assert issue.severity == 2, item
            assert issue.message.startswith("Source index was left out of the destination:"), item
    return result


def rows(pool, path):
    result = query(pool, f"SELECT id, value FROM `{path}` ORDER BY id;")
    return [(row.id, row.value) for row in result[0].rows]


def wait_for_rows(pool, path, expected, *, replication_state=None):
    def caught_up():
        if replication_state is not None:
            replication_state()
        try:
            return rows(pool, path) == expected
        except (ydb.SchemeError, ydb.NotFound):
            return False

    assert wait_for(caught_up, timeout_seconds=TIMEOUT), (path, expected)


def write_topic(driver, database_path, topic, message):
    with driver.topic_client.writer(f"{database_path}/{topic}", partition_id=0) as writer:
        writer.write_with_ack(message, timeout=RPC_TIMEOUT)


def assert_topic_messages(driver, database_path, topic, expected):
    with driver.topic_client.reader(f"{database_path}/{topic}", consumer=CONSUMER) as reader:
        for offset, payload in enumerate(expected):
            message = reader.receive_message(timeout=TIMEOUT)
            assert (message.partition_id, message.offset, message.data) == (0, offset, payload), topic


def write_record(pool, key):
    document = '{"marker": true}' if key == 1 else '{"other": true}'
    text = "migrationmarker" if key == 1 else "different text"
    query(
        pool,
        f'''
        UPSERT INTO `{RECORDS}` (id, shard, value, tag, body, doc, embedding) VALUES (
            {key}u, 0u, "record-{key}"u, "tag-{key}"u, "{text}", JsonDocument('{document}'),
            Untag(Knn::ToBinaryStringFloat([{key}.0f, 0.0f]), "FloatVector")
        );
        ''',
    )


def create_indexed_table(pool, *, local_bloom, include_hnsw):
    bloom_index = ""
    if local_bloom is not None:
        settings = "" if local_bloom == "default" else " WITH (false_positive_probability = 0.123)"
        bloom_index = f"INDEX by_prefix LOCAL USING bloom_filter ON (id){settings},"
    query(
        pool,
        f'''
        CREATE TABLE `{RECORDS}` (
            id Uint64 NOT NULL, shard Uint64 NOT NULL,
            value Utf8, tag Utf8, body String, doc JsonDocument, embedding String,
            INDEX by_value GLOBAL ON (value),
            INDEX by_unique GLOBAL UNIQUE SYNC ON (tag),
            INDEX by_async GLOBAL ASYNC ON (value),
            {bloom_index}
            INDEX by_json GLOBAL USING json ON (doc),
            INDEX by_text GLOBAL USING fulltext_plain ON (body)
                WITH (tokenizer=whitespace, use_filter_lowercase=true),
            INDEX by_relevance GLOBAL USING fulltext_relevance ON (body)
                WITH (tokenizer=whitespace, use_filter_lowercase=true),
            PRIMARY KEY (id, shard)
        ) WITH (KEY_BLOOM_FILTER = ENABLED);
        ''',
    )
    query(pool, f"ALTER TABLE `{RECORDS}` ADD CHANGEFEED {CDC} WITH (MODE = 'UPDATES', FORMAT = 'JSON');")
    query(pool, f"ALTER TOPIC `{RECORDS}/{CDC}` ADD CONSUMER {CONSUMER};")
    write_record(pool, 1)
    write_record(pool, 2)
    vector_indexes = [("by_vector", "vector_kmeans_tree", "")]
    if include_hnsw:
        vector_indexes.append(("by_hnsw", "hnsw", ", min_rows = 1, autoupdate = false"))
    for name, kind, options in vector_indexes:
        query(
            pool,
            f"ALTER TABLE `{RECORDS}` ADD INDEX {name} GLOBAL USING {kind} ON (embedding) "
            "WITH (distance = euclidean, vector_type = float, vector_dimension = 2, "
            f"clusters = 2, levels = 1{options});",
            timeout=TIMEOUT,
        )


def assert_indexes(pool, channel, database_path, *, expected_names, local_bloom):
    indexes = {index.name: index for index in describe_table(channel, database_path, RECORDS).indexes}
    actual = set(indexes)
    assert actual == expected_names, (actual, expected_names)
    if local_bloom == "custom":
        assert indexes["by_prefix"].local_bloom_filter_index.false_positive_probability == pytest.approx(0.123)
    logger.info("Indexes on %s: %s", database_path, sorted(actual))
    for name in sorted(actual & INDEX_READS.keys()):
        sql = f"SELECT id FROM `{RECORDS}` VIEW {name} {INDEX_READS[name]};"

        def index_rows():
            if name == "by_async":
                with pool.checkout(timeout=RPC_TIMEOUT) as session:
                    result = session.transaction(ydb.QueryStaleReadOnly()).execute(sql, commit_tx=True)
                    return [row.id for result_set in result for row in result_set.rows]
            return [row.id for row in query(pool, sql)[0].rows]

        assert wait_for(lambda: index_rows() == [1], timeout_seconds=TIMEOUT), name
    return actual


def create_pipelines(pool, driver, channel, endpoint):
    connection = json.dumps(f"grpc://{endpoint}/?database={SOURCE}")
    for path in (EVENTS, OUTPUT):
        query(pool, f"CREATE TOPIC `{path}` (CONSUMER {CONSUMER});")
    query(pool, f"CREATE TABLE `{TRANSFER_OUTPUT}` (id Uint64 NOT NULL, value Utf8, PRIMARY KEY (id));")
    query(
        pool,
        f'''
        CREATE TRANSFER `objects/ingest` FROM `{EVENTS}` TO `{TRANSFER_OUTPUT}`
        USING ($msg) -> {{ RETURN [<| id: CAST($msg._offset AS Uint64), value: CAST($msg._data AS Utf8) |>]; }}
        WITH (ENDPOINT = "{endpoint}", DATABASE = "{SOURCE}", TOKEN = "{ADMIN}",
              BATCH_SIZE_BYTES = 2048, FLUSH_INTERVAL = Interval("PT1S"));
        ''',
    )
    query(
        pool,
        f'''
        CREATE STREAMING QUERY `objects/streaming` WITH (RUN = FALSE) AS DO BEGIN
            INSERT INTO `{OUTPUT}` SELECT Data FROM `{EVENTS}` WITH (FORMAT = "raw", SCHEMA (Data String NOT NULL));
        END DO;
        ''',
    )
    write_topic(driver, SOURCE, EVENTS, b"input")
    write_topic(driver, SOURCE, OUTPUT, b"output")
    wait_for_rows(pool, TRANSFER_OUTPUT, [(0, "input")])

    query(pool, f"CREATE TABLE `{SERIALS}` (id BigSerial, value Utf8, PRIMARY KEY (id));")
    query(pool, f'UPSERT INTO `{SERIALS}` (value) VALUES ("auto-generated id"u);')
    serial_rows = rows(pool, SERIALS)
    assert len(serial_rows) == 1 and serial_rows[0][1] == "auto-generated id", serial_rows
    local_replication = f"{SOURCE}/objects/local_replication"
    query(
        pool,
        f"CREATE ASYNC REPLICATION `{local_replication}` FOR `{SOURCE}/{SERIALS}` AS `{SOURCE}/{LOCAL_COPY}` "
        f'WITH (CONNECTION_STRING = {connection}, TOKEN = "{ADMIN}", CONSISTENCY_LEVEL = "ROW", BOOTSTRAP = "SCAN");',
    )
    wait_for_rows(pool, LOCAL_COPY, serial_rows)
    query(pool, f'ALTER ASYNC REPLICATION `{local_replication}` SET (STATE = "DONE");')
    assert wait_for(
        lambda: describe_replication(channel, SOURCE, local_replication).WhichOneof("state") == "done",
        timeout_seconds=TIMEOUT,
    )
    return serial_rows


def create_column_objects(pool):
    query(
        pool,
        '''
        CREATE TABLE `objects/column_records` (
            id Uint64 NOT NULL, value Utf8, PRIMARY KEY (id),
            INDEX by_min_max LOCAL USING min_max ON (id),
            INDEX by_bloom LOCAL USING bloom_filter ON (value) WITH (false_positive_probability = 0.01),
            INDEX by_ngram LOCAL USING bloom_ngram_filter ON (value) WITH (ngram_size = 3)
        ) PARTITION BY HASH (id) WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        ''',
    )
    schema = "(id Uint64 NOT NULL, value Utf8, PRIMARY KEY (id))"
    query(pool, f"CREATE TABLESTORE `objects/column_store` {schema} WITH (STORE = COLUMN, PARTITION_COUNT = 1);")
    query(
        pool,
        f"CREATE TABLE `objects/column_store/data` {schema} PARTITION BY HASH (id) "
        "WITH (STORE = COLUMN, PARTITION_COUNT = 1);",
    )
    for path in ("objects/column_records", "objects/column_store/data"):
        query(pool, f'UPSERT INTO `{path}` (id, value) VALUES (10u, "column data"u);')
        assert rows(pool, path) == [(10, "column data")]


def create_external_objects(pool):
    endpoint = os.environ["S3_ENDPOINT"]
    bucket = "migration-objects"
    client = boto3.client(
        "s3", endpoint_url=endpoint, aws_access_key_id="migration-key", aws_secret_access_key="test",
        region_name="us-east-1",
    )
    client.create_bucket(Bucket=bucket)
    client.put_object(Bucket=bucket, Key="rows.csv", Body=b"id,value\n20,external data\n")
    query(pool, "CREATE SECRET `objects/s3_access_key` WITH (value = 'migration-key');")
    query(pool, "CREATE SECRET `objects/s3_secret_key` WITH (value = 'test');")
    query(
        pool,
        f'''
        CREATE EXTERNAL DATA SOURCE `objects/object_storage` WITH (
            SOURCE_TYPE = "ObjectStorage", LOCATION = "{endpoint}/{bucket}/", AUTH_METHOD = "AWS",
            AWS_ACCESS_KEY_ID_SECRET_PATH = "{SOURCE}/objects/s3_access_key",
            AWS_SECRET_ACCESS_KEY_SECRET_PATH = "{SOURCE}/objects/s3_secret_key", AWS_REGION = "us-east-1"
        );
        ''',
    )
    query(
        pool,
        f'''
        CREATE EXTERNAL TABLE `objects/external_records` (id Uint64 NOT NULL, value Utf8 NOT NULL) WITH (
            DATA_SOURCE = "{SOURCE}/objects/object_storage", LOCATION = "rows.csv", FORMAT = "csv_with_names"
        );
        ''',
    )
    assert rows(pool, "objects/external_records") == [(20, "external data")]


def create_coordination_and_volume(driver, channel):
    node = f"{SOURCE}/objects/coordination"
    driver.coordination_client.create_node(node)
    with driver.coordination_client.session(node) as session:
        semaphore = session.semaphore("seeded")
        semaphore.acquire(timeout=RPC_TIMEOUT)
        semaphore.update(b"coordination data", timeout=RPC_TIMEOUT)
        assert semaphore.describe(timeout=RPC_TIMEOUT).data == b"coordination data"

    volume = f"{SOURCE}/objects/kv"
    stub = ydb_keyvalue_v1_pb2_grpc.KeyValueServiceStub(channel)
    settings = {"metadata": AUTH + (("x-ydb-database", SOURCE),), "timeout": RPC_TIMEOUT}
    create = ydb_keyvalue_pb2.CreateVolumeRequest(path=volume, partition_count=1)
    for _ in range(3):
        create.storage_config.channel.add(media="hdd")
    wait_for_cms_operation(channel, stub.CreateVolume(create, **settings).operation, database_path=SOURCE)
    write = ydb_keyvalue_pb2.ExecuteTransactionRequest(path=volume, partition_id=0)
    command = write.commands.add().write
    command.key = "key"
    command.value = b"volume data"
    operation = stub.ExecuteTransaction(write, **settings).operation
    wait_for_cms_operation(channel, operation, database_path=SOURCE)
    read = ydb_keyvalue_pb2.ReadRequest(path=volume, partition_id=0, key="key")
    result = unpack(stub.Read(read, **settings).operation, ydb_keyvalue_pb2.ReadResult())
    assert result.value == b"volume data"


def create_view_backup_and_pool(pool, driver, channel):
    query(
        pool, f"CREATE VIEW `objects/catalog_view` WITH security_invoker = TRUE AS SELECT id, value FROM `{RECORDS}`;"
    )
    assert rows(pool, "objects/catalog_view") == [(1, "record-1"), (2, "record-2")]
    query(pool, "CREATE RESOURCE POOL migration_pool WITH (concurrent_query_limit = 2);")
    query(
        pool,
        "CREATE RESOURCE POOL CLASSIFIER migration_classifier WITH "
        "(RANK = 100, RESOURCE_POOL = 'migration_pool', MEMBER_NAME = 'migration-user');",
    )
    assert wait_for(
        lambda: [row.ResourcePool for row in query(pool, CLASSIFIER_QUERY)[0].rows] == ["migration_pool"],
        timeout_seconds=TIMEOUT,
    )
    query(
        pool,
        f"CREATE BACKUP COLLECTION `{SOURCE}/{COLLECTION}` "
        f"(TABLE `{SOURCE}/{TRANSFER_OUTPUT}`) WITH (STORAGE = 'cluster');",
    )
    result = query(pool, "BACKUP `migration_collection`;", timeout=TIMEOUT)[0].rows[0]
    operation = ydb_operation_pb2.Operation(id=f"ydb://fullbackup/14?id={result.operation_id}")
    wait_for_cms_operation(channel, operation, database_path=SOURCE)
    snapshots = driver.scheme_client.list_directory(f"{SOURCE}/{COLLECTION}").children
    assert len(snapshots) == 1, snapshots
    assert rows(pool, f"{COLLECTION}/{snapshots[0].name}/{TRANSFER_OUTPUT}") == [(0, "input")]


def child_names(driver, path):
    return {entry.name for entry in driver.scheme_client.list_directory(path).children}


@pytest.mark.parametrize("local_bloom,column_tables,supported_backup", [
    # KIKIMR-27862: placeholder creation with default bloom FPP can restart SchemeShard.
    pytest.param("default", True, False, id="all-objects"),
    # KIKIMR-28302: exporting a table in a ColumnStore currently aborts the source
    # SchemeShard in GetOwnedColumnShardsVerified (standalone sharding required).
    # No dedicated issue for this abort was found in YDB/KIKIMR.
    pytest.param("custom", True, False, id="with-column-tables"),
    # After successful import, STANDBY can enter Error because the restored topic has
    # no replication owner, HNSW index data is missing, and local bloom is lost.
    # KIKIMR-27862 tracks the missing local bloom after import (Indexes size mismatch).
    # KIKIMR-27731 and KIKIMR-28302 cover vector index backup support.
    # KIKIMR-27673 covers topic replication; no dedicated ownership-conflict issue was found.
    pytest.param("custom", False, False, id="without-column-tables"),
    # Isolate the unsupported backup cases and check the remaining migration through DONE.
    # All other source objects, including standalone column tables and ColumnStore, are present.
    pytest.param(None, True, True, id="supported-backup"),
])
def test_migrate_database_with_mixed_schema_objects(monkeypatch, local_bloom, column_tables, supported_backup):
    monkeypatch.setenv("YDB_ENABLE_COLUMN_TABLES", "true")
    flags = (
        "enable_hnsw_index",
        "enable_index_materialization",
        "enable_column_store",
        "enable_resource_pools",
        "enable_backup_service",
        "enable_schema_secrets",
        "enable_external_data_sources",
        "enable_streaming_queries",
        "enable_views",
    )
    with ExitStack() as stack:
        source_endpoint, source_driver = stack.enter_context(database(
            SOURCE, extra_feature_flags=flags, extra_grpc_services=("keyvalue",),
            query_service_config={"available_external_data_sources": ["ObjectStorage"]},
        ))
        destination_endpoint, destination_driver = stack.enter_context(database(
            DESTINATION, extra_feature_flags=flags, extra_grpc_services=("keyvalue",),
            query_service_config={"available_external_data_sources": ["ObjectStorage"]},
        ))
        source = stack.enter_context(ydb.QuerySessionPool(source_driver))
        destination = stack.enter_context(ydb.QuerySessionPool(destination_driver))
        source_channel = stack.enter_context(grpc.insecure_channel(source_endpoint))
        destination_channel = stack.enter_context(grpc.insecure_channel(destination_endpoint))

        for path in ("objects", "objects/nested", "objects/empty"):
            source_driver.scheme_client.make_directory(f"{SOURCE}/{path}")
        logger.info("Creating indexed row table and CDC")
        create_indexed_table(source, local_bloom=local_bloom, include_hnsw=not supported_backup)
        expected_indexes = INDEX_NAMES | ({"by_prefix"} if local_bloom is not None else set())
        if supported_backup:
            expected_indexes = expected_indexes - {"by_hnsw"}
        assert_indexes(source, source_channel, SOURCE, expected_names=expected_indexes, local_bloom=local_bloom)
        logger.info("Creating topics, transfer, streaming query, serial table and local replication")
        serial_rows = create_pipelines(source, source_driver, source_channel, source_endpoint)
        non_targets = NON_TARGET_OBJECTS.copy()
        if column_tables:
            logger.info("Creating column table and table store")
            create_column_objects(source)
            non_targets.update(("column_records", "column_store"))
        logger.info("Creating and reading external table and secrets")
        create_external_objects(source)
        logger.info("Creating coordination node and KeyValue volume")
        create_coordination_and_volume(source_driver, source_channel)
        logger.info("Creating view, backup collection, resource pool and classifier")
        create_view_backup_and_pool(source, source_driver, source_channel)
        source_objects = child_names(source_driver, f"{SOURCE}/objects")
        assert non_targets <= source_objects, non_targets - source_objects

        with source_driver.topic_client.reader(f"{SOURCE}/{RECORDS}/{CDC}", consumer=CONSUMER) as reader:
            keys = {tuple(json.loads(reader.receive_message(timeout=TIMEOUT).data)["key"]) for _ in range(2)}
            assert keys == {(1, 0), (2, 0)}

        logger.info("Preparing IMPORT replication of the entire source database")
        connection = json.dumps(f"grpc://{source_endpoint}/?database={SOURCE}")
        query(
            destination,
            f"CREATE ASYNC REPLICATION `{REPLICATION}` FOR `{SOURCE}` AS `{DESTINATION}` WITH ("
            f'CONNECTION_STRING = {connection}, TOKEN = "{ADMIN}", CONSISTENCY_LEVEL = "ROW", BOOTSTRAP = "IMPORT");',
        )

        def state():
            return describe_replication(destination_channel, DESTINATION, REPLICATION)

        row_paths = (RECORDS, SERIALS, LOCAL_COPY, TRANSFER_OUTPUT)
        required_paths = (*row_paths, EVENTS, OUTPUT)
        required_targets = {f"{SOURCE}/{path}": f"{DESTINATION}/{path}" for path in required_paths}

        def ready_for_backup():
            result = state()
            if result.WhichOneof("state") != "paused":
                return False
            targets = {item.source_path: item.destination_path for item in result.items}
            if not required_targets.items() <= targets.items():
                return False
            for item in result.items:
                if item.source_path in (f"{SOURCE}/{EVENTS}", f"{SOURCE}/{OUTPUT}"):
                    continue
                if not item.source_changefeed_name:
                    return False
                # The destination relative path includes indexImplTable for legacy secondary indexes.
                source_table = SOURCE + item.destination_path.removeprefix(DESTINATION)
                stream_path = f"{source_table}/{item.source_changefeed_name}"
                try:
                    topic = source_driver.topic_client.describe_topic(stream_path)
                    destination_driver.scheme_client.describe_path(item.destination_path)
                except (ydb.SchemeError, ydb.NotFound):
                    return False
                if not any(consumer.name == "replicationConsumer" for consumer in topic.consumers):
                    return False
            return True

        assert wait_for(ready_for_backup, timeout_seconds=TIMEOUT), state()
        targets = {item.source_path: item.destination_path for item in state().items}
        assert all(path in required_targets or path.startswith(f"{SOURCE}/{RECORDS}/") for path in targets), targets
        logger.info("Detected targets: %s", targets)
        for path in row_paths:
            assert rows(destination, path) == []

        s3 = boto3.client(
            "s3", endpoint_url=os.environ["S3_ENDPOINT"], aws_access_key_id="test", aws_secret_access_key="test",
            region_name="us-east-1",
        )
        bucket = "mixed-schema-bootstrap"
        s3.create_bucket(Bucket=bucket)
        logger.info("Exporting the entire source database to S3")
        export_args = ["--include-index-data", "true"]
        if supported_backup:
            # KIKIMR-28302: a ColumnStore itself has no backup format, and the copy
            # of its table currently aborts. The standalone column table is still exported.
            export_args.extend(("--exclude", f"^{SOURCE}/objects/column_store/"))
        run_s3_operation(
            source_endpoint, SOURCE, "export", bucket, [(SOURCE, "snapshot")],
            extra_args=export_args, check=state,
        )
        keys = [obj["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket)
                for obj in page.get("Contents", [])]
        logger.info("Backup object keys: %s", keys)
        # The third row and the second topic message are written after the backup.
        write_record(source, 3)
        write_topic(source_driver, SOURCE, EVENTS, b"before freeze")
        transfer_rows = [(0, "input"), (1, "before freeze")]
        wait_for_rows(source, TRANSFER_OUTPUT, transfer_rows)
        logger.info("Importing the whole backup into destination database")
        import_args = ["--index-population-mode", "Import"]
        if supported_backup:
            # KIKIMR-27673: the controller creates mirrored topics on STANDBY.
            # Restoring ordinary topic schemas first makes it reject their ownership.
            import_args.extend(("--exclude", "^snapshot/objects/(events|output)$"))
        run_s3_operation(
            destination_endpoint, DESTINATION, "import", bucket, [("snapshot", DESTINATION)],
            extra_args=import_args, check=state,
        )
        logger.info("Objects after import: %s", child_names(destination_driver, f"{DESTINATION}/objects"))
        actual_indexes = {index.name for index in describe_table(destination_channel, DESTINATION, RECORDS).indexes}
        logger.info("Indexes after import: %s; missing: %s", sorted(actual_indexes),
                    sorted(expected_indexes - actual_indexes))
        assert rows(destination, RECORDS) == [(1, "record-1"), (2, "record-2")]
        assert rows(destination, SERIALS) == serial_rows
        assert rows(destination, LOCAL_COPY) == serial_rows
        assert rows(destination, TRANSFER_OUTPUT) == [(0, "input")]
        query(destination, f'ALTER ASYNC REPLICATION `{REPLICATION}` SET (STATE = "STANDBY");')
        assert wait_for(lambda: state().WhichOneof("state") == "running", timeout_seconds=TIMEOUT)
        wait_for_rows(destination, SERIALS, serial_rows, replication_state=state)
        wait_for_rows(destination, LOCAL_COPY, serial_rows, replication_state=state)

        logger.info("Freezing source database")
        set_data_read_only(source_channel, True)
        if column_tables:
            for path in ("objects/column_records", "objects/column_store/data"):
                assert rows(source, path) == [(10, "column data")]
        with pytest.raises(ydb.Error, match=FROZEN_WRITES):
            write_record(source, 4)
        with pytest.raises(ydb.Error, match=FROZEN_SCHEMA):
            query(source, "ALTER TABLE `objects/serials` ADD COLUMN blocked Uint64;")

        record_rows = [(key, f"record-{key}") for key in (1, 2, 3)]
        wait_for_rows(destination, RECORDS, record_rows, replication_state=state)
        wait_for_rows(destination, TRANSFER_OUTPUT, transfer_rows, replication_state=state)
        assert_topic_messages(destination_driver, DESTINATION, EVENTS, [b"input", b"before freeze"])
        assert_topic_messages(destination_driver, DESTINATION, OUTPUT, [b"output"])

        logger.info("Switching replication to DONE")
        query(destination, f'ALTER ASYNC REPLICATION `{REPLICATION}` SET (STATE = "DONE");', timeout=TIMEOUT)
        assert wait_for(lambda: state().WhichOneof("state") == "done", timeout_seconds=TIMEOUT)
        indexes = assert_indexes(
            destination, destination_channel, DESTINATION, expected_names=expected_indexes, local_bloom=local_bloom,
        )
        for path in targets:
            if path.startswith(f"{SOURCE}/{RECORDS}/"):
                assert path.removeprefix(f"{SOURCE}/{RECORDS}/").split("/", 1)[0] in indexes, path
        # S3 backup restores user CDC metadata, without its history or offsets.
        # https://st.yandex-team.ru/KIKIMR-27735
        assert {feed.name for feed in describe_table(destination_channel, DESTINATION, RECORDS).changefeeds} == {CDC}
        cdc_topic = destination_driver.topic_client.describe_topic(f"{DESTINATION}/{RECORDS}/{CDC}")
        assert {consumer.name for consumer in cdc_topic.consumers} == {CONSUMER}

        destination_objects = child_names(destination_driver, f"{DESTINATION}/objects")
        # The CLI backs up view/EDS definitions and standalone column tables independently
        # of async replication. Secrets and external tables are omitted (KIKIMR-28302).
        restored_objects = {"catalog_view", "object_storage"}
        if column_tables:
            restored_objects.add("column_records")
            assert rows(destination, "objects/column_records") == [(10, "column data")]
            if not supported_backup and "column_store" in destination_objects:
                restored_objects.add("column_store")
                assert rows(destination, "objects/column_store/data") == [(10, "column data")]
        assert restored_objects <= destination_objects, restored_objects - destination_objects
        assert not destination_objects & (non_targets - restored_objects), destination_objects & non_targets
        assert rows(destination, "objects/catalog_view") == record_rows
        # KeyValue volumes are not returned by the public ListDirectory API. The source
        # was seeded and read via KeyValueService; check absence using that API as well.
        # No dedicated replication issue was found in YDB/KIKIMR for this object type.
        kv = ydb_keyvalue_v1_pb2_grpc.KeyValueServiceStub(destination_channel)
        operation = kv.DescribeVolume(
            ydb_keyvalue_pb2.DescribeVolumeRequest(path=f"{DESTINATION}/objects/kv"),
            metadata=AUTH + (("x-ydb-database", DESTINATION),),
            timeout=RPC_TIMEOUT,
        ).operation
        with pytest.raises((ydb.SchemeError, ydb.NotFound)):
            unpack(operation, ydb_keyvalue_pb2.DescribeVolumeResult())
        assert not query(destination, CLASSIFIER_QUERY)[0].rows
        # Backup collections and resource pools are outside migration support (KIKIMR-27545).
        for path in (COLLECTION, POOL):
            assert source_driver.scheme_client.describe_path(f"{SOURCE}/{path}")
            with pytest.raises((ydb.SchemeError, ydb.NotFound)):
                destination_driver.scheme_client.describe_path(f"{DESTINATION}/{path}")

        query(destination, f'INSERT INTO `{SERIALS}` (value) VALUES ("destination-generated id"u);')
        destination_serials = rows(destination, SERIALS)
        assert destination_serials[:-1] == serial_rows
        assert destination_serials[-1][0] > serial_rows[-1][0]
        assert destination_serials[-1][1] == "destination-generated id"
        write_record(destination, 4)
        write_topic(destination_driver, DESTINATION, EVENTS, b"after switch")
        assert rows(destination, RECORDS) == [*record_rows, (4, "record-4")]
        assert rows(source, RECORDS) == record_rows
        assert_topic_messages(destination_driver, DESTINATION, EVENTS, [b"input", b"before freeze", b"after switch"])
