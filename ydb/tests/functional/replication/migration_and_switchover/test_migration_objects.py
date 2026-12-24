import json
import logging
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, suppress
from threading import Event

import boto3
import grpc
import pytest
import ydb

from ydb.public.api.grpc import ydb_cms_v1_pb2_grpc, ydb_keyvalue_v1_pb2_grpc, ydb_table_v1_pb2_grpc
from ydb.public.api.grpc.draft import ydb_replication_v1_pb2_grpc
from ydb.public.api.protos import ydb_cms_pb2, ydb_keyvalue_pb2, ydb_operation_pb2, ydb_status_codes_pb2, ydb_table_pb2
from ydb.public.api.protos.draft import ydb_replication_pb2
from ydb.tests.functional.replication.migration_and_switchover.fixtures import (
    ADMIN,
    AUTH,
    DESTINATION,
    RPC_TIMEOUT,
    SOURCE,
    TIMEOUT,
    WRITES_DISABLED,
    database,
    query,
    replication_consumers,
    run_s3_operation,
    set_client_modifications,
    wait_for_cms_operation,
    wait_for_replication_commits,
)
from ydb.tests.library.common.wait_for import wait_for

logger = logging.getLogger(__name__)

RECORDS = "objects/nested/records"
LOAD_TABLES = ("objects/load_items", "objects/load_audit")
LOAD_BATCH_SIZE = 64
LOAD_KEYS = range(3, 3 + 1024)
PENDING_KEY = 2
SERIALS = "objects/serials"
LOCAL_COPY = "objects/local_copy"
TRANSFER_OUTPUT = "objects/transfer_output"
EVENTS = "objects/events"
OUTPUT = "objects/output"
COORDINATION_NODE = "objects/coordination"
SEMAPHORE_DATA = b"coordination data"
CDC = "audit_feed"
CONSUMER = "app"
REPLICATION = f"{DESTINATION}/migration"
COLLECTION = ".backups/collections/migration_collection"
POOL = ".metadata/workload_manager/pools/migration_pool"
CLASSIFIER_QUERY = (
    'SELECT ResourcePool FROM `.sys/resource_pool_classifiers` WHERE Name = "migration_classifier"u;'
)

INDEX_READS = {
    "by_value": 'WHERE value = "record-1"',
    "by_unique": 'WHERE tag = "tag-1"',
    "by_async": 'WHERE value = "record-1"',
    "by_json": "WHERE JSON_EXISTS(doc, '$.marker')",
    "by_text": 'WHERE FulltextMatch(body, "migrationmarker")',
    "by_relevance": 'WHERE FulltextMatch(body, "migrationmarker")',
    "by_vector": "ORDER BY Knn::EuclideanDistance(embedding, Knn::ToBinaryStringFloat([1.0f, 0.0f])) LIMIT 1",
}
INDEX_NAMES = INDEX_READS.keys() | {"__ydb_unique_row_id", "by_id_bloom"}
# Async replication support: https://st.yandex-team.ru/KIKIMR-27545.
# Backup/restore support and selection by the CLI: https://st.yandex-team.ru/KIKIMR-28302.
NON_TARGET_OBJECTS = {
    "catalog_view",
    "column_records",  # Restored from the backup, not an async replication target.
    "column_store",  # KIKIMR-28302: ColumnStore definitions are not backed up.
    "coordination",  # Restored from the S3 backup since PR #62737.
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


def write_topic(driver, database_path, topic, messages):
    with driver.topic_client.writer(f"{database_path}/{topic}", partition_id=0) as writer:
        try:
            writer.write_with_ack(messages, timeout=RPC_TIMEOUT)
        except Exception:
            with suppress(Exception):
                writer.close(flush=False, timeout=RPC_TIMEOUT)
            raise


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


def expected_load_rows(keys, *, value_increment=0):
    return tuple(
        [(key, key * 10 + table_number + value_increment) for key in keys]
        for table_number in range(len(LOAD_TABLES))
    )


def upsert_load_rows(tx, keys, *, commit_tx, value_increment=0):
    statements = []
    for table, records in zip(LOAD_TABLES, expected_load_rows(keys, value_increment=value_increment)):
        values = ", ".join(f"({key}u, {value}u)" for key, value in records)
        statements.append(f"UPSERT INTO `{table}` (id, value) VALUES {values};")
    list(
        tx.execute(
            "\n".join(statements),
            commit_tx=commit_tx,
            settings=ydb.BaseRequestSettings().with_timeout(RPC_TIMEOUT),
        )
    )


def write_load_rows(pool, keys, *, value_increment=0):
    with pool.checkout(timeout=RPC_TIMEOUT) as session, session.transaction() as tx:
        upsert_load_rows(tx, keys, commit_tx=True, value_increment=value_increment)


def disable_writes_under_load(pool, driver, channel, topic_messages):
    load_ready = Event()
    stop = Event()

    def write_until_disabled():
        for first in range(LOAD_KEYS.start, LOAD_KEYS.stop, LOAD_BATCH_SIZE):
            if stop.is_set():
                return
            write_load_rows(pool, range(first, first + LOAD_BATCH_SIZE))
        load_ready.set()
        # Update one key in both tables until the policy takes effect.
        committed_updates = 0
        while not stop.is_set():
            try:
                write_load_rows(pool, [LOAD_KEYS[-1]], value_increment=committed_updates + 1)
            except ydb.PreconditionFailed as error:
                assert WRITES_DISABLED in str(error), error
                return committed_updates
            committed_updates += 1

    with ThreadPoolExecutor(max_workers=1) as executor:
        workload = executor.submit(write_until_disabled)
        try:
            assert wait_for(
                lambda: load_ready.is_set() or workload.done(),
                timeout_seconds=TIMEOUT,
                step_seconds=0.01,
                max_step_seconds=0.05,
            ), "The workload did not seed all rows before disabling writes"
            if workload.done():
                workload.result()
            write_topic(driver, SOURCE, OUTPUT, topic_messages)

            with pool.checkout(timeout=RPC_TIMEOUT) as session, session.transaction() as pending:
                settings = ydb.BaseRequestSettings().with_timeout(RPC_TIMEOUT)
                pending.begin(settings=settings)
                upsert_load_rows(pending, [PENDING_KEY], commit_tx=False)
                assert pending.tx_id, "The transaction must be open before disabling writes"
                assert not workload.done(), "The workload stopped before the YAML update"

                set_client_modifications(channel, SOURCE, enabled=False)
                committed_updates = workload.result(timeout=TIMEOUT)
                # The worker has observed the write ban while this transaction is still open.
                try:
                    pending.commit(settings=settings)
                except ydb.PreconditionFailed as error:
                    assert WRITES_DISABLED in str(error), error
                    pending_committed = False
                else:
                    pending_committed = True
        finally:
            stop.set()

    return pending_committed, committed_updates


def remove_source_database(channel):
    cms = ydb_cms_v1_pb2_grpc.CmsServiceStub(channel)
    request = ydb_cms_pb2.RemoveDatabaseRequest(path=SOURCE)
    request.operation_params.operation_mode = ydb_operation_pb2.OperationParams.ASYNC
    operation = cms.RemoveDatabase(request, metadata=AUTH, timeout=RPC_TIMEOUT).operation
    wait_for_cms_operation(channel, operation)
    status = cms.GetDatabaseStatus(
        ydb_cms_pb2.GetDatabaseStatusRequest(path=SOURCE), metadata=AUTH, timeout=RPC_TIMEOUT
    ).operation
    assert status.ready and status.status == ydb_status_codes_pb2.StatusIds.NOT_FOUND, status


def create_indexed_table(pool):
    query(
        pool,
        f'''
        CREATE TABLE `{RECORDS}` (
            id Uint64 NOT NULL, shard Uint64 NOT NULL,
            value Utf8, tag Utf8, body String, doc JsonDocument, embedding String,
            INDEX by_value GLOBAL ON (value),
            INDEX by_unique GLOBAL UNIQUE SYNC ON (tag),
            INDEX by_async GLOBAL ASYNC ON (value),
            INDEX by_json GLOBAL USING json ON (doc),
            INDEX by_text GLOBAL USING fulltext_plain ON (body)
                WITH (tokenizer=whitespace, use_filter_lowercase=true),
            INDEX by_relevance GLOBAL USING fulltext_relevance ON (body)
                WITH (tokenizer=whitespace, use_filter_lowercase=true),
            INDEX by_id_bloom LOCAL USING bloom_filter ON (id),
            PRIMARY KEY (id, shard)
        ) WITH (KEY_BLOOM_FILTER = ENABLED);
        ''',
    )
    query(pool, f"ALTER TABLE `{RECORDS}` ADD CHANGEFEED {CDC} WITH (MODE = 'UPDATES', FORMAT = 'JSON');")
    query(pool, f"ALTER TOPIC `{RECORDS}/{CDC}` ADD CONSUMER {CONSUMER};")
    write_record(pool, 1)
    write_record(pool, 2)
    # KIKIMR-27731, KIKIMR-28302: HNSW index data has no backup payload format.
    # STANDBY rejects the HNSW implementation tables rebuilt during import.
    query(
        pool,
        f"ALTER TABLE `{RECORDS}` ADD INDEX by_vector GLOBAL USING vector_kmeans_tree ON (embedding) "
        "WITH (distance = euclidean, vector_type = float, vector_dimension = 2, clusters = 2, levels = 1);",
        timeout=TIMEOUT,
    )


def assert_local_bloom_filter(indexes):
    bloom = indexes["by_id_bloom"]
    assert bloom.HasField("local_bloom_filter_index") and list(bloom.index_columns) == ["id"], bloom


def assert_indexes(pool, channel, database_path):
    indexes = {index.name: index for index in describe_table(channel, database_path, RECORDS).indexes}
    assert_local_bloom_filter(indexes)
    actual = set(indexes)
    assert actual == INDEX_NAMES, (actual, INDEX_NAMES)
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
    # KIKIMR-28302: exporting a table inside ColumnStore aborts the source
    # SchemeShard in GetOwnedColumnShardsVerified. Keep the store empty.
    query(pool, 'UPSERT INTO `objects/column_records` (id, value) VALUES (10u, "column data"u);')
    assert rows(pool, "objects/column_records") == [(10, "column data")]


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
    node = f"{SOURCE}/{COORDINATION_NODE}"
    driver.coordination_client.create_node(node)
    with driver.coordination_client.session(node) as session:
        semaphore = session.semaphore("seeded")
        semaphore.acquire(timeout=RPC_TIMEOUT)
        semaphore.update(SEMAPHORE_DATA, timeout=RPC_TIMEOUT)
        assert semaphore.describe(timeout=RPC_TIMEOUT).data == SEMAPHORE_DATA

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


def test_migrate_database_with_mixed_schema_objects(monkeypatch):
    monkeypatch.setenv("YDB_ENABLE_COLUMN_TABLES", "true")
    flags = (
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
        create_indexed_table(source)
        assert_indexes(source, source_channel, SOURCE)
        for table in LOAD_TABLES:
            query(source, f"CREATE TABLE `{table}` (id Uint64 NOT NULL, value Uint64, PRIMARY KEY (id));")
        write_load_rows(source, [0])
        logger.info("Creating topics, transfer, streaming query, serial table and local replication")
        serial_rows = create_pipelines(source, source_driver, source_channel, source_endpoint)
        logger.info("Creating column table and table store")
        create_column_objects(source)
        logger.info("Creating and reading external table and secrets")
        create_external_objects(source)
        logger.info("Creating coordination node and KeyValue volume")
        create_coordination_and_volume(source_driver, source_channel)
        logger.info("Creating view, backup collection, resource pool and classifier")
        create_view_backup_and_pool(source, source_driver, source_channel)
        source_objects = child_names(source_driver, f"{SOURCE}/objects")
        assert NON_TARGET_OBJECTS <= source_objects, NON_TARGET_OBJECTS - source_objects

        with source_driver.topic_client.reader(f"{SOURCE}/{RECORDS}/{CDC}", consumer=CONSUMER) as reader:
            keys = {tuple(json.loads(reader.receive_message(timeout=TIMEOUT).data)["key"]) for _ in range(2)}
            assert keys == {(1, 0), (2, 0)}

        logger.info("Preparing backup replication of the entire source database")
        connection = json.dumps(f"grpc://{source_endpoint}/?database={SOURCE}")
        query(
            destination,
            f"CREATE ASYNC REPLICATION `{REPLICATION}` FOR `{SOURCE}` AS `{DESTINATION}` WITH ("
            f'CONNECTION_STRING = {connection}, TOKEN = "{ADMIN}", CONSISTENCY_LEVEL = "ROW", INITIAL_SCAN = FALSE);',
        )

        def state():
            return describe_replication(destination_channel, DESTINATION, REPLICATION)

        row_paths = (RECORDS, SERIALS, LOCAL_COPY, TRANSFER_OUTPUT, *LOAD_TABLES)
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
        run_s3_operation(
            source_endpoint, SOURCE, "export", bucket, [(SOURCE, "snapshot")],
            extra_args=("--include-index-data", "true"), check=state,
        )
        keys = [obj["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket)
                for obj in page.get("Contents", [])]
        logger.info("Backup object keys: %s", keys)
        # These writes are absent from the backup and must arrive through replication.
        write_record(source, 3)
        write_load_rows(source, [1])
        write_topic(source_driver, SOURCE, EVENTS, b"before freeze")
        transfer_rows = [(0, "input"), (1, "before freeze")]
        wait_for_rows(source, TRANSFER_OUTPUT, transfer_rows)
        logger.info("Importing the whole backup into destination database")
        # KIKIMR-27673: the controller creates mirrored topics on STANDBY.
        # Importing ordinary topic schemas first causes an ownership conflict.
        run_s3_operation(
            destination_endpoint, DESTINATION, "import", bucket, [("snapshot", DESTINATION)],
            extra_args=("--index-population-mode", "Auto", "--exclude", "^snapshot/objects/(events|output)$"),
            check=state,
        )
        logger.info("Objects after import: %s", child_names(destination_driver, f"{DESTINATION}/objects"))
        imported_indexes = {
            index.name: index for index in describe_table(destination_channel, DESTINATION, RECORDS).indexes
        }
        assert_local_bloom_filter(imported_indexes)
        logger.info("Indexes after import: %s; missing: %s", sorted(imported_indexes),
                    sorted(INDEX_NAMES - imported_indexes.keys()))
        assert rows(destination, RECORDS) == [(1, "record-1"), (2, "record-2")]
        assert rows(destination, SERIALS) == serial_rows
        assert rows(destination, LOCAL_COPY) == serial_rows
        assert rows(destination, TRANSFER_OUTPUT) == [(0, "input")]
        for table, expected in zip(LOAD_TABLES, expected_load_rows([0])):
            assert rows(destination, table) == expected
        with destination_driver.coordination_client.session(f"{DESTINATION}/{COORDINATION_NODE}") as session:
            assert session.semaphore("seeded").describe(timeout=RPC_TIMEOUT).data == SEMAPHORE_DATA
        query(destination, f'ALTER ASYNC REPLICATION `{REPLICATION}` SET (STATE = "STANDBY");')
        assert wait_for(lambda: state().WhichOneof("state") == "running", timeout_seconds=TIMEOUT)
        wait_for_rows(destination, SERIALS, serial_rows, replication_state=state)
        wait_for_rows(destination, LOCAL_COPY, serial_rows, replication_state=state)

        forward = state()
        logger.info("Disabling client modifications under load")
        load_messages = [f"load-{key}".encode() for key in LOAD_KEYS]
        pending_committed, committed_updates = disable_writes_under_load(
            source, source_driver, source_channel, load_messages
        )
        confirmed_keys = [0, 1]
        if pending_committed:
            confirmed_keys.append(PENDING_KEY)
        confirmed_keys.extend(LOAD_KEYS[:-1])
        latest_rows = expected_load_rows([LOAD_KEYS[-1]], value_increment=committed_updates)
        expected = tuple(initial + latest for initial, latest in zip(expected_load_rows(confirmed_keys), latest_rows))
        for table, table_rows in zip(LOAD_TABLES, expected):
            assert rows(source, table) == table_rows
            wait_for_rows(destination, table, table_rows, replication_state=state)
        assert rows(source, "objects/column_records") == [(10, "column data")]
        with pytest.raises(ydb.PreconditionFailed, match=WRITES_DISABLED):
            write_record(source, 4)
        wait_for_replication_commits(
            source_driver, replication_consumers(forward.items, {f"{SOURCE}/{EVENTS}", f"{SOURCE}/{OUTPUT}"})
        )

        record_rows = [(key, f"record-{key}") for key in (1, 2, 3)]
        wait_for_rows(destination, RECORDS, record_rows, replication_state=state)
        wait_for_rows(destination, TRANSFER_OUTPUT, transfer_rows, replication_state=state)
        assert_topic_messages(destination_driver, DESTINATION, EVENTS, [b"input", b"before freeze"])
        assert_topic_messages(destination_driver, DESTINATION, OUTPUT, [b"output", *load_messages])

        logger.info("Switching replication to DONE")
        query(
            destination, f'ALTER ASYNC REPLICATION `{REPLICATION}` SET (STATE = "DONE", FAILOVER_MODE = "FORCE");',
            timeout=TIMEOUT,
        )
        assert wait_for(lambda: state().WhichOneof("state") == "done", timeout_seconds=TIMEOUT)
        query(destination, f"DROP ASYNC REPLICATION `{REPLICATION}` FORCE;", timeout=TIMEOUT)
        assert "migration" not in child_names(destination_driver, DESTINATION)
        indexes = assert_indexes(destination, destination_channel, DESTINATION)
        for path in targets:
            if path.startswith(f"{SOURCE}/{RECORDS}/"):
                assert path.removeprefix(f"{SOURCE}/{RECORDS}/").split("/", 1)[0] in indexes, path
        # S3 backup restores user CDC metadata, without its history or offsets.
        # https://st.yandex-team.ru/KIKIMR-27735
        assert {feed.name for feed in describe_table(destination_channel, DESTINATION, RECORDS).changefeeds} == {CDC}
        cdc_topic = destination_driver.topic_client.describe_topic(f"{DESTINATION}/{RECORDS}/{CDC}")
        assert {consumer.name for consumer in cdc_topic.consumers} == {CONSUMER}

        destination_objects = child_names(destination_driver, f"{DESTINATION}/objects")
        # S3 backup restores these objects independently of async replication.
        # Secrets and external tables are omitted (KIKIMR-28302).
        restored_objects = {"catalog_view", "object_storage", "column_records", "coordination"}
        assert rows(destination, "objects/column_records") == [(10, "column data")]
        assert restored_objects <= destination_objects, restored_objects - destination_objects
        omitted_objects = destination_objects & (NON_TARGET_OBJECTS - restored_objects)
        assert not omitted_objects, omitted_objects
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
        promoted_key = LOAD_KEYS[-1] + 1
        write_load_rows(destination, [promoted_key])
        write_topic(destination_driver, DESTINATION, EVENTS, b"after switch")
        assert rows(destination, RECORDS) == [*record_rows, (4, "record-4")]
        assert rows(source, RECORDS) == record_rows
        assert_topic_messages(destination_driver, DESTINATION, EVENTS, [b"input", b"before freeze", b"after switch"])

        with pytest.raises(ydb.PreconditionFailed, match=WRITES_DISABLED):
            write_load_rows(source, [promoted_key])
        remove_source_database(source_channel)
        for table, replicated, promoted in zip(LOAD_TABLES, expected, expected_load_rows([promoted_key])):
            assert rows(destination, table) == replicated + promoted
