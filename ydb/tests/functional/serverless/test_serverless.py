# -*- coding: utf-8 -*-
import contextlib
import functools
import grpc
import json
import logging
import os
import re
import time
import copy
import pytest
import subprocess
import datetime
import random
import string

from ydb.retries import (
    RetrySettings,
)

from hamcrest import assert_that, contains_inanyorder, not_none
from tornado import gen
from tornado.ioloop import IOLoop

from ydb.public.api.grpc.ydb_discovery_v1_pb2_grpc import DiscoveryServiceStub
from ydb.public.api.protos import ydb_discovery_pb2 as discovery
from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from ydb.tests.oss.ydb_sdk_import import ydb
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.harness.util import LogLevels

logger = logging.getLogger(__name__)


# local configuration for the ydb cluster (fetched by ydb_cluster_configuration fixture)
CLUSTER_CONFIG = dict(
    erasure=Erasure.NONE,
    nodes=1,
    enable_metering=True,
    additional_log_configs={
        'FLAT_TX_SCHEMESHARD': LogLevels.DEBUG,
        'SCHEME_BOARD_REPLICA': LogLevels.ERROR,
        'SCHEME_BOARD_SUBSCRIBER': LogLevels.ERROR,
        'TX_PROXY_SCHEME_CACHE': LogLevels.ERROR,
    },
    extra_feature_flags=['enable_serverless_exclusive_dynamic_nodes', 'enable_discovery_long_polling'],
    datashard_config={
        'keep_snapshot_timeout': 5000,
        'stats_report_interval_seconds': 1,
    },
    column_shard_config={
        'disabled_on_scheme_shard': False,
        'max_read_staleness_ms': 200,
        # Base reports need the generation from an executor report, which can
        # arrive before table metadata is ready during startup.
        'statistics': {
            'report_base_statistics_period_ms': 1000,
            'report_executor_statistics_period_ms': 1000,
        },
    },
    table_service_config={
    },
)


# regex matching error mesages when database exceeds its disk space quota
RE_DISK_SPACE_QUOTA_EXCEEDED = re.compile(r'.*out of disk space.*')


def is_disk_space_quota_exceeded_exception(e: BaseException):
    return RE_DISK_SPACE_QUOTA_EXCEEDED.match(str(e))


@pytest.fixture(scope='module', params=[True, False], ids=['enable_alter_database_create_hive_first--true', 'enable_alter_database_create_hive_first--false'])
def enable_alter_database_create_hive_first(request):
    return request.param


@pytest.fixture(scope='module', params=[True, False], ids=["enable_pool_encryption--true", "enable_pool_encryption--false"])
def enable_pool_encryption(request):
    return request.param


# fixtures.ydb_cluster_configuration local override
@pytest.fixture(scope='module')
def ydb_cluster_configuration(enable_alter_database_create_hive_first, enable_pool_encryption):
    conf = copy.deepcopy(CLUSTER_CONFIG)
    conf['enable_alter_database_create_hive_first'] = enable_alter_database_create_hive_first
    conf['enable_pool_encryption'] = enable_pool_encryption
    return conf


def test_fixtures(ydb_hostel_db, ydb_serverless_db):
    logger.debug(
        "test for serverless db %s over hostel db %s", ydb_serverless_db, ydb_hostel_db
    )


def test_create_table(ydb_hostel_db, ydb_serverless_db, ydb_client):
    logger.debug(
        "test for serverless db %s over hostel db %s", ydb_serverless_db, ydb_hostel_db
    )

    database = ydb_serverless_db

    logger.info(" database is %s", database)

    driver = ydb_client(database)
    driver.wait(120)

    driver.scheme_client.make_directory(os.path.join(database, "dirA0"))

    driver.scheme_client.make_directory(os.path.join(database, "dirA1"))
    driver.scheme_client.make_directory(os.path.join(database, "dirA1", "dirB1"))

    with ydb.SessionPool(driver) as pool:
        def create_table(session, path):
            session.create_table(
                path,
                ydb.TableDescription()
                .with_column(ydb.Column('id', ydb.OptionalType(ydb.DataType.Uint64)))
                .with_column(ydb.Column('value_string', ydb.OptionalType(ydb.DataType.Utf8)))
                .with_column(ydb.Column('value_num', ydb.OptionalType(ydb.DataType.Uint64)))
                .with_primary_key('id')
            )

        pool.retry_operation_sync(create_table, None, os.path.join(database, "dirA1", "dirB1", "table"))
        pool.retry_operation_sync(create_table, None, os.path.join(database, "dirA1", "dirB1", "table1"))

        def write_some_data(session, path):
            session.transaction().execute(
                """
                UPSERT INTO `{}` (id, value_string, value_num)
                           VALUES (1u, "Ok", 0u),
                                  (2u, "Also_Ok", 0u),
                                  (3u, "And_Ok_With_Locks", 0u);
                                  """.format(path),
                commit_tx=True)

        pool.retry_operation_sync(write_some_data, None, os.path.join(database, "dirA1", "dirB1", "table"))

        def drop_table(session, path):
            session.drop_table(
                path
            )

        pool.retry_operation_sync(drop_table, None, os.path.join(database, "dirA1", "dirB1", "table"))


def test_turn_on_serverless_storage_billing(ydb_hostel_db, ydb_serverless_db, metering_file_path, ydb_private_client, ydb_client, request):
    logger.debug(
        "test for serverless db %s over hostel db %s", ydb_serverless_db, ydb_hostel_db
    )

    database = ydb_serverless_db

    logger.info(" database is %s", database)

    driver = ydb_client(database)
    driver.wait(120)

    driver.scheme_client.make_directory(os.path.join(database, "dirA0"))

    driver.scheme_client.make_directory(os.path.join(database, "dirA1"))
    driver.scheme_client.make_directory(os.path.join(database, "dirA1", "dirB1"))

    with ydb.SessionPool(driver) as pool:
        def create_table(session, path):
            session.create_table(
                path,
                ydb.TableDescription()
                .with_column(ydb.Column('id', ydb.OptionalType(ydb.DataType.Uint64)))
                .with_column(ydb.Column('value_string', ydb.OptionalType(ydb.DataType.Utf8)))
                .with_column(ydb.Column('value_num', ydb.OptionalType(ydb.DataType.Uint64)))
                .with_primary_key('id')
            )

        pool.retry_operation_sync(create_table, None, os.path.join(database, "dirA1", "dirB1", "table"))
        pool.retry_operation_sync(create_table, None, os.path.join(database, "dirA1", "dirB1", "table1"))

        def write_some_data(session, path):
            session.transaction().execute(
                """
                UPSERT INTO `{}` (id, value_string, value_num)
                           VALUES (1u, "Ok", 0u),
                                  (2u, "Also_Ok", 0u),
                                  (3u, "And_Ok_With_Locks", 0u);
                                  """.format(path),
                commit_tx=True)

        pool.retry_operation_sync(write_some_data, None, os.path.join(database, "dirA1", "dirB1", "table"))

        metering_start = os.path.getsize(metering_file_path)
        response = ydb_private_client.add_config_item("FeatureFlags { AllowServerlessStorageBillingForSchemeShard: true }")

        def remove_billing_config():
            for item_id in response.ConfigureResponse.AddedItemIds:
                ydb_private_client.console_request(
                    "ConfigureRequest { Actions { RemoveConfigItem { ConfigItemId { "
                    f"Id: {item_id} Generation: 1"
                    " } } } }"
                )

        request.addfinalizer(remove_billing_config)

        # Billing initializes on a minute boundary and needs two more boundaries to emit a record.
        billing_deadline = time.monotonic() + 240
        while time.monotonic() < billing_deadline:
            with open(metering_file_path, 'r') as metering_file:
                metering_file.seek(metering_start)
                records = [json.loads(line) for line in metering_file if line.endswith('\n')]
            bills = [record for record in records if record.get('schema') == 'ydb.serverless.v1' and record.get('resource_id') == database]
            if bills:
                logger.info(" metering has data for %s: %s", database, bills[-1])
                break
            logger.info(" wait data in metering file %s for %s", metering_file_path, database)
            time.sleep(15)
        else:
            pytest.fail(f"No fresh storage bill for {database} within 240 seconds")

        def drop_table(session, path):
            session.drop_table(
                path
            )

        pool.retry_operation_sync(drop_table, None, os.path.join(database, "dirA1", "dirB1", "table"))


def test_create_table_with_quotas(ydb_hostel_db, ydb_quoted_serverless_db, ydb_client):
    logger.debug(
        "test for serverless db %s over hostel db %s", ydb_quoted_serverless_db, ydb_hostel_db
    )

    database = ydb_quoted_serverless_db

    logger.info(" database is %s", database)

    driver = ydb_client(database)
    driver.wait(120)

    driver.scheme_client.make_directory(os.path.join(database, "dirA0"))

    def create_table(session, path):
        logger.debug("creating table %s", path)
        session.create_table(
            path,
            ydb.TableDescription()
            .with_column(ydb.Column('id', ydb.OptionalType(ydb.DataType.Uint64)))
            .with_column(ydb.Column('value_string', ydb.OptionalType(ydb.DataType.Utf8)))
            .with_column(ydb.Column('value_num', ydb.OptionalType(ydb.DataType.Uint64)))
            .with_primary_key('id')
        )

    with ydb.SessionPool(driver) as pool:
        pool.retry_operation_sync(create_table, None, os.path.join(database, "dirA0", "table"))

        with pool.checkout() as session:
            # We made two operations (1 mkdir, 1 table) so we should be out of per-minute quota
            with pytest.raises(ydb.Overloaded) as excinfo:
                create_table(session, os.path.join(database, "dirA0", "table2"))
                create_table(session, os.path.join(database, "dirA0", "table3"))
            assert "exceeded a limit" in str(excinfo.value)


def test_create_table_with_alter_quotas(ydb_hostel_db, ydb_serverless_db, ydb_cluster, ydb_client):
    logger.debug(
        "test for serverless db %s over hostel db %s", ydb_serverless_db, ydb_hostel_db
    )

    database = ydb_serverless_db

    status = ydb_cluster.get_database_status(database)
    assert len(status.schema_operation_quotas.leaky_bucket_quotas) == 0

    logger.debug("adding schema quotas to db %s", database)
    ydb_cluster.alter_serverless_database(database, schema_quotas=((2, 60), (4, 600)))

    status = ydb_cluster.get_database_status(database)
    assert len(status.schema_operation_quotas.leaky_bucket_quotas) == 2

    logger.info(" database is %s", database)

    driver = ydb_client(database)
    driver.wait(120)

    driver.scheme_client.make_directory(os.path.join(database, "dirA0"))

    def create_table(session, path):
        logger.debug("creating table %s", path)
        session.create_table(
            path,
            ydb.TableDescription()
            .with_column(ydb.Column('id', ydb.OptionalType(ydb.DataType.Uint64)))
            .with_column(ydb.Column('value_string', ydb.OptionalType(ydb.DataType.Utf8)))
            .with_column(ydb.Column('value_num', ydb.OptionalType(ydb.DataType.Uint64)))
            .with_primary_key('id')
        )

    with ydb.SessionPool(driver) as pool:
        pool.retry_operation_sync(create_table, None, os.path.join(database, "dirA0", "table"))

        with pool.checkout() as session:
            # We made two operations (1 mkdir, 1 table) so we should be out of per-minute quota
            with pytest.raises(ydb.Overloaded) as excinfo:
                create_table(session, os.path.join(database, "dirA0", "table2"))
                create_table(session, os.path.join(database, "dirA0", "table3"))
            assert "exceeded a limit" in str(excinfo.value)


def test_database_with_disk_quotas(ydb_hostel_db, ydb_disk_quoted_serverless_db, ydb_cluster, caplog, ydb_client, request):
    row_count = 1000
    batch_size = 100
    payload_size = 71680

    logger.debug(
        "test for serverless db %s over hostel db %s", ydb_disk_quoted_serverless_db, ydb_hostel_db
    )

    database = ydb_disk_quoted_serverless_db

    logger.info(" database is %s", database)

    driver = ydb_client(database)
    driver.wait(120)

    def create_table(session, path):
        logger.debug("creating table %s", path)
        session.create_table(
            path,
            ydb.TableDescription()
            .with_column(ydb.Column('id', ydb.OptionalType(ydb.DataType.Uint64)))
            .with_column(ydb.Column('value_string', ydb.OptionalType(ydb.DataType.Utf8)))
            .with_column(ydb.Column('value_num', ydb.OptionalType(ydb.DataType.Uint64)))
            .with_primary_key('id')
        )

    sessions = []
    created_sessions = []

    def close_session(session):
        if session.session_id:
            try:
                session.delete()
            except ydb.BadSession:
                pass

    def close_sessions():
        with contextlib.ExitStack() as cleanup:
            for session in created_sessions:
                cleanup.callback(close_session, session)

    request.addfinalizer(close_sessions)

    class SessionHolder(object):
        def __init__(self, session):
            self.session = session

        def __enter__(self):
            return self.session

        def __exit__(self, exc_type=None, exc_value=None, exc_traceback=None):
            if exc_type is None and exc_value is None:
                sessions.append(self.session)

    @gen.coroutine
    def async_session():
        if sessions:
            session = sessions.pop()
        else:
            session = yield driver.table_client.session().async_create()
            created_sessions.append(session)
        raise gen.Return(SessionHolder(session))

    def restart_coro_on_bad_session(func):
        @gen.coroutine
        @functools.wraps(func)
        def wrapped(*args, **kwargs):
            while True:
                try:
                    res = yield func(*args, **kwargs)
                except ydb.BadSession:
                    pass
                else:
                    break
            raise gen.Return(res)
        return wrapped

    @restart_coro_on_bad_session
    @gen.coroutine
    def async_write_key(path, key, value, ignore_out_of_space=True):
        try:
            with (yield async_session()) as session:
                query = yield session.async_prepare('''\
                    DECLARE $key AS Uint64;
                    DECLARE $value AS Utf8;

                    UPSERT INTO `{path}` (id, value_string) VALUES ($key, $value);
                '''.format(path=path))
                with session.transaction(ydb.SerializableReadWrite()) as tx:
                    yield tx.async_execute(
                        query,
                        parameters={
                            '$key': key,
                            '$value': value,
                        },
                        commit_tx=True,
                    )
        except ydb.Unavailable as e:
            if not ignore_out_of_space or not is_disk_space_quota_exceeded_exception(e):
                raise

    @restart_coro_on_bad_session
    @gen.coroutine
    def async_erase_key(path, key):
        with (yield async_session()) as session:
            query = yield session.async_prepare('''\
                DECLARE $key AS Uint64;

                DELETE FROM `{path}` WHERE id = $key;
            '''.format(path=path))
            with session.transaction(ydb.SerializableReadWrite()) as tx:
                logger.debug("erasing table %s key %r", path, key)
                yield tx.async_execute(
                    query,
                    parameters={
                        '$key': key,
                    },
                    commit_tx=True,
                )

    @restart_coro_on_bad_session
    @gen.coroutine
    def async_write_keys(path, start, cnt):
        try:
            with (yield async_session()) as session:
                query = yield session.async_prepare('''\
                    DECLARE $rows AS List<Struct<id: Uint64, value_string: Utf8>>;

                    UPSERT INTO `{path}` SELECT id, value_string FROM AS_TABLE($rows);
                '''.format(path=path))
                with session.transaction(ydb.SerializableReadWrite()) as tx:
                    yield tx.async_execute(
                        query,
                        parameters={
                            '$rows': [
                                {'id': key, 'value_string': 'a' * payload_size}
                                for key in range(start, start + cnt)
                            ],
                        },
                        commit_tx=True,
                    )
        except ydb.Unavailable as e:
            if not is_disk_space_quota_exceeded_exception(e):
                raise

    @gen.coroutine
    def async_erase_keys(path, start, cnt):
        futures = [async_erase_key(path, key) for key in range(start, start + cnt)]
        waiter = gen.WaitIterator(*futures)
        while not waiter.done():
            yield waiter.next()

    class BulkUpsertRow(object):
        __slots__ = ('id', 'value_string')

        def __init__(self, id, value_string):
            self.id = id
            self.value_string = value_string

    @gen.coroutine
    def async_bulk_upsert(path, rows):
        column_types = ydb.BulkUpsertColumns() \
            .add_column('id', ydb.OptionalType(ydb.PrimitiveType.Uint64)) \
            .add_column('value_string', ydb.OptionalType(ydb.PrimitiveType.Utf8))
        yield driver.table_client.async_bulk_upsert(path, rows, column_types)

    driver.scheme_client.make_directory(os.path.join(database, "dirA0"))
    with ydb.SessionPool(driver) as pool:
        path = os.path.join(database, "dirA0", "table")
        pool.retry_operation_sync(create_table, None, path)

        # Keep each transaction below 7 MiB while attempting more than the 64 MiB quota.
        # Avoid formatting every large request payload as protobuf text.
        with caplog.at_level(logging.INFO, logger="ydb.connection"):
            for start in range(0, row_count, batch_size):
                IOLoop.current().run_sync(lambda: async_write_keys(path, start=start, cnt=batch_size))

        for _ in range(60):
            time.sleep(1)
            described = ydb_cluster.client.describe(database, '')
            logger.debug('database state after write_keys: %s', described)
            if described.PathDescription.DomainDescription.DomainState.DiskQuotaExceeded:
                break
        else:
            assert False, 'database did not move into DiskQuotaExceeded state'

        # Writes should be denied when database moves into DiskQuotaExceeded state
        time.sleep(1)
        with pytest.raises(ydb.Unavailable, match=RE_DISK_SPACE_QUOTA_EXCEEDED):
            IOLoop.current().run_sync(lambda: async_write_key(path, 0, 'test', ignore_out_of_space=False))
        with pytest.raises(ydb.Unavailable, match=RE_DISK_SPACE_QUOTA_EXCEEDED):
            IOLoop.current().run_sync(lambda: async_bulk_upsert(path, [BulkUpsertRow(0, 'test')]))

        # Preserve point deletes for the disk-space reclamation check.
        with caplog.at_level(logging.INFO, logger="ydb.connection"):
            for start in range(0, row_count, batch_size):
                IOLoop.current().run_sync(lambda: async_erase_keys(path, start=start, cnt=batch_size))

        def count_rows(session):
            return session.transaction().execute(f"SELECT COUNT(*) AS row_count FROM `{path}`;", commit_tx=True)

        assert pool.retry_operation_sync(count_rows)[0].rows[0].row_count == 0

        for _ in range(60):
            time.sleep(1)
            described = ydb_cluster.client.describe(database, '')
            logger.debug('database state after erase_keys: %s', described)
            if not described.PathDescription.DomainDescription.DomainState.DiskQuotaExceeded:
                break
        else:
            assert False, 'database did not move out of DiskQuotaExceeded state'

        # Writes should be allowed again when database moves out of DiskQuotaExceeded state
        time.sleep(1)
        IOLoop.current().run_sync(lambda: async_write_key(path, 0, 'test', ignore_out_of_space=False))


def test_database_with_column_disk_quotas(ydb_hostel_db, ydb_disk_small_quoted_serverless_db, ydb_cluster, caplog, ydb_client):
    logger.debug(
        "test for serverless db %s over hostel db %s", ydb_disk_small_quoted_serverless_db, ydb_hostel_db
    )

    database = ydb_disk_small_quoted_serverless_db

    logger.info(" database is %s", database)

    driver = ydb_client(database)
    driver.wait(120)

    def create_table(session, path):
        logger.debug("creating table %s", path)

        session.execute_scheme(
            f"""
            CREATE TABLE `{path}` (
            ts Timestamp NOT NULL,
            value_string Utf8,
            PRIMARY KEY(ts)
            )
            PARTITION BY HASH(ts)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1,
                TTL=interval("PT1M") on ts
            )
        """
        )

    class BulkUpsertRow(object):
        __slots__ = ('ts', 'value_string')
        _payload_size = 1024
        _letter_translation = (string.ascii_lowercase * 10)[:256].encode('ascii')

        def __init__(self, ts):
            self.ts = ts
            # Generate fresh lowercase payloads in bulk instead of choosing each character in Python.
            data = random.getrandbits(8 * self._payload_size).to_bytes(self._payload_size, 'little')
            self.value_string = data.translate(self._letter_translation).decode('ascii')

    driver.scheme_client.make_directory(os.path.join(database, "dirA0"))
    with ydb.QuerySessionPool(driver) as qpool:
        path = os.path.join(database, "dirA0", "table")
        with ydb.SessionPool(driver) as pool:
            pool.retry_operation_sync(create_table, None, path)

        logger.info("Write data into table")
        column_types = ydb.BulkUpsertColumns() \
            .add_column('ts', ydb.OptionalType(ydb.PrimitiveType.Timestamp)) \
            .add_column('value_string', ydb.OptionalType(ydb.PrimitiveType.Utf8))
        now = datetime.datetime.now(datetime.timezone.utc)

        # Avoid formatting every large request payload as protobuf text.
        with caplog.at_level(logging.INFO, logger="ydb.connection"):
            for i in range(1000):
                bulk_size = 1000  # rows
                rows = [BulkUpsertRow((now + datetime.timedelta(microseconds=dt))) for dt in range(i * bulk_size, (i + 1) * bulk_size)]
                try:
                    driver.table_client.bulk_upsert(path, rows, column_types)
                except ydb.issues.Unavailable:
                    described = ydb_cluster.client.describe(database, '')
                    logger.debug('database state when oveloaded: %s', described)
                    assert described.PathDescription.DomainDescription.DomainState.DiskQuotaExceeded, 'database did not move into DiskQuotaExceeded state'
                    logger.info("Column disk quota reached after %d successful batches", i)
                    break
            else:
                assert False, 'database did not move into Overloaded state'

        logger.info("Upsert data whith SQL")
        with pytest.raises(ydb.issues.Unavailable, match=r'.*Column shard.*is overloaded.*'):
            qpool.execute_with_retries(
                "UPSERT INTO `{}` (ts, value_string) VALUES(Timestamp('2020-01-01T00:00:00.000000Z'), 'xxx')".format(path),
                retry_settings=RetrySettings(max_retries=0))

        logger.info("Waiting for data deleted by TTL")

        for _ in range(30):
            time.sleep(10)
            described = ydb_cluster.client.describe(database, '')
            logger.debug('database state when waiting for TTL: %s', described)
            if not described.PathDescription.DomainDescription.DomainState.DiskQuotaExceeded:
                break
        else:
            assert False, 'database did not move out of DiskQuotaExceeded state'


def list_endpoints(endpoint, database):
    logger.debug("List endpoints of %s", database)
    driver_config = ydb.DriverConfig(endpoint, database)
    with ydb.Driver(driver_config) as driver:
        driver.wait(120)
    resolver = ydb.DiscoveryEndpointsResolver(driver_config)
    result = resolver.resolve()
    if result is not None:
        return result.endpoints
    return result


def test_discovery(ydb_hostel_db, ydb_serverless_db, ydb_endpoint):
    hostel_db_endpoints = None
    serverless_db_endpoints = None
    for _ in range(60):
        hostel_db_endpoints = list_endpoints(ydb_endpoint, ydb_hostel_db)
        serverless_db_endpoints = list_endpoints(ydb_endpoint, ydb_serverless_db)
        if None in [hostel_db_endpoints, serverless_db_endpoints]:
            break
        if len(hostel_db_endpoints) == len(serverless_db_endpoints):
            break
        time.sleep(1)

    assert_that(hostel_db_endpoints, not_none())
    assert_that(serverless_db_endpoints, not_none())
    assert_that(serverless_db_endpoints, contains_inanyorder(*hostel_db_endpoints))


def test_discovery_with_inner_path(ydb_hostel_db, ydb_serverless_db, ydb_endpoint, ydb_client):
    driver = ydb_client(ydb_serverless_db)
    driver.wait(120)

    serverless_inner_path = os.path.join(ydb_serverless_db, "dirA0")
    driver.scheme_client.make_directory(serverless_inner_path)

    logger.debug("List endpoints of '%s' by path '%s'", ydb_serverless_db, serverless_inner_path)

    # discovery must reject inner (non-database) paths: only a domain or a subdomain
    resolver = ydb.DiscoveryEndpointsResolver(ydb.DriverConfig(ydb_endpoint, serverless_inner_path))
    result = resolver.resolve()
    assert result is None
    assert "Requested database does not exist" in resolver.debug_details()


def ydbcli_db_schema_exec(cluster, operation_proto):
    endpoint = f'{cluster.nodes[1].host}:{cluster.nodes[1].port}'
    args = [
        cluster.nodes[1].binary_path,
        f'--server=grpc://{endpoint}',
        'db',
        'schema',
        'exec',
        operation_proto,
    ]
    r = subprocess.run(args, capture_output=True)
    assert r.returncode == 0, r.stderr.decode('utf-8')


def alter_database_serverless_compute_resources_mode(cluster, database_path, serverless_compute_resources_mode):
    alter_proto = r'''ModifyScheme {
        OperationType: ESchemeOpAlterExtSubDomain
        WorkingDir: "%s"
        SubDomain {
            Name: "%s"
            ServerlessComputeResourcesMode: %s
        }
    }''' % (
        os.path.dirname(database_path),
        os.path.basename(database_path),
        serverless_compute_resources_mode
    )

    ydbcli_db_schema_exec(cluster, alter_proto)


def test_discovery_exclusive_nodes(ydb_hostel_db, ydb_serverless_db_with_exclusive_nodes, ydb_endpoint, ydb_cluster):
    alter_database_serverless_compute_resources_mode(
        ydb_cluster,
        ydb_serverless_db_with_exclusive_nodes,
        "EServerlessComputeResourcesModeShared"
    )

    database = ydb_serverless_db_with_exclusive_nodes

    def slot_ports(tenant):
        return {s.grpc_port for s in ydb_cluster.slots.values() if s._tenant_affiliation == tenant}

    shared_ports, exclusive_ports = slot_ports(ydb_hostel_db), slot_ports(database)
    assert shared_ports and exclusive_ports and shared_ports.isdisjoint(exclusive_ports)

    def snapshot(reply):
        assert reply.operation.status == StatusIds.SUCCESS
        result = discovery.ListEndpointsResult()
        assert reply.operation.result.Unpack(result)
        assert result.snapshot_hash
        return result

    with grpc.insecure_channel(ydb_endpoint) as channel:
        discover = DiscoveryServiceStub(channel).ListEndpoints
        for _ in range(60):
            replies = [discover(discovery.ListEndpointsRequest(database=db), timeout=5) for db in (ydb_hostel_db, database)]
            if all(reply.operation.status != StatusIds.UNAVAILABLE for reply in replies):
                hostel, current = map(snapshot, replies)
                if {ep.port for ep in hostel.endpoints} == shared_ports == {ep.port for ep in current.endpoints}:
                    break
            time.sleep(1)
        else:
            pytest.fail("shared endpoints did not become ready")
        assert {(ep.address, ep.port) for ep in current.endpoints} == {(ep.address, ep.port) for ep in hostel.endpoints}

        for mode in ("Exclusive", "Shared"):
            request = discovery.ListEndpointsRequest(database=database, snapshot_hash=current.snapshot_hash)
            poll = discover.future(request, timeout=30)
            with pytest.raises(grpc.FutureTimeoutError):
                poll.result(timeout=1)
            alter_database_serverless_compute_resources_mode(ydb_cluster, database, "EServerlessComputeResourcesMode" + mode)
            current = snapshot(poll.result())
            assert current.snapshot_hash != request.snapshot_hash
            expected = exclusive_ports if mode == "Exclusive" else shared_ports
            deadline = time.monotonic() + 60
            # Dedicated nodes can publish one at a time after the route switches.
            while {ep.port for ep in current.endpoints} != expected:
                assert {ep.port for ep in current.endpoints} <= expected
                remaining = deadline - time.monotonic()
                assert remaining > 0
                request.snapshot_hash = current.snapshot_hash
                current = snapshot(discover(request, timeout=remaining))


def test_create_table_using_exclusive_nodes(ydb_serverless_db_with_exclusive_nodes, ydb_cluster, ydb_client):
    alter_database_serverless_compute_resources_mode(
        ydb_cluster,
        ydb_serverless_db_with_exclusive_nodes,
        "EServerlessComputeResourcesModeExclusive"
    )

    database = ydb_serverless_db_with_exclusive_nodes
    driver = ydb_client(database)
    driver.wait(120)

    dir_path = os.path.join(database, "dir")
    driver.scheme_client.make_directory(dir_path)

    with ydb.SessionPool(driver) as pool:
        def create_table(session, path):
            session.create_table(
                path,
                ydb.TableDescription()
                .with_column(ydb.Column("id", ydb.OptionalType(ydb.DataType.Uint64)))
                .with_primary_key("id")
            )

        def write_some_data(session, path):
            session.transaction().execute(
                f"UPSERT INTO `{path}` (id) VALUES (1), (2), (3);",
                commit_tx=True)

        def drop_table(session, path):
            session.drop_table(
                path
            )

        table_path = os.path.join(dir_path, "create_table_with_exclusive_nodes_table")
        pool.retry_operation_sync(create_table, None, table_path)
        pool.retry_operation_sync(write_some_data, None, table_path)
        pool.retry_operation_sync(drop_table, None, table_path)


def test_seamless_migration_to_exclusive_nodes(ydb_serverless_db_with_exclusive_nodes, ydb_cluster, ydb_client):
    alter_database_serverless_compute_resources_mode(
        ydb_cluster,
        ydb_serverless_db_with_exclusive_nodes,
        "EServerlessComputeResourcesModeShared"
    )

    database = ydb_serverless_db_with_exclusive_nodes
    driver = ydb_client(database)
    driver.wait(120)

    with contextlib.ExitStack() as cleanup:
        session = driver.table_client.session().create()
        cleanup.callback(session.delete)
        path = os.path.join(database, "seamless_migration_table")
        session.create_table(
            path,
            ydb.TableDescription()
            .with_column(ydb.Column("id", ydb.OptionalType(ydb.DataType.Uint64)))
            .with_primary_key("id")
        )

        session.transaction().execute(
            f"UPSERT INTO `{path}` (id) VALUES (1), (2), (3);",
            commit_tx=True
        )

        alter_database_serverless_compute_resources_mode(
            ydb_cluster,
            ydb_serverless_db_with_exclusive_nodes,
            "EServerlessComputeResourcesModeExclusive"
        )

        # Old session keeps work fine with old connections to shared nodes
        session.transaction().execute(
            f"UPSERT INTO `{path}` (id) VALUES (4), (5), (6);",
            commit_tx=True
        )

        # Force rediscovery
        newDriver = ydb_client(database)
        newDriver.wait(120)
        session._driver = newDriver

        # Old session works fine with new connections to exclusive nodes
        session.transaction().execute(
            f"UPSERT INTO `{path}` (id) VALUES (7), (8), (9);",
            commit_tx=True
        )

        # New session works fine
        newSession = newDriver.table_client.session().create()
        cleanup.callback(newSession.delete)
        newSession.transaction().execute(
            f"UPSERT INTO `{path}` (id) VALUES (10), (11), (12);",
            commit_tx=True
        )


def get_effective_permission_names(scheme_client, path, subject):
    desc = scheme_client.describe_path(path)
    names = set()
    for p in desc.effective_permissions:
        if p.subject == subject:
            names.update(p.permission_names)
    return names


def test_connect_permission_not_inherited_in_serverless(ydb_hostel_db, ydb_serverless_db, ydb_root, ydb_client, request):
    connect_permission = 'ydb.database.connect'
    inheritable_permission = 'ydb.generic.read'

    root_domain_driver = ydb_client(ydb_root)
    root_domain_driver.wait(120)
    root_domain_sc = root_domain_driver.scheme_client

    serverless_subdomain_driver = ydb_client(ydb_serverless_db)
    serverless_subdomain_driver.wait(120)
    serverless_subdomain_sc = serverless_subdomain_driver.scheme_client

    original_permissions = get_effective_permission_names(root_domain_sc, ydb_root, 'user1')
    added_permissions = {connect_permission, inheritable_permission} - original_permissions

    def restore_root_permissions():
        if added_permissions:
            root_domain_sc.modify_permissions(
                ydb_root,
                ydb.ModifyPermissionsSettings().revoke_permissions('user1', added_permissions)
            )

    request.addfinalizer(restore_root_permissions)

    root_domain_sc.modify_permissions(
        ydb_root,
        ydb.ModifyPermissionsSettings().grant_permissions('user1', (connect_permission,))
    )

    root_domain_sc.modify_permissions(
        ydb_root,
        ydb.ModifyPermissionsSettings().grant_permissions('user1', (inheritable_permission,))
    )

    inner_path = os.path.join(ydb_serverless_db, "dirA0")
    serverless_subdomain_sc.make_directory(inner_path)

    # at the serverless database root user1 must have both connect (inherited from /Root)
    # and the ordinary inheritable permission
    serverless_root_perms = get_effective_permission_names(root_domain_sc, ydb_serverless_db, 'user1')
    logger.info("effective permissions of user1 at serverless root %s: %s", ydb_serverless_db, serverless_root_perms)
    assert connect_permission in serverless_root_perms, \
        "connect permission granted on /Root must be inherited down to the serverless database root"
    assert inheritable_permission in serverless_root_perms, \
        "ordinary inheritable permission granted on /Root must be inherited down to the serverless database root"

    # inside the serverless database the connect permission must NOT leak,
    # while the ordinary inheritable permission must still be inherited
    inner_perms = get_effective_permission_names(serverless_subdomain_sc, inner_path, 'user1')
    logger.info("effective permissions of user1 at inner %s: %s", inner_path, inner_perms)
    assert connect_permission not in inner_perms, \
        "connect permission must NOT be inherited into objects inside a serverless database"
    assert inheritable_permission in inner_perms, \
        "ordinary inheritable permission must still be inherited inside a serverless database"
