import time

import grpc
import pytest

from ydb.public.api.grpc import ydb_secret_v1_pb2_grpc
from ydb.public.api.protos import ydb_secret_pb2, ydb_status_codes_pb2
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.oss.ydb_sdk_import import ydb

ADMIN = "root@builtin"
USER = "reader@builtin"
DESCRIBE_SCHEMA = "ydb.granular.describe_schema"
DATABASE_USE = "ydb.generic.use"
DATABASE_CONNECT = "ydb.database.connect"
DATABASE_CREATE = "ydb.database.create"
DATABASE_DROP = "ydb.database.drop"

CLUSTER_CONFIG = dict(
    default_clusteradmin=ADMIN,
    enforce_user_token_requirement=True,
    extra_feature_flags=["enable_schema_secrets", "enable_read_secret_rpc_handler"],
    extra_grpc_services=["secret"],
)


@pytest.fixture(scope="module")
def ydb_cluster_configuration(request):
    return getattr(request, "param", CLUSTER_CONFIG)


@pytest.fixture(scope="module")
def ydb_configurator(ydb_cluster_configuration):
    config = KikimrConfigGenerator(**ydb_cluster_configuration)
    if ydb_cluster_configuration["enforce_user_token_requirement"]:
        # Dynamic nodes need a token to fetch their configuration from CMS.
        config.yaml_config.setdefault("auth_config", {})["staff_api_user_token"] = config.default_clusteradmin
    return config


def read_secret(stub, database, path, token, timeout=10):
    metadata = [("x-ydb-database", database)]
    if token:
        metadata.append(("x-ydb-auth-ticket", token))
    return stub.ReadSecret(ydb_secret_pb2.ReadSecretRequest(path=path), metadata=metadata, timeout=timeout).operation


def read_secret_after_grant(stub, database, path, token):
    # ModifyPermissions can return before the serving node sees the grant.
    deadline = time.monotonic() + 10
    operation = read_secret(stub, database, path, token)
    while (
        operation.ready
        and operation.status == ydb_status_codes_pb2.StatusIds.UNAUTHORIZED
        and not operation.HasField("result")
    ):
        time.sleep(0.1)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        operation = read_secret(stub, database, path, token, timeout=remaining)
    return operation


@pytest.fixture
def stub(ydb_endpoint):
    with grpc.insecure_channel(ydb_endpoint) as channel:
        yield ydb_secret_v1_pb2_grpc.SecretServiceStub(channel)


@pytest.fixture
def driver(ydb_client, ydb_database):
    admin_driver = ydb_client(ydb_database, credentials=ydb.AuthTokenCredentials(ADMIN))
    admin_driver.wait(timeout=10)
    return admin_driver


def create_secret_with_private_acl(driver, path, value, owner):
    with ydb.QuerySessionPool(driver) as pool:
        pool.execute_with_retries(f"CREATE SECRET `{path}` WITH (value = '{value}')")
    permissions = ydb.ModifyPermissionsSettings().change_owner(owner).clear_permissions()
    permissions.to_pb().interrupt_inheritance = True
    driver.scheme_client.modify_permissions(path, permissions)


@pytest.mark.parametrize(
    "ydb_cluster_configuration",
    [
        dict(
            CLUSTER_CONFIG,
            enforce_user_token_requirement=False,
            extra_feature_flags=["enable_schema_secrets"],
            disabled_feature_flags=["enable_read_secret_rpc_handler"],
        )
    ],
    indirect=True,
    scope="module",
    ids=["flag-off"],
)
def test_read_rejects_all_callers_when_flag_is_off(stub, ydb_database, driver):
    path = f"{ydb_database}/secret"
    create_secret_with_private_acl(driver, path, "test-value", ADMIN)
    driver.scheme_client.modify_permissions(
        ydb_database, ydb.ModifyPermissionsSettings().grant_permissions(USER, [DATABASE_CONNECT])
    )

    for token in (ADMIN, USER, None):
        with pytest.raises(grpc.RpcError) as error:
            read_secret(stub, ydb_database, path, token)
        assert error.value.code() == grpc.StatusCode.FAILED_PRECONDITION


@pytest.mark.parametrize(
    "ydb_cluster_configuration",
    [dict(CLUSTER_CONFIG, enforce_user_token_requirement=False)],
    indirect=True,
    ids=["auth-optional"],
)
def test_read_with_optional_authentication(stub, ydb_database, driver):
    driver.scheme_client.modify_permissions(
        ydb_database,
        ydb.ModifyPermissionsSettings().grant_permissions(USER, [DATABASE_USE]),
    )
    path = f"{ydb_database}/secret"
    create_secret_with_private_acl(driver, path, "test-value", ADMIN)

    missing_path = f"{ydb_database}/missing"
    for target in (path, missing_path):
        denied = read_secret(stub, ydb_database, target, USER)
        assert denied.ready and denied.status == ydb_status_codes_pb2.StatusIds.UNAUTHORIZED, denied.issues
        assert not denied.HasField("result")

    allowed = read_secret(stub, ydb_database, path, None)
    assert allowed.ready and allowed.status == ydb_status_codes_pb2.StatusIds.SUCCESS, allowed.issues
    result = ydb_secret_pb2.ReadSecretResult()
    assert allowed.result.Unpack(result)
    assert result.value == b"test-value"

    missing = read_secret(stub, ydb_database, missing_path, None)
    assert missing.ready and missing.status == ydb_status_codes_pb2.StatusIds.SCHEME_ERROR, missing.issues
    assert not missing.HasField("result")


def test_read_requires_token_when_authentication_is_required(stub, ydb_database, driver):
    path = f"{ydb_database}/secret"
    create_secret_with_private_acl(driver, path, "test-value", ADMIN)

    with pytest.raises(grpc.RpcError) as error:
        read_secret(stub, ydb_database, path, None)
    assert error.value.code() == grpc.StatusCode.UNAUTHENTICATED


def test_read_follows_secret_ownership(stub, ydb_database, driver, ydb_client):
    driver.scheme_client.modify_permissions(
        ydb_database, ydb.ModifyPermissionsSettings().grant_permissions(USER, [DATABASE_CONNECT])
    )
    path = f"{ydb_database}/secret"
    create_secret_with_private_acl(driver, path, "test-value", USER)

    allowed = read_secret(stub, ydb_database, path, USER)
    assert allowed.ready and allowed.status == ydb_status_codes_pb2.StatusIds.SUCCESS, allowed.issues
    result = ydb_secret_pb2.ReadSecretResult()
    assert allowed.result.Unpack(result)
    assert result.value == b"test-value"

    owner_driver = ydb_client(ydb_database, credentials=ydb.AuthTokenCredentials(USER))
    owner_driver.wait(timeout=10)
    owner_driver.scheme_client.modify_permissions(path, ydb.ModifyPermissionsSettings().change_owner(ADMIN))

    denied = read_secret(stub, ydb_database, path, USER)
    assert denied.ready and denied.status == ydb_status_codes_pb2.StatusIds.UNAUTHORIZED, denied.issues
    assert not denied.HasField("result")


def test_cluster_administrator_cannot_read_unowned_secret_with_drop_only(stub, ydb_database, driver):
    path = f"{ydb_database}/secret"
    create_secret_with_private_acl(driver, path, "test-value", USER)
    root_acl = ydb.ModifyPermissionsSettings().clear_permissions().change_owner(USER)
    # The ydb_database fixture drops the database as ADMIN after this test.
    root_acl.grant_permissions(ADMIN, [DATABASE_CONNECT, DATABASE_DROP, DESCRIBE_SCHEMA])
    root_acl.to_pb().interrupt_inheritance = True
    driver.scheme_client.modify_permissions(ydb_database, root_acl)

    denied = read_secret(stub, ydb_database, path, ADMIN)
    assert denied.ready and denied.status == ydb_status_codes_pb2.StatusIds.UNAUTHORIZED, denied.issues
    assert not denied.HasField("result")


def test_admin_read_rejects_missing_secret_and_directory(stub, ydb_database, driver):
    # ReadSecret rejects a path that does not exist and paths that point to directories.
    directory = f"{ydb_database}/directory"
    driver.scheme_client.make_directory(directory)
    for path in (f"{ydb_database}/missing", directory, "/"):
        operation = read_secret(stub, ydb_database, path, ADMIN)
        assert operation.status == ydb_status_codes_pb2.StatusIds.SCHEME_ERROR, operation.issues
        assert not operation.HasField("result")

    # A directory supplied as the database cannot authorize the read through database permissions.
    path = f"{directory}/secret"
    create_secret_with_private_acl(driver, path, "test-value", USER)
    operation = read_secret(stub, directory, path, ADMIN)
    assert operation.status == ydb_status_codes_pb2.StatusIds.BAD_REQUEST, operation.issues
    assert not operation.HasField("result")

    driver.scheme_client.modify_permissions(
        directory, ydb.ModifyPermissionsSettings().grant_permissions(USER, [DATABASE_CONNECT])
    )
    # The secret owner can still read it through a request scoped to that directory.
    owned = read_secret(stub, directory, path, USER)
    assert owned.ready and owned.status == ydb_status_codes_pb2.StatusIds.SUCCESS, owned.issues
    result = ydb_secret_pb2.ReadSecretResult()
    assert owned.result.Unpack(result)
    assert result.value == b"test-value"


@pytest.mark.parametrize("value", ["test-value", ""])
def test_database_create_and_drop_read_secret_without_describe_schema(stub, ydb_database, driver, value):
    path = f"{ydb_database}/secret"
    create_secret_with_private_acl(driver, path, value, ADMIN)
    driver.scheme_client.modify_permissions(
        ydb_database, ydb.ModifyPermissionsSettings().grant_permissions(USER, [DATABASE_CONNECT])
    )

    # DescribeSecret also accepts both database permissions, so check the secret ACL before granting them.
    description = stub.DescribeSecret(
        ydb_secret_pb2.DescribeSecretRequest(path=path),
        metadata=[("x-ydb-database", ydb_database), ("x-ydb-auth-ticket", USER)],
        timeout=10,
    ).operation
    assert description.ready and description.status == ydb_status_codes_pb2.StatusIds.UNAUTHORIZED, description.issues
    assert not description.HasField("result")

    driver.scheme_client.modify_permissions(
        ydb_database, ydb.ModifyPermissionsSettings().grant_permissions(USER, [DATABASE_CREATE, DATABASE_DROP])
    )
    operation = read_secret_after_grant(stub, ydb_database, path, USER)
    assert operation.ready and operation.status == ydb_status_codes_pb2.StatusIds.SUCCESS, operation.issues
    result = ydb_secret_pb2.ReadSecretResult()
    assert operation.result.Unpack(result)
    assert result.value == value.encode()


def test_database_create_and_drop_are_scoped_to_one_database(stub, ydb_database, ydb_database_module_scope, ydb_client, driver):
    # Ownership and database-root permissions are checked within the database named in the request.
    other_database = ydb_database_module_scope
    other_driver = ydb_client(other_database, credentials=ydb.AuthTokenCredentials(ADMIN))
    other_driver.wait(timeout=10)
    other_path = f"{other_database}/secret"
    create_secret_with_private_acl(other_driver, other_path, "other-database-value", USER)
    local_path = f"{ydb_database}/secret"
    create_secret_with_private_acl(driver, local_path, "local-value", ADMIN)
    driver.scheme_client.modify_permissions(
        ydb_database, ydb.ModifyPermissionsSettings().grant_permissions(USER, [DATABASE_CONNECT])
    )
    for path in (local_path, other_path):
        denied = read_secret(stub, ydb_database, path, USER)
        assert denied.ready and denied.status == ydb_status_codes_pb2.StatusIds.UNAUTHORIZED, denied.issues
        assert not denied.HasField("result")

    driver.scheme_client.modify_permissions(
        ydb_database,
        ydb.ModifyPermissionsSettings().grant_permissions(USER, [DATABASE_CONNECT, DATABASE_CREATE, DATABASE_DROP]),
    )

    # Only the database permissions can grant USER access to the local secret owned by ADMIN.
    allowed = read_secret_after_grant(stub, ydb_database, local_path, USER)
    assert allowed.ready and allowed.status == ydb_status_codes_pb2.StatusIds.SUCCESS, allowed.issues
    result = ydb_secret_pb2.ReadSecretResult()
    assert allowed.result.Unpack(result)
    assert result.value == b"local-value"

    denied = read_secret(stub, ydb_database, other_path, USER)
    assert denied.ready and denied.status == ydb_status_codes_pb2.StatusIds.SCHEME_ERROR, denied.issues
    assert not denied.HasField("result")


@pytest.mark.parametrize("revoked", [DATABASE_CREATE, DATABASE_DROP])
def test_read_requires_both_database_permissions_after_revoke(stub, ydb_database, driver, revoked):
    path = f"{ydb_database}/secret"
    create_secret_with_private_acl(driver, path, "test-value", ADMIN)
    driver.scheme_client.modify_permissions(
        ydb_database,
        ydb.ModifyPermissionsSettings().grant_permissions(USER, [DATABASE_CONNECT, DATABASE_CREATE, DATABASE_DROP]),
    )
    driver.scheme_client.modify_permissions(
        path, ydb.ModifyPermissionsSettings().grant_permissions(USER, [DESCRIBE_SCHEMA, DATABASE_CREATE, DATABASE_DROP])
    )

    allowed = read_secret_after_grant(stub, ydb_database, path, USER)
    assert allowed.ready and allowed.status == ydb_status_codes_pb2.StatusIds.SUCCESS, allowed.issues
    driver.scheme_client.modify_permissions(
        ydb_database, ydb.ModifyPermissionsSettings().revoke_permissions(USER, [revoked])
    )

    description = stub.DescribeSecret(
        ydb_secret_pb2.DescribeSecretRequest(path=path),
        metadata=[("x-ydb-database", ydb_database), ("x-ydb-auth-ticket", USER)],
        timeout=10,
    ).operation
    assert description.ready and description.status == ydb_status_codes_pb2.StatusIds.SUCCESS, description.issues
    denied = read_secret(stub, ydb_database, path, USER)
    assert denied.ready and denied.status == ydb_status_codes_pb2.StatusIds.UNAUTHORIZED, denied.issues
    assert not denied.HasField("result")
