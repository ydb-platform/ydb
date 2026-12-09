import logging
import pytest
import random
import string
import yatest.common

from ydb.tests.library.harness.param_constants import kikimr_driver_path
from ydb.tests.library.compatibility.fixtures import inter_stable_binary_path
from ydb.tests.fq.streaming_common.common import Kikimr, get_ydb_config, set_test_env

logger = logging.getLogger(__name__)


@pytest.fixture(scope="module")
def kikimr(request):
    param = getattr(request, "param", {})
    set_test_env(request)

    main_binary_path = kikimr_driver_path()
    stable_binary_path = (
        yatest.common.binary_path("ydb/tests/compatibility/fq_streaming/binaries/ydbd-26.3.1.30")
        if param.get("use_legacy_binary")
        else inter_stable_binary_path
    )

    logger.info(f"Main binary path: {main_binary_path}")
    logger.info(f"Stable binary path: {stable_binary_path}")

    config = get_ydb_config(request)
    config.set_binary_paths([main_binary_path])

    if param.get("is_compatibility_tests", False):
        # Older nodes register with a slashless database name.
        config.yaml_config["feature_flags"]["enable_relative_paths"] = False

    config.yaml_config["feature_flags"]["enable_secure_script_executions"] = False
    if max_message_size := param.get("max_message_size"):
        config.yaml_config["grpc_config"]["max_message_size"] = max_message_size
        config.yaml_config["pqconfig"]["max_message_size_bytes"] = max_message_size
    kikimr = Kikimr(
        config,
        main_binary_path=main_binary_path,
        stable_binary_path=stable_binary_path,
        enable_discovery=param.get("enable_discovery", True),
        tenant_database="/Root/my_tenant",
        is_compatibility_tests=param.get("is_compatibility_tests", False),
    )
    yield kikimr
    kikimr.stop()


@pytest.fixture
def entity_name(request):
    suffix = ''.join(random.choices(string.ascii_letters + string.digits, k=8))

    def entity_name_wrapper(name: str) -> str:
        return f"{name}_{suffix}"

    return entity_name_wrapper
