UNITTEST()

YQL_LAST_ABI_VERSION()

PEERDIR(
    library/cpp/digest/md5
    library/cpp/json
    library/cpp/resource
    library/cpp/testing/common
    library/cpp/testing/unittest
    ydb/core/protos
    ydb/library/wasm/api
    ydb/library/wasm/engine
    ydb/public/lib/udf/manifest
    ydb/services/udf_store/wasm
    ydb/services/udf_store/wasm/object_framework
    yql/essentials/ast
    yql/essentials/minikql
    yql/essentials/minikql/computation
    yql/essentials/public/udf
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

IF (OS_LINUX)
    DEPENDS(ydb/tests/functional/udf_store/examples/native_math)
ENDIF()

SRCS(
    async_runtime_ut.cpp
    exact_bridge_runtime_ut.cpp
    manifest_ut.cpp
    native_host_ut.cpp
    blob_chunks_ut.cpp
    bridge_abi_ut.cpp
    bridge_dict_ut.cpp
    bridge_leak_ut.cpp
    bridge_node_table_ut.cpp
    bridge_typecheck_ut.cpp
    compartment_manager_ut.cpp
    object_framework_ut.cpp
    objects_abi_ut.cpp
    shared_ctx_ut.cpp
    throw_exception_ut.cpp
    udf_name_ut.cpp
    with_helpers_ut.cpp
    ../wasm/manifest.cpp
    ../blob_chunks.cpp
    ../udf_name.cpp
)

RESOURCE(
    ydb/tests/functional/udf_store/data/wasm/local_udf.wat /local_udf.wat
    ydb/tests/functional/udf_store/data/wasm/local_udf_manifest.json /local_udf_manifest.json
    ydb/tests/functional/udf_store/data/wasm/with_native_http.wat /with_native_http.wat
    ydb/tests/functional/udf_store/data/wasm/with_native_http_manifest.json /with_native_http_manifest.json
    ydb/services/udf_store/ut/data/async_coroutine.wasm /async_coroutine.wasm
    ydb/services/udf_store/ut/data/throw_with_dwarf.wasm /throw_with_dwarf.wasm
)

END()
