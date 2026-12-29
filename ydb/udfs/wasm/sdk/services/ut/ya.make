PY3TEST()

PY_SRCS(
    ${ARCADIA_ROOT}/ydb/udfs/wasm/sdk/services/generate.py=ydb.udfs.wasm.sdk.services.generate
)

TEST_SRCS(test_generate.py)

PEERDIR(library/python/testing/yatest_common)

DATA(
    arcadia/ydb/udfs/wasm/profile/manifest.json
    arcadia/ydb/udfs/wasm/echo/manifest.json
)

END()
