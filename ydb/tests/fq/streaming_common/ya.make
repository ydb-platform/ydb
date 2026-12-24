PY3_LIBRARY()

STYLE_PYTHON()

PY_SRCS(
    common.py
)

PEERDIR(
    contrib/python/PyYAML
    contrib/python/pytest
    contrib/python/requests
    library/python/testing/yatest_common
    ydb/public/api/protos
    ydb/public/sdk/python
    ydb/tests/library
    ydb/tests/tools/datastreams_helpers
    ydb/tests/tools/fq_runner
)

END()

RECURSE(
    iam_grpc_emulator
    vm_metadata_emulator
)

RECURSE_FOR_TESTS(
    ut
)
