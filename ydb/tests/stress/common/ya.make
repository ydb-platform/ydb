PY3_LIBRARY()

    SUPPRESSIONS(
        ${ARCADIA_ROOT}/ydb/tests/tsan.supp
    )

    PY_SRCS (
        common.py
        diagnostics.py
        publish_metrics.py
        instrumented_client.py
        instrumented_pools.py
    )
    PEERDIR(
        contrib/python/requests
        ydb/public/sdk/python
    )

END()
