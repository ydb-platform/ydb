PY3TEST()

TEST_SRCS(
    test_offline_failover.py
    test_xxh3.py
)

DATA(
    arcadia/ydb/tools/bridge_offline_failover/bridge_offline_failover.py
    arcadia/ydb/tools/bridge_offline_failover/ut/xxh3_ref.txt
)

DEPENDS(
    ydb/tools/bridge_offline_failover
)

PEERDIR(
    library/python/testing/yatest_common
)

END()
