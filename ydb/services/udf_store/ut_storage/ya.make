UNITTEST()

# Avoid DWARF32 relocation overflow when linking this test executable.
IF (OS_LINUX)
    LDFLAGS(-Wl,--strip-debug)
ENDIF()

SIZE(MEDIUM)
YQL_LAST_ABI_VERSION()

SRCS(
    artifact_state_ut.cpp
)

PEERDIR(
    library/cpp/testing/unittest
    ydb/core/kqp/ut/common
    ydb/public/sdk/cpp/src/client/proto
    ydb/services/udf_store
    ydb/services/udf_store/metadata_subscription
    yql/essentials/sql/pg_dummy
)

END()
