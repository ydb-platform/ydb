UNITTEST_FOR(ydb/core/kqp)

FORK_SUBTESTS()
IF (SANITIZER_TYPE)
    SPLIT_FACTOR(98)
ELSE()
    SPLIT_FACTOR(50)
ENDIF()

REQUIREMENTS(cpu:1)
SIZE(MEDIUM)

# The debug sections of this test binary exceed the DWARF32 relocation limit.
IF (OS_LINUX)
    LDFLAGS(-Wl,--strip-debug)
ENDIF()

SRCS(
    kqp_indexes_vector_ut.cpp
    kqp_indexes_hnsw_ut.cpp
    kqp_vector_execution_ut.cpp
)

PEERDIR(
    library/cpp/threading/local_executor
    ydb/core/kqp
    ydb/core/kqp/ut/common
    ydb/core/kqp/ut/indexes/common
    ydb/library/yql/providers/common/http_gateway
    ydb/library/yql/udfs/common/knn
    yql/essentials/sql/pg_dummy
    ydb/public/sdk/cpp/adapters/issue
)

YQL_LAST_ABI_VERSION()

END()
