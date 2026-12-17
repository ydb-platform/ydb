UNITTEST()

IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

DEPENDS(ydb/apps/ydb/experimental/ydb)
ENV(YDB_CLI_BINARY="ydb/apps/ydb/experimental/ydb/ydb")

SRCDIR(ydb/apps/ydb/ut)

SRCS(
    run_ydb.cpp
    workload-scheme.cpp
)

PEERDIR(
    ydb/public/sdk/cpp/src/client/scheme
    ydb/public/sdk/cpp/src/client/table
    ydb/public/sdk/cpp/src/client/topic
)

INCLUDE(${ARCADIA_ROOT}/ydb/public/tools/ydb_recipe/recipe.inc)

END()
