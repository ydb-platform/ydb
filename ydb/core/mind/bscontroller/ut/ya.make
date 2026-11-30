UNITTEST_FOR(ydb/core/mind/bscontroller)

SRCS(
    bridge_storage_ut.cpp
    bsc_audit_ut.cpp
    database_space_ut.cpp
    grouper_ut.cpp
    group_mapper_ut.cpp
    layout_helpers_ut.cpp
    mv_object_map_ut.cpp
    storage_pool_stat_ut.cpp
)

FORK_SUBTESTS()
SPLIT_FACTOR(30)

IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

PEERDIR(
    ydb/library/actors/util
    ydb/core/yql_testlib
)

END()
