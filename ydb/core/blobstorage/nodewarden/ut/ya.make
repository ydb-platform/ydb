UNITTEST_FOR(ydb/core/blobstorage/nodewarden)

FORK_SUBTESTS()

REQUIREMENTS(cpu:2)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:1)
ENDIF()
IF (SANITIZER_TYPE == "thread")
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

PEERDIR(
    ydb/core/blobstorage/pdisk/metadata
    ydb/core/testlib/default
    ydb/core/util/actorsys_test
)

SRCS(
    blobstorage_executor_pool_mapping_ut.cpp
    blobstorage_node_warden_ut.cpp
    bind_queue_ut.cpp
    distconf_selfheal_ut.cpp
    distconf_ut.cpp
    node_warden_cache_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
