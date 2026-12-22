UNITTEST()

FORK_SUBTESTS()

IF (SANITIZER_TYPE == "thread" OR WITH_VALGRIND)
    SIZE(LARGE)
    TAG(ya:fat)
ELSE()
    SIZE(MEDIUM)
ENDIF()

SRCS(
    main.cpp
    pdisk_filter_compatibility_ut.cpp
    sys_view_ut.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/blobstorage
    ydb/core/blobstorage/base
    ydb/core/blobstorage/dsproxy/mock
    ydb/core/mind/bscontroller
    ydb/core/protos
    ydb/core/tablet_flat/test/libs/table
    ydb/core/testlib/default
    ydb/core/testlib/basics
    yql/essentials/sql/v1_dummy
)

YQL_LAST_ABI_VERSION()

REQUIREMENTS(network:full)

END()
