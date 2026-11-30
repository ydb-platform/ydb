UNITTEST()

FORK_SUBTESTS()

SIZE(MEDIUM)

REQUIREMENTS(cpu:1)

SRCS(
    static_donor_ut.cpp
)

PEERDIR(
    ydb/core/blobstorage/ut_blobstorage/lib
    ydb/core/cms
    ydb/core/cms/console
    ydb/core/tablet
)

END()
