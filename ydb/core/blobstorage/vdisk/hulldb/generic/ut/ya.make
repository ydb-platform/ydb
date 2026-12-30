UNITTEST_FOR(ydb/core/blobstorage/vdisk/hulldb/generic)

FORK_SUBTESTS()

SIZE(MEDIUM)

PEERDIR(
    library/cpp/getopt
    library/cpp/svnversion
    ydb/core/base
    ydb/core/blobstorage/vdisk/common
    ydb/core/blobstorage/vdisk/hulldb
)

SRCS(
    hullds_sst_it_all_ut.cpp
    hullds_sst_packed_ut.cpp
    blobstorage_hullwritesst_ut.cpp
)

END()
