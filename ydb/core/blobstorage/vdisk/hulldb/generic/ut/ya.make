UNITTEST_FOR(ydb/core/blobstorage/vdisk/hulldb/generic)

SIZE(MEDIUM)

PEERDIR(
    library/cpp/getopt
    library/cpp/svnversion
    ydb/core/base
    ydb/core/blobstorage/vdisk/common
    ydb/core/blobstorage/vdisk/hulldb
    ydb/core/blobstorage/vdisk/ingress
)

SRCS(
    hullds_idx_counters_ut.cpp
    hullds_sst_it_all_ut.cpp
    hullds_sst_packed_ut.cpp
    blobstorage_hullwritesst_ut.cpp
    blobstorage_hullwritesst_estimate_ut.cpp
    blobstorage_hullwritesst_space_model_ut.cpp
    blobstorage_hulldatamerger_ut.cpp
)

END()
