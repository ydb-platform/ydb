GTEST()

SIZE(SMALL)

PEERDIR(
    ydb/core/blobstorage/base
    library/cpp/getopt
    library/cpp/svnversion
    ydb/core/erasure
    ydb/core/protos
)

SRCS(
    data_center_states_ut.cpp
    database_space_ut.cpp
    interpile_assimilate_ut.cpp
    pdisk_filter_ut.cpp
    storage_pool_pile_override_ut.cpp
    ydb/core/blobstorage/base/batched_vec_ut.cpp
    ydb/core/blobstorage/base/bufferwithgaps_ut.cpp
    ydb/core/blobstorage/base/ptr_ut.cpp
)

END()
