LIBRARY()

PEERDIR(
    ydb/library/actors/core
    library/cpp/digest/crc32c
    ydb/core/base
    ydb/core/base/services
    ydb/core/blobstorage/crypto
    ydb/core/blobstorage/vdisk/ingress
    ydb/core/protos
)

SRCS(
    group_blob_cipher.cpp
    blobstorage_groupinfo_blobmap.cpp
    blobstorage_groupinfo_blobmap.h
    blobstorage_groupinfo.cpp
    blobstorage_groupinfo.h
    blobstorage_groupinfo_data_check.h
    blobstorage_groupinfo_iter.h
    blobstorage_groupinfo_mirror3dc_state.h
    blobstorage_groupinfo_partlayout.cpp
    blobstorage_groupinfo_partlayout.h
    blobstorage_groupinfo_quorum.h
    blobstorage_groupinfo_quorum_mirror3dc.cpp
    blobstorage_groupinfo_quorum_mirror3of4.cpp
    blobstorage_groupinfo_quorum_ordinary.cpp
    blobstorage_groupinfo_sets.h
    defs.h
)

END()

RECURSE_FOR_TESTS(
    ut
)
