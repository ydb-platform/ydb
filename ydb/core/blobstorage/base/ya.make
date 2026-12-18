LIBRARY()

PEERDIR(
    ydb/library/actors/wilson
    library/cpp/deprecated/atomic
    library/cpp/lwtrace
    ydb/core/base
    ydb/core/protos
)

SRCS(
    batched_vec.h
    blobstorage_events.cpp
    blobstorage_events.h
    blobstorage_oos_defs.h
    infer_pdisk_slot_count_settings.h
    blobstorage_vdiskid.cpp
    blobstorage_vdiskid.h
    blobstorage_syncstate.cpp
    blobstorage_syncstate.h
    defs.h
    html.cpp
    html.h
    pdisk_config_validation.h
    pdisk_filter.cpp
    pdisk_filter.h
    ptr.h
    vdisk_lsn.h
    vdisk_sync_common.h
    vdisk_priorities.h
    vdisk_priorities.cpp
    utility.h
)

END()

RECURSE_FOR_TESTS(
    ut
)
