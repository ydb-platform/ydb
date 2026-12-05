UNITTEST()

SIZE(MEDIUM)

SRCS(
    pdisk_log_ut.cpp
    pdisk_write_errors_ut.cpp
)

PEERDIR(
    library/cpp/protobuf/util
    ydb/core/blobstorage/pdisk/mock
    ydb/core/load_test/blobstorage
    ydb/core/util/actorsys_test
)

END()
