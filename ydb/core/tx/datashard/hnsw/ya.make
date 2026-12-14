LIBRARY()

SRCS(
    journal.cpp
    serialization.cpp
)

PEERDIR(
    library/cpp/digest/crc32c
    ydb/core/base
    ydb/core/tx/datashard/hnsw/protos
    ydb/library/nmslib/snapshot_io
)

END()

RECURSE(
    cache
    protos
)
