LIBRARY()

SRCS(
    cache.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/protos
    ydb/core/scheme
    ydb/core/tx/datashard/hnsw
    ydb/core/tx/datashard/hnsw_index
    ydb/library/actors/core
)

END()
