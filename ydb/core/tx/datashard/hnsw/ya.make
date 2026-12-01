LIBRARY()

SRCS(
    journal.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/tx/datashard/hnsw_index
)

END()
