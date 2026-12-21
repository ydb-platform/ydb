FUZZ()

PEERDIR(
    ydb/core/tx/replication/common/column_mapping
)

SRCS(
    column_mapping_fuzz.cpp
)

END()
