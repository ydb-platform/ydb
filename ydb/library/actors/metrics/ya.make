LIBRARY()

SRCS(
    shared_catalog.h
    shared_catalog.cpp
    shared_pool.h
    shared_pool.cpp
    chunk_reserve.h
    inmemory_backend.cpp
    inmemory_backend.h
    line.h
    line_impl.h
    line_read.cpp
    line_read.h
    line_storage.cpp
    line_storage.h
    line_types.cpp
    line_types.h
    line_write.h
    line_write.cpp
    metric_line.h
    lines/dynamic_group_line.cpp
    lines/dynamic_group_line.h
    lines/compressed_line_storage.h
    lines/group_line_frontend.h
    lines/on_change_line_frontend.h
    lines/raw_line_frontend.h
)

PEERDIR(
    ydb/library/actors/metrics/protos
    ydb/library/actors/util
)

END()

RECURSE_FOR_TESTS(
    ut
)
