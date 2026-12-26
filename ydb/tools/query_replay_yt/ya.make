PROGRAM(query_replay_yt)

ALLOCATOR(LF)

YQL_LAST_ABI_VERSION()
INCLUDE(${ARCADIA_ROOT}/ydb/tools/query_replay_yt/common_deps.inc)

SRCS(
    ${YDB_REPLAY_SRCS}
    analysis.cpp
)

RESOURCE(
    analysis_worker.py query_replay/analysis_worker.py
)

PEERDIR(
    ${YDB_REPLAY_PEERDIRS}
    contrib/libs/openssl
    library/cpp/json
    library/cpp/resource
    library/cpp/yson/node
)

END()

RECURSE(
    format
)
