YQL_LIBRARY()

SRCS(
    mon_render_chaos.cpp
    mon_render_dbg.cpp
    mon_render_deleted_ddisks.cpp
    mon_render_local_db.cpp
    mon_render_memory.cpp
    mon_render_overview.cpp
    mon_render.cpp
    mon_util.cpp
)

PEERDIR(
    ydb/core/nbs/cloud/blockstore/libs/common/memory
    ydb/core/nbs/cloud/blockstore/libs/diagnostics
    ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/dirty_map
    ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model
    ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/mon_page/resources
    ydb/core/nbs/cloud/storage/core/libs/common

    ydb/core/base/services
    ydb/core/mind/bscontroller

    library/cpp/html/pcdata
    library/cpp/monlib/service/pages
    library/cpp/resource
    library/cpp/string_utils/quote
)

END()

RECURSE_FOR_TESTS(
    ut
)
