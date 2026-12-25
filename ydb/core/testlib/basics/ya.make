LIBRARY()

SRCS(
    appdata.cpp
    helpers.cpp
    runtime.cpp
    services.cpp
)

PEERDIR(
    library/cpp/regex/pcre
    ydb/core/base
    ydb/core/blobstorage
    ydb/core/blobstorage/crypto
    ydb/core/blobstorage/nodewarden
    ydb/core/blobstorage/pdisk
    ydb/core/blobstorage/subsystem
    ydb/core/blobstorage/subsystem/mock
    ydb/core/client/server
    ydb/core/control
    ydb/core/formats
    # Link counters used by SchemeShard and KQP runtime; a reverse PEERDIR would form a cycle.
    ydb/core/kqp/counters
    ydb/core/mind
    ydb/core/node_whiteboard
    ydb/core/quoter
    ydb/core/statistics/service
    ydb/core/sys_view
    ydb/core/tablet_flat
    ydb/core/testlib/actors
    ydb/core/testlib/basics/core
    ydb/core/tx/columnshard
    ydb/core/tx/general_cache
    ydb/core/tx/scheme_board
    ydb/core/tx/schemeshard
    ydb/core/tx/schemeshard/sql_backup/impl
    ydb/core/util
    ydb/library/actors/dnsresolver
    ydb/library/keys
    ydb/services/kesus
    ydb/services/persqueue_cluster_discovery
    ydb/services/ydb
    yql/essentials/minikql/invoke_builtins/llvm16
    yql/essentials/public/udf/service/exception_policy
    yt/yql/providers/yt/comp_nodes/dq/llvm16
    yt/yql/providers/yt/comp_nodes/llvm16
)

# testlib must stay usable from gtest binaries: they cannot link
# library/cpp/testing/unittest, because both test frameworks PROVIDES(test_framework).
CHECK_DEPENDENT_DIRS(
    DENY library/cpp/testing/unittest
)

YQL_LAST_ABI_VERSION()

IF (GCC)
    CFLAGS(
        -fno-devirtualize-speculatively
    )
ENDIF()

END()

RECURSE(
    core
    default
    pg
)
