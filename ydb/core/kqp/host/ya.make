LIBRARY()

SRCS(
    kqp_explain_prepared.cpp
    kqp_gateway_proxy.cpp
    kqp_host.cpp
    kqp_native_metadata.cpp
    kqp_prepare_checksum.cpp
    kqp_runner.cpp
    kqp_transform.cpp
    kqp_translate.cpp
    kqp_statement_rewrite.cpp
    kqp_table_parameters.cpp
)

PEERDIR(
    ydb/core/kqp/wasm_services
    ydb/core/base
    ydb/core/kqp/common
    ydb/core/kqp/common/compile_cache
    ydb/core/kqp/common/pg_policy
    ydb/core/kqp/common/simple
    ydb/core/kqp/federated_query
    ydb/core/kqp/gateway/utils
    ydb/core/kqp/host/lazy_provider
    ydb/core/kqp/host/new_parser
    ydb/core/kqp/host/new_parser/rbo
    ydb/core/kqp/opt
    ydb/core/kqp/opt/cbo/solver
    ydb/core/kqp/provider
    ydb/core/kqp/query_compiler/remote_embedder
    ydb/core/kqp/query_data
    ydb/core/kqp/sql
    ydb/core/kqp/tracing
    ydb/core/local_indexes/bloom
    ydb/core/path_aliasing
    ydb/core/tablet_flat/base
    ydb/core/tx/columnshard/engines/scheme/defaults/common
    ydb/core/tx/columnshard/engines/storage/indexes/min_max/misc
    ydb/core/tx/long_tx_service/public
    ydb/library/yql/dq/opt
    ydb/library/yql/providers/common/http_gateway
    ydb/library/yql/providers/dq/helper
    ydb/library/yql/providers/generic/provider
    ydb/library/yql/providers/pq/provider
    ydb/library/yql/providers/s3/expr_nodes
    ydb/library/yql/providers/s3/provider
    ydb/library/yql/providers/ydb_external/common
    ydb/library/yql/providers/ydb_external/provider
    ydb/library/yql/providers/yt/provider
    yql/essentials/core
    yql/essentials/core/layers/impl
    yql/essentials/core/services
    yql/essentials/minikql/invoke_builtins
    yql/essentials/providers/common/arrow_resolve
    yql/essentials/providers/common/codec
    yql/essentials/providers/common/udf_resolve
    yql/essentials/providers/config
    yql/essentials/providers/result/provider
    yql/essentials/sql
)

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    new_parser
)

RECURSE_FOR_TESTS(ut lazy_provider/ut)
