PROGRAM(ydb-plan-snapshot-bench)

SRCS(
    frontend.cpp
    main.cpp
)

PEERDIR(
    contrib/libs/protobuf
    library/cpp/random_provider
    library/cpp/time_provider
    ydb/core/kqp/expr_nodes
    ydb/core/kqp/host/new_parser
    ydb/core/kqp/host/new_parser/rbo
    ydb/core/kqp/opt
    ydb/core/kqp/opt/rbo
    ydb/core/kqp/opt/rbo/protos
    ydb/core/kqp/provider
    ydb/core/statistics
    ydb/library/yql/dq/type_ann
    ydb/public/api/protos
    yql/essentials/ast
    yql/essentials/core
    yql/essentials/core/type_ann
    yql/essentials/minikql
    yql/essentials/minikql/invoke_builtins/llvm16
    yql/essentials/parser/pg_wrapper
    yql/essentials/public/udf
    yql/essentials/sql/pg
)

YQL_LAST_ABI_VERSION()

END()
