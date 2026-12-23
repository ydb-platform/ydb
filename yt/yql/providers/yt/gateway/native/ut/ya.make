UNITTEST()

SRCS(
    yql_yt_native_folders_ut.cpp
    yql_yt_op_tracker_ut.cpp
    yql_yt_spec_ut.cpp
)

PEERDIR(
    yql/essentials/core/file_storage/impl
    yt/yql/providers/yt/gateway/native
    yt/yql/providers/yt/gateway/file
    yt/yql/providers/yt/codec/codegen
    yt/yql/providers/yt/comp_nodes/llvm16
    yt/yql/providers/yt/lib/access_provider/dummy
    yt/yql/providers/yt/lib/secret_masker/dummy
    yt/yql/providers/yt/lib/tvm_client/dummy
    yt/yql/providers/yt/lib/ut_common
    library/cpp/testing/mock_server
    library/cpp/testing/common
    yql/essentials/public/udf/service/terminate_policy
    yql/essentials/sql/pg
    yql/essentials/minikql/comp_nodes/llvm16
    yql/essentials/minikql/invoke_builtins/llvm16
)

YQL_LAST_ABI_VERSION()

END()
