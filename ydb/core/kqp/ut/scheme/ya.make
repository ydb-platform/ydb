UNITTEST_FOR(ydb/core/kqp)

FORK_SUBTESTS()
SPLIT_FACTOR(50)

# This executable's debug sections exceed DWARF32 relocation limits.
# Strip only this test executable, retaining debug information in libraries.
IF (OS_LINUX)
    LDFLAGS(-Wl,--strip-debug)
ENDIF()

IF (SANITIZER_TYPE)
    SIZE(MEDIUM)
    REQUIREMENTS(cpu:4)
ELSE()
    SIZE(MEDIUM)
    REQUIREMENTS(cpu:1)
ENDIF()

SRCS(
    kqp_client_data_writes_ut.cpp
    kqp_acl_ut.cpp
    kqp_constraints_ut.cpp
    kqp_default_expr_ut.cpp
    kqp_generated_columns_ut.cpp
    kqp_scheme_ut.cpp
    kqp_secrets_ut.cpp
    kqp_scheme_fulltext_ut.cpp
    kqp_scheme_index_copy_ut.cpp
    kqp_scheme_type_info_ut.cpp
    kqp_user_management_ut.cpp
)

PEERDIR(
    contrib/libs/zstd
    library/cpp/json
    library/cpp/string_utils/base64
    ydb/public/sdk/cpp/src/client/import
    yql/essentials/types/binary_json
    library/cpp/threading/local_executor
    ydb/core/kqp
    ydb/core/kqp/ut/common
    ydb/library/yql/dq/transform
    ydb/core/tx/replication/service
    ydb/public/lib/ydb_cli/dump/util
    ydb/library/yql/udfs/common/hybrid_search
    ydb/library/yql/udfs/common/knn
    ydb/library/yql/udfs/common/roaring
    ydb/services/workload_manager/ut/common
    ydb/core/tx/columnshard/hooks/testing
    ydb/public/sdk/cpp/src/client/arrow
    ydb/public/sdk/cpp/src/client/draft
    ydb/public/sdk/cpp/src/client/topic
    yql/essentials/sql/pg
    yql/essentials/parser/pg_wrapper
    yql/essentials/public/udf
    yql/essentials/udfs/common/compress_base
    yql/essentials/udfs/common/set
    yql/essentials/udfs/common/url_base
    yql/essentials/udfs/common/yson2
)

YQL_LAST_ABI_VERSION()

IF (OS_LINUX)
    # .debug_aranges uses 32-bit relocations. lld rejects this suite once
    # .debug_info passes 4 GiB, including the prebuilt pthread_atfork object.
    # ydbd already drops the section for the same reason.
    LINKER_SCRIPT(../../../../apps/ydbd/strip_debug.ld)
ENDIF()

GENERATE_ENUM_SERIALIZATION(tiering_test_enums.h)

END()
