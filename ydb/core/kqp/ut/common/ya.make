LIBRARY()

# Discard .debug_aranges to avoid DWARF32 relocation overflow
IF (OS_LINUX)
    LINKER_SCRIPT(${ARCADIA_ROOT}/ydb/apps/ydbd/strip_debug.ld)
ENDIF()

SRCS(
    arrow_builders.cpp
    kqp_ut_common.cpp
    kqp_ut_common.h
    columnshard.cpp
)

PEERDIR(
    library/cpp/testing/common
    ydb/core/kqp/federated_query
    ydb/core/testlib
    ydb/library/testlib/common
    ydb/library/yql/udfs/digest
    ydb/library/yql/providers/s3/actors_factory
    yql/essentials/public/udf
    yql/essentials/udfs/common/datetime2
    yql/essentials/udfs/common/digest
    yql/essentials/udfs/common/json2
    yql/essentials/udfs/common/math
    yql/essentials/udfs/common/re2
    yql/essentials/udfs/common/string
    ydb/core/formats/arrow/program/olap_kernels
    yql/essentials/udfs/common/unicode_base
    yql/essentials/utils/backtrace
    ydb/public/lib/yson_value
    ydb/core/tx/columnshard/test_helper
    ydb/public/sdk/cpp/src/client/draft
    ydb/public/sdk/cpp/src/client/query
    ydb/public/sdk/cpp/src/client/proto
    ydb/public/sdk/cpp/src/client/scheme
    ydb/public/sdk/cpp/src/client/table
    ydb/public/sdk/cpp/src/client/topic
    contrib/libs/highwayhash
)

YQL_LAST_ABI_VERSION()

GENERATE_ENUM_SERIALIZATION(olap_indexes_enums.h)

END()
