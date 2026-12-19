LIBRARY()

SRCS(
    format.cpp
    decode.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    library/cpp/json
    library/cpp/string_utils/base64
    ydb/core/formats/arrow/accessor/dictionary
    ydb/core/formats/arrow/accessor/plain
    ydb/core/formats/arrow/accessor/sparsed
    ydb/core/formats/arrow/accessor/sub_columns
    ydb/core/formats/arrow/serializer
    ydb/core/tx/columnshard/engines
    ydb/library/formats/arrow
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
