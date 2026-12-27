UNITTEST_FOR(ydb/core/formats/arrow/accessor/sub_columns)

SIZE(SMALL)

PEERDIR(
    yql/essentials/types/binary_json
    ydb/core/formats/arrow/accessor/composite
    ydb/core/formats/arrow/accessor/sub_columns
    ydb/core/formats/arrow/accessor/sub_columns/ut_common
    ydb/library/formats/arrow/helpers
    yql/essentials/public/udf/service/stub
    yql/essentials/sql/pg_dummy
    ydb/core/formats/arrow
)

SRCS(
    ut_sub_column_name.cpp
    ut_sub_columns.cpp
    ut_settings.cpp
    ut_native_scalars.cpp
    ut_dictionary.cpp
    ut_sparsed.cpp
    ut_key_ownership.cpp
    ut_payload.cpp
    ut_reader.cpp
    ut_writer.cpp
    ut_read_layout.cpp
    ut_partial_v2.cpp
)

YQL_LAST_ABI_VERSION()

END()
