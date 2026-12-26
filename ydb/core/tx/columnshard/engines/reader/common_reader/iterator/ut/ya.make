UNITTEST_FOR(ydb/core/tx/columnshard/engines/reader/common_reader/iterator)

SIZE(SMALL)

SRCS(
    ut_sub_columns_fetching.cpp
)

PEERDIR(
    ydb/core/formats/arrow/accessor/sub_columns
    ydb/core/formats/arrow/serializer
    ydb/core/tx/columnshard/blobs_action/abstract
    ydb/core/tx/columnshard/blobs_action/counters
    ydb/core/tx/columnshard/blobs_reader
    yql/essentials/public/udf/service/stub
    yql/essentials/sql/pg_dummy
    yql/essentials/types/binary_json
)

YQL_LAST_ABI_VERSION()

END()
