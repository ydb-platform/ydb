UNITTEST_FOR(ydb/core/tx/columnshard/engines/reader/common_reader/iterator)

SIZE(MEDIUM)

SRCS(
    ut_sub_columns_reserve.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    library/cpp/testing/unittest
    ydb/core/formats/arrow
    ydb/core/formats/arrow/accessor/plain
    ydb/core/formats/arrow/accessor/sub_columns
    ydb/core/formats/arrow/serializer
    ydb/core/tx/columnshard/blobs_action
    ydb/core/tx/columnshard/blobs_action/abstract
    ydb/core/tx/columnshard/blobs_action/counters
    ydb/core/tx/columnshard/column_fetching
    ydb/core/tx/columnshard/counters
    ydb/core/tx/columnshard/data_accessor
    ydb/core/tx/columnshard/data_accessor/abstract
    ydb/core/tx/columnshard/data_accessor/local_db
    ydb/core/tx/columnshard/data_sharing/manager
    ydb/core/tx/columnshard/engines/portions
    ydb/core/tx/columnshard/engines/reader/abstract
    ydb/core/tx/columnshard/engines/reader/common
    ydb/core/tx/columnshard/engines/reader/common_reader/common
    ydb/core/tx/columnshard/engines/reader/common_reader/iterator
    ydb/core/tx/columnshard/engines/scheme
    ydb/core/tx/columnshard/engines/storage/chunks
    ydb/core/tx/columnshard/engines/storage/indexes
    ydb/core/tx/columnshard/engines/storage/indexes/count_min_sketch
    ydb/core/tx/columnshard/engines/storage/indexes/min_max
    ydb/core/tx/columnshard/engines/storage/optimizer/abstract
    ydb/core/tx/columnshard/splitter
    ydb/core/tx/conveyor/usage
    ydb/core/tx/conveyor_composite/service
    ydb/core/tx/conveyor_composite/usage
    ydb/core/tx/general_cache/usage
    ydb/library/actors/core
    ydb/library/actors/testlib
    yql/essentials/public/udf/service/stub
    yql/essentials/sql/pg_dummy
    yql/essentials/types/binary_json
)

YQL_LAST_ABI_VERSION()

END()
