#include <ydb/core/kqp/runtime/kqp_stream_lookup_worker.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

Y_UNIT_TEST_SUITE(KqpStreamLookupJoinWorker) {
    Y_UNIT_TEST(SystemColumnDoesNotShiftCellIndex) {
        // Map order is [_yql_partition_id, key, zz]. The read request drops the
        // system column, so key and zz are cells 0 and 1, not 1 and 2.
        std::map<std::string, TSysTables::TTableColumnInfo> columns;
        columns.emplace(YqlPartitionColumnName, TSysTables::TTableColumnInfo(
            YqlPartitionColumnName, TKeyDesc::EColumnIdDataShard, NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)));
        columns.emplace("key", TSysTables::TTableColumnInfo(
            "key", 10, NScheme::TTypeInfo(NScheme::NTypeIds::Uint32)));
        columns.emplace("zz", TSysTables::TTableColumnInfo(
            "zz", 20, NScheme::TTypeInfo(NScheme::NTypeIds::String)));

        const auto positions = MakeStreamLookupReadColumnPositions(columns);

        UNIT_ASSERT_VALUES_EQUAL(positions.size(), 2);
        UNIT_ASSERT(positions.find(YqlPartitionColumnName) == positions.end());
        UNIT_ASSERT_VALUES_EQUAL(positions.at("key"), 0);
        UNIT_ASSERT_VALUES_EQUAL(positions.at("zz"), 1);
    }
}

} // namespace NKikimr::NKqp
