#include <ydb/public/lib/ydb_cli/dump/restore_import_data.h>

#include <ydb/public/api/protos/ydb_table.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/ptr.h>

namespace NYdb::NDump {

Y_UNIT_TEST_SUITE(RestoreImportData) {
    THolder<NPrivate::IDataAccumulator> SingleShardImport(
        const NTable::TTableDescription& schema, const TRestoreSettings& settings = {})
    {
        const NTable::TTableDescription target(
            Ydb::Table::DescribeTableResult{}, NTable::TDescribeTableSettings().WithKeyShardBoundary(true));
        return THolder<NPrivate::IDataAccumulator>(CreateImportDataAccumulator(schema, target, settings, nullptr));
    }

    Y_UNIT_TEST(SortEventsAcrossDumpFilesByDecodedPrimaryKey) {
        const auto schema = NTable::TTableBuilder()
            .AddNullableColumn("recorded_at", EPrimitiveType::Timestamp64)
            .AddNullableColumn("tenant", EPrimitiveType::String)
            .AddNullableColumn("event_id", EPrimitiveType::Uuid)
            .SetPrimaryKeyColumns({"tenant", "recorded_at", "event_id"})
            .Build();
        auto accumulator = SingleShardImport(schema);

        // Space sorts before comma after URL decoding. For equal timestamps, YDB compares
        // UUIDs as bytes, so 00000100 precedes 00000001 despite their textual order.
        const TString first = R"(7,"a+team",00000001-0000-4000-8000-000000000001)";
        const TString second = R"(-1,"a%2Cteam",00000001-0000-4000-8000-000000000001)";
        const TString third = R"(7,"a%2Cteam",00000100-0000-4000-8000-000000000001)";
        const TString last = R"(7,"a%2Cteam",00000001-0000-4000-8000-000000000001)";
        accumulator->Feed(NPrivate::TLine(TString(second), "data_00.csv", 1));
        accumulator->Feed(NPrivate::TLine(TString(last), "data_00.csv", 2));
        accumulator->Feed(NPrivate::TLine(TString(first), "data_01.csv", 1));
        accumulator->Feed(NPrivate::TLine(TString(third), "data_01.csv", 2));

        const auto batch = accumulator->GetData(true);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetData(), first + "\n" + second + "\n" + third + "\n" + last + "\n");
        UNIT_ASSERT_STRING_CONTAINS(batch.GetLocation(), "data_00.csv:1-2");
        UNIT_ASSERT_STRING_CONTAINS(batch.GetLocation(), "data_01.csv:1-2");
        UNIT_ASSERT(!accumulator->Ready(true));
    }

    Y_UNIT_TEST(FlushOnlyTheFullShardAtACompositeKeyBoundary) {
        const auto schema = NTable::TTableBuilder()
            .AddNonNullableColumn("station", EPrimitiveType::Utf8)
            .AddNullableColumn("day", EPrimitiveType::Date32)
            .SetPrimaryKeyColumns({"station", "day"})
            .Build();
        Ydb::Table::DescribeTableResult description;
        auto* bound = description.add_shard_key_bounds();
        auto* key = bound->mutable_type()->mutable_tuple_type();
        key->add_elements()->set_type_id(Ydb::Type::UTF8);
        key->add_elements()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::DATE32);
        bound->mutable_value()->add_items()->set_text_value("north");
        bound->mutable_value()->add_items()->set_int32_value(0);
        const NTable::TTableDescription target(
            std::move(description), NTable::TDescribeTableSettings().WithKeyShardBoundary(true));

        // The two records on or after the epoch fit exactly in one request.
        const TString current = "\"north\",0\n\"north\",1\n";
        THolder<NPrivate::IDataAccumulator> accumulator(CreateImportDataAccumulator(
            schema, target, TRestoreSettings().BytesPerRequest(current.size()), nullptr));
        accumulator->Feed(NPrivate::TLine(R"("north",1)", "data_00.csv", 1));
        accumulator->Feed(NPrivate::TLine(R"("north",-1)", "data_00.csv", 2));
        UNIT_ASSERT(!accumulator->Ready());
        NPrivate::TLine boundary(R"("north",0)", "data_00.csv", 3);
        UNIT_ASSERT(accumulator->Check(boundary) == NPrivate::IDataAccumulator::OK);
        accumulator->Feed(std::move(boundary));

        UNIT_ASSERT(accumulator->Ready());
        UNIT_ASSERT_VALUES_EQUAL(accumulator->GetData().GetData(), current);
        UNIT_ASSERT(!accumulator->Ready());
        UNIT_ASSERT_VALUES_EQUAL(accumulator->GetData(true).GetData(), "\"north\",-1\n");
        UNIT_ASSERT(!accumulator->Ready(true));
    }

    Y_UNIT_TEST(AnOversizedRecordCanBeFlushedWithoutLosingTheNextRecord) {
        const auto schema = NTable::TTableBuilder()
            .AddNullableColumn("day", EPrimitiveType::Date)
            .AddNullableColumn("sequence", EPrimitiveType::Int64)
            .AddNullableColumn("payload", EPrimitiveType::String)
            .SetPrimaryKeyColumns({"day", "sequence"})
            .Build();
        auto accumulator = SingleShardImport(schema, TRestoreSettings().MemLimit(512));

        const TString large = "2026-01-01T00:00:00Z,1,\"" + TString(1024, 'x') + "\"";
        NPrivate::TLine first(TString(large), "data_00.csv", 1);
        NPrivate::TLine next(TString(R"(2026-01-01T00:00:00Z,2,"ok")"), "data_00.csv", 2);
        UNIT_ASSERT(accumulator->Check(first) == NPrivate::IDataAccumulator::OK);
        accumulator->Feed(std::move(first));
        UNIT_ASSERT(accumulator->Ready());
        UNIT_ASSERT(accumulator->Check(next) == NPrivate::IDataAccumulator::FULL);
        UNIT_ASSERT_VALUES_EQUAL(accumulator->GetData().GetData(), large + "\n");

        UNIT_ASSERT(accumulator->Check(next) == NPrivate::IDataAccumulator::OK);
        accumulator->Feed(std::move(next));
        UNIT_ASSERT(!accumulator->Ready());
        UNIT_ASSERT_VALUES_EQUAL(accumulator->GetData(true).GetData(), "2026-01-01T00:00:00Z,2,\"ok\"\n");
        UNIT_ASSERT(!accumulator->Ready(true));
    }
}

} // namespace NYdb::NDump
