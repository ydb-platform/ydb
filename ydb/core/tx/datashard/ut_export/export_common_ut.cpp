#include <ydb/core/tx/datashard/export_common.h>

#include <ydb/core/protos/generated_column.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NDataShard {

Y_UNIT_TEST_SUITE(ExportCommonTest) {
    Y_UNIT_TEST(OrdersLogicalColumnsAroundPhysicalTagGaps) {
        NKikimrSchemeOp::TPathDescription path;
        auto& table = *path.MutableTable();
        const auto addColumn = [&](ui32 id, const char* name) -> NKikimrSchemeOp::TColumnDescription& {
            auto& column = *table.AddColumns();
            column.SetId(id);
            column.SetName(name);
            column.SetType("Uint64");
            return column;
        };

        auto& stored = *addColumn(13, "s").MutableDefaultFromExpression();
        stored.SetStored(true);
        stored.SetExprText("key + 4ul");
        addColumn(3, "v1").MutableDefaultFromExpression()->SetExprText("key + 1ul");
        auto& writable = *addColumn(7, "d").MutableDefaultFromExpression();
        writable.SetWritable(true);
        writable.SetStored(true);
        writable.SetExprText("42ul");
        addColumn(9, "v2").MutableDefaultFromExpression()->SetExprText("key + 2ul");
        addColumn(1, "key");
        table.AddKeyColumnIds(1);
        table.AddKeyColumnNames("key");

        const auto type = NScheme::TTypeInfo(NScheme::NTypeIds::Uint64);
        const TMap<ui32, TUserTable::TUserColumn> columns{
            {1, TUserTable::TUserColumn(type, {}, "key", true)},
            {7, TUserTable::TUserColumn(type, {}, "d", false)},
            {13, TUserTable::TUserColumn(type, {}, "s", false)},
        };
        const auto scheme = GenYdbScheme(columns, path);
        UNIT_ASSERT(scheme);
        TVector<TString> names;
        for (const auto& column : scheme->columns()) {
            names.push_back(column.name());
        }
        UNIT_ASSERT_VALUES_EQUAL(names, (TVector<TString>{"key", "v1", "d", "v2", "s"}));
        using TGenerated = Ydb::Table::GeneratedExpression;
        UNIT_ASSERT(scheme->columns(1).generated_from_expression().mode() == TGenerated::MODE_VIRTUAL);
        UNIT_ASSERT_VALUES_EQUAL(scheme->columns(2).default_from_expression().expression(), "42ul");
        UNIT_ASSERT(scheme->columns(3).generated_from_expression().mode() == TGenerated::MODE_VIRTUAL);
        UNIT_ASSERT(scheme->columns(4).generated_from_expression().mode() == TGenerated::MODE_STORED);
    }

    Y_UNIT_TEST(RejectsUnrepresentableTieringSettings) {
        NKikimrSchemeOp::TPathDescription path;
        auto* table = path.MutableTable();
        auto* column = table->AddColumns();
        column->SetId(1);
        column->SetName("key");
        column->SetType("Uint64");
        table->AddKeyColumnIds(1);
        table->AddKeyColumnNames("key");
        const TMap<ui32, TUserTable::TUserColumn> columns{{1,
            TUserTable::TUserColumn(NScheme::TTypeInfo(NScheme::NTypeIds::Uint64), {}, "key", true)}};
        UNIT_ASSERT(GenYdbScheme(columns, path));

        auto tiered = path;
        auto* family = tiered.MutableTable()->MutablePartitionConfig()->AddTiers()->MutableFamily();
        family->SetName("archive");
        family->SetId(42);
        UNIT_ASSERT(!GenYdbScheme(columns, tiered));

        auto directPolicy = path;
        directPolicy.MutableTable()->MutablePartitionConfig()->MutableTieringPolicy()->SetColumnTag(1);
        UNIT_ASSERT(!directPolicy.GetTable().HasTTLSettings());
        UNIT_ASSERT(!GenYdbScheme(columns, directPolicy));

        // Even a legacy or malformed description without named tiers must not lose MoveToTier.
        auto cooling = path;
        auto* ttl = cooling.MutableTable()->MutableTTLSettings()->MutableEnabled();
        ttl->SetColumnName("key");
        ttl->SetColumnUnit(NKikimrSchemeOp::TTTLSettings::UNIT_SECONDS);
        ttl->AddTiers()->MutableMoveToTier()->SetTierName("archive");
        UNIT_ASSERT(!GenYdbScheme(columns, cooling));
    }
}

} // namespace NKikimr::NDataShard
