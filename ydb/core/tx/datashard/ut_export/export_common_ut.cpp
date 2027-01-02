#include <ydb/core/tx/datashard/export_common.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NDataShard {

Y_UNIT_TEST_SUITE(ExportCommonTest) {
    Y_UNIT_TEST(RejectsMissingSequenceDescription) {
        NKikimrSchemeOp::TPathDescription path;
        auto* table = path.MutableTable();
        auto* column = table->AddColumns();
        column->SetId(1);
        column->SetName("key");
        column->SetType("Uint64");
        column->SetDefaultFromSequence("missing");
        table->AddKeyColumnIds(1);
        table->AddKeyColumnNames("key");
        const TMap<ui32, TUserTable::TUserColumn> columns{{1,
            TUserTable::TUserColumn(NScheme::TTypeInfo(NScheme::NTypeIds::Uint64), {}, "key", true)}};

        UNIT_ASSERT(!GenYdbScheme(columns, path));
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
