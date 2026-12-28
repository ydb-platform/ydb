#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>

using namespace NKikimr;
using namespace NSchemeShardUT_Private;

namespace {

NKikimrSchemeOp::TTableDescription BaseTable() {
    NKikimrSchemeOp::TTableDescription table;
    table.SetName("Table");
    for (const auto& [name, type] : {std::pair{"id", "Uint64"},
            std::pair{"embedding", "String"}, std::pair{"created", "Timestamp"}}) {
        auto* column = table.AddColumns();
        column->SetName(name);
        column->SetType(type);
    }
    table.AddKeyColumnNames("id");
    return table;
}

void AddCooling(NKikimrSchemeOp::TTableDescription& table, bool rawPolicy) {
    auto* config = table.MutablePartitionConfig();
    auto* family = config->AddTiers()->MutableFamily();
    family->SetName("archive");
    family->SetId(42);
    if (rawPolicy) {
        auto* policy = config->MutableTieringPolicy();
        policy->SetColumnName("created");
        auto* rule = policy->AddRules();
        rule->SetTierName("archive");
        auto* range = rule->AddRanges();
        range->MutableTo()->SetRelativeOffsetUs(3600000000);
        range->SetToInclusive(true);
    } else {
        auto* enabled = table.MutableTTLSettings()->MutableEnabled();
        enabled->SetColumnName("created");
        auto* move = enabled->AddTiers();
        move->SetApplyAfterSeconds(3600);
        move->MutableMoveToTier()->SetTierName("archive");
    }
}

void AddDeleteTtl(NKikimrSchemeOp::TTableDescription& table, bool legacy) {
    auto* enabled = table.MutableTTLSettings()->MutableEnabled();
    enabled->SetColumnName("created");
    if (legacy) {
        enabled->SetExpireAfterSeconds(7200);
    } else {
        auto* deletion = enabled->AddTiers();
        deletion->SetApplyAfterSeconds(7200);
        deletion->MutableDelete();
    }
}

Ydb::Table::TableIndex HnswIndex() {
    Ydb::Table::TableIndex index;
    index.set_name("idx");
    index.add_index_columns("embedding");
    auto* tree = index.mutable_global_hnsw_index()->mutable_vector_settings();
    tree->set_clusters(2);
    tree->set_levels(1);
    auto* vector = tree->mutable_settings();
    vector->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
    vector->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
    vector->set_vector_dimension(2);
    return index;
}

NKikimrSchemeOp::TIndexedTableCreationConfig IndexedTable(NKikimrSchemeOp::TTableDescription table) {
    NKikimrSchemeOp::TIndexedTableCreationConfig result;
    result.MutableTableDescription()->CopyFrom(table);
    auto* index = result.AddIndexDescription();
    index->SetName("idx");
    index->AddKeyColumnNames("embedding");
    index->SetType(NKikimrSchemeOp::EIndexTypeGlobalHnsw);
    index->MutableHnswIndexDescription()->MutableSettings()->CopyFrom(
        HnswIndex().global_hnsw_index().vector_settings());
    return result;
}

void BuildHnsw(TTestBasicRuntime& runtime, TTestEnv& env, ui64 txId) {
    TestBuildIndex(runtime, txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", HnswIndex());
    env.TestWaitNotification(runtime, txId);
    const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
    UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
        build.DebugString());
}

void EnableFeatures(TTestBasicRuntime& runtime) {
    runtime.GetAppData().FeatureFlags.SetEnableHnswIndex(true);
    runtime.GetAppData().FeatureFlags.SetEnableDataTiering(true);
    RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
}

} // namespace

Y_UNIT_TEST_SUITE(TSchemeShardTieringIndexes) {
    Y_UNIT_TEST_FLAGS(CoolingAndOnlineHnswCanBeAddedInEitherOrder, IndexFirst, RawPolicy) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableFeatures(runtime);
        ui64 txId = 100;
        auto table = BaseTable();
        if constexpr (!IndexFirst) {
            AddCooling(table, RawPolicy);
        }
        TestCreateTable(runtime, ++txId, "/MyRoot", table.DebugString());
        env.TestWaitNotification(runtime, txId);
        BuildHnsw(runtime, env, ++txId);
        if constexpr (IndexFirst) {
            NKikimrSchemeOp::TTableDescription alter;
            alter.SetName("Table");
            AddCooling(alter, RawPolicy);
            TestAlterTable(runtime, ++txId, "/MyRoot", alter.DebugString());
            env.TestWaitNotification(runtime, txId);
        }
        const auto described = DescribePath(runtime, "/MyRoot/Table", true);
        const auto& schema = described.GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(schema.GetPartitionConfig().GetTieringPolicy().RulesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetPartitionConfig().GetTieringPolicy().GetRules(0).GetTierId(), 42);
        TestDescribeResult(described, {NLs::IndexesCount(1), NLs::Finished});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/idx", true, true, true),
            {NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)});
    }

    Y_UNIT_TEST_FLAG(InlineHnswAcceptsCoolingOnly, RawPolicy) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableFeatures(runtime);
        auto table = BaseTable();
        AddCooling(table, RawPolicy);
        TestCreateIndexedTable(runtime, 101, "/MyRoot", IndexedTable(table).DebugString());
        env.TestWaitNotification(runtime, 101);
        const auto described = DescribePath(runtime, "/MyRoot/Table", true);
        UNIT_ASSERT_VALUES_EQUAL(described.GetPathDescription().GetTable().GetPartitionConfig()
            .GetTieringPolicy().GetRules(0).GetTierId(), 42);
        TestDescribeResult(described, {NLs::IndexesCount(1), NLs::Finished});
    }

    Y_UNIT_TEST_FLAGS(DeleteTtlAndHnswRemainIncompatible, IndexFirst, LegacyTtl) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableFeatures(runtime);
        ui64 txId = 100;
        auto table = BaseTable();
        if constexpr (!IndexFirst) {
            AddDeleteTtl(table, LegacyTtl);
        }
        TestCreateTable(runtime, ++txId, "/MyRoot", table.DebugString());
        env.TestWaitNotification(runtime, txId);
        if constexpr (IndexFirst) {
            BuildHnsw(runtime, env, ++txId);
            NKikimrSchemeOp::TTableDescription alter;
            alter.SetName("Table");
            AddDeleteTtl(alter, LegacyTtl);
            TestAlterTable(runtime, ++txId, "/MyRoot", alter.DebugString(),
                {{NKikimrScheme::StatusInvalidParameter, "doesn't support TTL"}});
        } else {
            TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table",
                HnswIndex(), Ydb::StatusIds::PRECONDITION_FAILED);
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::IndexesCount(0)});
        }
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table" Columns { Name: "extra" Type: "Uint64" }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST_FLAG(InlineHnswRejectsDeleteTtl, LegacyTtl) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableFeatures(runtime);
        auto table = BaseTable();
        AddDeleteTtl(table, LegacyTtl);
        TestCreateIndexedTable(runtime, 101, "/MyRoot", IndexedTable(table).DebugString(),
            {{NKikimrScheme::StatusInvalidParameter, "doesn't support TTL"}});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::PathNotExist});
    }
}
