#include <ydb/core/base/localdb.h>
#include <ydb/core/tablet_flat/flat_tier_policy.h>
#include <ydb/core/tx/schemeshard/schemeshard_info_types.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>

#include <util/generic/algorithm.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

NKikimrSchemeOp::TTableDescription AbsoluteTieringTable() {
    NKikimrSchemeOp::TTableDescription table;
    table.SetName("Table");
    auto* key = table.AddColumns();
    key->SetName("key");
    key->SetType("Uint64");
    auto* timestamp = table.AddColumns();
    timestamp->SetName("created");
    timestamp->SetType("Timestamp");
    table.AddKeyColumnNames("key");
    table.SetUniformPartitionsCount(2);
    auto* config = table.MutablePartitionConfig();
    auto* warm = config->AddTiers()->MutableFamily();
    warm->SetName("warm");
    warm->SetId(42);
    auto* archive = config->AddTiers()->MutableFamily();
    archive->SetName("archive");
    archive->SetId(7);
    for (const ui32 tierId : {0u, 42u, 42u, 7u, 7u}) {
        auto* compaction = config->MutableCompactionPolicy();
        auto* generation = compaction->AddGeneration();
        generation->SetGenerationId(compaction->GenerationSize() - 1);
        generation->SetTierId(tierId);
        generation->SetSizeToCompact(16 * 1024 * 1024);
        generation->SetForceSizeToCompact(256 * 1024 * 1024);
        generation->SetCountToCompact(5 + 2 * generation->GetGenerationId());
    }
    auto* policy = config->MutableTieringPolicy();
    policy->SetColumnName("created");
    policy->SetUnit(NKikimrSchemeOp::TTTLSettings::UNIT_AUTO);
    auto* warmRule = policy->AddRules();
    warmRule->SetTierName("warm");
    auto* warmRange = warmRule->AddRanges();
    warmRange->MutableFrom()->SetAbsoluteMicros(2000000);
    warmRange->MutableTo()->SetAbsoluteMicros(3000000);
    warmRange->SetToInclusive(false);
    auto* archiveRule = policy->AddRules();
    archiveRule->SetTierName("archive");
    auto* archiveRange = archiveRule->AddRanges();
    archiveRange->MutableFrom()->SetAbsoluteMicros(-1000000);
    archiveRange->MutableTo()->SetAbsoluteMicros(0);
    archiveRange->SetToInclusive(true);
    auto* ttl = table.MutableTTLSettings()->MutableEnabled();
    ttl->SetColumnName("created");
    auto* deletion = ttl->AddTiers();
    deletion->SetApplyAfterSeconds(86400);
    deletion->MutableDelete();
    return table;
}

NKikimrSchemeOp::TTieringPolicySettings ExpectedAbsolutePolicy(ui32 columnTag) {
    NTable::TTieringPolicy policy;
    policy.ColumnTag = columnTag;
    auto& warm = policy.Rules.emplace_back();
    warm.TierId = 42;
    warm.Ranges.push_back({
        .From = NTable::TTierAbsoluteBound{2000000},
        .To = NTable::TTierAbsoluteBound{3000000},
        .ToInclusive = false,
    });
    auto& archive = policy.Rules.emplace_back();
    archive.TierId = 7;
    archive.Ranges.push_back({
        .From = NTable::TTierAbsoluteBound{-1000000},
        .To = NTable::TTierAbsoluteBound{0},
        .ToInclusive = true,
    });
    NKikimrSchemeOp::TTieringPolicySettings result;
    NTable::TieringPolicyToProto(policy, result);
    return result;
}

NKikimrCompaction::TCompactionPolicy CanonicalCompactionPolicy(
        const NKikimrCompaction::TCompactionPolicy& policy) {
    // The local DB materializes omitted compaction settings during serialization.
    NKikimrCompaction::TCompactionPolicy result;
    NLocalDb::TCompactionPolicy(policy).Serialize(result);
    return result;
}

void CheckAbsoluteConfig(const NKikimrSchemeOp::TPartitionConfig& config,
        const NKikimrSchemeOp::TTieringPolicySettings& expected,
        const NKikimrCompaction::TCompactionPolicy& compaction) {
    UNIT_ASSERT_VALUES_EQUAL(config.GetTieringPolicy().DebugString(), expected.DebugString());
    UNIT_ASSERT_VALUES_EQUAL(CanonicalCompactionPolicy(config.GetCompactionPolicy()).DebugString(),
        CanonicalCompactionPolicy(compaction).DebugString());
}

} // namespace

Y_UNIT_TEST_SUITE(TSchemeShardTieringPolicyRanges) {
    Y_UNIT_TEST(AbsoluteCoolingOnPgColumnRespectsCompatibilityFlag) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableTablePgTypes(true).DisablePgCompatibility(false));
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableDataTiering(true);
        auto table = AbsoluteTieringTable();
        table.MutableColumns(1)->SetType("pgtimestamp");
        table.MutablePartitionConfig()->MutableTieringPolicy()->SetFromTTL(true);
        table.MutableTTLSettings()->MutableDisabled();

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", table.DebugString());
        env.TestWaitNotification(runtime, txId);
        const auto initial = DescribePath(runtime, "/MyRoot/Table", true);
        const auto& policy = initial.GetPathDescription().GetTable().GetPartitionConfig().GetTieringPolicy();

        flags.SetDisablePgCompatibility(true);
        NKikimrSchemeOp::TTableDescription alter;
        alter.SetName("Table");
        alter.MutableTTLSettings()->MutableDisabled();
        auto* replacement = alter.MutablePartitionConfig()->MutableTieringPolicy();
        replacement->CopyFrom(policy);
        replacement->MutableRules(0)->MutableRanges(0)->MutableTo()->SetAbsoluteMicros(4000000);
        AsyncAlterTable(runtime, ++txId, "/MyRoot", alter.DebugString());
        TestModificationResults(runtime, txId, {
            {NKikimrScheme::StatusInvalidParameter, "PostgreSQL compatibility is disabled for column 'created'"}});
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table" Columns { Name: "extra" Type: "Utf8" }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto after = DescribePath(runtime, "/MyRoot/Table", true);
        UNIT_ASSERT_VALUES_EQUAL(after.GetPathDescription().GetTable().GetPartitionConfig().GetTieringPolicy().DebugString(),
            policy.DebugString());
    }

    Y_UNIT_TEST(AbsolutePolicyAndMultipleGenerationsReachEveryShardAndSurviveRestart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableDataTiering(true);
        const auto table = AbsoluteTieringTable();
        const auto compaction = table.GetPartitionConfig().GetCompactionPolicy();
        ui64 txId = 100;
        TVector<NKikimrSchemeOp::TPartitionConfig> proposals;
        // Retain the observer throughout CREATE and ALTER without changing their proposals.
        auto observer = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return;
            }
            NKikimrTxDataShard::TFlatSchemeTransaction tx;
            UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
            if (tx.HasCreateTable()) {
                proposals.emplace_back(tx.GetCreateTable().GetPartitionConfig());
            } else if (tx.HasAlterTable()) {
                proposals.emplace_back(tx.GetAlterTable().GetPartitionConfig());
            }
        });
        TestCreateTable(runtime, ++txId, "/MyRoot", table.DebugString());
        env.TestWaitNotification(runtime, txId);
        const auto created = DescribePath(runtime, "/MyRoot/Table", true);
        const auto* column = FindIfPtr(created.GetPathDescription().GetTable().GetColumns(),
            [](const auto& item) { return item.GetName() == "created"; });
        UNIT_ASSERT(column);
        const auto expected = ExpectedAbsolutePolicy(column->GetId());
        const auto shards = GetTableShards(runtime, TTestTxConfig::SchemeShard, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), shards.size());
        const auto check = [&] {
            const auto described = DescribePath(runtime, "/MyRoot/Table", true);
            const auto& schema = described.GetPathDescription().GetTable();
            CheckAbsoluteConfig(schema.GetPartitionConfig(), expected, compaction);
            UNIT_ASSERT_VALUES_EQUAL(schema.GetPartitionConfig().TiersSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(schema.GetTTLSettings().DebugString(), table.GetTTLSettings().DebugString());
            for (const ui64 shard : shards) {
                const auto local = GetDatashardSchema(runtime, shard, described.GetPathId());
                CheckAbsoluteConfig(local.GetPartitionConfig(), expected, compaction);
                NTabletFlatScheme::TSchemeChanges changes;
                TString error;
                UNIT_ASSERT_VALUES_EQUAL_C(LocalSchemeTx(runtime, shard, "", true, changes, error),
                    NKikimrProto::OK, error);
                size_t policies = 0;
                for (const auto& delta : changes.GetDelta()) {
                    if (delta.HasTieringPolicy()) {
                        UNIT_ASSERT_VALUES_EQUAL(delta.GetTieringPolicy().DebugString(), expected.DebugString());
                        const auto localCompaction = GetCompactionPolicy(runtime, shard, delta.GetTableId());
                        NKikimrCompaction::TCompactionPolicy localCompactionProto;
                        localCompaction->Serialize(localCompactionProto);
                        UNIT_ASSERT_VALUES_EQUAL(localCompactionProto.DebugString(),
                            CanonicalCompactionPolicy(compaction).DebugString());
                        UNIT_ASSERT_VALUES_EQUAL(localCompaction->Generations.size(), compaction.GenerationSize());
                        for (size_t i = 0; i < localCompaction->Generations.size(); ++i) {
                            UNIT_ASSERT_VALUES_EQUAL(localCompaction->Generations[i].TierId.value_or(0),
                                compaction.GetGeneration(i).GetTierId());
                            UNIT_ASSERT_VALUES_EQUAL(localCompaction->Generations[i].CountToCompact,
                                compaction.GetGeneration(i).GetCountToCompact());
                        }
                        ++policies;
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(policies, 1);
            }
        };
        check();
        flags.SetEnableDataTiering(false);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table" Columns { Name: "extra" Type: "Utf8" }
        )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 2 * shards.size());
        for (const auto& config : proposals) {
            CheckAbsoluteConfig(config, expected, compaction);
            UNIT_ASSERT_VALUES_EQUAL(config.TiersSize(), 0);
            UNIT_ASSERT(!config.GetTieringPolicy().HasColumnName());
            for (const auto& rule : config.GetTieringPolicy().GetRules()) {
                UNIT_ASSERT(!rule.HasTierName());
            }
        }
        const auto sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        for (const ui64 shard : shards) {
            RebootTablet(runtime, shard, sender);
        }
        check();
    }

    Y_UNIT_TEST(InvalidCreatePoliciesDoNotReachShardsAndAllowRetryOnTheSamePath) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableDataTiering(true);
        ui64 txId = 100;
        size_t proposedCreates = 0;
        // Count actual shard proposals so rejection must happen in SchemeShard.
        auto observer = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return;
            }
            NKikimrTxDataShard::TFlatSchemeTransaction tx;
            UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
            proposedCreates += tx.HasCreateTable();
        });
        const auto reject = [&](const NKikimrSchemeOp::TTableDescription& table,
                NKikimrScheme::EStatus status = NKikimrScheme::StatusSchemeError) {
            TestCreateTable(runtime, ++txId, "/MyRoot", table.DebugString(), {status});
            UNIT_ASSERT_VALUES_EQUAL(proposedCreates, 0);
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::PathNotExist});
        };
        auto table = AbsoluteTieringTable();
        auto* rule = table.MutablePartitionConfig()->MutableTieringPolicy()->MutableRules(0);
        rule->ClearTierName();
        rule->SetTierId(0);
        reject(table);

        flags.SetEnableDataTiering(false);
        reject(AbsoluteTieringTable(), NKikimrScheme::StatusInvalidParameter);
        flags.SetEnableDataTiering(true);
        TestCreateTable(runtime, ++txId, "/MyRoot", AbsoluteTieringTable().DebugString());
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(proposedCreates, 2);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::IsTable});
    }
}
