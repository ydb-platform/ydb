#include <ydb/core/tablet_flat/flat_tier_policy.h>
#include <ydb/core/tx/schemeshard/schemeshard_info_types.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>

#include <util/generic/algorithm.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

NKikimrSchemeOp::TTieringPolicySettings RelativePolicy(ui32 columnTag, ui32 archiveAfterSeconds = 7200) {
    NTable::TTieringPolicy policy;
    policy.ColumnTag = columnTag;
    for (const auto& [tierId, seconds] : {std::pair{7u, archiveAfterSeconds}, std::pair{42u, 3600u}}) {
        auto& rule = policy.Rules.emplace_back();
        rule.TierId = tierId;
        auto& range = rule.Ranges.emplace_back();
        range.To = NTable::TTierRelativeBound{TDuration::Seconds(seconds)};
        range.ToInclusive = true;
    }
    NKikimrSchemeOp::TTieringPolicySettings result;
    NTable::TieringPolicyToProto(policy, result);
    return result;
}

void CheckPolicy(const NKikimrSchemeOp::TPartitionConfig& config,
        const NKikimrSchemeOp::TTieringPolicySettings& expected) {
    UNIT_ASSERT(config.HasTieringPolicy());
    const auto& policy = config.GetTieringPolicy();
    UNIT_ASSERT(!policy.HasColumnName());
    for (const auto& rule : policy.GetRules()) {
        UNIT_ASSERT(!rule.HasTierName());
    }
    UNIT_ASSERT_VALUES_EQUAL(policy.DebugString(), expected.DebugString());
}

void CheckLocalPolicy(TTestActorRuntime& runtime, ui64 shard,
        const NKikimrSchemeOp::TTieringPolicySettings& expected) {
    NTabletFlatScheme::TSchemeChanges scheme;
    TString error;
    const auto status = LocalSchemeTx(runtime, shard, "", true, scheme, error);
    UNIT_ASSERT_VALUES_EQUAL_C(status, NKikimrProto::OK, error);
    size_t policies = 0;
    for (const auto& delta : scheme.GetDelta()) {
        if (delta.HasTieringPolicy()) {
            UNIT_ASSERT_VALUES_EQUAL(delta.GetTieringPolicy().DebugString(), expected.DebugString());
            ++policies;
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(policies, 1);
}

const TString CoolingTable = R"(
    Name: "Table"
    Columns { Name: "key" Type: "Uint64" }
    Columns { Name: "created" Type: "Timestamp" }
    Columns { Name: "updated" Type: "Timestamp" }
    KeyColumnNames: ["key"]
    UniformPartitionsCount: 2
    PartitionConfig {
        Tiers { Name: "warm" Id: 42 }
        Tiers { Name: "archive" Id: 7 }
    }
    TTLSettings { Enabled {
        ColumnName: "created"
        Tiers { ApplyAfterSeconds: 3600 MoveToTier { TierName: "warm" } }
        Tiers { ApplyAfterSeconds: 7200 MoveToTier { TierName: "archive" } }
    } }
)";

} // namespace

Y_UNIT_TEST_SUITE(TSchemeShardTieringPolicy) {
    Y_UNIT_TEST(CoolingPolicyReachesEveryShardAndSurvivesAlterAndRestart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableDataTiering(true);
        ui64 txId = 100;

        TVector<NKikimrSchemeOp::TPartitionConfig> proposedConfigs;
        // Keep observation active through CREATE and both ALTER operations.
        auto observer = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return;
            }
            NKikimrTxDataShard::TFlatSchemeTransaction tx;
            UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
            if (tx.HasCreateTable()) {
                proposedConfigs.emplace_back(tx.GetCreateTable().GetPartitionConfig());
            } else if (tx.HasAlterTable()) {
                proposedConfigs.emplace_back(tx.GetAlterTable().GetPartitionConfig());
            }
        });

        TestCreateTable(runtime, ++txId, "/MyRoot", CoolingTable);
        env.TestWaitNotification(runtime, txId);
        const auto created = DescribePath(runtime, "/MyRoot/Table", true);
        const auto& columns = created.GetPathDescription().GetTable().GetColumns();
        const auto* createdColumn = FindIfPtr(columns, [](const auto& col) { return col.GetName() == "created"; });
        const auto* updatedColumn = FindIfPtr(columns, [](const auto& col) { return col.GetName() == "updated"; });
        UNIT_ASSERT(createdColumn && updatedColumn);
        auto expected = RelativePolicy(createdColumn->GetId());
        const ui32 updatedTag = updatedColumn->GetId();
        const auto shards = GetTableShards(runtime, TTestTxConfig::SchemeShard, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(proposedConfigs.size(), shards.size());

        const auto check = [&] {
            const auto described = DescribePath(runtime, "/MyRoot/Table", true);
            CheckPolicy(described.GetPathDescription().GetTable().GetPartitionConfig(), expected);
            for (const ui64 shard : shards) {
                const auto local = GetDatashardSchema(runtime, shard, described.GetPathId());
                CheckPolicy(local.GetPartitionConfig(), expected);
                CheckLocalPolicy(runtime, shard, expected);
            }
        };
        check();
        for (const auto& config : proposedConfigs) {
            CheckPolicy(config, expected);
            UNIT_ASSERT_VALUES_EQUAL(config.TiersSize(), 0);
        }

        flags.SetEnableDataTiering(false);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table" Columns { Name: "extra" Type: "Utf8" }
        )");
        env.TestWaitNotification(runtime, txId);
        check();
        UNIT_ASSERT_VALUES_EQUAL(proposedConfigs.size(), 2 * shards.size());
        for (const auto& config : proposedConfigs) {
            CheckPolicy(config, expected);
        }

        flags.SetEnableDataTiering(true);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            DropColumns { Name: "created" }
            TTLSettings { Enabled {
                ColumnName: "updated"
                Tiers { ApplyAfterSeconds: 3600 MoveToTier { TierName: "warm" } }
                Tiers { ApplyAfterSeconds: 10800 MoveToTier { TierName: "archive" } }
            } }
        )");
        env.TestWaitNotification(runtime, txId);
        expected = RelativePolicy(updatedTag, 10800);
        UNIT_ASSERT_VALUES_EQUAL(proposedConfigs.size(), 3 * shards.size());
        for (size_t i = 2 * shards.size(); i < proposedConfigs.size(); ++i) {
            CheckPolicy(proposedConfigs[i], expected);
        }
        check();

        flags.SetEnableDataTiering(false);
        const auto sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        for (const ui64 shard : shards) {
            RebootTablet(runtime, shard, sender);
        }
        check();
    }

    Y_UNIT_TEST(RejectedAlterDoesNotReachShardsOrPreventTheNextAlter) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableDataTiering(true);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", CoolingTable);
        env.TestWaitNotification(runtime, txId);
        const auto initial = DescribePath(runtime, "/MyRoot/Table", true);
        const auto expected = initial.GetPathDescription().GetTable().GetPartitionConfig().GetTieringPolicy();

        size_t proposedAlters = 0;
        // Observe without modifying proposals so the real SchemeShard/DataShard protocol is exercised.
        auto observer = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return;
            }
            NKikimrTxDataShard::TFlatSchemeTransaction tx;
            UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
            proposedAlters += tx.HasAlterTable();
        });
        const auto reject = [&](TStringBuf change) {
            TestAlterTable(runtime, ++txId, "/MyRoot",
                TStringBuilder() << "Name: \"Table\" " << change,
                {NKikimrScheme::StatusInvalidParameter});
            UNIT_ASSERT_VALUES_EQUAL(proposedAlters, 0);
            const auto described = DescribePath(runtime, "/MyRoot/Table", true);
            const auto& table = described.GetPathDescription().GetTable();
            CheckPolicy(table.GetPartitionConfig(), expected);
            UNIT_ASSERT_VALUES_EQUAL(table.ColumnsSize(), 3);
        };

        reject(R"(
            Columns { Name: "rejected" Type: "Utf8" }
            PartitionConfig { TieringPolicy {
                ColumnName: "missing"
                Rules { TierName: "warm" Ranges { To { RelativeOffsetUs: 3600000000 } ToInclusive: true } }
            } }
        )");
        reject(R"(PartitionConfig { TieringPolicy {
            ColumnName: "created"
            Rules { TierName: "missing" Ranges { To { RelativeOffsetUs: 3600000000 } ToInclusive: true } }
        } })");
        reject(R"(PartitionConfig { TieringPolicy {
            ColumnName: "created" Rules { TierName: "warm" Ranges { To {} ToInclusive: true } }
        } })");
        reject(R"(PartitionConfig { TieringPolicy {
            ColumnName: "created"
            Rules { TierName: "warm" Ranges { From { AbsoluteMicros: 0 } To { AbsoluteMicros: 100 } } }
            Rules { TierName: "archive" Ranges { From { AbsoluteMicros: 50 } To { AbsoluteMicros: 150 } } }
        } })");
        reject(R"(DropColumns { Name: "created" })");
        reject(R"(TTLSettings { Disabled {} })");

        flags.SetEnableDataTiering(false);
        reject(R"(TTLSettings { Enabled {
            ColumnName: "created"
            Tiers { ApplyAfterSeconds: 3600 MoveToTier { TierName: "warm" } }
        } })");

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table" Columns { Name: "accepted" Type: "Utf8" }
        )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(proposedAlters, 2);
        const auto described = DescribePath(runtime, "/MyRoot/Table", true);
        CheckPolicy(described.GetPathDescription().GetTable().GetPartitionConfig(), expected);
        UNIT_ASSERT_VALUES_EQUAL(described.GetPathDescription().GetTable().ColumnsSize(), 4);
        for (const ui64 shard : GetTableShards(runtime, TTestTxConfig::SchemeShard, "/MyRoot/Table")) {
            CheckPolicy(GetDatashardSchema(runtime, shard, described.GetPathId()).GetPartitionConfig(), expected);
            CheckLocalPolicy(runtime, shard, expected);
        }
    }

    Y_UNIT_TEST(CoolingAndDeleteKeepSeparateThresholds) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataTiering(true);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "created" Type: "Timestamp" }
            Columns { Name: "updated" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            PartitionConfig { Tiers { Name: "archive" Id: 42 } }
            TTLSettings { Enabled {
                ColumnName: "created"
                Tiers { ApplyAfterSeconds: 3600 MoveToTier { TierName: "archive" } }
                Tiers { ApplyAfterSeconds: 86400 Delete {} }
            } }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto described = DescribePath(runtime, "/MyRoot/Table", true);
        const auto& table = described.GetPathDescription().GetTable();
        const auto& policy = table.GetPartitionConfig().GetTieringPolicy();
        UNIT_ASSERT_VALUES_EQUAL(policy.RulesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(policy.GetRules(0).GetTierId(), 42u);
        UNIT_ASSERT_VALUES_EQUAL(policy.GetRules(0).GetRanges(0).GetTo().GetRelativeOffsetUs(), TDuration::Hours(1).MicroSeconds());
        const auto expireAfter = GetExpireAfter(table.GetTTLSettings().GetEnabled(), true);
        UNIT_ASSERT_C(expireAfter.IsSuccess(), expireAfter.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(*expireAfter, TDuration::Days(1));
        for (const ui64 shard : GetTableShards(runtime, TTestTxConfig::SchemeShard, "/MyRoot/Table")) {
            const auto local = GetDatashardSchema(runtime, shard, described.GetPathId());
            CheckPolicy(local.GetPartitionConfig(), policy);
            CheckLocalPolicy(runtime, shard, policy);
        }

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            DropColumns { Name: "created" }
            TTLSettings { Enabled {
                ColumnName: "updated"
                Tiers { ApplyAfterSeconds: 3600 MoveToTier { TierName: "archive" } }
                Tiers { ApplyAfterSeconds: 86400 Delete {} }
            } }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto altered = DescribePath(runtime, "/MyRoot/Table", true);
        const auto& alteredTable = altered.GetPathDescription().GetTable();
        const auto* updated = FindIfPtr(alteredTable.GetColumns(),
            [](const auto& column) { return column.GetName() == "updated"; });
        UNIT_ASSERT(updated);
        auto replacement = policy;
        replacement.SetColumnTag(updated->GetId());
        CheckPolicy(alteredTable.GetPartitionConfig(), replacement);
        UNIT_ASSERT_VALUES_EQUAL(alteredTable.ColumnsSize(), 2);
        const auto deleteAfter = GetExpireAfter(alteredTable.GetTTLSettings().GetEnabled(), true);
        UNIT_ASSERT_C(deleteAfter.IsSuccess(), deleteAfter.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(*deleteAfter, TDuration::Days(1));
        for (const ui64 shard : GetTableShards(runtime, TTestTxConfig::SchemeShard, "/MyRoot/Table")) {
            CheckPolicy(GetDatashardSchema(runtime, shard, altered.GetPathId()).GetPartitionConfig(), replacement);
            CheckLocalPolicy(runtime, shard, replacement);
        }
    }

    Y_UNIT_TEST(DropTierMarksDrainingAndRetainsPlacement) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().NStoragePools(2));
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableDataTiering(true);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "created" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 2
            PartitionConfig {
                ColumnFamilies { Id: 0 StorageConfig {
                    SysLog { PreferredPoolKind: "pool-kind-1" }
                    Log { PreferredPoolKind: "pool-kind-1" }
                    Data { PreferredPoolKind: "pool-kind-1" }
                } }
                Tiers {
                    Name: "warm" Id: 42 Codec: ColumnCodecLZ4
                    KeyIndexInDescriptor: false GroupIndexesInDescriptor: false
                    StorageConfig { PreferredPoolKind: "pool-kind-2" AllowOtherKinds: false }
                }
                Tiers { Name: "archive" Id: 7 }
            }
            TTLSettings { Enabled {
                ColumnName: "created"
                Tiers { ApplyAfterSeconds: 3600 MoveToTier { TierName: "warm" } }
                Tiers { ApplyAfterSeconds: 7200 MoveToTier { TierName: "archive" } }
            } }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto initial = DescribePath(runtime, "/MyRoot/Table", true);
        const auto& initialConfig = initial.GetPathDescription().GetTable().GetPartitionConfig();
        const auto savedWarm = initialConfig.GetTiers(0);
        const auto savedGenerations = initialConfig.GetCompactionPolicy();
        auto expected = initialConfig.GetTieringPolicy();
        const auto shards = GetTableShards(runtime, TTestTxConfig::SchemeShard, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2);
        THashMap<ui64, NKikimrSchemeOp::TPartitionConfig> savedLocal;
        for (const ui64 shard : shards) {
            savedLocal.emplace(shard,
                GetDatashardSchema(runtime, shard, initial.GetPathId()).GetPartitionConfig());
        }

        TVector<NKikimrSchemeOp::TPartitionConfig> proposals;
        auto observer = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return;
            }
            NKikimrTxDataShard::TFlatSchemeTransaction tx;
            UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
            if (tx.HasAlterTable()) {
                proposals.emplace_back(tx.GetAlterTable().GetPartitionConfig());
            }
        });
        bool draining = false;
        const auto check = [&] {
            const auto described = DescribePath(runtime, "/MyRoot/Table", true);
            const auto& config = described.GetPathDescription().GetTable().GetPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(config.TiersSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(config.DropTiersSize(), 0);
            auto warm = config.GetTiers(0);
            UNIT_ASSERT_VALUES_EQUAL(warm.GetDraining(), draining);
            warm.ClearDraining();
            UNIT_ASSERT_VALUES_EQUAL(warm.DebugString(), savedWarm.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(config.GetCompactionPolicy().DebugString(), savedGenerations.DebugString());
            CheckPolicy(config, expected);
            for (const ui64 shard : shards) {
                const auto local = GetDatashardSchema(runtime, shard, described.GetPathId());
                const auto& localConfig = local.GetPartitionConfig();
                CheckPolicy(localConfig, expected);
                CheckLocalPolicy(runtime, shard, expected);
                const auto* family = FindIfPtr(localConfig.GetColumnFamilies(),
                    [](const auto& item) { return item.GetId() == 42; });
                const auto* savedFamily = FindIfPtr(savedLocal.at(shard).GetColumnFamilies(),
                    [](const auto& item) { return item.GetId() == 42; });
                UNIT_ASSERT(family && savedFamily);
                UNIT_ASSERT_VALUES_EQUAL(family->DebugString(), savedFamily->DebugString());
                UNIT_ASSERT_UNEQUAL(family->GetRoom(), 0);
                const auto& rooms = savedLocal.at(shard).GetStorageRooms();
                UNIT_ASSERT_VALUES_EQUAL(localConfig.StorageRoomsSize(), rooms.size());
                for (int i = 0; i < rooms.size(); ++i) {
                    UNIT_ASSERT_VALUES_EQUAL(localConfig.GetStorageRooms(i).DebugString(), rooms.Get(i).DebugString());
                }
            }
        };
        const auto reject = [&](TStringBuf changes) {
            const auto before = proposals.size();
            TestAlterTable(runtime, ++txId, "/MyRoot",
                TStringBuilder() << "Name: \"Table\" " << changes,
                {NKikimrScheme::StatusInvalidParameter});
            UNIT_ASSERT_VALUES_EQUAL(proposals.size(), before);
            check();
        };
        check();
        reject(R"(PartitionConfig { DropTiers: "default" })");
        reject(R"(PartitionConfig { DropTiers: "missing" })");
        reject(R"(PartitionConfig { DropTiers: "warm" })");

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            PartitionConfig { DropTiers: "warm" }
            TTLSettings { Enabled {
                ColumnName: "created"
                Tiers { ApplyAfterSeconds: 7200 MoveToTier { TierName: "archive" } }
            } }
        )");
        env.TestWaitNotification(runtime, txId);
        draining = true;
        expected.MutableRules()->RemoveLast();
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), shards.size());
        for (const auto& config : proposals) {
            UNIT_ASSERT_VALUES_EQUAL(config.TiersSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(config.DropTiersSize(), 0);
            UNIT_ASSERT(AnyOf(config.GetColumnFamilies(),
                [](const auto& family) { return family.GetId() == 42; }));
            CheckPolicy(config, expected);
        }
        check();
        reject(R"(TTLSettings { Enabled {
            ColumnName: "created"
            Tiers { ApplyAfterSeconds: 3600 MoveToTier { TierName: "warm" } }
        } })");
        reject(R"(PartitionConfig { Tiers { Name: "warm" } })");
        reject(R"(PartitionConfig { Tiers { Name: "replacement" Id: 42 } })");
        reject(R"(PartitionConfig { AlterTiers { Name: "warm" Codec: ColumnCodecPlain } })");

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table" PartitionConfig { DropTiers: "warm" }
        )");
        env.TestWaitNotification(runtime, txId);
        check();

        flags.SetEnableDataTiering(false);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table" Columns { Name: "extra" Type: "Utf8" }
        )");
        env.TestWaitNotification(runtime, txId);
        check();
        const auto sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        for (const ui64 shard : shards) {
            RebootTablet(runtime, shard, sender);
        }
        check();
    }
}
