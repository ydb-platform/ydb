#include <ydb/core/tablet_flat/flat_tier_policy.h>
#include <ydb/core/tx/schemeshard/schemeshard_info_types.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>

#include <google/protobuf/util/message_differencer.h>
#include <google/protobuf/text_format.h>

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
            UNIT_ASSERT_C(NTable::TieringPolicyFromProto(delta.GetTieringPolicy()) == NTable::TieringPolicyFromProto(expected),
                TStringBuilder() << "Actual policy\n" << delta.GetTieringPolicy().DebugString()
                    << "Expected policy\n" << expected.DebugString());
            ++policies;
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(policies, 1);
}

void CheckFamily(NKikimrSchemeOp::TFamilyDescription actual, NKikimrSchemeOp::TFamilyDescription expected) {
    if (actual.GetName().empty()) {
        actual.SetName("default");
    }
    if (expected.GetName().empty()) {
        expected.SetName("default");
    }
    UNIT_ASSERT_C(google::protobuf::util::MessageDifferencer::Equivalent(actual, expected),
        TStringBuilder() << "Actual family\n" << actual.DebugString() << "Expected family\n" << expected.DebugString());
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
    Y_UNIT_TEST_FLAG(CreateDomainInheritsImmutableTierLimit, External) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        TSchemeLimits limits;
        limits.MaxTiers = 2;
        SetSchemeshardSchemaLimits(runtime, limits);
        ui64 txId = 100;

        const auto create = [&](const TString& definition, const TVector<TExpectedResult>& expected) {
            if (External) {
                TestCreateExtSubDomain(runtime, ++txId, "/MyRoot", definition, expected);
            } else {
                TestCreateSubDomain(runtime, ++txId, "/MyRoot", definition, expected);
            }
        };
        create("Name: \"Tenant\" SchemeLimits { MaxTiers: 3 }",
            {{NKikimrScheme::StatusInvalidParameter, "MaxTiers cannot be changed"}});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Tenant"), {NLs::PathNotExist});

        create("Name: \"Tenant\"", {{NKikimrScheme::StatusAccepted}});
        env.TestWaitNotification(runtime, txId);
        const auto described = DescribePath(runtime, "/MyRoot/Tenant");
        TestDescribeResult(described, {NLs::PathExist, NLs::Finished});
        const auto& domain = described.GetPathDescription().GetDomainDescription();
        UNIT_ASSERT_VALUES_EQUAL(domain.GetDomainKey().GetPathId(), described.GetPathId());
        UNIT_ASSERT_VALUES_EQUAL(domain.GetSchemeLimits().GetMaxTiers(), limits.MaxTiers);
    }

    Y_UNIT_TEST_FLAG(CopyPolicyOverrideReplacesInheritedCooling, WithDelete) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataTiering(true);
        ui64 txId = 100;

        NKikimrSchemeOp::TTableDescription definition;
        UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(CoolingTable, &definition));
        definition.MutableColumns(1)->SetType("Uint64");
        auto* sourceTtl = definition.MutableTTLSettings()->MutableEnabled();
        sourceTtl->SetColumnUnit(NKikimrSchemeOp::TTTLSettings::UNIT_SECONDS);
        if (WithDelete) {
            auto* deletion = sourceTtl->AddTiers();
            deletion->SetApplyAfterSeconds(86400);
            deletion->MutableDelete();
        }
        TestCreateTable(runtime, ++txId, "/MyRoot", definition.DebugString());
        env.TestWaitNotification(runtime, txId);
        const auto source = DescribePath(runtime, "/MyRoot/Table", true);
        const auto& sourceTable = source.GetPathDescription().GetTable();
        const auto sourcePolicy = sourceTable.GetPartitionConfig().GetTieringPolicy();
        const auto* updated = FindIfPtr(sourceTable.GetColumns(),
            [](const auto& column) { return column.GetName() == "updated"; });
        UNIT_ASSERT(updated);
        auto expected = RelativePolicy(updated->GetId());
        expected.MutableRules()->RemoveLast();
        UNIT_ASSERT_VALUES_UNEQUAL(expected.GetColumnTag(), sourcePolicy.GetColumnTag());

        const ui64 copyTxId = ++txId;
        auto request = THolder<TEvSchemeShard::TEvModifySchemeTransaction>(
            CopyTableRequest(copyTxId, "/MyRoot", "Copy", "/MyRoot/Table"));
        auto* replacement = request->Record.MutableTransaction(0)->MutableCreateTable()
            ->MutablePartitionConfig()->MutableTieringPolicy();
        replacement->CopyFrom(expected);
        replacement->ClearColumnTag();
        replacement->SetColumnName("updated");
        replacement->MutableRules(0)->ClearTierId();
        replacement->MutableRules(0)->SetTierName("archive");
        const auto sender = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request.Release());
        TestModificationResult(runtime, copyTxId);
        env.TestWaitNotification(runtime, copyTxId);
        const auto copyShards = GetTableShards(runtime, TTestTxConfig::SchemeShard, "/MyRoot/Copy");
        UNIT_ASSERT_VALUES_EQUAL(copyShards.size(), 2);

        const auto checkTtl = [&](const NKikimrSchemeOp::TTableDescription& table) {
            const auto& ttl = table.GetTTLSettings();
            if (WithDelete) {
                UNIT_ASSERT(ttl.HasEnabled());
                const auto& settings = ttl.GetEnabled();
                UNIT_ASSERT_VALUES_EQUAL(settings.GetColumnName(), "created");
                UNIT_ASSERT_VALUES_EQUAL(settings.GetColumnUnit(), NKikimrSchemeOp::TTTLSettings::UNIT_SECONDS);
                UNIT_ASSERT_VALUES_EQUAL(settings.TiersSize(), 1);
                UNIT_ASSERT(settings.GetTiers(0).HasDelete());
                UNIT_ASSERT_VALUES_EQUAL(settings.GetTiers(0).GetApplyAfterSeconds(), 86400);
                const auto expiry = GetExpireAfter(settings, true);
                UNIT_ASSERT_C(expiry.IsSuccess(), expiry.GetErrorMessage());
                UNIT_ASSERT_VALUES_EQUAL(*expiry, TDuration::Days(1));
            } else {
                UNIT_ASSERT(ttl.HasDisabled());
            }
        };
        const auto check = [&] {
            const auto copied = DescribePath(runtime, "/MyRoot/Copy", true);
            const auto& table = copied.GetPathDescription().GetTable();
            CheckPolicy(table.GetPartitionConfig(), expected);
            checkTtl(table);
            for (const ui64 shard : copyShards) {
                const auto local = GetDatashardSchema(runtime, shard, copied.GetPathId());
                CheckPolicy(local.GetPartitionConfig(), expected);
                checkTtl(local);
                CheckLocalPolicy(runtime, shard, expected);
            }
            const auto original = DescribePath(runtime, "/MyRoot/Table", true);
            UNIT_ASSERT_VALUES_EQUAL(original.GetPathDescription().GetTable().GetPartitionConfig().DebugString(),
                sourceTable.GetPartitionConfig().DebugString());
            UNIT_ASSERT_VALUES_EQUAL(original.GetPathDescription().GetTable().GetTTLSettings().DebugString(),
                sourceTable.GetTTLSettings().DebugString());
            for (const ui64 shard : GetTableShards(runtime, TTestTxConfig::SchemeShard, "/MyRoot/Table")) {
                CheckLocalPolicy(runtime, shard, sourcePolicy);
            }
        };
        check();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        for (const ui64 shard : copyShards) {
            RebootTablet(runtime, shard, sender);
        }
        check();
    }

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
        TSchemeLimits limits;
        limits.MaxTiers = 2;
        SetSchemeshardSchemaLimits(runtime, limits);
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
                CheckFamily(*family, *savedFamily);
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
        reject(R"(PartitionConfig { Tiers { Name: "extra_tier" Id: 43 } })");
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
        const auto root = DescribePath(runtime, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(root.GetPathDescription().GetDomainDescription().GetSchemeLimits().GetMaxTiers(), 2);
        check();
        flags.SetEnableDataTiering(true);
        reject(R"(PartitionConfig { Tiers { Name: "extra_tier" Id: 43 } })");
    }

    Y_UNIT_TEST(CopyPreservesTierPlacementAndPolicyColumnTags) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().NStoragePools(2));
        runtime.GetAppData().FeatureFlags.SetEnableDataTiering(true);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "created" Type: "Timestamp" }
            Columns { Name: "obsolete" Type: "Utf8" }
            Columns { Name: "updated" Type: "Timestamp" }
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

        // Keep a gap in column ids so COPY must preserve the policy's original tag.
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            DropColumns { Name: "created" }
            DropColumns { Name: "obsolete" }
            PartitionConfig {
                DropTiers: "warm"
                TieringPolicy {
                    ColumnName: "updated"
                    Rules { TierName: "archive"
                        Ranges { To { RelativeOffsetUs: 7200000000 } ToInclusive: true }
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto source = DescribePath(runtime, "/MyRoot/Table", true);
        const auto& sourceTable = source.GetPathDescription().GetTable();
        const auto& sourceConfig = sourceTable.GetPartitionConfig();
        const auto expectedPolicy = sourceConfig.GetTieringPolicy();
        const auto* updated = FindIfPtr(sourceTable.GetColumns(),
            [](const auto& column) { return column.GetName() == "updated"; });
        UNIT_ASSERT(updated);
        const ui32 updatedTag = updated->GetId();
        UNIT_ASSERT_VALUES_EQUAL(sourceTable.ColumnsSize(), 2);
        UNIT_ASSERT(updatedTag > static_cast<ui32>(sourceTable.ColumnsSize()));
        UNIT_ASSERT_VALUES_EQUAL(expectedPolicy.GetColumnTag(), updatedTag);
        UNIT_ASSERT(sourceConfig.GetTiers(0).GetDraining());
        UNIT_ASSERT(sourceTable.GetTTLSettings().HasDisabled());
        const auto sourceShards = GetTableShards(runtime, TTestTxConfig::SchemeShard, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(sourceShards.size(), 2);
        const auto sourceLocal = GetDatashardSchema(runtime, sourceShards.front(), source.GetPathId());

        TestCopyTable(runtime, ++txId, "/MyRoot", "Copy", "/MyRoot/Table");
        env.TestWaitNotification(runtime, txId);
        const auto copyShards = GetTableShards(runtime, TTestTxConfig::SchemeShard, "/MyRoot/Copy");
        UNIT_ASSERT_VALUES_EQUAL(copyShards.size(), sourceShards.size());
        const auto check = [&] {
            const auto copied = DescribePath(runtime, "/MyRoot/Copy", true);
            const auto& table = copied.GetPathDescription().GetTable();
            const auto& config = table.GetPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(table.ColumnsSize(), sourceTable.ColumnsSize());
            const auto* copiedUpdated = FindIfPtr(table.GetColumns(),
                [](const auto& column) { return column.GetName() == "updated"; });
            UNIT_ASSERT(copiedUpdated);
            UNIT_ASSERT_VALUES_EQUAL(copiedUpdated->GetId(), updatedTag);
            UNIT_ASSERT(table.GetTTLSettings().HasDisabled());
            CheckPolicy(config, expectedPolicy);
            UNIT_ASSERT_VALUES_EQUAL(config.TiersSize(), sourceConfig.TiersSize());
            for (size_t i = 0; i < config.TiersSize(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(config.GetTiers(i).DebugString(), sourceConfig.GetTiers(i).DebugString());
            }
            UNIT_ASSERT_VALUES_EQUAL(config.GetCompactionPolicy().DebugString(),
                sourceConfig.GetCompactionPolicy().DebugString());
            for (const ui64 shard : copyShards) {
                const auto local = GetDatashardSchema(runtime, shard, copied.GetPathId());
                const auto& localConfig = local.GetPartitionConfig();
                const auto& sourceLocalConfig = sourceLocal.GetPartitionConfig();
                CheckPolicy(localConfig, expectedPolicy);
                CheckLocalPolicy(runtime, shard, expectedPolicy);
                UNIT_ASSERT_VALUES_EQUAL(localConfig.TiersSize(), 0);
                UNIT_ASSERT_VALUES_EQUAL(localConfig.ColumnFamiliesSize(), sourceLocalConfig.ColumnFamiliesSize());
                for (const auto& expectedFamily : sourceLocalConfig.GetColumnFamilies()) {
                    const auto* family = FindIfPtr(localConfig.GetColumnFamilies(),
                        [&](const auto& item) { return item.GetId() == expectedFamily.GetId(); });
                    UNIT_ASSERT(family);
                    CheckFamily(*family, expectedFamily);
                }
                UNIT_ASSERT_VALUES_EQUAL(localConfig.StorageRoomsSize(), sourceLocalConfig.StorageRoomsSize());
                for (const auto& expectedRoom : sourceLocalConfig.GetStorageRooms()) {
                    const auto* room = FindIfPtr(localConfig.GetStorageRooms(),
                        [&](const auto& item) { return item.GetRoomId() == expectedRoom.GetRoomId(); });
                    UNIT_ASSERT(room);
                    UNIT_ASSERT_VALUES_EQUAL(room->DebugString(), expectedRoom.DebugString());
                }
            }
        };
        check();
        const auto sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        for (const ui64 shard : copyShards) {
            RebootTablet(runtime, shard, sender);
        }
        check();
    }
}
