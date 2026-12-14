#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>

using namespace NKikimr;
using namespace NSchemeShardUT_Private;

namespace {

NKikimrSchemeOp::TTableDescription TableWithExternalChannels(ui32 count) {
    NKikimrSchemeOp::TTableDescription table;
    table.SetName("Table");
    auto* key = table.AddColumns();
    key->SetName("key");
    key->SetType("Uint64");
    table.AddKeyColumnNames("key");
    auto* config = table.MutablePartitionConfig();
    auto* family = config->AddColumnFamilies();
    family->SetId(0);
    auto* storage = family->MutableStorageConfig();
    const auto setPool = [](auto* setting, const char* kind) {
        setting->SetPreferredPoolKind(kind);
        setting->SetAllowOtherKinds(false);
    };
    setPool(storage->MutableSysLog(), "pool-kind-1");
    setPool(storage->MutableLog(), "pool-kind-1");
    setPool(storage->MutableData(), "pool-kind-2");
    setPool(storage->MutableExternal(), "pool-kind-3");
    storage->SetExternalChannelsCount(count);
    auto* tier = config->AddTiers()->MutableFamily();
    tier->SetName("archive");
    tier->SetId(42);
    // Reuse the main data channel: the total is three base channels plus count.
    setPool(tier->MutableStorageConfig()->MutableData(), "pool-kind-2");
    setPool(tier->MutableStorageConfig()->MutableExternal(), "pool-kind-2");
    return table;
}

} // namespace

Y_UNIT_TEST_SUITE(TSchemeShardTieringChannels) {
    Y_UNIT_TEST(Channel255IsRejectedBeforeCreatingOrAlteringShards) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().NStoragePools(4));
        runtime.GetAppData().FeatureFlags.SetEnableDataTiering(true);
        ui64 txId = 100;
        size_t shardProposals = 0;
        auto observer = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](auto& ev) {
            shardProposals += ev->Get()->Record.GetTxKind() == NKikimrTxDataShard::TX_KIND_SCHEME;
        });

        // Construct only the request: a tablet containing channel 255 must never boot.
        TestCreateTable(runtime, ++txId, "/MyRoot", TableWithExternalChannels(253).DebugString(),
            {{NKikimrScheme::StatusInvalidParameter, "256 channels, maximum is 255"}});
        UNIT_ASSERT_VALUES_EQUAL(shardProposals, 0);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::PathNotExist});

        TestCreateTable(runtime, ++txId, "/MyRoot", TableWithExternalChannels(252).DebugString());
        env.TestWaitNotification(runtime, txId);
        const auto shards = GetTableShards(runtime, TTestTxConfig::SchemeShard, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1);
        const auto hive = env.GetHiveState();
        const auto checkBindings = [&] {
            const auto& tablet = hive->Tablets.at(hive->TabletIdToOwner.at(shards.front()));
            UNIT_ASSERT_VALUES_EQUAL(tablet.BoundChannels.size(), 255);
        };
        checkBindings();
        const auto before = DescribePath(runtime, "/MyRoot/Table", true);
        const auto config = before.GetPathDescription().GetTable().GetPartitionConfig();

        shardProposals = 0;
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table" PartitionConfig {
                Tiers {
                    Family {
                        Name: "archive"
                        StorageConfig {
                            Data { PreferredPoolKind: "pool-kind-4" AllowOtherKinds: false }
                            External { PreferredPoolKind: "pool-kind-4" AllowOtherKinds: false }
                        }
                    }
                }
            }
        )", {{NKikimrScheme::StatusInvalidParameter, "256 channels, maximum is 255"}});
        UNIT_ASSERT_VALUES_EQUAL(shardProposals, 0);
        const auto after = DescribePath(runtime, "/MyRoot/Table", true);
        UNIT_ASSERT_VALUES_EQUAL(after.GetPathDescription().GetTable().GetPartitionConfig().DebugString(),
            config.DebugString());
        checkBindings();

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table" Columns { Name: "extra" Type: "Uint64" }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::Finished});
    }
}
