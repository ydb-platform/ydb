#include <ydb/core/sys_view/common/events.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/library/testlib/helpers.h>

using namespace NSchemeShardUT_Private;

namespace {

struct TCopyEnv {
    TTestBasicRuntime Runtime;
    NSchemeShard::TSchemeShard* SchemeShard = nullptr;
    TTestEnv Env;
    ui64 TxId = 100;

    explicit TCopyEnv(bool columnTable)
        : Env(Runtime, TTestEnvOptions(), [this](const TActorId& tablet, TTabletStorageInfo* info) {
            SchemeShard = static_cast<NSchemeShard::TSchemeShard*>(CreateFlatTxSchemeShard(tablet, info));
            return SchemeShard;
        })
    {
        if (columnTable) {
            Runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
            TestCreateColumnTable(Runtime, ++TxId, "/MyRoot", R"(
                Name: "Table"
                ColumnShardCount: 1
                Schema {
                    Columns { Name: "key" Type: "Uint32" NotNull: true }
                    KeyColumnNames: "key"
                }
            )");
        } else {
            TestCreateTable(Runtime, ++TxId, "/MyRoot", R"(
                Name: "Table"
                Columns { Name: "key" Type: "Uint32" }
                KeyColumnNames: ["key"]
            )");
        }
        Env.TestWaitNotification(Runtime, TxId);
    }
};

const TString CopyTable = R"(
    CopyTableDescriptions {
        SrcPath: "/MyRoot/Table"
        DstPath: "/MyRoot/Copy"
        IsBackup: true
        OmitIndexes: true
    }
)";

class TPartitionStatsCheckpoint {
    TTestBasicRuntime& Runtime;
    const TActorId Collector;
    const TActorId Sender;
    const TPathId Domain;
    TBlockEvents<NSysView::TEvSysView::TEvSendPartitionStats> StatsUpdates;
    TBlockEvents<NSysView::TEvSysView::TEvSetPartitioning> PartitioningUpdates;
    NKikimrSysView::TEvGetPartitionStatsResult Before;

public:
    TPartitionStatsCheckpoint(TTestBasicRuntime& runtime, NSchemeShard::TSchemeShard* ss)
        : Runtime(runtime)
        , Collector(ss->SysPartitionStatsCollector)
        , Sender(runtime.AllocateEdgeActor())
        , Domain(ss->GetDomainKey(ss->MakeLocalId(DescribePath(runtime, "/MyRoot/Table").GetPathId())))
        , StatsUpdates(runtime, [this](const auto& ev) { return ev->Sender != Sender; })
        , PartitioningUpdates(runtime)
    {
        const auto pathId = ss->MakeLocalId(DescribePath(runtime, "/MyRoot/Table").GetPathId());
        const auto shard = FindIf(ss->ShardInfos, [&](const auto& item) { return item.second.PathId == pathId; });
        UNIT_ASSERT(shard != ss->ShardInfos.end());
        auto stats = MakeHolder<NSysView::TEvSysView::TEvSendPartitionStats>(Domain, pathId,
            std::make_pair(ui64(shard->first.GetOwnerId()), ui64(shard->first.GetLocalId())));
        stats->Stats.SetTabletId(ui64(shard->second.TabletID));
        stats->Stats.SetRowCount(42);
        Runtime.Send(new IEventHandle(Collector, Sender, stats.Release()));
        Before = Read();
        UNIT_ASSERT(Before.StatsSize() > 0);
        bool found = false;
        for (const auto& partition : Before.GetStats()) {
            for (const auto& stats : partition.GetStats()) {
                found |= stats.GetRowCount() == 42;
            }
        }
        UNIT_ASSERT(found);
    }

    NKikimrSysView::TEvGetPartitionStatsResult Read() {
        auto request = MakeHolder<NSysView::TEvSysView::TEvGetPartitionStats>();
        request->Record.SetDomainKeyOwnerId(Domain.OwnerId);
        request->Record.SetDomainKeyPathId(Domain.LocalPathId);
        Runtime.Send(new IEventHandle(Collector, Sender, request.Release()), 0, true);
        auto response = Runtime.GrabEdgeEvent<NSysView::TEvSysView::TEvGetPartitionStatsResult>(Sender);
        UNIT_ASSERT(response->Get()->Record.GetLastBatch());
        UNIT_ASSERT(!response->Get()->Record.GetOverloaded());
        return response->Get()->Record;
    }

    void CheckUnchanged() {
        // Deliver even partitioning events that were queued before the proposal was rejected.
        PartitioningUpdates.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(Read().ShortDebugString(), Before.ShortDebugString());
    }

    void CheckCommittedCopy(const TString& path, TPathId pathId, size_t partitionCount) {
        PartitioningUpdates.Stop().Unblock();
        auto after = Read();
        UNIT_ASSERT(partitionCount > 0);
        UNIT_ASSERT_VALUES_EQUAL(after.StatsSize(), Before.StatsSize() + partitionCount);
        size_t copyPartitions = 0;
        for (size_t i = 0; i < after.StatsSize();) {
            const auto& partition = after.GetStats(i);
            if (partition.GetKey().GetOwnerId() == pathId.OwnerId && partition.GetKey().GetPathId() == pathId.LocalPathId) {
                UNIT_ASSERT_VALUES_EQUAL(partition.GetPath(), path);
                UNIT_ASSERT_VALUES_EQUAL(partition.GetKey().GetPartIdx(), copyPartitions++);
                after.MutableStats()->DeleteSubrange(i, 1);
            } else {
                ++i;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(copyPartitions, partitionCount);
        UNIT_ASSERT_VALUES_EQUAL(after.ShortDebugString(), Before.ShortDebugString());
    }
};

} // namespace

Y_UNIT_TEST_SUITE(TSchemeShardPartitionStats) {
    Y_UNIT_TEST_QUAD(RejectedCopyPreservesPartitionStats, ColumnTable, RedoLimit) {
        TCopyEnv test(ColumnTable);
        TPartitionStatsCheckpoint checkpoint(test.Runtime, test.SchemeShard);
        const auto txId = ++test.TxId;
        auto request = ConsistentCopyTablesRequest(txId, "/MyRoot", CopyTable);

        TControlWrapper maxCommitRedoMB;
        TControlBoard::RegisterSharedControl(maxCommitRedoMB, test.Runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB);
        const auto initialMaxCommitRedoMB = ui64(maxCommitRedoMB);
        if (RedoLimit) {
            // Reserve the entire redo budget to reject the proposal after it was applied.
            maxCommitRedoMB.Reset(1, 1, 4096);
        } else {
            // A later suboperation fails after the copy has prepared its partitioning.
            request = CombineSchemeTransactions({request, CreateTableRequest(txId, "/MyRoot", R"(Name: "Invalid")")});
        }
        AsyncSend(test.Runtime, TTestTxConfig::SchemeShard, request);
        TestModificationResults(test.Runtime, txId, {{NKikimrScheme::StatusSchemeError}});
        maxCommitRedoMB = initialMaxCommitRedoMB;
        TestDescribeResult(DescribePath(test.Runtime, "/MyRoot/Copy"), {NLs::PathNotExist});
        checkpoint.CheckUnchanged();
    }

    Y_UNIT_TEST_TWIN(CommittedCopyPublishesPartitionStats, ColumnTable) {
        TCopyEnv test(ColumnTable);
        TPartitionStatsCheckpoint checkpoint(test.Runtime, test.SchemeShard);
        TestConsistentCopyTables(test.Runtime, ++test.TxId, "/MyRoot", CopyTable);
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        const auto copyId = test.SchemeShard->MakeLocalId(DescribePath(test.Runtime, "/MyRoot/Copy").GetPathId());
        const auto partitionCount = ColumnTable
            ? test.SchemeShard->ColumnTables.GetVerified(copyId)->BuildOwnedColumnShardsVerified().size()
            : test.SchemeShard->Tables.at(copyId)->GetPartitions().size();
        checkpoint.CheckCommittedCopy("/MyRoot/Copy", copyId, partitionCount);
    }
}
