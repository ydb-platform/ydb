#include <ydb/library/testlib/helpers.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/change_exchange/change_exchange.h>
#include <ydb/core/persqueue/writer/writer.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/protos/table_stats.pb.h>
#include <ydb/core/sys_view/common/events.h>
#include <ydb/core/tablet_flat/defs.h>
#include <ydb/core/tablet_flat/flat_redo_player.h>
#include <ydb/core/tablet_flat/flat_sausage_slicer.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/scheme_board/events_schemeshard.h>
#include <ydb/core/tx/schemeshard/schemeshard_private.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/wrappers/ut_helpers/s3_mock.h>
#include <ydb/library/aws_init/aws.h>
#include <ydb/public/lib/value/value.h>

#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/hook/hook.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/maybe.h>
#include <util/string/cast.h>
#include <util/string/printf.h>

#include <algorithm>
#include <cstring>
#include <utility>
#include <vector>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

Y_TEST_HOOK_BEFORE_RUN(InitAwsAPI) {
    NKikimr::InitAwsAPI();
}

Y_TEST_HOOK_AFTER_RUN(ShutdownAwsAPI) {
    NKikimr::ShutdownAwsAPI();
}

using TStage = NKikimrTxDataShard::TDatabaseReadOnlyState;

struct TFreezeEnv {
    TTestBasicRuntime Runtime;
    TTestEnv Env;
    ui64 TxId = 100;
    ui64 Owner = TTestTxConfig::SchemeShard;
    ui64 PathId = 1;
    TString Root = "/MyRoot";
    THashSet<ui64> SubmittedVersions;
    THashMap<ui64, ui64> ModeTxIds;

    explicit TFreezeEnv(TTestEnvOptions options = {})
        : Env(Runtime, options
            .EnableProtoSourceIdInfo(true)
            .EnableChangefeedInitialScan(true)
            .EnableBackgroundCompaction(false))
    {}

    TString Path(const TString& name) const {
        return name.StartsWith("/") ? name : Root + '/' + name;
    }

    void CreateTable(const TString& name = "Table", ui32 partitions = 1) {
        TestCreateTable(Runtime, Owner, ++TxId, Root, Sprintf(R"(
            Name: "%s"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: %u
        )", name.c_str(), partitions));
        Env.TestWaitNotification(Runtime, TxId, Owner);
    }

    TVector<ui64> Shards(const TString& name = "Table", bool privateTable = false) {
        const auto desc = privateTable
            ? DescribePrivatePath(Runtime, Owner, Path(name), true)
            : DescribePath(Runtime, Owner, Path(name), true);
        TestDescribeResult(desc, {NLs::PathExist});
        TVector<ui64> result;
        for (const auto& part : desc.GetPathDescription().GetTablePartitions()) {
            result.push_back(part.GetDatashardId());
        }
        UNIT_ASSERT(!result.empty());
        return result;
    }

    NKikimrScheme::TEvDatabaseReadOnlyResult Request(ui64 version, bool readOnly, ui64 pathId = 0) {
        const auto sender = Runtime.AllocateEdgeActor();
        if (version && !SubmittedVersions.contains(version) && (!pathId || pathId == PathId)) {
            auto proposal = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(++TxId, Owner);
            auto& transaction = *proposal->Record.AddTransaction();
            const auto slash = Root.rfind('/');
            transaction.SetWorkingDir(Root.substr(0, slash));
            transaction.SetOperationType(NKikimrSchemeOp::ESchemeOpSetDatabaseReadOnly);
            transaction.MutableSetDatabaseReadOnly()->SetName(Root.substr(slash + 1));
            transaction.MutableSetDatabaseReadOnly()->SetReadOnly(readOnly);
            ForwardToTablet(Runtime, Owner, sender, proposal.Release());
            const auto proposed = Runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvModifySchemeTransactionResult>(sender)->Get()->Record;
            if (proposed.GetStatus() != NKikimrScheme::StatusAccepted) {
                NKikimrScheme::TEvDatabaseReadOnlyResult rejected;
                rejected.SetReady(true);
                rejected.SetStatus(proposed.GetStatus() == NKikimrScheme::StatusMultipleModifications
                    ? Ydb::StatusIds::UNAVAILABLE : Ydb::StatusIds::PRECONDITION_FAILED);
                rejected.SetIssue(proposed.GetReason());
                return rejected;
            }
            SubmittedVersions.insert(version);
            ModeTxIds[version] = TxId;
        }
        auto request = MakeHolder<TEvSchemeShard::TEvDatabaseReadOnly>();
        request->Record.SetPathId(pathId ? pathId : PathId);
        request->Record.SetVersion(version);
        request->Record.SetReadOnly(readOnly);
        ForwardToTablet(Runtime, Owner, sender, request.Release());
        return Runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvDatabaseReadOnlyResult>(sender)->Get()->Record;
    }

    void Wait(ui64 version, bool freeze, Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS) {
        NKikimrScheme::TEvDatabaseReadOnlyResult result;
        for (ui32 attempt = 0; attempt < 300; ++attempt) {
            result = Request(version, freeze);
            if (result.GetReady()) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), ui32(status), result.ShortDebugString());
                if (ModeTxIds.contains(version)) {
                    Env.TestWaitNotification(Runtime, ModeTxIds.at(version), Owner);
                }
                return;
            }
            UNIT_ASSERT_C(result.GetStatus() == ui32(Ydb::StatusIds::SUCCESS) || result.GetStatus() == ui32(status),
                result.ShortDebugString());
            Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        UNIT_FAIL("Timed out waiting for SchemeShard freeze: version=" << version << " freeze=" << freeze
            << ": " << result.ShortDebugString());
    }

    void CheckPending(ui64 version = 1, bool freeze = true) {
        const auto result = Request(version, freeze);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), ui32(Ydb::StatusIds::SUCCESS), result.ShortDebugString());
        UNIT_ASSERT_C(!result.GetReady(), result.ShortDebugString());
    }

    void AdvancePlanStep(const TString& name = "Table") {
        // Freeze can move the write edge into the next step. Unlike a real
        // coordinator, TTestEnv's fake coordinator does not send empty steps
        // automatically, so explicitly let post-thaw writes reach that edge.
        const auto step = Env.GetCoordinatorStep() + 1;
        const auto sender = Runtime.AllocateEdgeActor();
        for (const auto shard : Shards(name)) {
            ForwardToTablet(Runtime, shard, sender, new TEvTxProcessing::TEvPlanStep(step, 0, shard));
            const auto accepted = Runtime.GrabEdgeEventRethrow<TEvTxProcessing::TEvPlanStepAccepted>(sender);
            UNIT_ASSERT_VALUES_EQUAL(accepted->Get()->Record.GetStep(), step);
        }
    }

    void Write(const TString& name = "Table", bool success = true, ui32 key = 1, int partition = 0) {
        WriteRow(Runtime, Owner, ++TxId, Path(name), partition, key, "value", success);
    }

    void CheckSchemaBlocked() {
        TestMkDir(Runtime, Owner, ++TxId, Root, "Blocked", {{NKikimrScheme::StatusPreconditionFailed}});
    }

    void CheckSchemaAvailable() {
        ++TxId;
        TestMkDir(Runtime, Owner, TxId, Root, Sprintf("Allowed%lu", TxId));
        Env.TestWaitNotification(Runtime, TxId, Owner);
    }

    void CreateStream(bool initialScan = false) {
        TestCreateCdcStream(Runtime, Owner, ++TxId, Root, Sprintf(R"(
            TableName: "Table"
            StreamDescription {
                Name: "Stream"
                Mode: ECdcStreamModeUpdate
                Format: ECdcStreamFormatJson
                State: %s
            }
        )", initialScan ? "ECdcStreamStateScan" : "ECdcStreamStateReady"));
        Env.TestWaitNotification(Runtime, TxId, Owner);
    }
};

NKikimrSchemeOp::TTableDescription WorkloadManagerTable(bool delayed) {
    NKikimrSchemeOp::TTableDescription table;
    table.SetName(delayed ? "delayed_requests" : "running_requests");
    auto column = [&](const char* name, const char* type) {
        auto* description = table.AddColumns();
        description->SetName(name);
        description->SetType(type);
    };
    column("database", "Utf8");
    column("pool_id", "Utf8");
    if (delayed) {
        column("start_time", "Timestamp");
    }
    column("session_id", "Utf8");
    column("node_id", "Uint32");
    if (delayed) {
        column("wait_deadline", "Timestamp");
    }
    column("lease_deadline", "Timestamp");
    for (const auto* key : {"database", "pool_id", "node_id"}) {
        table.AddKeyColumnNames(key);
    }
    if (delayed) {
        table.AddKeyColumnNames("start_time");
    }
    table.AddKeyColumnNames("session_id");
    return table;
}

struct TWorkloadManagerReadOnlyEnv : TFreezeEnv {
    void MkDir(const TString& parent, const TString& name) {
        TestMkDir(Runtime, Owner, ++TxId, parent, name);
        Env.TestWaitNotification(Runtime, TxId, Owner);
    }

    void Create(const TString& directory, const NKikimrSchemeOp::TTableDescription& table, bool metadataOwner = false) {
        const auto sender = Runtime.AllocateEdgeActor();
        auto request = THolder<TEvTx>(CreateTableRequest(Owner, ++TxId, directory, table.DebugString()));
        if (metadataOwner) {
            request->Record.SetUserToken(NACLib::TSystemUsers::Metadata().SerializeAsString());
            request->Record.SetOwner(NACLib::TSystemUsers::Metadata().GetUserSID());
        }
        ForwardToTablet(Runtime, Owner, sender, request.Release());
        const auto result = Runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvModifySchemeTransactionResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted,
            result->Get()->Record.ShortDebugString());
        Env.TestWaitNotification(Runtime, TxId, Owner);
    }

    void WriteWorkloadRow(const TString& path, bool success = true) {
        const auto description = DescribePath(Runtime, Owner, path, true);
        TestDescribeResult(description, {NLs::PathExist});
        const auto& table = description.GetPathDescription().GetTable();
        // DataEvents expects key columns first, in primary-key order.
        std::vector<ui32> ids(table.GetKeyColumnIds().begin(), table.GetKeyColumnIds().end());
        UNIT_ASSERT(!ids.empty());
        for (const auto& column : table.GetColumns()) {
            if (Find(ids, column.GetId()) == ids.end()) {
                ids.push_back(column.GetId());
            }
        }
        const TString text = "request";
        const ui32 node = Runtime.GetNodeId();
        const ui64 timestamp = (Runtime.GetCurrentTime() + TDuration::Hours(1)).MicroSeconds();
        TVector<TCell> cells;
        for (const auto id : ids) {
            const auto column = FindIf(table.GetColumns(), [&](const auto& item) { return item.GetId() == id; });
            UNIT_ASSERT(column != table.GetColumns().end());
            switch (column->GetTypeId()) {
            case NScheme::NTypeIds::Utf8:
                cells.emplace_back(text.data(), text.size());
                break;
            case NScheme::NTypeIds::Uint32:
                cells.emplace_back(reinterpret_cast<const char*>(&node), sizeof(node));
                break;
            case NScheme::NTypeIds::Uint64:
            case NScheme::NTypeIds::Timestamp:
                cells.emplace_back(reinterpret_cast<const char*>(&timestamp), sizeof(timestamp));
                break;
            default:
                UNIT_FAIL("Unexpected WM column type: " << column->ShortDebugString());
            }
        }
        WriteOp(Runtime, Owner, ++TxId, path, 0, NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
            ids, TSerializedCellMatrix(cells, 1, cells.size()), success);
    }
};

// Keep real periodic reports out of these tests so every partitioning decision
// is driven by a known report and negative assertions have a processing barrier.
struct TPartitioningFreezeEnv : TFreezeEnv {
    const TActorId SchemeShardActor;
    const TActorId StatsSender;
    TBlockEvents<TEvDataShard::TEvPeriodicTableStats> BackgroundStats;
    TBlockEvents<TEvDataShard::TEvGetTableStats> StatsRequests;
    ui64 StatsRound = 0;

    explicit TPartitioningFreezeEnv(bool trackDeferred = false)
        : TFreezeEnv(TTestEnvOptions()
            .DisableStatsBatching(true)
            .EnablePersistentPartitionStats(true)
            .EnableSplitMergeDemandTracking(trackDeferred))
        , SchemeShardActor(ResolveTablet(Runtime, Owner))
        // Edge actors receive replies without dispatching them through observers.
        , StatsSender(SchemeShardActor)
        , BackgroundStats(Runtime, [this](const auto& ev) {
            return ev->GetRecipientRewrite() == SchemeShardActor && ev->Sender != StatsSender;
        })
        , StatsRequests(Runtime)
    {
        if (trackDeferred) {
            TControlBoard::SetValue(1, Runtime.GetAppData().Icb->SchemeShardControls.EnableSplitMergeFairScheduling);
        }
    }

    TSchemeShard* SchemeShard() {
        auto* shard = dynamic_cast<TSchemeShard*>(Runtime.FindActor(SchemeShardActor));
        UNIT_ASSERT(shard);
        return shard;
    }

    TPathId TableId(const TString& name = "Table") {
        return TPathId(Owner, DescribePath(Runtime, Owner, Path(name)).GetPathId());
    }

    void CreatePartitioningTable(const TString& name = "Table", ui32 partitions = 1) {
        TestCreateTable(Runtime, Owner, ++TxId, Root, Sprintf(R"(
            Name: "%s"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: %u
            PartitionConfig {
                PartitioningPolicy {
                    SizeToSplit: 1000
                    MinPartitionsCount: 1
                    MaxPartitionsCount: 8
                    SplitByLoadSettings { Enabled: true CpuPercentageThreshold: 50 }
                }
            }
        )", name.c_str(), partitions));
        Env.TestWaitNotification(Runtime, TxId, Owner);
    }

    void SendStats(ui64 dataSize, ui64 cpu = 0, ui32 followerId = 0,
            ui32 partition = 0, const TString& name = "Table") {
        const auto tableId = TableId(name);
        const auto tabletId = Shards(name).at(partition);
        const auto shardIdx = SchemeShard()->TabletIdToShardIdx.at(TTabletId(tabletId));
        const auto round = ++StatsRound;
        bool processed = false;
        auto observer = Runtime.AddObserver<NSysView::TEvSysView::TEvSendPartitionStats>([&](auto& ev) {
            const auto& stats = ev->Get()->Stats;
            if (ev->Get()->PathId == tableId && stats.GetTabletId() == tabletId
                && stats.GetFollowerId() == followerId && stats.GetRowCount() == round)
            {
                processed = true;
            }
        });

        auto report = MakeHolder<TEvDataShard::TEvPeriodicTableStats>();
        auto& record = report->Record;
        record.SetDatashardId(tabletId);
        record.SetTableOwnerId(tableId.OwnerId);
        record.SetTableLocalId(tableId.LocalPathId);
        record.SetGeneration(Max<ui64>());
        record.SetRound(round);
        record.SetFollowerId(followerId);
        record.SetShardState(NKikimrTxDataShard::Ready);
        record.AddUserTablePartOwners(tabletId);
        record.MutableTableStats()->SetDataSize(dataSize);
        record.MutableTableStats()->SetRowCount(round);
        record.MutableTabletMetrics()->SetCPU(cpu);
        Runtime.Send(new IEventHandle(SchemeShardActor, StatsSender, report.Release()));
        Runtime.WaitFor("controlled periodic statistics committed and forwarded", [&] {
            return processed;
        });
        // Complete() sends the collector update before the optional histogram
        // request. Dispatch the remaining messages before checking their absence.
        Runtime.SimulateSleep(TDuration::MilliSeconds(1));

        auto* shard = SchemeShard();
        const auto* savedStats = shard->Tables.at(tableId)->GetStats().PartitionStats.FindPtr(shardIdx);
        if (!savedStats) {
            // An unfrozen report may have already driven a merge that retired
            // this partition while the runtime dispatched its messages.
            UNIT_ASSERT(!shard->IsDatabaseReadOnlyBlocking(tableId));
            return;
        }
        const auto& stats = *savedStats;
        if (followerId) {
            UNIT_ASSERT_VALUES_EQUAL(stats.GetLatestMaxCpuUsagePercent(TInstant::Zero()), 40u);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(stats.SeqNo.Round, round);
            UNIT_ASSERT_VALUES_EQUAL(stats.DataSize, dataSize);
        }
    }

    void CheckMergeCandidate() {
        const auto tableId = TableId();
        const auto tabletId = Shards().front();
        Runtime.RunCall([&] {
            auto* shard = SchemeShard();
            auto table = shard->Tables.at(tableId);
            UNIT_ASSERT_C(table->GetMinPartitionsCount() < table->GetPartitions().size(),
                table->PartitionConfig().DebugString());
            for (const auto& [shardIdx, stats] : table->GetStats().PartitionStats) {
                UNIT_ASSERT_VALUES_EQUAL(stats.ShardState, ui32(NKikimrTxDataShard::Ready));
                UNIT_ASSERT_C(!stats.PartOwners.empty(), "Missing part owner for " << shardIdx);
                UNIT_ASSERT(!stats.HasBorrowedData);
                UNIT_ASSERT(!table->IsShardInSplitMergeOp(shardIdx));
            }
            const auto shardIdx = shard->TabletIdToShardIdx.at(TTabletId(tabletId));
            TVector<TShardIdx> candidates;
            TString reason;
            bool byLoad = false;
            UNIT_ASSERT_C(table->CheckCanMergePartitions(shard->SplitSettings,
                shard->SplitSettings.GetForceShardSplitSettings(), shardIdx, TTabletId(tabletId),
                candidates, nullptr, Runtime.GetCurrentTime(), reason, byLoad),
                reason << "; policy: " << table->PartitionConfig().DebugString());
            return true;
        });
    }

    void DeferPartitioning(const TString& name, bool wantsSplit) {
        const auto tableId = TableId(name);
        const auto tabletId = Shards(name).front();
        Runtime.RunCall([&] {
            auto* shard = SchemeShard();
            auto table = shard->Tables.at(tableId);
            const auto shardIdx = shard->TabletIdToShardIdx.at(TTabletId(tabletId));
            const auto reason = TPartitionSplitMergeState::EDeferralReason::InFlightLimit;
            const auto now = Runtime.GetCurrentTime();
            // Model an existing candidate deferred while the split slot was busy,
            // using the same bookkeeping entry points as periodic stats.
            if (wantsSplit) {
                shard->RecordSplitDemand(tableId, *table, shardIdx, true, now);
                shard->RecordSplitDeferral(tableId, *table, shardIdx, reason, now, true);
            } else {
                shard->RecordMergeDemand(tableId, *table, shardIdx, false, now);
                shard->RecordMergeDeferral(tableId, *table, shardIdx, reason, now, true);
            }
            return true;
        });
    }
};

void CheckFreezePausesAutomaticSplit(bool byLoad, ui32 followerId) {
    TPartitioningFreezeEnv env;
    env.CreatePartitioningTable();
    if (followerId) {
        env.SendStats(100);
    }
    auto sendStats = [&] {
        env.SendStats(byLoad ? 100 : 2048, byLoad ? 1000000 : 0, followerId);
        UNIT_ASSERT(env.StatsRequests.empty());
    };

    TBlockEvents<TEvDataShard::TEvProposeTransaction> creation(env.Runtime);
    const auto createTx = ++env.TxId;
    TestCreateTable(env.Runtime, createTx, env.Root, R"(
        Name: "Pending"
        Columns { Name: "key" Type: "Uint32" }
        KeyColumnNames: ["key"]
    )");
    env.Runtime.WaitFor("accepted schema work before freeze", [&] { return !creation.empty(); });
    env.CheckPending();
    UNIT_ASSERT(!env.SchemeShard()->DatabaseReadOnlyStates.at(TPathId(env.Owner, env.PathId)).GetParticipantsFixed());
    sendStats();
    creation.Stop().Unblock();
    env.Env.TestWaitNotification(env.Runtime, createTx);

    TBlockEvents<TEvDataShard::TEvDatabaseReadOnlyResult> fence(env.Runtime, [](const auto& ev) {
        return ev->Get()->Record.GetStage() == TStage::FENCE_WRITES;
    });
    env.CheckPending();
    env.Runtime.WaitFor("pending freeze fence", [&] { return !fence.empty(); });
    sendStats();
    fence.Stop().Unblock();
    env.Wait(1, true);
    sendStats();

    TBlockEvents<TEvDataShard::TEvSchemaChanged> open(env.Runtime);
    TBlockEvents<TEvDataShard::TEvProposeTransactionAttachResult> openProofs(env.Runtime);
    env.CheckPending(2, false);
    env.Runtime.WaitFor("pending thaw acknowledgement", [&] { return !open.empty(); });
    sendStats();
    open.Stop().Unblock();
    openProofs.Stop().Unblock();
    env.Wait(2, false);

    env.SendStats(byLoad ? 100 : 2048, byLoad ? 1000000 : 0, followerId);
    env.Runtime.WaitFor("automatic split statistics requested after thaw", [&] {
        return !env.StatsRequests.empty();
    });
    UNIT_ASSERT_VALUES_EQUAL(env.StatsRequests.front()->Get()->Record.GetCollectKeySample(), byLoad);
}

void CheckFreezePausesDeferredPartitioning(bool wantsSplit) {
    TPartitioningFreezeEnv env(true);
    env.CreatePartitioningTable("Table", wantsSplit ? 1 : 2);
    const auto tableId = env.TableId();
    TBlockEvents<TEvPrivate::TEvRevisitSplitMerge> revisit(env.Runtime);
    env.DeferPartitioning("Table", wantsSplit);
    env.Runtime.WaitFor("partitioning candidate awaiting its turn", [&] { return !revisit.empty(); });
    env.Wait(1, true);
    env.SendStats(wantsSplit ? 2048 : 100);
    if (!wantsSplit) {
        env.SendStats(100, 0, 0, 1);
        env.CheckMergeCandidate();
    }
    UNIT_ASSERT(env.StatsRequests.empty());
    const auto cachedTxIds = env.SchemeShard()->CachedTxIds;
    UNIT_ASSERT(!cachedTxIds.empty());

    revisit.Unblock();
    env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
    UNIT_ASSERT(env.StatsRequests.empty());
    UNIT_ASSERT(env.SchemeShard()->CachedTxIds == cachedTxIds);
    const auto& state = env.SchemeShard()->Tables.at(tableId)->GetTableSplitMergeState();
    UNIT_ASSERT(state.QueuedForRevisit);
    UNIT_ASSERT_VALUES_EQUAL(state.DeferredShards.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(env.SchemeShard()->SplitMergeRevisitQueue.size(), 1);
    UNIT_ASSERT(revisit.empty());

    // Only successful thaw may wake the queue. No new periodic stats are sent.
    TBlockEvents<TEvDataShard::TEvSchemaChanged> open(env.Runtime);
    TBlockEvents<TEvDataShard::TEvProposeTransactionAttachResult> openProofs(env.Runtime);
    env.CheckPending(2, false);
    env.Runtime.WaitFor("pending thaw with a deferred candidate", [&] { return !open.empty(); });
    UNIT_ASSERT(revisit.empty());
    open.Stop().Unblock();
    openProofs.Stop().Unblock();
    env.Wait(2, false);
    env.Runtime.WaitFor("deferred partitioning woken by successful thaw", [&] { return !revisit.empty(); });
    revisit.Stop().Unblock();
    if (wantsSplit) {
        env.Runtime.WaitFor("deferred split statistics requested after thaw", [&] {
            return !env.StatsRequests.empty();
        });
    } else {
        env.Runtime.WaitFor("deferred merge completed after thaw", [&] {
            return env.SchemeShard()->Tables.at(tableId)->GetPartitions().size() == 1;
        });
    }
}

// Identify the commit containing this record's actual erase, rather than an
// unrelated DataShard commit or the earlier TEvRemoveRecords notification.
bool RemovesChangeRecord(const TEvTablet::TEvCommit& commit, ui32 changeRecordsTableId, ui64 order) {
    if (commit.IsSnapshot || commit.EmbeddedLogBody.empty()) {
        return false;
    }
    const auto redo = NPageCollection::TSlicer::Lz4()->Decode(commit.EmbeddedLogBody);
    NTable::NRedo::TReader reader({redo.data(), redo.size()});
    while (const auto chunk = reader.Next()) {
        const auto* label = reinterpret_cast<const NTable::NRedo::TChunk*>(chunk.data());
        if (label->Event != NTable::NRedo::ERedo::Update && label->Event != NTable::NRedo::ERedo::UpdateV) {
            continue;
        }
        UNIT_ASSERT(chunk.size() >= sizeof(NTable::NRedo::TEvUpdate));
        const auto* update = reinterpret_cast<const NTable::NRedo::TEvUpdate*>(chunk.data());
        if (update->Table != changeRecordsTableId
            || update->Rop != NTable::ERowOp::Erase)
        {
            continue;
        }
        UNIT_ASSERT_VALUES_EQUAL(update->Keys, 1);
        size_t keyOffset = sizeof(*update);
        if (label->Event == NTable::NRedo::ERedo::UpdateV) {
            keyOffset += sizeof(NTable::NRedo::TEvUpdateV);
        }
        UNIT_ASSERT(chunk.size() >= keyOffset + sizeof(NTable::NRedo::TValue));
        const auto* key = reinterpret_cast<const NTable::NRedo::TValue*>(chunk.data() + keyOffset);
        UNIT_ASSERT_VALUES_EQUAL(ui32(key->TypeId), ui32(NScheme::NTypeIds::Uint64));
        UNIT_ASSERT_VALUES_EQUAL(key->Size, sizeof(ui64));
        keyOffset += sizeof(*key);
        UNIT_ASSERT(chunk.size() >= keyOffset + sizeof(ui64));
        ui64 removedOrder;
        std::memcpy(&removedOrder, chunk.data() + keyOffset, sizeof(removedOrder));
        if (removedOrder == order) {
            return true;
        }
    }
    return false;
}

void CheckGlobalBarrier(TStage::EStage heldStage) {
    TFreezeEnv env;
    TestCreateIndexedTable(env.Runtime, ++env.TxId, env.Root, R"(
        TableDescription {
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 2
        }
        IndexDescription {
            Name: "ByValue"
            KeyColumnNames: ["value"]
            Type: EIndexTypeGlobalAsync
        }
    )");
    env.Env.TestWaitNotification(env.Runtime, env.TxId);
    auto shards = env.Shards();
    const auto indexShards = env.Shards("Table/ByValue/indexImplTable", true);
    shards.insert(shards.end(), indexShards.begin(), indexShards.end());
    UNIT_ASSERT(shards.size() >= 3);

    bool advanced = false;
    THashSet<ui64> participants;
    auto requests = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseReadOnly>([&](auto& ev) {
        const auto& request = ev->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(request.GetSchemeShardId(), env.Owner);
        UNIT_ASSERT_VALUES_EQUAL(request.GetDomainOwnerId(), env.Owner);
        UNIT_ASSERT_VALUES_EQUAL(request.GetDomainLocalPathId(), env.PathId);
        advanced |= request.GetStage() > heldStage;
    });
    auto replies = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseReadOnlyResult>([&](auto& ev) {
        participants.insert(ev->Get()->Record.GetTabletId());
    });
    TBlockEvents<TEvDataShard::TEvDatabaseReadOnlyResult> held(env.Runtime, [&](const auto& ev) {
        return ev->Get()->Record.GetStage() == heldStage && ev->Get()->Record.GetTabletId() == shards.front();
    });
    env.CheckPending();
    env.Runtime.WaitFor("held participant acknowledgement", [&] { return !held.empty(); });
    env.Runtime.SimulateSleep(TDuration::Seconds(2));
    env.CheckPending();
    UNIT_ASSERT(!advanced);
    env.CheckSchemaBlocked();
    held.Stop().Unblock();
    env.Wait(1, true);
    for (const auto shard : shards) {
        UNIT_ASSERT_C(participants.contains(shard), "Missing participant " << shard);
    }
    UNIT_ASSERT(advanced);
    env.Wait(2, false);
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(SchemeShardDatabaseReadOnly) {

    Y_UNIT_TEST(ReadOnlyAllTablesAndRestoreReadWrite) {
        TFreezeEnv env;
        env.CreateTable("Table", 2);
        env.CreateTable("Other");
        env.Write();
        env.Write("Other");
        env.Wait(1, true);
        env.Write("Table", false, 2);
        env.Write("Table", false, 2147483648u, 1);
        env.Write("Other", false, 2);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(env.Runtime, "/MyRoot/Table"), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(env.Runtime, "/MyRoot/Other"), 1);
        env.CheckSchemaBlocked();
        TestDropTable(env.Runtime, ++env.TxId, env.Root, "Table", {{NKikimrScheme::StatusPreconditionFailed}});
        env.Wait(2, false);
        env.AdvancePlanStep();
        env.AdvancePlanStep("Other");
        env.Write("Table", true, 2);
        env.Write("Other", true, 2);
        env.CheckSchemaAvailable();
        UNIT_ASSERT_VALUES_EQUAL(CountRows(env.Runtime, "/MyRoot/Table"), 2);
    }

    Y_UNIT_TEST(TtlSchedulingPausesUntilThaw) {
        TFreezeEnv env;
        TestCreateTable(env.Runtime, ++env.TxId, env.Root, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "ts" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings { Enabled { ColumnName: "ts" } }
        )");
        env.Env.TestWaitNotification(env.Runtime, env.TxId);

        ui32 requests = 0;
        ui32 completed = 0;
        ui32 ticks = 0;
        auto eraseRequests = env.Runtime.AddObserver<TEvDataShard::TEvConditionalEraseRowsRequest>([&](auto&) {
            ++requests;
        });
        auto eraseReplies = env.Runtime.AddObserver<TEvDataShard::TEvConditionalEraseRowsResponse>([&](auto& ev) {
            if (ev->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvConditionalEraseRowsResponse::OK) {
                ++completed;
            }
        });
        auto timer = env.Runtime.AddObserver<NSchemeShard::TEvPrivate::TEvRunConditionalErase>([&](auto&) {
            ++ticks;
        });
        env.Runtime.AdvanceCurrentTime(TDuration::Hours(1));
        env.Runtime.WaitFor("initial TTL round completed", [&] { return completed != 0; });

        env.Wait(1, true);
        const auto frozenRequests = requests;
        const auto frozenTicks = ticks;
        env.Runtime.AdvanceCurrentTime(TDuration::Hours(1));
        env.Runtime.SimulateSleep(TDuration::Seconds(2));
        UNIT_ASSERT_C(ticks > frozenTicks, "TTL timer must run while the database is frozen");
        UNIT_ASSERT_VALUES_EQUAL(requests, frozenRequests);

        env.Wait(2, false);
        const auto previousCompleted = completed;
        env.Runtime.AdvanceCurrentTime(TDuration::Hours(1));
        env.Runtime.WaitFor("TTL round after thaw completed", [&] { return completed > previousCompleted; });
        UNIT_ASSERT(requests > frozenRequests);
    }





    Y_UNIT_TEST(AlreadyAcceptedSchemaWorkFinishesBeforeFixingParticipants) {
        TFreezeEnv env;
        env.CreateTable();
        ui32 shardRequests = 0;
        auto observer = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseReadOnly>([&](auto&) { ++shardRequests; });
        TBlockEvents<TEvDataShard::TEvProposeTransaction> creation(env.Runtime);
        TestCreateTable(env.Runtime, ++env.TxId, env.Root, R"(
            Name: "NewTable"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        const auto createTx = env.TxId;
        env.Runtime.WaitFor("accepted table creation at DataShard", [&] { return !creation.empty(); });
        env.CheckPending();
        UNIT_ASSERT_VALUES_EQUAL(shardRequests, 0);
        const auto pending = env.Request(1, true);
        UNIT_ASSERT(!pending.GetReady());
        UNIT_ASSERT_STRING_CONTAINS(pending.GetIssue(), "Waiting for previously accepted schema operations");
        env.CheckSchemaBlocked();
        creation.Stop().Unblock();
        env.Env.TestWaitNotification(env.Runtime, createTx);
        env.Wait(1, true);
        env.Write("NewTable", false);
        env.Wait(2, false);
        env.Write("NewTable");
    }

    Y_UNIT_TEST(ReadOnlyWaitsForEarlierCdcRemovalCleanup) {
        TFreezeEnv env;
        env.CreateTable();
        env.CreateStream();
        const auto shard = env.Shards().front();
        const auto shardActor = ResolveTablet(env.Runtime, shard);
        const TPathId streamId(env.Owner, DescribePath(env.Runtime, env.Path("Table/Stream")).GetPathId());
        // Resolve the local table ID without depending on DataShard's private schema.
        NTabletFlatScheme::TSchemeChanges localSchema;
        TString schemaError;
        const auto schemaStatus = LocalSchemeTx(env.Runtime, shard, "", true, localSchema, schemaError);
        UNIT_ASSERT_VALUES_EQUAL_C(ui32(schemaStatus), ui32(NKikimrProto::OK), schemaError);
        TMaybe<ui32> changeRecordsTableId;
        for (const auto& delta : localSchema.GetDelta()) {
            if (delta.GetDeltaType() == NTabletFlatScheme::TAlterRecord::AddTable
                && delta.GetTableName() == "ChangeRecords")
            {
                changeRecordsTableId = delta.GetTableId();
                break;
            }
        }
        UNIT_ASSERT_C(changeRecordsTableId, localSchema.ShortDebugString());
        TMaybe<ui64> recordOrder;
        auto records = env.Runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords>([&](auto& ev) {
            if (ev->Sender == shardActor && !recordOrder) {
                for (const auto& record : ev->Get()->Records) {
                    if (record.PathId == streamId) {
                        recordOrder = record.Order;
                        break;
                    }
                }
            }
        });
        // Hold the write itself: an ACK delay would still allow the topic to
        // persist the row and would not reproduce discarded, undelivered data.
        TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
        TBlockEvents<NChangeExchange::TEvChangeExchange::TEvRemoveRecords> cleanup(env.Runtime, [&](const auto& ev) {
            if (ev->GetRecipientRewrite() == shardActor && recordOrder) {
                for (const auto order : ev->Get()->Records) {
                    if (order == *recordOrder) {
                        return true;
                    }
                }
            }
            return false;
        });
        env.Write();
        env.Runtime.WaitFor("CDC write before reaching the topic", [&] {
            return recordOrder && !delivery.empty();
        }, TDuration::Seconds(10));
        const auto queued = ReadSystemTable(env.Runtime, shard, "ChangeRecords", {"Order"}, {"Order"});
        const auto queuedRows = NClient::TValue::Create(queued)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(queuedRows.Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ui64(queuedRows[0]["Order"]), *recordOrder);

        TestDropCdcStream(env.Runtime, ++env.TxId, env.Root, R"(
            TableName: "Table" StreamName: "Stream"
        )");
        const auto dropTx = env.TxId;
        env.Runtime.WaitFor("discard cleanup for the removed CDC stream", [&] {
            return !cleanup.empty();
        }, TDuration::Seconds(10));
        // Allow the accepted DDL to advance independently of its blocked
        // asynchronous cleanup. Do not assume DDL completion implies cleanup.
        env.Runtime.SimulateSleep(TDuration::Seconds(2));

        TMaybe<std::pair<ui32, ui32>> cleanupCommit;
        auto commits = env.Runtime.AddObserver<TEvTablet::TEvCommit>([&](auto& ev) {
            const auto& commit = *ev->Get();
            if (commit.TabletID == shard && RemovesChangeRecord(commit, *changeRecordsTableId, *recordOrder)) {
                UNIT_ASSERT(!cleanupCommit);
                cleanupCommit = std::make_pair(commit.Generation, commit.Step);
            }
        });
        auto isCleanupCommit = [&](const TEvTablet::TEvCommitResult& result) {
            return result.TabletID == shard && cleanupCommit
                && cleanupCommit->first == result.Generation && cleanupCommit->second == result.Step;
        };
        TBlockEvents<TEvTablet::TEvCommitResult> commitAck(env.Runtime, [&](const auto& ev) {
            return isCleanupCommit(*ev->Get());
        });
        bool cleanupCommitted = false;
        bool fenceInstalled = false;
        // Register after the blocker: a held ACK must not count as committed
        // from the executor's perspective until it is actually released.
        auto committed = env.Runtime.AddObserver<TEvTablet::TEvCommitResult>([&](auto& ev) {
            if (isCleanupCommit(*ev->Get())) {
                UNIT_ASSERT_VALUES_EQUAL(ui32(ev->Get()->Status), ui32(NKikimrProto::OK));
                cleanupCommitted = true;
            }
        });
        auto replies = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseReadOnlyResult>([&](auto& ev) {
            const auto& result = ev->Get()->Record;
            if (result.GetTabletId() == shard && result.GetVersion() == 1 && result.GetStage() == TStage::FENCE_WRITES
                && result.GetStatus() == Ydb::StatusIds::SUCCESS && result.GetReady())
            {
                fenceInstalled = true;
            }
        });
        env.CheckPending();
        // A removed stream has no delivery obligation. Its queued records do
        // not prevent installing the write fence, but still need cleanup.
        env.Runtime.WaitFor("write fence while CDC removal cleanup is blocked", [&] {
            return fenceInstalled;
        }, TDuration::Seconds(10));
        env.Runtime.SimulateSleep(TDuration::Seconds(2));
        env.CheckPending();
        env.CheckSchemaBlocked();
        env.Write("Table", false, 2);
        UNIT_ASSERT(!cleanupCommit);
        UNIT_ASSERT(!cleanupCommitted);

        cleanup.Stop().Unblock();
        env.Runtime.WaitFor("cleanup commit awaiting its durable acknowledgement", [&] {
            return !commitAck.empty();
        }, TDuration::Seconds(10));
        // The change record is already erased in Execute(), but cleanup has
        // not completed. An empty queue must not complete the overall freeze.
        env.Runtime.SimulateSleep(TDuration::Seconds(2));
        env.CheckPending();
        UNIT_ASSERT(!cleanupCommitted);
        UNIT_ASSERT(fenceInstalled);

        commitAck.Stop().Unblock();
        env.Runtime.WaitFor("cleanup commit acknowledged to DataShard", [&] {
            return cleanupCommitted;
        }, TDuration::Seconds(10));
        env.Env.TestWaitNotification(env.Runtime, dropTx);
        env.Wait(1, true);
        const auto removed = ReadSystemTable(env.Runtime, shard, "ChangeRecords", {"Order"}, {"Order"});
        UNIT_ASSERT_VALUES_EQUAL(NClient::TValue::Create(removed)["Result"]["List"].Size(), 0);
        // Keep the old write blocked: delivery to the intentionally deleted
        // destination is outside this freeze boundary and is not required.
        UNIT_ASSERT(!delivery.empty());
        delivery.Stop();
        env.Write("Table", false, 2);
        env.Wait(2, false);
        env.AdvancePlanStep();
        env.Write("Table", true, 2);
    }

    Y_UNIT_TEST(AlreadyRunningExportFinishesBeforeReadOnly) {
        const auto port = NTesting::GetFreePort();
        using NWrappers::NTestHelpers::TS3Mock;
        TS3Mock s3(TS3Mock::TSettings{port});
        UNIT_ASSERT_C(s3.Start(), s3.GetError());

        TFreezeEnv env;
        env.Runtime.GetAppData().FeatureFlags.SetEnableExportAutoDropping(true);
        env.CreateTable();
        env.Write();
        auto exportRequest = [&](const TString& prefix) {
            return Sprintf(R"(
                ExportToS3Settings {
                    endpoint: "localhost:%u"
                    scheme: HTTP
                    items { source_path: "/MyRoot/Table" destination_prefix: "%s" }
                }
            )", ui32(port), prefix.c_str());
        };
        ui64 copyTxId = 0;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> copyTables(env.Runtime, [&](const auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                if (tx.GetInternal() && tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpCreateConsistentCopyTables) {
                    copyTxId = ev->Get()->Record.GetTxId();
                    return true;
                }
            }
            return false;
        });
        const auto exportId = ++env.TxId;
        TestExport(env.Runtime, env.Owner, exportId, env.Root, exportRequest("before-freeze"));
        env.Runtime.WaitFor("accepted export between directory creation and table copying", [&] {
            return !copyTables.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT(copyTxId);
        UNIT_ASSERT_VALUES_EQUAL(copyTables.size(), 1);
        const auto exportDirectory = env.Path(Sprintf("export-%lu", exportId));
        TestDescribeResult(DescribePath(env.Runtime, env.Owner, exportDirectory), {NLs::PathExist});
        const auto running = TestGetExport(env.Runtime, env.Owner, exportId, env.Root);
        UNIT_ASSERT_VALUES_EQUAL(running.GetResponse().GetEntry().GetProgress(),
            Ydb::Export::ExportProgress::PROGRESS_PREPARING);
        // The directory's schema transaction can finish while the next request
        // stays in transit. The export itself must keep schema draining active.
        env.Runtime.SimulateSleep(TDuration::Seconds(2));

        ui32 fenceRequests = 0;
        auto fences = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseReadOnly>([&](auto& ev) {
            const auto& request = ev->Get()->Record;
            if (request.GetVersion() == 1 && request.GetStage() == TStage::FENCE_WRITES) {
                ++fenceRequests;
            }
        });
        const auto started = env.Request(1, true);
        UNIT_ASSERT_VALUES_EQUAL_C(started.GetStatus(), ui32(Ydb::StatusIds::SUCCESS), started.ShortDebugString());
        env.Runtime.SimulateSleep(TDuration::Seconds(2));
        const auto pending = env.Request(1, true);
        UNIT_ASSERT_VALUES_EQUAL_C(pending.GetStatus(), ui32(Ydb::StatusIds::SUCCESS), pending.ShortDebugString());
        UNIT_ASSERT_C(!pending.GetReady(),
            "Freeze completed while an accepted export was waiting to copy tables: " << pending.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(fenceRequests, 0,
            "Freeze must wait for the accepted export before fixing DataShard participants");
        env.CheckSchemaBlocked();
        TestExport(env.Runtime, env.Owner, ++env.TxId, env.Root, exportRequest("rejected-during-drain"), "", "",
            Ydb::StatusIds::PRECONDITION_FAILED);

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> exportSteps(env.Runtime, [&](const auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                if (tx.GetInternal() && tx.GetWorkingDir() == exportDirectory
                    && (tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpBackup
                        || tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpDropTable))
                {
                    return true;
                }
            }
            return false;
        });
        TMaybe<NKikimrScheme::TEvModifySchemeTransactionResult> copyResult;
        auto replies = env.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransactionResult>([&](auto& ev) {
            if (ev->Get()->Record.GetTxId() == copyTxId) {
                copyResult = ev->Get()->Record;
            }
        });
        copyTables.Stop().Unblock();
        env.Runtime.WaitFor("accepted export's table-copy proposal", [&] {
            return bool(copyResult);
        }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL_C(copyResult->GetStatus(), NKikimrScheme::StatusAccepted, copyResult->ShortDebugString());
        for (const auto step : {NKikimrSchemeOp::EOperationType::ESchemeOpBackup,
            NKikimrSchemeOp::EOperationType::ESchemeOpDropTable})
        {
            env.Runtime.WaitFor("accepted export awaiting its next internal schema step", [&] {
                return !exportSteps.empty();
            }, TDuration::Seconds(30));
            const auto& request = exportSteps.front()->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL_C(ui32(request.GetTransaction(0).GetOperationType()), ui32(step), request.ShortDebugString());
            env.CheckPending();
            UNIT_ASSERT_VALUES_EQUAL_C(fenceRequests, 0,
                "Freeze must wait for export data transfer and auto cleanup");
            exportSteps.Unblock(1);
        }
        exportSteps.Stop();
        env.Env.TestWaitNotification(env.Runtime, exportId, env.Owner);
        const auto exported = TestGetExport(env.Runtime, env.Owner, exportId, env.Root);
        UNIT_ASSERT_VALUES_EQUAL(exported.GetResponse().GetEntry().GetProgress(),
            Ydb::Export::ExportProgress::PROGRESS_DONE);
        UNIT_ASSERT(s3.GetData().contains("/before-freeze/scheme.pb"));
        UNIT_ASSERT(s3.GetData().contains("/before-freeze/data_00.csv"));
        TestDescribeResult(DescribePath(env.Runtime, env.Owner, exportDirectory), {NLs::PathNotExist});

        env.Wait(1, true);
        UNIT_ASSERT(fenceRequests);
        TestExport(env.Runtime, env.Owner, ++env.TxId, env.Root, exportRequest("rejected-while-frozen"), "", "",
            Ydb::StatusIds::PRECONDITION_FAILED);
        env.Write("Table", false, 2);
        env.Wait(2, false);
        env.AdvancePlanStep();
        env.Write("Table", true, 2);
        const auto nextExportId = ++env.TxId;
        TestExport(env.Runtime, env.Owner, nextExportId, env.Root, exportRequest("after-thaw"));
        env.Env.TestWaitNotification(env.Runtime, nextExportId, env.Owner);
        TestGetExport(env.Runtime, env.Owner, nextExportId, env.Root);
        UNIT_ASSERT(s3.GetData().contains("/after-thaw/data_00.csv"));
    }

    Y_UNIT_TEST(AlreadyRunningImportBuildsIndexesBeforeReadOnly) {
        const auto port = NTesting::GetFreePort();
        using NWrappers::NTestHelpers::TS3Mock;
        const THashMap<TString, TString> backup = {
            {"/metadata.json", R"({"version": 0})"},
            {"/scheme.pb", R"(
                columns {
                    name: "key"
                    type { optional_type { item { type_id: UINT32 } } }
                }
                columns {
                    name: "value"
                    type { optional_type { item { type_id: UTF8 } } }
                }
                primary_key: "key"
                indexes {
                    name: "ByValue"
                    index_columns: "value"
                    global_index {}
                }
            )"},
            {"/data_00.csv", "1,\"value\"\n"},
        };
        TS3Mock s3(backup, TS3Mock::TSettings(port));
        UNIT_ASSERT_C(s3.Start(), s3.GetError());

        TFreezeEnv env;
        env.Runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(false);
        ui64 buildTxId = 0;
        TBlockEvents<TEvIndexBuilder::TEvCreateRequest> buildIndex(env.Runtime, [&](const auto& ev) {
            const auto& request = ev->Get()->Record;
            if (request.GetInternal() && request.GetSettings().source_path() == env.Path("Imported")
                && (!buildTxId || request.GetTxId() == buildTxId))
            {
                UNIT_ASSERT_VALUES_EQUAL(request.GetDatabaseName(), env.Root);
                UNIT_ASSERT_VALUES_EQUAL(request.GetSettings().index().name(), "ByValue");
                buildTxId = request.GetTxId();
                return true;
            }
            return false;
        });
        const auto importId = ++env.TxId;
        TestImport(env.Runtime, env.Owner, importId, env.Root, Sprintf(R"(
            ImportFromS3Settings {
                endpoint: "localhost:%u"
                scheme: HTTP
                no_acl: true
                items {
                    source_prefix: ""
                    destination_path: "/MyRoot/Imported"
                }
            }
        )", ui32(port)));
        env.Runtime.WaitFor("accepted import requesting its index build", [&] {
            return !buildIndex.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT(buildTxId);
        UNIT_ASSERT_VALUES_EQUAL(buildIndex.size(), 1);
        const auto pendingImport = TestGetImport(env.Runtime, env.Owner, importId, env.Root);
        UNIT_ASSERT_VALUES_EQUAL(pendingImport.GetResponse().GetEntry().GetProgress(),
            Ydb::Import::ImportProgress::PROGRESS_BUILD_INDEXES);

        ui32 fenceRequests = 0;
        auto fences = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseReadOnly>([&](auto& ev) {
            const auto& request = ev->Get()->Record;
            if (request.GetVersion() == 1 && request.GetStage() == TStage::FENCE_WRITES) {
                ++fenceRequests;
            }
        });
        THashSet<ui64> participants;
        auto freezeReplies = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseReadOnlyResult>([&](auto& ev) {
            const auto& result = ev->Get()->Record;
            if (result.GetVersion() == 1 && result.GetStage() == TStage::FENCE_WRITES
                && result.GetStatus() == Ydb::StatusIds::SUCCESS && result.GetReady())
            {
                participants.insert(result.GetTabletId());
            }
        });
        env.CheckPending();
        env.Runtime.SimulateSleep(TDuration::Seconds(2));
        env.CheckPending();
        env.CheckSchemaBlocked();
        UNIT_ASSERT_VALUES_EQUAL_C(fenceRequests, 0, "Freeze must wait for the accepted import before fencing DataShards");
        // New client builds stay forbidden while the accepted import drains.
        TestBuildIndex(env.Runtime, ++env.TxId, env.Owner, env.Root, env.Path("Imported"), "NewIndex", {"value"},
            Ydb::StatusIds::PRECONDITION_FAILED);
        const auto importBuildRequest = buildIndex.front()->Get()->Record;
        auto checkUnrelatedInternalBuildBlocked = [&] {
            auto request = MakeHolder<TEvIndexBuilder::TEvCreateRequest>();
            request->Record.CopyFrom(importBuildRequest);
            request->Record.SetTxId(++env.TxId);
            request->Record.ClearOperationParams();
            request->Record.MutableSettings()->mutable_index()->set_name("UnrelatedIndex");
            const auto sender = env.Runtime.AllocateEdgeActor();
            ForwardToTablet(env.Runtime, env.Owner, sender, request.Release());
            const auto response = env.Runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED,
                response->Get()->Record.ShortDebugString());
        };
        checkUnrelatedInternalBuildBlocked();

        TMaybe<NKikimrIndexBuilder::TEvCreateResponse> buildResult;
        auto replies = env.Runtime.AddObserver<TEvIndexBuilder::TEvCreateResponse>([&](auto& ev) {
            if (ev->Get()->Record.GetTxId() == buildTxId) {
                buildResult = ev->Get()->Record;
            }
        });
        buildIndex.Stop().Unblock();
        env.Runtime.WaitFor("index build response for the accepted import", [&] {
            return bool(buildResult);
        }, TDuration::Seconds(10));
        env.Env.TestWaitNotification(env.Runtime, importId, env.Owner);
        const auto imported = TestGetImport(env.Runtime, env.Owner, importId, env.Root,
            TVector<Ydb::StatusIds::StatusCode>{Ydb::StatusIds::SUCCESS, Ydb::StatusIds::CANCELLED});
        const auto& entry = imported.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL_C(ui32(buildResult->GetStatus()), ui32(Ydb::StatusIds::SUCCESS),
            TStringBuilder() << "Index build continuing an accepted import was rejected during freeze: "
                << buildResult->ShortDebugString() << "; import: " << entry.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(ui32(entry.GetStatus()), ui32(Ydb::StatusIds::SUCCESS), entry.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Import::ImportProgress::PROGRESS_DONE);

        env.Wait(1, true);
        checkUnrelatedInternalBuildBlocked();
        for (const auto shard : env.Shards("Imported")) {
            UNIT_ASSERT_C(participants.contains(shard), "Imported table was not fenced: " << shard);
        }
        for (const auto shard : env.Shards("Imported/ByValue/indexImplTable", true)) {
            UNIT_ASSERT_C(participants.contains(shard), "Imported index was not fenced: " << shard);
        }
        env.Write("Imported", false, 2);
        env.Wait(2, false);
        env.AdvancePlanStep("Imported");
        env.Write("Imported", true, 2);
    }

    Y_UNIT_TEST(AlreadyRunningIndexBuildFinishesBeforeReadOnly) {
        TFreezeEnv env;
        env.CreateTable();
        env.Write();
        TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> scan(env.Runtime);
        const auto buildTx = ++env.TxId;
        TestBuildIndex(env.Runtime, buildTx, env.Owner, env.Root, env.Path("Table"), "ByValue", {"value"});
        env.Runtime.WaitFor("index build progress", [&] { return !scan.empty(); });
        env.CheckPending();
        env.CheckSchemaBlocked();
        scan.Stop().Unblock();
        env.Env.TestWaitNotification(env.Runtime, buildTx);
        env.Wait(1, true);
        UNIT_ASSERT(!env.Shards("Table/ByValue/indexImplTable", true).empty());
        env.Write("Table", false, 2);
        env.Wait(2, false);
        env.Write("Table", true, 2);
    }

    Y_UNIT_TEST(AlreadyRunningSplitMakesSuccessorsReadOnlyAndExcludesRetiredSource) {
        TFreezeEnv env;
        env.CreateTable();
        env.CreateStream();
        TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
        env.Write();
        env.Runtime.WaitFor("CDC delivery before split", [&] { return !delivery.empty(); });
        const auto source = env.Shards().front();
        TBlockEvents<TEvDataShard::TEvInitSplitMergeDestination> split(env.Runtime);
        const auto splitTx = ++env.TxId;
        TestSplitTable(env.Runtime, splitTx, env.Path("Table"), Sprintf(R"(
            SourceTabletId: %lu
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 100 } } } }
        )", source));
        env.Runtime.WaitFor("accepted split proposal", [&] { return !split.empty(); });
        THashSet<ui64> participants;
        auto observer = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseReadOnlyResult>([&](auto& ev) {
            participants.insert(ev->Get()->Record.GetTabletId());
        });
        env.CheckPending();
        UNIT_ASSERT(participants.empty());
        split.Stop().Unblock();
        env.Runtime.SimulateSleep(TDuration::Seconds(2));
        env.CheckPending();
        UNIT_ASSERT_C(participants.empty(), "Split must drain its source CDC before fixing freeze participants");
        delivery.Stop().Unblock();
        env.Env.TestWaitNotification(env.Runtime, splitTx);
        const auto successors = env.Shards();
        UNIT_ASSERT_VALUES_EQUAL(successors.size(), 2);
        env.Wait(1, true);
        UNIT_ASSERT(!participants.contains(source));
        for (const auto shard : successors) {
            UNIT_ASSERT(participants.contains(shard));
        }
        env.Write("Table", false, 1, 0);
        env.Write("Table", false, 101, 1);
        env.Wait(2, false);
        env.AdvancePlanStep();
        env.Write("Table", true, 1, 0);
        env.Write("Table", true, 101, 1);
    }

    Y_UNIT_TEST(AutomaticSplitBySizePausesUntilThaw) {
        CheckFreezePausesAutomaticSplit(false, 0);
    }

    Y_UNIT_TEST(AutomaticSplitByLeaderLoadPausesUntilThaw) {
        CheckFreezePausesAutomaticSplit(true, 0);
    }

    Y_UNIT_TEST(AutomaticSplitByFollowerLoadPausesUntilThaw) {
        CheckFreezePausesAutomaticSplit(true, 1);
    }

    Y_UNIT_TEST(AutomaticMergePausesUntilThaw) {
        TPartitioningFreezeEnv env;
        env.CreatePartitioningTable("Table", 2);
        const auto tableId = env.TableId();
        env.Wait(1, true);
        const auto cachedTxIds = env.SchemeShard()->CachedTxIds;
        UNIT_ASSERT(!cachedTxIds.empty());
        env.SendStats(100);
        env.SendStats(100, 0, 0, 1);
        env.CheckMergeCandidate();
        // The final split/merge guard already prevents topology changes. Check
        // that no internal merge proposal was prepared either.
        UNIT_ASSERT(env.SchemeShard()->CachedTxIds == cachedTxIds);
        UNIT_ASSERT(env.StatsRequests.empty());
        UNIT_ASSERT_VALUES_EQUAL(env.Shards().size(), 2);

        env.Wait(2, false);
        env.SendStats(100);
        env.Runtime.WaitFor("automatic merge resumed after thaw", [&] {
            return env.SchemeShard()->Tables.at(tableId)->GetPartitions().size() == 1;
        });
    }

    Y_UNIT_TEST(HistogramRequestedBeforeReadOnlyIsIgnoredUntilReadWrite) {
        TPartitioningFreezeEnv env;
        env.CreatePartitioningTable();
        const auto tableId = env.TableId();
        const auto tabletId = env.Shards().front();
        env.SendStats(2048);
        env.Runtime.WaitFor("histogram requested before freeze", [&] { return !env.StatsRequests.empty(); });

        auto sendHistogram = [&] {
            auto result = MakeHolder<TEvDataShard::TEvGetTableStatsResult>(tabletId, tableId.OwnerId, tableId.LocalPathId);
            result->Record.SetShardState(NKikimrTxDataShard::Ready);
            result->Record.SetFullStatsReady(true);
            auto& stats = *result->Record.MutableTableStats();
            stats.SetDataSize(2048);
            stats.SetSplitProtocolVersion(2);
            stats.SetSplitBySizeSuggestedKey(TSerializedCellVec::Serialize({TCell::Make(ui32(100))}));
            env.Runtime.Send(new IEventHandle(env.SchemeShardActor, env.StatsSender, result.Release()));
        };

        env.Wait(1, true);
        const auto cachedTxIds = env.SchemeShard()->CachedTxIds;
        UNIT_ASSERT(!cachedTxIds.empty());
        sendHistogram();
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(env.SchemeShard()->CachedTxIds == cachedTxIds);
        UNIT_ASSERT_VALUES_EQUAL(env.Shards().size(), 1);

        env.Wait(2, false);
        // Reuse the same valid boundary to prove the response was eligible for
        // splitting and was skipped specifically because of the freeze.
        sendHistogram();
        env.Runtime.WaitFor("histogram can initiate split after thaw", [&] {
            return env.SchemeShard()->Tables.at(tableId)->GetPartitions().size() == 2;
        });
    }

    Y_UNIT_TEST(DeferredSplitPausesAndResumesAfterThaw) {
        CheckFreezePausesDeferredPartitioning(true);
    }

    Y_UNIT_TEST(DeferredMergePausesAndResumesAfterThaw) {
        CheckFreezePausesDeferredPartitioning(false);
    }

    Y_UNIT_TEST(DeferredPartitioningSkipsOnlyFrozenDatabase) {
        TPartitioningFreezeEnv env(true);
        for (const auto name : {"First", "Second"}) {
            TestCreateSubDomain(env.Runtime, ++env.TxId, "/MyRoot", Sprintf(R"(
                Name: "%s" PlanResolution: 50 Coordinators: 1 Mediators: 1 TimeCastBucketsPerMediator: 2
            )", name));
            env.Env.TestWaitNotification(env.Runtime, env.TxId);
            env.Root = TString("/MyRoot/") + name;
            env.CreatePartitioningTable();
        }
        const auto firstId = env.TableId("/MyRoot/First/Table");
        const auto secondId = env.TableId("/MyRoot/Second/Table");
        TBlockEvents<TEvPrivate::TEvRevisitSplitMerge> revisit(env.Runtime);
        env.DeferPartitioning("/MyRoot/First/Table", true);
        env.DeferPartitioning("/MyRoot/Second/Table", true);
        env.Runtime.WaitFor("deferred candidates on shared SchemeShard", [&] { return !revisit.empty(); });

        env.Root = "/MyRoot/First";
        env.PathId = DescribePath(env.Runtime, env.Root).GetPathId();
        env.Wait(1, true);
        env.SendStats(2048);
        UNIT_ASSERT(env.StatsRequests.empty());
        revisit.Stop().Unblock();
        env.Runtime.WaitFor("statistics requested from the unfrozen database", [&] {
            return !env.StatsRequests.empty();
        });
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        for (const auto& request : env.StatsRequests) {
            UNIT_ASSERT_VALUES_EQUAL(request->Get()->Record.GetTableId(), secondId.LocalPathId);
        }
        UNIT_ASSERT(env.SchemeShard()->Tables.at(firstId)->GetTableSplitMergeState().QueuedForRevisit);

        env.Wait(2, false);
        env.Runtime.WaitFor("statistics requested from the thawed database", [&] {
            for (const auto& request : env.StatsRequests) {
                if (request->Get()->Record.GetTableId() == firstId.LocalPathId) {
                    return true;
                }
            }
            return false;
        });
    }

    Y_UNIT_TEST(NewSplitIsRejectedWhileFrozen) {
        TFreezeEnv env;
        env.CreateTable();
        const auto source = env.Shards().front();
        env.Wait(1, true);
        const auto description = Sprintf(R"(
            SourceTabletId: %lu
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 100 } } } }
        )", source);
        TestSplitTable(env.Runtime, ++env.TxId, env.Path("Table"), description,
            {{NKikimrScheme::StatusPreconditionFailed}});
        env.Wait(2, false);
        TestSplitTable(env.Runtime, ++env.TxId, env.Path("Table"), description);
        env.Env.TestWaitNotification(env.Runtime, env.TxId);
        UNIT_ASSERT_VALUES_EQUAL(env.Shards().size(), 2);
    }

    Y_UNIT_TEST(PendingReadOnlyAndCompletedStateSurviveSchemeShardRestart) {
        TFreezeEnv env;
        env.CreateTable();
        THashSet<TActorId> workers;
        auto requests = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseReadOnly>([&](auto& ev) {
            if (ev->Get()->Record.GetStage() == TStage::DRAIN_CDC) {
                workers.insert(ev->Sender);
            }
        });
        TBlockEvents<TEvDataShard::TEvDatabaseReadOnlyResult> held(env.Runtime, [](const auto& ev) {
            return ev->Get()->Record.GetStage() == TStage::DRAIN_CDC;
        });
        env.CheckPending();
        env.Runtime.WaitFor("pending CDC stage", [&] { return !held.empty(); });
        for (ui32 attempt = 0; attempt < 3; ++attempt) {
            env.CheckPending();
        }
        UNIT_ASSERT_VALUES_EQUAL(workers.size(), 1);
        const auto conflict = env.Request(1, false);
        UNIT_ASSERT(conflict.GetReady());
        UNIT_ASSERT_VALUES_EQUAL(conflict.GetStatus(), ui32(Ydb::StatusIds::ABORTED));
        env.CheckPending();
        const auto oldReplies = held.size();
        RebootTablet(env.Runtime, env.Owner, env.Runtime.AllocateEdgeActor());
        env.CheckPending();
        env.Runtime.WaitFor("restarted coordinator CDC stage", [&] { return held.size() > oldReplies; });
        for (ui32 attempt = 0; attempt < 3; ++attempt) {
            env.CheckPending();
        }
        UNIT_ASSERT_VALUES_EQUAL(workers.size(), 2);
        env.CheckSchemaBlocked();
        held.Stop().Unblock();
        env.Wait(1, true);
        RebootTablet(env.Runtime, env.Owner, env.Runtime.AllocateEdgeActor());
        for (ui32 attempt = 0; attempt < 3; ++attempt) {
            const auto completed = env.Request(1, true);
            UNIT_ASSERT(completed.GetReady());
            UNIT_ASSERT_VALUES_EQUAL(completed.GetStatus(), ui32(Ydb::StatusIds::SUCCESS));
        }
        UNIT_ASSERT_VALUES_EQUAL(workers.size(), 2);
        env.CheckSchemaBlocked();
        env.Write("Table", false);
        env.Wait(2, false);
        env.CheckSchemaAvailable();
    }

    Y_UNIT_TEST(PendingReadOnlySurvivesDataShardRestart) {
        TFreezeEnv env;
        env.CreateTable();
        const auto shard = env.Shards().front();
        TBlockEvents<TEvDataShard::TEvDatabaseReadOnly> held(env.Runtime, [](const auto& ev) {
            return ev->Get()->Record.GetStage() == TStage::DRAIN_CDC;
        });
        env.CheckPending();
        env.Runtime.WaitFor("pending CDC request", [&] { return !held.empty(); });
        RebootTablet(env.Runtime, shard, env.Runtime.AllocateEdgeActor());
        env.CheckPending();
        env.Write("Table", false);
        held.Stop().Unblock();
        env.Wait(1, true);
        env.Wait(2, false);
        env.Write();
    }





    Y_UNIT_TEST(FailedReadOnlyKeepsSchemaFencedUntilReadWrite) {
        TFreezeEnv env;
        env.CreateTable();
        auto failure = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseReadOnlyResult>([](auto& ev) {
            if (ev->Get()->Record.GetStage() == TStage::DRAIN_CDC) {
                ev->Get()->Record.SetReady(true);
                ev->Get()->Record.SetStatus(Ydb::StatusIds::PRECONDITION_FAILED);
                ev->Get()->Record.SetIssue("Injected CDC delivery failure");
            }
        });
        env.Wait(1, true, Ydb::StatusIds::PRECONDITION_FAILED);
        env.CheckSchemaBlocked();
        env.Write("Table", false);
        RebootTablet(env.Runtime, env.Owner, env.Runtime.AllocateEdgeActor());
        env.Wait(1, true, Ydb::StatusIds::PRECONDITION_FAILED);
        env.CheckSchemaBlocked();
        failure.Remove();
        env.Wait(2, false);
        env.CheckSchemaAvailable();
        env.Write();
    }

    Y_UNIT_TEST(PendingReadOnlyReportsParticipantsAndPipeDisconnect) {
        TFreezeEnv env;
        env.CreateTable("Table", 2);
        const auto shard = env.Shards().front();
        TActorId worker;
        THashMap<TActorId, THashMap<ui64, TActorId>> connections;
        auto requests = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseReadOnly>([&](auto& ev) {
            worker = ev->Sender;
        });
        auto pipes = env.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](auto& ev) {
            if (ev->Get()->Status == NKikimrProto::OK) {
                connections[ev->GetRecipientRewrite()][ev->Get()->TabletId] = ev->Get()->ClientId;
            }
        });
        TBlockEvents<TEvDataShard::TEvDatabaseReadOnlyResult> held(env.Runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetStage() == TStage::DRAIN_CDC
                && ev->Get()->Record.GetTabletId() == shard;
        });
        env.CheckPending();
        env.Runtime.WaitFor("pending participant", [&] { return !held.empty(); });
        env.Runtime.SimulateSleep(TDuration::Seconds(2));
        auto pending = env.Request(1, true);
        UNIT_ASSERT(!pending.GetReady());
        UNIT_ASSERT_STRING_CONTAINS(pending.GetIssue(), "DRAIN_CDC: acknowledged 1 of 2 tablets (DataShard/PQ); pending 1");
        UNIT_ASSERT_STRING_CONTAINS(pending.GetIssue(), ToString(shard));

        const auto pipe = connections.at(worker).at(shard);
        env.Runtime.Send(new IEventHandle(worker, env.Runtime.AllocateEdgeActor(),
            new TEvTabletPipe::TEvClientDestroyed(shard, pipe, TActorId())));
        env.Runtime.SimulateSleep(TDuration::Seconds(2));
        pending = env.Request(1, true);
        UNIT_ASSERT(!pending.GetReady());
        UNIT_ASSERT_STRING_CONTAINS(pending.GetIssue(), "tablet pipe disconnected");
        const auto reconnectedPipe = connections.at(worker).at(shard);
        env.Runtime.Send(new IEventHandle(worker, env.Runtime.AllocateEdgeActor(),
            new TEvTabletPipe::TEvClientConnected(shard, NKikimrProto::ERROR, reconnectedPipe,
                TActorId(), false, false, 0)));
        env.Runtime.SimulateSleep(TDuration::Seconds(2));
        pending = env.Request(1, true);
        UNIT_ASSERT(!pending.GetReady());
        UNIT_ASSERT_STRING_CONTAINS(pending.GetIssue(), "tablet pipe connection failed");
        held.Stop().Unblock();
        env.Wait(1, true);
        UNIT_ASSERT(env.Request(1, true).GetIssue().empty());
        env.Wait(2, false);
        UNIT_ASSERT(env.Request(2, false).GetIssue().empty());
    }

    Y_UNIT_TEST(PendingParticipantIssuesAreBoundedAndRebuiltAfterRestart) {
        TFreezeEnv env;
        env.CreateTable();
        auto issues = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseReadOnlyResult>([](auto& ev) {
            if (ev->Get()->Record.GetStage() == TStage::DRAIN_CDC) {
                ev->Get()->Record.SetReady(false);
                ev->Get()->Record.SetIssue("Unknown table while draining: " + TString(8192, 'x'));
            }
        });
        auto checkProgress = [&] {
            for (ui32 attempt = 0; attempt < 300; ++attempt) {
                const auto pending = env.Request(1, true);
                UNIT_ASSERT(!pending.GetReady());
                UNIT_ASSERT_VALUES_EQUAL(pending.GetStatus(), ui32(Ydb::StatusIds::SUCCESS));
                if (pending.GetIssue().Contains("Unknown table while draining")) {
                    UNIT_ASSERT_STRING_CONTAINS(pending.GetIssue(), "DRAIN_CDC");
                    UNIT_ASSERT_C(pending.GetIssue().size() <= 4096, pending.GetIssue().size());
                    return;
                }
                env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
            }
            UNIT_FAIL("Participant issue was not propagated");
        };
        env.CheckPending();
        checkProgress();
        RebootTablet(env.Runtime, env.Owner, env.Runtime.AllocateEdgeActor());
        env.CheckPending();
        checkProgress();
        issues.Remove();
        env.Wait(1, true);
        UNIT_ASSERT(env.Request(1, true).GetIssue().empty());
        env.Wait(2, false);
    }

    Y_UNIT_TEST(PendingProgressLimitsParticipantList) {
        TFreezeEnv env;
        env.CreateTable("Table", 12);
        TBlockEvents<TEvDataShard::TEvDatabaseReadOnlyResult> held(env.Runtime, [](const auto& ev) {
            return ev->Get()->Record.GetStage() == TStage::FENCE_WRITES;
        });
        env.CheckPending();
        env.Runtime.WaitFor("all participant replies held", [&] { return held.size() >= 12; });
        env.Runtime.SimulateSleep(TDuration::Seconds(2));
        const auto pending = env.Request(1, true);
        UNIT_ASSERT(!pending.GetReady());
        UNIT_ASSERT_STRING_CONTAINS(pending.GetIssue(), "FENCE_WRITES: acknowledged 0 of 12 tablets (DataShard/PQ); pending 12");
        UNIT_ASSERT_STRING_CONTAINS(pending.GetIssue(), "4 more participants");
        UNIT_ASSERT_C(pending.GetIssue().size() <= 4096, pending.GetIssue().size());
        held.Stop().Unblock();
        env.Wait(1, true);
        env.Wait(2, false);
    }



    Y_UNIT_TEST(UnsupportedColumnTableDoesNotFenceRowTables) {
        TFreezeEnv env;
        env.CreateTable();
        CreateTestTable(env.Runtime, ++env.TxId, env.Root, true);
        env.Env.TestWaitNotification(env.Runtime, env.TxId);
        ui32 shardRequests = 0;
        auto observer = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseReadOnly>([&](auto&) { ++shardRequests; });
        env.Wait(1, true, Ydb::StatusIds::UNSUPPORTED);
        UNIT_ASSERT_VALUES_EQUAL(shardRequests, 0);
        env.Write();
        env.CheckSchemaAvailable();
    }

    Y_UNIT_TEST(SharedSchemeShardMakesOnlyRequestedDatabaseReadOnly) {
        TFreezeEnv env;
        for (const auto name : {"First", "Second"}) {
            TestCreateSubDomain(env.Runtime, ++env.TxId, "/MyRoot", Sprintf(R"(
                Name: "%s" PlanResolution: 50 Coordinators: 1 Mediators: 1 TimeCastBucketsPerMediator: 2
            )", name));
            env.Env.TestWaitNotification(env.Runtime, env.TxId);
            env.Root = TString("/MyRoot/") + name;
            env.CreateTable();
        }
        env.Root = "/MyRoot/First";
        env.PathId = DescribePath(env.Runtime, env.Root).GetPathId();
        env.Wait(1, true);
        env.Write("Table", false);
        env.CheckSchemaBlocked();
        env.Write("/MyRoot/Second/Table");
        TestDropSubDomain(env.Runtime, ++env.TxId, "/MyRoot", "First", {{NKikimrScheme::StatusPreconditionFailed}});
        TestMkDir(env.Runtime, ++env.TxId, "/MyRoot", "OutsideFrozenDatabase");
        env.Env.TestWaitNotification(env.Runtime, env.TxId);
        env.Wait(2, false);
        env.Write();
        env.CheckSchemaAvailable();
    }

    Y_UNIT_TEST(PayloadTargetsCannotBypassFrozenDomain) {
        TFreezeEnv env;
        TestCreateSubDomain(env.Runtime, ++env.TxId, "/MyRoot", R"(
            Name: "Frozen" PlanResolution: 50 Coordinators: 1 Mediators: 1 TimeCastBucketsPerMediator: 2
        )");
        env.Env.TestWaitNotification(env.Runtime, env.TxId);
        env.Root = "/MyRoot/Frozen";
        env.PathId = DescribePath(env.Runtime, env.Root).GetPathId();
        env.CreateTable();
        const auto tableId = DescribePath(env.Runtime, env.Path("Table")).GetPathId();
        TestCreateSequence(env.Runtime, ++env.TxId, env.Root, R"(Name: "Sequence")");
        env.Env.TestWaitNotification(env.Runtime, env.TxId);
        env.Wait(1, true);

        // Neither WorkingDir nor a missing WorkingDir may hide a frozen target.
        const auto alter = Sprintf(R"(
            PathId { OwnerId: %lu LocalId: %lu }
            Columns { Name: "extra" Type: "Uint32" }
        )", env.Owner, tableId);
        TestAlterTable(env.Runtime, ++env.TxId, "/MyRoot", alter, {{NKikimrScheme::StatusPreconditionFailed}});
        TestAlterTable(env.Runtime, ++env.TxId, "", Sprintf(R"(
            Id_Deprecated: %lu Columns { Name: "extra" Type: "Uint32" }
        )", tableId), {{NKikimrScheme::StatusPreconditionFailed}});
        TestDropTable(env.Runtime, ++env.TxId, tableId, {{NKikimrScheme::StatusPreconditionFailed}});
        TestUserAttrs(env.Runtime, ++env.TxId, "/MyRoot", "Frozen",
            {{NKikimrScheme::StatusPreconditionFailed}}, AlterUserAttrs({{"test", "value"}}));
        TestModifyACL(env.Runtime, ++env.TxId, "/MyRoot", "Frozen", "", "", NKikimrScheme::StatusPreconditionFailed);
        TestCreateTable(env.Runtime, ++env.TxId, "/MyRoot", R"(
            Name: "Frozen/NewTable"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )", {{NKikimrScheme::StatusPreconditionFailed}});
        TestMoveSequence(env.Runtime, ++env.TxId, env.Path("Sequence"), env.Path("Renamed"),
            {{NKikimrScheme::StatusPreconditionFailed}});

        TestMkDir(env.Runtime, ++env.TxId, "/MyRoot", "Outside");
        env.Env.TestWaitNotification(env.Runtime, env.TxId);
        env.Wait(2, false);
        TestAlterTable(env.Runtime, ++env.TxId, "/MyRoot", alter);
        env.Env.TestWaitNotification(env.Runtime, env.TxId);
        TestMoveSequence(env.Runtime, ++env.TxId, env.Path("Sequence"), env.Path("Renamed"));
        env.Env.TestWaitNotification(env.Runtime, env.TxId);
        TestDescribeResult(DescribePath(env.Runtime, env.Path("Renamed")), {NLs::PathExist});
    }

    Y_UNIT_TEST(TenantSchemeShardUsesItsOwnDomainPath) {
        TFreezeEnv env;
        TestCreateExtSubDomain(env.Runtime, ++env.TxId, "/MyRoot", R"(Name: "Tenant")");
        env.Env.TestWaitNotification(env.Runtime, env.TxId);
        TestAlterExtSubDomain(env.Runtime, ++env.TxId, "/MyRoot", R"(
            Name: "Tenant" ExternalSchemeShard: true
            PlanResolution: 50 Coordinators: 1 Mediators: 1 TimeCastBucketsPerMediator: 2
            StoragePools { Name: "pool-1" Kind: "pool-kind-1" }
        )");
        env.Env.TestWaitNotification(env.Runtime, env.TxId);
        env.Root = "/MyRoot/Tenant";
        TestDescribeResult(DescribePath(env.Runtime, env.Root), {NLs::ExtractTenantSchemeshard(&env.Owner)});
        UNIT_ASSERT(env.Owner != TTestTxConfig::SchemeShard);
        env.PathId = 1;
        env.CreateTable();
        env.Wait(1, true);
        env.Write("Table", false);
        env.CheckSchemaBlocked();
        env.Wait(2, false);
        env.Write();
        env.CheckSchemaAvailable();
    }

    Y_UNIT_TEST(NewIndexBuildIsRejectedWhileFrozen) {
        TFreezeEnv env;
        env.CreateTable();
        env.Wait(1, true);
        TestBuildIndex(env.Runtime, ++env.TxId, env.Owner, env.Root, env.Path("Table"), "ByValue", {"value"},
            Ydb::StatusIds::PRECONDITION_FAILED);
        env.Wait(2, false);
        const auto buildTx = ++env.TxId;
        TestBuildIndex(env.Runtime, buildTx, env.Owner, env.Root, env.Path("Table"), "ByValue", {"value"});
        env.Env.TestWaitNotification(env.Runtime, buildTx);
    }

    Y_UNIT_TEST(NewImportIsRejectedWhileFrozen) {
        TFreezeEnv env;
        env.CreateTable();
        env.Wait(1, true);
        auto request = MakeHolder<TEvImport::TEvCreateImportRequest>();
        request->Record.SetTxId(++env.TxId);
        request->Record.SetDatabaseName(env.Root);
        auto* settings = request->Record.MutableRequest()->MutableImportFromS3Settings();
        settings->set_endpoint("localhost:1");
        settings->set_bucket("bucket");
        auto* item = settings->add_items();
        item->set_source_prefix("table");
        item->set_destination_path(env.Path("Imported"));
        const auto sender = env.Runtime.AllocateEdgeActor();
        ForwardToTablet(env.Runtime, env.Owner, sender, request.Release());
        const auto response = env.Runtime.GrabEdgeEventRethrow<TEvImport::TEvCreateImportResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(ui32(response->Get()->Record.GetResponse().GetEntry().GetStatus()),
            ui32(Ydb::StatusIds::PRECONDITION_FAILED));
        env.Wait(2, false);
        env.CheckSchemaAvailable();
    }

    Y_UNIT_TEST(NewColumnConstraintIsRejectedWhileFrozen) {
        TFreezeEnv env;
        env.Runtime.GetAppData().FeatureFlags.SetEnableSetColumnConstraint(true);
        env.CreateTable();
        env.Wait(1, true);
        const auto result = TestSetColumnConstraint(env.Runtime, ++env.TxId, env.Owner,
            env.Root, env.Path("Table"), {"value"});
        UNIT_ASSERT_VALUES_EQUAL(ui32(result.GetStatus()), ui32(Ydb::StatusIds::PRECONDITION_FAILED));
        env.Wait(2, false);
        env.Write();
    }

    Y_UNIT_TEST(ReadOnlyWaitsForTopicAcknowledgement) {
        TFreezeEnv env;
        env.CreateTable();
        env.CreateStream();
        TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteResponse> ack(env.Runtime);
        env.Write();
        env.Runtime.WaitFor("CDC topic acknowledgement", [&] { return !ack.empty(); });
        env.CheckPending();
        env.Runtime.SimulateSleep(TDuration::Seconds(2));
        env.CheckPending();
        env.Write("Table", false, 2);
        env.CheckSchemaBlocked();
        UNIT_ASSERT_VALUES_EQUAL(CountRows(env.Runtime, env.Path("Table")), 1);
        ack.Stop().Unblock();
        env.Wait(1, true);
        env.Wait(2, false);
        env.AdvancePlanStep();
        env.Write("Table", true, 2);
    }

    Y_UNIT_TEST(UnrelatedCdcScanPayloadCannotBypassReadOnly) {
        TFreezeEnv env;
        env.CreateTable();
        env.Wait(1, true);

        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(++env.TxId, env.Owner);
        auto& tx = *request->Record.AddTransaction();
        tx.SetWorkingDir(env.Root);
        tx.SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpCreateTable);
        auto& table = *tx.MutableCreateTable();
        table.SetName("Unexpected");
        auto& column = *table.AddColumns();
        column.SetName("key");
        column.SetType("Uint32");
        table.AddKeyColumnNames("key");
        table.SetUniformPartitionsCount(1);
        // This unrelated payload must not grant the CDC scan exception to
        // CreateTable: execution dispatches using OperationType.
        tx.MutableAlterCdcStream()->MutableGetReady();

        const auto sender = env.Runtime.AllocateEdgeActor();
        ForwardToTablet(env.Runtime, env.Owner, sender, request.Release());
        const auto response = env.Runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvModifySchemeTransactionResult>(sender);
        const auto& result = response->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL_C(ui32(result.GetStatus()), ui32(NKikimrScheme::StatusPreconditionFailed),
            result.ShortDebugString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetReason(), "Database is frozen for schema changes");
        TestDescribeResult(DescribePath(env.Runtime, env.Owner, env.Path("Unexpected")), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(InitialCdcScanFinalizationRemainsAllowed) {
        TFreezeEnv env;
        env.CreateTable();
        env.Write();
        TBlockEvents<TEvDataShard::TEvCdcStreamScanResponse> scan(env.Runtime, [](const auto& ev) {
            return ev->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvCdcStreamScanResponse::DONE;
        });
        env.CreateStream(true);
        env.Runtime.WaitFor("initial CDC scan completion", [&] { return !scan.empty(); });
        env.CheckPending();
        env.CheckSchemaBlocked();
        scan.Stop().Unblock();
        env.Wait(1, true);
        env.Wait(2, false);
        env.Write("Table", true, 2);
    }

    Y_UNIT_TEST(EmptyDatabaseAndVersionValidation) {
        TFreezeEnv env;
        UNIT_ASSERT_VALUES_EQUAL(env.Request(0, true).GetStatus(), ui32(Ydb::StatusIds::ABORTED));
        UNIT_ASSERT_VALUES_EQUAL(env.Request(1, true, Max<ui64>()).GetStatus(), ui32(Ydb::StatusIds::NOT_FOUND));
        env.Wait(1, true);
        env.CheckSchemaBlocked();
        const auto conflict = env.Request(1, false);
        UNIT_ASSERT(conflict.GetReady());
        UNIT_ASSERT_VALUES_EQUAL(conflict.GetStatus(), ui32(Ydb::StatusIds::ABORTED));
        env.Wait(2, false);
        UNIT_ASSERT_VALUES_EQUAL(env.Request(1, true).GetStatus(), ui32(Ydb::StatusIds::ABORTED));
        env.CheckSchemaAvailable();
    }

    Y_UNIT_TEST(AllAcceptedWritesDrainBeforeFinalCdc) {
        CheckGlobalBarrier(TStage::FENCE_WRITES);
    }

    Y_UNIT_TEST(FailedReadOnlyCanBeRetriedWithNewVersion) {
        TFreezeEnv env;
        env.CreateTable();
        auto failure = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseReadOnlyResult>([](auto& ev) {
            if (ev->Get()->Record.GetStage() == TStage::DRAIN_CDC) {
                ev->Get()->Record.SetReady(true);
                ev->Get()->Record.SetStatus(Ydb::StatusIds::PRECONDITION_FAILED);
                ev->Get()->Record.SetIssue("Injected freeze failure");
            }
        });
        env.Wait(1, true, Ydb::StatusIds::PRECONDITION_FAILED);
        failure.Remove();
        // Polling a completed version must not restart it, even after recovery.
        env.Wait(1, true, Ydb::StatusIds::PRECONDITION_FAILED);
        RebootTablet(env.Runtime, env.Owner, env.Runtime.AllocateEdgeActor());
        env.Wait(1, true, Ydb::StatusIds::PRECONDITION_FAILED);
        env.Wait(2, true);
        const auto completed = env.Request(2, true);
        UNIT_ASSERT(completed.GetReady());
        UNIT_ASSERT(completed.GetIssue().empty());
        env.CheckSchemaBlocked();
        env.Write("Table", false);
        env.Wait(3, false);
        env.AdvancePlanStep();
        env.CheckSchemaAvailable();
        env.Write();
    }

    Y_UNIT_TEST(DroppedDatabaseReadOnlyStateIsRemoved) {
        TFreezeEnv env;
        TestCreateSubDomain(env.Runtime, ++env.TxId, "/MyRoot", R"(Name: "Frozen")");
        env.Env.TestWaitNotification(env.Runtime, env.TxId);
        env.Root = "/MyRoot/Frozen";
        env.PathId = DescribePath(env.Runtime, env.Root).GetPathId();
        auto freezeRows = [&] {
            const auto result = ReadSystemTable(env.Runtime, env.Owner, "DatabaseReadOnlyStates", {"PathId"}, {"PathId"});
            return NClient::TValue::Create(result)["Result"]["List"].Size();
        };
        UNIT_ASSERT_VALUES_EQUAL(freezeRows(), 0);
        env.Wait(1, true);
        env.Wait(2, false);
        UNIT_ASSERT_VALUES_EQUAL(freezeRows(), 1);
        const TPathId domainId(env.Owner, env.PathId);
        env.Env.AddExtSubdomainCleanupObserver(env.Runtime, domainId);
        TestDropSubDomain(env.Runtime, ++env.TxId, "/MyRoot", "Frozen");
        env.Env.TestWaitNotification(env.Runtime, env.TxId);
        env.Env.WaitForExtSubdomainCleanup(env.Runtime, domainId);
        UNIT_ASSERT_VALUES_EQUAL(freezeRows(), 0);
        RebootTablet(env.Runtime, env.Owner, env.Runtime.AllocateEdgeActor());
        UNIT_ASSERT_VALUES_EQUAL(freezeRows(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.Request(2, false).GetStatus(), ui32(Ydb::StatusIds::NOT_FOUND));

        // A new database with the same name gets an independent version space.
        TestCreateSubDomain(env.Runtime, ++env.TxId, "/MyRoot", R"(Name: "Frozen")");
        env.Env.TestWaitNotification(env.Runtime, env.TxId);
        env.PathId = DescribePath(env.Runtime, env.Root).GetPathId();
        UNIT_ASSERT(env.PathId != domainId.LocalPathId);
        env.SubmittedVersions.clear();
        env.ModeTxIds.clear();
        env.Wait(1, true);
        env.Wait(2, false);
    }

    Y_UNIT_TEST(PreparedModeHasNoEffectAndOnePlanPrecedesAllAppliedAcks) {
        TFreezeEnv env;
        env.CreateTable("Table", 3);
        const auto shards = env.Shards();
        TBlockEvents<TEvDataShard::TEvProposeTransactionResult> prepared(env.Runtime, [](const auto& event) {
            return event->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::PREPARED;
        });
        TBlockEvents<TEvDataShard::TEvSchemaChanged> applied(env.Runtime);
        TBlockEvents<TEvDataShard::TEvProposeTransactionAttachResult> appliedProofs(env.Runtime);
        THashMap<ui64, ui64> planSteps;
        auto plans = env.Runtime.AddObserver<TEvTxProcessing::TEvPlanStep>([&](auto& event) {
            if (std::find(shards.begin(), shards.end(), event->Get()->Record.GetTabletID()) == shards.end()) {
                return;
            }
            for (const auto& transaction : event->Get()->Record.GetTransactions()) {
                if (env.ModeTxIds.contains(1) && transaction.GetTxId() == env.ModeTxIds.at(1)) {
                    planSteps[event->Get()->Record.GetTabletID()] = event->Get()->Record.GetStep();
                }
            }
        });
        env.CheckPending();
        env.Runtime.WaitFor("all durable prepare acknowledgements", [&] { return prepared.size() == shards.size(); });
        env.Write(); // prepare itself must not close data admission
        UNIT_ASSERT(planSteps.empty());
        prepared.Stop().Unblock();
        env.Runtime.WaitFor("all committed mode acknowledgements", [&] { return applied.size() == shards.size(); });
        env.CheckPending();
        env.Write("Table", false, 2);
        UNIT_ASSERT_VALUES_EQUAL(planSteps.size(), shards.size());
        const auto commonStep = planSteps.begin()->second;
        for (const auto& [_, step] : planSteps) {
            UNIT_ASSERT_VALUES_EQUAL(step, commonStep);
        }
        applied.Stop().Unblock();
        appliedProofs.Stop().Unblock();
        env.Wait(1, true);
        env.Wait(2, false);
    }

    Y_UNIT_TEST(PrepareWindowIsBoundedAndRefillsOnAcknowledgement) {
        TFreezeEnv env;
        env.CreateTable("Table", 40);
        TBlockEvents<TEvDataShard::TEvProposeTransactionResult> prepared(env.Runtime, [](const auto& event) {
            return event->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::PREPARED;
        });
        env.CheckPending();
        env.Runtime.WaitFor("full prepare window", [&] { return prepared.size() == 32; });
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(prepared.size(), 32);
        prepared.Unblock(1);
        env.Runtime.WaitFor("replacement prepare", [&] { return prepared.size() == 32; });
        prepared.Stop().Unblock();
        env.Wait(1, true);
        env.Wait(2, false);
    }

    Y_UNIT_TEST(PendingTransitionRejectsBothTargetsAndOpenWaitsForEveryAppliedAck) {
        TFreezeEnv env;
        env.CreateTable("Table", 2);
        TBlockEvents<TEvDataShard::TEvDatabaseReadOnlyResult> held(env.Runtime, [](const auto& event) {
            return event->Get()->Record.GetStage() == TStage::FENCE_WRITES;
        });
        env.CheckPending();
        env.Runtime.WaitFor("drain acknowledgement", [&] { return !held.empty(); });
        for (bool target : {true, false}) {
            const auto conflict = env.Request(2, target);
            UNIT_ASSERT_VALUES_EQUAL_C(conflict.GetStatus(), ui32(Ydb::StatusIds::UNAVAILABLE), conflict.ShortDebugString());
        }
        held.Stop().Unblock();
        env.Wait(1, true);
        TBlockEvents<TEvDataShard::TEvSchemaChanged> opened(env.Runtime);
        TBlockEvents<TEvDataShard::TEvProposeTransactionAttachResult> openedProofs(env.Runtime);
        env.CheckPending(2, false);
        env.Runtime.WaitFor("all OPEN commits", [&] { return opened.size() == 2; });
        opened.Unblock(1);
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        env.CheckPending(2, false);
        env.CheckSchemaBlocked();
        RebootTablet(env.Runtime, env.Owner, env.Runtime.AllocateEdgeActor());
        env.CheckPending(2, false);
        opened.Stop().Unblock();
        openedProofs.Stop().Unblock();
        env.Wait(2, false);
        env.CheckSchemaAvailable();
        env.AdvancePlanStep();
        env.Write();
    }

    Y_UNIT_TEST(PrepareFailureCancelsDelayedProposalBeforeRestoringSchemaAdmission) {
        TFreezeEnv env;
        env.CreateTable("Table", 2);
        const auto shards = env.Shards();
        const auto delayedActor = ResolveTablet(env.Runtime, shards.back());
        TBlockEvents<TEvDataShard::TEvProposeTransaction> delayed(env.Runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxKind() == NKikimrTxDataShard::TX_KIND_SCHEME
                && event->GetRecipientRewrite() == delayedActor;
        });
        bool injected = false;
        auto reject = env.Runtime.AddObserver<TEvDataShard::TEvProposeTransactionResult>([&](auto& event) {
            auto& record = event->Get()->Record;
            if (!injected && record.GetOrigin() == shards.front()
                && record.GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::PREPARED)
            {
                injected = true;
                record.SetStatus(NKikimrTxDataShard::TEvProposeTransactionResult::ERROR);
            }
        });
        env.Request(1, true);
        env.Runtime.WaitFor("prepare rejection and delayed proposal", [&] { return injected && !delayed.empty(); });
        env.Wait(1, true, Ydb::StatusIds::PRECONDITION_FAILED);
        // The absent proposal was fenced by a durable cancellation watermark,
        // not mistaken for proof that an in-flight network message cannot arrive.
        delayed.Stop().Unblock();
        RebootTablet(env.Runtime, shards.back(), env.Runtime.AllocateEdgeActor());
        env.CheckSchemaAvailable();
        env.Write();
        env.Wait(2, true);
        env.Wait(3, false);
    }

    Y_UNIT_TEST(TerminalResultsAreBoundedPerDatabaseAndRestored) {
        TFreezeEnv env;
        ui64 first = 0;
        ui64 last = 0;
        for (ui64 version = 1; version <= 24; ++version) {
            // TxIds from different allocation batches need not increase.
            env.TxId = 100000 - version * 100;
            env.Wait(version, version % 2);
            if (version == 1) {
                first = env.ModeTxIds.at(version);
            }
            last = env.ModeTxIds.at(version);
        }
        RebootTablet(env.Runtime, env.Owner, env.Runtime.AllocateEdgeActor());
        const auto sender = env.Runtime.AllocateEdgeActor();
        for (const auto txId : {first, last}) {
            auto request = MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(txId);
            request->Record.SetRequireResult(true);
            ForwardToTablet(env.Runtime, env.Owner, sender, request.Release());
            const auto result = env.Runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvNotifyTxCompletionResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(),
                ui32(txId == first ? Ydb::StatusIds::NOT_FOUND : Ydb::StatusIds::SUCCESS));
        }
    }

    Y_UNIT_TEST(FailedResultSurvivesDelayedPublicationAndLateSubscription) {
        TFreezeEnv env;
        env.CreateTable();
        auto failure = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseReadOnlyResult>([](auto& event) {
            if (event->Get()->Record.GetStage() == TStage::DRAIN_CDC) {
                event->Get()->Record.SetStatus(Ydb::StatusIds::PRECONDITION_FAILED);
                event->Get()->Record.SetIssue("injected CDC failure");
                event->Get()->Record.SetReady(true);
            }
        });
        TBlockEvents<NSchemeBoard::NSchemeshardEvents::TEvUpdateAck> publication(env.Runtime);
        env.Request(1, true);
        env.Runtime.WaitFor("mode result publication", [&] { return !publication.empty(); });
        const auto txId = env.ModeTxIds.at(1);
        const auto sender = env.Runtime.AllocateEdgeActor();
        auto subscribe = [&] {
            auto request = MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(txId);
            request->Record.SetRequireResult(true);
            ForwardToTablet(env.Runtime, env.Owner, sender, request.Release());
        };
        subscribe();
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> results(env.Runtime);
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(results.empty());
        UNIT_ASSERT_VALUES_EQUAL(env.Request(2, false).GetStatus(), ui32(Ydb::StatusIds::UNAVAILABLE));
        publication.Stop().Unblock();
        env.Runtime.WaitFor("result after publication", [&] { return !results.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(results.front()->Get()->Record.GetStatus(), ui32(Ydb::StatusIds::PRECONDITION_FAILED));
        UNIT_ASSERT_STRING_CONTAINS(results.front()->Get()->Record.GetIssue(), "injected CDC failure");
        results.Stop().Unblock();
        env.Runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvNotifyTxCompletionResult>(sender);
        RebootTablet(env.Runtime, env.Owner, env.Runtime.AllocateEdgeActor());
        subscribe();
        const auto late = env.Runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvNotifyTxCompletionResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(late->Get()->Record.GetStatus(), ui32(Ydb::StatusIds::PRECONDITION_FAILED));
        env.Wait(2, false);
    }

    Y_UNIT_TEST_TWIN(ExistingWorkloadManagerTablesRemainWritable, subdomain) {
        TWorkloadManagerReadOnlyEnv env;
        if (subdomain) {
            TestCreateSubDomain(env.Runtime, ++env.TxId, env.Root, R"(
                Name: "Database" PlanResolution: 50 Coordinators: 1 Mediators: 1 TimeCastBucketsPerMediator: 2
            )");
            env.Env.TestWaitNotification(env.Runtime, env.TxId);
            env.Root += "/Database";
            env.PathId = DescribePath(env.Runtime, env.Root).GetPathId();
        }
        env.CreateTable();
        env.MkDir(env.Root, ".metadata");
        env.MkDir(env.Root + "/.metadata", "workload_manager");
        const auto directory = env.Root + "/.metadata/workload_manager";
        TVector<TString> paths;
        for (const bool delayed : {true, false}) {
            const auto table = WorkloadManagerTable(delayed);
            env.Create(directory, table);
            const auto path = directory + '/' + table.GetName();
            const auto description = DescribePath(env.Runtime, env.Owner, path);
            // Reproduce existing tables created without isSystemUser=true.
            UNIT_ASSERT_VALUES_UNEQUAL(description.GetPathDescription().GetSelf().GetOwner(),
                NACLib::TSystemUsers::Metadata().GetUserSID());
            env.WriteWorkloadRow(path);
            paths.push_back(path);
        }
        env.Wait(1, true);
        env.Write("Table", false);
        for (const auto& path : paths) {
            env.WriteWorkloadRow(path);
            RebootTablet(env.Runtime, env.Shards(path).front(), env.Runtime.AllocateEdgeActor());
            env.WriteWorkloadRow(path);
        }
        RebootTablet(env.Runtime, env.Owner, env.Runtime.AllocateEdgeActor());
        env.Wait(2, false);
        env.Wait(3, true); // Rebuild the participant set after recovery.
        for (const auto& path : paths) {
            env.WriteWorkloadRow(path);
        }
        env.Write("Table", false);
        env.Wait(4, false);
        if (!subdomain) {
            env.AdvancePlanStep();
        }
        env.Write();
    }

    Y_UNIT_TEST_TWIN(WorkloadManagerExemptionRequiresExpectedSchema, delayed) {
        TWorkloadManagerReadOnlyEnv env;
        env.MkDir(env.Root, ".metadata");
        env.MkDir(env.Root + "/.metadata", "workload_manager");
        const auto directory = env.Root + "/.metadata/workload_manager";
        ui64 version = 0;
        for (const auto* mismatch : {"type", "key_order", "key_columns", "column_name", "extra_column", "missing_column", "not_null"}) {
            auto table = WorkloadManagerTable(delayed);
            if (TStringBuf(mismatch) == "type") {
                for (auto& column : *table.MutableColumns()) {
                    if (column.GetName() == "node_id") {
                        column.SetType("Uint64");
                    }
                }
            } else if (TStringBuf(mismatch) == "key_order") {
                table.MutableKeyColumnNames()->SwapElements(0, 1);
            } else if (TStringBuf(mismatch) == "key_columns") {
                table.MutableKeyColumnNames()->RemoveLast();
            } else if (TStringBuf(mismatch) == "column_name") {
                table.MutableColumns(table.ColumnsSize() - 1)->SetName("user_payload");
            } else if (TStringBuf(mismatch) == "extra_column") {
                auto* column = table.AddColumns();
                column->SetName("user_payload");
                column->SetType("Utf8");
            } else if (TStringBuf(mismatch) == "missing_column") {
                table.MutableColumns()->RemoveLast();
            } else {
                table.MutableColumns(0)->SetNotNull(true);
            }
            // Even the Metadata SID cannot bypass the WM schema check.
            env.Create(directory, table, true);
            const auto path = directory + '/' + table.GetName();
            env.WriteWorkloadRow(path);
            env.Wait(++version, true);
            env.WriteWorkloadRow(path, false);
            env.Wait(++version, false);
            env.AdvancePlanStep(path);
            env.WriteWorkloadRow(path);
            TestDropTable(env.Runtime, env.Owner, ++env.TxId, directory, table.GetName());
            env.Env.TestWaitNotification(env.Runtime, env.TxId, env.Owner);
        }
    }

    Y_UNIT_TEST(WorkloadManagerExemptionRequiresExactDatabaseRelativePath) {
        TWorkloadManagerReadOnlyEnv env;
        env.MkDir(env.Root, ".metadata");
        env.MkDir(env.Root + "/.metadata", "workload_manager");
        env.MkDir(env.Root + "/.metadata/workload_manager", "nested");
        env.MkDir(env.Root, "workload_manager");
        TVector<TString> paths;
        for (const auto* relative : {
                ".metadata/workload_manager/delayed_requests_copy",
                ".metadata/workload_manager/running_requests_copy",
                ".metadata/workload_manager/nested/delayed_requests",
                ".metadata/workload_manager/nested/running_requests",
                "workload_manager/delayed_requests",
                "workload_manager/running_requests"})
        {
            const auto path = env.Path(relative);
            const auto slash = path.rfind('/');
            auto table = WorkloadManagerTable(TStringBuf(relative).Contains("delayed_requests"));
            table.SetName(path.substr(slash + 1));
            env.Create(path.substr(0, slash), table, true);
            env.WriteWorkloadRow(path);
            paths.push_back(path);
        }
        env.Wait(1, true);
        for (const auto& path : paths) {
            env.WriteWorkloadRow(path, false);
        }
        env.Wait(2, false);
        for (const auto& path : paths) {
            env.AdvancePlanStep(path);
            env.WriteWorkloadRow(path);
        }
    }

    Y_UNIT_TEST(OnlyRegisteredMetadataTablesRemainWritableAndMayBeInitializedLazily) {
        TFreezeEnv env;
        env.CreateTable();
        env.Wait(1, true);
        auto propose = [&](NKikimrSchemeOp::TModifyScheme transaction, bool metadata,
                NKikimrScheme::EStatus expected = NKikimrScheme::StatusAccepted) {
            const auto sender = env.Runtime.AllocateEdgeActor();
            auto event = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(++env.TxId, env.Owner);
            *event->Record.AddTransaction() = std::move(transaction);
            if (metadata) {
                event->Record.SetUserToken(NACLib::TSystemUsers::Metadata().SerializeAsString());
                event->Record.SetOwner(NACLib::TSystemUsers::Metadata().GetUserSID());
            }
            ForwardToTablet(env.Runtime, env.Owner, sender, event.Release());
            const auto result = env.Runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvModifySchemeTransactionResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), expected, result->Get()->Record.ShortDebugString());
            if (expected == NKikimrScheme::StatusAccepted) {
                env.Env.TestWaitNotification(env.Runtime, env.TxId, env.Owner);
            }
        };
        NKikimrSchemeOp::TModifyScheme directory;
        directory.SetOperationType(NKikimrSchemeOp::ESchemeOpMkDir);
        directory.SetWorkingDir(env.Root);
        directory.MutableMkDir()->SetName(".metadata");
        propose(directory, true);
        NKikimrSchemeOp::TModifyScheme table;
        table.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateTable);
        table.SetWorkingDir(env.Root + "/.metadata");
        table.MutableCreateTable()->SetName("kafka_consumer_groups");
        auto* key = table.MutableCreateTable()->AddColumns();
        key->SetName("key"); key->SetType("Uint32");
        auto* value = table.MutableCreateTable()->AddColumns();
        value->SetName("value"); value->SetType("Utf8");
        table.MutableCreateTable()->AddKeyColumnNames("key");
        // A registered spelling is insufficient without the trusted identity.
        propose(table, false, NKikimrScheme::StatusPreconditionFailed);
        propose(table, true);
        env.Write(".metadata/kafka_consumer_groups");
        table.MutableCreateTable()->SetName("user_payload");
        propose(table, true, NKikimrScheme::StatusPreconditionFailed);
        env.Write("Table", false);
        env.Wait(2, false);
        env.Wait(3, true); // The registered service tablet is excluded on repeat.
        env.Write(".metadata/kafka_consumer_groups", true, 2);
        env.Wait(4, false);
    }

    Y_UNIT_TEST_TWIN(ModeApplicationProofSurvivesCdcFinalizationAndDataShardRestart, restartSchemeShard) {
        TFreezeEnv env;
        env.Runtime.GetAppData().FeatureFlags.SetEnableDataShardInMemoryStateMigration(false);
        env.CreateTable();
        env.Write();
        TBlockEvents<TEvDataShard::TEvCdcStreamScanResponse> scans(env.Runtime, [](const auto& event) {
            return event->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvCdcStreamScanResponse::DONE;
        });
        env.CreateStream(true);
        env.Runtime.WaitFor("initial scan finished before finalization", [&] { return !scans.empty(); });
        const auto shard = env.Shards().front();
        const auto modeTxId = env.TxId + 1;
        ui64 modeStep = 0;
        auto plans = env.Runtime.AddObserver<TEvTxProcessing::TEvPlanStep>([&](auto& event) {
            for (const auto& transaction : event->Get()->Record.GetTransactions()) {
                if (transaction.GetTxId() == modeTxId && event->Get()->Record.GetTabletID() == shard) {
                    modeStep = event->Get()->Record.GetStep();
                }
            }
        });
        TBlockEvents<TEvDataShard::TEvSchemaChanged> lostNotifications(env.Runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == modeTxId;
        });
        TBlockEvents<TEvDataShard::TEvProposeTransactionAttachResult> replies(env.Runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == modeTxId;
        });
        env.CheckPending();
        UNIT_ASSERT_VALUES_EQUAL(env.ModeTxIds.at(1), modeTxId);
        env.Runtime.WaitFor("READ_ONLY applied with its notification withheld", [&] { return !lostNotifications.empty(); });
        UNIT_ASSERT(modeStep);
        env.Write("Table", false, 2);

        ui64 cdcTxId = 0;
        auto finalization = env.Runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](auto& event) {
            if (event->Get()->Record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return;
            }
            NKikimrTxDataShard::TFlatSchemeTransaction body;
            UNIT_ASSERT(body.ParseFromString(event->Get()->Record.GetTxBody()));
            if (body.HasAlterCdcStreamNotice()
                && body.GetAlterCdcStreamNotice().GetStreamDescription().GetState() == NKikimrSchemeOp::ECdcStreamStateReady)
            {
                cdcTxId = event->Get()->Record.GetTxId();
            }
        });
        scans.Stop().Unblock();
        env.Runtime.WaitFor("CDC finalization replacing the completed mode schema record", [&] { return cdcTxId != 0; });
        env.Env.TestWaitNotification(env.Runtime, cdcTxId, env.Owner);
        env.CheckPending();
        const auto thawWhilePending = env.Request(2, false);
        UNIT_ASSERT_VALUES_EQUAL(thawWhilePending.GetStatus(), ui32(Ydb::StatusIds::UNAVAILABLE));
        // Discard the original notification. CDC prepare has auto-acked its
        // schema record, so recovery must use the separately persisted mode.
        lostNotifications.clear();
        replies.clear();
        RebootTablet(env.Runtime, shard, env.Runtime.AllocateEdgeActor());
        if (restartSchemeShard) {
            RebootTablet(env.Runtime, env.Owner, env.Runtime.AllocateEdgeActor());
        }
        // Drop held replies from either generation and admit only future ones.
        replies.clear();
        replies.Stop();
        bool recovered = false;
        auto proof = env.Runtime.AddObserver<TEvDataShard::TEvProposeTransactionAttachResult>([&](auto& event) {
            const auto& result = event->Get()->Record;
            if (result.GetTabletId() == shard && result.GetTxId() == modeTxId) {
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::NODATA);
                UNIT_ASSERT_VALUES_EQUAL(result.GetDatabaseReadOnlyAppliedVersion(), 1);
                UNIT_ASSERT_VALUES_EQUAL(result.GetDatabaseReadOnlyAppliedStep(), modeStep);
                recovered = true;
            }
        });
        env.Wait(1, true);
        UNIT_ASSERT(recovered);
        env.Wait(2, false);
        env.AdvancePlanStep();
        env.Write("Table", true, 3);
    }

    Y_UNIT_TEST_TWIN(InvalidAppliedModeAttachProofDoesNotCompleteTransition, wrongVersion) {
        TFreezeEnv env;
        env.CreateTable();
        const auto modeTxId = env.TxId + 1;
        TBlockEvents<TEvDataShard::TEvSchemaChanged> notices(env.Runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == modeTxId;
        });
        TBlockEvents<TEvDataShard::TEvProposeTransactionAttachResult> proofs(env.Runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == modeTxId
                && event->Get()->Record.HasDatabaseReadOnlyAppliedVersion();
        });
        env.CheckPending();
        env.Runtime.WaitFor("durable applied-mode proof", [&] { return !proofs.empty(); });
        auto& missing = proofs.front()->Get()->Record;
        missing.SetStatus(NKikimrProto::NODATA);
        missing.ClearDatabaseReadOnlyAppliedVersion();
        missing.ClearDatabaseReadOnlyAppliedStep();
        proofs.Unblock(1);
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        env.CheckPending(); // Bare NODATA is not proof of mode application.
        env.Runtime.WaitFor("retried applied-mode proof", [&] { return !proofs.empty(); });
        auto& invalid = proofs.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(invalid.GetDatabaseReadOnlyAppliedVersion(), 1);
        UNIT_ASSERT(invalid.GetDatabaseReadOnlyAppliedStep());
        if (wrongVersion) {
            invalid.SetDatabaseReadOnlyAppliedVersion(2);
        } else {
            invalid.SetDatabaseReadOnlyAppliedStep(invalid.GetDatabaseReadOnlyAppliedStep() + 1);
        }
        proofs.Unblock(1);
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        env.CheckPending();
        // All ordinary notifications stay lost: only a valid proof may finish.
        proofs.Stop().Unblock();
        env.Wait(1, true);
        env.Wait(2, false);
    }

    Y_UNIT_TEST_QUAD(CdcFinalizationWaitsForGlobalReadOnlyPlan, restartSchemeShard, reverseOrder) {
        TFreezeEnv env;
        env.CreateTable("Table", 2);
        env.Write("Table", true, 1, 0);
        env.Write("Table", true, 2147483648u, 1);
        TBlockEvents<TEvDataShard::TEvCdcStreamScanResponse> scans(env.Runtime, [](const auto& event) {
            return event->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvCdcStreamScanResponse::DONE;
        });
        env.CreateStream(true);
        env.Runtime.WaitFor("both initial scans finished before finalization", [&] {
            THashSet<ui64> completed;
            for (const auto& event : scans) {
                completed.insert(event->Get()->Record.GetTabletId());
            }
            return completed.size() == 2;
        });
        const auto shards = env.Shards();
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2);
        const auto lateShard = shards[reverseOrder ? 0 : 1];
        const auto earlyShard = shards[reverseOrder ? 1 : 0];
        const auto lateActor = ResolveTablet(env.Runtime, lateShard);
        const auto modeTxId = env.TxId + 1;
        ui64 cdcTxId = 0;
        THashSet<ui64> modePrepared;
        THashSet<ui64> cdcPrepared;
        auto prepared = env.Runtime.AddObserver<TEvDataShard::TEvProposeTransactionResult>([&](auto& event) {
            const auto& result = event->Get()->Record;
            if (result.GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::PREPARED) {
                if (result.GetTxId() == modeTxId) {
                    modePrepared.insert(result.GetOrigin());
                } else if (cdcTxId && result.GetTxId() == cdcTxId) {
                    cdcPrepared.insert(result.GetOrigin());
                }
            }
        });
        TBlockEvents<TEvDataShard::TEvProposeTransaction> modeProposals(env.Runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == modeTxId && event->GetRecipientRewrite() == lateActor;
        });
        TBlockEvents<TEvDataShard::TEvProposeTransaction> cdcProposals(env.Runtime, [&](const auto& event) {
            if (event->Get()->Record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return false;
            }
            NKikimrTxDataShard::TFlatSchemeTransaction body;
            UNIT_ASSERT(body.ParseFromString(event->Get()->Record.GetTxBody()));
            return body.HasAlterCdcStreamNotice()
                && body.GetAlterCdcStreamNotice().GetStreamDescription().GetState() == NKikimrSchemeOp::ECdcStreamStateReady;
        });
        TBlockEvents<TEvTxProcessing::TEvPlanStep> latePlan(env.Runtime, [&](const auto& event) {
            if (event->Get()->Record.GetTabletID() != lateShard) {
                return false;
            }
            for (const auto& transaction : event->Get()->Record.GetTransactions()) {
                if (transaction.GetTxId() == modeTxId) {
                    return true;
                }
            }
            return false;
        });
        env.CheckPending();
        env.Runtime.WaitFor("mode prepared on only the first participant", [&] {
            return modePrepared.contains(earlyShard) && !modeProposals.empty();
        });
        scans.Stop().Unblock();
        auto schemeShardActor = ResolveTablet(env.Runtime, env.Owner);
        const auto finalizationWaiting = [&] {
            auto* ss = dynamic_cast<TSchemeShard*>(env.Runtime.FindActor(schemeShardActor));
            UNIT_ASSERT(ss);
            for (const auto& [id, tx] : ss->TxInFlight) {
                if (tx.TxType == TTxState::TxAlterCdcStreamAtTableDropSnapshot && tx.State == TTxState::ConfigureParts) {
                    cdcTxId = ui64(id.GetTxId());
                    return true;
                }
            }
            return false;
        };
        env.Runtime.WaitFor("CDC finalization accepted and waiting to configure shards", finalizationWaiting);
        const auto checkBarrier = [&] {
            env.Runtime.SimulateSleep(TDuration::Seconds(2));
            UNIT_ASSERT(finalizationWaiting());
            UNIT_ASSERT_C(cdcProposals.empty(), "CDC prepare escaped before every shard prepared READ_ONLY");
            UNIT_ASSERT(cdcPrepared.empty());
            UNIT_ASSERT(!modePrepared.contains(lateShard));
            UNIT_ASSERT(latePlan.empty());
        };
        checkBarrier();
        if (restartSchemeShard) {
            RebootTablet(env.Runtime, env.Owner, env.Runtime.AllocateEdgeActor());
            schemeShardActor = ResolveTablet(env.Runtime, env.Owner);
            checkBarrier();
        }
        modeProposals.Stop().Unblock();
        env.Runtime.WaitFor("common mode plan and CDC prepare for both participants", [&] {
            THashSet<TActorId> recipients;
            for (const auto& event : cdcProposals) {
                recipients.insert(event->GetRecipientRewrite());
            }
            return !latePlan.empty() && recipients.size() == shards.size();
        });
        UNIT_ASSERT(modePrepared.contains(lateShard));
        // Deliver CDC to the second shard first, while its mode is prepared
        // but not applied. The common plan already prevents a cyclic prepare.
        const auto second = std::find_if(cdcProposals.begin(), cdcProposals.end(), [&](const auto& event) {
            return event->GetRecipientRewrite() == lateActor;
        });
        UNIT_ASSERT(second != cdcProposals.end());
        std::iter_swap(cdcProposals.begin(), second);
        cdcProposals.Unblock(1);
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(cdcPrepared.empty());
        cdcProposals.Stop().Unblock();
        env.Runtime.WaitFor("CDC prepared on the already applied participant", [&] { return cdcPrepared.contains(earlyShard); });
        UNIT_ASSERT(!cdcPrepared.contains(lateShard));
        env.CheckPending();
        latePlan.Stop().Unblock();
        env.Wait(1, true);
        UNIT_ASSERT(cdcPrepared.contains(lateShard));
        env.Wait(2, false);
        env.AdvancePlanStep();
        env.Write("Table", true, 3);
    }

    Y_UNIT_TEST_TWIN(PrepareQueueHandlesDuplicatesTemporaryRejectionAndRecovery, restart) {
        TFreezeEnv env;
        env.CreateTable("Table", 40);
        bool rejected = false;
        auto rejection = env.Runtime.AddObserver<TEvDataShard::TEvProposeTransactionResult>([&](auto& event) {
            auto& record = event->Get()->Record;
            if (!rejected && record.GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::PREPARED) {
                rejected = true;
                record.SetStatus(NKikimrTxDataShard::TEvProposeTransactionResult::TRY_LATER);
            }
        });
        constexpr ui64 duplicateCookie = 777;
        TBlockEvents<TEvDataShard::TEvProposeTransactionResult> prepared(env.Runtime, [](const auto& event) {
            return event->Cookie != duplicateCookie
                && event->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::PREPARED;
        });
        env.CheckPending();
        env.Runtime.WaitFor("prepare window refilled after temporary rejection", [&] { return prepared.size() == 32; });
        UNIT_ASSERT(rejected);
        THashSet<ui64> acknowledged;
        for (size_t i = 0; i < 8; ++i) {
            // Return the newest ACK first, then replay it without consuming
            // another window slot. The real ACK is unblocked exactly once.
            std::swap(prepared.front(), prepared.back());
            const auto& original = prepared.front();
            auto duplicate = MakeHolder<TEvDataShard::TEvProposeTransactionResult>();
            duplicate->Record.CopyFrom(original->Get()->Record);
            const auto recipient = original->GetRecipientRewrite();
            const auto sender = original->Sender;
            UNIT_ASSERT(acknowledged.insert(duplicate->Record.GetOrigin()).second);
            prepared.Unblock(1);
            env.Runtime.Send(new IEventHandle(recipient, sender, duplicate.Release(), 0, duplicateCookie));
            env.Runtime.WaitFor("one replacement for a duplicated ACK", [&] { return prepared.size() == 32; });
            env.Runtime.SimulateSleep(TDuration::MilliSeconds(10));
            UNIT_ASSERT_VALUES_EQUAL(prepared.size(), 32);
        }
        if (restart) {
            prepared.clear(); // Old replies address the previous SchemeShard actor.
            RebootTablet(env.Runtime, env.Owner, env.Runtime.AllocateEdgeActor());
            env.Runtime.WaitFor("pending prepare window restored", [&] { return prepared.size() == 32; });
            for (const auto& event : prepared) {
                UNIT_ASSERT_C(!acknowledged.contains(event->Get()->Record.GetOrigin()),
                    "A durably prepared participant was proposed again after restart");
            }
        }
        prepared.Stop().Unblock();
        env.Wait(1, true);
        env.Wait(2, false);
    }

    Y_UNIT_TEST(StatusWindowRotatesAndSkipsCompletedParticipants) {
        TFreezeEnv env;
        env.CreateTable("Table", 40);
        const auto shards = env.Shards();
        THashSet<ui64> polled;
        auto requests = env.Runtime.AddObserver<TEvDataShard::TEvProposeTransactionAttach>([&](auto& event) {
            if (event->Get()->Record.GetDatabaseReadOnlyVersion() == 1) {
                polled.insert(event->Get()->Record.GetTabletId());
            }
        });
        TBlockEvents<TEvDataShard::TEvSchemaChanged> applied(env.Runtime);
        TBlockEvents<TEvDataShard::TEvProposeTransactionAttachResult> proofs(env.Runtime);
        env.CheckPending();
        env.Runtime.WaitFor("mode applied on every participant", [&] { return applied.size() == shards.size(); });
        env.Runtime.WaitFor("status window reaches participants beyond the unanswered first window", [&] {
            return polled.size() == shards.size();
        });
        auto last = std::move(applied.back());
        applied.pop_back();
        const auto lastTablet = last->Get()->Record.GetOrigin();
        applied.Stop().Unblock();
        const auto schemeShardActor = ResolveTablet(env.Runtime, env.Owner);
        auto* schemeShard = dynamic_cast<TSchemeShard*>(env.Runtime.FindActor(schemeShardActor));
        UNIT_ASSERT(schemeShard);
        env.Runtime.WaitFor("all but one participant acknowledged", [&] {
            const auto* tx = schemeShard->FindTx(TOperationId(TTxId(env.ModeTxIds.at(1)), 0));
            return tx && tx->ShardsInProgress.size() == 1;
        });
        polled.clear();
        env.Runtime.SimulateSleep(TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(polled.size(), 1);
        UNIT_ASSERT(polled.contains(lastTablet));
        const auto pending = env.Request(1, true);
        UNIT_ASSERT(!pending.GetReady());
        UNIT_ASSERT_STRING_CONTAINS(pending.GetIssue(), ToString(lastTablet));
        const auto diagnostic = pending.GetIssue();
        const auto first = diagnostic.find("; tablet ");
        UNIT_ASSERT(first != TString::npos);
        UNIT_ASSERT_VALUES_EQUAL(diagnostic.find("; tablet ", first + 1), TString::npos);
        proofs.Stop().Unblock();
        env.Runtime.Send(last.Release());
        env.Wait(1, true);
        env.Wait(2, false);
    }

    Y_UNIT_TEST(CancellationWindowRotatesPastUnansweredParticipants) {
        TFreezeEnv env;
        env.CreateTable("Table", 40);
        bool rejected = false;
        auto rejection = env.Runtime.AddObserver<TEvDataShard::TEvProposeTransactionResult>([&](auto& event) {
            auto& record = event->Get()->Record;
            if (!rejected && record.GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::PREPARED) {
                rejected = true;
                record.SetStatus(NKikimrTxDataShard::TEvProposeTransactionResult::ERROR);
            }
        });
        THashSet<ui64> firstWindow;
        THashSet<ui64> polled;
        auto requests = env.Runtime.AddObserver<TEvDataShard::TEvProposeTransactionAttach>([&](auto& event) {
            if (event->Get()->Record.GetDatabaseReadOnlyVersion() == 1) {
                const auto tablet = event->Get()->Record.GetTabletId();
                if (polled.size() < 32) {
                    firstWindow.insert(tablet);
                }
                polled.insert(tablet);
            }
        });
        TBlockEvents<TEvDataShard::TEvProposeTransactionAttachResult> proofs(env.Runtime, [&](const auto& event) {
            return firstWindow.contains(event->Get()->Record.GetTabletId());
        });
        env.CheckPending();
        env.Runtime.WaitFor("cancellation reaches participants beyond the blocked window", [&] {
            return polled.size() == 40;
        });
        UNIT_ASSERT(rejected);
        UNIT_ASSERT_VALUES_EQUAL(firstWindow.size(), 32);
        UNIT_ASSERT(!env.Request(1, true).GetReady());
        proofs.Stop().Unblock();
        env.Wait(1, true, Ydb::StatusIds::PRECONDITION_FAILED);
        env.CheckSchemaAvailable();
        rejection.Remove();
        env.Wait(2, true);
        env.Wait(3, false);
    }

}
