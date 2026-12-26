#include "tablet_info_helper.h"

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/blobstorage/dsproxy/mock/model.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/columnshard/blobs_action/abstract/gc.h>
#include <ydb/core/tx/columnshard/blobs_action/abstract/storages_manager.h>
#include <ydb/core/tx/columnshard/columnshard.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/engines/changes/ttl.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/default.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/maintenance/move_data/events.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/test_helper/controllers.h>
#include <ydb/core/tx/data_events/events.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/algorithm.h>

namespace NKikimr {

using namespace NTxUT;
using namespace NColumnShard;

namespace {

using NTestMoveData::MakeTabletInfo;
using EBackground = NYDBTest::ICSController::EBackground;

constexpr ui32 OldGroup = 2181038080;
constexpr ui32 NewGroup = 2181038081;
// A second historical group, for requests that name more than one.
constexpr ui32 MidGroup = 2181038082;
constexpr ui64 TabletId = TTestTxConfig::TxTablet0;
constexpr ui64 TableId = 1;
constexpr ui64 SecondTableId = 2;

TActorId BootTablet(TTestBasicRuntime& runtime, const TIntrusivePtr<TTabletStorageInfo>& info, const TActorId& launcher = {}) {
    auto setupInfo = MakeIntrusive<TTabletSetupInfo>(&CreateColumnShard, TMailboxType::Simple, ui32(0), TMailboxType::Simple, ui32(0));
    const TActorId actorId = runtime.Register(CreateTablet(launcher, info.Get(), setupInfo.Get(), 0), 0);
    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
    runtime.DispatchEvents(options);
    // EvBoot only starts boot: the shard stays in StateInit until its normalizers finish.
    runtime.DispatchEvents({}, TDuration::Seconds(1));
    return actorId;
}

// Portion data lives on channels 2+; the executor's vacuum leg moves the log and local DB.
std::vector<TLogoBlobID> LivePortionBlobs(const NFake::TProxyDS& proxy, const ui64 tabletId) {
    std::vector<TLogoBlobID> result;
    for (const auto& [id, blob] : proxy.AllMyBlobs()) {
        if (id.TabletID() == tabletId && id.Channel() >= 2 && !blob.DoNotKeep) {
            result.push_back(id);
        }
    }
    return result;
}

// Private event ids repeat across components, so the type id alone does not identify TEvWriteIndex.
const TEvPrivate::TEvWriteIndex* AsWriteIndex(const IEventHandle::TPtr& ev) {
    if (ev->GetTypeRewrite() != TEvPrivate::TEvWriteIndex::EventType || !ev->HasEvent()) {
        return nullptr;
    }
    return dynamic_cast<const TEvPrivate::TEvWriteIndex*>(ev->GetBase());
}

// The standard test controller forces one portion per metadata batch.
class TMixedRewriteController: public NYDBTest::NColumnShard::TController {
    ui64 DoGetMetadataRequestSoftMemoryLimit(ui64 defaultValue) const override {
        return defaultValue;
    }
};

class TGCTrackingController: public NYDBTest::NColumnShard::TController {
public:
    ui64 CompletedGCCount = 0;

protected:
    void DoOnAfterGCAction(const TColumnShard& shard, const NOlap::IBlobsGCAction& action) override {
        TController::DoOnAfterGCAction(shard, action);
        if (action.GetStorageId() == NOlap::IStoragesManager::DefaultStorageId) {
            ++CompletedGCCount;
        }
    }
};

class TMoveDataFixture {
public:
    TTestBasicRuntime Runtime;
    TIntrusivePtr<NFake::TProxyDS> OldGroupProxy = new NFake::TProxyDS(TGroupId::FromValue(OldGroup));
    TIntrusivePtr<NFake::TProxyDS> NewGroupProxy = new NFake::TProxyDS(TGroupId::FromValue(NewGroup));
    TIntrusivePtr<NFake::TProxyDS> MidGroupProxy = new NFake::TProxyDS(TGroupId::FromValue(MidGroup));
    NYDBTest::TControllers::TGuard<NYDBTest::NColumnShard::TController> Controller;
    TActorId Sender;
    // The cutter sends TEvCutTabletHistory here, so it must be a real actor.
    TActorId Launcher;

    // A non-empty schemaTxBody replaces the default standalone table of Table.Schema.
    explicit TMoveDataFixture(const bool moveDataEnabled = true, const TString& schemaTxBody = {})
        : Controller(SetupRuntime(moveDataEnabled))
    {
        // Without a real mediator the rewrite plan-step never ages, so set staleness to zero.
        Controller->SetOverrideMaxReadStaleness(TDuration::Zero());
        Launcher = Runtime.AllocateEdgeActor();
        TabletActorId = BootTablet(Runtime, MakeTabletInfo(TabletId, { { 0, OldGroup } }), Launcher);
        Sender = Runtime.AllocateEdgeActor();
        ReadStep = schemaTxBody.empty() ? SetupSchema(Runtime, Sender, TableId, Table) : SetupSchema(Runtime, Sender, schemaTxBody, SchemaTxId);
    }

    // The write id doubles as the tx id.
    void Write(const ui64 txId, const ui64 fromRow, const ui64 toRow, const ui64 tableId = TableId) {
        std::vector<ui64> writeIds;
        UNIT_ASSERT(
            WriteData(Runtime, Sender, TabletId, txId, tableId, MakeTestBlob({ fromRow, toRow }, Table.Schema), Table.Schema, &writeIds));
        ReadStep = ProposeCommit(Runtime, Sender, TabletId, txId, writeIds);
        PlanCommit(Runtime, Sender, TabletId, ReadStep, TSet<ui64>{ txId });
    }

    // A write whose commit never arrives, as when the tablet restarts before its result reaches the client.
    std::vector<ui64> WriteUncommitted(const ui64 writeId, const ui64 fromRow, const ui64 toRow, const ui64 lockId) {
        std::vector<ui64> writeIds;
        UNIT_ASSERT(WriteData(Runtime, Sender, TabletId, writeId, TableId, MakeTestBlob({ fromRow, toRow }, Table.Schema), Table.Schema,
            &writeIds, NEvWrite::EModificationType::Upsert, lockId));
        return writeIds;
    }

    // A lock whose commit was never proposed is aborted on boot, so a write that must stay uncommitted across a restart needs this first.
    void ProposeLockCommit(const ui64 txId, const std::vector<ui64>& writeIds, const ui64 lockId) {
        Y_UNUSED(ProposeCommit(Runtime, Sender, TabletId, txId, writeIds, lockId));
    }

    void PlanCommitWithRecoveredLock(const ui64 txId) {
        const auto step = Controller->GetTheOnlyShard()->GetSnapshotOrdering().GetMaxObservedStep() + 1;
        PlanWriteTx(Runtime, Sender, NOlap::TSnapshot(step, txId), /*waitResult=*/false);
        const auto result = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetTxId(), txId);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
    }

    // What kqp sends when it gives up on a proposal: the shard aborts the writes under the lock.
    void CancelProposedCommit(const ui64 txId) {
        Runtime.SendToPipe(TabletId, Sender, new TEvDataShard::TEvCancelTransactionProposal(txId), 0, GetPipeConfigWithRetries());
    }

    // Reassign past everything written so far: those portions stay behind in OldGroup.
    size_t ReassignPastWrittenData() {
        return ReassignPastWrittenData(*OldGroupProxy, *NewGroupProxy);
    }

    // Reassign past everything written so far into `from`: those portions stay behind there.
    size_t ReassignPastWrittenData(const NFake::TProxyDS& from, const NFake::TProxyDS& to) {
        const std::vector<TLogoBlobID> before = LivePortionBlobs(from, TabletId);
        UNIT_ASSERT_C(before.size(), "nothing was written into the group being left - the test would pass vacuously");
        ui32 fromGeneration = 0;
        for (const auto& id : before) {
            fromGeneration = Max(fromGeneration, id.Generation() + 1);
        }
        History.emplace_back(fromGeneration, to.GetGroupId().GetRawId());
        Restart();
        UNIT_ASSERT_VALUES_EQUAL_C(LivePortionBlobs(to, TabletId).size(), 0u, "no portion data may exist in the target group yet");
        return before.size();
    }

    // Boots the next generation with the current channel history, as Hive does after MoveData.
    void Restart() {
        Runtime.Send(new IEventHandle(TabletActorId, TabletActorId, new TKikimrEvents::TEvPoisonPill));
        TabletActorId = BootTablet(Runtime, MakeTabletInfo(TabletId, History), Launcher);
    }

    void RestartAndWaitForCut(ui32 channel) {
        auto& flags = Runtime.GetAppData().FeatureFlags;
        flags.SetEnableCutHistory(true);
        flags.SetEnableColumnshardCutHistory(true);
        flags.SetEnableColumnshardCutHistorySending(true);

        bool cut = false;
        auto observer = Runtime.AddObserver<TEvTablet::TEvCutTabletHistory>([&](auto& ev) {
            const auto& request = ev->Get()->Record;
            if (ev->Recipient == Launcher && request.GetGroupID() == OldGroup && request.GetChannel() == channel) {
                cut = true;
            }
        });
        Restart();
        for (ui32 i = 0; i < 30 && !cut; ++i) {
            Wakeup(Runtime, Sender, TabletId);
            Runtime.SimulateSleep(TDuration::Seconds(1));
        }
        UNIT_ASSERT_C(cut, "CutHistory missed the evacuated interval after restart");
    }

    size_t WriteAndReassignPastData() {
        Write(1, 0, 1000);
        Controller->WaitCompactions(TDuration::Seconds(10));
        return ReassignPastWrittenData();
    }

    auto DropTable() {
        return SetupSchema(Runtime, Sender, TTestSchema::DropTableTxBody(TableId, 2), 1001);
    }

    void WriteAndReassignTwoTables() {
        const auto create = TTestSchema::CreateTableTxBody(SecondTableId, false, Table.Schema, Table.Pk, {}, /*generation=*/1);
        Y_UNUSED(SetupSchema(Runtime, Sender, create, SchemaTxId + 1));
        Write(1, 0, 1000);
        Write(2, 0, 1000, SecondTableId);
        Controller->WaitCompactions(TDuration::Seconds(10));
        ReassignPastWrittenData();
    }

    size_t DropTableDuringRewrite() {
        TBlockEvents<IEventHandle> rewrites(Runtime, [](const auto& ev) {
            const auto* writeIndex = AsWriteIndex(ev);
            return writeIndex && writeIndex->GetPutStatus() == NKikimrProto::OK &&
                   std::dynamic_pointer_cast<NOlap::TTTLColumnEngineChanges>(writeIndex->IndexChanges);
        });
        StartMove();
        UNIT_ASSERT(!DriveGate(150, {}, [&] {
            return !rewrites.empty();
        }));
        UNIT_ASSERT(!rewrites.empty());
        UNIT_ASSERT(!LivePortionBlobs(*NewGroupProxy, TabletId).empty());
        auto changes = AsWriteIndex(rewrites.front())->IndexChanges;
        DropTable();
        rewrites.Stop().Unblock();

        Runtime.WaitFor("rewrite cancelled before publication", [&] {
            return changes->IsAborted();
        }, TDuration::Seconds(10));
        THashSet<TInternalPathId> paths;
        for (const auto& portion : changes->GetPortionsToAccess()) {
            paths.insert(portion->GetPathId());
        }
        changes.reset();
        AssertSuccess(WaitForCleanupAndResponse(150));
        return paths.size();
    }

    void DropTableWithPendingDeletes() {
        Controller->DisableBackground(EBackground::GC);
        const auto& index = Controller->GetTheOnlyShard()->GetIndexAs<NOlap::TColumnEngineForLogs>();
        UNIT_ASSERT_VALUES_EQUAL(index.GetTables().size(), 1u);
        const auto granule = index.GetTables().begin()->second;
        const auto dropStep = DropTable();
        for (ui32 i = 0; i < 60 && !granule->IsErasable(); ++i) {
            AdvanceMediatorTime(Runtime, Sender, dropStep.Val() + i + 1);
            Wakeup(Runtime, Sender, TabletId);
            Runtime.SimulateSleep(TDuration::Seconds(1));
        }
        UNIT_ASSERT(granule->IsErasable());
        const auto storage = Controller->GetTheOnlyShard()->GetStoragesManager()->GetDefaultOperator();
        const auto blobs = LivePortionBlobs(*OldGroupProxy, TabletId);
        UNIT_ASSERT(!blobs.empty());
        UNIT_ASSERT(storage->HasToDelete(NOlap::TUnifiedBlobId(OldGroup, blobs.front()), static_cast<NOlap::TTabletId>(TabletId)));
    }

    TAutoPtr<IEventHandle> HoldTargetGCCompletion() {
        TAutoPtr<IEventHandle> held;
        auto observer = Runtime.AddObserver<TEvPrivate::TEvGarbageCollectionFinished>([&](auto& ev) {
            const auto& deletes = ev->Get()->Action->GetBlobsToRemove().GetDirect();
            for (auto it = deletes.GetIterator(); it.IsValid(); ++it) {
                if (it.GetBlobId().GetDsGroup() == OldGroup) {
                    held.Reset(ev.Release());
                    break;
                }
            }
        });
        Controller->EnableBackground(EBackground::GC);
        DriveGate(150, {}, [&] {
            return !!held;
        });
        UNIT_ASSERT(held);
        return held;
    }

    // Stand in for the mediator so cleanup can advance past the rewrite's removal snapshot.
    TEvTablet::TEvMoveDataResponse::TPtr WaitForCleanupAndResponse(ui32 steps, TActorId recipient = {}) {
        return DriveGate(steps, [&](ui32) {
            AdvanceMediatorTime(Runtime, Sender, Runtime.GetCurrentTime().MilliSeconds());
        },
            {}, recipient);
    }

    TEvTablet::TEvMoveDataResponse::TPtr StartMoveAndDriveGate() {
        StartMove();
        return WaitForCleanupAndResponse(150);
    }

    void StartMove(const std::vector<ui32>& groups = { OldGroup }) {
        StartMove(Sender, groups);
    }

    void StartMove(const TActorId& sender, const std::vector<ui32>& groups) {
        Runtime.SendToPipe(TabletId, sender, new TEvTablet::TEvMoveData(groups), 0, GetPipeConfigWithRetries());
    }

    void WaitForFirstGC() {
        // GC is paused before restart so the observer sees the current-generation barrier.
        auto* controller = NYDBTest::TControllers::GetControllerAs<TGCTrackingController>();
        UNIT_ASSERT(controller);
        UNIT_ASSERT(!NYDBTest::TControllers::GetColumnShardController()->IsBackgroundEnabled(EBackground::GC));
        ui64 completedAfterBarrier = 0;
        auto observer = Runtime.AddObserver<TEvBlobStorage::TEvCollectGarbage>([&](TEvBlobStorage::TEvCollectGarbage::TPtr& ev) {
            const auto& request = *ev->Get();
            if (request.TabletId == TabletId && request.Channel >= 2 && request.Collect &&
                request.CollectGeneration >= controller->GetTheOnlyShard()->Generation()) {
                completedAfterBarrier = controller->CompletedGCCount + 1;
            }
        });
        controller->EnableBackground(EBackground::GC);
        DriveGate(150, {}, [&] {
            return completedAfterBarrier && controller->CompletedGCCount >= completedAfterBarrier;
        });
        UNIT_ASSERT_C(completedAfterBarrier && controller->CompletedGCCount >= completedAfterBarrier,
            "the current-generation GC barrier was not committed");
    }

    // Each step is a wakeup, which reruns the background work and the MoveData gate.
    TEvTablet::TEvMoveDataResponse::TPtr DriveGate(
        const ui32 steps, const std::function<void(ui32)>& onStep = {}, const std::function<bool()>& stopWhen = {}, TActorId recipient = {}) {
        TEvTablet::TEvMoveDataResponse::TPtr response;
        for (ui32 i = 0; i < steps && !response && !(stopWhen && stopWhen()); ++i) {
            Wakeup(Runtime, Sender, TabletId);
            Runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
            if (onStep) {
                onStep(i);
            }
            response = Runtime.GrabEdgeEventIf<TEvTablet::TEvMoveDataResponse>(
                recipient ? recipient : Sender, [](const TEvTablet::TEvMoveDataResponse::TPtr&) {
                    return true;
                }, TDuration::MilliSeconds(100));
        }
        return response;
    }

    // Drives the gate with one extra write at ExtraWriteStep, which advances minSnapshotForNewReads.
    TEvTablet::TEvMoveDataResponse::TPtr DriveGateWithWrite(
        const ui32 steps, const ui64 txId, const ui64 fromRow, const ui64 toRow, const std::function<bool()>& stopWhen = {}) {
        return DriveGate(steps, [&](const ui32 i) {
            if (i == ExtraWriteStep) {
                Write(txId, fromRow, toRow);
            }
        }, stopWhen);
    }

    void AssertSuccess(const TEvTablet::TEvMoveDataResponse::TPtr& response) const {
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(response->Get()->Record.GetStatus()), static_cast<int>(NKikimrTabletBase::TEvMoveDataResponse::Success));
    }

    // Reads at (ReadStep, 1), which skips a write committed in the latest plan step.
    ui64 ReadRows(ui64 tableId = TableId) {
        return ReadAllAsBatch(Runtime, tableId, NOlap::TSnapshot(ReadStep.Val(), 1), Table.Schema)->num_rows();
    }

private:
    static constexpr ui64 SchemaTxId = 10;
    static constexpr ui32 ExtraWriteStep = 25;
    TActorId TabletActorId;
    TestTableDescription Table;
    TPlanStep ReadStep;
    // Channel history as Hive would carry it: one entry per ReassignPastWrittenData.
    std::vector<std::pair<ui32, ui32>> History{ { 0, OldGroup } };

    NYDBTest::TControllers::TGuard<NYDBTest::NColumnShard::TController> SetupRuntime(const bool moveDataEnabled) {
        Runtime.SetScheduledLimit(10'000);
        TTester::Setup(Runtime, { new NFake::TProxyDS(TGroupId::FromValue(0)), OldGroupProxy, NewGroupProxy, MidGroupProxy,
                                    new NFake::TProxyDS(TGroupId::FromValue(Max<ui32>())) });
        auto previous = Runtime.SetScheduledEventFilter({});
        Runtime.SetScheduledEventFilter(
            [previous](TTestActorRuntimeBase& r, TAutoPtr<IEventHandle>& event, TDuration delay, TInstant& deadline) {
                if (event->HasEvent() && dynamic_cast<TEvFindEmptyHistoryIntervals::TEvContinue*>(event->GetBase())) {
                    return false;
                }
                return previous(r, event, delay, deadline);
            });
        Runtime.GetAppData().FeatureFlags.SetEnableColumnshardMoveData(moveDataEnabled);
        // A controller the test registered before the runtime came up is adopted, as TWaitCompactionController requires.
        if (NYDBTest::TControllers::GetControllerAs<NYDBTest::NColumnShard::TController>()) {
            return std::dynamic_pointer_cast<NYDBTest::NColumnShard::TController>(NYDBTest::TControllers::GetColumnShardController());
        }
        return NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
    }
};

// InitShard with tier "warm" and a MIN_MAX index kept in __DEFAULT storage, so the index blob stays in BlobStorage after tiering.
TString TieredSchemaTxBody(const TTestSchema::TTableSpecials& specials) {
    static constexpr ui32 kBsIndexId = 3000;
    NKikimrTxColumnShard::TSchemaTxBody tx;
    auto* initShard = tx.MutableInitShard();
    initShard->SetOwnerPath("/Root/olap");
    initShard->SetOwnerPathId(TableId);
    auto* tableProto = initShard->AddTables();
    TSchemeShardLocalPathId::FromRawValue(TableId).ToProto(*tableProto);
    auto* schemaProto = tableProto->MutableSchema();
    TTestSchema::InitSchema(TTestSchema::YdbSchema(), TTestSchema::YdbPkSchema(), specials, schemaProto);
    // MIN_MAX index on timestamp (column 1), __DEFAULT storage, InheritPortionStorage=false.
    const auto index = std::make_shared<NOlap::NIndexes::NMinMax::TIndexMeta>(kBsIndexId, "ts_min_max_bs",
        NOlap::IStoragesManager::DefaultStorageId, /*inheritPortionStorage=*/false, /*columnId=*/1,
        NOlap::NIndexes::TReadDataExtractorContainer(std::make_shared<NOlap::NIndexes::TDefaultDataExtractor>()));
    *schemaProto->AddIndexes() = NOlap::NIndexes::TIndexMetaContainer(index).SerializeToProto();
    TTestSchema::InitTiersAndTtl(specials, tableProto->MutableTtlSettings());
    TString txBody;
    Y_PROTOBUF_SUPPRESS_NODISCARD tx.SerializeToString(&txBody);
    return txBody;
}

void RunMoveDataToCompletion(const bool moveDataEnabled) {
    TMoveDataFixture f(moveDataEnabled);
    const size_t oldBlobs = f.WriteAndReassignPastData();

    const auto response = f.StartMoveAndDriveGate();
    f.AssertSuccess(response);

    // Success must mean rewritten, not merely empty queues: only the move puts data in NewGroup.
    const size_t movedBlobs = LivePortionBlobs(*f.NewGroupProxy, TabletId).size();
    if (moveDataEnabled) {
        UNIT_ASSERT_C(movedBlobs, "answered Success without rewriting any of the " << oldBlobs << " portion blobs out of the old group");
    } else {
        UNIT_ASSERT_VALUES_EQUAL_C(movedBlobs, 0u, "the disabled feature flag still rewrote portions");
    }
    f.Write(2, 1000, 1001);
    UNIT_ASSERT_VALUES_EQUAL(f.ReadRows(), 1000);
    f.Restart();
    UNIT_ASSERT_VALUES_EQUAL(f.ReadRows(), 1000);
}

// A prepared write survives restart; its blobs must keep the move pending after the first GC.
ui64 RunMoveWithPreparedWrite(const bool commit) {
    auto controller = NYDBTest::TControllers::RegisterCSControllerGuard<TGCTrackingController>();
    TMoveDataFixture f;
    f.Write(1, 0, 1000);
    const auto writeIds = f.WriteUncommitted(100, 5000, 5010, 7);
    f.Controller->WaitCompactions(TDuration::Seconds(10));
    // Leave the proposal unplanned so recovery preserves the uncommitted write.
    f.ProposeLockCommit(3, writeIds, 7);
    f.Controller->DisableBackground(EBackground::GC);
    f.ReassignPastWrittenData();
    // Keep acknowledgements are durable; the prepared portion must still be tracked.
    f.WaitForFirstGC();

    f.StartMove();
    UNIT_ASSERT_C(!f.DriveGateWithWrite(150, 2, 1000, 1001), "answered Success while an uncommitted write held blobs in the old group");

    if (commit) {
        f.PlanCommitWithRecoveredLock(3);
    } else {
        f.CancelProposedCommit(3);
    }
    f.Write(4, 1001, 1002);
    const auto response = f.WaitForCleanupAndResponse(150);
    UNIT_ASSERT_C(response, "no TEvMoveDataResponse after the prepared write was resolved");
    f.AssertSuccess(response);
    // Write 4 lands in the plan step ReadRows skips.
    return f.ReadRows();
}

}   // namespace

// Whole chain: TEvMoveData -> selection -> accessor metadata -> rewrite -> response.
Y_UNIT_TEST_SUITE(TColumnShardMoveDataE2E) {
    Y_UNIT_TEST(MoveDataRewritesPortionsAndAnswersHive) {
        RunMoveDataToCompletion(/*moveDataEnabled=*/true);
    }

    Y_UNIT_TEST(MoveDataDisabledLeavesPortionsInPlace) {
        RunMoveDataToCompletion(/*moveDataEnabled=*/false);
    }

    Y_UNIT_TEST(CompletedSessionCanStartAnotherWithoutReboot) {
        TMoveDataFixture f;
        f.Controller->DisableBackground(EBackground::TTL);
        f.WriteAndReassignPastData();

        // An empty first request still runs vacuum and leaves a clean session boundary.
        f.StartMove({});
        const auto empty = f.DriveGate(150);
        f.AssertSuccess(empty);
        UNIT_ASSERT(LivePortionBlobs(*f.NewGroupProxy, TabletId).empty());

        const auto first = f.StartMoveAndDriveGate();
        UNIT_ASSERT_C(first, "the first session must complete");
        f.AssertSuccess(first);

        f.StartMove({ NewGroup });
        const auto refused = f.DriveGate(20);
        UNIT_ASSERT(refused);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(refused->Get()->Record.GetStatus()),
            static_cast<int>(NKikimrTabletBase::TEvMoveDataResponse::ErrorGroupIdMismatch));

        // No new plan step: unrelated new-group retirees remain but must not hold another move of the drained group.
        f.StartMove();
        const auto next = f.DriveGate(150);
        UNIT_ASSERT_C(next, "a completed or refused request must not prevent another session in the same incarnation");
        f.AssertSuccess(next);
        f.Write(2, 1000, 1001);
        UNIT_ASSERT_VALUES_EQUAL(f.ReadRows(), 1000u);
    }

    Y_UNIT_TEST(RewriteReportsNotEnoughSpaceOnYellowStop) {
        TMoveDataFixture f;
        f.WriteAndReassignPastData();
        f.Controller->DisableBackground(EBackground::Compaction);
        f.Controller->DisableBackground(EBackground::TTL);
        f.NewGroupProxy->SetStorageStatusFlags(
            TStorageStatusFlags(NKikimrBlobStorage::StatusIsValid | NKikimrBlobStorage::StatusDiskSpaceYellowStop));
        f.Write(2, 1000, 1001);
        f.StartMove();
        const auto response = f.Runtime.GrabEdgeEvent<TEvTablet::TEvMoveDataResponse>(f.Sender, TDuration::Seconds(10));
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(response->Get()->Record.GetStatus()), static_cast<int>(NKikimrTabletBase::TEvMoveDataResponse::NotEnoughSpace));
    }

    Y_UNIT_TEST(RestartIgnoresAnUndeliveredScanBatch) {
        TMoveDataFixture f;
        f.WriteAndReassignPastData();
        TAutoPtr<IEventHandle> held;
        auto observer = f.Runtime.AddObserver<TEvMoveData::TEvBatch>([&](TEvMoveData::TEvBatch::TPtr& ev) {
            if (!held) {
                held.Reset(ev.Release());
            }
        });
        f.StartMove();
        UNIT_ASSERT(!f.DriveGate(150, {}, [&] {
            return !!held;
        }));
        UNIT_ASSERT(held);
        observer.Remove();
        f.Restart();
        f.Runtime.Send(held.Release());
        f.AssertSuccess(f.StartMoveAndDriveGate());
    }

    // A second request naming a further historical group is merged on receipt, so the answer covers both groups.
    Y_UNIT_TEST(OverlappingRequestsFinishInArrivalOrder) {
        TMoveDataFixture f;
        f.Controller->DisableBackground(EBackground::TTL);
        f.Write(1, 0, 1000);
        f.Controller->WaitCompactions(TDuration::Seconds(10));
        // Compaction off from here: a boot-time merge would otherwise carry both batches into the active group.
        f.Controller->DisableBackground(EBackground::Compaction);
        f.ReassignPastWrittenData(*f.OldGroupProxy, *f.MidGroupProxy);
        f.Write(2, 1000, 2000);
        f.ReassignPastWrittenData(*f.MidGroupProxy, *f.NewGroupProxy);
        UNIT_ASSERT_C(LivePortionBlobs(*f.MidGroupProxy, TabletId).size(), "the second batch must have landed in MidGroup");

        TAutoPtr<IEventHandle> firstBatch;
        TActorId firstWorker;
        TAutoPtr<IEventHandle> secondBatch;
        TActorId secondWorker;
        auto observer = f.Runtime.AddObserver<TEvMoveData::TEvBatch>([&](TEvMoveData::TEvBatch::TPtr& ev) {
            if (!firstWorker) {
                firstWorker = ev->Sender;
                firstBatch.Reset(ev.Release());
            } else if (ev->Sender != firstWorker && !secondWorker) {
                secondWorker = ev->Sender;
                secondBatch.Reset(ev.Release());
            }
        });
        f.StartMove({ OldGroup });
        UNIT_ASSERT(!f.DriveGate(60, {}, [&] {
            return !!firstBatch;
        }));
        UNIT_ASSERT(firstBatch);
        f.Write(3, 2000, 2001);

        const auto secondSender = f.Runtime.AllocateEdgeActor();
        f.StartMove(secondSender, { MidGroup });
        UNIT_ASSERT(!f.DriveGate(10, {}, {}, secondSender));
        UNIT_ASSERT(!secondWorker);
        f.Runtime.Send(firstBatch.Release());
        f.AssertSuccess(f.WaitForCleanupAndResponse(200));

        UNIT_ASSERT(!f.DriveGate(60, {}, [&] {
            return !!secondBatch;
        }, secondSender));
        UNIT_ASSERT(secondBatch);
        f.Runtime.Send(secondBatch.Release());
        f.AssertSuccess(f.WaitForCleanupAndResponse(200, secondSender));
        // Advance the read watermark past both rewrites so cleanup can run.
        f.Write(4, 3000, 3001);
        f.DriveGate(150, {}, [&] {
            return LivePortionBlobs(*f.OldGroupProxy, TabletId).empty() && LivePortionBlobs(*f.MidGroupProxy, TabletId).empty();
        });
        UNIT_ASSERT(LivePortionBlobs(*f.OldGroupProxy, TabletId).empty());
        UNIT_ASSERT(LivePortionBlobs(*f.MidGroupProxy, TabletId).empty());
        // Writes 1-3 are visible at ReadStep; write 4 sits in the latest plan step and is skipped.
        UNIT_ASSERT_VALUES_EQUAL(f.ReadRows(), 2001);
        f.Restart();
        UNIT_ASSERT_VALUES_EQUAL(f.ReadRows(), 2001);
    }

    // A recovered simple lock is broken when its commit is planned.
    Y_UNIT_TEST(SuccessAfterRecoveredCommitIsRejected) {
        UNIT_ASSERT_VALUES_EQUAL(RunMoveWithPreparedWrite(/*commit=*/true), 1001);
    }

    // Aborting the prepared write releases its MoveData obligation.
    Y_UNIT_TEST(SuccessAfterPreparedWriteAborts) {
        UNIT_ASSERT_VALUES_EQUAL(RunMoveWithPreparedWrite(/*commit=*/false), 1001);
    }

    // An uncommitted write whose blobs are already in the new group must not hold the move back.
    Y_UNIT_TEST(UncommittedWriteInTheNewGroupDoesNotHoldSuccess) {
        TMoveDataFixture f;
        f.WriteAndReassignPastData();
        f.WriteUncommitted(100, 5000, 5010, 7);

        const auto response = f.StartMoveAndDriveGate();
        UNIT_ASSERT_C(response, "an uncommitted write outside the moved group held the answer back");
        f.AssertSuccess(response);
    }

    Y_UNIT_TEST(WaitsForTargetDeletesAfterTableDrop) {
        TMoveDataFixture f;
        f.WriteAndReassignPastData();
        f.DropTableWithPendingDeletes();
        f.StartMove();
        UNIT_ASSERT_C(!f.DriveGate(30), "Success before GC collected the dropped table's blobs");
        f.Controller->EnableBackground(EBackground::GC);
        f.AssertSuccess(f.DriveGate(150));
        UNIT_ASSERT(LivePortionBlobs(*f.OldGroupProxy, TabletId).empty());
    }

    Y_UNIT_TEST(OnlyTargetGroupWaitsForInFlightGC) {
        TMoveDataFixture f;
        f.WriteAndReassignPastData();
        f.DropTableWithPendingDeletes();
        auto held = f.HoldTargetGCCompletion();

        f.StartMove({ MidGroup });
        f.AssertSuccess(f.DriveGate(150));
        f.StartMove({ OldGroup });
        UNIT_ASSERT_C(!f.DriveGate(30), "Success before the target GC transaction completed");
        f.Runtime.Send(held.Release());
        f.AssertSuccess(f.DriveGate(150));
    }

    Y_UNIT_TEST(WaitsForMediatorTimeAfterRestart) {
        TMoveDataFixture f;
        TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult> replies(f.Runtime);
        f.WriteAndReassignPastData();
        UNIT_ASSERT(!replies.empty());
        f.StartMove();
        UNIT_ASSERT(!f.DriveGate(10));
        UNIT_ASSERT(LivePortionBlobs(*f.NewGroupProxy, TabletId).empty());

        replies.Stop().Unblock();
        f.AssertSuccess(f.WaitForCleanupAndResponse(150));
    }

    Y_UNIT_TEST(DropTableAfterRewritePutCollectsReplacementBlobs) {
        TMoveDataFixture f;
        f.Controller->DisableBackground(EBackground::TTL);
        f.WriteAndReassignPastData();
        f.DropTableDuringRewrite();
        // A same-generation delete can cancel Keep. First GC advances the barrier even on a quiet group.
        f.Restart();
        f.DriveGate(150, {}, [&] {
            return LivePortionBlobs(*f.NewGroupProxy, TabletId).empty();
        });
        UNIT_ASSERT_C(LivePortionBlobs(*f.NewGroupProxy, TabletId).empty(), "replacement blobs survived DROP TABLE");
    }

    Y_UNIT_TEST(DropCancelsMixedRewriteAndRetriesSurvivingTable) {
        auto controller = NYDBTest::TControllers::RegisterCSControllerGuard<TMixedRewriteController>();
        TMoveDataFixture f(true, TTestSchema::CreateInitShardTxBody(TableId, false, TTestSchema::YdbSchema(), TTestSchema::YdbPkSchema()));
        f.Controller->DisableBackground(EBackground::TTL);
        f.WriteAndReassignTwoTables();
        UNIT_ASSERT_VALUES_EQUAL(f.DropTableDuringRewrite(), 2u);
        UNIT_ASSERT(LivePortionBlobs(*f.OldGroupProxy, TabletId).empty());
        f.Write(3, 1000, 1001, SecondTableId);
        UNIT_ASSERT_VALUES_EQUAL(f.ReadRows(SecondTableId), 1000u);
    }

    Y_UNIT_TEST(SuccessAfterTargetDeletesAreCollectedSurvivesRestart) {
        TMoveDataFixture f;
        f.Controller->DisableBackground(EBackground::TTL);
        f.Write(1, 0, 1000);
        f.Controller->WaitCompactions(TDuration::Seconds(10));
        f.Controller->DisableBackground(EBackground::Compaction);
        f.Controller->DisableBackground(EBackground::GC);
        UNIT_ASSERT_GT(f.ReassignPastWrittenData(), 1u);
        const auto oldBlobs = LivePortionBlobs(*f.OldGroupProxy, TabletId);
        const NOlap::TUnifiedBlobId heldBlob(OldGroup, oldBlobs.front());
        auto tracker = f.Controller->GetTheOnlyShard()->GetStoragesManager()->GetDefaultOperator()->GetBlobsTracker();
        tracker->UseBlob(heldBlob);

        // Blob PUTs have finished, but the replacement metadata and Keep intents are not committed yet.
        bool holdRewrite = true;
        std::vector<TAutoPtr<IEventHandle>> heldRewrites;
        auto observer = f.Runtime.AddObserver<IEventHandle>([&](IEventHandle::TPtr& ev) {
            const auto* writeIndex = AsWriteIndex(ev);
            if (holdRewrite && writeIndex && std::dynamic_pointer_cast<NOlap::TTTLColumnEngineChanges>(writeIndex->IndexChanges)) {
                heldRewrites.emplace_back(ev.Release());
            }
        });
        f.Controller->DisableBackground(EBackground::Cleanup);
        f.StartMove();
        UNIT_ASSERT_C(!f.DriveGate(150, {}, [&] {
            return !heldRewrites.empty();
        }), "Success before the rewrite committed");
        UNIT_ASSERT_C(!heldRewrites.empty(), "no rewrite was intercepted before its local DB transaction");
        UNIT_ASSERT_C(!f.DriveGate(120), "Success while the rewrite transaction was still held");

        holdRewrite = false;
        for (auto& ev : heldRewrites) {
            f.Runtime.Send(ev.Release());
        }
        UNIT_ASSERT_C(!f.DriveGateWithWrite(150, 2, 0, 1), "Success while cleanup was disabled");
        f.Controller->EnableBackground(EBackground::Cleanup);
        UNIT_ASSERT_C(!f.DriveGate(150), "Success while target deletes were still pending");
        f.Controller->EnableBackground(EBackground::GC);
        UNIT_ASSERT_C(!f.DriveGate(150, {}, [&] {
            return LivePortionBlobs(*f.OldGroupProxy, TabletId).size() == 1;
        }), "Success before GC collected the held blob");
        UNIT_ASSERT_VALUES_EQUAL(LivePortionBlobs(*f.OldGroupProxy, TabletId), std::vector<TLogoBlobID>{ heldBlob.GetLogoBlobId() });
        UNIT_ASSERT(!f.DriveGate(10));
        tracker->FreeBlob(heldBlob);
        const auto response = f.DriveGate(150);
        f.AssertSuccess(response);
        UNIT_ASSERT_C(LivePortionBlobs(*f.OldGroupProxy, TabletId).empty(), "old blobs still live at Success");
        UNIT_ASSERT_C(!LivePortionBlobs(*f.NewGroupProxy, TabletId).empty(), "no replacement blobs were written");
        UNIT_ASSERT_VALUES_EQUAL(f.ReadRows(), 1000);

        f.RestartAndWaitForCut(heldBlob.Channel());
        UNIT_ASSERT_VALUES_EQUAL(f.ReadRows(), 1000);
    }

    // MoveData must rewrite index blobs (InheritPortionStorage=false) left in BlobStorage by a tiered portion.
    Y_UNIT_TEST(MoveDataMovesIndexBlobsOfTieredPortion) {
        // TWaitCompactionController must be registered before the runtime is set up, so the fixture adopts it.
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NOlap::TWaitCompactionController>();
        csController->DisableBackground(EBackground::TTL);
        csController->SetSkipSpecialCheckForEvict(true);
        TTestSchema::TTableSpecials specials;
        {
            TTestSchema::TStorageTier warm("warm");
            warm.EvictAfter = TDuration::Zero();
            specials.Tiers.push_back(warm);
        }
        TMoveDataFixture f(/*moveDataEnabled=*/true, TieredSchemaTxBody(specials));

        // Write 1000 rows and wait for compaction to produce a single compacted portion.
        f.Write(1, 0, 1000);
        csController->WaitCompactions(TDuration::Seconds(10));

        // Apply tier config and enable TTL so the compacted portion is tiered to S3.
        csController->OverrideTierConfigs(f.Runtime, f.Sender, TTestSchema::BuildSnapshot(specials));
        csController->EnableBackground(EBackground::TTL);

        // Kick the tablet so tiering actualization runs immediately.
        ForwardToTablet(f.Runtime, TabletId, f.Sender, new TEvPrivate::TEvPeriodicWakeup());

        // Wait for TTL to start and then finish (export + BlobStorage delete-intent commit).
        {
            const TInstant deadline = TInstant::Now() + TDuration::Seconds(30);
            while (csController->GetTTLStartedCounter().Val() == 0 && TInstant::Now() < deadline) {
                f.Runtime.SimulateSleep(TDuration::Seconds(1));
            }
            UNIT_ASSERT_C(csController->GetTTLStartedCounter().Val() > 0, "TTL never started");
            while (csController->GetTTLFinishedCounter().Val() < csController->GetTTLStartedCounter().Val() && TInstant::Now() < deadline) {
                f.Runtime.SimulateSleep(TDuration::Seconds(1));
            }
            UNIT_ASSERT_C(
                csController->GetTTLFinishedCounter().Val() == csController->GetTTLStartedCounter().Val(), "TTL started but never finished");
        }

        // Allow GC to set the DoNotKeep flags on the exported column blobs.
        f.Runtime.SimulateSleep(TDuration::Seconds(3));
        csController->WaitCompactions(TDuration::Seconds(5));

        // Column blobs are in S3; the MIN_MAX index blob (DefaultStorage) remains live in OldGroup.
        UNIT_ASSERT_C(
            LivePortionBlobs(*f.OldGroupProxy, TabletId).size(), "expected index blobs to remain in OldGroup after tiering, but found none");
        f.ReassignPastWrittenData();

        f.StartMove();
        const auto response = f.WaitForCleanupAndResponse(200);
        UNIT_ASSERT_C(response, "no TEvMoveDataResponse: MoveData never completed");
        f.AssertSuccess(response);
        // Advance the read watermark so the old index blobs can be collected.
        f.Write(2, 1000, 1001);
        f.DriveGate(150, {}, [&] {
            return LivePortionBlobs(*f.OldGroupProxy, TabletId).empty();
        });
        UNIT_ASSERT_C(LivePortionBlobs(*f.OldGroupProxy, TabletId).empty(), "tiered index blobs remained in the old group");
        UNIT_ASSERT_VALUES_EQUAL_C(f.ReadRows(), 1000, "the table must still be readable after the move");
    }
}

}   // namespace NKikimr
