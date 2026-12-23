#include <ydb/core/base/memory_controller_iface.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/data_accessor/cache_policy/policy.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/portions/compacted.h>
#include <ydb/core/tx/columnshard/engines/reader/actor/actor.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/operations/events.h>
#include <ydb/core/tx/columnshard/overload_manager/overload_manager_service.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/test_helper/shard_reader.h>
#include <ydb/core/tx/columnshard/test_helper/shard_writer.h>
#include <ydb/core/tx/columnshard/test_helper/test_combinator.h>
#include <ydb/core/tx/columnshard/transactions/operators/ev_write/sync.h>

#include <util/generic/is_in.h>

namespace NKikimr::NColumnShard {

using namespace NTxUT;

namespace {

using TOverload = NOverload::TOverloadManagerServiceOperator;

constexpr ui64 TableId = 1;
constexpr ui64 TxId = 100;
constexpr ui64 SchemaTxId = TxId + 1;
constexpr ui64 SecondTxId = TxId + 2;
constexpr ui64 PeerTabletId = TTestTxConfig::TxTablet0 + 1;
constexpr auto Timeout = TDuration::Seconds(10);

class TTestShard {
    using TController = NYDBTest::NColumnShard::TController;

public:
    NYDBTest::TControllers::TGuard<TController> Controller = NYDBTest::TControllers::RegisterCSControllerGuard<TController>();
    TTestBasicRuntime Runtime;
    TActorId Sender;
    TestTableDescription Table;

    TTestShard() {
        TTester::Setup(Runtime);
        Sender = Runtime.AllocateEdgeActor();
        Y_UNUSED(PrepareTablet(Runtime, TableId, Table.Schema, Table.Pk.size(), Table.Standalone));
    }

    const TColumnShard& Tablet() {
        return *Controller->GetTheOnlyShard();
    }

    void RebootWithBlockedCoordinator(TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult>& replies) {
        RebootTablet(Runtime, TTestTxConfig::TxTablet0, Sender);
        Runtime.WaitFor("blocked coordinator reply", [&] {
            return !replies.empty();
        }, Timeout);
    }

    void RestartAndWaitForMediator() {
        const ui64 step = Tablet().GetSnapshotOrdering().GetMaxObservedStep() + 10;
        RebootTablet(Runtime, TTestTxConfig::TxTablet0, Sender);
        AdvanceMediatorTime(Runtime, Sender, step);
        Runtime.WaitFor("mediator caught up", [&] {
            return Tablet().GetSnapshotOrdering().GetMaxObservedStep() >= step;
        }, Timeout);
    }

    auto BlockCommitCompletion() {
        return TBlockEvents<TEvTablet::TEvCommitResult>(Runtime, [this](const auto& ev) {
            if (ev->Get()->TabletID != TTestTxConfig::TxTablet0) {
                return false;
            }
            const auto& controller = Tablet().GetProgressTxController();
            return controller.HasPendingTx() && !controller.GetNextTxToExecute();
        });
    }

    auto BlockNoTxEnqueueCompletion() {
        return TBlockEvents<TEvTablet::TEvCommitResult>(Runtime, [this](const auto& ev) {
            if (ev->Get()->TabletID != TTestTxConfig::TxTablet0) {
                return false;
            }
            return Tablet().GetProgressTxController().GetLastPendingNoTxSnapshot().has_value();
        });
    }

    TPlanStep ProposeSchemaV2() {
        NKikimrTxColumnShard::TSchemaTxBody tx;
        UNIT_ASSERT(tx.ParseFromString(TTestSchema::AlterTableTxBody(TableId, true, 2, Table.Schema, Table.Pk, {})));
        tx.MutableAlterTable()->MutableSchema()->SetVersion(2);
        return ProposeSchemaTx(Runtime, Sender, tx.SerializeAsString(), TxId);
    }

    TPlanStep PrepareTwoWrites() {
        const auto& schema = Table.Schema;
        UNIT_ASSERT(WriteData(Runtime, Sender, SecondTxId, TableId, MakeTestBlob({ 1, 2 }, schema), schema, false, nullptr,
            NEvWrite::EModificationType::Replace, SecondTxId));
        auto write = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender);
        UNIT_ASSERT_VALUES_EQUAL(write->Get()->Record.TxLocksSize(), 1);
        TShardWriter writer(Runtime, TTestTxConfig::TxTablet0, TableId, SecondTxId);
        UNIT_ASSERT_VALUES_EQUAL(
            writer.StartCommitWithLock(SecondTxId, write->Get()->Record.GetTxLocks(0)), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);

        std::vector<ui64> writeIds;
        UNIT_ASSERT(WriteData(Runtime, Sender, TxId, TableId, MakeTestBlob({ 0, 1 }, schema), schema, true, &writeIds));
        return ProposeCommit(Runtime, Sender, TxId, writeIds);
    }

    void Plan(TPlanStep step, std::initializer_list<ui64> txIds) {
        auto plan = MakeHolder<TEvTxProcessing::TEvPlanStep>(step.Val(), 0, TTestTxConfig::TxTablet0);
        for (ui64 txId : txIds) {
            plan->Record.AddTransactions()->SetTxId(txId);
        }
        ForwardToTablet(Runtime, TTestTxConfig::TxTablet0, Sender, plan.Release());
    }

    TPlanStep ProposeDistributedCommit() {
        UNIT_ASSERT(WriteData(Runtime, Sender, TxId, TableId, MakeTestBlob({ 42, 43 }, Table.Schema), Table.Schema, false, nullptr,
            NEvWrite::EModificationType::Replace, TxId));
        const auto write = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender, Timeout);
        UNIT_ASSERT(write);
        UNIT_ASSERT_VALUES_EQUAL(write->Get()->Record.TxLocksSize(), 1);

        auto commit = MakeHolder<NEvents::TDataEvents::TEvWrite>(TxId, NKikimrDataEvents::TEvWrite::MODE_PREPARE);
        auto& locks = *commit->Record.MutableLocks();
        locks.SetOp(NKikimrDataEvents::TKqpLocks::Commit);
        *locks.AddLocks() = write->Get()->Record.GetTxLocks(0);
        locks.AddSendingShards(Tablet().TabletID());
        locks.AddSendingShards(PeerTabletId);
        locks.AddReceivingShards(Tablet().TabletID());
        locks.SetArbiterColumnShard(Tablet().TabletID());
        ForwardToTablet(Runtime, Tablet().TabletID(), Sender, commit.Release());
        const auto prepared = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender, Timeout);
        UNIT_ASSERT(prepared);
        UNIT_ASSERT_VALUES_EQUAL(prepared->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);

        return TPlanStep(prepared->Get()->Record.GetMinStep());
    }

    void WaitForLocalVote() {
        const auto op =
            Tablet().GetProgressTxController().GetTxOperatorAs<TEvWriteCommitSyncTransactionOperator>(TxId, ETxOperatorStatus::InProgress);
        Runtime.WaitFor("local vote cast, waiting for peer", [&] {
            return op->SerializeToProto().GetPrimaryTabletData().HasTxBroken();
        }, Timeout);
    }

    void SendPeerVote(TPlanStep step) {
        NKikimrTx::TReadSetData vote;
        vote.SetDecision(NKikimrTx::TReadSetData::DECISION_COMMIT);
        ForwardToTablet(Runtime, Tablet().TabletID(), Sender,
            new TEvTxProcessing::TEvReadSet(step.Val(), TxId, PeerTabletId, Tablet().TabletID(), PeerTabletId, vote.SerializeAsString()));
    }

    void WaitForBlockedCommit(const TBlockEvents<TEvTablet::TEvCommitResult>& commits) {
        Runtime.WaitFor("local commit awaiting completion", [&] {
            return !commits.empty();
        }, Timeout);
    }

    const auto& InsertedPortions() {
        const auto& tables = Tablet().GetIndexAs<NOlap::TColumnEngineForLogs>().GetTables();
        UNIT_ASSERT_VALUES_EQUAL(tables.size(), 1);
        return tables.begin()->second->GetInsertedPortions();
    }

    void WaitForInsertedPortions(size_t count) {
        Runtime.WaitFor("uncommitted portions installed", [&] {
            return InsertedPortions().size() == count;
        }, Timeout);
    }

    TPlanStep StartDistributedCommit() {
        const auto step = ProposeDistributedCommit();
        Plan(step, { TxId });
        WaitForLocalVote();
        return step;
    }

    TPlanStep StartDistributedCommitWithSchemaChange(ui64 minStep = 0, ui64 schemaTxId = SchemaTxId) {
        const auto commit = ProposeDistributedCommit();
        const auto create = ProposeSchemaTx(
            Runtime, Sender, TTestSchema::CreateTableTxBody(TableId + 1, Table.Standalone, Table.Schema, Table.Pk, {}, 1), schemaTxId);
        const TPlanStep step(std::max({ minStep, commit.Val(), create.Val() }));
        Plan(step, { TxId, schemaTxId });
        WaitForLocalVote();
        return step;
    }

    void FinishDistributedCommit(TPlanStep step) {
        SendPeerVote(step);
        ExpectPlannedTxReply(TxId);
    }

    TPlanStep QueueNoTxWriteBehindSchemaChange() {
        const auto step = StartDistributedCommitWithSchemaChange();
        SubmitNoTxWrite(1, NEvWrite::EModificationType::Upsert);
        WaitForInsertedPortions(2);
        return step;
    }

    auto QueuedNoTxPortion() {
        auto& operations = Tablet().GetOperationsManager();
        for (const auto& [id, portion] : InsertedPortions()) {
            if (operations.GetOperationByInsertWriteIdVerified(id)->GetBehaviour() == EOperationBehaviour::NoTxWrite) {
                return portion;
            }
        }
        UNIT_FAIL("No queued NoTx portion");
        return std::shared_ptr<NOlap::TWrittenPortionInfo>();
    }

    void SubmitTwoNoTxWrites(TActorId secondSender, bool partialSecondWrite = false) {
        const auto first = MakeTestBlob({ 1, 2 }, Table.Schema);
        const auto& secondSchema = partialSecondWrite ? Table.Pk : Table.Schema;
        const auto second = MakeTestBlob({ 2, 3 }, secondSchema);
        auto& config = Runtime.GetAppData(0).ColumnShardConfig;
        config.SetOnlyBulkUpsertWritingBuffer(false);
        config.SetWritingBufferDurationMs(TDuration::Minutes(1).MilliSeconds());
        config.SetWritingBufferVolumeBytes(first.size() + second.size() - 1);
        UNIT_ASSERT(WriteData(
            Runtime, Sender, SecondTxId, TableId, first, Table.Schema, false, nullptr, NEvWrite::EModificationType::Upsert, /*lockId=*/0));
        UNIT_ASSERT(WriteData(Runtime, secondSender, SecondTxId + 1, TableId, second, secondSchema, false, nullptr,
            NEvWrite::EModificationType::Upsert, /*lockId=*/0));
    }

    void ScanAtEndOfStep(ui64 step) {
        TShardReader reader(Runtime, Tablet().TabletID(), TableId, NOlap::TSnapshot::MaxForPlanStep(step));
        reader.SetReplyColumnIds(Table.GetColumnIds({ "timestamp" }));
        reader.ReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
    }

    ui64 PrepareFutureNoTxCommit(ui64 minStep = 0) {
        SetFakeMediatorAutoAdvance(Runtime, false);
        const ui64 step = std::max(minStep, Tablet().GetSnapshotOrdering().GetMaxObservedStep() + 2);
        AdvanceMediatorTime(Runtime, Sender, step);
        ScanAtEndOfStep(step);
        return step + 1;
    }

    void WaitForCommittedPortions(size_t count) {
        Runtime.WaitFor("committed portions visible in the index", [&] {
            const auto& tables = Tablet().GetIndexAs<NOlap::TColumnEngineForLogs>().GetTables();
            return tables.begin()->second->GetPortions().size() == count;
        }, Timeout);
        UNIT_ASSERT(!Tablet().GetProgressTxController().GetLastPendingNoTxSnapshot());
    }

    void ExpectNoReply(const TActorId& sender) {
        UNIT_ASSERT(!Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(sender, TDuration::Seconds(1)));
    }

    void ExpectPlannedTxReply(ui64 txId) {
        const auto reply = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender, Timeout);
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetTxId(), txId);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    void ExpectNoTxReply(const TActorId& sender) {
        const auto reply = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(sender, Timeout);
        UNIT_ASSERT(reply);
        UNIT_ASSERT(!reply->Get()->Record.HasTxId());
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    void SubmitNoTxWrite(ui64 key, NEvWrite::EModificationType type) {
        UNIT_ASSERT(WriteData(
            Runtime, Sender, key, TableId, MakeTestBlob({ key, key + 1 }, Table.Schema), Table.Schema, false, nullptr, type, /*lockId=*/0));
    }

    auto FinishNoTxWriteAfterDrop(NEvWrite::EModificationType modification) {
        constexpr ui64 otherTableId = TableId + 1;
        Y_UNUSED(SetupSchema(
            Runtime, Sender, TTestSchema::CreateTableTxBody(otherTableId, Table.Standalone, Table.Schema, Table.Pk, {}, 1), TxId - 1));
        TBlockEvents<NPrivateEvents::NWrite::TEvWritePortionResult> publication(Runtime);
        UNIT_ASSERT(WriteData(
            Runtime, Sender, TxId, TableId, MakeTestBlob({ 1, 2 }, Table.Schema), Table.Schema, false, nullptr, modification, /*lockId=*/0));
        Runtime.WaitFor("NoTx write result ready", [&] {
            return !publication.empty();
        }, Timeout);
        const auto drop = SetupSchema(Runtime, Sender, TTestSchema::DropTableTxBody(TableId, 2), SecondTxId);

        const auto step = drop.Val() + 1;
        AdvanceMediatorTime(Runtime, Sender, step);
        TShardReader reader(Runtime, Tablet().TabletID(), otherTableId, NOlap::TSnapshot::MaxForPlanStep(step));
        reader.SetReplyColumnIds(Table.GetColumnIds({ "timestamp" }));
        reader.ReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT(!Tablet().GetProgressTxController().HasPendingTx());

        publication.Stop().Unblock();
        const auto reply = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender, Timeout);
        UNIT_ASSERT(reply);
        return reply->Get()->Record;
    }

    void StartLockingScan(TShardReader& reader, ui64 lockId) {
        bool configured = false;
        const auto configureScan = Runtime.AddObserver<TEvDataShard::TEvKqpScan>([lockId, &configured](const auto& ev) {
            ev->Get()->Record.SetTxId(lockId);
            ev->Get()->Record.SetScanId(1);
            ev->Get()->Record.SetLockTxId(lockId);
            configured = true;
        });
        reader.SetReplyColumnIds(Table.GetColumnIds({ "timestamp" }));
        reader.StartScanner();
        Runtime.WaitFor("scan registered its lock", [&] {
            return configured && Tablet().GetOperationsManager().GetLockOptional(lockId) != nullptr;
        }, Timeout);
    }

    ui64 ReadKeyUnderLock(ui64 key, ui64 lockId, const NOlap::TSnapshot& snapshot) {
        TShardReader reader(Runtime, Tablet().TabletID(), TableId, snapshot);
        reader.AddRange(MakeTestRange({ key, key }, true, true, Table.Pk));
        StartLockingScan(reader, lockId);
        UNIT_ASSERT(reader.WaitScannerAnswer(Timeout));
        UNIT_ASSERT(!reader.IsError());
        reader.Ack();
        reader.ContinueReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        return reader.GetRecordsCount();
    }

    void RefreshNoTxWaitTimes() {
        Runtime.SimulateSleep(TDuration::MilliSeconds(20));
        Tablet().GetProgressTxController().OnWakeup(Runtime.GetCurrentMonotonicTime());
    }

    ui64 LatencySamples(EPercentileCounters counter) {
        const auto& histogram = Tablet().GetTabletCounters().GetValue(counter);
        ui64 count = 0;
        for (ui32 i = 0; i < histogram.GetRangeCount(); ++i) {
            count += histogram.GetRangeValue(i);
        }
        return count;
    }

    void WaitForScanQueuedBySnapshot() {
        Runtime.WaitFor("scan queued for its snapshot", [&] {
            return Tablet().GetTabletCounters().GetValue(COUNTER_SCANS_WAITING_SNAPSHOT) == 1;
        }, Timeout);
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TSnapshotOrdering) {
    Y_UNIT_TEST(ScanAtLastPlannedStepRunsDuringCatchUp) {
        TTestShard shard;
        const auto step = shard.StartDistributedCommit();
        shard.FinishDistributedCommit(step);
        TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult> replies(shard.Runtime);
        shard.RebootWithBlockedCoordinator(replies);

        TShardReader reader(shard.Runtime, TTestTxConfig::TxTablet0, TableId, NOlap::TSnapshot::MaxForPlanStep(step.Val()));
        reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "timestamp" }));
        reader.StartScanner();
        UNIT_ASSERT(reader.WaitScannerAnswer(Timeout));
        reader.Ack();
        reader.ContinueReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT_VALUES_EQUAL(reader.GetRecordsCount(), 1);
    }

    Y_UNIT_TEST(FutureScanRequestsPlanStepAfterCatchUp) {
        TTestShard shard;
        TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult> replies(shard.Runtime);
        shard.RebootWithBlockedCoordinator(replies);

        const ui64 step = shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep() + 1000000;
        TBlockEvents<TEvMediatorTimecast::TEvWaitPlanStep> waits(shard.Runtime);
        TShardReader reader(shard.Runtime, TTestTxConfig::TxTablet0, TableId, NOlap::TSnapshot::MaxForPlanStep(step));
        reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "timestamp" }));
        reader.StartScanner();
        shard.WaitForScanQueuedBySnapshot();
        UNIT_ASSERT(waits.empty());
        replies.Unblock();
        shard.Runtime.WaitFor("scan plan step request", [&] {
            return !waits.empty();
        }, Timeout);
        UNIT_ASSERT_VALUES_EQUAL(waits.front()->Get()->PlanStep, step);
    }

    Y_UNIT_TEST(WriteWaitsForMediatorTime) {
        TTestShard shard;
        TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult> replies(shard.Runtime);
        shard.RebootWithBlockedCoordinator(replies);

        shard.SubmitNoTxWrite(42, NEvWrite::EModificationType::Upsert);
        shard.ExpectNoReply(shard.Sender);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 1);
        UNIT_ASSERT(shard.Tablet().GetIndexAs<NOlap::TColumnEngineForLogs>().GetTables().begin()->second->GetPortions().empty());

        replies.Unblock();
        shard.ExpectNoTxReply(shard.Sender);
    }

    Y_UNIT_TEST(WriteTimesOutDuringMediatorCatchUp) {
        TTestShard shard;
        TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult> replies(shard.Runtime);
        shard.RebootWithBlockedCoordinator(replies);
        shard.Runtime.EnableScheduleForActor(replies.front()->GetRecipientRewrite());

        const auto sentAt = shard.Runtime.GetCurrentTime();
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, TTestTxConfig::TxTablet0, 2, TableId, MakeTestBlob({ 42, 43 }, shard.Table.Schema),
            shard.Table.Schema, nullptr, NEvWrite::EModificationType::Upsert, /*lockId=*/0, TDuration::Seconds(1)));
        const auto result = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, Timeout);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);
        UNIT_ASSERT_GE(shard.Runtime.GetCurrentTime() - sentAt, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 0);
    }

    Y_UNIT_TEST(ReadOwnWriteAfterAccessorEviction) {
        TTestShard shard;
        const auto cache = NOlap::NDataAccessorControl::TGeneralCache::MakeServiceId(shard.Runtime.GetNodeId(0));
        shard.Runtime.Send(cache, shard.Sender, new NMemory::TEvConsumerLimit(0));

        const auto& schema = shard.Table.Schema;
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, TxId, TableId, MakeTestBlob({ 1, 2 }, schema), schema, true, nullptr,
            NEvWrite::EModificationType::Replace, TxId));
        UNIT_ASSERT_VALUES_EQUAL(shard.InsertedPortions().size(), 1);
        const auto first = shard.InsertedPortions().begin()->second->GetAddress();
        // The LRU cache keeps its last entry even at a zero-byte limit.
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, SecondTxId, TableId, MakeTestBlob({ 2, 3 }, schema), schema, true, nullptr,
            NEvWrite::EModificationType::Replace, TxId));

        bool reloaded = false;
        const auto observer = shard.Runtime.AddObserver<TEvPrivate::TEvAskTabletDataAccessors>([&](const auto& ev) {
            const auto& portions = ev->Get()->GetPortions().at(first.GetPathId());
            for (const auto& [_, consumer] : portions.GetConsumers()) {
                reloaded |= IsIn(consumer.GetPortionIds(), first.GetPortionId());
            }
        });
        const auto snapshot = NOlap::TSnapshot::MaxForPlanStep(shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep());
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadKeyUnderLock(1, TxId, snapshot), 1);
        UNIT_ASSERT(reloaded);
    }

    Y_UNIT_TEST(NoTxUpdateOfMissingRowDoesNotConsumeSnapshot) {
        TTestShard shard;
        const auto& ordering = shard.Tablet().GetSnapshotOrdering();
        const auto step = ordering.GetMaxObservedStep() + 2;
        TBlockEvents<NPrivateEvents::NWrite::TEvWritePortionResult> publication(shard.Runtime);
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, TxId, TableId, MakeTestBlob({ 1, 2 }, shard.Table.Schema), shard.Table.Schema, false,
            nullptr, NEvWrite::EModificationType::Update, /*lockId=*/0));
        shard.Runtime.WaitFor("update ready to publish", [&] {
            return !publication.empty();
        }, Timeout);
        AdvanceMediatorTime(shard.Runtime, shard.Sender, step);
        shard.Runtime.WaitFor("new mediator step", [&] {
            return ordering.GetMaxObservedStep() == step;
        }, Timeout);
        publication.Stop().Unblock();
        const auto result = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, Timeout);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForNoTxWrite(shard.Tablet().GetProgressTxController()), NOlap::TSnapshot(step, 1));
    }

    Y_UNIT_TEST(TabletReportsPreparedTransactionMemoryToExecutor) {
        TTestShard shard;
        const NTabletFlatExecutor::NFlatExecutorSetup::ITablet& tablet = shard.Tablet();
        const auto& controller = shard.Tablet().GetProgressTxController();
        const auto tabletBefore = tablet.GetMemoryUsage();
        const auto controllerBefore = controller.GetMemoryUsage();

        shard.ProposeSchemaV2();
        const auto preparedBytes = controller.GetMemoryUsage() - controllerBefore;
        UNIT_ASSERT_GT(preparedBytes, 0);
        UNIT_ASSERT_GE(tablet.GetMemoryUsage(), tabletBefore + preparedBytes);
    }

    Y_UNIT_TEST(OnlyNoTxWriteRepliesCountAsImmediate) {
        TTestShard shard;
        const auto& counters = shard.Tablet().GetTabletCounters();
        const auto before = counters.GetValue(COUNTER_IMMEDIATE_TX_COMPLETED);
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, TxId, TableId, MakeTestBlob({ 0, 1 }, shard.Table.Schema), shard.Table.Schema, true,
            nullptr, NEvWrite::EModificationType::Replace, /*lockId=*/123));
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_IMMEDIATE_TX_COMPLETED), before);

        const auto secondSender = shard.Runtime.AllocateEdgeActor();
        shard.SubmitTwoNoTxWrites(secondSender);
        shard.ExpectNoTxReply(shard.Sender);
        shard.ExpectNoTxReply(secondSender);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_IMMEDIATE_TX_COMPLETED), before + 2);
    }

    Y_UNIT_TEST(MediatorStepReleasesAllRepliesForCommittedNoTxBatch) {
        TTestShard shard;
        const ui64 step = shard.PrepareFutureNoTxCommit();
        const auto secondSender = shard.Runtime.AllocateEdgeActor();
        shard.SubmitTwoNoTxWrites(secondSender);
        shard.WaitForCommittedPortions(1);
        shard.ExpectNoReply(shard.Sender);
        shard.ExpectNoReply(secondSender);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 2);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesSizeInFly(), 0);

        AdvanceMediatorTime(shard.Runtime, shard.Sender, step);
        shard.ExpectNoTxReply(shard.Sender);
        shard.ExpectNoTxReply(secondSender);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 0);
    }

    Y_UNIT_TEST(ImmediateCommitIsCountedBeforeDelayedReplies) {
        TTestShard shard;
        const auto& counters = shard.Tablet().GetTabletCounters();
        const auto step = shard.PrepareFutureNoTxCommit();
        const auto secondSender = shard.Runtime.AllocateEdgeActor();
        shard.SubmitTwoNoTxWrites(secondSender);
        shard.WaitForCommittedPortions(1);
        shard.RefreshNoTxWaitTimes();
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_COMMITTED_IMMEDIATELY_BATCHES), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_COMMITTED_REQUESTS), 2);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_WAITING_COMMIT_BATCHES), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_WAITING_REPLY_REQUESTS), 2);
        UNIT_ASSERT_GE(counters.GetValue(COUNTER_NO_TX_OLDEST_REPLY_WAIT_MS), 20);
        UNIT_ASSERT_VALUES_EQUAL(shard.LatencySamples(COUNTER_NO_TX_REPLY_DELAY), 0);

        AdvanceMediatorTime(shard.Runtime, shard.Sender, step);
        shard.ExpectNoTxReply(shard.Sender);
        shard.ExpectNoTxReply(secondSender);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_COMMITTED_REQUESTS), 2);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_WAITING_REPLY_REQUESTS), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_OLDEST_REPLY_WAIT_MS), 0);
        UNIT_ASSERT_VALUES_EQUAL(shard.LatencySamples(COUNTER_NO_TX_REPLY_DELAY), 1);
    }

    Y_UNIT_TEST(MediatorNotificationRequestsNextPendingReplyStep) {
        TTestShard shard;
        const ui64 first = shard.PrepareFutureNoTxCommit();
        shard.SubmitNoTxWrite(1, NEvWrite::EModificationType::Upsert);
        shard.WaitForCommittedPortions(1);

        TBlockEvents<TEvMediatorTimecast::TEvNotifyPlanStep> notifications(shard.Runtime);
        AdvanceMediatorTime(shard.Runtime, shard.Sender, first);
        shard.Runtime.WaitFor("first notification held", [&] {
            return !notifications.empty();
        }, Timeout);
        shard.ScanAtEndOfStep(first);
        shard.SubmitNoTxWrite(2, NEvWrite::EModificationType::Upsert);
        shard.WaitForCommittedPortions(2);

        notifications.Stop().Unblock();
        shard.ExpectNoTxReply(shard.Sender);
        shard.ExpectNoReply(shard.Sender);
        AdvanceMediatorTime(shard.Runtime, shard.Sender, first + 1);
        shard.ExpectNoTxReply(shard.Sender);
    }

    Y_UNIT_TEST(PlanStepReleasesNoTxRepliesOnlyOnce) {
        TTestShard shard;
        const auto minStep = shard.ProposeSchemaV2();
        const ui64 step = shard.PrepareFutureNoTxCommit(minStep.Val());
        shard.SubmitNoTxWrite(1, NEvWrite::EModificationType::Upsert);
        shard.WaitForCommittedPortions(1);
        shard.SubmitNoTxWrite(2, NEvWrite::EModificationType::Upsert);
        shard.WaitForCommittedPortions(2);
        shard.ExpectNoReply(shard.Sender);

        shard.Plan(TPlanStep(step), { TxId });
        shard.ExpectNoTxReply(shard.Sender);
        shard.ExpectNoTxReply(shard.Sender);
        AdvanceMediatorTime(shard.Runtime, shard.Sender, step);
        shard.ExpectNoReply(shard.Sender);
    }

    Y_UNIT_TEST(ObservedStepDoesNotReleaseNoTxReplyBeforeCommitCompletes) {
        TTestShard shard;
        const ui64 step = shard.PrepareFutureNoTxCommit();
        const auto& ordering = shard.Tablet().GetSnapshotOrdering();
        const auto& controller = shard.Tablet().GetProgressTxController();
        TBlockEvents<TEvTablet::TEvCommitResult> commits(shard.Runtime, [&](const auto& ev) {
            return ev->Get()->TabletID == TTestTxConfig::TxTablet0 && ordering.GetSnapshotForNoTxWrite(controller) == NOlap::TSnapshot(step, 2);
        });
        shard.SubmitNoTxWrite(1, NEvWrite::EModificationType::Upsert);
        shard.WaitForBlockedCommit(commits);
        AdvanceMediatorTime(shard.Runtime, shard.Sender, step);
        shard.Runtime.WaitFor("mediator reached the commit step", [&] {
            return ordering.GetMaxObservedStep() == step;
        }, Timeout);
        shard.ExpectNoReply(shard.Sender);

        commits.Stop().Unblock();
        shard.ExpectNoTxReply(shard.Sender);
    }

    Y_UNIT_TEST(RestartIgnoresUncommittedNoTxSnapshot) {
        TTestShard shard;
        const auto step = shard.QueueNoTxWriteBehindSchemaChange();
        shard.RestartAndWaitForMediator();

        const auto& tablet = shard.Tablet();
        UNIT_ASSERT_VALUES_EQUAL(
            tablet.GetSnapshotOrdering().GetSnapshotForInternalModification(tablet.GetProgressTxController()), NOlap::TSnapshot(step, TxId));
    }

    Y_UNIT_TEST(CompactionSharesPendingSchemaSnapshotAfterRestart) {
        TTestShard shard;
        using EBackground = NYDBTest::ICSController::EBackground;
        shard.Controller->DisableBackground(EBackground::Compaction);
        shard.Controller->DisableBackground(EBackground::Cleanup);
        shard.SubmitNoTxWrite(1, NEvWrite::EModificationType::Upsert);
        shard.ExpectNoTxReply(shard.Sender);

        const auto step = shard.StartDistributedCommitWithSchemaChange(0, SecondTxId);
        const NOlap::TSnapshot writeSnapshot(step, TxId + 1);
        const NOlap::TSnapshot schemaSnapshot(step, SecondTxId);
        shard.SubmitNoTxWrite(1, NEvWrite::EModificationType::Upsert);
        shard.ExpectNoTxReply(shard.Sender);
        shard.RestartAndWaitForMediator();

        shard.Controller->EnableBackground(EBackground::Compaction);
        ForwardToTablet(shard.Runtime, shard.Tablet().TabletID(), shard.Sender, new TEvDataShard::TEvCompactTable(1, TableId));
        const auto& tablet = shard.Tablet();
        const auto pathId = *tablet.GetTablesManager().ResolveInternalPathId(TSchemeShardLocalPathId::FromRawValue(TableId), false);
        const auto& portions = tablet.GetIndexAs<NOlap::TColumnEngineForLogs>().GetGranuleVerified(pathId).GetPortions();
        shard.Runtime.WaitFor("compaction installed the replacement portion", [&] {
            return portions.size() == 3;
        }, Timeout);

        for (const auto& [_, portion] : portions) {
            if (const auto* compacted = dynamic_cast<const NOlap::TCompactedPortionInfo*>(portion.get())) {
                UNIT_ASSERT_VALUES_EQUAL(compacted->GetAppeared(), schemaSnapshot);
                UNIT_ASSERT_VALUES_EQUAL(portion->RecordSnapshotMax(), writeSnapshot);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(portion->GetRemoveSnapshotVerified(), schemaSnapshot);
                UNIT_ASSERT(!portion->IsAborted());
            }
        }
    }

    Y_UNIT_TEST(QueuedNoTxCommitSurvivesRestart) {
        TTestShard shard;
        const auto step = shard.QueueNoTxWriteBehindSchemaChange();
        const auto queued = shard.Tablet().GetProgressTxController().GetLastPendingNoTxSnapshot().value();
        shard.FinishDistributedCommit(step);
        shard.ExpectNoTxReply(shard.Sender);
        shard.RestartAndWaitForMediator();

        auto restored = shard.Tablet().GetSnapshotOrdering();
        UNIT_ASSERT(!restored.AdvanceNoTxCommitSnapshot(queued));
        UNIT_ASSERT(restored.AdvanceNoTxCommitSnapshot({ queued.GetPlanStep(), queued.GetTxId() + 1 }));
    }

    Y_UNIT_TEST(NoTxCommitSurvivesRestartBeforeReply) {
        TTestShard shard;
        const ui64 step = shard.PrepareFutureNoTxCommit();
        shard.SubmitNoTxWrite(1, NEvWrite::EModificationType::Upsert);
        shard.WaitForCommittedPortions(1);
        shard.ExpectNoReply(shard.Sender);

        RebootTablet(shard.Runtime, TTestTxConfig::TxTablet0, shard.Sender);
        AdvanceMediatorTime(shard.Runtime, shard.Sender, step);
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadKeyUnderLock(1, 123, { step, 1 }), 1);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 0);
        shard.ExpectNoReply(shard.Sender);
    }

    Y_UNIT_TEST_DUO(FullRowWriteCommitsWhileWaitingForPeer, Replace) {
        TTestShard shard;
        const auto step = shard.StartDistributedCommit();
        shard.SubmitNoTxWrite(1, Replace ? NEvWrite::EModificationType::Replace : NEvWrite::EModificationType::Upsert);
        shard.ExpectNoTxReply(shard.Sender);
        shard.WaitForCommittedPortions(1);

        TShardReader reader(shard.Runtime, shard.Tablet().TabletID(), TableId, { step, TxId + 1 });
        reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "timestamp" }));
        reader.StartScanner();
        shard.WaitForScanQueuedBySnapshot();

        shard.FinishDistributedCommit(step);
        UNIT_ASSERT(reader.WaitScannerAnswer(Timeout));
        reader.Ack();
        reader.ContinueReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT_VALUES_EQUAL(reader.GetRecordsCount(), 2);
    }

    Y_UNIT_TEST(LaterSchemaChangeDoesNotBlockFullRowWrite) {
        TTestShard shard;
        const auto step = shard.StartDistributedCommitWithSchemaChange(0, SecondTxId);

        shard.SubmitNoTxWrite(1, NEvWrite::EModificationType::Upsert);
        shard.ExpectNoTxReply(shard.Sender);
        shard.FinishDistributedCommit(step);
    }

    Y_UNIT_TEST(FullRowWriteDoesNotChangeAnEarlierVote) {
        TTestShard shard;
        const auto readAt = NOlap::TSnapshot::MaxForPlanStep(shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep());
        shard.ReadKeyUnderLock(1, TxId, readAt);
        const auto step = shard.StartDistributedCommit();

        shard.SubmitNoTxWrite(1, NEvWrite::EModificationType::Upsert);
        shard.ExpectNoTxReply(shard.Sender);
        shard.FinishDistributedCommit(step);
    }

    Y_UNIT_TEST(NoTxUpsertBetweenPlannedTransactionsAbortsOnlyTheLaterOne) {
        TTestShard shard;
        const auto readAt = NOlap::TSnapshot::MaxForPlanStep(shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep());
        shard.ReadKeyUnderLock(1, TxId, readAt);
        shard.ReadKeyUnderLock(1, SecondTxId, readAt);

        const auto first = shard.ProposeDistributedCommit();
        TShardWriter second(shard.Runtime, shard.Tablet().TabletID(), TableId, SecondTxId);
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, SecondTxId, TableId, MakeTestBlob({ 2, 3 }, shard.Table.Schema), shard.Table.Schema,
            true, nullptr, NEvWrite::EModificationType::Replace, SecondTxId));
        const auto secondMinStep = second.StartCommit(SecondTxId);
        const TPlanStep step(std::max(first.Val(), secondMinStep.Val()));
        shard.Plan(step, { TxId, SecondTxId });
        shard.WaitForLocalVote();

        shard.SubmitNoTxWrite(1, NEvWrite::EModificationType::Upsert);
        shard.ExpectNoTxReply(shard.Sender);
        shard.WaitForCommittedPortions(1);
        const auto& tables = shard.Tablet().GetIndexAs<NOlap::TColumnEngineForLogs>().GetTables();
        const auto& upsert = tables.begin()->second->GetPortions().begin()->second;
        UNIT_ASSERT_VALUES_EQUAL(upsert->RecordSnapshotMax(), NOlap::TSnapshot(step, TxId + 1));

        shard.FinishDistributedCommit(step);
        const auto reply = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(second.GetSender(), Timeout);
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
    }

    Y_UNIT_TEST(FullAndPartialUpsertsCommitTogetherWhileWaitingForPeer) {
        TTestShard shard;
        const auto step = shard.StartDistributedCommit();
        const auto secondSender = shard.Runtime.AllocateEdgeActor();
        shard.SubmitTwoNoTxWrites(secondSender, /*partialSecondWrite=*/true);
        shard.ExpectNoTxReply(shard.Sender);
        shard.ExpectNoTxReply(secondSender);
        shard.WaitForCommittedPortions(1);
        const auto& tables = shard.Tablet().GetIndexAs<NOlap::TColumnEngineForLogs>().GetTables();
        UNIT_ASSERT_VALUES_EQUAL(tables.begin()->second->GetPortions().begin()->second->GetRecordsCount(), 2);
        shard.FinishDistributedCommit(step);
    }

    Y_UNIT_TEST(QueuedNoTxAndPlannedWriteOnDifferentTablesHaveDistinctInsertIds) {
        TTestShard shard;
        const auto& table = shard.Table;
        constexpr ui64 otherTableId = TableId + 1;
        Y_UNUSED(SetupSchema(shard.Runtime, shard.Sender,
            TTestSchema::CreateTableTxBody(otherTableId, table.Standalone, table.Schema, table.Pk, {}, 1), TxId - 1));
        const auto step = shard.StartDistributedCommit();
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, SecondTxId, otherTableId, MakeTestBlob({ 42, 43 }, table.Schema), table.Schema, false,
            nullptr, NEvWrite::EModificationType::Delete, /*lockId=*/0));

        const auto& tables = shard.Tablet().GetIndexAs<NOlap::TColumnEngineForLogs>().GetTables();
        UNIT_ASSERT_VALUES_EQUAL(tables.size(), 2);
        shard.Runtime.WaitFor("both writes installed", [&] {
            for (const auto& [_, granule] : tables) {
                if (granule->GetInsertedPortions().empty()) {
                    return false;
                }
            }
            return true;
        }, Timeout);
        std::set<NOlap::TInsertWriteId> ids;
        for (const auto& [_, granule] : tables) {
            ids.insert(granule->GetInsertedPortions().begin()->first);
        }
        UNIT_ASSERT_VALUES_EQUAL(ids.size(), 2);
        shard.FinishDistributedCommit(step);
        shard.ExpectNoTxReply(shard.Sender);
    }

    Y_UNIT_TEST(NoTxDeleteWaitsForEarlierWriteToTheSameKey) {
        TTestShard shard;
        const auto step = shard.StartDistributedCommit();
        shard.SubmitNoTxWrite(42, NEvWrite::EModificationType::Delete);
        shard.WaitForInsertedPortions(2);
        shard.FinishDistributedCommit(step);
        shard.ExpectNoTxReply(shard.Sender);
        const auto snapshot = NOlap::TSnapshot::MaxForPlanStep(step.Val());
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadKeyUnderLock(42, SecondTxId, snapshot), 0);
    }

    Y_UNIT_TEST(RestartAbortsQueuedNoTxWrite) {
        TTestShard shard;
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        shard.QueueNoTxWriteBehindSchemaChange();
        const auto address = shard.QueuedNoTxPortion()->GetAddress();

        RebootTablet(shard.Runtime, TTestTxConfig::TxTablet0, shard.Sender);
        const auto& granule = shard.Tablet().GetIndexAs<NOlap::TColumnEngineForLogs>().GetGranuleVerified(address.GetPathId());
        shard.Runtime.WaitFor("queued portion aborted", [&] {
            const auto portion = granule.GetPortionOptional(address.GetPortionId());
            return portion && portion->IsAborted();
        }, Timeout);
    }

    Y_UNIT_TEST(NoTxLockIdIsNotReusedAfterRestart) {
        TTestShard shard;
        shard.QueueNoTxWriteBehindSchemaChange();
        const auto insertId = shard.QueuedNoTxPortion()->GetInsertWriteId();
        const ui64 lockId = shard.Tablet().GetOperationsManager().GetOperationByInsertWriteIdVerified(insertId)->GetLockId();

        RebootTablet(shard.Runtime, TTestTxConfig::TxTablet0, shard.Sender);
        auto& operations = shard.Tablet().GetOperationsManager();
        shard.Runtime.WaitFor("restored lock released", [&] {
            return !operations.GetLockOptional(lockId);
        }, Timeout);
        UNIT_ASSERT_GT(operations.AllocateNoTxLockId(), lockId);
    }

    Y_UNIT_TEST(TwoRequestsShareOneQueuedNoTxOperation) {
        TTestShard shard;
        shard.Runtime.GetAppData(0).ColumnShardConfig.SetWritingInFlightRequestsCountLimit(2);
        const auto secondSender = shard.Runtime.AllocateEdgeActor();
        const auto step = shard.StartDistributedCommitWithSchemaChange();
        shard.SubmitTwoNoTxWrites(secondSender);
        shard.WaitForInsertedPortions(2);
        const auto& operations = shard.Tablet().GetOperationsManager();
        UNIT_ASSERT_VALUES_EQUAL(operations.GetLockIdsOfNotProposedTransactions().size(), 1);
        const auto portion = shard.QueuedNoTxPortion();
        UNIT_ASSERT_VALUES_EQUAL(portion->GetRecordsCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 2);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesSizeInFly(), 0);
        UNIT_ASSERT(TOverload::IsWriteSideOverloaded());

        shard.FinishDistributedCommit(step);
        shard.ExpectNoTxReply(shard.Sender);
        shard.ExpectNoTxReply(secondSender);
        UNIT_ASSERT_VALUES_EQUAL(portion->GetCommitSnapshotVerified(), NOlap::TSnapshot(step, SchemaTxId + 1));
        UNIT_ASSERT(operations.GetLockIdsOfNotProposedTransactions().empty());
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 0);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesSizeInFly(), 0);
        UNIT_ASSERT(!TOverload::IsWriteSideOverloaded());
    }

    Y_UNIT_TEST(QueuedBatchCountersChangeOnCommitCompletion) {
        TTestShard shard;
        const auto& counters = shard.Tablet().GetTabletCounters();
        const auto step = shard.StartDistributedCommitWithSchemaChange();
        const auto secondSender = shard.Runtime.AllocateEdgeActor();
        shard.SubmitTwoNoTxWrites(secondSender);
        shard.WaitForInsertedPortions(2);
        shard.RefreshNoTxWaitTimes();
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_WAITING_COMMIT_BATCHES), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_COMMITTED_REQUESTS), 0);
        UNIT_ASSERT_GE(counters.GetValue(COUNTER_NO_TX_OLDEST_COMMIT_WAIT_MS), 20);

        auto commits = shard.BlockCommitCompletion();
        shard.SendPeerVote(step);
        shard.WaitForBlockedCommit(commits);
        shard.RefreshNoTxWaitTimes();
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_WAITING_COMMIT_BATCHES), 1);
        UNIT_ASSERT_GE(counters.GetValue(COUNTER_NO_TX_OLDEST_COMMIT_WAIT_MS), 40);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_COMMITTED_FROM_QUEUE_BATCHES), 0);
        UNIT_ASSERT_VALUES_EQUAL(shard.LatencySamples(COUNTER_NO_TX_ENQUEUE_TO_COMPLETION), 0);

        commits.Stop().Unblock();
        shard.ExpectPlannedTxReply(TxId);
        shard.ExpectNoTxReply(shard.Sender);
        shard.ExpectNoTxReply(secondSender);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_WAITING_COMMIT_BATCHES), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_OLDEST_COMMIT_WAIT_MS), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_COMMITTED_FROM_QUEUE_BATCHES), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_COMMITTED_REQUESTS), 2);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_COMMITTED_IMMEDIATELY_BATCHES), 0);
        UNIT_ASSERT_VALUES_EQUAL(shard.LatencySamples(COUNTER_NO_TX_ENQUEUE_TO_COMPLETION), 1);
    }

    Y_UNIT_TEST(QueuedNoTxBatchBreaksReadLocksForBothKeys) {
        TTestShard shard;
        constexpr ui64 firstLock = 123;
        constexpr ui64 secondLock = 124;
        const auto readAt = NOlap::TSnapshot::MaxForPlanStep(shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep());
        shard.ReadKeyUnderLock(1, firstLock, readAt);
        shard.ReadKeyUnderLock(2, secondLock, readAt);

        const auto secondSender = shard.Runtime.AllocateEdgeActor();
        const auto step = shard.StartDistributedCommitWithSchemaChange();
        shard.SubmitTwoNoTxWrites(secondSender);
        shard.WaitForInsertedPortions(2);
        auto& operations = shard.Tablet().GetOperationsManager();
        UNIT_ASSERT(!operations.GetLockVerified(firstLock).IsBroken());
        UNIT_ASSERT(!operations.GetLockVerified(secondLock).IsBroken());

        shard.FinishDistributedCommit(step);
        shard.ExpectNoTxReply(shard.Sender);
        shard.ExpectNoTxReply(secondSender);
        UNIT_ASSERT(operations.GetLockVerified(firstLock).IsBroken());
        UNIT_ASSERT(operations.GetLockVerified(secondLock).IsBroken());
    }

    Y_UNIT_TEST(QueuedNoTxCommitBreaksReadLock) {
        TTestShard shard;
        const auto step = shard.QueueNoTxWriteBehindSchemaChange();

        constexpr ui64 lockId = 123;
        const auto readAt = NOlap::TSnapshot::MaxForPlanStep(step.Val() - 1);
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadKeyUnderLock(1, lockId, readAt), 0);

        auto& operations = shard.Tablet().GetOperationsManager();
        const auto owner = operations.GetOperationByInsertWriteIdVerified(shard.QueuedNoTxPortion()->GetInsertWriteId());
        shard.Runtime.WaitFor("scan registered its conflict with the queued write", [&] {
            return operations.GetLockVerified(owner->GetLockId()).GetBreakOnCommit().contains(lockId);
        }, Timeout);
        UNIT_ASSERT(!operations.GetLockVerified(lockId).IsBroken());
        shard.FinishDistributedCommit(step);
        shard.ExpectNoTxReply(shard.Sender);
        UNIT_ASSERT(operations.GetLockVerified(lockId).IsBroken());
    }

    Y_UNIT_TEST(ReadLockBreaksWhenScanReportsConflictAfterNoTxCommit) {
        TTestShard shard;
        const auto step = shard.QueueNoTxWriteBehindSchemaChange();
        constexpr ui64 readerLockId = 123;
        TBlockEvents<TEvPrivate::TEvReadFinished> readFinished(shard.Runtime, [](const auto& ev) {
            return ev->Get()->TxId == readerLockId;
        });

        const auto readAt = NOlap::TSnapshot::MaxForPlanStep(step.Val() - 1);
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadKeyUnderLock(1, readerLockId, readAt), 0);
        shard.Runtime.WaitFor("scan finished, conflict report held", [&] {
            return !readFinished.empty();
        }, Timeout);

        shard.FinishDistributedCommit(step);
        shard.ExpectNoTxReply(shard.Sender);
        auto& operations = shard.Tablet().GetOperationsManager();
        UNIT_ASSERT(!operations.GetLockVerified(readerLockId).IsBroken());

        readFinished.Stop().Unblock();
        shard.Runtime.WaitFor("late conflict report broke the read lock", [&] {
            return operations.GetLockVerified(readerLockId).IsBroken();
        }, Timeout);
    }

    Y_UNIT_TEST(ScanWaitsForNoTxCommitCompletion) {
        TTestShard shard;
        const auto step = shard.QueueNoTxWriteBehindSchemaChange();
        const NOlap::TSnapshot noTxSnapshot(step, SchemaTxId + 1);
        auto commits = shard.BlockCommitCompletion();
        shard.SendPeerVote(step);
        shard.WaitForBlockedCommit(commits);

        TShardReader reader(shard.Runtime, shard.Tablet().TabletID(), TableId, noTxSnapshot);
        reader.AddRange(MakeTestRange({ 1, 1 }, true, true, shard.Table.Pk));
        reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "timestamp" }));
        reader.StartScanner();
        shard.WaitForScanQueuedBySnapshot();

        commits.Stop().Unblock();
        UNIT_ASSERT(reader.WaitScannerAnswer(Timeout));
        reader.Ack();
        reader.ContinueReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT_VALUES_EQUAL(reader.GetRecordsCount(), 1);
    }

    Y_UNIT_TEST(NoTxInsertSeesEarlierUpsertButNotLaterDelete) {
        TTestShard shard;
        const auto step = shard.StartDistributedCommit();
        shard.SubmitNoTxWrite(1, NEvWrite::EModificationType::Upsert);
        shard.ExpectNoTxReply(shard.Sender);

        auto sender = shard.Runtime.AllocateEdgeActor();
        const auto& schema = shard.Table.Schema;
        UNIT_ASSERT(WriteData(shard.Runtime, sender, TxId, TableId, MakeTestBlob({ 1, 2 }, schema), schema, false, nullptr,
            NEvWrite::EModificationType::Insert, /*lockId=*/0));
        shard.WaitForScanQueuedBySnapshot();
        shard.SubmitNoTxWrite(1, NEvWrite::EModificationType::Delete);
        shard.WaitForInsertedPortions(2);

        shard.FinishDistributedCommit(step);
        const auto reply = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(sender, Timeout);
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);
    }

    Y_UNIT_TEST(NoTxUpsertWaitsForSchemaCompletion) {
        TTestShard shard;
        const auto& controller = shard.Tablet().GetProgressTxController();
        const auto step = shard.ProposeSchemaV2();
        auto commits = shard.BlockCommitCompletion();
        shard.Plan(step, { TxId });
        shard.WaitForBlockedCommit(commits);
        const NOlap::TSnapshot afterSchema(step, TxId + 1);
        UNIT_ASSERT(controller.MustQueueNoTxWrite(afterSchema, NEvWrite::EModificationType::Upsert));

        commits.Stop().Unblock();
        shard.Runtime.WaitFor("schema transaction completed", [&] {
            return shard.Tablet().GetSnapshotOrdering().GetLastCompletedTx() == NOlap::TSnapshot(step, TxId);
        }, Timeout);
        UNIT_ASSERT(!controller.MustQueueNoTxWrite(afterSchema, NEvWrite::EModificationType::Upsert));
    }

    Y_UNIT_TEST(QueuedNoTxReplyWaitsForCommitCompletion) {
        TTestShard shard;
        const auto step = shard.StartDistributedCommitWithSchemaChange();
        auto client = shard.Runtime.AllocateEdgeActor();
        UNIT_ASSERT(WriteData(shard.Runtime, client, SecondTxId, TableId, MakeTestBlob({ 1, 2 }, shard.Table.Schema), shard.Table.Schema, false,
            nullptr, NEvWrite::EModificationType::Upsert, /*lockId=*/0));
        shard.WaitForInsertedPortions(2);
        shard.ExpectNoReply(client);

        auto commits = shard.BlockCommitCompletion();
        shard.SendPeerVote(step);
        shard.WaitForBlockedCommit(commits);
        shard.ExpectNoReply(client);
        commits.Stop().Unblock();
        shard.ExpectNoTxReply(client);
    }

    Y_UNIT_TEST(PlannedTxWaitsForNoTxEnqueue) {
        TTestShard shard;
        std::vector<ui64> writeIds;
        UNIT_ASSERT(WriteData(
            shard.Runtime, shard.Sender, SecondTxId, TableId, MakeTestBlob({ 2, 3 }, shard.Table.Schema), shard.Table.Schema, true, &writeIds));
        const auto minStep = ProposeCommit(shard.Runtime, shard.Sender, SecondTxId, writeIds);
        const auto step = shard.StartDistributedCommitWithSchemaChange(minStep.Val());
        auto commits = shard.BlockNoTxEnqueueCompletion();
        shard.SubmitNoTxWrite(1, NEvWrite::EModificationType::Upsert);
        shard.WaitForBlockedCommit(commits);
        shard.SendPeerVote(step);
        const TPlanStep nextStep(step.Val() + 1);
        shard.Plan(nextStep, { SecondTxId });
        shard.Runtime.WaitFor("later plan received", [&] {
            return shard.Tablet().GetSnapshotOrdering().GetLastPlannedSnapshot() == NOlap::TSnapshot(nextStep, SecondTxId);
        }, Timeout);
        UNIT_ASSERT(shard.Tablet().GetProgressTxController().GetLastPendingNoTxSnapshot() == NOlap::TSnapshot(step, SchemaTxId + 1));
        commits.Stop().Unblock();
        shard.ExpectPlannedTxReply(TxId);
        shard.ExpectNoTxReply(shard.Sender);
        shard.ExpectPlannedTxReply(SecondTxId);
    }

    Y_UNIT_TEST_DUO(NoTxWriteAbortsConflictingPreparedTx, Queued) {
        TTestShard shard;
        constexpr ui64 lockId = 123;
        const auto snapshot = NOlap::TSnapshot::MaxForPlanStep(shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep());
        shard.ReadKeyUnderLock(1, lockId, snapshot);

        TShardWriter writer(shard.Runtime, shard.Tablet().TabletID(), TableId, lockId);
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, TxId, TableId, MakeTestBlob({ 2, 3 }, shard.Table.Schema), shard.Table.Schema, true,
            nullptr, NEvWrite::EModificationType::Replace, lockId));
        const auto minStep = writer.StartCommit(SecondTxId);
        if (Queued) {
            const auto step = shard.StartDistributedCommitWithSchemaChange(minStep.Val());
            shard.SubmitNoTxWrite(1, NEvWrite::EModificationType::Upsert);
            shard.WaitForInsertedPortions(3);
            UNIT_ASSERT(!shard.Tablet().GetOperationsManager().GetLockVerified(lockId).IsBroken());
            shard.Plan(TPlanStep(step.Val() + 1), { SecondTxId });
            shard.FinishDistributedCommit(step);
            shard.ExpectNoTxReply(shard.Sender);
        } else {
            const ui64 step = std::max(minStep.Val(), snapshot.GetPlanStep() + 2);
            AdvanceMediatorTime(shard.Runtime, shard.Sender, step);
            UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, SecondTxId, TableId, MakeTestBlob({ 1, 2 }, shard.Table.Schema),
                shard.Table.Schema, true, nullptr, NEvWrite::EModificationType::Upsert, /*lockId=*/0));
            shard.Plan(TPlanStep(step + 1), { SecondTxId });
        }
        const auto commit = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(writer.GetSender(), Timeout);
        UNIT_ASSERT(commit);
        UNIT_ASSERT_VALUES_EQUAL(commit->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
    }

    Y_UNIT_TEST(DropTableAbortsQueuedNoTxWrite) {
        TTestShard shard;
        // Adjacent txIds leave no room for the NoTx write between the distributed commit and DROP.
        constexpr ui64 dropTxId = TxId + 1;
        constexpr ui64 requestTxId = 777;
        const auto commitStep = shard.ProposeDistributedCommit();
        const auto dropStep = ProposeSchemaTx(shard.Runtime, shard.Sender, TTestSchema::DropTableTxBody(TableId, 2), dropTxId);
        const TPlanStep step(std::max(commitStep.Val(), dropStep.Val()));
        shard.Plan(step, { TxId, dropTxId });
        shard.WaitForLocalVote();

        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, requestTxId, TableId, MakeTestBlob({ 1, 2 }, shard.Table.Schema), shard.Table.Schema,
            false, nullptr, NEvWrite::EModificationType::Upsert, /*lockId=*/0));
        const auto& controller = shard.Tablet().GetProgressTxController();
        shard.Runtime.WaitFor("NoTx write queued after DROP", [&] {
            return controller.GetLastPendingNoTxSnapshot() == NOlap::TSnapshot(step.Val(), dropTxId + 1) && shard.InsertedPortions().size() == 2;
        }, Timeout);
        auto& operations = shard.Tablet().GetOperationsManager();
        const auto locks = operations.GetLockIdsOfNotProposedTransactions();
        UNIT_ASSERT_VALUES_EQUAL(locks.size(), 1);
        const auto& lock = operations.GetLockVerified(locks.front());
        UNIT_ASSERT_VALUES_EQUAL(lock.GetWriteOperations().size(), 1);
        const auto writeId = lock.GetWriteOperations().front()->GetWriteId();

        shard.SendPeerVote(step);
        shard.ExpectPlannedTxReply(TxId);
        const auto reply = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, Timeout);
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetTxId(), requestTxId);
        const auto& counters = shard.Tablet().GetTabletCounters();
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_WAITING_COMMIT_BATCHES), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_COMMITTED_REQUESTS), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_ABORTED_FROM_QUEUE_BATCHES), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetValue(COUNTER_NO_TX_COMMITTED_FROM_QUEUE_BATCHES), 0);
        UNIT_ASSERT(!operations.GetOperationOptional(writeId));
        UNIT_ASSERT(!operations.GetLockOptional(locks.front()));
        UNIT_ASSERT(!controller.GetLastPendingNoTxSnapshot());
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 0);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesSizeInFly(), 0);
    }

    Y_UNIT_TEST(DroppedTableRejectsNoTxWriteWithoutWaitingForMediator) {
        TTestShard shard;
        const auto reply = shard.FinishNoTxWriteAfterDrop(NEvWrite::EModificationType::Upsert);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetTxId(), TxId);
        const auto& ordering = shard.Tablet().GetSnapshotOrdering();
        UNIT_ASSERT_VALUES_EQUAL(
            ordering.GetSnapshotForNoTxWrite(shard.Tablet().GetProgressTxController()), NOlap::TSnapshot(ordering.GetMaxObservedStep() + 1, 1));
    }

    Y_UNIT_TEST(NoTxUpdateOfMissingRowSucceedsAfterDrop) {
        TTestShard shard;
        UNIT_ASSERT_VALUES_EQUAL(shard.FinishNoTxWriteAfterDrop(NEvWrite::EModificationType::Update).GetStatus(),
            NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST(NoTxUpsertsAtOneStepKeepBothVersions) {
        TTestShard shard;
        // Catch-up may have reserved txId 1 at the next step.
        const ui64 step = shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep() + 2;
        AdvanceMediatorTime(shard.Runtime, shard.Sender, step);
        const auto upsert = [&](ui32 value) {
            TTestBlobOptions options;
            options.SameValueColumns.insert("message");
            options.SameValue = value;
            UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, value, TableId, MakeTestBlob({ 1, 2 }, shard.Table.Schema, options),
                shard.Table.Schema, true, nullptr, NEvWrite::EModificationType::Upsert, /*lockId=*/0));
        };
        const auto checkValue = [&](ui64 txId, const TString& expected) {
            TShardReader reader(shard.Runtime, TTestTxConfig::TxTablet0, TableId, { step, txId });
            reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "message" }));
            const auto rows = reader.ReadAll();
            UNIT_ASSERT(reader.IsCorrectlyFinished());
            UNIT_ASSERT(rows);
            UNIT_ASSERT_VALUES_EQUAL(rows->num_rows(), 1);
            const auto messages = std::dynamic_pointer_cast<arrow::StringArray>(rows->GetColumnByName("message"));
            UNIT_ASSERT(messages);
            UNIT_ASSERT_VALUES_EQUAL(TString(messages->GetString(0)), expected);
        };

        upsert(1);
        checkValue(1, "1");
        upsert(2);
        checkValue(Max<ui64>(), "2");
        RebootTablet(shard.Runtime, TTestTxConfig::TxTablet0, shard.Sender);
        checkValue(1, "1");
        checkValue(2, "2");
    }

    Y_UNIT_TEST(NoTxWriteBreaksReadLockBeforeScanStarts) {
        TTestShard shard;
        const auto step = shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep() + 2;
        AdvanceMediatorTime(shard.Runtime, shard.Sender, step);
        const auto upsert = [&](ui64 key) {
            UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, key, TableId, MakeTestBlob({ key, key + 1 }, shard.Table.Schema),
                shard.Table.Schema, false, nullptr, NEvWrite::EModificationType::Upsert, /*lockId=*/0));
        };

        // Hold an unrelated write's Complete() so the scan can register its range but cannot start reading.
        TBlockEvents<TEvTablet::TEvCommitResult> commits(shard.Runtime, [](const auto& ev) {
            return ev->Get()->TabletID == TTestTxConfig::TxTablet0;
        });
        upsert(2);
        shard.WaitForBlockedCommit(commits);

        constexpr ui64 lockId = SecondTxId + 1;
        const auto snapshot = NOlap::TSnapshot::MaxForPlanStep(step - 1);
        TShardReader reader(shard.Runtime, shard.Tablet().TabletID(), TableId, snapshot);
        reader.AddRange(MakeTestRange({ 1, 1 }, true, true, shard.Table.Pk));
        shard.StartLockingScan(reader, lockId);
        upsert(1);
        shard.Runtime.WaitFor("NoTx write broke the scan lock", [&] {
            return shard.Tablet().GetOperationsManager().GetLockVerified(lockId).IsBroken();
        }, Timeout);
        UNIT_ASSERT_VALUES_EQUAL(shard.Tablet().GetTabletCounters().GetValue(COUNTER_SCAN_IN_FLY), 0);
        commits.Stop().Unblock();
    }

    Y_UNIT_TEST(RollbackBeforeScanStartsReleasesReadRange) {
        TTestShard shard;
        const auto step = shard.PrepareTwoWrites();
        auto commits = shard.BlockCommitCompletion();
        shard.Plan(step, { TxId });
        shard.WaitForBlockedCommit(commits);

        constexpr ui64 lockId = SecondTxId + 1;
        TShardReader reader(shard.Runtime, shard.Tablet().TabletID(), TableId, { step.Val(), TxId - 1 });
        reader.AddRange(MakeTestRange({ 1, 2 }, true, true, shard.Table.Pk));
        shard.StartLockingScan(reader, lockId);
        const auto pathId = *shard.Tablet().GetTablesManager().ResolveInternalPathId(TSchemeShardLocalPathId::FromRawValue(TableId), false);
        UNIT_ASSERT(shard.Tablet().GetOperationsManager().HasReadLocks(pathId));
        TShardWriter writer(shard.Runtime, shard.Tablet().TabletID(), TableId, lockId);
        UNIT_ASSERT_VALUES_EQUAL(writer.Abort(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        commits.Stop().Unblock();

        const auto error = shard.Runtime.GrabEdgeEvent<NKqp::TEvKqpCompute::TEvScanError>(Timeout);
        UNIT_ASSERT(error);
        UNIT_ASSERT_VALUES_EQUAL(error->Record.GetStatus(), Ydb::StatusIds::ABORTED);
        UNIT_ASSERT_VALUES_EQUAL(error->Record.IssuesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(error->Record.GetIssues(0).issue_code(), ui32(NYql::TIssuesIds::KIKIMR_LOCKS_INVALIDATED));
        UNIT_ASSERT_VALUES_EQUAL(shard.Tablet().GetTabletCounters().GetValue(COUNTER_SCAN_IN_FLY), 0);
        shard.Runtime.WaitFor("rollback removed the read range", [&] {
            return !shard.Tablet().GetOperationsManager().HasReadLocks(pathId);
        }, Timeout);
        UNIT_ASSERT(!shard.Tablet().GetOperationsManager().GetLockOptional(lockId));
    }

    Y_UNIT_TEST(LockingScanSkipsRowsAbortedAfterSelection) {
        TTestShard shard;
        std::vector<ui64> writeIds;
        UNIT_ASSERT(WriteData(
            shard.Runtime, shard.Sender, TxId, TableId, MakeTestBlob({ 0, 1 }, shard.Table.Schema), shard.Table.Schema, true, &writeIds));
        Y_UNUSED(ProposeCommit(shard.Runtime, shard.Sender, TxId, writeIds));
        const auto snapshot = NOlap::TSnapshot::MaxForPlanStep(shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep());
        TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult> coordinator(shard.Runtime);
        RebootTablet(shard.Runtime, TTestTxConfig::TxTablet0, shard.Sender);
        shard.Runtime.WaitFor("mediator catch-up", [&] {
            return !coordinator.empty();
        }, Timeout);

        const auto configureScan = shard.Runtime.AddObserver<TEvDataShard::TEvKqpScan>([](const auto& ev) {
            ev->Get()->Record.SetCSScanPolicy("PLAIN");
            ev->Get()->Record.SetTxId(TxId + 1);
            ev->Get()->Record.SetScanId(1);
            ev->Get()->Record.SetLockTxId(TxId + 1);
            ev->Get()->Record.SetLockNodeId(1);
        });
        TBlockEvents<TEvents::TEvBootstrap> scanStart(shard.Runtime, [&](const auto& ev) {
            return dynamic_cast<NOlap::NReader::TColumnShardScan*>(shard.Runtime.FindActor(ev->Recipient)) != nullptr;
        });
        TShardReader reader(shard.Runtime, TTestTxConfig::TxTablet0, TableId, snapshot);
        reader.AddRange(MakeTestRange({ 0, 0 }, true, true, shard.Table.Pk));
        reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "timestamp" }));
        reader.StartScanner();
        shard.Runtime.WaitFor("scan selected the uncommitted portion", [&] {
            return !scanStart.empty();
        }, Timeout);
        UNIT_ASSERT(shard.Tablet().GetProgressTxController().GetTxOperator(TxId, ETxOperatorStatus::Any, true));
        ForwardToTablet(shard.Runtime, TTestTxConfig::TxTablet0, shard.Sender, new TEvDataShard::TEvCancelTransactionProposal(TxId));
        shard.Runtime.WaitFor("write aborted", [&] {
            return !shard.Tablet().GetProgressTxController().GetTxOperator(TxId, ETxOperatorStatus::Any, true);
        }, Timeout);
        scanStart.Stop().Unblock();
        UNIT_ASSERT(reader.WaitScannerAnswer(Timeout));
        UNIT_ASSERT(!reader.IsError());
        reader.Ack();
        reader.ContinueReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT_VALUES_EQUAL(reader.GetRecordsCount(), 0);
    }

    Y_UNIT_TEST(InternalCommitAdvancesAsPlansExecute) {
        TTestShard shard;
        const auto& controller = shard.Tablet().GetProgressTxController();
        const auto& ordering = shard.Tablet().GetSnapshotOrdering();
        auto plan = MakeHolder<TEvTxProcessing::TEvPlanStep>(0, 0, shard.Tablet().TabletID());
        ui64 step = 0;
        for (ui64 txId : { TxId, TxId + 1 }) {
            std::vector<ui64> writeIds;
            UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, txId, TableId, MakeTestBlob({ txId, txId + 1 }, shard.Table.Schema),
                shard.Table.Schema, true, &writeIds, NEvWrite::EModificationType::Replace, txId));
            step = std::max(step, ProposeCommit(shard.Runtime, shard.Sender, txId, writeIds, txId).Val());
            plan->Record.AddTransactions()->SetTxId(txId);
        }
        plan->Record.SetStep(step);
        auto commits = shard.BlockCommitCompletion();
        ForwardToTablet(shard.Runtime, shard.Tablet().TabletID(), shard.Sender, plan.Release());
        for (ui64 txId : { TxId, TxId + 1 }) {
            shard.Runtime.WaitFor("next planned transaction", [&] {
                const auto next = controller.GetNextTxToExecute();
                return next && next->Snapshot.GetTxId() == txId;
            }, Timeout);
            UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForInternalModification(controller), NOlap::TSnapshot(step, txId));
        }
        shard.Runtime.WaitFor("last plan executed, completion blocked", [&] {
            return !commits.empty();
        }, Timeout);
        UNIT_ASSERT(controller.HasPendingTx());
        UNIT_ASSERT(!controller.GetNextTxToExecute());
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForInternalModification(controller), NOlap::TSnapshot(step, TxId + 2));
        commits.Stop().Unblock();
    }

    Y_UNIT_TEST(ScanBeforeRunningTxReadsEarlierCommit) {
        TTestShard shard;
        SetFakeMediatorAutoAdvance(shard.Runtime, false);
        const auto step = shard.PrepareTwoWrites();
        const NOlap::TSnapshot readSnapshot(step.Val(), SecondTxId - 1);
        TShardReader reader(shard.Runtime, TTestTxConfig::TxTablet0, TableId, readSnapshot);
        reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "timestamp" }));
        reader.StartScanner();
        shard.WaitForScanQueuedBySnapshot();

        auto commits = shard.BlockCommitCompletion();
        shard.Plan(step, { TxId, SecondTxId });
        shard.WaitForBlockedCommit(commits);
        UNIT_ASSERT_VALUES_EQUAL(shard.Tablet().GetSnapshotOrdering().GetLastCompletedTx(), NOlap::TSnapshot(step, TxId));
        shard.Runtime.WaitFor("scan released from the snapshot queue before the second commit completes", [&] {
            return shard.Tablet().GetTabletCounters().GetValue(COUNTER_SCANS_WAITING_SNAPSHOT) == 0;
        }, Timeout);

        commits.Stop().Unblock();
        UNIT_ASSERT(reader.WaitScannerAnswer(Timeout));
        UNIT_ASSERT(!reader.IsError());
        UNIT_ASSERT_VALUES_EQUAL(shard.Tablet().GetTabletCounters().GetValue(COUNTER_SCAN_IN_FLY), 1);
        reader.Ack();
        const auto rows = reader.ContinueReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT(rows);
        UNIT_ASSERT_VALUES_EQUAL(rows->num_rows(), 1);
        const auto timestamps = std::dynamic_pointer_cast<arrow::TimestampArray>(rows->column(0));
        UNIT_ASSERT(timestamps);
        UNIT_ASSERT_VALUES_EQUAL(timestamps->Value(0), 0);
    }

    Y_UNIT_TEST(LockingScanWithoutKeyRangesReturnsBadRequest) {
        TTestShard shard;
        auto scan = std::make_unique<TEvDataShard::TEvKqpScan>();
        scan->Record.SetLocalPathId(TableId);
        scan->Record.MutableSnapshot()->SetStep(shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep() + 1);
        scan->Record.MutableSnapshot()->SetTxId(TxId);
        scan->Record.SetLockTxId(TxId);
        ForwardToTablet(shard.Runtime, shard.Tablet().TabletID(), shard.Sender, scan.release());

        const auto error = shard.Runtime.GrabEdgeEvent<NKqp::TEvKqpCompute::TEvScanError>(shard.Sender, Timeout);
        UNIT_ASSERT(error);
        UNIT_ASSERT_VALUES_EQUAL(error->Get()->Record.GetStatus(), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(error->Get()->Record.IssuesSize(), 1);
        UNIT_ASSERT_STRING_CONTAINS(error->Get()->Record.GetIssues(0).message(), "a locking scan requires at least one key range");
    }

    Y_UNIT_TEST(CopyScanAtDropStepWaitsForDrop) {
        TTestShard shard;
        SetFakeMediatorAutoAdvance(shard.Runtime, false);
        constexpr ui64 copyPathId = 2;
        Y_UNUSED(SetupSchema(shard.Runtime, shard.Sender, TTestSchema::CopyTableTxBody(TableId, copyPathId, 1), TxId));
        const auto dropStep = ProposeSchemaTx(shard.Runtime, shard.Sender, TTestSchema::DropTableTxBody(copyPathId, 2), SecondTxId);

        TShardReader reader(shard.Runtime, TTestTxConfig::TxTablet0, copyPathId, NOlap::TSnapshot::MaxForPlanStep(dropStep.Val()));
        reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "timestamp" }));
        reader.StartScanner();
        shard.WaitForScanQueuedBySnapshot();

        PlanSchemaTx(shard.Runtime, shard.Sender, { dropStep, SecondTxId });
        UNIT_ASSERT(reader.WaitScannerAnswer(Timeout));
        UNIT_ASSERT(reader.IsError());
    }

    Y_UNIT_TEST(WriteReadUsesSnapshotJustBeforeRunningTx) {
        TTestShard shard;
        const auto& tablet = shard.Tablet();
        const auto step = shard.PrepareTwoWrites();
        auto commits = shard.BlockCommitCompletion();
        shard.Plan(step, { TxId, SecondTxId });
        shard.WaitForBlockedCommit(commits);
        const auto& versions = tablet.GetIndexVerified().GetVersionedIndex();
        UNIT_ASSERT_VALUES_EQUAL(tablet.GetSnapshotOrdering().GetReadSnapshotForSnapshotlessWrite(*versions.GetLastSchema(), versions,
                                     tablet.GetProgressTxController()), NOlap::TSnapshot(step, SecondTxId - 1));
        commits.Stop().Unblock();
    }

    Y_UNIT_TEST(SchemaMismatchDoesNotReserveWriteCapacity) {
        TTestShard shard;
        const auto beforeAlter = shard.Tablet().GetSnapshotOrdering().GetLastCompletedTx();
        const NOlap::TSnapshot alter(shard.ProposeSchemaV2(), TxId);
        PlanSchemaTx(shard.Runtime, shard.Sender, alter);
        shard.Runtime.GetAppData(0).ColumnShardConfig.SetWritingInFlightRequestsCountLimit(1);

        const auto writeAt = [&](const NOlap::TSnapshot& snapshot, ui64 writeId) {
            const auto setSnapshot = shard.Runtime.AddObserver<NEvents::TDataEvents::TEvWrite>([&](const auto& ev) {
                auto* mvcc = ev->Get()->Record.MutableMvccSnapshot();
                mvcc->SetStep(snapshot.GetPlanStep());
                mvcc->SetTxId(snapshot.GetTxId());
            });
            const auto& schema = shard.Table.Schema;
            UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, writeId, TableId, MakeTestBlob({ 1, 2 }, schema), schema, false, nullptr,
                NEvWrite::EModificationType::Upsert, /*lockId=*/writeId, /*schemaVersion=*/2));
            const auto reply = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, Timeout);
            UNIT_ASSERT(reply);
            return reply->Get()->Record;
        };

        const auto rejected = writeAt(beforeAlter, TxId + 1);
        UNIT_ASSERT_VALUES_EQUAL(rejected.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(rejected.IssuesSize(), 1);
        UNIT_ASSERT_STRING_CONTAINS(rejected.GetIssues(0).message(), "schema version mismatch");
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 0);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesSizeInFly(), 0);
        UNIT_ASSERT_VALUES_EQUAL(writeAt(alter, TxId + 2).GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST(WriteUsingNewSchemaWaitsForSchemaCommit) {
        TTestShard shard;
        const auto step = shard.ProposeSchemaV2();
        auto commits = shard.BlockCommitCompletion();
        shard.Plan(step, { TxId });
        shard.WaitForBlockedCommit(commits);

        const auto checkSnapshot = shard.Runtime.AddObserver<TEvColumnShard::TEvInternalScan>([&](const auto& scan) {
            UNIT_ASSERT_VALUES_EQUAL(scan->Get()->GetSnapshot(), NOlap::TSnapshot(step.Val(), TxId));
        });
        constexpr ui64 writeId = TxId + 1;
        const auto& schema = shard.Table.Schema;
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, writeId, TableId, MakeTestBlob({ 0, 1 }, schema), schema, false, nullptr,
            NEvWrite::EModificationType::Insert, writeId, 2));
        shard.WaitForScanQueuedBySnapshot();

        commits.Stop().Unblock();
        const auto result = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, Timeout);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }
}

}   // namespace NKikimr::NColumnShard
