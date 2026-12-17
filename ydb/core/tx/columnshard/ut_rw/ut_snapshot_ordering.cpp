#include <ydb/core/base/tablet.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/reader/actor/actor.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/operations/events.h>
#include <ydb/core/tx/columnshard/overload_manager/overload_manager_service.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/test_helper/shard_reader.h>
#include <ydb/core/tx/columnshard/test_helper/shard_writer.h>
#include <ydb/core/tx/columnshard/test_helper/test_combinator.h>
#include <ydb/core/tx/columnshard/transactions/operators/ev_write/sync.h>

namespace NKikimr::NColumnShard {

using namespace NTxUT;

namespace {

using TOverload = NOverload::TOverloadManagerServiceOperator;

constexpr ui64 TableId = 1;
constexpr ui64 TxId = 100;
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

    explicit TTestShard(bool enableWriteBatching = false) {
        TTester::Setup(Runtime);
        if (enableWriteBatching) {
            auto& config = Runtime.GetAppData(0).ColumnShardConfig;
            config.SetOnlyBulkUpsertWritingBuffer(false);
            config.SetWritingBufferDurationMs(TDuration::Minutes(1).MilliSeconds());
        }
        Sender = Runtime.AllocateEdgeActor();
        Y_UNUSED(PrepareTablet(Runtime, TableId, Table.Schema, Table.Pk.size(), Table.Standalone));
    }

    const TColumnShard& Tablet() {
        return *Controller->GetTheOnlyShard();
    }

    auto BlockCommitCompletion() {
        return TBlockEvents<TEvTablet::TEvCommitResult>(Runtime, [this](const auto& ev) {
            if (ev->Get()->TabletID != TTestTxConfig::TxTablet0) {
                return false;
            }
            const auto& controller = Tablet().GetProgressTxController();
            return controller.GetFirstPendingSnapshot() && !controller.GetNextTxToExecute();
        });
    }

    auto BlockNoTxEnqueueCompletion() {
        return TBlockEvents<TEvTablet::TEvCommitResult>(Runtime, [this](const auto& ev) {
            if (ev->Get()->TabletID != TTestTxConfig::TxTablet0) {
                return false;
            }
            const auto next = Tablet().GetProgressTxController().GetNextTxToExecute();
            return next && next->Kind == IPlannedTxs::EQueueEntryKind::NoTxWrite;
        });
    }

    TPlanStep ProposeSchemaV2(ui64 txId = TxId) {
        NKikimrTxColumnShard::TSchemaTxBody tx;
        UNIT_ASSERT(tx.ParseFromString(TTestSchema::AlterTableTxBody(TableId, true, 2, Table.Schema, Table.Pk, {})));
        tx.MutableAlterTable()->MutableSchema()->SetVersion(2);
        return ProposeSchemaTx(Runtime, Sender, tx.SerializeAsString(), txId);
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

    TPlanStep ProposeDistributedCommit(ui64 txId = TxId) {
        UNIT_ASSERT(WriteData(Runtime, Sender, TxId, TableId, MakeTestBlob({ 2, 3 }, Table.Schema), Table.Schema, false, nullptr,
            NEvWrite::EModificationType::Replace, TxId));
        const auto write = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender, Timeout);
        UNIT_ASSERT(write);
        UNIT_ASSERT_VALUES_EQUAL(write->Get()->Record.TxLocksSize(), 1);

        auto commit = MakeHolder<NEvents::TDataEvents::TEvWrite>(txId, NKikimrDataEvents::TEvWrite::MODE_PREPARE);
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

    void WaitForLocalVote(ui64 txId = TxId) {
        const auto op =
            Tablet().GetProgressTxController().GetTxOperatorAs<TEvWriteCommitSyncTransactionOperator>(txId, ETxOperatorStatus::InProgress);
        Runtime.WaitFor("local vote cast, waiting for peer", [&] {
            return op->SerializeToProto().GetPrimaryTabletData().HasTxBroken();
        }, Timeout);
    }

    void SendPeerVote(TPlanStep step, ui64 txId = TxId) {
        NKikimrTx::TReadSetData vote;
        vote.SetDecision(NKikimrTx::TReadSetData::DECISION_COMMIT);
        ForwardToTablet(Runtime, Tablet().TabletID(), Sender,
            new TEvTxProcessing::TEvReadSet(step.Val(), txId, PeerTabletId, Tablet().TabletID(), PeerTabletId, vote.SerializeAsString()));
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

    NOlap::TSnapshot QueueNoTxWriteAfterScan(ui64 minStep = 0) {
        return QueueNoTxPackAfterScan({ { Sender, MakeTestBlob({ 1, 2 }, Table.Schema) } }, minStep);
    }

    NOlap::TSnapshot QueueTwoNoTxWrites(const TActorId& secondSender) {
        const auto first = MakeTestBlob({ 1, 2 }, Table.Schema);
        const auto second = MakeTestBlob({ 2, 3 }, Table.Schema);
        Runtime.GetAppData(0).ColumnShardConfig.SetWritingBufferVolumeBytes(first.size() + second.size() - 1);
        const auto snapshot = QueueNoTxPackAfterScan({ { Sender, first }, { secondSender, second } });
        Runtime.WaitFor("merged portion installed", [&] {
            return !InsertedPortions().empty();
        }, Timeout);
        UNIT_ASSERT_VALUES_EQUAL(InsertedPortions().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(InsertedPortions().begin()->second->GetRecordsCount(), 2);
        return snapshot;
    }

    NOlap::TSnapshot QueueNoTxPackAfterScan(std::initializer_list<std::pair<TActorId, TString>> writes, ui64 minStep = 0) {
        const ui64 step = std::max(minStep, Tablet().GetSnapshotOrdering().GetMaxObservedStep() + 2);
        AdvanceMediatorTime(Runtime, Sender, step);
        TShardReader reader(Runtime, Tablet().TabletID(), TableId, NOlap::TSnapshot::MaxForPlanStep(step));
        reader.SetReplyColumnIds(Table.GetColumnIds({ "timestamp" }));
        reader.ReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());

        ui64 writeId = SecondTxId;
        for (auto [sender, data] : writes) {
            UNIT_ASSERT(WriteData(
                Runtime, sender, writeId++, TableId, data, Table.Schema, false, nullptr, NEvWrite::EModificationType::Upsert, /*lockId=*/0));
        }
        const NOlap::TSnapshot snapshot(step + 1, 1);
        Runtime.WaitFor("NoTx pack waiting for its step", [&] {
            const auto next = Tablet().GetProgressTxController().GetNextTxToExecute();
            return next && next->Kind == IPlannedTxs::EQueueEntryKind::NoTxWrite && next->Snapshot == snapshot;
        }, Timeout);
        return snapshot;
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

    std::optional<NKikimrTxColumnShard::TInternalOperationData> ReadPersistedOperation(TOperationWriteId writeId) {
        const auto query = Sprintf(R"(
            (
                (let key '('('WriteId (Uint64 '%lu))))
                (return (AsList (SetResult 'Result (SelectRow 'Operations key '('Metadata)))))
            )
        )", static_cast<unsigned long>(writeId));
        NKikimrMiniKQL::TResult result;
        UNIT_ASSERT_VALUES_EQUAL(LocalQuery(Runtime, Tablet().TabletID(), query, result), NKikimrProto::OK);
        const auto& row = result.GetValue().GetStruct(0).GetOptional();
        if (!row.HasOptional()) {
            return std::nullopt;
        }
        NKikimrTxColumnShard::TInternalOperationData data;
        UNIT_ASSERT(data.ParseFromString(row.GetOptional().GetStruct(0).GetOptional().GetBytes()));
        return data;
    }

    void WaitForNoTxPublication() {
        Runtime.WaitFor("all NoTx writes published", [&] {
            return !Tablet().GetProgressTxController().GetLastPendingNoTxSnapshot();
        }, Timeout);
    }

    void WriteNoTx(ui64 key, NEvWrite::EModificationType type) {
        UNIT_ASSERT(WriteData(
            Runtime, Sender, key, TableId, MakeTestBlob({ key, key + 1 }, Table.Schema), Table.Schema, false, nullptr, type, /*lockId=*/0));
        ExpectNoTxReply(Sender);
    }

    auto FinishNoTxWriteAfterDrop(NEvWrite::EModificationType modification) {
        constexpr ui64 otherTableId = TableId + 1;
        Y_UNUSED(SetupSchema(
            Runtime, Sender, TTestSchema::CreateTableTxBody(otherTableId, Table.Standalone, Table.Schema, Table.Pk, {}, 1), TxId - 1));
        TBlockEvents<NPrivateEvents::NWrite::TEvWritePortionResult> publication(Runtime);
        UNIT_ASSERT(WriteData(
            Runtime, Sender, TxId, TableId, MakeTestBlob({ 1, 2 }, Table.Schema), Table.Schema, false, nullptr, modification, /*lockId=*/0));
        Runtime.WaitFor("pack ready to publish", [&] {
            return !publication.empty();
        }, Timeout);
        const auto drop = SetupSchema(Runtime, Sender, TTestSchema::DropTableTxBody(TableId, 2), SecondTxId);

        const auto step = drop.Val() + 1;
        AdvanceMediatorTime(Runtime, Sender, step);
        TShardReader reader(Runtime, Tablet().TabletID(), otherTableId, NOlap::TSnapshot::MaxForPlanStep(step));
        reader.SetReplyColumnIds(Table.GetColumnIds({ "timestamp" }));
        reader.ReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT(Tablet().GetSnapshotOrdering().GetPlanForNoTxWrite(Tablet().GetProgressTxController()).MustQueue);

        publication.Stop().Unblock();
        const auto reply = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender, Timeout);
        UNIT_ASSERT(reply);
        return reply->Get()->Record;
    }

    void StartLockingScan(TShardReader& reader, ui64 lockId) {
        const auto configureScan = Runtime.AddObserver<TEvDataShard::TEvKqpScan>([lockId](const auto& ev) {
            ev->Get()->Record.SetTxId(lockId);
            ev->Get()->Record.SetScanId(1);
            ev->Get()->Record.SetLockTxId(lockId);
        });
        reader.SetReplyColumnIds(Table.GetColumnIds({ "timestamp" }));
        reader.StartScanner();
        Runtime.WaitFor("scan registered its lock", [&] {
            return Tablet().GetOperationsManager().GetLockOptional(lockId) != nullptr;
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

    void WaitForScanQueuedBySnapshot() {
        Runtime.WaitFor("scan queued for its snapshot", [&] {
            return Tablet().GetTabletCounters().GetValue(COUNTER_SCANS_WAITING_SNAPSHOT) == 1;
        }, Timeout);
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TSnapshotOrdering) {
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
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetPlanForNoTxWrite(shard.Tablet().GetProgressTxController()).Snapshot, NOlap::TSnapshot(step, 1));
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

    Y_UNIT_TEST(QueuedNoTxWritePersistsCommitDecision) {
        TTestShard shard;
        const auto snapshot = shard.QueueNoTxWriteAfterScan();
        shard.Runtime.WaitFor("uncommitted portion installed", [&] {
            return !shard.InsertedPortions().empty();
        }, Timeout);
        const auto& [insertId, portion] = *shard.InsertedPortions().begin();
        UNIT_ASSERT(!portion->IsCommitted());
        const auto owner = shard.Tablet().GetOperationsManager().GetOperationByInsertWriteIdVerified(insertId);

        const auto data = shard.ReadPersistedOperation(owner->GetWriteId());
        UNIT_ASSERT(data);
        UNIT_ASSERT(data->GetCommitGuaranteed());
        UNIT_ASSERT_VALUES_EQUAL(data->PortionIdsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(data->GetPortionIds(0), portion->GetPortionId());
        UNIT_ASSERT_VALUES_EQUAL(data->GetNoTxCommitSnapshot().GetPlanStep(), snapshot.GetPlanStep());
        UNIT_ASSERT_VALUES_EQUAL(data->GetNoTxCommitSnapshot().GetTxId(), snapshot.GetTxId());

        AdvanceMediatorTime(shard.Runtime, shard.Sender, snapshot.GetPlanStep());
        shard.ExpectNoTxReply(shard.Sender);
        shard.WaitForNoTxPublication();
        UNIT_ASSERT(!shard.ReadPersistedOperation(owner->GetWriteId()));
    }

    Y_UNIT_TEST(NoTxLockIdIsNotReusedAfterRestart) {
        TTestShard shard;
        const auto snapshot = shard.QueueNoTxWriteAfterScan();
        shard.Runtime.WaitFor("queued NoTx portion installed", [&] {
            return !shard.InsertedPortions().empty();
        }, Timeout);
        const auto insertId = shard.InsertedPortions().begin()->first;
        const ui64 lockId = shard.Tablet().GetOperationsManager().GetOperationByInsertWriteIdVerified(insertId)->GetLockId();

        RebootTablet(shard.Runtime, TTestTxConfig::TxTablet0, shard.Sender);
        AdvanceMediatorTime(shard.Runtime, shard.Sender, snapshot.GetPlanStep());
        auto& operations = shard.Tablet().GetOperationsManager();
        shard.Runtime.WaitFor("restored lock released", [&] {
            return !operations.GetLockOptional(lockId);
        }, Timeout);
        UNIT_ASSERT_GT(operations.AllocateNoTxLockId(), lockId);
    }

    Y_UNIT_TEST(TwoRequestsShareOneQueuedNoTxOperation) {
        TTestShard shard(/*enableWriteBatching=*/true);
        shard.Runtime.GetAppData(0).ColumnShardConfig.SetWritingInFlightRequestsCountLimit(2);
        const auto secondSender = shard.Runtime.AllocateEdgeActor();
        const auto snapshot = shard.QueueTwoNoTxWrites(secondSender);
        const auto& operations = shard.Tablet().GetOperationsManager();
        UNIT_ASSERT_VALUES_EQUAL(operations.GetLockIdsOfNotProposedTransactions().size(), 1);
        const auto portion = shard.InsertedPortions().begin()->second;
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 2);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesSizeInFly(), 0);
        UNIT_ASSERT(TOverload::IsWriteSideOverloaded());

        AdvanceMediatorTime(shard.Runtime, shard.Sender, snapshot.GetPlanStep());
        shard.ExpectNoTxReply(shard.Sender);
        shard.ExpectNoTxReply(secondSender);
        shard.WaitForNoTxPublication();
        UNIT_ASSERT_VALUES_EQUAL(portion->GetCommitSnapshotVerified(), snapshot);
        UNIT_ASSERT(operations.GetLockIdsOfNotProposedTransactions().empty());
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 0);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesSizeInFly(), 0);
        UNIT_ASSERT(!TOverload::IsWriteSideOverloaded());
    }

    Y_UNIT_TEST(QueuedNoTxBatchBreaksReadLocksForBothKeys) {
        TTestShard shard(/*enableWriteBatching=*/true);
        constexpr ui64 firstLock = 123;
        constexpr ui64 secondLock = 124;
        const auto readAt = NOlap::TSnapshot::MaxForPlanStep(shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep());
        shard.ReadKeyUnderLock(1, firstLock, readAt);
        shard.ReadKeyUnderLock(2, secondLock, readAt);

        const auto secondSender = shard.Runtime.AllocateEdgeActor();
        const auto snapshot = shard.QueueTwoNoTxWrites(secondSender);
        auto& operations = shard.Tablet().GetOperationsManager();
        UNIT_ASSERT(!operations.GetLockVerified(firstLock).IsBroken());
        UNIT_ASSERT(!operations.GetLockVerified(secondLock).IsBroken());

        AdvanceMediatorTime(shard.Runtime, shard.Sender, snapshot.GetPlanStep());
        shard.ExpectNoTxReply(shard.Sender);
        shard.ExpectNoTxReply(secondSender);
        shard.WaitForNoTxPublication();
        UNIT_ASSERT(operations.GetLockVerified(firstLock).IsBroken());
        UNIT_ASSERT(operations.GetLockVerified(secondLock).IsBroken());
    }

    Y_UNIT_TEST(QueuedNoTxCommitBreaksReadLock) {
        TTestShard shard;
        const auto snapshot = shard.QueueNoTxWriteAfterScan();
        shard.Runtime.WaitFor("uncommitted portion installed", [&] {
            return !shard.InsertedPortions().empty();
        }, Timeout);

        constexpr ui64 lockId = 123;
        const auto readAt = NOlap::TSnapshot::MaxForPlanStep(snapshot.GetPlanStep() - 1);
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadKeyUnderLock(1, lockId, readAt), 0);

        auto& operations = shard.Tablet().GetOperationsManager();
        const auto owner = operations.GetOperationByInsertWriteIdVerified(shard.InsertedPortions().begin()->first);
        shard.Runtime.WaitFor("scan registered its conflict with the queued write", [&] {
            return operations.GetLockVerified(owner->GetLockId()).GetBreakOnCommit().contains(lockId);
        }, Timeout);
        UNIT_ASSERT(!operations.GetLockVerified(lockId).IsBroken());
        AdvanceMediatorTime(shard.Runtime, shard.Sender, snapshot.GetPlanStep());
        shard.ExpectNoTxReply(shard.Sender);
        shard.WaitForNoTxPublication();
        UNIT_ASSERT(operations.GetLockVerified(lockId).IsBroken());
    }

    Y_UNIT_TEST(ScanWaitsForNoTxCommitCompletion) {
        TTestShard shard;
        const auto pack = shard.QueueNoTxWriteAfterScan();
        shard.Runtime.WaitFor("uncommitted portion installed", [&] {
            return !shard.InsertedPortions().empty();
        }, Timeout);
        auto commits = shard.BlockCommitCompletion();
        AdvanceMediatorTime(shard.Runtime, shard.Sender, pack.GetPlanStep());
        shard.WaitForBlockedCommit(commits);

        TShardReader reader(shard.Runtime, shard.Tablet().TabletID(), TableId, pack);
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
        const auto step = shard.ProposeDistributedCommit();
        shard.Plan(step, { TxId });
        shard.WaitForLocalVote();
        shard.WriteNoTx(1, NEvWrite::EModificationType::Upsert);

        auto sender = shard.Runtime.AllocateEdgeActor();
        const auto& schema = shard.Table.Schema;
        UNIT_ASSERT(WriteData(shard.Runtime, sender, TxId, TableId, MakeTestBlob({ 1, 2 }, schema), schema, false, nullptr,
            NEvWrite::EModificationType::Insert, /*lockId=*/0));
        shard.WaitForScanQueuedBySnapshot();
        shard.WriteNoTx(1, NEvWrite::EModificationType::Delete);

        shard.SendPeerVote(step);
        shard.ExpectPlannedTxReply(TxId);
        const auto reply = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(sender, Timeout);
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);
    }

    Y_UNIT_TEST(NoTxReplyWaitsForMediatorStepButNotPublication) {
        TTestShard shard;
        const auto snapshot = shard.QueueNoTxWriteAfterScan();
        shard.Runtime.WaitFor("uncommitted portion installed", [&] {
            return !shard.InsertedPortions().empty();
        }, Timeout);
        UNIT_ASSERT(!shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, TDuration::Seconds(1)));

        auto commits = shard.BlockCommitCompletion();
        AdvanceMediatorTime(shard.Runtime, shard.Sender, snapshot.GetPlanStep());
        shard.WaitForBlockedCommit(commits);
        shard.ExpectNoTxReply(shard.Sender);
        commits.Stop().Unblock();
        shard.WaitForNoTxPublication();
    }

    Y_UNIT_TEST(PlanStepReleasesNoTxReplyBeforePublication) {
        TTestShard shard;
        const auto minStep = shard.ProposeSchemaV2();
        const auto snapshot = shard.QueueNoTxWriteAfterScan(minStep.Val());
        shard.Runtime.WaitFor("uncommitted portion installed", [&] {
            return !shard.InsertedPortions().empty();
        }, Timeout);

        TBlockEvents<TEvTablet::TEvCommitResult> commits(shard.Runtime, [&](const auto& ev) {
            return ev->Get()->TabletID == shard.Tablet().TabletID();
        });
        shard.Plan(TPlanStep(snapshot.GetPlanStep()), { TxId });
        shard.WaitForBlockedCommit(commits);
        shard.ExpectNoTxReply(shard.Sender);
        commits.Stop().Unblock();
        shard.WaitForNoTxPublication();
    }

    Y_UNIT_TEST(NoTxRepliesOnceWhenPlanAndMediatorReachSameStep) {
        TTestShard shard;
        // The last txId forces the NoTx write onto the next step while the peer vote blocks publication.
        constexpr ui64 commitTxId = Max<ui64>();
        const auto commitStep = shard.ProposeDistributedCommit(commitTxId);
        const auto schemaStep = shard.ProposeSchemaV2(SecondTxId);
        const TPlanStep step(std::max(commitStep.Val(), schemaStep.Val()));
        shard.Plan(step, { commitTxId });
        shard.WaitForLocalVote(commitTxId);

        const NOlap::TSnapshot snapshot(step.Val() + 1, 1);
        auto sender = shard.Runtime.AllocateEdgeActor();
        const auto& schema = shard.Table.Schema;
        UNIT_ASSERT(WriteData(shard.Runtime, sender, 1, TableId, MakeTestBlob({ 1, 2 }, schema), schema, false, nullptr,
            NEvWrite::EModificationType::Upsert, /*lockId=*/0));
        shard.Runtime.WaitFor("NoTx write queued behind the distributed commit", [&] {
            return shard.InsertedPortions().size() == 2;
        }, Timeout);
        UNIT_ASSERT(shard.Tablet().GetProgressTxController().GetLastPendingNoTxSnapshot() == snapshot);

        shard.Plan(TPlanStep(snapshot.GetPlanStep()), { SecondTxId });
        shard.ExpectNoTxReply(sender);

        bool notified = false;
        const auto observer = shard.Runtime.AddObserver<TEvMediatorTimecast::TEvNotifyPlanStep>([&](const auto& ev) {
            if (ev->Get()->TabletId == TTestTxConfig::TxTablet0 && ev->Get()->PlanStep == snapshot.GetPlanStep()) {
                notified = true;
            }
        });
        AdvanceMediatorTime(shard.Runtime, shard.Sender, snapshot.GetPlanStep());
        shard.Runtime.WaitFor("mediator notification for the same step", [&] {
            return notified;
        }, Timeout);
        UNIT_ASSERT(!shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(sender, TDuration::Seconds(1)));

        shard.SendPeerVote(step, commitTxId);
        shard.WaitForNoTxPublication();
        UNIT_ASSERT(!shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(sender, TDuration::Seconds(1)));
    }

    Y_UNIT_TEST(PendingSchemaChangePreventsEarlyReply) {
        TTestShard shard;
        // Use the last txId so both writes have to wait for the next step.
        constexpr ui64 schemaTxId = Max<ui64>();
        const auto step = shard.ProposeSchemaV2(schemaTxId);
        auto schemaCommit = shard.BlockCommitCompletion();
        shard.Plan(step, { schemaTxId });
        shard.WaitForBlockedCommit(schemaCommit);

        const auto upsert = [&](TActorId sender, ui64 key) {
            const auto& schema = shard.Table.Schema;
            UNIT_ASSERT(WriteData(shard.Runtime, sender, key, TableId, MakeTestBlob({ key, key + 1 }, schema), schema, false, nullptr,
                NEvWrite::EModificationType::Upsert, /*lockId=*/0, /*schemaVersion=*/2));
        };
        upsert(shard.Sender, 1);
        shard.Runtime.WaitFor("first write reserved while schema change is pending", [&] {
            return shard.Tablet().GetProgressTxController().GetLastPendingNoTxSnapshot() == NOlap::TSnapshot(step.Val() + 1, 1);
        }, Timeout);
        schemaCommit.Stop().Unblock();
        shard.Runtime.WaitFor("first write enqueued", [&] {
            return !shard.InsertedPortions().empty();
        }, Timeout);

        const auto secondSender = shard.Runtime.AllocateEdgeActor();
        upsert(secondSender, 2);
        shard.Runtime.WaitFor("second write enqueued", [&] {
            return shard.InsertedPortions().size() == 2;
        }, Timeout);

        TBlockEvents<TEvTablet::TEvCommitResult> commits(shard.Runtime, [&](const auto& ev) {
            return ev->Get()->TabletID == shard.Tablet().TabletID();
        });
        AdvanceMediatorTime(shard.Runtime, shard.Sender, step.Val() + 1);
        shard.WaitForBlockedCommit(commits);
        shard.ExpectNoTxReply(secondSender);
        UNIT_ASSERT(!shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, TDuration::Seconds(1)));
        commits.Stop().Unblock();
        shard.ExpectNoTxReply(shard.Sender);
    }

    Y_UNIT_TEST(NoTxWriteRepliesBeforeDistributedCommit) {
        TTestShard shard;
        const auto step = shard.ProposeDistributedCommit();
        shard.Plan(step, { TxId });
        shard.WaitForLocalVote();
        shard.WriteNoTx(1, NEvWrite::EModificationType::Upsert);

        const auto& controller = shard.Tablet().GetProgressTxController();
        UNIT_ASSERT(controller.GetLastPendingNoTxSnapshot() == NOlap::TSnapshot(step.Val(), TxId + 1));
        UNIT_ASSERT_VALUES_EQUAL(shard.InsertedPortions().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 1);

        shard.SendPeerVote(step);
        shard.ExpectPlannedTxReply(TxId);
        shard.WaitForNoTxPublication();
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 0);
        UNIT_ASSERT(!shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, TDuration::Seconds(1)));
    }

    Y_UNIT_TEST(PlannedTxWaitsForNoTxEnqueue) {
        TTestShard shard;
        std::vector<ui64> writeIds;
        UNIT_ASSERT(WriteData(
            shard.Runtime, shard.Sender, TxId, TableId, MakeTestBlob({ 2, 3 }, shard.Table.Schema), shard.Table.Schema, true, &writeIds));
        const auto minStep = ProposeCommit(shard.Runtime, shard.Sender, TxId, writeIds);
        auto commits = shard.BlockNoTxEnqueueCompletion();
        const auto pack = shard.QueueNoTxWriteAfterScan(minStep.Val());
        shard.WaitForBlockedCommit(commits);
        shard.Plan(TPlanStep(pack.GetPlanStep()), { TxId });
        shard.Runtime.WaitFor("same-step plan received", [&] {
            return shard.Tablet().GetSnapshotOrdering().GetLastPlannedSnapshot() == NOlap::TSnapshot(pack.GetPlanStep(), TxId);
        }, Timeout);
        UNIT_ASSERT(shard.Tablet().GetProgressTxController().GetLastPendingNoTxSnapshot() == pack);
        commits.Stop().Unblock();
        shard.ExpectNoTxReply(shard.Sender);
        shard.ExpectPlannedTxReply(TxId);
    }

    Y_UNIT_TEST_DUO(NoTxWriteAbortsConflictingPreparedTx, Queued) {
        TTestShard shard;
        constexpr ui64 lockId = 123;
        const auto snapshot = NOlap::TSnapshot::MaxForPlanStep(shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep());
        shard.ReadKeyUnderLock(1, lockId, snapshot);

        TShardWriter writer(shard.Runtime, shard.Tablet().TabletID(), TableId, lockId);
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, TxId, TableId, MakeTestBlob({ 2, 3 }, shard.Table.Schema), shard.Table.Schema, true,
            nullptr, NEvWrite::EModificationType::Replace, lockId));
        const auto minStep = writer.StartCommit(TxId);
        if (Queued) {
            const auto pack = shard.QueueNoTxWriteAfterScan(minStep.Val());
            shard.Runtime.WaitFor("both writes installed", [&] {
                return shard.InsertedPortions().size() == 2;
            }, Timeout);
            UNIT_ASSERT(!shard.Tablet().GetOperationsManager().GetLockVerified(lockId).IsBroken());
            shard.Plan(TPlanStep(pack.GetPlanStep()), { TxId });
            shard.ExpectNoTxReply(shard.Sender);
        } else {
            const ui64 step = std::max(minStep.Val(), snapshot.GetPlanStep() + 2);
            AdvanceMediatorTime(shard.Runtime, shard.Sender, step);
            UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, SecondTxId, TableId, MakeTestBlob({ 1, 2 }, shard.Table.Schema),
                shard.Table.Schema, true, nullptr, NEvWrite::EModificationType::Upsert, /*lockId=*/0));
            shard.Plan(TPlanStep(step + 1), { TxId });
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
        const auto data = shard.ReadPersistedOperation(writeId);
        UNIT_ASSERT(data && data->HasCommitGuaranteed());
        UNIT_ASSERT(!data->GetCommitGuaranteed());

        shard.SendPeerVote(step);
        shard.ExpectPlannedTxReply(TxId);
        const auto reply = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, Timeout);
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetTxId(), requestTxId);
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
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetPlanForNoTxWrite(shard.Tablet().GetProgressTxController()).Snapshot,
            NOlap::TSnapshot(ordering.GetMaxObservedStep() + 1, 1));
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
        UNIT_ASSERT(controller.GetFirstPendingSnapshot());
        UNIT_ASSERT(!controller.GetNextTxToExecute());
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForInternalModification(controller), NOlap::TSnapshot(step, TxId + 2));
        commits.Stop().Unblock();
    }

    Y_UNIT_TEST(ScanBeforeRunningTxReadsEarlierCommit) {
        TTestShard shard;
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
