#include "columnshard_impl.h"

#include "blobs_action/transaction/tx_blobs_written.h"
#include "blobs_action/transaction/tx_draft.h"
#include "common/limits.h"
#include "counters/columnshard.h"
#include "engines/column_engine_logs.h"
#include "operations/batch_builder/builder.h"
#include "operations/manager.h"
#include "operations/write_data.h"
#include "transactions/operators/ev_write/primary.h"
#include "transactions/operators/ev_write/secondary.h"
#include "transactions/operators/ev_write/sync.h"

#include <ydb/core/tx/columnshard/tablet/write_queue.h>
#include <ydb/core/tx/columnshard/tracing/probes.h>
#include <ydb/core/tx/conveyor_composite/usage/service.h>
#include <ydb/core/tx/data_events/events.h>

#include <ydb/library/actors/struct_log/log_stack.h>

namespace NKikimr::NColumnShard {

LWTRACE_USING(YDB_CS);

using namespace NTabletFlatExecutor;

void TColumnShard::OverloadWriteFail(const EOverloadStatus overloadReason, const NEvWrite::TWriteMeta& writeMeta, const ui64 writeSize,
    const ui64 cookie, std::unique_ptr<NActors::IEventBase>&& event, const TActorContext& ctx) {
    Counters.GetTabletCounters()->IncCounter(COUNTER_WRITE_FAIL);
    Counters.GetCSCounters().OnWriteOverload(overloadReason, writeSize);
    switch (overloadReason) {
        case EOverloadStatus::Disk:
            Counters.OnWriteOverloadDisk();
            break;
        case EOverloadStatus::OverloadMetadata:
            Counters.OnWriteOverloadMetadata(writeSize);
            break;
        case EOverloadStatus::OverloadCompaction:
            Counters.OnWriteOverloadCompaction(writeSize);
            break;
        case EOverloadStatus::ShardTxInFly:
            Counters.OnWriteOverloadShardTx(writeSize);
            break;
        case EOverloadStatus::ShardWritesInFly:
            Counters.OnWriteOverloadShardWrites(writeSize);
            break;
        case EOverloadStatus::ShardWritesSizeInFly:
            Counters.OnWriteOverloadShardWritesSize(writeSize);
            break;
        case EOverloadStatus::RejectProbability:
            Counters.OnWriteOverloadRejectProbability(writeSize);
            break;
        case EOverloadStatus::SmallBlobsQuota:
            Counters.OnWriteOverloadSmallBlobsQuota(writeSize);
            break;
        case EOverloadStatus::None:
            Y_ABORT("invalid function usage");
    }

    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
        {"event", "write_overload"},
        {"size", writeSize},
        {"pathId", writeMeta.GetPathId()},
        {"reason", overloadReason});

    ctx.Send(writeMeta.GetSource(), event.release(), 0, cookie);
}

TColumnShard::EOverloadStatus TColumnShard::CheckOverloadedWait(const TInternalPathId pathId) const {
    if (AppDataVerified().FeatureFlags.GetEnableSmallBlobsQuotaEnforcement() && SpaceWatcher->SubDomainSmallBlobsQuotaExceeded) {
        return EOverloadStatus::SmallBlobsQuota;
    }
    Counters.GetCSCounters().OnIndexMetadataLimit(NOlap::IColumnEngine::GetMetadataLimit());
    if (TablesManager.GetPrimaryIndex()) {
        if (TablesManager.GetPrimaryIndex()->IsOverloadedByMetadata(NOlap::IColumnEngine::GetMetadataLimit())) {
            return EOverloadStatus::OverloadMetadata;
        }
        auto& engineForLogs = TablesManager.GetPrimaryIndexAsVerified<NOlap::TColumnEngineForLogs>();
        auto badPortionsCounter = engineForLogs.GetBadPortionsCounter();
        if (engineForLogs.GetGranuleVerified(pathId).GetOptimizerPlanner().IsOverloaded(badPortionsCounter)) {
            return EOverloadStatus::OverloadCompaction;
        }
    }
    return EOverloadStatus::None;
}

void TColumnShard::Handle(NPrivateEvents::NWrite::TEvWritePortionResult::TPtr& ev, const TActorContext& ctx) {
    TMemoryProfileGuard mpg("TEvWritePortionResult");
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE,
        {"tabletId", TabletID()},
        {"event", "TEvWritePortionResult"});
    TInsertedPortions portionsToInsert = ev->Get()->DetachInsertedData();
    if (ev->Get()->GetWriteStatus() == NKikimrProto::OK) {
        const TMonotonic now = TMonotonic::Now();
        for (auto&& i : portionsToInsert.GetWriteResults()) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
                {"writingSize", i.GetDataSize()},
                {"event", "data_write_finished"},
                {"writingId", i.GetWriteMeta().GetId()});
            i.MutableWriteMeta().OnStage(NEvWrite::EWriteStage::SuccessWritingToLocalDB);
            const bool isDelete = i.GetWriteMeta().GetModificationType() == NEvWrite::EModificationType::Delete;
            if (i.GetWriteMeta().IsBulk()) {
                Counters.OnWritePutBulkBlobsSuccess(now - i.GetWriteMeta().GetWriteStartInstant(), i.GetRecordsCount(), isDelete);
            } else {
                Counters.OnWritePutBlobsSuccess(now - i.GetWriteMeta().GetWriteStartInstant(), i.GetRecordsCount(), isDelete);
            }
        }
        Execute(new TTxBlobsWritingFinished(this, ev->Get()->GetWriteAction(), std::move(portionsToInsert)), ctx);
    } else {
        const TMonotonic now = TMonotonic::Now();
        for (auto&& i : portionsToInsert.GetWriteResults()) {
            i.MutableWriteMeta().OnStage(NEvWrite::EWriteStage::FailWritingToLocalDB);
            if (i.GetWriteMeta().IsBulk()) {
                Counters.OnWritePutBulkBlobsFailed(now - i.GetWriteMeta().GetWriteStartInstant(), i.GetRecordsCount());
            } else {
                Counters.OnWritePutBlobsFailed(now - i.GetWriteMeta().GetWriteStartInstant(), i.GetRecordsCount());
            }
            Counters.GetCSCounters().OnWritePutBlobsFail(now - i.GetWriteMeta().GetWriteStartInstant());
            YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
                {"writingSize", i.GetDataSize()},
                {"event", "data_write_error"},
                {"writingId", i.GetWriteMeta().GetId()},
                {"reason", i.GetErrorMessage()});
            Counters.GetWritesMonitor()->OnFinishWrite(i.GetDataSize(), 1);
        }

        Execute(new TTxBlobsWritingFailed(this, std::move(portionsToInsert)), ctx);
    }
}

void TColumnShard::Handle(TEvPrivate::TEvWriteBlobsResult::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE,
        {"tabletId", TabletID()},
        {"event", "TEvWriteBlobsResult"});

    auto& putResult = ev->Get()->GetPutResult();
    AFL_VERIFY(putResult.GetPutStatus() != NKikimrProto::OK);
    OnYellowChannels(putResult);
    NOlap::TWritingBuffer& wBuffer = ev->Get()->MutableWritesBuffer();
    auto baseAggregations = wBuffer.GetAggregations();
    wBuffer.InitReplyReceived(TMonotonic::Now());

    for (auto&& aggr : baseAggregations) {
        const auto& writeMeta = aggr->GetWriteMeta();
        aggr->MutableWriteMeta().OnStage(NEvWrite::EWriteStage::Aborted);
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
            {"event", "blobs_write_finished"},
            {"writingSize", aggr->GetSize()},
            {"writingId", writeMeta.GetId()},
            {"status", putResult.GetPutStatus()});
        Counters.GetWritesMonitor()->OnFinishWrite(aggr->GetSize(), 1);

        Counters.GetCSCounters().OnWritePutBlobsFail(TMonotonic::Now() - writeMeta.GetWriteStartInstant());
        Counters.GetTabletCounters()->IncCounter(COUNTER_WRITE_FAIL);

        AFL_VERIFY(!writeMeta.HasLongTxId());
        auto operation = OperationsManager->GetOperationVerified((TOperationWriteId)writeMeta.GetWriteId());
<<<<<<< HEAD
        LWPROBE(EvWriteResult, TabletID(), writeMeta.GetSource().ToString(), 0, operation->GetCookie(), "write_blob_result", false,
            ev->Get()->GetErrorMessage() ? ev->Get()->GetErrorMessage() : "put data fails");
        auto result = NEvents::TDataEvents::TEvWriteResult::BuildError(TabletID(), operation->GetLockId(), ev->Get()->GetWriteResultStatus(),
            ev->Get()->GetErrorMessage() ? ev->Get()->GetErrorMessage() : "put data fails");
=======
        const TString errorMessage = ev->Get()->GetErrorMessage() ? ev->Get()->GetErrorMessage() : "put data fails";
        NColumnShard::TrackWriteFailed(writeMeta, "write_blob_result", ToString(ev->Get()->GetWriteResultStatus()), errorMessage);
        auto result = NEvents::TDataEvents::TEvWriteResult::BuildError(
            TabletID(), operation->GetErrorReplyTxId(writeMeta), ev->Get()->GetWriteResultStatus(), errorMessage);
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
        ctx.Send(writeMeta.GetSource(), result.release(), 0, operation->GetCookie());
        Counters.GetCSCounters().OnFailedWriteResponse(EWriteFailReason::PutBlob);
        wBuffer.RemoveData(aggr, StoragesManager->GetInsertOperator());
        FinishFailedWrite(*operation);
    }
    AFL_VERIFY(wBuffer.IsEmpty());
}

void TColumnShard::Handle(TEvPrivate::TEvWriteDraft::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxWriteDraft(this, ev->Get()->WriteController), ctx);
}

class TCommitOperation {
private:
    const ui64 TabletId;

public:
    using TPtr = std::shared_ptr<TCommitOperation>;

    bool NeedSyncLocks() const {
        return SendingShards.size() || ReceivingShards.size();
    }

    bool IsPrimary() const {
        AFL_VERIFY(NeedSyncLocks());
        return TabletId == ArbiterColumnShard;
    }

    TCommitOperation(const ui64 tabletId)
        : TabletId(tabletId)
    {
    }

    TConclusionStatus Parse(const NEvents::TDataEvents::TEvWrite& evWrite) {
        TxId = evWrite.Record.GetTxId();
        NActors::TLogContextGuard lGuard = NActors::TLogContextBuilder::Build()("tx_id", TxId);
        const auto& locks = evWrite.Record.GetLocks();
        AFL_VERIFY(!locks.GetLocks().empty());
        auto& lock = locks.GetLocks()[0];
        LockId = lock.GetLockId();
        SendingShards = std::set<ui64>(locks.GetSendingShards().begin(), locks.GetSendingShards().end());
        ReceivingShards = std::set<ui64>(locks.GetReceivingShards().begin(), locks.GetReceivingShards().end());
        if (SendingShards.empty() != ReceivingShards.empty()) {
            return TConclusionStatus::Fail("incorrect synchronization data (send/receiving lists)");
        }
        if (ReceivingShards.size() && SendingShards.size()) {
            if (!ReceivingShards.contains(TabletId) && !SendingShards.contains(TabletId)) {
                return TConclusionStatus::Fail("current tablet_id is absent in sending and receiving lists");
            }
            if (!locks.HasArbiterColumnShard()) {
                return TConclusionStatus::Fail("no arbiter info in request");
            }
            ArbiterColumnShard = locks.GetArbiterColumnShard();
            if (IsPrimary()) {
                if (!ReceivingShards.contains(ArbiterColumnShard)) {
                    YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
                        {"event", "incorrect arbiter"},
                        {"arbiterId", ArbiterColumnShard},
                        {"receiving", JoinSeq(", ", ReceivingShards)},
                        {"sending", JoinSeq(", ", SendingShards)});
                    return TConclusionStatus::Fail("arbiter is absent in receiving lists");
                }
            } else {
                auto validateShards = [this](const std::set<ui64>& shards) -> bool {
                    //shards lists for a secondaty shard must contain either arbiter only or a pair: arbiter and current tablet_id
                    if (!shards.contains(ArbiterColumnShard)) {
                        return false;
                    }
                    if (shards.size() == 1) {
                        return true;
                    }
                    if ((shards.size() != 2) || !shards.contains(TabletId)) {
                        return false;
                    }
                    return true;
                };
                if (!validateShards(ReceivingShards)) {
                    YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
                        {"event", "incorrect receiving shards list"},
                        {"arbiterId", ArbiterColumnShard},
                        {"receiving", JoinSeq(", ", ReceivingShards)});
                    return TConclusionStatus::Fail("incorrect receiving shards list");
                }
                if (!validateShards(SendingShards)) {
                    YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
                        {"event", "incorrect sending shards list"},
                        {"arbiterId", ArbiterColumnShard},
                        {"sending", JoinSeq(", ", SendingShards)});
                    return TConclusionStatus::Fail("incorrect sending shards list");
                }
            }
        }

        Generation = lock.GetGeneration();
        InternalGenerationCounter = lock.GetCounter();
        if (!GetLockId()) {
            return TConclusionStatus::Fail("not initialized lock info in commit message");
        }
        if (!TxId) {
            return TConclusionStatus::Fail("not initialized TxId for commit event");
        }
        if (locks.GetOp() != NKikimrDataEvents::TKqpLocks::Commit) {
            return TConclusionStatus::Fail("incorrect message type");
        }
        return TConclusionStatus::Success();
    }

    std::unique_ptr<NColumnShard::TEvWriteCommitSyncTransactionOperator> CreateTxOperator(
        const NKikimrTxColumnShard::ETransactionKind kind) const {
        if (IsPrimary()) {
            return std::make_unique<NColumnShard::TEvWriteCommitPrimaryTransactionOperator>(
                TFullTxInfo::BuildFake(kind), LockId, ReceivingShards, SendingShards);
        } else {
            return std::make_unique<NColumnShard::TEvWriteCommitSecondaryTransactionOperator>(
                TFullTxInfo::BuildFake(kind), LockId, ArbiterColumnShard, ReceivingShards.contains(TabletId));
        }
    }

private:
    YDB_READONLY(ui64, LockId, 0);
    YDB_READONLY(ui64, Generation, 0);
    YDB_READONLY(ui64, InternalGenerationCounter, 0);
    YDB_READONLY(ui64, TxId, 0);
    YDB_READONLY_DEF(std::set<ui64>, SendingShards);
    YDB_READONLY_DEF(std::set<ui64>, ReceivingShards);
    ui64 ArbiterColumnShard = 0;
};

class TProposeWriteTransaction: public TExtendedTransactionBase {
private:
    using TBase = TExtendedTransactionBase;

public:
    TProposeWriteTransaction(TColumnShard* self, TCommitOperation::TPtr op, const TActorId source, const ui64 cookie)
        : TBase(self, "TProposeWriteTransaction")
        , WriteCommit(op)
        , Source(source)
        , Cookie(cookie)
    {
    }

    virtual bool DoExecute(TTransactionContext& txc, const TActorContext&) override {
        NKikimrTxColumnShard::TCommitWriteTxBody proto;
        NKikimrTxColumnShard::ETransactionKind kind;
        if (WriteCommit->NeedSyncLocks()) {
            if (WriteCommit->IsPrimary()) {
                kind = NKikimrTxColumnShard::TX_KIND_COMMIT_WRITE_PRIMARY;
            } else {
                kind = NKikimrTxColumnShard::TX_KIND_COMMIT_WRITE_SECONDARY;
            }
            proto = WriteCommit->CreateTxOperator(kind)->SerializeToProto();
        } else {
            kind = NKikimrTxColumnShard::TX_KIND_COMMIT_WRITE;
        }
        proto.SetLockId(WriteCommit->GetLockId());
        TxOperator = Self->GetProgressTxController().StartProposeOnExecute(
            TTxController::TTxInfo(kind, WriteCommit->GetTxId(), Source, Self->GetSnapshotOrdering().GetMinStepForTxProposal(), Cookie, {}),
            proto.SerializeAsString(), txc);
        return true;
    }

    virtual void DoComplete(const TActorContext& ctx) override {
        Self->GetProgressTxController().FinishProposeOnComplete(WriteCommit->GetTxId(), ctx);
    }

    TTxType GetTxType() const override {
        return TXTYPE_PROPOSE;
    }

private:
    TCommitOperation::TPtr WriteCommit;
    TActorId Source;
    ui64 Cookie;
    std::shared_ptr<TTxController::ITransactionOperator> TxOperator;
};

bool TColumnShard::ProposeTransaction(std::shared_ptr<TCommitOperation> op, const TActorId source, const ui64 cookie) {
    if (auto lock = OperationsManager->GetLockOptional(op->GetLockId()); lock && !lock->TryProposeTransaction(op->GetTxId())) {
        return false;
    }
    Execute(new TProposeWriteTransaction(this, op, source, cookie));
    return true;
}

static TConclusionStatus ValidateWriteSchema(const NEvents::TDataEvents::TEvWrite::TPtr& ev, const TUnifiedPathId& pathId,
    const NOlap::TVersionedIndex& versionedIndex, ui64 requestSchemaVersion, const NOlap::TSnapshot& mvccSnapshot) {
    if (mvccSnapshot == NOlap::TSnapshot::Zero()) {
        return TConclusionStatus::Success();
    }

    const auto snapshotSchemaVersion = versionedIndex.GetSchemaVerified(mvccSnapshot)->GetVersion();
    if (snapshotSchemaVersion == requestSchemaVersion) {
        return TConclusionStatus::Success();
    }

    const auto& record = ev->Get()->Record;
    const auto tableId = pathId.GetSchemeShardLocalPathId();
    YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
        {"event", "schema_version_mismatch"},
        {"txId", record.GetTxId()},
        {"snapshot", TStringBuilder() << mvccSnapshot},
        {"snapshotSchemaVersion", snapshotSchemaVersion},
        {"requestSchemaVersion", requestSchemaVersion},
        {"tableId", tableId},
        {"lockId", record.GetLockTxId()},
        {"pathId", pathId},
        {"source", ev->Sender},
        {"cookie", ev->Cookie});

    return TConclusionStatus::Fail(TStringBuilder() << "schema version mismatch with snapshot: "
                                                    << "tx_id=" << record.GetTxId() << ", snapshot=" << mvccSnapshot
                                                    << ", snapshot_schema_version=" << snapshotSchemaVersion << ", request_schema_version="
                                                    << requestSchemaVersion << ", table_id=" << tableId << ", lock_id=" << record.GetLockTxId());
}

void TColumnShard::Handle(NEvents::TDataEvents::TEvWrite::TPtr& ev, const TActorContext& ctx) {
    TMemoryProfileGuard mpg("NEvents::TDataEvents::TEvWrite");
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE,
        {"tabletId", TabletID()},
        {"event", "TEvWrite"});

    const auto& record = ev->Get()->Record;
    const auto source = ev->Sender;
    const auto cookie = ev->Cookie;

    std::optional<TDuration> writeTimeout;
    if (record.HasTimeoutSeconds()) {
        writeTimeout = TDuration::Seconds(record.GetTimeoutSeconds());
    }

    if (!TablesManager.GetPrimaryIndex()) {
        LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0, "", false, false,
            ToString(NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST), "schema not ready for writing");
        Counters.GetTabletCounters()->IncCounter(COUNTER_WRITE_FAIL);
        auto result = NEvents::TDataEvents::TEvWriteResult::BuildError(
            TabletID(), 0, NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST, "schema not ready for writing");
        ctx.Send(source, result.release(), 0, cookie);
        return;
    }

    const auto behaviourConclusion = TOperationsManager::GetBehaviour(*ev->Get());
    YDB_LOG_TRACE_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
        {"evWrite", record.DebugString()});
    if (behaviourConclusion.IsFail()) {
        LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0, "", false, false,
            ToString(NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST), "invalid write event: " + behaviourConclusion.GetErrorMessage());
        Counters.GetTabletCounters()->IncCounter(COUNTER_WRITE_FAIL);
        auto result = NEvents::TDataEvents::TEvWriteResult::BuildError(TabletID(), 0, NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST,
            "invalid write event: " + behaviourConclusion.GetErrorMessage());
        ctx.Send(source, result.release(), 0, cookie);
        return;
    }
    auto behaviour = *behaviourConclusion;

    if (behaviour == EOperationBehaviour::AbortWriteLock) {
        LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0, "AbortWriteLock",
            true, false, ToString(NKikimrDataEvents::TEvWriteResult::STATUS_UNSPECIFIED), "");
        auto lockId = record.GetLocks().GetLocks()[0].GetLockId();
        TransactionToAbort(lockId);
        // answer kqp right away, the actual aborting may happen later (or might already happened)
        LWPROBE(EvWriteResult, TabletID(), source.ToString(), lockId, cookie, "abort", true, "");
        auto result = NEvents::TDataEvents::TEvWriteResult::BuildCompleted(TabletID(), lockId);
        ctx.Send(source, result.release(), 0, cookie);
        return;
    }

    const auto sendError = [&](const TString& message, const NKikimrDataEvents::TEvWriteResult::EStatus status) {
        Counters.GetTabletCounters()->IncCounter(COUNTER_WRITE_FAIL);
        LWPROBE(EvWriteResult, TabletID(), source.ToString(), record.GetTxId(), cookie, "immediate error", false, message);
        auto result = NEvents::TDataEvents::TEvWriteResult::BuildError(TabletID(), record.GetTxId(), status, message);
        ctx.Send(source, result.release(), 0, cookie);
    };

    if (behaviour == EOperationBehaviour::WriteWithLock) {
        if (auto lock = OperationsManager->GetLockOptional(record.GetLockTxId()); lock && lock->NeedsAborting()) {
            sendError("lock is already aborted", NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
            return;
        }
    }

    const auto inFlightLocksRangesBytes = NOlap::TPKRangesFilter::GetFiltersTotalMemorySize();
    const ui64 inFlightLocksRangesBytesLimit = AppDataVerified().ColumnShardConfig.GetInFlightLocksRangesBytesLimit();
    if (behaviour == EOperationBehaviour::WriteWithLock && inFlightLocksRangesBytes > inFlightLocksRangesBytesLimit) {
        TransactionToAbort(record.GetLockTxId());
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "In flight locks ranges bytes limit exceeded"},
            {"inFlightLocksRangesBytes", inFlightLocksRangesBytes},
            {"inFlightLocksRangesBytesLimit", inFlightLocksRangesBytesLimit});
        sendError("overloaded by in flight locks ranges memory limit", NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
        return;
    }

    if (behaviour == EOperationBehaviour::CommitWriteLock) {
        auto commitOperation = std::make_shared<TCommitOperation>(TabletID());
        auto conclusionParse = commitOperation->Parse(*ev->Get());
        if (conclusionParse.IsFail()) {
            LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0,
                "CommitWriteLock", true, false, ToString(NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST),
                conclusionParse.GetErrorMessage());
            sendError(conclusionParse.GetErrorMessage(), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        } else {
            auto* lockInfo = OperationsManager->GetLockOptional(commitOperation->GetLockId());
            if (!lockInfo) {
                LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0,
                    "CommitWriteLock", true, false, ToString(NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN),
                    "missing lock for commit: " + ::ToString(commitOperation->GetLockId()));
                sendError("missing lock for commit: " + ::ToString(commitOperation->GetLockId()),
                    NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
            } else {
                THashSet<TSchemeShardLocalPathId> schemeShardLocalPathIds;
                for (const auto& op : lockInfo->GetWriteOperations()) {
                    schemeShardLocalPathIds.insert(op->GetPathId().GetSchemeShardLocalPathId());
                }
                for (const auto& ev : lockInfo->GetEvents()) {
                    schemeShardLocalPathIds.insert(ev->GetPathId().GetSchemeShardLocalPathId());
                }
                for (const auto& p : schemeShardLocalPathIds) {
                    if (!TablesManager.ResolveInternalPathId(p, false)) {
                        //Table is renamed or dropped
                        sendError("unknown table: " + ::ToString(p), NKikimrDataEvents::TEvWriteResult::STATUS_SCHEME_CHANGED);
                        return;
                    }
                }
                if (commitOperation->NeedSyncLocks()) {
                    if (lockInfo->GetGeneration() != commitOperation->GetGeneration()) {
                        LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0,
                            "CommitWriteLock", true, false, ToString(NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN),
                            "tablet lock have another generation: " + ::ToString(lockInfo->GetGeneration()) +
                                " != " + ::ToString(commitOperation->GetGeneration()));
                        sendError("tablet lock have another generation: " + ::ToString(lockInfo->GetGeneration()) + " != " +
                                      ::ToString(commitOperation->GetGeneration()), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
                    } else if (lockInfo->GetInternalGenerationCounter() != commitOperation->GetInternalGenerationCounter()) {
                        LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0,
                            "CommitWriteLock", true, false, ToString(NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN),
                            "tablet lock have another internal generation counter: " + ::ToString(lockInfo->GetInternalGenerationCounter()) +
                                " != " + ::ToString(commitOperation->GetInternalGenerationCounter()));
                        sendError(
                            "tablet lock have another internal generation counter: " + ::ToString(lockInfo->GetInternalGenerationCounter()) +
                                " != " + ::ToString(commitOperation->GetInternalGenerationCounter()),
                            NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
                    } else {
                        if (!ProposeTransaction(commitOperation, source, cookie)) {
                            LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0,
                                "CommitWriteLock", true, false, ToString(NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN),
                                "lock is being aborted: " + ::ToString(commitOperation->GetLockId()));
                            sendError("lock is being aborted: " + ::ToString(commitOperation->GetLockId()),
                                NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
                        }
                    }
                } else {
                    if (!ProposeTransaction(commitOperation, source, cookie)) {
                        LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0,
                            "CommitWriteLock", true, false, ToString(NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN),
                            "lock is being aborted: " + ::ToString(commitOperation->GetLockId()));
                        sendError("lock is being aborted: " + ::ToString(commitOperation->GetLockId()),
                            NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
                    }
                }
            }
        }
        return;
    }

    if (record.GetOperations().size() != 1) {
        LWPROBE(EvWriteResult, TabletID(), source.ToString(), record.GetTxId(), cookie, "immediate error", false,
            "only single operation is supported");
        LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0, "", false, false,
            ToString(NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST), "only single operation is supported");
        Counters.GetTabletCounters()->IncCounter(COUNTER_WRITE_FAIL);
        auto result = NEvents::TDataEvents::TEvWriteResult::BuildError(
            TabletID(), 0, NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST, "only single operation is supported");
        ctx.Send(source, result.release(), 0, cookie);
        return;
    }

    const auto& operation = record.GetOperations()[0];
    const std::optional<NEvWrite::EModificationType> mType =
        TEnumOperator<NEvWrite::EModificationType>::DeserializeFromProto(operation.GetType());
    if (!mType) {
        LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0, "", false,
            operation.GetIsBulk(), ToString(NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST),
            "operation " + NKikimrDataEvents::TEvWrite::TOperation::EOperationType_Name(operation.GetType()) + " is not supported");
        sendError("operation " + NKikimrDataEvents::TEvWrite::TOperation::EOperationType_Name(operation.GetType()) + " is not supported",
            NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        return;
    }

    if (!operation.GetTableId().HasSchemaVersion()) {
        LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0, "", false,
            operation.GetIsBulk(), ToString(NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST), "schema version not set");
        sendError("schema version not set", NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        return;
    }

    const auto& versionedIndex = TablesManager.GetPrimaryIndex()->GetVersionedIndex();
    auto schema = versionedIndex.GetSchemaOptional(operation.GetTableId().GetSchemaVersion());
    if (!schema) {
        LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0, "", false,
            operation.GetIsBulk(), ToString(NKikimrDataEvents::TEvWriteResult::STATUS_SCHEME_CHANGED), "unknown schema version");
        sendError("unknown schema version", NKikimrDataEvents::TEvWriteResult::STATUS_SCHEME_CHANGED);
        return;
    }

    const auto schemeShardLocalPathId = TSchemeShardLocalPathId::FromProto(operation.GetTableId());
    const auto& internalPathId = TablesManager.ResolveInternalPathId(schemeShardLocalPathId, false);
    if (!internalPathId) {
        LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0, "", false,
            operation.GetIsBulk(), ToString(NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST), "unknown table");
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
            {"event", "unknown_table"},
            {"pathId", schemeShardLocalPathId});
        sendError("unknown table", NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        return;
    }
    const auto& pathId = TUnifiedPathId::BuildValid(*internalPathId, schemeShardLocalPathId);
    if (!TablesManager.IsReadyForStartWrite(*internalPathId, false)) {
        LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0, "", false,
            operation.GetIsBulk(), ToString(NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR), "table not writable");
        sendError("table not writable", NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR);
        return;
    }

    if (TablesManager.GetTable(*internalPathId).IsReadOnly(schemeShardLocalPathId)) {
        LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0, "", false,
            operation.GetIsBulk(), ToString(NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST), "table is read only");
        sendError("table is read only", NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        return;
    }

    Counters.GetColumnTablesCounters()->GetPathIdCounter(*internalPathId)->OnWriteEvent();

    auto arrowData = std::make_shared<TArrowData>(schema);
    if (!arrowData->Parse(operation, NEvWrite::TPayloadReader<NEvents::TDataEvents::TEvWrite>(*ev->Get()))) {
        LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), arrowData->GetSize(),
            "", false, operation.GetIsBulk(), ToString(NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST), "parsing data error");
        sendError("parsing data error", NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        return;
    }

    if (!AppDataVerified().ColumnShardConfig.GetWritingEnabled()) {
        LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), arrowData->GetSize(),
            "", false, operation.GetIsBulk(), ToString(NKikimrDataEvents::TEvWriteResult::STATUS_CANCELLED), "writing disabled");
        sendError("writing disabled", NKikimrDataEvents::TEvWriteResult::STATUS_CANCELLED);
        return;
    }

    const auto& mvccSnapshot = record.HasMvccSnapshot()
                                   ? NOlap::TSnapshot{ record.GetMvccSnapshot().GetStep(), record.GetMvccSnapshot().GetTxId() }
                                   : NOlap::TSnapshot::Zero();

    const auto validation = ValidateWriteSchema(ev, pathId, versionedIndex, schema->GetVersion(), mvccSnapshot);
    if (validation.IsFail()) {
        sendError(validation.GetErrorMessage(), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST, internalPathId->GetRawValue(), 0, "",
            operation.GetIsBulk());
        return;
    }

    const bool isDelete = *mType == NEvWrite::EModificationType::Delete;
    const bool outOfSpace = SpaceWatcher->SubDomainOutOfSpace && !isDelete;
    if (outOfSpace) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "skip_writing"},
            {"reason", "quota_exceeded"},
            {"source", "dataevent"});
    }
    auto overloadStatus = outOfSpace ? TOverloadStatus{ EOverloadStatus::Disk,
        "The disk quota has been exhausted. Please increase the available database disk resources or delete unused data." }
                                     : CheckOverloadedImmediate(*internalPathId);
    if (overloadStatus.Status == EOverloadStatus::None) {
        overloadStatus = ResourcesStatusToOverloadStatus(Counters.GetWritesMonitor()->OnStartWrite(arrowData->GetSize()));
    }
    if (overloadStatus.Status != EOverloadStatus::None) {
        const NKikimrDataEvents::TEvWriteResult::EStatus writeStatus =
            outOfSpace ? NKikimrDataEvents::TEvWriteResult::STATUS_DATABASE_DISK_SPACE_QUOTA_EXCEEDED
                       : NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED;
        LWPROBE(EvWriteResult, TabletID(), source.ToString(), record.GetTxId(), cookie, "immediate error", false, "overload data error");
        LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), arrowData->GetSize(),
            "", false, operation.GetIsBulk(), ToString(writeStatus), "overload data error " + ToString(overloadStatus.Status));
        auto result = NEvents::TDataEvents::TEvWriteResult::BuildError(TabletID(), 0, writeStatus,
            TStringBuilder{} << "Column shard " << TabletID() << " is overloaded. Reason: " << overloadStatus.Reason);

        if ((overloadStatus.Status == EOverloadStatus::ShardWritesSizeInFly || overloadStatus.Status == EOverloadStatus::ShardWritesInFly) &&
            record.HasOverloadSubscribe()) {
            auto seqNo = record.GetOverloadSubscribe();
            result->Record.SetOverloadSubscribed(seqNo);
            Send(NOverload::TOverloadManagerServiceOperator::MakeServiceId(),
                std::make_unique<NOverload::TEvOverloadSubscribe>(
                    NOverload::TColumnShardInfo{ .ColumnShardId = SelfId(), .TabletId = TabletID() },
                    NOverload::TPipeServerInfo{
                        .PipeServerId = ev->Recipient, .InterconnectSessionId = PipeServersInterconnectSessions[ev->Recipient] },
                    NOverload::TOverloadSubscriberInfo{ .PipeServerId = ev->Recipient, .OverloadSubscriberId = ev->Sender, .SeqNo = seqNo }));
        }
        OverloadWriteFail(overloadStatus.Status, NEvWrite::TWriteMeta(0, pathId, source, {}, TGUID::CreateTimebased().AsGuidString(),
                                                     Counters.GetCSCounters().WritingCounters->GetWriteFlowCounters()), arrowData->GetSize(),
            cookie, std::move(result), ctx);
        return;
    }

    std::optional<ui32> granuleShardingVersionId;
    if (record.HasGranuleShardingVersionId()) {
        granuleShardingVersionId = record.GetGranuleShardingVersionId();
    }

    ui64 lockId = 0;
    std::optional<ui32> lockNodeId;
    if (behaviour == EOperationBehaviour::NoTxWrite) {
        lockId = OperationsManager->AllocateNoTxLockId();
    } else {
        lockId = record.GetLockTxId();
        lockNodeId = record.GetLockNodeId();
    }
    // Serializable by default
    NKikimrDataEvents::ELockMode lockMode = record.HasLockMode() ? record.GetLockMode() : NKikimrDataEvents::OPTIMISTIC;

    const bool isBulk = operation.HasIsBulk() && operation.GetIsBulk();

<<<<<<< HEAD
    const auto& mvccSnapshot = record.HasMvccSnapshot()
                                   ? NOlap::TSnapshot{ record.GetMvccSnapshot().GetStep(), record.GetMvccSnapshot().GetTxId() }
                                   : NOlap::TSnapshot::Zero();

    if (mvccSnapshot != NOlap::TSnapshot::Zero()) {
        auto snapshotSchema = TablesManager.GetPrimaryIndex()->GetVersionedIndex().GetSchemaVerified(mvccSnapshot);
        if (snapshotSchema->GetVersion() != schema->GetVersion()) {
            const TString errorMessage = TStringBuilder() << "schema version mismatch with snapshot: "
                                                          << "tx_id=" << record.GetTxId() << ", snapshot=" << mvccSnapshot
                                                          << ", snapshot_schema_version=" << snapshotSchema->GetVersion()
                                                          << ", request_schema_version=" << schema->GetVersion()
                                                          << ", table_id=" << schemeShardLocalPathId << ", lock_id=" << lockId;

            YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
                {"event", "schema_version_mismatch"},
                {"txId", record.GetTxId()},
                {"snapshot", TStringBuilder() << mvccSnapshot},
                {"snapshotSchemaVersion", snapshotSchema->GetVersion()},
                {"requestSchemaVersion", schema->GetVersion()},
                {"tableId", schemeShardLocalPathId},
                {"lockId", lockId},
                {"pathId", pathId},
                {"source", source},
                {"cookie", cookie});

            LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), 0, "", false,
                operation.GetIsBulk(), ToString(NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST), errorMessage);
            sendError(errorMessage, NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
            return;
        }
    }

    LWPROBE(EvWrite, TabletID(), source.ToString(), cookie, record.GetTxId(), writeTimeout.value_or(TDuration::Max()), arrowData->GetSize(), "",
        true, operation.GetIsBulk(), "", "");

    WriteTasksQueue->Enqueue(TWriteTask(arrowData, schema, source, ev->Recipient, granuleShardingVersionId, pathId, cookie, mvccSnapshot, lockId,
        record.GetLockNodeId(), lockMode, *mType, behaviour, writeTimeout, record.GetTxId(), isBulk,
        record.HasOverloadSubscribe() ? record.GetOverloadSubscribe() : std::optional<ui64>()));
    WriteTasksQueue->Drain(false, ctx);
=======
    const ui64 rawPathId = internalPathId->GetRawValue();
    const TString modificationType = NKikimrDataEvents::TEvWrite::TOperation::EOperationType_Name(operation.GetType());
    trackStart(rawPathId, arrowData->GetSize(), modificationType, isBulk);
    LWTRACK(WriteEnqueued, *orbit, rawPathId, TabletID(), record.GetTxId(), cookie, TMonotonic::Now() - receivedAt);

    GetWriteGate().AddToWriteQueue(TWriteTask(arrowData, schema, source, granuleShardingVersionId, pathId, cookie, mvccSnapshot, lockId,
        lockNodeId, lockMode, *mType, behaviour, writeTimeout, record.GetTxId(), isBulk, std::move(orbit), receivedAt));
    DrainWriteQueue(ctx);
}

void TColumnShard::DrainWriteQueue(const TActorContext& ctx, const bool isRetryWakeup) {
    TWriteGate::TDrainedWrites drained = GetWriteGate().DrainWriteQueue(ctx, isRetryWakeup);
    for (const TWriteTask& task : drained.TableDropped) {
        task.Abort(this, "table is dropped", ctx, NKikimrDataEvents::TEvWriteResult::STATUS_SCHEME_CHANGED);
    }
    for (const TWriteTask& task : drained.LockAborted) {
        task.Abort(this, "transaction is aborted", ctx, NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
    }
    for (const auto& [task, overload] : drained.TimedOut) {
        if (overload != EOverloadStatus::None) {
            task.FailByOverload(this, overload, ctx);
        } else {
            task.Abort(this, "timeout", ctx, NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);
        }
    }
    for (const NOlap::TEvPassWriteGate::TPtr& ev : drained.TimedOutWaitingForLoadedPortions) {
        FailStartedWrite(*ev->Get(), NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED, "timeout", ctx);
    }
    for (const TWriteTask& task : drained.ToStart) {
        task.Execute(this, ctx);
    }
}

void TColumnShard::FailStartedWrite(const NOlap::TEvPassWriteGate& batch, const NKikimrDataEvents::TEvWriteResult::EStatus status,
    const TString& reason, const TActorContext& ctx) {
    const NEvWrite::TWriteData& writeData = batch.GetWriteData();
    const NEvWrite::TWriteMeta& writeMeta = writeData.GetWriteMeta();
    const TWriteOperation::TPtr operation = OperationsManager->GetOperationVerified((TOperationWriteId)writeMeta.GetWriteId());
    Counters.GetWritesMonitor()->OnFinishWrite(writeData.GetSize(), 1);
    TrackWriteFailed(writeMeta, "wait_loaded_portions", ToString(status), reason);
    writeMeta.OnStage(NEvWrite::EWriteStage::Replied);
    ctx.Send(writeMeta.GetSource(),
        NEvents::TDataEvents::TEvWriteResult::BuildError(TabletID(), operation->GetErrorReplyTxId(writeMeta), status, reason).release(), 0,
        operation->GetCookie());
    writeMeta.OnStage(NEvWrite::EWriteStage::Aborted);
    FinishFailedWrite(*operation);
}

void TColumnShard::FinishFailedWrite(const TWriteOperation& operation) {
    OperationsManager->SetOperationFinished(operation.GetWriteId());
    if (operation.GetBehaviour() == EOperationBehaviour::NoTxWrite) {
        TransactionToAbort(operation.GetLockId());
    } else {
        MaybeAbortTransaction(operation.GetLockId());
    }
}

void TColumnShard::Handle(NOlap::TEvPassWriteGate::TPtr& ev, const TActorContext& ctx) {
    switch (GetWriteGate().PassPreparedBatch(ev, ctx)) {
        case TWriteGate::EBatchDecision::Pass:
            NConveyorComposite::TInsertServiceOperator::SendTaskToExecute(std::make_shared<NOlap::TStartWritingPreparedBatchTask>(
                std::move(ev->Get()->MutableWriteData()), ev->Get()->GetBatch(), ev->Get()->GetContext()));
            return;
        case TWriteGate::EBatchDecision::Hold:
            return;
        case TWriteGate::EBatchDecision::TableDropped:
            FailStartedWrite(*ev->Get(), NKikimrDataEvents::TEvWriteResult::STATUS_SCHEME_CHANGED, "table is dropped", ctx);
            return;
        case TWriteGate::EBatchDecision::LockAborted:
            FailStartedWrite(*ev->Get(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN, "transaction is aborted", ctx);
            return;
    }
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
}

}   // namespace NKikimr::NColumnShard
