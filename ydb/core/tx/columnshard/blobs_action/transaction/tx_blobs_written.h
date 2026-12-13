#pragma once
#include <ydb/core/tx/columnshard/blobs_action/abstract/write.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>
#include <ydb/core/tx/columnshard/engines/portions/write_with_blobs.h>
#include <ydb/core/tx/columnshard/engines/writer/indexed_blob_constructor.h>
#include <ydb/core/tx/columnshard/operations/events.h>
#include <ydb/core/tx/columnshard/tablet/ext_tx_base.h>
#include <ydb/core/tx/columnshard/tracing/probes.h>
#include <ydb/core/tx/data_events/write_data.h>

namespace NKikimr::NColumnShard {

LWTRACE_USING(YDB_CS);

class TColumnShard;

class TWriteBase;
class TNoTxWrite;

class TTxBlobsWritingFinished: public TExtendedTransactionBase {
    TInsertedPortions PortionsToInsert;
    std::shared_ptr<NOlap::IBlobsWritingAction> BlobWriteCompletion;
    const TInstant StartTime = TInstant::Now();
    std::unique_ptr<TWriteBase> ImmediateWrite;
    std::shared_ptr<TNoTxWrite> QueuedWrite;

    std::unique_ptr<TNoTxWrite> PrepareNoTxWrite(TTransactionContext& txc, const TActorContext& ctx);
    bool ShouldKeepBlobs() const;

public:
    TTxBlobsWritingFinished(
        TColumnShard* self, const std::shared_ptr<NOlap::IBlobsWritingAction>& blobWriteCompletion, TInsertedPortions&& portionsToInsert);

    virtual bool DoExecute(TTransactionContext& txc, const TActorContext& ctx) override;
    virtual void DoComplete(const TActorContext& ctx) override;

    TTxType GetTxType() const override {
        return TXTYPE_WRITE_PORTIONS_FINISHED;
    }
};

struct TPendingWriteReply {
    std::unique_ptr<NEvents::TDataEvents::TEvWriteResult> Event;
    TActorId Recipient;
    ui64 Cookie;

    void Send(const TActorContext& ctx) {
        ctx.Send(Recipient, Event.release(), 0, Cookie);
    }
};

class TWriteBase {
protected:
    TColumnShard* const Self;
    TInsertedPortions PortionsToInsert;
    ui64 BytesReservedInOverloadManager = 0;

private:
    const ui32 WritesCount;
    TInstant StartTime;
    TDuration TransactionTime;

    std::vector<TPendingWriteReply> PendingReplies;
    virtual void DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) = 0;
    virtual void InstallPortions() = 0;
    virtual void FinishOperation(const TWriteOperation& op) = 0;

protected:
    std::unique_ptr<TTxBlobsWritingFailed> FailedWrite;
    bool RecordWriteForReadLocks(const TWriteResult& result, const TWriteOperation& op);
    void AddWriteReply(const TWriteResult& result, const TWriteOperation& op, std::unique_ptr<NEvents::TDataEvents::TEvWriteResult> reply);

public:
    TWriteBase(TColumnShard* self, TInsertedPortions&& portionsToInsert, TInstant startTime);
    virtual ~TWriteBase() = default;

    bool HasFailed() const {
        return !!FailedWrite;
    }

    void Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx);
    void Complete(const TActorContext& ctx);
};

class TWriteWithLock final: public TWriteBase {
    void DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) override;
    void InstallPortions() override;
    void FinishOperation(const TWriteOperation& op) override;

public:
    using TWriteBase::TWriteBase;
};

class TNoTxWrite final: public TWriteBase {
    std::optional<NOlap::TSnapshot> CommitSnapshot;
    std::vector<NOlap::TUnifiedBlobId> PendingBlobs;
    YDB_READONLY(ui64, QueuedMemoryUsage, 0);

    ui64 CalculateQueuedMemoryUsage() const;
    void DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) override;
    void InstallPortions() override;
    void FinishOperation(const TWriteOperation& op) override;
    void FailOnUnavailableTable(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx);

public:
    using TWriteBase::TWriteBase;
    TSnapshotOrdering::TNoTxWritePlan AssignCommitSnapshot();
    void PrepareForQueue(NTabletFlatExecutor::TTransactionContext& txc, const NOlap::IBlobsWritingAction& blobWriteCompletion);
    void OnEnqueueComplete();
};

class TTxBlobsWritingFailed: public TExtendedTransactionBase {
private:
    using TBase = TExtendedTransactionBase;
    TInsertedPortions PortionsToInsert;
    const EWriteFailReason Reason;
    const std::shared_ptr<NOlap::IBlobsDeclareRemovingAction> RemoveAction;

    std::vector<TPendingWriteReply> PendingReplies;

public:
    TTxBlobsWritingFailed(TColumnShard* self, TInsertedPortions&& portionsToInsert, EWriteFailReason reason = EWriteFailReason::PutBlob,
        std::shared_ptr<NOlap::IBlobsDeclareRemovingAction> removeAction = {})
        : TBase(self, "blobs_writing_failed")
        , PortionsToInsert(std::move(portionsToInsert))
        , Reason(reason)
        , RemoveAction(std::move(removeAction))
    {
    }

    virtual bool DoExecute(TTransactionContext& txc, const TActorContext& ctx) override;
    virtual void DoComplete(const TActorContext& ctx) override;

    TTxType GetTxType() const override {
        return TXTYPE_WRITE_PORTIONS_FAILED;
    }
};

}   // namespace NKikimr::NColumnShard
