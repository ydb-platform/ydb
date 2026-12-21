#pragma once
#include <ydb/core/tx/columnshard/blobs_action/abstract/write.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>
#include <ydb/core/tx/columnshard/engines/portions/write_with_blobs.h>
#include <ydb/core/tx/columnshard/engines/writer/indexed_blob_constructor.h>
#include <ydb/core/tx/columnshard/operations/events.h>
#include <ydb/core/tx/columnshard/tablet/ext_tx_base.h>
#include <ydb/core/tx/columnshard/tracing/probes.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/data_events/write_data.h>

namespace NKikimr::NColumnShard {

LWTRACE_USING(YDB_CS);

class TColumnShard;

class TWriteBase;

class TTxBlobsWritingFinished: public TExtendedTransactionBase {
<<<<<<< HEAD
private:
    using TBase = TExtendedTransactionBase;
    TInsertedPortions Pack;
    const std::shared_ptr<NOlap::IBlobsWritingAction> WritingActions;
    std::optional<NOlap::TSnapshot> CommitSnapshot;
    TInstant StartTime;
    TDuration TransactionTime;

    class TReplyInfo {
    private:
        std::unique_ptr<NActors::IEventBase> Event;
        TActorId DestinationForReply;
        const ui64 Cookie;

    public:
        TReplyInfo(std::unique_ptr<NActors::IEventBase>&& ev, const TActorId& destinationForReply, const ui64 cookie)
            : Event(std::move(ev))
            , DestinationForReply(destinationForReply)
            , Cookie(cookie)
        {
        }

        void DoSendReply(const TActorContext& ctx) {
            ctx.Send(DestinationForReply, Event.release(), 0, Cookie);
        }
    };

    std::vector<TInsertWriteId> InsertWriteIds;
    std::vector<TReplyInfo> Results;
    std::optional<EOperationBehaviour> PackBehaviour;
=======
    TInsertedPortions PortionsToInsert;
    std::shared_ptr<NOlap::IBlobsWritingAction> BlobWriteCompletion;
    const TInstant StartTime = TInstant::Now();
    std::unique_ptr<TWriteBase> Write;
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))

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
    std::shared_ptr<NEvWrite::TWriteMeta> Meta;

    void Send(const TActorContext& ctx) {
        ctx.Send(Meta->GetSource(), Event.release(), 0, Meta->GetCookie());
    }
};

struct TWriteReplies {
    std::vector<TPendingWriteReply> Replies;
    TInstant StartTime;
    TDuration TransactionTime;
    TMonotonic DelayedAt = TMonotonic::Zero();

    size_t GetCount() const {
        return Replies.size();
    }

    void Send(const TCountersManager& counters, EOperationBehaviour behaviour, const TActorContext& ctx);
};

class TWriteBase {
protected:
    TColumnShard* const Self;
    TInsertedPortions PortionsToInsert;
    ui64 BytesReservedInOverloadManager = 0;
    const ui32 WritesCount;
    TInstant StartTime;
    TDuration TransactionTime;

    std::vector<TPendingWriteReply> PendingReplies;

private:
    virtual void DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) = 0;
    virtual void FinishOperation(const TWriteOperation& op) = 0;

protected:
    std::unique_ptr<TTxBlobsWritingFailed> FailedWrite;
    TWriteOperation::TPtr GetFirstWriteOperation() const;
    void PrepareWriteOperation(NTabletFlatExecutor::TTransactionContext& txc, TWriteOperation& owner);
    void InstallUncommittedPortions(const TWriteOperation& owner);
    bool RecordWriteForReadLocks(const TWriteResult& result, const TWriteOperation& op);
    void AddWriteReply(const TWriteResult& result, const TWriteOperation& op, std::unique_ptr<NEvents::TDataEvents::TEvWriteResult> reply);
    void ReleaseWriteBytesAndCount();
    void FinishWrites();

public:
    TWriteBase(TColumnShard* self, TInsertedPortions&& portionsToInsert, TInstant startTime);
    virtual ~TWriteBase() = default;

    bool HasFailed() const {
        return !!FailedWrite;
    }

    void Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx);
    virtual void Complete(const TActorContext& ctx) = 0;
};

class TWriteWithLock final: public TWriteBase {
    void DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) override;
    void FinishOperation(const TWriteOperation& op) override;

public:
    using TWriteBase::TWriteBase;
    void Complete(const TActorContext& ctx) override;
};

class TNoTxWrite final: public TWriteBase {
    NOlap::TSnapshot CommitSnapshot = NOlap::TSnapshot::Zero();
    bool QueuedForCommit = false;

    void DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) override;
    void PrepareForQueue(NTabletFlatExecutor::TTransactionContext& txc);
    void CompleteEnqueue(const TActorContext& ctx);
    void FailOnUnavailableTable(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx);
    void InstallCommittedPortions();
    void FinishOperation(const TWriteOperation& op) override;

public:
    using TWriteBase::TWriteBase;
    void Complete(const TActorContext& ctx) override;
};

class TQueuedNoTxWrite {
    const TOperationWriteId OwnerId;
    std::vector<TPendingWriteReply> PendingReplies;
    const TInstant StartTime;
    TDuration TransactionTime;
    bool Aborted = false;
    YDB_READONLY(TMonotonic, EnqueuedAt, TActivationContext::Monotonic());

public:
    TQueuedNoTxWrite(TOperationWriteId ownerId, std::vector<TPendingWriteReply>&& replies, TInstant startTime);

    void Execute(TColumnShard& shard, const NOlap::TSnapshot& snapshot, NTabletFlatExecutor::TTransactionContext& txc);
    void Complete(TColumnShard& shard, const TActorContext& ctx);
};

class TTxBlobsWritingFailed: public TExtendedTransactionBase {
private:
    using TBase = TExtendedTransactionBase;
    TInsertedPortions PortionsToInsert;
    const EWriteFailReason Reason;

    std::vector<TPendingWriteReply> PendingReplies;

public:
    TTxBlobsWritingFailed(TColumnShard* self, TInsertedPortions&& portionsToInsert, EWriteFailReason reason = EWriteFailReason::PutBlob)
        : TBase(self, "blobs_writing_failed")
        , PortionsToInsert(std::move(portionsToInsert))
        , Reason(reason)
    {
    }

    virtual bool DoExecute(TTransactionContext& txc, const TActorContext& ctx) override;
    virtual void DoComplete(const TActorContext& ctx) override;

    TTxType GetTxType() const override {
        return TXTYPE_WRITE_PORTIONS_FAILED;
    }
};

}   // namespace NKikimr::NColumnShard
