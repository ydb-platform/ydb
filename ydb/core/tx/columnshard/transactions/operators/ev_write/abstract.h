#pragma once

#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/tracing/probes.h>

#include <ydb/library/actors/struct_log/log_stack.h>

namespace NKikimr::NColumnShard {

LWTRACE_USING(YDB_CS);

class TBaseEvWriteTransactionOperator: public TTxController::ITransactionOperator {
private:
    using TBase = TTxController::ITransactionOperator;
    using TProposeResult = TTxController::TProposeResult;

protected:
    ui64 LockId = 0;

private:
    virtual bool DoParseImpl(TColumnShard& owner, const NKikimrTxColumnShard::TCommitWriteTxBody& commitTxBody) = 0;

    virtual TProposeResult DoStartProposeOnExecute(TColumnShard& owner, NTabletFlatExecutor::TTransactionContext& txc) override final {
        auto& lock = owner.GetOperationsManager().GetLockVerified(LockId);
        owner.GetOperationsManager().LinkTransactionOnExecute(lock, txc);
        return TProposeResult();
    }

    virtual void DoStartProposeOnComplete(TColumnShard& owner, const TActorContext& /*ctx*/) override final {
        owner.GetOperationsManager().LinkTransactionOnComplete(LockId, GetTxId());
    }

    virtual void DoFinishProposeOnExecute(TColumnShard& /*owner*/, NTabletFlatExecutor::TTransactionContext& /*txc*/) override final {
    }

    virtual void DoFinishProposeOnComplete(TColumnShard& /*owner*/, const TActorContext& /*ctx*/) override final {
    }

    virtual bool DoCheckAllowUpdate(const TFullTxInfo& currentTxInfo) const override final {
        return (currentTxInfo.Source == GetTxInfo().Source && currentTxInfo.Cookie == GetTxInfo().Cookie);
    }

    virtual bool DoParse(TColumnShard& owner, const TString& data) override final {
        NKikimrTxColumnShard::TCommitWriteTxBody commitTxBody;
        if (!commitTxBody.ParseFromString(data)) {
            YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_TX, "",
                {"event", "cannot_parse_proto"});
            return false;
        }
        LockId = commitTxBody.GetLockId();
        if (!LockId) {
            YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_TX, "",
                {"event", "zero_lock_id"},
                {"proto", commitTxBody});
            return false;
        }
        return DoParseImpl(owner, commitTxBody);
    }

    virtual bool DoIsAsync() const override final {
        return false;
    }

    virtual void DoSendReply(TColumnShard& owner, const TActorContext& ctx) override {
        const auto& txInfo = GetTxInfo();
        std::unique_ptr<NActors::IEventBase> evResult;
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
            {"sendReplyTxId", GetTxId()},
            {"sendReplyLockId", LockId});
        if (IsFail()) {
            LWPROBE(EvWriteResult, owner.TabletID(), TxInfo.Source.ToString(), txInfo.GetTxId(), txInfo.Cookie, "transaction operator", false,
                GetProposeStartInfoVerified().GetStatusMessage());
            evResult = NEvents::TDataEvents::TEvWriteResult::BuildError(owner.TabletID(), txInfo.GetTxId(),
                NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR, GetProposeStartInfoVerified().GetStatusMessage());
        } else {
            LWPROBE(EvWriteResult, owner.TabletID(), TxInfo.Source.ToString(), txInfo.GetTxId(), txInfo.Cookie,
                "transaction operator (prepared)", true, "");
            evResult = NEvents::TDataEvents::TEvWriteResult::BuildPrepared(
                owner.TabletID(), txInfo.GetTxId(), owner.GetProgressTxController().BuildCoordinatorInfo(txInfo));
        }
        ctx.Send(txInfo.Source, evResult.release(), 0, txInfo.Cookie);
    }

public:
    using TBase::TBase;

    TBaseEvWriteTransactionOperator(const TFullTxInfo& txInfo, const ui64 lockId)
        : TBase(txInfo)
        , LockId(lockId)
    {
    }

    virtual bool IsTxBroken() const {
        return false;
    }

    ui64 GetLockId() const {
        return LockId;
    }

    virtual bool ProgressOnExecute(
        TColumnShard& owner, const NOlap::TSnapshot& version, NTabletFlatExecutor::TTransactionContext& txc) override {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"progressTxId", GetTxId()},
            {"lockId", LockId},
            {"broken", IsTxBroken()});
        if (IsTxBroken()) {
            owner.GetOperationsManager().AbortTransactionOnExecute(owner, GetTxId(), GetLockId(), txc);
        } else {
            owner.GetOperationsManager().CommitTransactionOnExecute(owner, GetTxId(), GetLockId(), txc, version);
        }
        return true;
    }

    virtual bool ProgressOnComplete(TColumnShard& owner, const TActorContext& ctx) override {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"progressTxId", GetTxId()},
            {"lockId", LockId},
            {"broken", IsTxBroken()});
<<<<<<< HEAD
        AFL_VERIFY(Version);
=======
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
        if (IsTxBroken()) {
            owner.GetOperationsManager().AbortTransactionOnComplete(owner, GetTxId(), GetLockId());
            LWPROBE(
                EvWriteResult, owner.TabletID(), TxInfo.Source.ToString(), GetTxId(), TxInfo.Cookie, "on_complete", false, "lock invalidated");
            auto result = NEvents::TDataEvents::TEvWriteResult::BuildError(
                owner.TabletID(), GetTxId(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN, "lock invalidated");
            ctx.Send(TxInfo.Source, result.release(), 0, TxInfo.Cookie);
        } else {
<<<<<<< HEAD
            LWPROBE(EvWriteResult, owner.TabletID(), TxInfo.Source.ToString(), GetTxId(), TxInfo.Cookie, "on_complete", true, "");
            owner.GetOperationsManager().CommitTransactionOnComplete(owner, GetTxId(), GetLockId(), *Version);
=======
            TrackCommitWriteResult(owner.TabletID(), GetTxId(), TxInfo.Cookie, TxInfo.Source.ToString(), true, "on_complete", "", "");
            owner.GetOperationsManager().CommitTransactionOnComplete(owner, GetTxId(), GetLockId());
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
            auto result = NEvents::TDataEvents::TEvWriteResult::BuildCompleted(owner.TabletID(), GetTxId());
            ctx.Send(TxInfo.Source, result.release(), 0, TxInfo.Cookie);
        }
        return true;
    }

    virtual bool ExecuteOnAbort(TColumnShard& owner, NTabletFlatExecutor::TTransactionContext& txc) override {
        owner.GetOperationsManager().DoAbortTransactionOnExecute(owner, GetTxId(), GetLockId(), txc);
        return true;
    }

    virtual bool CompleteOnAbort(TColumnShard& owner, const TActorContext& /*ctx*/) override {
        owner.GetOperationsManager().AbortTransactionOnComplete(owner, GetTxId(), GetLockId());
        return true;
    }
};

}   // namespace NKikimr::NColumnShard
