#include "columnshard_impl.h"
#include "columnshard_private_events.h"
#include "columnshard_schema.h"

#include <ydb/library/actors/struct_log/log_stack.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>
#include <ydb/library/yql/dq/actors/dq.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NColumnShard {

using namespace NTabletFlatExecutor;

class TTxProposeTransaction: public NTabletFlatExecutor::TTransactionBase<TColumnShard> {
private:
    using TBase = NTabletFlatExecutor::TTransactionBase<TColumnShard>;
    TEvColumnShard::TEvProposeTransaction::TPtr Ev;
    std::shared_ptr<TTxController::ITransactionOperator> TxOperator;
    std::optional<TTxController::TTxInfo> TxInfo;
<<<<<<< HEAD
=======
    bool ProcessingParamsSaved = false;
    bool OperatorRegistered = false;
>>>>>>> c3a618b7e86 (switch verify has been fixed (#62061))

public:
    TTxProposeTransaction(TColumnShard* self, TEvColumnShard::TEvProposeTransaction::TPtr& ev)
        : TBase(self)
        , Ev(ev)
    {
        AFL_VERIFY(!!Ev);
    }

    virtual bool Execute(TTransactionContext& txc, const TActorContext& /* ctx */) override {
        txc.DB.NoMoreReadsForTx();
        NIceDb::TNiceDb db(txc.DB);

        Self->Counters.GetTabletCounters()->IncCounter(COUNTER_PREPARE_REQUEST);

        auto& record = Proto(Ev->Get());
        const auto txKind = record.GetTxKind();
        const ui64 txId = record.GetTxId();
        const auto& txBody = record.GetTxBody();
        YDB_LOG_CREATE_CONTEXT(
            {"tabletId", Self->TabletID()},
            {"txId", txId},
            {"this", (ui64)this});

        if (!Self->ProcessingParams && record.HasProcessingParams()) {
            Self->ProcessingParams.emplace().CopyFrom(record.GetProcessingParams());
            Schema::SaveSpecialProtoValue(db, Schema::EValueIds::ProcessingParams, *Self->ProcessingParams);
        }

        if (record.HasSchemeShardId()) {
            if (Self->CurrentSchemeShardId == 0) {
                Self->CurrentSchemeShardId = record.GetSchemeShardId();
                Schema::SaveSpecialValue(db, Schema::EValueIds::CurrentSchemeShardId, Self->CurrentSchemeShardId);
            } else {
                AFL_VERIFY(Self->CurrentSchemeShardId == record.GetSchemeShardId());
            }
            if (txKind == NKikimrTxColumnShard::TX_KIND_SCHEMA) {
                if (record.HasSubDomainPathId()) {
                    ui64 subDomainPathId = record.GetSubDomainPathId();
                    YDB_LOG_DEBUG("",
                        {"event", "propose"},
                        {"subdomainId", subDomainPathId});
                    Self->SpaceWatcher->PersistSubDomainPathId(subDomainPathId, txc);
                    Self->SpaceWatcher->StartWatchingSubDomainPathId();
                } else {
                    Self->SpaceWatcher->StartFindSubDomainPathId();
                }
            }
        }
        std::optional<TMessageSeqNo> msgSeqNo;
        if (Ev->Get()->Record.HasSeqNo()) {
            TMessageSeqNo seqNo;
            seqNo.DeserializeFromProto(Ev->Get()->Record.GetSeqNo()).Validate();
            msgSeqNo = seqNo;
        } else if (txKind == NKikimrTxColumnShard::TX_KIND_SCHEMA) {
            // deprecated. alive while all branches in SS not updated in new flow
            NKikimrTxColumnShard::TSchemaTxBody schemaTxBody;
            if (schemaTxBody.ParseFromString(txBody)) {
                msgSeqNo = SeqNoFromProto(schemaTxBody.GetSeqNo());
            }
        }
<<<<<<< HEAD
        TxInfo.emplace(txKind, txId, Ev->Get()->GetSource(), Self->GetProgressTxController().GetAllowedStep(), Ev->Cookie, msgSeqNo);
=======
        TxInfo.emplace(txKind, txId, Ev->Get()->GetSource(), Self->GetSnapshotOrdering().GetMinStepForTxProposal(), Ev->Cookie, msgSeqNo);
        const bool txExists = Self->GetProgressTxController().GetTxInfo(txId, ETxOperatorStatus::Any).has_value();
>>>>>>> c3a618b7e86 (switch verify has been fixed (#62061))
        TxOperator = Self->GetProgressTxController().StartProposeOnExecute(*TxInfo, txBody, txc);
        OperatorRegistered = !txExists && !TxOperator->IsFail();
        return true;
    }

    virtual void Complete(const TActorContext& ctx) override {
        auto& record = Proto(Ev->Get());
        AFL_VERIFY(!!TxOperator);
        AFL_VERIFY(!!TxInfo);
        const ui64 txId = record.GetTxId();
        YDB_LOG_CREATE_CONTEXT(
            {"tabletId", Self->TabletID()},
            {"requestTx", TxInfo->DebugString()},
            {"this", (ui64)this},
            {"opTx", TxOperator->GetTxInfo().DebugString()});

        Self->TryRegisterMediatorTimeCast();

        if (TxOperator->IsFail()) {
            TxOperator->SendReply(*Self, ctx);
            return;
        }
        auto internalOp = Self->GetProgressTxController().GetTxOperator(txId, ETxOperatorStatus::InProgress, /*optional*/ true);
        if (!internalOp) {
            YDB_LOG_WARN("",
                {"event", "removed tx operator"});
            return;
        }
        ::NActors::NStructuredLog::TLogStack::TLogGuard ydblogContextGuard2;
        YDB_LOG_UPDATE_CONTEXT(
            {"intOpTx", internalOp->GetTxInfo().DebugString()},
            {"intThis", (ui64)internalOp.get()});
        if (!OperatorRegistered) {
            // A repeated propose only updates the reply destination: the propose that registered the operator drives it
            // to the reply, which is sent to the latest source.
            if (internalOp->IsReplySent()) {
                YDB_LOG_INFO("",
                    {"event", "repeated propose: resend reply"});
                internalOp->SendReply(*Self, ctx);
            } else {
                YDB_LOG_INFO("",
                    {"event", "repeated propose: reply is pending"});
            }
            return;
        }
        if (internalOp != TxOperator) {
            YDB_LOG_WARN("",
                {"event", "replaced tx operator"});
            return;
        }

        if (internalOp->IsAsync()) {
            Self->GetProgressTxController().StartProposeOnComplete(*internalOp, ctx);
        } else {
            Self->GetProgressTxController().FinishProposeOnComplete(*internalOp, ctx);
        }
    }

    TTxType GetTxType() const override {
        return TXTYPE_PROPOSE;
    }

private:
};

void TColumnShard::Handle(TEvColumnShard::TEvProposeTransaction::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    const auto txKind = record.GetTxKind();
    if (txKind == NKikimrTxColumnShard::TX_KIND_BACKUP || txKind == NKikimrTxColumnShard::TX_KIND_RESTORE) {
        // The completion result of a backup/restore is persisted per table (LastCompletedBackupTransaction) and the tx
        // operator is removed when the operation finishes. So a propose for such tx is a stale duplicate: SchemeShard has
        // already received PREPARED and planned the tx, it ignores TEvProposeTransactionResult at that stage and asks for
        // the result with TEvNotifyTxCompletion. Registering a new operator here would never be planned again and would
        // hide the persisted result from TEvNotifyTxCompletion, so the message is dropped.
        if (const auto* completedTx = LastCompletedBackupTransactionsByTxId.FindPtr(record.GetTxId())) {
            YDB_LOG_WARN("",
                {"event", "ignore_propose_of_completed_backup_restore"},
                {"tabletId", TabletID()},
                {"txId", record.GetTxId()},
                {"txKind", NKikimrTxColumnShard::ETransactionKind_Name(txKind)},
                {"success", completedTx->GetOpResult().GetSuccess()},
                {"explain", completedTx->GetOpResult().GetExplain()});
            return;
        }
    }
    Execute(new TTxProposeTransaction(this, ev), ctx);
}

}   // namespace NKikimr::NColumnShard
