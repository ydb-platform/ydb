#include "schemeshard_impl.h"

#include "tx_completion_log_proto.h"
#include "tx_completion_log_repository.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>

#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

namespace {

TTxCompletionPath BuildPathSnapshot(const TPathId& pathId, TSchemeShard* self) {
    TTxCompletionPath snapshot;
    snapshot.PathId = pathId;
    if (self->PathsById.contains(pathId)) {
        const TPath path = TPath::Init(pathId, self);
        snapshot.Path = path.PathString();
        snapshot.Version = self->GetPathVersion(path).GetGeneralVersion();
    }
    return snapshot;
}

std::optional<NKikimrSchemeOp::EOperationType> ExtractOperationType(
    const TOperation& operation,
    ui32 partId)
{
    if (partId >= operation.Parts.size() || !operation.Parts[partId]) {
        return std::nullopt;
    }
    const auto& modifyScheme = operation.Parts[partId]->GetModifyScheme();
    if (!modifyScheme.HasOperationType()) {
        return std::nullopt;
    }
    return modifyScheme.GetOperationType();
}

std::optional<TTxCompletionRecord> BuildTxCompletionRecord(
    TSchemeShard* self,
    TTxId txId,
    ui32 partId,
    const TOperation& operation,
    const TActorContext& ctx)
{
    const TSubTxId subTxId(partId);
    if (operation.ConditionalAcceptedParts.contains(subTxId)
        || operation.AbortedUnsafeParts.contains(subTxId))
    {
        return std::nullopt;
    }

    const TOperationId operationId(txId, partId);
    if (const auto* txState = self->FindTx(operationId)) {
        if (txState->Cancel) {
            return std::nullopt;
        }
        TTxCompletionRecord record;
        record.TxId = txId;
        record.PlanStep = txState->PlanStep;
        record.TxType = txState->TxType;
        record.OperationType = ExtractOperationType(operation, partId);
        record.CreatedAtUs = ctx.Now().MicroSeconds();
        if (txState->TargetPathId != InvalidPathId) {
            record.Target = BuildPathSnapshot(txState->TargetPathId, self);
        }
        if (txState->SourcePathId != InvalidPathId) {
            record.Source = BuildPathSnapshot(txState->SourcePathId, self);
        }
        return record;
    }

    if (partId >= operation.Parts.size() || !operation.Parts[partId]) {
        return std::nullopt;
    }

    const auto& modifyScheme = operation.Parts[partId]->GetModifyScheme();
    if (!modifyScheme.HasOperationType()) {
        return std::nullopt;
    }

    const auto operationType = modifyScheme.GetOperationType();
    if (operationType == NKikimrSchemeOp::ESchemeOpModifyACL) {
        TTxCompletionRecord record;
        record.TxId = txId;
        record.TxType = ETxType::TxModifyACL;
        record.OperationType = operationType;
        record.CreatedAtUs = ctx.Now().MicroSeconds();
        const TPath targetPath = TPath::Resolve(modifyScheme.GetWorkingDir(), self)
            .Dive(modifyScheme.GetModifyACL().GetName());
        if (targetPath.IsResolved()) {
            record.Target = BuildPathSnapshot(targetPath.Base()->PathId, self);
        }
        return record;
    }

    if (operationType == NKikimrSchemeOp::ESchemeOpAlterLogin) {
        TTxCompletionRecord record;
        record.TxId = txId;
        record.OperationType = operationType;
        record.CreatedAtUs = ctx.Now().MicroSeconds();
        record.Target = BuildPathSnapshot(self->GetCurrentSubDomainPathId(), self);
        return record;
    }

    return std::nullopt;
}

}

struct TSchemeShard::TTxAckTxCompletions : public TSchemeShard::TRwTxBase {
    TEvSchemeShard::TEvAckTxCompletions::TPtr Event;

    TTxAckTxCompletions(TSelf* self, TEvSchemeShard::TEvAckTxCompletions::TPtr ev)
        : TRwTxBase(self)
        , Event(std::move(ev))
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_ACK_TX_COMPLETIONS;
    }

    void DoExecute(TTransactionContext& txc, const TActorContext& ctx) override {
        const ui64 upToSeqNo = Event->Get()->Record.GetUpToSeqNo();
        YDB_LOG_DEBUG_CTX(ctx, "TTxAckTxCompletions Execute",
            {"tabletId", Self->TabletID()},
            {"upToSeqNo", upToSeqNo},
        );

        const auto ackDiff = Self->TxCompletionLog.AcknowledgeUpTo(upToSeqNo);
        if (ackDiff.DeletedSeqNos.empty() && !ackDiff.MetadataChanged) {
            return;
        }

        NIceDb::TNiceDb db(txc.DB);
        TTxCompletionLogRepository::SaveAckDiff(db, ackDiff, Self->TxCompletionLog.GetLastSeqNo());
    }

    void DoComplete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG_CTX(ctx, "TTxAckTxCompletions Complete",
            {"tabletId", Self->TabletID()},
            {"upToSeqNo", Event->Get()->Record.GetUpToSeqNo()},
        );
    }
};

void TSchemeShard::StageTxCompletion(
    NIceDb::TNiceDb& db,
    TTxId txId,
    ui32 partId,
    const TOperation& operation,
    const TActorContext& ctx,
    TVector<TTxCompletionRecord>& stagedCompletions)
{
    if (!AppData(ctx)->FeatureFlags.GetEnableSchemeShardTxCompletionLog()) {
        return;
    }

    auto record = BuildTxCompletionRecord(this, txId, partId, operation, ctx);
    if (!record) {
        return;
    }

    const auto diff = TxCompletionLog.AppendCompletion(std::move(*record));
    TTxCompletionLogRepository::SaveAppendDiff(
        db,
        diff,
        TxCompletionLog.GetLastSeqNo(),
        TxCompletionLog.GetTruncatedUpToSeqNo());
    stagedCompletions.push_back(diff.Inserted);
}

void TSchemeShard::NotifyTxCompletionSubscriber(
    const TVector<TTxCompletionRecord>& completions,
    const TActorContext& ctx)
{
    if (completions.empty()) {
        return;
    }

    ui64 maxCommittedSeqNo = 0;
    for (const auto& record : completions) {
        maxCommittedSeqNo = std::max(maxCommittedSeqNo, record.SeqNo);
    }
    TxCompletionLog.MarkCommitted(maxCommittedSeqNo);

    if (!TxCompletionSubscriber) {
        return;
    }

    TTxCompletionLog::TReadResult readResult;
    readResult.TruncatedUpToSeqNo = TxCompletionLog.GetTruncatedUpToSeqNo();
    readResult.LastSeqNo = TxCompletionLog.GetCommittedSeqNo();
    for (const auto& record : completions) {
        if (TxCompletionSubscriber->Filter.MatchesRecord(record)) {
            readResult.Items.push_back(record);
        }
    }

    auto response = MakeHolder<TEvSchemeShard::TEvTxCompletionsBatch>();
    response->Record = TTxCompletionProtoConverter::SerializeBatch(readResult);
    ctx.Send(TxCompletionSubscriber->ActorId, response.Release(), 0, TxCompletionSubscriber->Cookie);
}

void TSchemeShard::Handle(
    TEvSchemeShard::TEvSubscribeTxCompletions::TPtr& ev,
    const TActorContext& ctx)
{
    const auto& record = ev->Get()->Record;
    const ui64 fromSeqNo = record.GetFromSeqNo();

    TTxCompletionSubscriber subscriber;
    subscriber.ActorId = ev->Sender;
    subscriber.PipeServerId = ev->Recipient != SelfId() ? ev->Recipient : TActorId();
    subscriber.Cookie = ev->Cookie;
    for (const ui32 txType : record.GetTxTypeFilter()) {
        subscriber.Filter.TxTypes.insert(txType);
    }
    for (const int operationType : record.GetOperationTypeFilter()) {
        subscriber.Filter.OperationTypes.insert(static_cast<ui32>(operationType));
    }

    YDB_LOG_INFO_CTX(ctx, "Handle TEvSubscribeTxCompletions",
        {"tabletId", TabletID()},
        {"subscriber", subscriber.ActorId},
        {"pipeServer", subscriber.PipeServerId},
        {"fromSeqNo", fromSeqNo},
        {"txTypeFilterSize", subscriber.Filter.TxTypes.size()},
        {"operationTypeFilterSize", subscriber.Filter.OperationTypes.size()},
    );

    const auto readResult = TxCompletionLog.ReadFrom(fromSeqNo, subscriber.Filter);
    TxCompletionSubscriber = std::move(subscriber);

    auto response = MakeHolder<TEvSchemeShard::TEvTxCompletionsBatch>();
    response->Record = TTxCompletionProtoConverter::SerializeBatch(readResult);
    ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

void TSchemeShard::Handle(
    TEvSchemeShard::TEvAckTxCompletions::TPtr& ev,
    const TActorContext& ctx)
{
    Execute(new TTxAckTxCompletions(this, ev), ctx);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
