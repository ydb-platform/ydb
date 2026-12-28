#include "dst_remover.h"
#include "logging.h"
#include "private_events.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

using namespace NSchemeShard;

class TDstRemover: public TActorBootstrapped<TDstRemover> {
    void AllocateTxId() {
        TxId = 0;
        WaitingTxId = 0;
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
        Become(&TThis::StateAllocateTxId);
    }

    STATEFN(StateAllocateTxId) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateAllocateTxId"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        TxId = ev->Get()->TxId;
        PipeCache = ev->Get()->Services.LeaderPipeCache;
        if (PendingDstPathId) {
            DetachDst();
        } else {
            DropDst();
        }
    }

    void DetachDst() {
        auto ev = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(TxId, SchemeShardId);
        auto& tx = *ev->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        tx.SetInternal(true);
        PendingDstPathId.ToProto(tx.MutableAlterTable()->MutablePathId());
        tx.MutableAlterTable()->MutableReplicationConfig()->SetMode(
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);

        Send(PipeCache, new TEvPipeCache::TEvForward(ev.Release(), SchemeShardId, true));
        Become(&TThis::StateDropDst);
    }

    void DropDst() {
        auto ev = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(TxId, SchemeShardId);
        auto& tx = *ev->Record.AddTransaction();
        tx.SetInternal(true);
        if (ReplicationPathId) {
            ReplicationPathId.ToProto(tx.MutableExpectedReplicationOwnerPathId());
        }
        tx.MutableDrop()->SetId(DstPathId.LocalPathId);

        switch (Kind) {
        case TReplication::ETargetKind::Topic:
            tx.SetOperationType(NKikimrSchemeOp::ESchemeOpDropPersQueueGroup);
            break;
        case TReplication::ETargetKind::Table:
            tx.SetOperationType(NKikimrSchemeOp::ESchemeOpDropTable);
            break;
        case TReplication::ETargetKind::IndexTable:
        case TReplication::ETargetKind::Transfer:
            Y_ABORT("unreachable");
        }

        Send(PipeCache, new TEvPipeCache::TEvForward(ev.Release(), SchemeShardId, true));
        Become(&TThis::StateDropDst);
    }

    STATEFN(StateDropDst) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateDropDst"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvModifySchemeTransactionResult, Handle);
            hFunc(TEvSchemeShard::TEvNotifyTxCompletionResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        const auto& record = ev->Get()->Record;
        if (record.GetTxId() != TxId) {
            return;
        }

        switch (record.GetStatus()) {
        case NKikimrScheme::StatusAccepted:
            return SubscribeTx(record.GetTxId());
        case NKikimrScheme::StatusMultipleModifications:
            if (PendingDstPathId || ReplicationPathId) {
                return Retry();
            }
            if (record.HasPathDropTxId()) {
                return SubscribeTx(record.GetPathDropTxId());
            } else {
                return Error(record.GetStatus(), record.GetReason());
            }
            break;
        case NKikimrScheme::StatusNameConflict:
            if (Kind == TReplication::ETargetKind::Topic) {
                // A collected destination id also produces a name conflict.
                DropError = record.GetReason();
                Send(PipeCache, new TEvPipeCache::TEvForward(
                    new TEvSchemeShard::TEvDescribeScheme(DstPathId), SchemeShardId, true));
                return Become(&TThis::StateCheckDst);
            }
            if (PendingDstPathId) {
                // ALTER reports a collected path id as a name conflict.
                // Confirm that the pending destination is absent before detaching.
                DetachError = record.GetReason();
                Send(
                    PipeCache,
                    new TEvPipeCache::TEvForward(
                        new TEvSchemeShard::TEvDescribeScheme(PendingDstPathId),
                        SchemeShardId));
                return Become(&TThis::StateCheckDst);
            }
            return Error(record.GetStatus(), record.GetReason());
        case NKikimrScheme::StatusResourceExhausted:
            return Retry();
        case NKikimrScheme::StatusSuccess:
            // SchemeShard completed the conditional cleanup without changes.
            return Success();
        case NKikimrScheme::StatusPathDoesNotExist:
            return Success();
        default:
            if (PendingDstPathId) {
                YDB_LOG_WARN("Retry detach dst", {"status", record.GetStatus()}, {"reason", record.GetReason()});
                return Retry();
            }
            return Error(record.GetStatus(), record.GetReason());
        }
    }

    STATEFN(StateCheckDst) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateCheckDst"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            sFunc(TEvents::TEvWakeup, AllocateTxId);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        if (ev->Get()->GetRecord().GetStatus() == NKikimrScheme::StatusPathDoesNotExist) {
            return Success();
        }

        return Error(NKikimrScheme::StatusNameConflict, PendingDstPathId ? DetachError : DropError);
    }

    void SubscribeTx(ui64 txId) {
        WaitingTxId = txId;
        YDB_LOG_DEBUG("Subscribe tx",
            {"txId", txId});
        Send(PipeCache, new TEvPipeCache::TEvForward(new TEvSchemeShard::TEvNotifyTxCompletion(txId), SchemeShardId));
    }

    void Handle(TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        if (WaitingTxId && ev->Get()->Record.GetTxId() == WaitingTxId) {
            Success();
        }
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        if (SchemeShardId != ev->Get()->TabletId) {
            return;
        }

        Retry();
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        Retry();
    }

    void Success() {
        YDB_LOG_INFO("Success");

        Send(Parent, new TEvPrivate::TEvDropDstResult(ReplicationId, TargetId));
        PassAway();
    }

    void Error(NKikimrScheme::EStatus status, const TString& error) {
        YDB_LOG_ERROR("Error",
            {"status", status},
            {"reason", error});

        Send(Parent, new TEvPrivate::TEvDropDstResult(ReplicationId, TargetId, status, error));
        PassAway();
    }

    void Retry() {
        YDB_LOG_DEBUG("Retry");
        WaitingTxId = 0;
        Schedule(TDuration::Seconds(10), new TEvents::TEvWakeup);
        Become(&TThis::StateRetry);
    }

    STATEFN(StateRetry) {
        switch (ev->GetTypeRewrite()) {
            sFunc(TEvents::TEvWakeup, AllocateTxId);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_REMOVER;
    }

    explicit TDstRemover(
            const TActorId& parent,
            ui64 schemeShardId,
            const TActorId& proxy,
            ui64 rid,
            ui64 tid,
            TReplication::ETargetKind kind,
            const TPathId& dstPathId,
            const TPathId& replicationPathId,
            const TPathId& pendingDstPathId)
        : Parent(parent)
        , SchemeShardId(schemeShardId)
        , YdbProxy(proxy)
        , ReplicationId(rid)
        , TargetId(tid)
        , Kind(kind)
        , DstPathId(dstPathId)
        , ReplicationPathId(replicationPathId)
        , PendingDstPathId(pendingDstPathId)
        , LogPrefix(CreateActorLogPrefix("DstRemover", ReplicationId, TargetId))
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        if (PendingDstPathId) {
            return AllocateTxId();
        }
        if (!DstPathId) {
            Success();
        } else {
            switch (Kind) {
            case TReplication::ETargetKind::Table:
            case TReplication::ETargetKind::Topic:
                return AllocateTxId();
            case TReplication::ETargetKind::IndexTable:
            case TReplication::ETargetKind::Transfer:
                // indexed table will be removed along with its indexes
                // transfer works with an existing table and removing isn`t required
                return Success();
            }
        }
    }

    STATEFN(StateBase) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateBase"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const ui64 SchemeShardId;
    const TActorId YdbProxy;
    const ui64 ReplicationId;
    const ui64 TargetId;
    const TReplication::ETargetKind Kind;
    const TPathId DstPathId;
    const TPathId ReplicationPathId;
    const TPathId PendingDstPathId;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

    ui64 TxId = 0;
    ui64 WaitingTxId = 0;
    TActorId PipeCache;
    TString DetachError;
    TString DropError;

}; // TDstRemover

IActor* CreateDstRemover(TReplication* replication, ui64 targetId, const TActorContext& ctx) {
    const auto* target = replication->FindTarget(targetId);
    Y_ABORT_UNLESS(target);
    return CreateDstRemover(ctx.SelfID, replication->GetSchemeShardId(), replication->GetYdbProxy(),
        replication->GetId(), target->GetId(), target->GetKind(), target->GetDstPathId(),
        replication->GetPathId(), target->GetPendingDstPathId());
}

IActor* CreateDstRemover(const TActorId& parent, ui64 schemeShardId, const TActorId& proxy,
        ui64 rid, ui64 tid, TReplication::ETargetKind kind, const TPathId& dstPathId,
        const TPathId& replicationPathId,
        const TPathId& pendingDstPathId)
{
    return new TDstRemover(parent, schemeShardId, proxy, rid, tid, kind, dstPathId, replicationPathId, pendingDstPathId);
}

}
