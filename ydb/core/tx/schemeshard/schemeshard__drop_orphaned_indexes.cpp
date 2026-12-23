#include "schemeshard_impl.h"
#include "schemeshard_path.h"

#include <ydb/core/util/backoff.h>

#include <util/generic/algorithm.h>
#include <util/generic/deque.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {
namespace {

bool HasOrphanedIndexes(const TSchemeShard* ss, const TPathId& tableId) {
    const auto* table = ss->PathsById.FindPtr(tableId);
    if (!table || !(*table)->Dropped()) {
        return false;
    }
    return AnyOf((*table)->GetChildren(), [&](const auto& child) {
        const auto& path = ss->PathsById.at(child.second);
        return path->IsTableIndex() && !path->Dropped() && !path->PlannedToDrop();
    });
}

// Internal DROP TABLE per dropped table, so impl datashards go through the regular drop protocol
class TOrphanedIndexesDropper : public TActorBootstrapped<TOrphanedIndexesDropper> {
    TSchemeShard* const SchemeShard;
    const TActorId SchemeShardId;
    TDeque<TPathId> Pending;
    TTxId InFlight = InvalidTxId;
    TBackoff Backoff{TDuration::Seconds(1), TDuration::Minutes(1)};

public:
    TOrphanedIndexesDropper(TSchemeShard* schemeShard, TVector<TPathId>&& tables)
        : SchemeShard(schemeShard)
        , SchemeShardId(schemeShard->SelfId())
        , Pending(tables.begin(), tables.end())
    {}

    void Bootstrap() {
        Become(&TOrphanedIndexesDropper::StateWork);
        Process(TlsActivationContext->AsActorContext());
    }

    STFUNC(StateWork) {
        if (!TlsActivationContext->Mailbox.FindActor(SchemeShardId.LocalId())) {
            return PassAway();
        }
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvSchemeShard::TEvModifySchemeTransactionResult, Handle);
            HFunc(TEvSchemeShard::TEvNotifyTxCompletionResult, Handle);
            IgnoreFunc(TEvSchemeShard::TEvNotifyTxCompletionRegistered);
            cFunc(TEvents::TEvWakeup::EventType, HandleWakeup);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
        }
    }

private:
    void HandleWakeup() {
        Process(TlsActivationContext->AsActorContext());
    }

    void Process(const TActorContext& ctx) {
        while (!Pending.empty() && !HasOrphanedIndexes(SchemeShard, Pending.front())) {
            Pending.pop_front();
            Backoff.Reset();
        }
        if (Pending.empty()) {
            YDB_LOG_NOTICE_CTX(ctx, "OrphanedIndexesDropper: finished",
                {"schemeshard", SchemeShard->TabletID()});
            return PassAway();
        }

        const auto txId = SchemeShard->GetCachedTxId(ctx.MakeFor(SchemeShardId));
        if (txId == InvalidTxId) {
            ctx.Schedule(TDuration::MilliSeconds(100), new TEvents::TEvWakeup());
            return;
        }

        const TPath table = TPath::Init(Pending.front(), SchemeShard);
        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>();
        request->Record.SetTxId(ui64(txId));
        auto& tx = *request->Record.AddTransaction();
        tx.SetWorkingDir(table.Parent().PathString());
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpDropTable);
        tx.SetInternal(true);
        tx.MutableDrop()->SetName(table.LeafName());
        tx.MutableDrop()->SetId(table.Base()->PathId.LocalPathId);

        YDB_LOG_NOTICE_CTX(ctx, "OrphanedIndexesDropper: dropping indexes of a dropped table",
            {"pathId", table.Base()->PathId}, {"txId", txId});
        InFlight = txId;
        Send(SchemeShardId, request.Release());
    }

    void Retry(const TString& reason, const TActorContext& ctx) {
        InFlight = InvalidTxId;
        const auto delay = Backoff.Next();
        YDB_LOG_WARN_CTX(ctx, "OrphanedIndexesDropper: will retry",
            {"pathId", Pending.front()}, {"reason", reason}, {"delay", delay});
        ctx.Schedule(delay, new TEvents::TEvWakeup());
    }

    void Completed(const TActorContext& ctx) {
        InFlight = InvalidTxId;
        if (HasOrphanedIndexes(SchemeShard, Pending.front())) {
            return Retry("indexes are still alive", ctx);
        }
        Process(ctx);
    }

    void Handle(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev, const TActorContext& ctx) {
        const auto& record = ev->Get()->Record;
        if (InFlight != TTxId(record.GetTxId())) {
            return;
        }
        if (record.GetStatus() == NKikimrScheme::StatusAccepted) {
            Send(SchemeShardId, new TEvSchemeShard::TEvNotifyTxCompletion(record.GetTxId()));
            return;
        }
        if (!HasOrphanedIndexes(SchemeShard, Pending.front())) {
            return Completed(ctx);
        }
        Retry(TStringBuilder() << NKikimrScheme::EStatus_Name(record.GetStatus()) << ": " << record.GetReason(), ctx);
    }

    void Handle(TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev, const TActorContext& ctx) {
        if (InFlight == TTxId(ev->Get()->Record.GetTxId())) {
            Completed(ctx);
        }
    }
};

} // namespace

void TSchemeShard::StartOrphanedIndexesDrop(const TActorContext& ctx, TVector<TPathId>&& tables) {
    if (!tables.empty()) {
        OrphanedIndexesDropperId = ctx.RegisterWithSameMailbox(new TOrphanedIndexesDropper(this, std::move(tables)));
    }
}

} // namespace NKikimr::NSchemeShard

#undef YDB_LOG_THIS_FILE_COMPONENT
