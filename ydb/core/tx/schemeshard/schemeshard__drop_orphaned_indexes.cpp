#include "schemeshard_impl.h"
#include "schemeshard_path.h"

#include <ydb/core/util/backoff.h>

#include <util/generic/deque.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {
namespace {

enum class EOrphans {
    None,
    Dropping, // a drop is accepted but not committed, e.g. before a restart
    Alive,
};

EOrphans GetOrphanedIndexes(const TSchemeShard* ss, const TPathId& tableId) {
    const auto* table = ss->PathsById.FindPtr(tableId);
    if (!table || !(*table)->Dropped()) {
        return EOrphans::None;
    }
    auto result = EOrphans::None;
    for (const auto& [_, childId] : (*table)->GetChildren()) {
        const auto& path = ss->PathsById.at(childId);
        if (!path->IsTableIndex() || path->Dropped()) {
            continue;
        }
        if (!path->PlannedToDrop()) {
            return EOrphans::Alive;
        }
        result = EOrphans::Dropping;
    }
    return result;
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
        while (!Pending.empty() && GetOrphanedIndexes(SchemeShard, Pending.front()) == EOrphans::None) {
            SchemeShard->CleanDroppedTable(Pending.front(), ctx.MakeFor(SchemeShardId));
            Pending.pop_front();
            Backoff.Reset();
        }
        if (Pending.empty()) {
            YDB_LOG_NOTICE_CTX(ctx, "OrphanedIndexesDropper: finished",
                {"schemeshard", SchemeShard->TabletID()});
            return PassAway();
        }
        if (GetOrphanedIndexes(SchemeShard, Pending.front()) == EOrphans::Dropping) {
            return Retry("waiting for the accepted drop", ctx);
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
        table.Base()->PathId.ToProto(tx.MutableDrop()->MutablePathId());

        YDB_LOG_NOTICE_CTX(ctx, "OrphanedIndexesDropper: dropping indexes of a dropped table",
            {"pathId", table.Base()->PathId}, {"txId", txId});
        InFlight = txId;
        Send(SchemeShardId, request.Release());
    }

    void Skip(const TString& reason, const TActorContext& ctx) {
        InFlight = InvalidTxId;
        YDB_LOG_CRIT_CTX(ctx, "OrphanedIndexesDropper: giving up until restart",
            {"pathId", Pending.front()}, {"reason", reason});
        Pending.pop_front();
        Backoff.Reset();
        Process(ctx);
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
        if (GetOrphanedIndexes(SchemeShard, Pending.front()) != EOrphans::None) {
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
        if (GetOrphanedIndexes(SchemeShard, Pending.front()) != EOrphans::Alive) {
            return Completed(ctx);
        }
        const TString reason = TStringBuilder() << NKikimrScheme::EStatus_Name(record.GetStatus()) << ": " << record.GetReason();
        switch (record.GetStatus()) {
            case NKikimrScheme::StatusMultipleModifications: // another operation on these paths
            case NKikimrScheme::StatusNotAvailable:
            case NKikimrScheme::StatusResourceExhausted:
                return Retry(reason, ctx);
            default:
                return Skip(reason, ctx);
        }
    }

    void Handle(TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev, const TActorContext& ctx) {
        if (InFlight == TTxId(ev->Get()->Record.GetTxId())) {
            Completed(ctx);
        }
    }
};

} // namespace

// Deferred by init while its orphaned indexes were alive
void TSchemeShard::CleanDroppedTable(const TPathId& tableId, const TActorContext& ctx) {
    const auto* path = PathsById.FindPtr(tableId);
    if (!path || !(*path)->Dropped() || !Tables.contains(tableId)) {
        return;
    }
    // PersistRemoveTable erases the index metadata of its children
    for (const auto& [_, childId] : (*path)->GetChildren()) {
        const auto& child = PathsById.at(childId);
        if (child->IsTableIndex() && !child->Dropped()) {
            return;
        }
    }
    for (const auto& [_, txState] : TxInFlight) {
        if (txState.TargetPathId == tableId || txState.SourcePathId == tableId) {
            return;
        }
    }
    Execute(CreateTxCleanTables({tableId}), ctx);
}

void TSchemeShard::StartOrphanedIndexesDrop(const TActorContext& ctx, TVector<TPathId>&& tables) {
    if (!tables.empty()) {
        OrphanedIndexesDropperId = ctx.RegisterWithSameMailbox(new TOrphanedIndexesDropper(this, std::move(tables)));
    }
}

} // namespace NKikimr::NSchemeShard

#undef YDB_LOG_THIS_FILE_COMPONENT
