#include "schemeshard_impl.h"
#include "schemeshard_path.h"

#include <ydb/core/util/backoff.h>

#include <util/generic/map.h>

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
// Tables are independent: one that waits or backs off does not hold the others
class TOrphanedIndexesDropper : public TActorBootstrapped<TOrphanedIndexesDropper> {
    struct TTableState {
        TTxId InFlight = InvalidTxId;
        TInstant NotBefore;
        TBackoff Backoff{TDuration::Seconds(1), TDuration::Minutes(1)};
    };

    TSchemeShard* const SchemeShard;
    const TActorId SchemeShardId;
    TMap<TPathId, TTableState> Tables;

public:
    TOrphanedIndexesDropper(TSchemeShard* schemeShard, TVector<TPathId>&& tables)
        : SchemeShard(schemeShard)
        , SchemeShardId(schemeShard->SelfId())
    {
        for (const auto& tableId : tables) {
            Tables[tableId];
        }
    }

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
        const TInstant now = ctx.Now();
        for (auto it = Tables.begin(); it != Tables.end();) {
            const TPathId tableId = it->first;
            auto& state = it->second;
            if (state.InFlight != InvalidTxId || state.NotBefore > now) {
                ++it;
                continue;
            }
            switch (GetOrphanedIndexes(SchemeShard, tableId)) {
                case EOrphans::None:
                    SchemeShard->CleanDroppedTable(tableId, ctx.MakeFor(SchemeShardId));
                    it = Tables.erase(it);
                    continue;
                case EOrphans::Dropping:
                    Retry(tableId, state, "waiting for the accepted drop", ctx);
                    ++it;
                    continue;
                case EOrphans::Alive:
                    break;
            }

            const auto txId = SchemeShard->GetCachedTxId(ctx.MakeFor(SchemeShardId));
            if (txId == InvalidTxId) {
                ctx.Schedule(TDuration::MilliSeconds(100), new TEvents::TEvWakeup());
                return;
            }

            const TPath table = TPath::Init(tableId, SchemeShard);
            auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>();
            request->Record.SetTxId(ui64(txId));
            auto& tx = *request->Record.AddTransaction();
            tx.SetWorkingDir(table.Parent().PathString());
            tx.SetOperationType(NKikimrSchemeOp::ESchemeOpDropTable);
            tx.SetInternal(true);
            tx.MutableDrop()->SetName(table.LeafName());
            tableId.ToProto(tx.MutableDrop()->MutablePathId());

            YDB_LOG_NOTICE_CTX(ctx, "OrphanedIndexesDropper: dropping indexes of a dropped table",
                {"pathId", tableId}, {"txId", txId});
            state.InFlight = txId;
            Send(SchemeShardId, request.Release());
            ++it;
        }
        if (Tables.empty()) {
            YDB_LOG_NOTICE_CTX(ctx, "OrphanedIndexesDropper: finished",
                {"schemeshard", SchemeShard->TabletID()});
            return PassAway();
        }
    }

    TMap<TPathId, TTableState>::iterator FindInFlight(TTxId txId) {
        auto it = Tables.begin();
        while (it != Tables.end() && it->second.InFlight != txId) {
            ++it;
        }
        return it;
    }

    void Skip(TMap<TPathId, TTableState>::iterator it, const TString& reason, const TActorContext& ctx) {
        YDB_LOG_CRIT_CTX(ctx, "OrphanedIndexesDropper: giving up until restart",
            {"pathId", it->first}, {"reason", reason});
        Tables.erase(it);
        Process(ctx);
    }

    void Retry(const TPathId& tableId, TTableState& state, const TString& reason, const TActorContext& ctx) {
        state.InFlight = InvalidTxId;
        const auto delay = state.Backoff.Next();
        state.NotBefore = ctx.Now() + delay;
        YDB_LOG_WARN_CTX(ctx, "OrphanedIndexesDropper: will retry",
            {"pathId", tableId}, {"reason", reason}, {"delay", delay});
        ctx.Schedule(delay, new TEvents::TEvWakeup());
    }

    void Completed(TMap<TPathId, TTableState>::iterator it, const TActorContext& ctx) {
        it->second.InFlight = InvalidTxId;
        if (GetOrphanedIndexes(SchemeShard, it->first) != EOrphans::None) {
            Retry(it->first, it->second, "indexes are still alive", ctx);
        }
        Process(ctx);
    }

    void Handle(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev, const TActorContext& ctx) {
        const auto& record = ev->Get()->Record;
        const auto it = FindInFlight(TTxId(record.GetTxId()));
        if (it == Tables.end()) {
            return;
        }
        if (record.GetStatus() == NKikimrScheme::StatusAccepted) {
            Send(SchemeShardId, new TEvSchemeShard::TEvNotifyTxCompletion(record.GetTxId()));
            return;
        }
        if (GetOrphanedIndexes(SchemeShard, it->first) != EOrphans::Alive) {
            return Completed(it, ctx);
        }
        const TString reason = TStringBuilder() << NKikimrScheme::EStatus_Name(record.GetStatus()) << ": " << record.GetReason();
        switch (record.GetStatus()) {
            case NKikimrScheme::StatusMultipleModifications: // another operation on these paths
            case NKikimrScheme::StatusNotAvailable:
            case NKikimrScheme::StatusResourceExhausted:
                Retry(it->first, it->second, reason, ctx);
                return Process(ctx);
            default:
                return Skip(it, reason, ctx);
        }
    }

    void Handle(TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev, const TActorContext& ctx) {
        const auto it = FindInFlight(TTxId(ev->Get()->Record.GetTxId()));
        if (it != Tables.end()) {
            Completed(it, ctx);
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
