#include "schemeshard_impl.h"
#include "schemeshard_path.h"

#include <ydb/core/util/backoff.h>

#include <util/generic/deque.h>
#include <util/generic/hash.h>
#include <util/generic/map.h>
#include <util/generic/set.h>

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
        TBackoff Backoff{TDuration::Seconds(1), TDuration::Minutes(1)};
    };

    TSchemeShard* const SchemeShard;
    const TActorId SchemeShardId;
    TMap<TPathId, TTableState> Tables;
    TDeque<TPathId> Ready;
    TSet<std::pair<TMonotonic, TPathId>> Waiting;
    THashMap<TTxId, TPathId> InFlight;
    TSet<TMonotonic> Wakeups; // scheduled and not yet received

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SCHEMESHARD_ORPHANED_INDEXES_DROPPER;
    }

    TOrphanedIndexesDropper(TSchemeShard* schemeShard, TVector<TPathId>&& tables)
        : SchemeShard(schemeShard)
        , SchemeShardId(schemeShard->SelfId())
    {
        for (const auto& tableId : tables) {
            if (Tables.emplace(tableId, TTableState{}).second) {
                Ready.push_back(tableId);
            }
        }
    }

    void Bootstrap() {
        if (!TlsActivationContext->Mailbox.FindActor(SchemeShardId.LocalId())) {
            return PassAway();
        }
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
            HFunc(TEvents::TEvWakeup, Handle);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
            default:
                YDB_LOG_CRIT("OrphanedIndexesDropper: unexpected event",
                    {"eventType", ev->GetTypeRewrite()});
        }
    }

private:
    void Handle(TEvents::TEvWakeup::TPtr& ev, const TActorContext& ctx) {
        Wakeups.erase(TMonotonic::MicroSeconds(ev->Get()->Tag));
        Process(ctx);
    }

    void Process(const TActorContext& ctx) {
        const TMonotonic now = ctx.Monotonic();
        while (!Waiting.empty() && Waiting.begin()->first <= now) {
            Ready.push_back(Waiting.begin()->second);
            Waiting.erase(Waiting.begin());
        }
        while (!Ready.empty()) {
            const TPathId tableId = Ready.front();
            switch (GetOrphanedIndexes(SchemeShard, tableId)) {
                case EOrphans::None:
                    Ready.pop_front();
                    SchemeShard->CleanDroppedTable(tableId, ctx.MakeFor(SchemeShardId));
                    Tables.erase(tableId);
                    continue;
                case EOrphans::Dropping:
                    Ready.pop_front();
                    Retry(tableId, "waiting for the accepted drop", ctx);
                    continue;
                case EOrphans::Alive:
                    break;
            }

            const auto txId = SchemeShard->GetCachedTxId(ctx.MakeFor(SchemeShardId));
            if (txId == InvalidTxId) {
                for (const auto& id : Ready) {
                    Waiting.emplace(now + TDuration::MilliSeconds(100), id);
                }
                Ready.clear();
                break;
            }
            Ready.pop_front();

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
            Tables.at(tableId).InFlight = txId;
            InFlight.emplace(txId, tableId);
            Send(SchemeShardId, request.Release());
        }
        if (Tables.empty()) {
            YDB_LOG_NOTICE_CTX(ctx, "OrphanedIndexesDropper: finished",
                {"schemeshard", SchemeShard->TabletID()});
            return PassAway();
        }
        // One timer for the earliest deadline; every waiting table has a wakeup at or before its own
        if (!Waiting.empty()) {
            const TMonotonic deadline = Waiting.begin()->first;
            if (Wakeups.empty() || *Wakeups.begin() > deadline) {
                Wakeups.insert(deadline);
                ctx.Schedule(deadline, new TEvents::TEvWakeup(deadline.MicroSeconds()));
            }
        }
        Y_DEBUG_ABORT_UNLESS(Waiting.empty() || (!Wakeups.empty() && *Wakeups.begin() <= Waiting.begin()->first));
    }

    TMap<TPathId, TTableState>::iterator TakeInFlight(TTxId txId) {
        const auto it = InFlight.find(txId);
        if (it == InFlight.end()) {
            return Tables.end();
        }
        const auto table = Tables.find(it->second);
        InFlight.erase(it);
        if (table != Tables.end()) {
            table->second.InFlight = InvalidTxId;
        }
        return table;
    }

    void Skip(TMap<TPathId, TTableState>::iterator it, const TString& reason, const TActorContext& ctx) {
        YDB_LOG_CRIT_CTX(ctx, "OrphanedIndexesDropper: giving up until restart",
            {"pathId", it->first}, {"reason", reason});
        Tables.erase(it);
        Process(ctx);
    }

    void Retry(const TPathId& tableId, const TString& reason, const TActorContext& ctx) {
        // Next() adds jitter on top of the backoff limit
        const auto delay = Min(Tables.at(tableId).Backoff.Next(), TDuration::Minutes(1));
        Waiting.emplace(ctx.Monotonic() + delay, tableId);
        YDB_LOG_WARN_CTX(ctx, "OrphanedIndexesDropper: will retry",
            {"pathId", tableId}, {"reason", reason}, {"delay", delay});
    }

    void Completed(TMap<TPathId, TTableState>::iterator it, const TActorContext& ctx) {
        if (GetOrphanedIndexes(SchemeShard, it->first) != EOrphans::None) {
            Retry(it->first, "indexes are still alive", ctx);
        } else {
            Ready.push_back(it->first);
        }
        Process(ctx);
    }

    void Handle(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev, const TActorContext& ctx) {
        const auto& record = ev->Get()->Record;
        if (record.GetStatus() == NKikimrScheme::StatusAccepted) {
            if (InFlight.contains(TTxId(record.GetTxId()))) {
                Send(SchemeShardId, new TEvSchemeShard::TEvNotifyTxCompletion(record.GetTxId()));
            }
            return;
        }
        const auto it = TakeInFlight(TTxId(record.GetTxId()));
        if (it == Tables.end()) {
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
                Retry(it->first, reason, ctx);
                return Process(ctx);
            default:
                return Skip(it, reason, ctx);
        }
    }

    void Handle(TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev, const TActorContext& ctx) {
        const auto it = TakeInFlight(TTxId(ev->Get()->Record.GetTxId()));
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
