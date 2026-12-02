#include "controller_impl.h"
#include "schema_sync.h"

#include <ydb/core/protos/replication.pb.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

class TController::TTxSchemaSyncRoundResult: public TTxBase {
    TEvPrivate::TEvSchemaRoundResult::TPtr Ev;
    TReplication::TPtr Replication;

public:
    explicit TTxSchemaSyncRoundResult(TController* self, TEvPrivate::TEvSchemaRoundResult::TPtr& ev)
        : TTxBase("TxSchemaSyncRoundResult", self)
        , Ev(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_SCHEMA_SYNC_ROUND_RESULT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        const auto& result = *Ev->Get();
        const auto rid = result.ReplicationId;

        Replication = Self->Find(rid);
        if (!Replication) {
            YDB_LOG_WARN_CTX(ctx, "Unknown replication", {"rid", rid});
            return true;
        }

        if (!Replication->IsExpectedSchemaPoller(Ev->Sender, result.RoundId)) {
            YDB_LOG_DEBUG_CTX(ctx, "Ignore obsolete schema poller", {"rid", rid}, {"round", result.RoundId});
            Replication.Reset();
            return true;
        }

        const auto now = ctx.Now();
        Replication->FinishSchemaRound(now, result.Success);

        if (Replication->GetState() != TReplication::EState::Ready
            && Replication->GetState() != TReplication::EState::Paused)
        {
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        auto& state = Replication->GetSchemaSync();

        if (!result.Success) {
            YDB_LOG_ERROR_CTX(ctx, "Schema sync round failed", {"rid", rid}, {"error", result.Error});
            if (result.RootNotDirectory && !state.InitialRoundDone && state.Objects.empty()) {
                // A root that is not a directory cannot be followed: fall back to the fixed set of today.
                Replication->DisableSchemaSync();
                EraseSchemaSync(db, rid, state);
                state = {};
                db.Table<Schema::Replications>().Key(rid).Update(
                    NIceDb::TUpdate<Schema::Replications::Config>(Replication->GetConfig().SerializeAsString()));
                YDB_LOG_NOTICE_CTX(ctx, "Schema sync disabled", {"rid", rid}, {"reason", result.Error});
                return true;
            }
            state.RoundIssue = result.Error;
            PersistSchemaSyncState(db, rid, state);
            return true;
        }

        ApplyRound(db, result, state, ctx);

        state.RoundIssue.clear();
        state.LastRoundTime = now;
        if (result.Walked) {
            state.LastWalkTime = now;
        }
        if (result.Version) {
            state.Version = result.Version;
        }
        state.NotReplicated = result.NotReplicated;
        state.InitialRoundDone = true;
        PersistSchemaSyncState(db, rid, state);

        db.Table<Schema::Replications>().Key(rid).Update(
            NIceDb::TUpdate<Schema::Replications::NextTargetId>(Replication->GetNextTargetId()));
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        if (Replication) {
            Replication->Progress(ctx);
        }
    }

private:
    using TSeenTable = TEvPrivate::TEvSchemaRoundResult::TSeenTable;

    bool IsDstPathHeld(const TSchemaSyncState& state, const TString& dstPath, ui64 exceptId) const {
        for (const auto& [id, object] : state.Objects) {
            if (id != exceptId && object.DstPath == dstPath
                && (object.TargetId || object.State == ESchemaObjectState::Dropping))
            {
                return true;
            }
        }
        return false;
    }

    bool CanJoin(const TSchemaSyncState&) const {
        return Replication->GetDesiredState() != TReplication::EState::Done;
    }

    void Join(NIceDb::TNiceDb& db, TSchemaObject& object, const TSeenTable& seen, const TActorContext& ctx) {
        const auto rid = Replication->GetId();
        ui64 tableTid = 0;
        const bool late = Replication->GetSchemaSync().InitialRoundDone;
        for (const auto& entry : seen.Targets) {
            const auto tid = Self->PersistNewTarget(db, *Replication, entry);
            if (late) {
                Replication->MarkLateTarget(tid);
            }
            if (entry.Kind == TReplication::ETargetKind::Table) {
                tableTid = tid;
            }
        }
        Y_ABORT_UNLESS(tableTid);
        object.TargetId = tableTid;
        object.State = ESchemaObjectState::Active;
        object.Issue.clear();
        YDB_LOG_NOTICE_CTX(ctx, "Schema object joined", {"rid", rid}, {"srcPath", object.SrcPath}, {"tid", tableTid});
    }

    static bool HasLiveRow(const TSchemaSyncState& state, const TString& srcPath) {
        for (const auto& [_, object] : state.Objects) {
            if (object.SrcPath == srcPath && object.State != ESchemaObjectState::Dropping) {
                return true;
            }
        }
        return false;
    }

    void TryJoin(NIceDb::TNiceDb& db, const TSchemaSyncState& state, TSchemaObject& row, const TSeenTable& table,
            const TActorContext& ctx)
    {
        if (IsDstPathHeld(state, row.DstPath, row.Id)) {
            row.Issue = "Destination path is held by an earlier object";
        } else if (CanJoin(state) && table.Targets) {
            Join(db, row, table, ctx);
        }
    }

    void StartDropPath(NIceDb::TNiceDb& db, TSchemaObject& object, const TString& reason, const TActorContext& ctx) {
        YDB_LOG_NOTICE_CTX(ctx, "Schema object drop path", {"rid", Replication->GetId()},
            {"srcPath", object.SrcPath}, {"reason", reason});
        object.State = ESchemaObjectState::Dropping;
        object.Issue = reason;
        Self->StartSchemaObjectRemoval(db, *Replication, object);
    }

    void ApplyRound(NIceDb::TNiceDb& db, const TEvPrivate::TEvSchemaRoundResult& result,
            TSchemaSyncState& state, const TActorContext& ctx)
    {
        const auto rid = Replication->GetId();

        THashMap<TString, const TSeenTable*> seenByPath;
        for (const auto& table : result.Tables) {
            seenByPath[table.SrcPath] = &table;
        }
        THashMap<TString, bool> gone;
        for (const auto& check : result.Absent) {
            gone[check.SrcPath] = check.Gone;
        }

        // Known rows first: their decisions free destination paths for new rows.
        THashSet<TString> matched;
        TVector<ui64> toErase;
        TVector<ui64> retry;
        for (auto& [id, object] : state.Objects) {
            if (object.State == ESchemaObjectState::Dropping) {
                continue;
            }

            const auto* seen = seenByPath.Value(object.SrcPath, nullptr);
            if (seen && seen->Identity == object.SrcIdentity) {
                matched.insert(object.SrcPath);
                if (object.MissingCount) {
                    object.MissingCount = 0;
                    PersistSchemaObject(db, rid, object);
                }
                if (!object.TargetId) {
                    retry.push_back(id);
                }
                continue;
            }

            if (!object.TargetId) {
                // Nothing replicated yet: a row without a target is simply forgotten.
                toErase.push_back(id);
                continue;
            }

            if (seen) {
                if (!seen->Finished) {
                    continue;
                }
                StartDropPath(db, object, "Source table was re-created", ctx);
                PersistSchemaObject(db, rid, object);
                continue;
            }

            ++object.MissingCount;
            if (object.MissingCount >= 2 && gone.Value(object.SrcPath, false)) {
                StartDropPath(db, object, "Source table was dropped", ctx);
            }
            PersistSchemaObject(db, rid, object);
        }

        for (const auto id : toErase) {
            EraseSchemaObject(db, rid, id);
            state.Objects.erase(id);
        }

        for (const auto id : retry) {
            auto& row = state.Objects.at(id);
            TryJoin(db, state, row, *seenByPath.at(row.SrcPath), ctx);
            PersistSchemaObject(db, rid, row);
        }

        for (const auto& table : result.Tables) {
            if (!table.Finished || matched.contains(table.SrcPath) || HasLiveRow(state, table.SrcPath)) {
                continue;
            }

            TSchemaObject fresh;
            fresh.Id = state.NextObjectId++;
            fresh.SrcPath = table.SrcPath;
            fresh.DstPath = table.DstPath;
            fresh.SrcIdentity = table.Identity;
            fresh.State = ESchemaObjectState::Pending;
            auto& row = state.Objects.emplace(fresh.Id, std::move(fresh)).first->second;

            TryJoin(db, state, row, table, ctx);
            PersistSchemaObject(db, rid, row);
        }
    }

}; // TTxSchemaSyncRoundResult

TSchemaObject* TController::FindSchemaObject(TReplication& replication, const TReplication::ITarget& target) const {
    if (!IsSchemaSync(replication.GetConfig())) {
        return nullptr;
    }
    const auto* table = target.GetKind() == TReplication::ETargetKind::IndexTable
        ? replication.FindBaseTableTarget(target)
        : &target;
    return table ? replication.GetSchemaSync().FindByTargetId(table->GetId()) : nullptr;
}

void TController::RemoveSchemaObjectTargets(NIceDb::TNiceDb& db, TReplication& replication, TSchemaObject& object) {
    const auto rid = replication.GetId();
    auto* table = replication.FindTarget(object.TargetId);
    if (!table) {
        return;
    }

    TVector<ui64> targets;
    for (auto* target : replication.GetTargets()) {
        if (target == table || (target->GetKind() == TReplication::ETargetKind::IndexTable
            && replication.FindBaseTableTarget(*target) == table))
        {
            targets.push_back(target->GetId());
        }
    }

    for (const auto tid : targets) {
        auto* target = replication.FindTarget(tid);
        if (target->GetDstState() == TReplication::EDstState::Removing) {
            continue;
        }

        const bool hasStream = target->GetStreamName() && target->GetStreamState() != TReplication::EStreamState::Removed;
        if (target->GetDstPathId()) {
            // Created by this replication: drop it once the stream is gone.
            target->SetDstState(TReplication::EDstState::Removing);
            target->SetStreamState(hasStream ? TReplication::EStreamState::Removing : TReplication::EStreamState::Removed);
        } else if (hasStream) {
            // No destination of ours: never drop what is at the path, only the stream.
            target->SetStreamState(TReplication::EStreamState::Removing);
        } else {
            RemoveTarget(db, replication, tid);
            continue;
        }

        db.Table<Schema::Targets>().Key(rid, tid).Update(
            NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()));
        db.Table<Schema::SrcStreams>().Key(rid, tid).Update(
            NIceDb::TUpdate<Schema::SrcStreams::State>(target->GetStreamState()));
    }
}

void TController::BlockSchemaObject(NIceDb::TNiceDb& db, TReplication& replication, TSchemaObject& object, const TString& issue) {
    object.State = ESchemaObjectState::Blocked;
    object.Issue = issue;
    RemoveSchemaObjectTargets(db, replication, object);
    PersistSchemaObject(db, replication.GetId(), object);
}

void TController::StartSchemaObjectRemoval(NIceDb::TNiceDb& db, TReplication& replication, TSchemaObject& object) {
    RemoveSchemaObjectTargets(db, replication, object);
    if (!object.TargetId) {
        EraseSchemaObject(db, replication.GetId(), object.Id);
        replication.GetSchemaSync().Objects.erase(object.Id);
    }
}

void TController::RunTxSchemaSyncRoundResult(TEvPrivate::TEvSchemaRoundResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxSchemaSyncRoundResult(this, ev), ctx);
}

}
