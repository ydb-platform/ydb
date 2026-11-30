#include "controller_impl.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

namespace {

void SaveAssignedTxIds(NIceDb::TNiceDb& db, const TGlobalWriteTxsDiff& changes) {
    using Schema = TControllerSchema;
    for (const auto& version : changes.Deleted) {
        db.Table<Schema::TxIds>().Key(version.Step, version.TxId).Delete();
    }
    for (const auto& [version, writeTxId] : changes.Inserted) {
        db.Table<Schema::TxIds>().Key(version.Step, version.TxId).Update(
            NIceDb::TUpdate<Schema::TxIds::WriteTxId>(writeTxId)
        );
    }
}

}

class TController::TTxAssignTxId: public TTxBase {
    THashMap<ui32, THolder<TEvService::TEvTxIdResult>> Result;
    bool TxIdsExhausted = false;

    TVector<TRowVersion> GetIndexBuildJoinVersions() const {
        TVector<TRowVersion> versions;
        for (const auto& [_, build] : Self->IndexBuilds) {
            if (build.HasJoinVersion()) {
                versions.push_back(TRowVersion::FromProto(build.GetJoinVersion()));
            }
        }
        return versions;
    }

    void Reply(const TMap<TRowVersion, ui64>& pendingVersionToWriteTxId) {
        for (const auto& [version, writeTxId] : pendingVersionToWriteTxId) {
            const auto it = Self->PendingTxId.find(version);
            Y_ABORT_UNLESS(it != Self->PendingTxId.end());

            for (const auto nodeId : it->second) {
                auto& ev = Result[nodeId];
                if (!ev) {
                    ev.Reset(new TEvService::TEvTxIdResult(Self->TabletID(), Self->Executor()->Generation()));
                }

                auto& item = *ev->Record.AddVersionTxIds();
                version.ToProto(item.MutableVersion());
                item.SetTxId(writeTxId);
            }

            Self->PendingTxId.erase(it);
        }
    }

public:
    explicit TTxAssignTxId(TController* self)
        : TTxBase("TxAssignTxId", self)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_ASSIGN_TX_ID;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Execute",
            {"pending", Self->PendingTxId.size()},
            {"assigned", Self->GlobalWriteTxs.GetAssignedTxIds().size()},
            {"allocated", Self->AllocatedTxIds->Count()});

        const auto replication = Self->GetSingle();
        if (replication && Self->ReplicationsWithSourceOffsetMismatch.contains(replication->GetId())) {
            Self->PendingTxId.clear();
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        const auto assignment = Self->GlobalWriteTxs.AssignTableWriteTxs(
            Self->PendingTxId, GetIndexBuildJoinVersions(), !Self->IndexBuilds.empty());
        Self->SaveGlobalWriteTxs(db);
        Reply(assignment.PendingVersionToWriteTxId);

        switch (assignment.StopReason) {
        case EWriteTxAssignStop::TooManyOpenTxIds:
            Self->TabletCounters->Cumulative()[COUNTER_TOO_MANY_OPEN_TX_IDS] += 1;
            break;
        case EWriteTxAssignStop::TxIdsExhausted:
            Self->TabletCounters->Cumulative()[COUNTER_TX_IDS_EXHAUSTED] += 1;
            break;
        case EWriteTxAssignStop::None:
            break;
        }
        TxIdsExhausted = !Self->PendingTxId.empty();
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete",
            {"pending", Self->PendingTxId.size()},
            {"assigned", Self->GlobalWriteTxs.GetAssignedTxIds().size()},
            {"allocated", Self->AllocatedTxIds->Count()},
            {"exhausted", TxIdsExhausted});

        Self->TabletCounters->Simple()[COUNTER_PENDING_VERSIONS] = Self->PendingTxId.size();
        Self->TabletCounters->Simple()[COUNTER_ALLOCATED_TX_IDS] = Self->AllocatedTxIds->Count();
        Self->TabletCounters->Simple()[COUNTER_ASSIGNED_TX_IDS] = Self->GlobalWriteTxs.GetAssignedTxIds().size();

        if (Self->ReplicationsWithSourceOffsetMismatch.empty()) {
            for (auto& [nodeId, ev] : Result) {
                ctx.Send(MakeReplicationServiceId(nodeId), std::move(ev));
            }
        }

        Self->AllocateTxIds(ctx);

        if (!TxIdsExhausted && Self->PendingTxId) {
            Self->Execute(new TTxAssignTxId(Self), ctx);
        } else {
            Self->AssignTxIdInFlight = false;
        }
    }

}; // TTxAssignTxId

void TController::AllocateTxIds(const TActorContext& ctx) {
    const auto replication = GetSingle();
    if (replication && ReplicationsWithSourceOffsetMismatch.contains(replication->GetId())) {
        return;
    }
    if (AllocateTxIdInFlight || !AllocatedTxIds->NeedsRefill()) {
        return;
    }

    AllocateTxIdInFlight = true;
    ctx.Send(TxAllocatorClient, new TEvTxAllocatorClient::TEvAllocate(MaxOpenTxIds));
}

void TController::SaveGlobalWriteTxs(NIceDb::TNiceDb& db) {
    SaveAssignedTxIds(db, GlobalWriteTxs.ExtractChanges());
}

void TController::RunTxAssignTxId(const TActorContext& ctx) {
    if (!AssignTxIdInFlight) {
        AssignTxIdInFlight = true;
        Execute(new TTxAssignTxId(this), ctx);
    }
}

void TController::Handle(TEvTxAllocatorClient::TEvAllocateResult::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    AllocatedTxIds->Add(ev->Get()->TxIds);
    AllocateTxIdInFlight = false;

    TabletCounters->Simple()[COUNTER_ALLOCATED_TX_IDS] = AllocatedTxIds->Count();
    RunTxAssignTxId(ctx);
    RunTxIndexBuild(ctx);
}

}
