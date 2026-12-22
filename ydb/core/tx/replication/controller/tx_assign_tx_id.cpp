#include "controller_impl.h"

#include <ydb/core/base/appdata.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

namespace {

void PersistAssignedTxIds(NIceDb::TNiceDb& db, const TGlobalWriteTxsDiff& changes) {
    using Schema = TControllerSchema;
    for (const auto& version : changes.Deleted) {
        db.Table<Schema::TxIds>().Key(version.Step, version.TxId).Delete();
    }
    for (const auto& [range, writeTxId] : changes.Inserted) {
        db.Table<Schema::TxIds>().Key(range.To.Step, range.To.TxId).Update(
            NIceDb::TUpdate<Schema::TxIds::WriteTxId>(writeTxId),
            NIceDb::TUpdate<Schema::TxIds::FromVersionStep>(range.From.Step),
            NIceDb::TUpdate<Schema::TxIds::FromVersionTxId>(range.From.TxId)
        );
    }
}

TRowVersion FindAlreadyCommittedVersion(
    const TMap<ui64, TRowVersion>& committedVersions,
    const TReplication::TPtr& replication)
{
    return replication
        ? committedVersions.Value(replication->GetId(), TRowVersion::Min())
        : TRowVersion::Min();
}

}

class TController::TTxAssignTxId: public TTxBase {
    THashMap<ui32, THolder<TEvService::TEvTxIdResult>> Result;
    bool TxIdsExhausted = false;
    size_t AllocatedTxIdsAfterExecute = 0;
    ui64 CommitIntervalMs = 0;

    void Reply(const TVector<ui64>& pendingWriteTxIds) {
        auto it = Self->PendingTxId.begin();
        for (const auto writeTxId : pendingWriteTxIds) {
            Y_ABORT_UNLESS(it != Self->PendingTxId.end());

            for (const auto nodeId : it->second) {
                auto& ev = Result[nodeId];
                if (!ev) {
                    ev.Reset(new TEvService::TEvTxIdResult(Self->TabletID(), Self->Executor()->Generation()));
                }

                auto& item = *ev->Record.AddVersionTxIds();
                it->first.ToProto(item.MutableVersion());
                if (CommitIntervalMs) {
                    TRowVersion(it->first.Step - CommitIntervalMs, 0).ToProto(item.MutableBegin());
                }
                item.SetTxId(writeTxId);
            }

            Self->PendingTxId.erase(it++);
        }
    }

    bool ShouldAssignAgain() const {
        if (!Self->PendingTxId) {
            return false;
        }
        if (!TxIdsExhausted) {
            return true;
        }
        return Self->AllocatedTxIds->Count() > AllocatedTxIdsAfterExecute;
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
        if (replication && AppData()->FeatureFlags.GetEnableCdcKeyRangePartitioning()) {
            CommitIntervalMs = replication->GetConfig().GetConsistencySettings()
                .GetGlobal().GetCommitIntervalMilliSeconds();
        }

        const auto alreadyCommittedVersion = FindAlreadyCommittedVersion(Self->CommittedVersions, replication);
        Self->GlobalWriteTxs.SetMaxOpenWriteTxs(Self->GlobalMaxOpenWriteTxs);

        NIceDb::TNiceDb db(txc.DB);
        if (replication && Self->ShouldJoinFirstWriteTx(*replication)) {
            Self->GlobalWriteTxs.JoinEarliestWriteTx(Self->PendingTxId);
        }
        const auto assignment = replication && Self->ShouldShareFirstWriteTx(*replication)
            ? Self->GlobalWriteTxs.AssignSharedWriteTx(Self->PendingTxId)
            : Self->GlobalWriteTxs.AssignTableWriteTxs(
                Self->PendingTxId, Self->IndexBuilds, Self->CommittingTxId, alreadyCommittedVersion);
        Self->SaveGlobalWriteTxs(db);
        Reply(assignment.PendingWriteTxIds);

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
        AllocatedTxIdsAfterExecute = Self->AllocatedTxIds->Count();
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

        if (ShouldAssignAgain()) {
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
    PersistAssignedTxIds(db, GlobalWriteTxs.ExtractChanges());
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
