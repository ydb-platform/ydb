#include <ydb/core/tx/datashard/datashard_impl.h>

namespace NKikimr::NDataShard {

bool TDataShard::TryBorrowHnswGraph(THnswIndexCacheEntry& entry, const TUserTable& table, TPathId indexId) {
    const auto now = AppData()->TimeProvider->Now();
    const auto generation = Executor()->Generation();
    if (HnswLeaderResolveGeneration != generation || now >= NextHnswLeaderResolveAt) {
        HnswLeaderActor = {};
        HnswLeaderResolveGeneration = generation;
        NextHnswLeaderResolveAt = now + TDuration::Seconds(5);
        Send(MakeTabletResolverID(), new TEvTabletResolver::TEvForward(TabletID(), nullptr),
            0, ++HnswLeaderResolveId);
    }
    if (!HnswLeaderActor) {
        return true;
    }
    if (HnswLeaderActor.NodeId() != SelfId().NodeId()) {
        return false;
    }
    GetHnswCacheMemoryLimit();
    if (!HnswCacheRegistrationComplete || now < entry.NextBorrowAttemptAt) {
        return true;
    }

    auto request = MakeHolder<TEvHnswCache::TEvBorrowLeaderGraph>();
    request->TabletId = TabletID();
    request->LocalTid = table.LocalTid;
    request->IndexId = indexId;
    request->SchemaVersion = table.GetTableSchemaVersion();
    request->RequestId = entry.BorrowRequestId = ++NextHnswBorrowRequestId;
    request->MemoryOwner = entry.MemoryOwner;
    request->Generation = generation;
    request->AppliedStep = entry.BorrowFromStep = Executor()->Step();
    request->Settings = entry.Settings;
    entry.NextBorrowAttemptAt = now + TDuration::Seconds(5);
    Send(HnswLeaderActor, request.Release());
    return true;
}

void TDataShard::Handle(TEvTabletResolver::TEvForwardResult::TPtr& ev, const TActorContext&) {
    const auto& result = *ev->Get();
    if (ev->Cookie == HnswLeaderResolveId && result.TabletID == TabletID()
            && result.Status == NKikimrProto::OK && Executor()
            && HnswLeaderResolveGeneration == Executor()->Generation()) {
        HnswLeaderActor = result.TabletActor;
    }
}

class TDataShard::TTxBorrowLeaderHnswGraph : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
public:
    TTxBorrowLeaderHnswGraph(TDataShard* self, TEvHnswCache::TEvBorrowLeaderGraph::TPtr request)
        : TBase(self)
        , Request(std::move(request))
    {}

    TTxType GetTxType() const override {
        return TXTYPE_READ;
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const auto& request = *Request->Get();
        if (!Self->CanBuildHnswIndex() || Self->IsFollower()
                || request.Generation != Self->Executor()->Generation()) {
            return true;
        }
        const auto* metadata = Self->FindHnswIndexInfo(request.LocalTid, request.IndexId);
        if (!request.IndexId || !metadata || !AreHnswIndexSettingsCompatible(metadata->Settings, request.Settings)) {
            return true;
        }
        for (const auto& [_, table] : Self->TableInfos) {
            if (table->LocalTid == request.LocalTid && table->GetTableSchemaVersion() != request.SchemaVersion) {
                return true;
            }
        }
        const auto* entry = Self->FindHnswIndexEntry(request.LocalTid, request.IndexId);
        if (!entry || !entry->Index || !entry->Changes->Valid || entry->GraphKey.empty()) {
            if (entry && entry->DisabledBelowMinRows && entry->NextScanAttemptAt == TInstant::Max()
                    && GetHnswMinRows(entry->Settings) == GetHnswMinRows(request.Settings)) {
                Reply = MakeHolder<TEvHnswCache::TEvBorrowedLeaderGraph>();
                Reply->BelowMinRows = true;
            } else {
                Self->RequestHnswIndexBuild(request.LocalTid, metadata->VectorColumnTag, request.Settings, request.IndexId);
            }
            return true;
        }

        const auto base = entry->Index->GetBaseVersion();
        const auto lower = Max(base, entry->Changes->LowerReadVersion);
        if (lower >= Self->Pipeline.GetUnreadableEdge() || Self->VolatileTxManager.HasVolatileTxsAtSnapshot(lower)) {
            return true;
        }
        const ui32 checkpoint = Self->Executor()->CreateFollowerSnapshotCheckpoint();
        if (checkpoint < request.AppliedStep) {
            return true;
        }

        ui64 bytes = 4096;
        for (const auto& [key, history] : entry->Changes->Rows) {
            for (const auto& change : history) {
                if (change.Version > base) {
                    bytes += THnswIndexChanges::EstimateBytes(key, change.Vector ? change.Vector->size() : 0);
                }
            }
        }
        auto reservation = TryReserveHnswMemory(Self->HnswCacheMemoryTracker, bytes, request.MemoryOwner, false);
        if (!reservation) {
            return true;
        }
        auto changes = std::make_shared<THnswIndexChanges>();
        changes->AdvanceRetentionFloor(lower);
        for (const auto& [key, history] : entry->Changes->Rows) {
            for (const auto& change : history) {
                if (change.Version > base) {
                    changes->Set(key, change.Version, change.Vector, reservation);
                }
            }
        }

        // Make the journal's lower bound readable on an idle follower as well.
        Self->PromoteImmediatePostExecuteEdges(lower, EPromotePostExecuteEdges::RepeatableRead, txc);
        Self->SnapshotManager.PromoteCompleteEdge(lower, txc);
        Self->PromoteFollowerReadEdge(txc);
        Reply = MakeHolder<TEvHnswCache::TEvBorrowedLeaderGraph>();
        Reply->CheckpointStep = checkpoint;
        Reply->GraphKey = entry->GraphKey;
        Reply->Changes = std::move(changes);
        Reply->JournalReservation = std::move(reservation);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Reply) {
            const auto& request = *Request->Get();
            Reply->Follower = Request->Sender;
            Reply->LocalTid = request.LocalTid;
            Reply->IndexId = request.IndexId;
            Reply->RequestId = request.RequestId;
            Reply->Generation = request.Generation;
            const auto recipient = Reply->BelowMinRows ? Reply->Follower : MakeHnswCacheId();
            ctx.Send(recipient, Reply.Release());
        }
    }

private:
    TEvHnswCache::TEvBorrowLeaderGraph::TPtr Request;
    THolder<TEvHnswCache::TEvBorrowedLeaderGraph> Reply;
};

void TDataShard::Handle(TEvHnswCache::TEvBorrowLeaderGraph::TPtr& ev, const TActorContext& ctx) {
    if (!IsFollower() && CanBuildHnswIndex() && ev->Get()->TabletId == TabletID()
            && ev->Sender.NodeId() == SelfId().NodeId()) {
        Execute(new TTxBorrowLeaderHnswGraph(this, std::move(ev)), ctx);
    }
}

void TDataShard::Handle(TEvHnswCache::TEvBorrowedLeaderGraph::TPtr& ev, const TActorContext&) {
    auto& reply = *ev->Get();
    auto* entry = FindHnswIndexEntry(reply.LocalTid, reply.IndexId);
    if (!IsFollower() || !CanBuildHnswIndex() || reply.Follower != SelfId()
            || !entry || !entry->Changes->Valid || entry->Index || entry->Building
            || !entry->BorrowRequestId || entry->BorrowRequestId != reply.RequestId
            || reply.Generation != Executor()->Generation()) {
        return;
    }
    if (reply.BelowMinRows) {
        // Redo and schema changes invalidate the entry and its pending request.
        entry->BorrowRequestId = 0;
        entry->InitialBuildAttemptsLeft = 0;
        entry->NextBorrowAttemptAt = TInstant::Zero();
        DisableHnswIndexBuild(reply.LocalTid, reply.IndexId, /* belowMinRows */ true);
        return;
    }
    if (reply.CheckpointStep < entry->BorrowFromStep || reply.Graph.expired()) {
        return;
    }
    entry->SnapshotReadPins.clear();
    entry->Changes = std::move(reply.Changes);
    entry->BorrowedGraph.emplace(TBorrowedHnswGraph{
        std::move(reply.Graph), std::move(reply.JournalReservation), reply.Generation, reply.CheckpointStep});
    entry->BorrowRequestId = 0;
    entry->InitialBuildAttemptsLeft = 0;
    entry->NextBorrowAttemptAt = TInstant::Zero();
}

std::shared_ptr<const THnswIndex> TDataShard::GetBorrowedHnswGraph(
        const THnswIndexCacheEntry& entry, TRowVersion readVersion) const {
    if (!entry.BorrowedGraph || !Executor() || !entry.Changes->Valid || !entry.Changes->Covers(readVersion)) {
        return {};
    }
    const auto& borrowed = *entry.BorrowedGraph;
    if (borrowed.Generation != Executor()->Generation() || borrowed.CheckpointStep > Executor()->Step()) {
        return {};
    }
    // Every local row change cancels a pending borrow or invalidates its view.
    // An accepted journal is therefore usable once its redo checkpoint is applied.
    auto graph = borrowed.Graph.lock();
    return graph && graph->GetBaseVersion() <= readVersion ? std::move(graph) : nullptr;
}

} // namespace NKikimr::NDataShard
