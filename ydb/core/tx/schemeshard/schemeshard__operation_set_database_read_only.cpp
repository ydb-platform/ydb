#include "schemeshard_impl.h"
#include "schemeshard__operation_common.h"
#include "schemeshard__operation_part.h"

#include <ydb/core/base/auth.h>
#include <ydb/core/persqueue/events/global.h>
#include <util/generic/algorithm.h>
#include <util/generic/deque.h>
#include <util/generic/list.h>

namespace NKikimr::NSchemeShard {
namespace {

constexpr size_t PrepareWindow = 32;

void PersistMode(TOperationContext& context, const TPathId& pathId) {
    NIceDb::TNiceDb db(context.GetDB());
    db.Table<Schema::DatabaseReadOnlyStates>().Key(pathId.LocalPathId)
        .Update<Schema::DatabaseReadOnlyStates::State>(context.SS->DatabaseReadOnlyStates.at(pathId).SerializeAsString());
}

class TReadOnlyState : public TSubOperationState {
    const TOperationId Id;
    bool Initialized = false;
    TInstant NextRetry;
    struct TParticipant {
        size_t ShardPosition;
        TList<ui64>::iterator PendingPosition;
    };
    TList<ui64> PendingShards;
    THashMap<ui64, TParticipant> Participants;
    TDeque<ui64> PrepareQueue;
    THashSet<ui64> StatusRequests;

    void InitializeParticipants(TOperationContext& context) {
        if (Initialized) {
            return;
        }
        auto& tx = *context.SS->FindTx(Id);
        Participants.reserve(tx.Shards.size());
        tx.ClearShardsInProgress();
        // Rebuild once per stage (also after recovery). Durable shard states
        // remain authoritative; ACKs and window refills never scan the vector.
        for (size_t pos = 0; pos < tx.Shards.size(); ++pos) {
            const auto& shard = tx.Shards[pos];
            const ui64 tablet = ui64(context.SS->ShardInfos.at(shard.Idx).TabletID);
            auto pending = PendingShards.end();
            if (tx.State == TTxState::ConfigureParts ? shard.Operation == TTxState::ConfigureParts
                                                    : shard.Operation != TTxState::Done) {
                pending = PendingShards.insert(PendingShards.end(), tablet);
                if (tx.State == TTxState::ConfigureParts) {
                    PrepareQueue.push_back(tablet);
                } else if (tx.State == TTxState::ProposedWaitParts) {
                    tx.ShardsInProgress.insert(shard.Idx);
                }
            }
            Participants.emplace(tablet, TParticipant{pos, pending});
        }
        Initialized = true;
    }

    void FillStatusWindow(TOperationContext& context) {
        const auto& tx = *context.SS->FindTx(Id);
        for (const auto tablet : StatusRequests) {
            const auto idx = tx.Shards[Participants.at(tablet).ShardPosition].Idx;
            context.OnComplete.UnbindMsgFromPipe(Id, TTabletId(tablet), idx);
            if (tx.State == TTxState::Aborting) {
                context.OnComplete.UnbindMsgFromPipe(Id, TTabletId(tablet), TPipeMessageId(0, idx.GetLocalId()));
            }
        }
        StatusRequests.clear();
        // Rotate only live participants. A dead tablet cannot starve the rest,
        // and completed participants cost nothing on subsequent retries.
        const auto count = Min(PendingShards.size(), PrepareWindow);
        for (size_t i = 0; i < count; ++i) {
            const auto tablet = PendingShards.front();
            PendingShards.splice(PendingShards.end(), PendingShards, PendingShards.begin());
            StatusRequests.insert(tablet);
        }
    }

    void Retry(TOperationContext& context) {
        if (context.Ctx.Now() < NextRetry) {
            return;
        }
        NextRetry = context.Ctx.Now() + TDuration::Seconds(1);
        context.Ctx.Schedule(TDuration::Seconds(1),
            new TEvPrivate::TEvProgressOperation(ui64(Id.GetTxId()), Id.GetSubTxId()));
    }

    bool Change(TTxState::ETxState next, TOperationContext& context) {
        NIceDb::TNiceDb db(context.GetDB());
        context.SS->ChangeTxState(db, Id, next);
        context.OnComplete.ActivateTx(Id);
        return true;
    }

    void Acknowledge(ui64 tablet, TTxState::ETxState next, TOperationContext& context) {
        InitializeParticipants(context);
        const auto participant = Participants.find(tablet);
        if (participant == Participants.end()) {
            return;
        }
        auto& tx = *context.SS->FindTx(Id);
        auto& shard = tx.Shards[participant->second.ShardPosition];
        if (shard.Operation >= next) {
            return; // A duplicate must not refill the window or alter its queue.
        }
        shard.Operation = next;
        NIceDb::TNiceDb db(context.GetDB());
        context.SS->PersistUpdateTxShard(db, Id, shard.Idx, next);
        if (participant->second.PendingPosition != PendingShards.end()) {
            PendingShards.erase(participant->second.PendingPosition);
            participant->second.PendingPosition = PendingShards.end();
        }
        tx.ShardsInProgress.erase(shard.Idx);
        StatusRequests.erase(tablet);
        context.OnComplete.UnbindMsgFromPipe(Id, TTabletId(tablet), shard.Idx);
        if (tx.State == TTxState::Aborting) {
            context.OnComplete.UnbindMsgFromPipe(Id, TTabletId(tablet), TPipeMessageId(0, shard.Idx.GetLocalId()));
        }
        if (next != TTxState::Done || PendingShards.empty()
            || (tx.State == TTxState::Aborting && StatusRequests.empty()))
        {
            context.OnComplete.ActivateTx(Id);
        } else {
            // Applying produces unsolicited ACKs from every tablet.
            // Do not refill an entire status window on every ACK.
            Retry(context);
        }
    }

    bool RejectPrepare(ui64 tablet, const TString& issue, bool transient, TOperationContext& context) {
        auto& tx = *context.SS->FindTx(Id);
        if (tx.State != TTxState::ConfigureParts) {
            return false;
        }
        InitializeParticipants(context);
        const auto participant = Participants.find(tablet);
        if (participant == Participants.end()) {
            return false;
        }
        const auto& shard = tx.Shards[participant->second.ShardPosition];
        if (shard.Operation != TTxState::ConfigureParts) {
            return false;
        }
        auto& mode = context.SS->DatabaseReadOnlyStates.at(tx.TargetPathId);
        mode.SetIssue(TStringBuilder() << "Participant " << tablet << " rejected READ_ONLY prepare: " << issue.substr(0, 2048));
        if (transient) {
            if (tx.ShardsInProgress.erase(shard.Idx)) {
                PrepareQueue.push_back(tablet);
                context.OnComplete.UnbindMsgFromPipe(Id, TTabletId(tablet), shard.Idx);
            }
            Retry(context);
            return false;
        }
        mode.SetStatus(Ydb::StatusIds::PRECONDITION_FAILED);
        PersistMode(context, tx.TargetPathId);
        return Change(TTxState::Aborting, context);
    }

    bool Finish(TOperationContext& context, ui32 status, const TString& issue = {}) {
        auto& tx = *context.SS->FindTx(Id);
        auto& mode = context.SS->DatabaseReadOnlyStates.at(tx.TargetPathId);
        NKikimrScheme::TEvDatabaseReadOnlyResult result;
        result.SetPathId(tx.TargetPathId.LocalPathId);
        result.SetVersion(mode.GetVersion());
        result.SetReadOnly(mode.GetReadOnly());
        result.SetReady(true);
        result.SetStatus(status);
        result.SetIssue(issue);
        const auto key = std::make_pair(tx.TargetPathId, ui64(Id.GetTxId()));
        NIceDb::TNiceDb db(context.GetDB());
        db.Table<Schema::DatabaseReadOnlyHistory>().Key(key.first.LocalPathId, key.second)
            .Update<Schema::DatabaseReadOnlyHistory::Result>(result.SerializeAsString());
        // Bounded per-database history: old notification subscribers receive an
        // explicit missing-result error instead of interpreting it as success.
        TVector<std::pair<ui64, ui64>> history;
        history.emplace_back(mode.GetVersion(), key.second);
        for (const auto& [savedKey, saved] : context.SS->DatabaseReadOnlyHistory) {
            if (savedKey.first == tx.TargetPathId && saved.GetReady()) {
                history.emplace_back(saved.GetVersion(), savedKey.second);
            }
        }
        Sort(history);
        TVector<ui64> removed;
        while (history.size() > 20) {
            const auto old = history.front().second;
            removed.push_back(old);
            db.Table<Schema::DatabaseReadOnlyHistory>().Key(tx.TargetPathId.LocalPathId, old).Delete();
            history.erase(history.begin());
        }
        auto completed = mode;
        completed.SetReady(true);
        completed.SetStatus(status);
        completed.SetIssue(issue);
        if (!tx.PlanStep) {
            completed.SetReadOnly(mode.GetPreviousReadOnly());
            completed.SetStatus(Ydb::StatusIds::SUCCESS);
        }
        db.Table<Schema::DatabaseReadOnlyStates>().Key(tx.TargetPathId.LocalPathId)
            .Update<Schema::DatabaseReadOnlyStates::State>(completed.SerializeAsString());
        context.GetDB().OnCommit([ss = context.SS, key, result, completed = std::move(completed),
                removed = std::move(removed), txId = ui64(Id.GetTxId())]() mutable {
            ss->DatabaseReadOnlyStates[key.first] = std::move(completed);
            ss->DatabaseReadOnlyHistory[key] = result;
            ss->DatabaseReadOnlyResults[txId] = result;
            for (const auto oldTxId : removed) {
                ss->DatabaseReadOnlyResults.erase(oldTxId);
                ss->DatabaseReadOnlyHistory.erase(std::make_pair(key.first, oldTxId));
            }
            ss->DatabaseReadOnlyProgress.erase(key.first);
            if (!ss->DatabaseReadOnlyStates.at(key.first).GetReadOnly()) {
                ss->ScheduleSplitMergeRevisit(TActivationContext::AsActorContext());
            }
        });
        auto root = context.SS->PathsById.at(tx.TargetPathId);
        ++root->DirAlterVersion;
        context.SS->PersistPathDirAlterVersion(db, root);
        context.SS->ClearDescribePathCaches(root);
        context.OnComplete.PublishToSchemeBoard(Id, tx.TargetPathId);
        return Change(TTxState::Done, context);
    }

public:
    explicit TReadOnlyState(TOperationId id) : Id(id) {}
    const char* Name() const override { return "TDatabaseReadOnlyState"; }

    bool ProgressState(TOperationContext& context) override {
        auto& tx = *context.SS->FindTx(Id);
        auto& mode = context.SS->DatabaseReadOnlyStates.at(tx.TargetPathId);
        if (tx.State != TTxState::Waiting) {
            InitializeParticipants(context);
        }
        if (tx.State != TTxState::WaitReadOnlyDrain) {
            TStringBuilder issue;
            issue << TTxState::StateName(tx.State) << ": " << tx.Shards.size() << " participants";
            size_t shown = 0;
            for (const auto tablet : PendingShards) {
                if (shown++ == 8) {
                    break;
                }
                const auto& shard = tx.Shards[Participants.at(tablet).ShardPosition];
                issue << "; tablet " << tablet << " stage " << TTxState::StateName(shard.Operation);
            }
            if (mode.GetIssue()) {
                issue << "; " << mode.GetIssue();
            }
            context.SS->DatabaseReadOnlyProgress[tx.TargetPathId] = issue;
        }
        if (tx.State == TTxState::Waiting) {
            if (context.SS->HasDatabaseReadOnlySchemaWork(tx.TargetPathId)) {
                context.SS->DatabaseReadOnlyProgress[tx.TargetPathId] =
                    "Waiting for previously accepted schema operations; participants are not fixed";
                Retry(context);
                return false;
            }
            if (mode.GetReadOnly()) {
                for (const auto& pathId : context.SS->ColumnTables.GetAllPathIds()) {
                    const auto path = context.SS->PathsById.find(pathId);
                    if (path != context.SS->PathsById.end() && !path->second->Dropped()
                        && context.SS->ResolvePathIdForDomain(pathId) == tx.TargetPathId)
                    {
                        return Finish(context, Ydb::StatusIds::UNSUPPORTED, "READ_ONLY does not support column tables");
                    }
                }
                for (const auto& [_, shard] : context.SS->ShardInfos) {
                    if (shard.TabletType == ETabletType::ColumnShard
                        && context.SS->PathsById.contains(shard.PathId)
                        && context.SS->ResolvePathIdForDomain(shard.PathId) == tx.TargetPathId)
                    {
                        return Finish(context, Ydb::StatusIds::UNSUPPORTED, "READ_ONLY does not support column tables");
                    }
                }
            }
            THashSet<TShardIdx> participants;
            THashSet<TShardIdx> serviceShards;
            auto add = [&](TShardIdx idx) {
                const auto shard = context.SS->ShardInfos.find(idx);
                if (shard == context.SS->ShardInfos.end() || shard->second.TabletID == InvalidTabletId
                    || (shard->second.TabletType != ETabletType::DataShard && shard->second.TabletType != ETabletType::PersQueue)) {
                    return false;
                }
                participants.insert(idx);
                return true;
            };
            for (const auto& [pathId, table] : context.SS->Tables) {
                const auto path = context.SS->PathsById.find(pathId);
                if (path == context.SS->PathsById.end()) {
                    return Finish(context, Ydb::StatusIds::PRECONDITION_FAILED, "Cannot resolve an active object path");
                }
                if (path->second->Dropped()
                    || context.SS->ResolvePathIdForDomain(pathId) != tx.TargetPathId)
                {
                    continue;
                }
                if (context.SS->IsDatabaseReadOnlyServiceTable(pathId)) {
                    if (AnyOf(context.SS->CdcStreams, [&](const auto& stream) {
                        const auto streamPath = context.SS->PathsById.find(stream.first);
                        return streamPath != context.SS->PathsById.end()
                            && streamPath->second->ParentPathId == pathId && !streamPath->second->Dropped();
                    })) {
                        return Finish(context, Ydb::StatusIds::UNSUPPORTED,
                            "READ_ONLY service tables cannot have CDC streams");
                    }
                    for (const auto* partition : table->GetPartitions()) {
                        serviceShards.insert(partition->ShardIdx);
                    }
                    continue;
                }
                for (const auto* partition : table->GetPartitions()) {
                    if (!add(partition->ShardIdx)) {
                        return Finish(context, Ydb::StatusIds::PRECONDITION_FAILED, "Cannot resolve active DataShard");
                    }
                }
            }
            for (const auto& [pathId, topic] : context.SS->Topics) {
                const auto path = context.SS->PathsById.find(pathId);
                if (path == context.SS->PathsById.end()) {
                    return Finish(context, Ydb::StatusIds::PRECONDITION_FAILED, "Cannot resolve an active object path");
                }
                if (path->second->Dropped()
                    || context.SS->ResolvePathIdForDomain(pathId) != tx.TargetPathId)
                {
                    continue;
                }
                if (topic->GetTabletConfig().GetYdbDatabasePath().empty()) {
                    return Finish(context, Ydb::StatusIds::UNSUPPORTED,
                        "Refresh the legacy topic configuration before changing READ_ONLY: database identity is missing");
                }
                for (const auto& [idx, _] : topic->Shards) {
                    if (!add(idx)) {
                        return Finish(context, Ydb::StatusIds::PRECONDITION_FAILED, "Cannot resolve active PQ tablet");
                    }
                }
            }
            for (auto idx : serviceShards) {
                if (participants.contains(idx)) {
                    return Finish(context, Ydb::StatusIds::UNSUPPORTED,
                        "READ_ONLY cannot mix service and user tables on one DataShard");
                }
            }
            NIceDb::TNiceDb db(context.GetDB());
            for (auto idx : participants) {
                const auto& shard = context.SS->ShardInfos.at(idx);
                tx.Shards.emplace_back(idx, shard.TabletType, TTxState::ConfigureParts);
                context.SS->PersistUpdateTxShard(db, Id, idx, TTxState::ConfigureParts);
                if (shard.TabletType == ETabletType::DataShard) {
                    mode.AddShards(ui64(shard.TabletID));
                } else {
                    mode.AddPqShards(ui64(shard.TabletID));
                }
            }
            mode.SetParticipantsFixed(true);
            PersistMode(context, tx.TargetPathId);
            return Change(TTxState::ConfigureParts, context);
        }
        if (tx.State == TTxState::Aborting) {
            FillStatusWindow(context);
            for (const auto tablet : StatusRequests) {
                const auto& shard = tx.Shards[Participants.at(tablet).ShardPosition];
                auto cancel = MakeHolder<TEvDataShard::TEvCancelTransactionProposal>(ui64(Id.GetTxId()));
                cancel->Record.SetDatabaseReadOnlyVersion(mode.GetVersion());
                cancel->Record.SetSchemeShardId(context.SS->TabletID());
                cancel->Record.SetDomainOwnerId(tx.TargetPathId.OwnerId);
                cancel->Record.SetDomainLocalPathId(tx.TargetPathId.LocalPathId);
                cancel->Record.SetDatabasePath(TPath::Init(tx.TargetPathId, context.SS).PathString());
                const TPipeMessageId cancelCookie(0, shard.Idx.GetLocalId());
                context.OnComplete.BindMsgToPipe(Id, TTabletId(tablet), cancelCookie, cancel.Release());
                auto attach = MakeHolder<TEvDataShard::TEvProposeTransactionAttach>();
                attach->Record.SetTxId(ui64(Id.GetTxId()));
                attach->Record.SetTabletId(ui64(tablet));
                attach->Record.SetDatabaseReadOnlyVersion(mode.GetVersion());
                context.OnComplete.BindMsgToPipe(Id, TTabletId(tablet), shard.Idx, attach.Release());
                context.OnComplete.RouteByTablet(Id, TTabletId(tablet));
            }
            if (PendingShards.empty()) {
                return Finish(context, mode.GetStatus(), mode.GetIssue());
            }
            Retry(context);
            return false;
        }
        if (tx.State == TTxState::ConfigureParts) {
            while (!PrepareQueue.empty() && tx.ShardsInProgress.size() < PrepareWindow) {
                const auto tablet = PrepareQueue.front();
                PrepareQueue.pop_front();
                const auto& shard = tx.Shards[Participants.at(tablet).ShardPosition];
                if (shard.Operation != TTxState::ConfigureParts) {
                    continue; // A late PREPARED can overtake a queued retry.
                }
                if (!tx.ShardsInProgress.insert(shard.Idx).second) {
                    continue;
                }
                if (shard.TabletType == ETabletType::DataShard) {
                    NKikimrTxDataShard::TFlatSchemeTransaction proposal;
                    const auto seqNo = context.SS->StartRound(tx);
                    context.SS->FillSeqNo(proposal, seqNo);
                    auto& body = *proposal.MutableSetDatabaseReadOnly();
                    body.SetVersion(mode.GetVersion());
                    body.SetSchemeShardId(context.SS->TabletID());
                    body.SetDomainOwnerId(tx.TargetPathId.OwnerId);
                    body.SetDomainLocalPathId(tx.TargetPathId.LocalPathId);
                    body.SetStage(mode.GetReadOnly() ? NKikimrTxDataShard::TDatabaseReadOnlyState::FENCE_WRITES
                        : NKikimrTxDataShard::TDatabaseReadOnlyState::OPEN);
                    auto event = context.SS->MakeDataShardProposal(tx.TargetPathId, Id, proposal.SerializeAsString(), context.Ctx);
                    context.OnComplete.BindMsgToPipe(Id, TTabletId(tablet), shard.Idx, event.Release());
                } else {
                    auto event = MakeHolder<TEvPersQueue::TEvProposeTransaction>();
                    event->MutableRecord()->SetTxId(ui64(Id.GetTxId()));
                    ActorIdToProto(context.SS->SelfId(), event->MutableRecord()->MutableSourceActor());
                    auto& body = *event->MutableRecord()->MutableDatabaseReadOnly();
                    body.SetVersion(mode.GetVersion());
                    body.SetReadOnly(mode.GetReadOnly());
                    body.SetSchemeShardId(context.SS->TabletID());
                    body.SetDomainPathId(tx.TargetPathId.LocalPathId);
                    body.SetDatabasePath(TPath::Init(tx.TargetPathId, context.SS).PathString());
                    const auto parent = TPath::Init(context.SS->ShardInfos.at(shard.Idx).PathId, context.SS).Parent();
                    body.SetCdcTopic(parent.IsCdcStream());
                    body.SetAsyncReplication(parent.IsCdcStream()
                        && parent.Base()->UserAttrs->Attrs.contains("__async_replication"));
                    context.OnComplete.BindMsgToPipe(Id, TTabletId(tablet), shard.Idx, event.Release());
                }
            }
            return PendingShards.empty() ? Change(TTxState::Propose, context) : false;
        }
        if (tx.State == TTxState::Propose) {
            TSet<TTabletId> tablets;
            for (const auto& shard : tx.Shards) {
                tablets.insert(context.SS->ShardInfos.at(shard.Idx).TabletID);
            }
            // SelectCoordinator uses the parent domain for a database path.
            // Its contents must instead be planned by the participants' domain.
            const auto processingPath = tx.Shards.empty() ? tx.TargetPathId
                : context.SS->ShardInfos.at(tx.Shards.front().Idx).PathId;
            context.OnComplete.ProposeToCoordinator(Id, processingPath, tx.MinStep, tablets);
            return false;
        }
        if (tx.State == TTxState::ProposedWaitParts) {
            FillStatusWindow(context);
            for (const auto tablet : StatusRequests) {
                const auto& shard = tx.Shards[Participants.at(tablet).ShardPosition];
                context.OnComplete.RouteByTablet(Id, TTabletId(tablet));
                if (shard.TabletType == ETabletType::PersQueue) {
                    auto request = MakeHolder<TEvPersQueue::TEvDatabaseReadOnly>();
                    request->Record.SetVersion(mode.GetVersion());
                    request->Record.SetReadOnly(mode.GetReadOnly());
                    request->Record.SetSchemeShardId(context.SS->TabletID());
                    request->Record.SetDomainPathId(tx.TargetPathId.LocalPathId);
                    request->Record.SetDatabasePath(TPath::Init(tx.TargetPathId, context.SS).PathString());
                    request->Record.SetModeTxId(ui64(Id.GetTxId()));
                    context.OnComplete.BindMsgToPipe(Id, TTabletId(tablet), shard.Idx, request.Release());
                } else {
                    auto attach = MakeHolder<TEvDataShard::TEvProposeTransactionAttach>();
                    attach->Record.SetTxId(ui64(Id.GetTxId()));
                    attach->Record.SetTabletId(ui64(tablet));
                    attach->Record.SetDatabaseReadOnlyVersion(mode.GetVersion());
                    context.OnComplete.BindMsgToPipe(Id, TTabletId(tablet), shard.Idx, attach.Release());
                }
            }
            if (!PendingShards.empty()) {
                Retry(context);
                return false;
            }
            if (!mode.GetReadOnly()) {
                return Finish(context, Ydb::StatusIds::SUCCESS);
            }
            return Change(TTxState::WaitReadOnlyDrain, context);
        }
        if (mode.GetReady()) {
            return Finish(context, mode.GetStatus(), mode.GetIssue());
        }
        // The existing recoverable drain worker owns only the post-plan wait.
        // It can no longer install a DataShard mode outside a scheme transaction.
        auto request = MakeHolder<TEvSchemeShard::TEvDatabaseReadOnly>();
        request->Record.SetPathId(tx.TargetPathId.LocalPathId);
        request->Record.SetVersion(mode.GetVersion());
        request->Record.SetReadOnly(mode.GetReadOnly());
        context.OnComplete.Send(context.SS->SelfId(), request.Release());
        Retry(context);
        return false;
    }

    bool HandleReply(TEvDataShard::TEvProposeTransactionResult::TPtr& ev, TOperationContext& context) override {
        const auto& record = ev->Get()->Record;
        if (record.GetTxId() != ui64(Id.GetTxId())) {
            return false;
        }
        if (context.SS->FindTx(Id)->State != TTxState::ConfigureParts) {
            return false;
        }
        if (record.GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::PREPARED) {
            auto& tx = *context.SS->FindTx(Id);
            tx.MinStep = Max(tx.MinStep, TStepId(record.GetMinStep()));
            NIceDb::TNiceDb db(context.GetDB());
            context.SS->PersistTxMinStep(db, Id, tx.MinStep);
            Acknowledge(record.GetOrigin(), TTxState::Propose, context);
        } else {
            return RejectPrepare(record.GetOrigin(), record.ShortDebugString(),
                record.GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::OVERLOADED
                    || record.GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::TRY_LATER,
                context);
        }
        return false;
    }

    bool HandleReply(TEvPersQueue::TEvProposeTransactionResult::TPtr& ev, TOperationContext& context) override {
        const auto& record = ev->Get()->Record;
        if (record.GetTxId() != ui64(Id.GetTxId())) {
            return false;
        }
        if (record.GetStatus() == NKikimrPQ::TEvProposeTransactionResult::PREPARED
            && context.SS->FindTx(Id)->State == TTxState::ConfigureParts) {
            auto& tx = *context.SS->FindTx(Id);
            tx.MinStep = Max(tx.MinStep, TStepId(record.GetMinStep()));
            NIceDb::TNiceDb db(context.GetDB());
            context.SS->PersistTxMinStep(db, Id, tx.MinStep);
            Acknowledge(record.GetOrigin(), TTxState::Propose, context);
        } else if (record.GetStatus() == NKikimrPQ::TEvProposeTransactionResult::COMPLETE
            && (context.SS->FindTx(Id)->State == TTxState::Propose
                || context.SS->FindTx(Id)->State == TTxState::ProposedWaitParts)) {
            Acknowledge(record.GetOrigin(), TTxState::Done, context);
        } else if (context.SS->FindTx(Id)->State == TTxState::ConfigureParts) {
            return RejectPrepare(record.GetOrigin(), record.ShortDebugString(),
                record.GetStatus() == NKikimrPQ::TEvProposeTransactionResult::OVERLOADED, context);
        }
        return false;
    }

    bool HandleReply(TEvPersQueue::TEvDatabaseReadOnlyResult::TPtr& ev, TOperationContext& context) override {
        const auto& result = ev->Get()->Record;
        const auto& tx = *context.SS->FindTx(Id);
        const auto& mode = context.SS->DatabaseReadOnlyStates.at(tx.TargetPathId);
        if (tx.State == TTxState::ProposedWaitParts
            && result.GetTxId() == ui64(Id.GetTxId()) && result.GetVersion() == mode.GetVersion()
            && result.GetReadOnly() == mode.GetReadOnly() && result.GetStatus() == Ydb::StatusIds::SUCCESS
            && result.GetModeApplied())
        {
            Acknowledge(result.GetTabletId(), TTxState::Done, context);
        }
        return false;
    }

    bool HandleReply(TEvDataShard::TEvSchemaChanged::TPtr& ev, TOperationContext& context) override {
        const auto& record = ev->Get()->Record;
        if (record.GetTxId() == ui64(Id.GetTxId())
            && (context.SS->FindTx(Id)->State == TTxState::Propose
                || context.SS->FindTx(Id)->State == TTxState::ProposedWaitParts
                || context.SS->FindTx(Id)->State == TTxState::WaitReadOnlyDrain)) {
            Acknowledge(record.GetOrigin(), TTxState::Done, context);
            context.OnComplete.Send(ev->Get()->GetSource(), new TEvDataShard::TEvSchemaChangedResult(ui64(Id.GetTxId())));
        }
        return false;
    }

    bool HandleReply(TEvDataShard::TEvProposeTransactionAttachResult::TPtr& ev, TOperationContext& context) override {
        const auto& result = ev->Get()->Record;
        const auto& tx = *context.SS->FindTx(Id);
        const auto& mode = context.SS->DatabaseReadOnlyStates.at(tx.TargetPathId);
        if (tx.State == TTxState::ProposedWaitParts && result.GetTxId() == ui64(Id.GetTxId())
            && (result.GetStatus() == NKikimrProto::OK || result.GetStatus() == NKikimrProto::NODATA)
            && result.GetDatabaseReadOnlyAppliedVersion() == mode.GetVersion()
            && tx.PlanStep && result.GetDatabaseReadOnlyAppliedStep() == ui64(tx.PlanStep))
        {
            Acknowledge(result.GetTabletId(), TTxState::Done, context);
        } else if (tx.State == TTxState::Aborting && result.GetTxId() == ui64(Id.GetTxId())
            && result.GetStatus() == NKikimrProto::NODATA
            && result.GetDatabaseReadOnlyCancelledVersion() >= mode.GetVersion())
        {
            Acknowledge(result.GetTabletId(), TTxState::Done, context);
        } else {
            Retry(context); // Wait for SchemaChanged or a matching durable mode proof.
        }
        return false;
    }

    bool HandleReply(TEvPrivate::TEvOperationPlan::TPtr& ev, TOperationContext& context) override {
        auto& tx = *context.SS->FindTx(Id);
        if (tx.State != TTxState::Propose || tx.PlanStep) {
            return false;
        }
        tx.PlanStep = TStepId(ev->Get()->StepId);
        NIceDb::TNiceDb db(context.GetDB());
        context.SS->PersistTxPlanStep(db, Id, tx.PlanStep);
        return Change(TTxState::ProposedWaitParts, context);
    }
};

class TSetDatabaseReadOnly : public TSubOperation {
public:
    using TSubOperation::TSubOperation;
    const char* Name() const override { return "TSetDatabaseReadOnly"; }

    THolder<TProposeResponse> Propose(const TString&, TProposeContext& context) override {
        auto response = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted,
            ui64(OperationId.GetTxId()), context.SS->TabletID());
        const auto& request = Transaction.GetSetDatabaseReadOnly();
        auto path = TPath::Resolve(Transaction.GetWorkingDir(), context.SS).Dive(request.GetName());
        auto fail = [&](NKikimrScheme::EStatus status, const TString& issue) {
            response->SetError(status, issue);
            return std::move(response);
        };
        if (!path.IsResolved() || !context.SS->SubDomains.contains(path.Base()->PathId)
            || path.Base()->Dropped() || !request.HasReadOnly())
        {
            return fail(NKikimrScheme::StatusInvalidParameter, "READ_ONLY requires an existing database root and a boolean value");
        }
        if (path.IsUnderOperation()) {
            return fail(NKikimrScheme::StatusMultipleModifications, "Database root has a pending schema operation");
        }
        if (context.UserToken && !NKikimr::IsAdministrator(AppData(context.Ctx), context.UserToken.Get())) {
            return fail(NKikimrScheme::StatusAccessDenied, "Only cluster administrators can change READ_ONLY");
        }
        TString issue;
        if (!context.SS->CheckApplyIf(Transaction, issue)
            || !context.SS->CheckLocks(path.Base()->PathId, Transaction, issue))
        {
            return fail(NKikimrScheme::StatusPreconditionFailed, issue);
        }
        const auto pathId = path.Base()->PathId;
        auto previous = context.SS->DatabaseReadOnlyStates.find(pathId);
        if (previous != context.SS->DatabaseReadOnlyStates.end()) {
            const auto* pending = context.SS->FindTx(TOperationId(TTxId(previous->second.GetOperationTxId()), 0));
            if (!previous->second.GetReady() || pending
                || context.SS->Publications.contains(TTxId(previous->second.GetOperationTxId()))) {
                return fail(NKikimrScheme::StatusMultipleModifications, "A READ_ONLY transition is already running");
            }
        }
        const auto tenant = context.SS->SubDomains.at(pathId)->GetTenantSchemeShardID();
        if (tenant != InvalidTabletId && tenant != context.SS->SelfTabletId()) {
            return fail(NKikimrScheme::StatusInvalidParameter, "READ_ONLY must execute on the database's serving SchemeShard");
        }
        const auto version = (previous == context.SS->DatabaseReadOnlyStates.end() ? 0 : previous->second.GetVersion()) + 1;
        if (!version) {
            return fail(NKikimrScheme::StatusPreconditionFailed, "READ_ONLY version is exhausted");
        }
        auto guard = context.DbGuard();
        context.MemChanges.GrabDatabaseReadOnlyState(context.SS, pathId);
        auto& mode = context.SS->DatabaseReadOnlyStates[pathId];
        const bool wasReadOnly = mode.GetReadOnly();
        mode.Clear();
        mode.SetPreviousReadOnly(wasReadOnly);
        mode.SetReadOnly(request.GetReadOnly());
        mode.SetVersion(version);
        mode.SetOperationTxId(ui64(OperationId.GetTxId()));
        mode.SetReady(false);
        mode.SetStatus(Ydb::StatusIds::SUCCESS);
        context.MemChanges.GrabNewTxState(context.SS, OperationId);
        auto& tx = context.SS->CreateTx(OperationId, TTxState::TxSetDatabaseReadOnly, pathId);
        tx.State = TTxState::Waiting;
        context.DbChanges.PersistTxState(OperationId);
        context.DbChanges.PersistDatabaseReadOnlyState(pathId);
        SetState(TTxState::Waiting);
        context.OnComplete.ActivateTx(OperationId);
        return response;
    }

    TTxState::ETxState NextState(TTxState::ETxState) const override {
        return TTxState::Invalid;
    }

    void StateDone(TOperationContext& context) override {
        if (GetState() == TTxState::Done) {
            SetState(TTxState::Invalid);
            return;
        }
        const auto* tx = context.SS->FindTx(OperationId);
        SetState(tx ? tx->State : TTxState::Invalid);
        if (tx) {
            context.OnComplete.ActivateTx(OperationId);
        }
    }

    TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state) override {
        if (state == TTxState::Done) {
            return MakeHolder<TDone>(OperationId, TPathElement::EPathState::EPathStateNoChanges);
        }
        if (state == TTxState::Invalid) {
            return nullptr;
        }
        return MakeHolder<TReadOnlyState>(OperationId);
    }
    void AbortPropose(TProposeContext&) override {}
    void AbortUnsafe(TTxId, TOperationContext& context) override {
        context.OnComplete.DoneOperation(OperationId);
    }
};

} // namespace

ISubOperation::TPtr CreateSetDatabaseReadOnly(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TSetDatabaseReadOnly>(id, tx);
}
ISubOperation::TPtr CreateSetDatabaseReadOnly(TOperationId id, TTxState::ETxState state) {
    return MakeSubOperation<TSetDatabaseReadOnly>(id, state);
}

} // namespace NKikimr::NSchemeShard
