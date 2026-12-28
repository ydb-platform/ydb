#include "hive_impl.h"
#include "hive_log.h"

#include <ydb/library/actors/core/actor_bootstrapped.h>

#include <library/cpp/json/json_writer.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr::NHive {

class TTxUpdateLastReassign : public TTransactionBase<THive> {
public:
    TTxUpdateLastReassign(TSelf* hive) : TTransactionBase(hive) {}

    bool Execute(TTransactionContext &txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        db.Table<Schema::State>().Key(TSchemeIds::LastReassignStatus).Update<Schema::State::StringValue>(Self->LastReassignStatus);
        return true;
    }

    void Complete(const TActorContext&) override {
    }
};

class TReassignTabletsActor
    : public TActorBootstrapped<TReassignTabletsActor>
    , public ISubActor
{
public:
    const TActorId Source;
    const std::vector<TReassignOperation> Operations;
    std::vector<TReassignOperation>::const_iterator NextReassign;
    ui32 ReassignInFlight = 0;
    const ui32 MaxInFlight;
    std::unique_ptr<IReassignCallback> Callback;
    const TString Description;
    ui64 TabletsDone = 0;
    bool Finished = false;
    THive* Hive;
    const bool ContinueInterrupted = false;
    TEvHive::TEvReassignTablet::TPtr DirectRequest;
    TActorId GroupSelectionPipe;
    std::shared_ptr<THive::TForcedReassignSnapshot> ForcedSnapshot;
    const bool DirectNotifyOnRestart = false;
    THashMap<TTabletId, std::shared_ptr<THive::TForcedReassignSnapshot>> CheckedInFlight;
    THashSet<TTabletId> RestartSubscriptions;

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::HIVE_MON_REQUEST;
    }

    TReassignTabletsActor(std::vector<TReassignOperation> operations, const TActorId& source, ui32 maxInFlight, TString description, std::unique_ptr<IReassignCallback> callback, THive* hive)
        : Source(source)
        , Operations(std::move(operations))
        , NextReassign(Operations.begin())
        , MaxInFlight(maxInFlight)
        , Callback(std::move(callback))
        , Description(std::move(description))
        , Hive(hive)
    {}

    TReassignTabletsActor(std::vector<TReassignOperation> operations, ui32 maxInFlight, THive* hive)
        : Operations(std::move(operations))
        , NextReassign(Operations.begin())
        , MaxInFlight(maxInFlight)
        , Hive(hive)
        , ContinueInterrupted(true)
    {}

    TReassignTabletsActor(TEvHive::TEvReassignTablet::TPtr request, THive* hive,
            std::shared_ptr<THive::TForcedReassignSnapshot> snapshot, bool notifyOnRestart)
        : NextReassign(Operations.begin())
        , MaxInFlight(1)
        , Hive(hive)
        , DirectRequest(std::move(request))
        , ForcedSnapshot(std::move(snapshot))
        , DirectNotifyOnRestart(notifyOnRestart)
    {}

    TString GetLogPrefix() const {
        return Hive->GetLogPrefix();
    }

    void PassAway() override {
        if (!Finished && Source && Callback) {
            if (auto* event = Callback->MakeCancelledEvent(TabletsDone)) {
                Send(Source, event);
            }
        }
        CloseGroupSelectionPipe();
        if (DirectRequest) {
            Hive->DirectForcedReassigns.erase(this);
        } else {
            if (ForcedSnapshot) {
                ForcedSnapshot->Cancelled = true;
            }
            for (const auto& [id, snapshot] : CheckedInFlight) {
                if (snapshot) {
                    snapshot->Cancelled = true;
                }
                if (auto* tablet = Hive->FindTablet(id)) {
                    std::erase(tablet->ActorsToNotifyOnRestart, SelfId());
                }
            }
            for (const auto id : RestartSubscriptions) {
                if (auto* tablet = Hive->FindTablet(id)) {
                    std::erase(tablet->ActorsToNotifyOnRestart, SelfId());
                }
            }
            Hive->ReassignResults.push_back({GetId(), TActivationContext::Now() + TDuration::Minutes(10), GetResult(true)});
            Hive->PruneReassignResults();
            --Hive->ReassignsRunning;
            Hive->RemoveSubActor(this);
        }
        return IActor::PassAway();
    }

    void Cleanup() override {
        PassAway();
    }

    TString GetDescription() const override {
        double progress = 0;
        if (!Operations.empty()) {
            const auto completed = (NextReassign - Operations.begin()) - ReassignInFlight;
            progress = 100.0 * completed / Operations.size();
        }
        return TStringBuilder() << "Reassign(" << Description << "): " << Sprintf("%.2f", progress) << "%";
    }

    TSubActorId GetId() const override {
        return SelfId().LocalId();
    }

    NKikimrReassignTablets::TEvGetResponse GetResult(bool ready = false) const {
        NKikimrReassignTablets::TEvGetResponse result;
        result.SetStatus(Ydb::StatusIds::SUCCESS);
        result.SetReady(ready);
        result.SetCancelled(ready && !Finished);
        result.SetSelectedTablets(Operations.size());
        result.SetCompletedTablets(TabletsDone);
        return result;
    }

    void CheckCompletion() {
        if (ReassignInFlight == 0 && NextReassign == Operations.end()) {
            Finished = true;
            if (Source) {
                Send(Source, Callback->MakeEvent(TabletsDone));
            }
            Hive->LastReassignStatus = TStringBuilder() << "Last actor reassign: " << Description << " at " << TActivationContext::Now();
            Hive->Execute(new TTxUpdateLastReassign(Hive));
            return PassAway();
        }
    }

    bool CanReassignNextTablet() const {
        return !GroupSelectionPipe && ReassignInFlight < MaxInFlight && NextReassign != Operations.end();
    }

    void CancelForcedReassign(TLeaderTabletInfo& tablet, TSideEffects& sideEffects) {
        if (CheckedInFlight.contains(tablet.Id) && std::erase(tablet.ActorsToNotifyOnRestart, SelfId())) {
            sideEffects.Send(SelfId(), new TEvPrivate::TEvRestartCancelled(tablet.GetFullTabletId(), true));
        }
    }

    void ValidateQueuedReassign(TLeaderTabletInfo& tablet, const std::shared_ptr<THive::TForcedReassignSnapshot>& snapshot) {
        // Subscribe to the restart only after the checked update changes storage.
        std::erase(tablet.ActorsToNotifyOnRestart, SelfId());
        RestartSubscriptions.erase(tablet.Id);
        CheckedInFlight.emplace(tablet.Id, snapshot);
    }

    void CloseGroupSelectionPipe() {
        if (const auto pipe = std::exchange(GroupSelectionPipe, {})) {
            NTabletPipe::CloseClient(SelfId(), pipe);
        }
    }

    void CollectForcedTargets(TTabletId tabletId, const auto& channels, const auto& groups, THashSet<TString>& pools) {
        const auto* tablet = Hive->FindTablet(tabletId);
        if (!tablet) {
            return;
        }
        for (ui32 channel : channels) {
            if (channel < tablet->GetChannelCount()) {
                pools.insert(tablet->GetChannelStoragePoolName(channel));
            }
        }
        for (ui32 group : groups) {
            ForcedSnapshot->Groups.try_emplace(group);
        }
    }

    void StartReassigns() {
        CloseGroupSelectionPipe();
        if (DirectRequest) {
            if (!ForcedSnapshot->Cancelled) {
                Hive->EnqueueForcedReassign({
                    ForcedSnapshot, std::move(DirectRequest->Get()->Record), DirectRequest->Sender, DirectNotifyOnRestart,
                });
            }
            return PassAway();
        }
        ReassignNextTablet();
        return CheckCompletion();
    }

    bool SelectForcedGroups() {
        THashSet<TString> pools;
        if (DirectRequest) {
            const auto& request = DirectRequest->Get()->Record;
            CollectForcedTargets(request.GetTabletID(), request.GetChannels(), request.GetForcedGroupIDs(), pools);
        } else {
            for (auto it = NextReassign; it != Operations.end(); ++it) {
                const auto& operation = *it;
                CollectForcedTargets(operation.TabletId, operation.TabletChannels, operation.ForcedGroups, pools);
            }
        }
        if (pools.empty()) {
            return false;
        }

        auto request = MakeHolder<TEvBlobStorage::TEvControllerSelectGroups>();
        request->Record.SetReturnAllMatchingGroups(true);
        for (const auto& pool : pools) {
            request->Record.AddGroupParameters()->MutableStoragePoolSpecifier()->SetName(pool);
        }
        NTabletPipe::TClientConfig config;
        config.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        GroupSelectionPipe = Register(NTabletPipe::CreateClient(SelfId(), MakeBSControllerID(), config));
        NTabletPipe::SendData(SelfId(), GroupSelectionPipe, request.Release());
        return true;
    }

    void Handle(TEvBlobStorage::TEvControllerSelectGroupsResult::TPtr& ev) {
        if (!GroupSelectionPipe) {
            return;
        }
        auto& result = ev->Get()->Record;
        if (result.GetStatus() == NKikimrProto::OK) {
            ForcedSnapshot->StoragePoolRefreshRevision = Hive->StoragePoolRefreshRevision;
            for (auto& match : *result.MutableMatchingGroups()) {
                for (auto& group : *match.MutableGroups()) {
                    if (auto it = ForcedSnapshot->Groups.find(group.GetGroupID()); it != ForcedSnapshot->Groups.end()
                            && !it->second.HasGroupID()) {
                        it->second.Swap(&group);
                    }
                }
            }
        }
        StartReassigns();
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
        if (ev->Get()->ClientId == GroupSelectionPipe && ev->Get()->Status != NKikimrProto::OK) {
            StartReassigns();
        }
    }

    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
        if (ev->Get()->ClientId == GroupSelectionPipe) {
            StartReassigns();
        }
    }

    bool ContinueReassign(TLeaderTabletInfo& tablet) {
        TSideEffects sideEffects;
        sideEffects.Reset(SelfId());
        switch (tablet.State) {
            case ETabletState::BlockStorage: {
                tablet.InitiateBlockStorage(sideEffects);
                break;
            }
            case ETabletState::GroupAssignment: {
                tablet.InitiateAssignTabletGroups();
                break;
            }
            default: {
                YDB_LOG_DEBUG("Reassign: tablet is not in the middle of a reassign, skipping it",
                    {"logPrefix", GetLogPrefix()},
                    {"tabletId", tablet.Id},
                    {"state", ETabletStateName(tablet.State)});
                return false;
            }
        }
        sideEffects.Complete(TActivationContext::AsActorContext(), Hive->Requests);
        return true;
    }

    void ReassignNextTablet() {
        while (CanReassignNextTablet()) {
            auto operation = *NextReassign;
            TTabletId tabletId = operation.TabletId;
            TLeaderTabletInfo* tablet = Hive->FindTablet(tabletId);
            // A tablet can become ineligible while waiting for an inflight slot.
            if (tablet && !tablet->CanParticipateInReassign()) {
                ++NextReassign;
                continue;
            }
            // A queued tablet may have moved since the initial selection.
            if (tablet && !operation.FilterChannels(*tablet->TabletStorageInfo)) {
                ++NextReassign;
                continue;
            }
            if (tablet && !ForcedSnapshot && !operation.ForcedGroups.empty()) {
                if (Hive->HasBackupPile()) {
                    if (ReassignInFlight != 0) {
                        return;
                    }
                    ForcedSnapshot = std::make_shared<THive::TForcedReassignSnapshot>();
                    if (SelectForcedGroups()) {
                        return;
                    }
                } else if (tablet->NodeFilter.BackupPileId) {
                    ++NextReassign;
                    continue;
                }
            }
            ++NextReassign;
            if (tablet == nullptr) {
                continue;
            }
            if (ForcedSnapshot) {
                CheckedInFlight.try_emplace(tabletId);
                ++ReassignInFlight;
                Hive->EnqueueForcedReassign({
                    ForcedSnapshot, operation.ToRecord(), SelfId(), true,
                });
                continue;
            }
            tablet->ActorsToNotifyOnRestart.push_back(SelfId());
            if (ContinueInterrupted) {
                if (!ContinueReassign(*tablet)) {
                    std::erase(tablet->ActorsToNotifyOnRestart, SelfId());
                    continue;
                }
            } else {
                Send(Hive->SelfId(), operation.ToEvent());
            }
            RestartSubscriptions.insert(tabletId);
            ++ReassignInFlight;
        }
    }

    void Handle(TEvPrivate::TEvRestartComplete::TPtr& ev) {
        const bool checked = CheckedInFlight.erase(ev->Get()->TabletId.first) != 0;
        if (ForcedSnapshot && !checked) {
            return;
        }
        RestartSubscriptions.erase(ev->Get()->TabletId.first);
        --ReassignInFlight;
        if (ev->Get()->Status != TEvPrivate::TEvRestartComplete::TabletDeleted) {
            ++TabletsDone;
        }
        ReassignNextTablet();
        return CheckCompletion();
    }

    void Handle(TEvPrivate::TEvRestartCancelled::TPtr& ev) {
        const auto& message = *ev->Get();
        if (!message.CheckedBatch) {
            auto* tablet = Hive->FindTablet(message.TabletId);
            if (!tablet || !std::erase(tablet->ActorsToNotifyOnRestart, SelfId())) {
                return;
            }
        }
        const bool checked = CheckedInFlight.erase(message.TabletId.first) != 0;
        if ((ForcedSnapshot || message.CheckedBatch) && !checked) {
            return;
        }
        RestartSubscriptions.erase(message.TabletId.first);
        --ReassignInFlight;
        ReassignNextTablet();
        return CheckCompletion();
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
        if (DirectRequest) {
            if (ForcedSnapshot->Cancelled) {
                return PassAway();
            }
            if (Hive->HasBackupPile() && SelectForcedGroups()) {
                return;
            }
        } else {
            ++Hive->ReassignsRunning;
            Hive->TabletCounters->Cumulative()[NHive::COUNTER_REASSIGN_EXECUTED].Increment(1);
        }
        StartReassigns();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TSystem::PoisonPill, PassAway);
            hFunc(TEvPrivate::TEvRestartComplete, Handle);
            hFunc(TEvPrivate::TEvRestartCancelled, Handle);
            hFunc(TEvBlobStorage::TEvControllerSelectGroupsResult, Handle);
            hFunc(TEvTabletPipe::TEvClientConnected, Handle);
            hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
        }
    }
};

bool THive::RequiresForcedReassignValidation(const TLeaderTabletInfo& tablet) const {
    return tablet.NodeFilter.BackupPileId || HasBackupPile();
}

void THive::StartForcedReassign(TLeaderTabletInfo& tablet, TEvHive::TEvReassignTablet::TPtr& ev) {
    auto snapshot = std::make_shared<TForcedReassignSnapshot>();
    bool notifyOnRestart = false;
    const auto& waiters = tablet.ActorsToNotifyOnRestart;
    if (std::ranges::find(waiters, ev->Sender) != waiters.end()) {
        const auto it = std::ranges::find(SubActors, ev->Sender.LocalId(), &ISubActor::GetId);
        if (it != SubActors.end()) {
            if (auto* reassign = dynamic_cast<TReassignTabletsActor*>(*it); reassign && reassign->SelfId() == ev->Sender) {
                reassign->ValidateQueuedReassign(tablet, snapshot);
                notifyOnRestart = true;
            }
        }
    }
    auto* actor = new TReassignTabletsActor(std::move(ev), this, std::move(snapshot), notifyOnRestart);
    DirectForcedReassigns.insert(actor);
    RegisterWithSameMailbox(actor);
}

void THive::CancelForcedReassigns(TLeaderTabletInfo& tablet, TSideEffects& sideEffects) {
    if (!tablet.ActorsToNotifyOnRestart.empty()) {
        for (auto* subActor : SubActors) {
            if (auto* reassign = dynamic_cast<TReassignTabletsActor*>(subActor)) {
                reassign->CancelForcedReassign(tablet, sideEffects);
            }
        }
    }
}

TSubActorId THive::StartReassignActor(std::vector<TReassignOperation> operations, const TActorId& source, ui32 maxInFlight, TString description, std::unique_ptr<IReassignCallback> callback) {
    auto* actor = new TReassignTabletsActor(std::move(operations), source, maxInFlight, std::move(description), std::move(callback), this);
    SubActors.emplace_back(actor);
    return RegisterWithSameMailbox(actor).LocalId();
}

void THive::Handle(TEvReassignTablets::TEvCancelRequest::TPtr& ev) {
    const auto& request = ev->Get()->Record;
    auto reply = std::make_unique<TEvReassignTablets::TEvCancelResponse>();
    reply->Record.SetStatus(Ydb::StatusIds::NOT_FOUND);
    if (request.GetHiveGeneration() == HiveGeneration) {
        reply->Record.SetStatus(GetReassignTabletsResult(request.GetReassignId()).GetStatus());
        for (auto* subActor : SubActors) {
            if (subActor->GetId() != request.GetReassignId()) {
                continue;
            }
            if (auto* reassign = dynamic_cast<TReassignTabletsActor*>(subActor)) {
                reassign->Cleanup();
                reply->Record.SetStatus(Ydb::StatusIds::SUCCESS);
                YDB_LOG_INFO("Hive API: reassign stopped",
                    {"logPrefix", GetLogPrefix()},
                    {"user", request.GetUserSID()},
                    {"reassignId", request.GetReassignId()});
            }
            break;
        }
    }
    Send(ev->Sender, reply.release(), 0, ev->Cookie);
}

void THive::PruneReassignResults() {
    const auto now = TActivationContext::Now();
    while (!ReassignResults.empty() && (ReassignResults.front().ExpiresAt <= now || ReassignResults.size() > 1024)) {
        ReassignResults.pop_front();
    }
}

NKikimrReassignTablets::TEvGetResponse THive::GetReassignTabletsResult(TSubActorId id) {
    PruneReassignResults();
    for (auto* subActor : SubActors) {
        if (subActor->GetId() == id) {
            if (auto* reassign = dynamic_cast<TReassignTabletsActor*>(subActor)) {
                return reassign->GetResult();
            }
        }
    }
    for (const auto& result : ReassignResults) {
        if (result.Id == id) {
            return result.Record;
        }
    }
    NKikimrReassignTablets::TEvGetResponse result;
    result.SetStatus(Ydb::StatusIds::NOT_FOUND);
    return result;
}

void THive::Handle(TEvReassignTablets::TEvGetRequest::TPtr& ev) {
    const auto& request = ev->Get()->Record;
    auto reply = std::make_unique<TEvReassignTablets::TEvGetResponse>();
    reply->Record.SetStatus(Ydb::StatusIds::NOT_FOUND);
    if (request.GetHiveGeneration() == HiveGeneration) {
        reply->Record = GetReassignTabletsResult(request.GetReassignId());
    }
    Send(ev->Sender, reply.release(), 0, ev->Cookie);
}

void THive::ContinueInterruptedReassigns(std::vector<TReassignOperation> operations) {
    const ui32 maxInFlight = std::max<ui32>(1, CurrentConfig.GetReassignRecoveryInflight());
    auto* actor = new TReassignTabletsActor(std::move(operations), maxInFlight, this);
    SubActors.emplace_back(actor);
    RegisterWithSameMailbox(actor);
}

} // NKikimr::NHive
