#include "node_warden_impl.h"
#include "node_warden_events.h"

#include <ydb/core/blobstorage/syncer/syncer.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

namespace NKikimr::NStorage {

    void TNodeWarden::Handle(NGroupSyncer::TEvRunMirror3dcRepair::TPtr& ev) {
        const NKikimrBlobStorage::TEvRunMirror3dcRepair& request = ev->Get()->Record;
        ui32 groupId = request.GetGroupId();
        ui32 generation = request.GetGeneration();
        auto reply = [&](TActorId recipient, ui64 cookie, ui32 replyGeneration, NKikimrProto::EReplyStatus status) {
            std::unique_ptr<NGroupSyncer::TEvRunMirror3dcRepairResult> result = std::make_unique<NGroupSyncer::TEvRunMirror3dcRepairResult>();
            result->Record.SetGroupId(groupId);
            result->Record.SetGeneration(replyGeneration);
            result->Record.SetStatus(status);
            Send(recipient, result.release(), 0, cookie);
        };
        auto running = RepairSyncers.find(groupId);
        if (request.GetCancel()) {
            if (running != RepairSyncers.end()) {
                const TRepairSyncer& syncer = running->second;
                bool sameRequest = syncer.Requester == ev->Sender && syncer.Cookie == ev->Cookie && syncer.Generation == generation;
                if (sameRequest) {
                    Send(syncer.ActorId, new TEvents::TEvPoisonPill);
                    RepairSyncerGroups.erase(syncer.ActorId);
                    RepairSyncers.erase(running);
                }
            }
            return;
        }
        TIntrusivePtr<TBlobStorageGroupInfo> info = NeedGroupInfo(groupId);
        if (!info || info->GroupGeneration != generation) {
            return reply(ev->Sender, ev->Cookie, generation, NKikimrProto::RACE);
        }
        if (running != RepairSyncers.end()) {
            const TRepairSyncer& syncer = running->second;
            bool sameRequest = syncer.Requester == ev->Sender && syncer.Cookie == ev->Cookie && syncer.Generation == generation;
            if (sameRequest) {
                return;
            }
            Send(syncer.ActorId, new TEvents::TEvPoisonPill);
            reply(syncer.Requester, syncer.Cookie, syncer.Generation, NKikimrProto::RACE);
            RepairSyncerGroups.erase(syncer.ActorId);
            RepairSyncers.erase(running);
        }
        TActorId actor = Register(NGroupSyncer::CreateMirror3dcRepairSyncer(info, SelfId()));
        RepairSyncers.emplace(groupId, TRepairSyncer{generation, actor, ev->Sender, ev->Cookie});
        RepairSyncerGroups.emplace(actor, groupId);
    }

    void TNodeWarden::Handle(NGroupSyncer::TEvMirror3dcRepairScanResult::TPtr& ev) {
        const auto actor = RepairSyncerGroups.find(ev->Sender);
        if (actor == RepairSyncerGroups.end()) {
            return;
        }
        auto running = RepairSyncers.find(actor->second);
        Y_ABORT_UNLESS(running != RepairSyncers.end() && running->second.ActorId == ev->Sender);
        const TRepairSyncer& syncer = running->second;
        std::unique_ptr<NGroupSyncer::TEvRunMirror3dcRepairResult> result = std::make_unique<NGroupSyncer::TEvRunMirror3dcRepairResult>();
        result->Record.SetGroupId(actor->second);
        result->Record.SetGeneration(syncer.Generation);
        result->Record.SetStatus(ev->Get()->Status);
        Send(syncer.Requester, result.release(), 0, syncer.Cookie);
        RepairSyncers.erase(running);
        RepairSyncerGroups.erase(actor);
    }

    TNodeWarden::TBridgeSyncNodeCounters::TBridgeSyncNodeCounters(const ::NMonitoring::TDynamicCounterPtr& root) {
        for (const bool reconcile : {false, true}) {
            const auto mode = root->GetSubgroup("mode", reconcile ? "reconcile" : "sync");
            Modes[reconcile] = {
                .Running = mode->GetCounter("RunningSyncers"),
                .WaitingForConfig = mode->GetCounter("SyncersWaitingForConfig"),
                .NodeActive = mode->GetCounter("SyncNodeActive"),
            };
        }
        AnyNodeActive = root->GetSubgroup("mode", "any")->GetCounter("SyncNodeActive");
        RateLimit = root->GetCounter("SyncRateLimitBytesPerSecond");
    }

    void TNodeWarden::UpdateSyncRateQuoter() {
        const ui64 rate = !SyncRateConfigLimit ? SyncRateControllerLimit
            : !SyncRateControllerLimit ? SyncRateConfigLimit
            : Min(SyncRateConfigLimit, SyncRateControllerLimit);
        SyncRateQuoter->UpdateBytesPerSecond(rate);
        if (BridgeSyncNodeCounters) {
            BridgeSyncNodeCounters->RateLimit->Set(rate);
        }
    }

    void TNodeWarden::UpdateSyncerCounters() {
        if (!BridgeSyncNodeCounters) {
            if (!AppData()->BridgeModeEnabled && WorkingSyncers.empty()) {
                return;
            }
            BridgeSyncNodeCounters.emplace(GetServiceCounters(AppData()->Counters, "bridge|nodewarden"));
            UpdateSyncRateQuoter();
        }
        std::array<ui32, 2> running{}, waiting{};
        for (const auto& syncer : WorkingSyncers) {
            if (syncer.ActorId) {
                ++running[syncer.Reconcile];
            } else if (!syncer.Finished || syncer.BridgeProxyGroupGeneration != syncer.PendingBridgeProxyGroupGeneration) {
                ++waiting[syncer.Reconcile];
            }
        }
        for (const bool reconcile : {false, true}) {
            const auto& mode = BridgeSyncNodeCounters->Modes[reconcile];
            mode.Running->Set(running[reconcile]);
            mode.WaitingForConfig->Set(waiting[reconcile]);
            mode.NodeActive->Set(running[reconcile] != 0);
        }
        BridgeSyncNodeCounters->AnyNodeActive->Set(running[0] || running[1]);
    }

    void TNodeWarden::ApplyWorkingSyncers(const NKikimrBlobStorage::TEvControllerNodeServiceSetUpdate& update) {
        std::set<TWorkingSyncer> toStop = WorkingSyncers;

        for (const auto& item : update.GetSyncers()) {
            using T = std::decay_t<decltype(item)>;
            const auto [it, inserted] = WorkingSyncers.emplace(TWorkingSyncer{
                .BridgeProxyGroupId = TGroupId::FromProto(&item, &T::GetBridgeProxyGroupId),
                .SourceGroupId = TGroupId::FromProto(&item, &T::GetSourceGroupId),
                .TargetGroupId = TGroupId::FromProto(&item, &T::GetTargetGroupId),
                .Reconcile = item.GetReconcile(),
                .Thorough = item.GetThorough(),
                .AssignmentId = item.GetAssignmentId(),
            });
            auto& syncer = const_cast<TWorkingSyncer&>(*it);
            syncer.PendingBridgeProxyGroupGeneration = item.GetBridgeProxyGroupGeneration();
            StartSyncerIfNeeded(syncer);
            toStop.erase(syncer);
        }

        for (const TWorkingSyncer& syncer : toStop) {
            if (syncer.ActorId) {
                YDB_LOG_DEBUG("ApplyWorkingSyncers: stopping",
                    {"marker", "NW65"},
                    {"bridgeProxyGroupId", syncer.BridgeProxyGroupId},
                    {"bridgeProxyGroupGeneration", syncer.BridgeProxyGroupGeneration},
                    {"sourceGroupId", syncer.SourceGroupId},
                    {"targetGroupId", syncer.TargetGroupId},
                    {"reconcile", syncer.Reconcile},
                    {"pendingBridgeProxyGroupGeneration", syncer.PendingBridgeProxyGroupGeneration},
                    {"actorId", syncer.ActorId});
                TActivationContext::Send(IEventHandle::Create(TEvents::TSystem::Poison, 0, syncer.ActorId, {}, nullptr, 0));
            }
            WorkingSyncers.erase(syncer);
        }
        UpdateSyncerCounters();
    }

    bool TNodeWarden::StartSyncerIfNeeded(TWorkingSyncer& syncer) {
        if (syncer.Finished && syncer.AssignmentId &&
                syncer.BridgeProxyGroupGeneration == syncer.PendingBridgeProxyGroupGeneration) {
            // The attempt that is over is not started again with the same group generation, neither by an assignment list
            // made before BSC got its result, nor by the group configuration coming with it (or on its own): the result
            // is reported already, and BSC makes a new attempt if it needs one. BSC drops the result of the generation
            // older than the one it has, and keeps the assignment, so the attempt is run with the newer one.
            return false;
        }

        auto& group = Groups[syncer.BridgeProxyGroupId.GetRawId()];

        const bool stopCurrent = syncer.BridgeProxyGroupGeneration < syncer.PendingBridgeProxyGroupGeneration
            && syncer.ActorId;
        const bool startNew = (stopCurrent || !syncer.ActorId)
            && group.Info
            && group.Info->GroupGeneration == syncer.PendingBridgeProxyGroupGeneration;

        const ui32 prevBridgeProxyGroupGeneration = syncer.BridgeProxyGroupGeneration;
        const TActorId prevActorId = syncer.ActorId;

        if (stopCurrent) {
            // we've got already running syncer, but group generation gets changed, we need to restart it
            TActivationContext::Send(IEventHandle::Create(TEvents::TSystem::Poison, 0, syncer.ActorId, {}, nullptr, 0));
            syncer.ActorId = {};
            ++syncer.NumStop;
        }
        if (startNew) {
            syncer.BridgeProxyGroupGeneration = syncer.PendingBridgeProxyGroupGeneration;
            syncer.SyncerDataStats = std::make_unique<NGroupSyncer::TSyncerDataStats>();
            syncer.ForceProgressReport = true;
            syncer.ActorId = Register(NGroupSyncer::CreateSyncerActor(group.Info, syncer.SourceGroupId, syncer.TargetGroupId,
                syncer.SyncerDataStats, SyncRateQuoter, syncer.Reconcile, syncer.Thorough));
            syncer.Finished = false;
            syncer.ErrorReason.reset();
            ++syncer.NumStart;
        }
        if (stopCurrent || startNew) {
            YDB_LOG_DEBUG("StartSyncerIfNeeded",
                {"marker", "NW64"},
                {"bridgeProxyGroupId", syncer.BridgeProxyGroupId},
                {"prevBridgeProxyGroupGeneration", prevBridgeProxyGroupGeneration},
                {"bridgeProxyGroupGeneration", syncer.BridgeProxyGroupGeneration},
                {"sourceGroupId", syncer.SourceGroupId},
                {"targetGroupId", syncer.TargetGroupId},
                {"reconcile", syncer.Reconcile},
                {"thorough", syncer.Thorough},
                {"pendingBridgeProxyGroupGeneration", syncer.PendingBridgeProxyGroupGeneration},
                {"prevActorId", prevActorId},
                {"actorId", syncer.ActorId},
                {"hasGroupInfo", static_cast<bool>(group.Info)},
                {"groupInfoGeneration", group.Info ? std::make_optional(group.Info->GroupGeneration) : std::nullopt},
                {"stopCurrent", stopCurrent},
                {"startNew", startNew});
        }
        return stopCurrent || startNew;
    }

    void TNodeWarden::Handle(TEvNodeWardenNotifySyncerFinished::TPtr ev) {
        auto& msg = *ev->Get();
        const auto it = std::ranges::find_if(WorkingSyncers, [&](const TWorkingSyncer& syncer) {
            return syncer.ActorId == ev->Sender;
        });
        if (it == WorkingSyncers.end()) {
            return; // completion from a stopped or replaced syncer
        }
        auto& syncer = const_cast<TWorkingSyncer&>(*it);
        Y_DEBUG_ABORT_UNLESS(msg.BridgeProxyGroupGeneration == syncer.BridgeProxyGroupGeneration);

        syncer.Finished = true;
        syncer.ErrorReason = std::move(msg.ErrorReason);
        syncer.LastErrorReason = syncer.ErrorReason;
        syncer.ActorId = {};
        ++(syncer.ErrorReason ? syncer.NumFinishError : syncer.NumFinishOK);
        UpdateSyncerCounters();

        auto notify = std::make_unique<TEvBlobStorage::TEvControllerUpdateSyncerState>();
        FillInWorkingSyncer(&notify->Record, syncer, true);
        SendToController(std::move(notify));
    }

    void TNodeWarden::Handle(TEvNodeWardenStandbyDirty::TPtr ev) {
        auto& msg = *ev->Get();
        StandbyDirty[msg.TargetGroupId] |= msg.Data;
    }

    void TNodeWarden::Handle(TEvNodeWardenRegisterBridgeProxy::TPtr ev) {
        auto& msg = *ev->Get();
        if (msg.Registered) {
            const auto [it, inserted] = BridgeProxies[msg.GroupId].try_emplace(ev->Sender, false);
            if (inserted) {
                // the proxy may have been made with the group configuration older than the one of the seal
                for (auto& [cookie, seal] : StandbySealsInProgress) {
                    if (seal.BridgeProxyGroupId == msg.GroupId) {
                        SendStandbySeal(cookie, seal, ev->Sender);
                    }
                }
            }
            if (msg.SubscribeToReadLayouts && !std::exchange(it->second, true)) {
                SendBridgeReadLayouts(msg.GroupId, true);
            }
        } else {
            if (const auto it = BridgeProxies.find(msg.GroupId); it != BridgeProxies.end()) {
                it->second.erase(ev->Sender);
                if (it->second.empty()) {
                    BridgeProxies.erase(it);
                }
            }
            for (auto& [cookie, seal] : StandbySealsInProgress) {
                seal.ProxiesPending.erase(ev->Sender); // the proxy has reported what it had lost before stopping
            }
        }
        CheckStandbySeals();
    }

    void TNodeWarden::ApplyStandbySeals(const NKikimrBlobStorage::TEvControllerNodeServiceSetUpdate& update) {
        for (const auto& item : update.GetStandbySeals()) {
            using T = std::decay_t<decltype(item)>;
            const auto targetGroupId = TGroupId::FromProto(&item, &T::GetTargetGroupId);
            if (item.GetFlush()) {
                // the seal in progress is flushed, its proxies are asked again
                const auto it = std::ranges::find_if(StandbySealsInProgress, [&](const auto& kv) {
                    return kv.second.TargetGroupId == targetGroupId && kv.second.SealId == item.GetSealId();
                });
                if (it != StandbySealsInProgress.end()) {
                    auto& [cookie, seal] = *it;
                    seal.Flush = true;
                    for (const TActorId& proxyId : seal.ProxiesPending) {
                        Send(proxyId, NActors::NewEvent<TEvNodeWardenStandbySeal>(seal.TargetGroupId, seal.BridgeProxyGroupGeneration,
                            true), IEventHandle::FlagTrackDelivery, cookie);
                    }
                    continue;
                }
            }
            const ui64 cookie = ++LastStandbySealCookie;
            auto& seal = StandbySealsInProgress[cookie] = {
                .BridgeProxyGroupId = TGroupId::FromProto(&item, &T::GetBridgeProxyGroupId),
                .BridgeProxyGroupGeneration = item.GetBridgeProxyGroupGeneration(),
                .TargetGroupId = targetGroupId,
                .SealId = item.GetSealId(),
                .Flush = item.GetFlush(),
            };
            if (const auto it = BridgeProxies.find(seal.BridgeProxyGroupId); it != BridgeProxies.end()) {
                for (const auto& [proxyId, _] : it->second) {
                    SendStandbySeal(cookie, seal, proxyId);
                }
            }
        }
        CheckStandbySeals();
    }

    void TNodeWarden::SendStandbySeal(ui64 cookie, TStandbySealInProgress& seal, TActorId proxyId) {
        if (seal.ProxiesPending.insert(proxyId).second) {
            Send(proxyId, NActors::NewEvent<TEvNodeWardenStandbySeal>(seal.TargetGroupId, seal.BridgeProxyGroupGeneration, seal.Flush),
                IEventHandle::FlagTrackDelivery, cookie);
        }
    }

    void TNodeWarden::Handle(TEvNodeWardenStandbySealed::TPtr ev) {
        OnStandbySealResolved(ev->Cookie, ev->Sender);
    }

    void TNodeWarden::OnStandbySealResolved(ui64 cookie, TActorId proxyId) {
        if (const auto it = StandbySealsInProgress.find(cookie); it != StandbySealsInProgress.end()) {
            it->second.ProxiesPending.erase(proxyId);
            CheckStandbySeals();
        }
    }

    void TNodeWarden::CheckStandbySeals() {
        // Besides the proxies having answered, the one about to register has to: the group has its proxy actor without
        // any bridge proxy registered then (like DS proxy which is getting the configuration of bridged group and starts
        // one). Each proxy answers when it has the group generation sealed.
        bool sealed = false;
        for (auto it = StandbySealsInProgress.begin(); it != StandbySealsInProgress.end(); ) {
            const auto& seal = it->second;
            const auto groupIt = Groups.find(seal.BridgeProxyGroupId.GetRawId());
            const TGroupRecord *group = groupIt != Groups.end() ? &groupIt->second : nullptr;
            const bool decommitted = group && group->Info &&
                group->Info->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::DONE; // no bridge proxy then
            if (seal.ProxiesPending ||
                    (group && group->ProxyId && !decommitted && !BridgeProxies.contains(seal.BridgeProxyGroupId))) {
                ++it;
            } else {
                StandbySealed.emplace_back(seal.TargetGroupId, seal.SealId);
                StandbySealsInProgress.erase(it++);
                sealed = true;
            }
        }
        if (sealed) {
            SendStandbyReports(); // the promotion waits for it
        }
    }

    void TNodeWarden::SendStandbyReports() {
        auto notify = std::make_unique<TEvBlobStorage::TEvControllerUpdateSyncerState>();
        if (FillInStandbyReports(&notify->Record)) {
            SendToController(std::move(notify));
        }
    }

    bool TNodeWarden::FillInStandbyReports(NKikimrBlobStorage::TEvControllerUpdateSyncerState *update) {
        // the marks lost along with the pipe don't matter: BSC takes every standby part for dirty when the node registers;
        // the marks go before the seals, as the proxies have sent them before answering
        const bool res = !StandbyDirty.empty() || !StandbySealed.empty();
        for (const auto& [targetGroupId, data] : std::exchange(StandbyDirty, {})) {
            auto *item = update->AddStandbyDirty();
            targetGroupId.CopyToProto(item, &std::decay_t<decltype(*item)>::SetTargetGroupId);
            if (data) {
                item->SetData(true);
            }
        }
        for (const auto& [targetGroupId, sealId] : std::exchange(StandbySealed, {})) {
            auto *item = update->AddStandbySealed();
            targetGroupId.CopyToProto(item, &std::decay_t<decltype(*item)>::SetTargetGroupId);
            item->SetSealId(sealId);
        }
        return res;
    }

    bool TNodeWarden::FillInWorkingSyncer(NKikimrBlobStorage::TEvControllerUpdateSyncerState *update,
            TWorkingSyncer& syncer, bool forceProgress) {
        auto *item = update->AddSyncers();
        syncer.BridgeProxyGroupId.CopyToProto(item, &std::decay_t<decltype(*item)>::SetBridgeProxyGroupId);
        // Completion and progress belong to the generation actually processed by the actor.
        // A newer assignment can arrive before its group configuration, including across reconnects.
        item->SetBridgeProxyGroupGeneration(syncer.SyncerDataStats
            ? syncer.BridgeProxyGroupGeneration
            : syncer.PendingBridgeProxyGroupGeneration);
        syncer.SourceGroupId.CopyToProto(item, &std::decay_t<decltype(*item)>::SetSourceGroupId);
        syncer.TargetGroupId.CopyToProto(item, &std::decay_t<decltype(*item)>::SetTargetGroupId);
        if (syncer.Finished) {
            item->SetFinished(true);
        }
        if (syncer.Reconcile) {
            item->SetReconcile(true);
        }
        if (syncer.AssignmentId) {
            item->SetAssignmentId(syncer.AssignmentId);
        }
        if (syncer.ErrorReason) {
            item->SetErrorReason(*syncer.ErrorReason);
        }

        if (!syncer.SyncerDataStats) {
            return false; // hasn't started yet (maybe waiting for correct group infos)
        }

        // report syncer progress
        auto& stats = *syncer.SyncerDataStats;
        const bool scanFinished = stats.ScanFinished;
        auto res = false;
        forceProgress |= std::exchange(syncer.ForceProgressReport, false);

#define ISSUE_METRIC(NAME) \
        const ui64 current##NAME = stats.NAME; \
        if (forceProgress || syncer.Reported##NAME != current##NAME) { \
            item->Set##NAME(current##NAME); \
            const_cast<TWorkingSyncer&>(syncer).Reported##NAME = current##NAME; \
            res = true; \
        }

        ISSUE_METRIC(BytesDone)
        ISSUE_METRIC(BytesTotal)
        ISSUE_METRIC(BytesError)
        ISSUE_METRIC(BlobsDone)
        ISSUE_METRIC(BlobsTotal)
        ISSUE_METRIC(BlobsError)
        ISSUE_METRIC(ScannedItems)
        ISSUE_METRIC(BytesToCopy)
        ISSUE_METRIC(BytesCopied)

#undef ISSUE_METRIC

        if (forceProgress || syncer.ReportedScanFinished != scanFinished) {
            item->SetScanFinished(scanFinished);
            syncer.ReportedScanFinished = scanFinished;
            res = true;
        }

        return res;
    }

    void TNodeWarden::NotifySyncersProgress() {
        auto notify = std::make_unique<TEvBlobStorage::TEvControllerUpdateSyncerState>();
        bool doSend = FillInStandbyReports(&notify->Record);
        for (const TWorkingSyncer& syncer : WorkingSyncers) {
            if (FillInWorkingSyncer(&notify->Record, const_cast<TWorkingSyncer&>(syncer), false)) {
                doSend = true;
            } else {
                notify->Record.MutableSyncers()->RemoveLast();
            }
        }
        if (doSend) {
            SendToController(std::move(notify));
        }
    }

} // NKikimr::NStorage
