#include "dsproxy_impl.h"
#include "dsproxy_monactor.h"

#include <ydb/core/blobstorage/bridge/proxy/bridge_proxy.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::BS_PROXY

namespace NKikimr {

    void TBlobStorageGroupProxy::Handle5min(TAutoPtr<IEventHandle> ev) {
        if (ev->Cookie == Cookie5min) {
            if (CurrentStateFunc() == &TBlobStorageGroupProxy::StateEstablishingSessionsTimeout) {
                Y_ABORT_UNLESS(!InEstablishingSessionsTimeout5min);
                ++*NodeMon->EstablishingSessionsTimeout5min;
                InEstablishingSessionsTimeout5min = true;
            } else if (CurrentStateFunc() == &TBlobStorageGroupProxy::StateUnconfiguredTimeout) {
                Y_ABORT_UNLESS(!InUnconfiguredTimeout5min);
                ++*NodeMon->UnconfiguredTimeout5min;
                InUnconfiguredTimeout5min = true;
            }
        }
    }

    void TBlobStorageGroupProxy::ClearTimeoutCounters() {
        *NodeMon->EstablishingSessionsTimeout -= std::exchange(InEstablishingSessionsTimeout, false);
        *NodeMon->EstablishingSessionsTimeout5min -= std::exchange(InEstablishingSessionsTimeout5min, false);
        *NodeMon->UnconfiguredTimeout -= std::exchange(InUnconfiguredTimeout, false);
        *NodeMon->UnconfiguredTimeout5min -= std::exchange(InUnconfiguredTimeout5min, false);
    }

    void TBlobStorageGroupProxy::SetStateEstablishingSessions() {
        YDB_LOG_INFO("SetStateEstablishingSessions",
            {"group", GroupId},
            {"marker", "DSP03"});
        EstablishingSessionStartTime = TActivationContext::Now();
        ConfigureQueryTimeoutEv = nullptr;
        ClearTimeoutCounters();
        EstablishingSessionsStateTs = TActivationContext::Monotonic();
        EstablishingSessionsTimeoutEv = new TEvEstablishingSessionTimeout();
        Become(&TThis::StateEstablishingSessions, ProxyEstablishSessionsTimeout, EstablishingSessionsTimeoutEv);
        SwitchToWorkWhenGoodToGo();
    }

    void TBlobStorageGroupProxy::SetStateEstablishingSessionsTimeout() {
        YDB_LOG_INFO("SetStateEstablishingSessionsTimeout",
            {"group", GroupId},
            {"marker", "DSP09"});
        EstablishingSessionStartTime = TInstant::Zero();
        EstablishingSessionsPutMuteChecker.Unmute();
        EstablishingSessionsTimeoutEv = nullptr;
        ConfigureQueryTimeoutEv = nullptr;
        ClearTimeoutCounters();
        Become(&TThis::StateEstablishingSessionsTimeout);
        ++*NodeMon->EstablishingSessionsTimeout;
        InEstablishingSessionsTimeout = true;
        TActivationContext::Schedule(TDuration::Minutes(5), new IEventHandle(Ev5min, 0, SelfId(), {}, nullptr, ++Cookie5min));
        ProcessInitQueue();
    }

    void TBlobStorageGroupProxy::SetStateUnconfigured() {
        YDB_LOG_INFO("SetStateUnconfigured",
            {"group", GroupId},
            {"marker", "DSP07"});
        ErrorDescription = "StateUnconfigured (DSPE9).";
        EstablishingSessionsTimeoutEv = nullptr;
        ClearTimeoutCounters();
        UnconfiguredStateTs = TActivationContext::Monotonic();
        ConfigureQueryTimeoutEv = new TEvConfigureQueryTimeout();
        Become(&TThis::StateUnconfigured, ProxyConfigurationTimeout, ConfigureQueryTimeoutEv);
    }

    void TBlobStorageGroupProxy::SetStateUnconfiguredTimeout() {
        YDB_LOG_INFO("SetStateUnconfiguredTimeout",
            {"group", GroupId},
            {"marker", "DSP14"});
        EstablishingSessionsTimeoutEv = nullptr;
        ConfigureQueryTimeoutEv = nullptr;
        ClearTimeoutCounters();
        Become(&TThis::StateUnconfiguredTimeout);
        ++*NodeMon->UnconfiguredTimeout;
        InUnconfiguredTimeout = true;
        TActivationContext::Schedule(TDuration::Minutes(5), new IEventHandle(Ev5min, 0, SelfId(), {}, nullptr, ++Cookie5min));
        ProcessInitQueue();
    }

    void TBlobStorageGroupProxy::SetStateWork() {
        YDB_LOG_INFO("SetStateWork",
            {"group", GroupId},
            {"marker", "DSP15"});
        EstablishingSessionsTimeoutEv = nullptr;
        ConfigureQueryTimeoutEv = nullptr;
        ClearTimeoutCounters();
        Become(&TThis::StateWork);
        ProcessInitQueue();
    }

    void TBlobStorageGroupProxy::Handle(TEvBlobStorage::TEvConfigureProxy::TPtr ev) {
        auto *msg = ev->Get();
        if (const auto& info = msg->Info; info && info->IsInlinePileView()) {
            // this is the view of the inline pile and it comes from the bridge proxy put in front of us
            InlinePileBridgeProxyId = ev->Sender;
        } else if (info && !info->IsBridged()) {
            // the group is an ordinary one again (the bridged cluster has been rolled back), the bridge proxy in front of
            // us passes the requests through, and the ones without forced generation are served here
            InlinePileBridgeProxyId = {};
        }
        ApplyGroupInfo(std::move(msg->Info), std::move(msg->NodeLayoutInfo), std::move(msg->StoragePoolCounters));
        if (InlinePileBridgeProxyId && !InitQueue.empty()) {
            // requests queued while we had no configuration (node warden had started us before the group info came) are
            // sent to the group's service id again right away rather than when sessions to the inline pile get
            // established, which may never happen while the pile is out; the requests of the bridge proxy stay in the
            // queue
            ProcessInitQueue();
        }
    }

    void TBlobStorageGroupProxy::ApplyGroupInfo(TIntrusivePtr<TBlobStorageGroupInfo>&& info,
            TNodeLayoutInfoPtr nodeLayoutInfo, TIntrusivePtr<TStoragePoolCounters>&& counters) {
        if (info && info->BlobDepotId.value_or(0) && info->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::DONE) {
            // decommission is over, the group has no physical part and the BlobDepot agent in front of us serves it, so we
            // are going to be stopped; requests queued before we got any configuration (that is before node warden put
            // the agent in place) belong to the agent
            const TActorId serviceId = MakeBlobStorageProxyID(info->GroupID);
            UnconfiguredBufferSize = 0;
            for (std::unique_ptr<IEventHandle>& ev : std::exchange(InitQueue, {})) {
                TActivationContext::Send(IEventHandle::Forward(std::move(ev), serviceId).release());
            }
            return;
        }
        if (info && info->IsInlinePile()) {
            // node warden puts bridge proxy in front of this one for inline pile and feeds us with the pile view only;
            // morphing into forwarder would make bridge proxy loop requests to itself
            Y_DEBUG_ABORT("inline pile group info delivered to DS proxy GroupId# %" PRIu32, info->GroupID.GetRawId());
            info = info->MakeInlinePileView();
        }
        if (info && info->IsBridged()) {
            const TActorId serviceId = MakeBlobStorageProxyID(info->GroupID);
            // when the group is being decommitted, node warden has put BlobDepot agent in front of us and the service id
            // belongs to the agent; the bridge proxy has to serve agent's requests only then
            const bool behindAgent = info->BlobDepotId.value_or(0);
            BridgeProxyId = RegisterWithSameMailbox(CreateBridgeProxyActor(std::move(info)));
            if (!behindAgent) {
                TActivationContext::ActorSystem()->RegisterLocalService(serviceId, BridgeProxyId);
            }
            Become(&TThis::StateForward);
            ProcessInitQueue();
            return;
        }

        if (counters) {
            StoragePoolCounters = std::move(counters);
        }
        if (info && !info->HasSubgroupQuorumChecker()) {
            ErrorDescription = TStringBuilder() << "Unsupported mirror-3-dc subgroup configuration for group "
                << GroupId << " generation " << info->GroupGeneration;
            YDB_LOG_ERROR("Invalid group configuration", {"group", GroupId}, {"reason", ErrorDescription});
            Info.Reset();
            if (MonActor) {
                Send(MonActor, new TEvBlobStorage::TEvConfigureProxy(nullptr, nullptr));
            }
            EstablishingSessionsTimeoutEv = nullptr;
            ConfigureQueryTimeoutEv = nullptr;
            ClearTimeoutCounters();
            Become(&TThis::StateError);
            ProcessInitQueue();
            return;
        }

        auto prevInfo = std::exchange(Info, std::move(info));
        IsBlobDepotProxy = IsBlobDepotProxy || (Info && Info->BlobDepotId);
        if (IsBlobDepotProxy && IsDormant) {
            SetDormant(false);
            ScheduleDeadlineCheck();
        }
        if (Info) {
            if (Topology) {
                Y_DEBUG_ABORT_UNLESS(Topology->EqualityCheck(Info->GetTopology()));
            } else {
                Topology = Info->PickTopology();
            }
        }
        NodeLayoutInfo = std::move(nodeLayoutInfo);

        if (prevInfo && Info && prevInfo->GroupGeneration == Info->GroupGeneration) {
            return; // group did not actually change
        }

        Send(MonActor, new TEvBlobStorage::TEvConfigureProxy(Info, nullptr));
        if (Info) {
            auto printOptional = [&](const auto& val) -> TString {
                using T = std::decay_t<decltype(*val)>;
                if (!val) {
                    return "<nullopt>";
                } else {
                    if constexpr(std::is_same_v<T, ui64>) {
                        return IntToString<10>(*val);
                    }
                    if constexpr(std::is_same_v<T, TBlobStorageGroupInfo::EEncryptionMode>) {
                        return TBlobStorageGroupInfo::PrintEncryptionMode(*val);
                    }
                    if constexpr(std::is_same_v<T, TBlobStorageGroupInfo::ELifeCyclePhase>) {
                        return TBlobStorageGroupInfo::PrintLifeCyclePhase(*val);
                    }
                    // we don't want to print CypherKey value!
                    return "<value>";
                }
            };

            const bool wasInitial = LifeCyclePhase == TBlobStorageGroupInfo::ELCP_INITIAL;

            Y_VERIFY_S(!EncryptionMode || *EncryptionMode == Info->GetEncryptionMode(),
                    "EncryptionMode# " << printOptional(EncryptionMode) << " Info# " << Info->ToString());
            Y_VERIFY_S(!LifeCyclePhase || *LifeCyclePhase == Info->GetLifeCyclePhase() || wasInitial,
                    "LifeCyclePhase# " << printOptional(LifeCyclePhase) << " Info# " << Info->ToString());
            Y_VERIFY_S(!GroupKeyNonce || *GroupKeyNonce == Info->GetGroupKeyNonce() || wasInitial,
                    "GroupKeyNonce# " << printOptional(GroupKeyNonce) << " Info# " << Info->ToString());
            Y_VERIFY_S(!CypherKey || *CypherKey == *Info->GetCypherKey() || wasInitial,
                    "CypherKey# " << printOptional(CypherKey) << " Info# " << Info->ToString());
            EncryptionMode = Info->GetEncryptionMode();
            LifeCyclePhase = Info->GetLifeCyclePhase();
            GroupKeyNonce = Info->GetGroupKeyNonce();
            CypherKey = *Info->GetCypherKey();
        }
        IsLimitedKeyless = false;
        if (Info && Info->GetEncryptionMode() != TBlobStorageGroupInfo::EEM_NONE) {
            switch (Info->GetLifeCyclePhase()) {
                case TBlobStorageGroupInfo::ELCP_IN_USE:
                    Y_VERIFY_S(Info->GetCypherKey()->GetIsKeySet(), "CypherKey must be set for Group# " << GroupId
                        << " ActorId# " << SelfId() << " EncryptionMode# " << Info->GetEncryptionMode());
                    break;

                case TBlobStorageGroupInfo::ELCP_PROPOSE:
                    Y_VERIFY_DEBUG_S(false, "incorrect LifeCyclePhase# " << Info->GetLifeCyclePhase());
                    [[fallthrough]];
                case TBlobStorageGroupInfo::ELCP_INITIAL:
                case TBlobStorageGroupInfo::ELCP_IN_TRANSITION:
                case TBlobStorageGroupInfo::ELCP_KEY_CRC_ERROR:
                case TBlobStorageGroupInfo::ELCP_KEY_VERSION_ERROR:
                case TBlobStorageGroupInfo::ELCP_KEY_ID_ERROR:
                case TBlobStorageGroupInfo::ELCP_KEY_NOT_LOADED:
                    IsLimitedKeyless = true;
                    break;
            }
        }
        YDB_LOG_INFO("TEvConfigureProxy received",
            {"group", GroupId},
            {"groupGeneration", (Info ? ToString(Info->GroupGeneration) : "<none>")},
            {"isLimitedKeyless", (IsLimitedKeyless ? "true" : "false")},
            {"marker", "DSP02"});
        if (Info) { // if the new group has arrived
            if (Sessions) { // queues are already created
                for (size_t i = 0; i < Sessions->GroupQueues->DisksByOrderNumber.size(); ++i) {
                    const auto& disk = *Sessions->GroupQueues->DisksByOrderNumber[i];
                    disk.Queues.ForEachQueue([&](const auto& queue) {
                        Send(queue.ActorId, new TEvVGenerationChange(Info->GetVDiskId(i), Info));
                    });
                }
            } else { // this is the first time configuration arrives -- no queues are created yet
                EnsureMonitoring(false);
                Sessions = MakeIntrusive<TGroupSessions>(Info, BSProxyCtx, MonActor, SelfId(),
                        UseActorSystemTimeInBSQueue);
                NumUnconnectedDisks = Sessions->GetNumUnconnectedDisks();
                NodeMon->IncNumUnconnected(NumUnconnectedDisks);
            }
            if (Info->GetPoolMinHugeBlobInBytes()) {
                Sessions->EnablePerPoolHugeBlobSize();
            }
            SetStateEstablishingSessions();
        } else { // configuration has been reset, we have to request it via NodeWarden
            UnconfiguredStateReason = prevInfo
                    ? EUnconfiguredStateReason::GenerationChanged
                    : EUnconfiguredStateReason::UnknownGroup;
            SetStateUnconfigured();
        }
    }

    void TBlobStorageGroupProxy::WakeupUnconfigured(TEvConfigureQueryTimeout::TPtr ev) {
        if (ev && ev->Get() != ConfigureQueryTimeoutEv) {
            return;
        }

        TString details = TStringBuilder() << " GroupId# " << GroupId
                << " UnconfiguredStateTs# " << UnconfiguredStateTs
                << " UnconfiguredStateReason# " << UnconfiguredStateReasonStr(UnconfiguredStateReason);

        YDB_LOG_ERROR("Unconfigured Wakeup TIMEOUT",
            {"details", details},
            {"marker", "DSP05"});

        ErrorDescription = "Configuration timeout occured (DSPE1). " + details;
        EstablishingSessionsPutMuteChecker.Unmute();
        SetStateUnconfiguredTimeout();
    }

    void TBlobStorageGroupProxy::SwitchToWorkWhenGoodToGo() {
        Y_ABORT_UNLESS(Sessions);
        if (Sessions->GoodToGo(*Info, ForceWaitAllDrives)) {
            YDB_LOG_INFO("-> StateWork",
                {"group", GroupId},
                {"marker", "DSP11"});
            ErrorDescription = "StateWork (DSPE3).";
            EstablishingSessionStartTime = TInstant::Zero();
            EstablishingSessionsPutMuteChecker.Unmute();
            ErrorStateMuteChecker.Unmute();
            SetStateWork();
            ScheduleUpdateGroupStat();
        }
    }

    void TBlobStorageGroupProxy::WakeupEstablishingSessions(TEvEstablishingSessionTimeout::TPtr ev) {
        if (ev && ev->Get() != EstablishingSessionsTimeoutEv) {
            return;
        }
        TString details = TStringBuilder() << " GroupId# " << GroupId
                << " EstablishingSessionsStateTs# " << EstablishingSessionsStateTs
                << " NumUnconnectedDisks# " << NumUnconnectedDisks;
        YDB_LOG_ERROR("StateEstablishingSessions Wakeup TIMEOUT",
            {"details", details},
            {"marker", "DSP12"});
        ErrorDescription = "Timeout while establishing sessions (DSPE4). " + details;
        SetStateEstablishingSessionsTimeout();
    }

    void TBlobStorageGroupProxy::Handle(TEvProxyQueueState::TPtr& ev) {
        TInstant now = TActivationContext::Now();
        TDuration establishingSessionsDuration = now - EstablishingSessionStartTime;
        YDB_LOG_DEBUG("Handle",
            {"group", GroupId},
            {"TEvProxyQueueState", ev->Get()->ToString()},
            {"duration", establishingSessionsDuration},
            {"marker", "DSP04"});
        Y_ABORT_UNLESS(Sessions);
        auto *msg = ev->Get();
        Y_ABORT_UNLESS(Topology);
        Sessions->QueueConnectUpdate(Topology->GetOrderNumber(msg->VDiskId), *msg, *Topology);
        MinHugeBlobInBytes = Sessions->GetMinHugeBlobInBytes();
        if (msg->IsConnected && (CurrentStateFunc() == &TThis::StateEstablishingSessions ||
                CurrentStateFunc() == &TThis::StateEstablishingSessionsTimeout)) {
            SwitchToWorkWhenGoodToGo();
        } else if (!msg->IsConnected && CurrentStateFunc() == &TThis::StateWork && !Sessions->GoodToGo(*Info, false)) {
            SetStateEstablishingSessions();
        }

        Y_DEBUG_ABORT_UNLESS(CurrentStateFunc() != &TThis::StateWork || MinHugeBlobInBytes);

        if (const ui32 prev = std::exchange(NumUnconnectedDisks, Sessions->GetNumUnconnectedDisks()); prev != NumUnconnectedDisks) {
            NodeMon->IncNumUnconnected(NumUnconnectedDisks);
            NodeMon->DecNumUnconnected(prev);
        }
    }

    void TBlobStorageGroupProxy::Bootstrap() {
        LastRequestActivity = TActivationContext::Monotonic();
        if (IsEjected) {
            YDB_LOG_NOTICE("Bootstrap -> StateError",
                {"group", GroupId},
                {"hasInvalidGroupId", HasInvalidGroupId()},
                {"marker", "DSP42"});
            if (HasInvalidGroupId()) {
                ErrorDescription = "Created as unconfigured in error state (DSPE11). It happens when the request was sent for an invalid groupID";
                ExtraLogInfo = "The request was sent for an invalid groupID ";
            } else {
                ErrorDescription = "Created as unconfigured in error state (DSPE7). It happens when group isn't present in BSC";
            }
            Become(&TThis::StateError);
        } else {
            StopPutBatchingEvent = static_cast<TEventHandle<TEvStopBatchingPutRequests>*>(
                    new IEventHandle(SelfId(), SelfId(), new TEvStopBatchingPutRequests));
            StopGetBatchingEvent = static_cast<TEventHandle<TEvStopBatchingGetRequests>*>(
                    new IEventHandle(SelfId(), SelfId(), new TEvStopBatchingGetRequests));
            ApplyGroupInfo(std::exchange(Info, {}), std::exchange(NodeLayoutInfo, {}), std::exchange(StoragePoolCounters, {}));
            ScheduleDeadlineCheck();
        }
    }

    void TBlobStorageGroupProxy::PassAway() {
        for (const auto& [actorId, _] : ActiveRequests) {
            TActivationContext::Send(new IEventHandle(TEvents::TSystem::Poison, 0, actorId, {}, nullptr, 0));
        }
        if (Sessions) { // may be null if not properly configured yet
            Sessions->Poison();
        }
        if (MonActor) {
            Send(MonActor, new NActors::TEvents::TEvPoison());
        }

        // Reply error to all messages in the init queue; the ones of the bridge proxy's clients too, as the bridge proxy
        // stopping us may be gone already
        InlinePileBridgeProxyId = {};
        ErrorDescription = "DsProxy got a Poison Pill";
        SetStateEstablishingSessionsTimeout();
        // Batched puts have been counted on receipt and are still waiting for their request actor.
        for (const auto& [handleClass, tactic, reduceInterpileTraffic] : PutBatchedBucketQueue) {
            for (const auto& ev : BatchedPuts[handleClass][tactic][reduceInterpileTraffic].Queue) {
                SendErrorResponse(ev);
            }
        }

        if (NumUnconnectedDisks != Max<ui32>()) {
            NodeMon->DecNumUnconnected(NumUnconnectedDisks);
        }

        TActivationContext::Send(new IEventHandle(TEvents::TSystem::Unsubscribe, 0, GetNameserviceActorId(), SelfId(),
            nullptr, 0));

        TActorBootstrapped::PassAway();
        // TODO: Unsubscribe
    }

    void TBlobStorageGroupProxy::ProcessInitQueue() {
        UnconfiguredBufferSize = 0;
        for (std::unique_ptr<IEventHandle>& ev : std::exchange(InitQueue, {})) {
            TAutoPtr<IEventHandle> x(ev.release());
            Receive(x);
        }
    }

    void TBlobStorageGroupProxy::EnsureMonitoring(bool fullIfPossible) {
        if (MonActor && fullIfPossible && !IsFullMonitoring) {
            IsFullMonitoring = true;
            YDB_LOG_NOTICE("EnsureMonitoring initialize full monitoring",
                {"group", GroupId},
                {"isLimitedKeyless", IsLimitedKeyless},
                {"marker", "DSP57"});
            Mon->BecomeFull();
        } else if (!MonActor) {
            YDB_LOG_NOTICE("EnsureMonitoring",
                {"group", GroupId},
                {"isLimitedKeyless", IsLimitedKeyless},
                {"fullIfPossible", fullIfPossible},
                {"marker", "DSP58"});

            bool limited = IsLimitedKeyless || !fullIfPossible;
            IsFullMonitoring = IsLimitedKeyless || fullIfPossible;

            TString name = Sprintf("%09" PRIu32, GroupId.GetRawId());
            TIntrusivePtr<::NMonitoring::TDynamicCounters> group = GetServiceCounters(
                    AppData()->Counters, "dsproxy")->GetSubgroup("blobstorageproxy", name);
            TIntrusivePtr<::NMonitoring::TDynamicCounters> percentileGroup = GetServiceCounters(
                    AppData()->Counters, "dsproxy_percentile")->GetSubgroup("blobstorageproxy", name);
            TIntrusivePtr<::NMonitoring::TDynamicCounters> overviewGroup = GetServiceCounters(
                    AppData()->Counters, "dsproxy_overview");

            Mon.Reset(new TBlobStorageGroupProxyMon(group, percentileGroup, overviewGroup, Info, NodeMon, limited));
            BSProxyCtx.Reset(new TBSProxyContext(group->GetSubgroup("subsystem", "memproxy")));
            MonActor = RegisterWithSameMailbox(CreateBlobStorageGroupProxyMon(Mon, GroupId.GetRawId(), Info, SelfId(),
                    IsDormant));
        }
    }

    void TBlobStorageGroupProxy::Handle(TEvRequestProxySessionsState::TPtr &ev) {
        YDB_LOG_DEBUG("RequestProxySessionsState",
            {"group", GroupId},
            {"marker", "DSP59"});
        Send(ev->Sender, new TEvProxySessionsState(Info && Sessions ? Sessions->GroupQueues : nullptr, IsDormant));
    }

#define SELECT_CONTROL_BY_DEVICE_TYPE(prefix, info) \
([&](NPDisk::EDeviceType deviceType) -> i64 {       \
    TInstant now = TActivationContext::Now();       \
    switch (deviceType) {                           \
    case NPDisk::DEVICE_TYPE_ROT:                   \
        return Controls.prefix##HDD.Update(now);    \
    case NPDisk::DEVICE_TYPE_SSD:                   \
    case NPDisk::DEVICE_TYPE_NVME:                  \
        return Controls.prefix##SSD.Update(now);    \
    default:                                        \
        return Controls.prefix.Update(now);         \
    }                                               \
})(info ? info->GetDeviceType() : NPDisk::DEVICE_TYPE_UNKNOWN)

    TAccelerationParams TBlobStorageGroupProxy::GetAccelerationParams() {
        return TAccelerationParams{
            .SlowDiskThreshold = .001f * SELECT_CONTROL_BY_DEVICE_TYPE(SlowDiskThreshold, Info),
            .PredictedDelayMultiplier = .001f * SELECT_CONTROL_BY_DEVICE_TYPE(PredictedDelayMultiplier, Info),
            .MaxNumOfSlowDisks = static_cast<ui32>(SELECT_CONTROL_BY_DEVICE_TYPE(MaxNumOfSlowDisks, Info)),
        };
    }

#undef SELECT_CONTROL_BY_DEVICE_TYPE

} // NKikimr
