#include "distconf.h"
#include "distconf_quorum.h"
#include <ydb/core/base/nameservice.h>
#include <ydb/core/protos/node_broker.pb.h>

#include <ydb/library/actors/core/log.h>

#include <array>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

namespace NKikimr::NStorage {

    class TDistributedConfigKeeper::TBindingLivenessActor : public TActorBootstrapped<TBindingLivenessActor> {
        static constexpr TDuration ProbeInterval = TDuration::Seconds(30);
        static constexpr TDuration ProbeTimeout = TDuration::Seconds(10);
        static constexpr TDuration RetryDelay = TDuration::Seconds(60);
        static constexpr ui32 MaxFailures = 3;

        TDistributedConfigKeeper *const Keeper;
        const std::weak_ptr<TLifetimeToken> Lifetime;
        const TBinding Binding;
        ui64 RequestCookie = 0;
        ui32 PendingRoot = 0;
        ui32 Failures = 0;
        bool Waiting = false;
        bool DisconnectRequested = false;

        bool IsCurrent() const {
            return !Lifetime.expired() && Keeper->BindingLivenessActorId == SelfId()
                   && Keeper->Binding && *Keeper->Binding == Binding;
        }

        void ScheduleProbe() {
            const auto jitter = TDuration::MilliSeconds(RandomNumber<ui32>(5000));
            TActivationContext::Schedule(ProbeInterval + jitter,
                IEventHandle::Create(TEvents::TSystem::Wakeup, 0, SelfId(), {}, nullptr, RequestCookie));
        }

        bool NeedsBridgeDiscovery() const {
            if (!Keeper->IsBridged() || Keeper->Halted) {
                return false;
            }
            const auto state = Keeper->BridgeInfo->SelfNodePile->State;
            // A handshake with a dynamic node may have supplied only the applied config. A static
            // peer can still supply the matching commit the rest of the tree needs.
            return NBridge::PileStateTraits(state).AllowsConnection ||
                (state == NKikimrBridge::TClusterState::DISCONNECTED && (!Keeper->LocalCommittedStorageConfig ||
                    Keeper->LocalCommittedStorageConfig->GetGeneration() < Keeper->StorageConfig->GetGeneration()));
        }

        void FinishRootCheck(ui32 scepterNodeId) {
            const ui32 root = std::exchange(PendingRoot, 0);
            if (root == scepterNodeId || root != Keeper->GetRootNodeId() || !NeedsBridgeDiscovery()) {
                return;
            }
            const auto now = TActivationContext::Monotonic();
            TMonotonic next;
            while (const auto peer = Keeper->OtherPilesBindQueue.Pick(now, &next)) {
                const auto *pile = Keeper->BridgeInfo->GetPileForNode(*peer);
                if (pile && NBridge::PileStateTraits(pile->State).AllowsConnection
                        && !Keeper->SubscribedSessions.contains(*peer)) {
                    // Even a rejected handshake exchanges configs. We need neither a binding nor
                    // a lasting subscription to this peer.
                    Keeper->SubscribeToPeerNode(*peer, {});
                    Keeper->UnsubscribeInterconnect(*peer);
                    break;
                }
            }
        }

        void Request() {
            auto request = std::make_unique<TEvNodeConfigInvokeOnRoot>();
            request->Record.MutableQueryWorkingRoot();
            auto handle = IEventHandle::CreateUnique(MakeBlobStorageNodeWardenID(Binding.NodeId), SelfId(),
                request.release(), 0, ++RequestCookie);
            handle->Rewrite(TEvInterconnect::EvForward, Binding.SessionId);
            TActivationContext::Send(std::move(handle));
            Waiting = true;
            TActivationContext::Schedule(ProbeTimeout,
                IEventHandle::Create(TEvents::TSystem::Wakeup, 0, SelfId(), {}, nullptr, RequestCookie));
        }

        void HandleWakeup(STATEFN_SIG) {
            if (ev->Cookie != RequestCookie || DisconnectRequested) {
                return;
            }
            if (PendingRoot) {
                FinishRootCheck(0); // direct path to the top timed out, the parent may still be healthy
            }
            if (Waiting && ++Failures == MaxFailures) {
                DisconnectRequested = true;
                if (auto *queue = Keeper->GetBindQueue(Binding.NodeId)) {
                    queue->Postpone(Binding.NodeId, TActivationContext::Monotonic() + RetryDelay);
                }
                YDB_LOG_WARN("Distconf parent stopped responding",
                    {"nodeId", Binding.NodeId},
                    {"sessionId", Binding.SessionId});
                Send(Binding.SessionId, new TEvents::TEvPoison);
            } else {
                Request();
            }
        }

        void Handle(TEvNodeConfigInvokeOnRootResult::TPtr ev) {
            const auto& record = ev->Get()->Record;
            if (DisconnectRequested || ev->Cookie != RequestCookie) {
                return;
            }
            if (!Waiting) {
                // Older roots also report their scepter on an unsupported request.
                if (ev->Sender.NodeId() == PendingRoot) {
                    FinishRootCheck(record.GetScepter().GetNodeId());
                }
                return;
            }
            if (ev->Sender.NodeId() != Binding.NodeId || ev->InterconnectSession != Binding.SessionId
                || record.GetStatus() != NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK) {
                return;
            }
            Waiting = false;
            Failures = 0;
            ++RequestCookie;
            ScheduleProbe();

            // QueryWorkingRoot only reports the responder's own scepter. If the parent is
            // an intermediate node, check the current top independently of parent liveness.
            if (!record.HasScepter() && NeedsBridgeDiscovery()) {
                PendingRoot = Keeper->GetRootNodeId();
                if (PendingRoot == Binding.NodeId) {
                    FinishRootCheck(0);
                } else {
                    auto request = std::make_unique<TEvNodeConfigInvokeOnRoot>();
                    request->Record.MutableQueryWorkingRoot();
                    Send(MakeBlobStorageNodeWardenID(PendingRoot), request.release(), 0, RequestCookie);
                }
            }
        }

        STFUNC(StateFunc) {
            if (!IsCurrent()) {
                return PassAway();
            }
            STRICT_STFUNC_BODY(
                hFunc(TEvNodeConfigInvokeOnRootResult, Handle);
                fFunc(TEvents::TSystem::Wakeup, HandleWakeup);
                cFunc(TEvents::TSystem::Poison, PassAway);
            )
        }

    public:
        TBindingLivenessActor(TDistributedConfigKeeper *keeper, const TBinding& binding)
            : Keeper(keeper)
            , Lifetime(keeper->LifetimeToken)
            , Binding(binding)
        {}

        void Bootstrap() {
            if (!IsCurrent()) {
                return PassAway();
            }
            Become(&TThis::StateFunc);
            ScheduleProbe();
        }

        void PassAway() override {
            if (!Lifetime.expired() && Keeper->BindingLivenessActorId == SelfId()) {
                Keeper->BindingLivenessActorId = {};
            }
            TActorBootstrapped::PassAway();
        }
    };

    void TDistributedConfigKeeper::CheckBindingLiveness() {
        // Keep ordinary V1 clusters independent of keeper liveness. The startup flag applies only
        // before bootstrap, so a committed disable also stops an already running watchdog.
        const bool bootstrapping = BaseConfig->GetSelfManagementConfig().GetEnabled()
            && (!StorageConfig || !StorageConfig->GetGeneration());
        if (!SelfManagementEnabled && !bootstrapping) {
            CancelBindingLiveness();
            return;
        }
        if (Binding && Binding->RootNodeId && Binding->SessionId && Binding->SupportsDirectRootQueries
            && !BindingLivenessActorId) {
            BindingLivenessActorId = RegisterWithSameMailbox(new TBindingLivenessActor(this, *Binding));
        }
    }

    void TDistributedConfigKeeper::CancelBindingLiveness() {
        if (const auto actorId = std::exchange(BindingLivenessActorId, {})) {
            Send(actorId, new TEvents::TEvPoison);
        }
    }

    class TDistributedConfigKeeper::TConfigRefillActor : public TActorBootstrapped<TConfigRefillActor> {
        TDistributedConfigKeeper *const Keeper;
        const std::weak_ptr<TLifetimeToken> Lifetime;
        const TBinding Binding;
        ui64 RequestCookie = 0;
        bool Waiting = false;

        bool IsCurrent() const {
            return !Lifetime.expired() && Keeper->ConfigRefillActorId == SelfId() && Keeper->Binding
                   && *Keeper->Binding == Binding && Keeper->Binding->RootNodeId == Binding.RootNodeId;
        }

        void Request() {
            auto request = std::make_unique<TEvNodeConfigInvokeOnRoot>();
            request->Record.MutableQueryConfig()->SetRequireFresh(true);
            request->Record.MutableQueryConfig()->SetRefillNodeId(SelfId().NodeId());
            Waiting = true;
            Send(Keeper->SelfId(), request.release(), 0, ++RequestCookie);
            TActivationContext::Schedule(TDuration::Seconds(30),
                                         IEventHandle::Create(TEvents::TSystem::Wakeup, 0, SelfId(), {}, nullptr, RequestCookie));
        }

        void Retry() {
            Waiting = false;
            TActivationContext::Schedule(TDuration::Seconds(1),
                                         IEventHandle::Create(TEvents::TSystem::Wakeup, 0, SelfId(), {}, nullptr, RequestCookie));
        }

        void Handle(TEvNodeConfigInvokeOnRootResult::TPtr ev) {
            if (!ev->Cookie || ev->Cookie > RequestCookie) {
                return;
            }
            const bool currentReply = Waiting && ev->Cookie == RequestCookie;
            const auto& result = ev->Get()->Record;
            if (result.GetStatus() != NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK
                || !result.HasQueryConfig() || !result.HasScepter()
                || result.GetScepter().GetNodeId() != Binding.RootNodeId) {
                if (currentReply) {
                    Retry();
                }
                return;
            }
            const auto& query = result.GetQueryConfig();
            if (query.GetFresh()) {
                const auto& config = query.GetConfig();
                const auto& pending = Keeper->PendingConfigRefill;
                if (!config.GetGeneration() || (pending && (config.GetGeneration() < pending->GetGeneration()
                    || (config.GetGeneration() == pending->GetGeneration()
                        && config.GetFingerprint() != pending->GetFingerprint())))) {
                    if (currentReply) {
                        Retry();
                    }
                    return;
                }
                Keeper->PendingConfigRefill.reset();
                InvokeOtherActor(*Keeper, &TDistributedConfigKeeper::ApplyCommittedStorageConfig, config);
            } else {
                Keeper->LegacyConfigRefill = true;
                if (auto config = std::exchange(Keeper->PendingConfigRefill, std::nullopt)) {
                    InvokeOtherActor(*Keeper, &TDistributedConfigKeeper::ApplyCommittedStorageConfig, *config);
                }
            }
            InvokeOtherActor(*Keeper, &TDistributedConfigKeeper::ReportStorageConfigToNodeWarden);
            PassAway();
        }

        void HandleWakeup(STATEFN_SIG) {
            if (ev->Cookie == RequestCookie) {
                if (Waiting) {
                    Retry();
                } else {
                    Request();
                }
            }
        }

        STFUNC(StateFunc) {
            if (!IsCurrent() || Keeper->HasLocalConfig()) {
                return PassAway();
            }
            STRICT_STFUNC_BODY(
                hFunc(TEvNodeConfigInvokeOnRootResult, Handle);
                fFunc(TEvents::TSystem::Wakeup, HandleWakeup);
                cFunc(TEvents::TSystem::Poison, PassAway);
            )
        }

    public:
        TConfigRefillActor(TDistributedConfigKeeper *keeper, const TBinding& binding)
            : Keeper(keeper)
            , Lifetime(keeper->LifetimeToken)
            , Binding(binding)
        {}

        void Bootstrap() {
            if (!IsCurrent()) {
                return PassAway();
            }
            Become(&TThis::StateFunc);
            Request();
        }

        void PassAway() override {
            if (!Lifetime.expired() && Keeper->ConfigRefillActorId == SelfId()) {
                Keeper->ConfigRefillActorId = {};
            }
            TActorBootstrapped::PassAway();
        }
    };

    void TDistributedConfigKeeper::RequestConfigRefill() {
        if (PendingConfigRefill && !IsBridged() && !HasLocalConfig() && Binding && Binding->RootNodeId
            && !LegacyConfigRefill && !ConfigRefillActorId) {
            ConfigRefillActorId = RegisterWithSameMailbox(new TConfigRefillActor(this, *Binding));
        }
    }

    void TDistributedConfigKeeper::CancelConfigRefill() {
        if (const auto actorId = std::exchange(ConfigRefillActorId, {})) {
            Send(actorId, new TEvents::TEvPoison);
        }
        PendingConfigRefill.reset();
        LegacyConfigRefill = false;
    }

    bool TDistributedConfigKeeper::DeferConfigRefill(const NKikimrBlobStorage::TStorageConfig& config) {
        if (IsBridged() || HasLocalConfig() || !config.GetGeneration() || !Binding || LegacyConfigRefill) {
            return false;
        }
        if (!PendingConfigRefill || PendingConfigRefill->GetGeneration() < config.GetGeneration()) {
            PendingConfigRefill = config;
        }
        return true;
    }

    void TDistributedConfigKeeper::LogUnboundBindingWarning() {
        auto& ctx = TActivationContext::AsActorContext();
        const auto makeMessage = [&] {
            const ui32 selfNodeId = SelfId().NodeId();

            ui32 staticPeers = 0;
            ui32 reachablePeers = 0;
            for (const auto& item : AllNodeIds) {
                const ui32 nodeId = item.first;
                if (nodeId == selfNodeId) {
                    continue;
                }
                ++staticPeers;
                const auto it = SubscribedSessions.find(nodeId);
                if (it != SubscribedSessions.end() && it->second.SessionId) {
                    ++reachablePeers;
                }
            }

            const bool hasReachablePeers = reachablePeers != 0;
            TStringBuilder msg;
            if (!hasReachablePeers) {
                msg << "[YDBE-21001] local node " << selfNodeId << " cannot join cluster"
                    << ": no accepted interconnect sessions to configured remote nodes";
            } else {
                msg << "[YDBE-21002] local node " << selfNodeId << " cannot join cluster"
                    << ": distconf bind failing";
            }
            if (staticPeers) {
                msg << " (" << reachablePeers << "/" << staticPeers << " remote nodes connected)";
            }
            if (!hasReachablePeers) {
                msg << "; check network or update config on running cluster nodes";
            }
            return msg;
        };

        if (IS_CTX_LOG_PRIORITY_ENABLED(ctx, NActors::NLog::PRI_WARN, NKikimrServices::BS_NODE, 0ull)) {
            ::NActors::MemLogAdapter(ctx, NActors::NLog::PRI_WARN, NKikimrServices::BS_NODE, nullptr, 0,
                "%s", makeMessage().data());
        }
    }

    void TDistributedConfigKeeper::Handle(TEvInterconnect::TEvNodesInfo::TPtr ev) {
        YDB_LOG_DEBUG("TEvNodesInfo",
            {"marker", "NWDC11"});

        if (SelfManagementEnabled) {
            // we obtain node list only from current StorageConfig
            return;
        }

        std::vector<std::tuple<TNodeIdentifier, TNodeLocation>> newNodeList;
        for (const auto& item : ev->Get()->Nodes) {
            if (item.IsStatic) {
                newNodeList.emplace_back(TNodeIdentifier(item.ResolveHost, item.Port, item.NodeId), item.Location);
            }
        }

        ApplyNewNodeList(newNodeList);
    }

    void TDistributedConfigKeeper::ApplyNewNodeList(std::span<std::tuple<TNodeIdentifier, TNodeLocation>> newNodeList) {
        YDB_LOG_DEBUG("ApplyNewNodeList",
            {"marker", "NWDC13"},
            {"newNodeList", newNodeList});

        // node list may contain nodes of the pile that is not in the registry (just removed from the cluster config, or
        // not added there yet); such nodes are not bound to any known pile
        const auto registry = GetCurrentPileRegistry();
        auto resolvePileId = [&](const TNodeLocation& location) {
            return ResolveNodePileId(registry, location).value_or(TBridgePileId());
        };

        // do not start configuration negotiation for dynamic nodes
        if (!IsSelfStatic) {
            TBridgePileId expectedBridgePileId;
            if (Cfg->BridgeConfig) {
                Y_ABORT_UNLESS(Cfg->DynamicNodeConfig && Cfg->DynamicNodeConfig->HasNodeInfo());
                const auto& nodeInfo = Cfg->DynamicNodeConfig->GetNodeInfo();
                Y_ABORT_UNLESS(nodeInfo.HasLocation());
                expectedBridgePileId = resolvePileId(TNodeLocation(nodeInfo.GetLocation()));
            }

            std::vector<ui32> nodeIds;
            for (const auto& [item, location] : newNodeList) {
                if (resolvePileId(location) == expectedBridgePileId) {
                    nodeIds.push_back(item.NodeId());
                }
            }
            ApplyStaticNodeIds(nodeIds);
            return;
        }

        // find this node in new node list
        const ui32 selfNodeId = SelfId().NodeId();
        bool found = false;
        for (const auto& [item, location] : newNodeList) {
            if (item.NodeId() == selfNodeId) {
                SelfNode = item;
                SelfNodeBridgePileId = resolvePileId(location);
                found = true;
                break;
            }
        }
        auto fn = [](const auto& x) { return TStringBuilder() << std::get<0>(x); };
        Y_VERIFY_S(found, "SelfNodeId# " << selfNodeId << " NewNodeList# " << FormatList(newNodeList | std::views::transform(fn)));

        // process all other nodes, find bindable ones (from our current pile) and build list of all nodes
        AllNodeIds.clear();
        NodesFromSamePile.clear();
        Hosts.clear();

        std::vector<ui32> nodeIdsForOutgoingBinding;
        std::vector<ui32> nodeIdsForIncomingBinding;
        std::vector<ui32> nodeIdsForOtherPilesOutgoingBinding;

        for (const auto& [item, location] : newNodeList) {
            const ui32 nodeId = item.NodeId();
            AllNodeIds.emplace(nodeId, item);
            Hosts.emplace(std::get<0>(item), std::get<1>(item));

            // check if node is from the same pile (as this one)
            const TBridgePileId bridgePileId = resolvePileId(location);
            if (bridgePileId == SelfNodeBridgePileId) {
                NodesFromSamePile.insert(item.NodeId());
                if (nodeId < selfNodeId) {
                    nodeIdsForOutgoingBinding.push_back(nodeId);
                } else if (selfNodeId < nodeId) {
                    nodeIdsForIncomingBinding.push_back(nodeId);
                }
            }

            // check if node is located in primary pile (and this one is not the primary) -- then it is suitable for
            // binding to primary pile
            if (bridgePileId != SelfNodeBridgePileId) {
                nodeIdsForOtherPilesOutgoingBinding.push_back(item.NodeId());
            }
        }

        // check if some nodes were deleted -- we have to unbind them
        THashSet<ui32> addedNodeIds;
        bool bindingReset = false;
        auto applyChanges = [&](const auto& prev, auto& cur) {
            std::ranges::sort(cur);
            for (auto prevIt = prev.cbegin(), curIt = cur.cbegin(); prevIt != prev.cend() || curIt != cur.cend(); ) {
                if (prevIt == prev.cend() || (curIt != cur.cend() && *curIt < *prevIt)) { // node added
                    addedNodeIds.insert(*curIt++);
                } else if (curIt == cur.cend() || *prevIt < *curIt) { // node deleted
                    const ui32 nodeId = *prevIt++;
                    UnbindNode(nodeId, "node vanished");
                    if (Binding && Binding->NodeId == nodeId) {
                        bindingReset = true;
                    }
                } else {
                    Y_ABORT_UNLESS(*prevIt == *curIt);
                    ++prevIt;
                    ++curIt;
                }
            }
        };
        applyChanges(NodeIdsForOutgoingBinding, nodeIdsForOutgoingBinding);
        applyChanges(NodeIdsForIncomingBinding, nodeIdsForIncomingBinding);
        applyChanges(NodeIdsForOtherPilesOutgoingBinding, nodeIdsForOtherPilesOutgoingBinding);
        if (bindingReset) {
            AbortBinding("node vanished");
        }

        NodeIdsForOutgoingBinding = std::move(nodeIdsForOutgoingBinding);
        NodeIdsForIncomingBinding = std::move(nodeIdsForIncomingBinding);
        NodeIdsForOtherPilesOutgoingBinding = std::move(nodeIdsForOtherPilesOutgoingBinding);

        // issue updates
        BindQueue.Update(NodeIdsForOutgoingBinding);
        RevBindQueue.Update(NodeIdsForIncomingBinding);
        OtherPilesBindQueue.Update(NodeIdsForOtherPilesOutgoingBinding);

        if (!addedNodeIds.empty()) {
            for (const auto& [nodeId, info] : AllBoundNodes) {
                if (addedNodeIds.contains(nodeId.NodeId())) {
                    GetBindQueue(nodeId.NodeId())->Disable(nodeId.NodeId());
                }
            }
        }
    }

    std::optional<NKikimrBridge::TPileRegistry> TDistributedConfigKeeper::GetConfigPileRegistry(
            const NKikimrBlobStorage::TStorageConfig& config) const {
        return GetPileRegistry(config, Cfg ? Cfg->BridgeConfig.get() : nullptr);
    }

    std::optional<NKikimrBridge::TPileRegistry> TDistributedConfigKeeper::GetCurrentPileRegistry() const {
        return GetConfigPileRegistry(StorageConfig ? *StorageConfig
            : BaseConfig ? *BaseConfig
            : NKikimrBlobStorage::TStorageConfig::default_instance());
    }

    std::optional<TBridgePileId> ResolveNodePileId(const std::optional<NKikimrBridge::TPileRegistry>& registry,
            const TNodeLocation& location) {
        if (!registry) {
            return TBridgePileId(); // this node is not bridge-capable (or the config is not bridged one)
        } else if (const auto bridgePileId = NBridge::ResolvePileId(*registry, location.GetBridgePileName())) {
            return bridgePileId;
        } else {
            return std::nullopt;
        }
    }

    void TDistributedConfigKeeper::IssueNextBindRequest() {
        Y_DEBUG_ABORT_UNLESS(IsSelfStatic);

        if (Binding || RootProbe || RootState == ERootState::ERROR_TIMEOUT || Halted) {
            return;
        }

        Y_ABORT_UNLESS(QuorumValid);
        if (Scepter ? !NeedsRootProbe() : !InvokeQ.empty() || GlobalQuorum) {
            return;
        }

        const TMonotonic now = TActivationContext::Monotonic();
        TMonotonic closest = TMonotonic::Max();
        const std::array queues{&BindQueue, &RevBindQueue, &OtherPilesBindQueue};
        // Rotate queues so a failing peer cannot starve the others.
        for (ui32 offset = 0; offset != queues.size(); ++offset) {
            const ui32 index = (NextBindQueue + offset) % queues.size();
            TMonotonic next = TMonotonic::Max();
            if (const auto nodeId = queues[index]->Pick(now, &next)) {
                NextBindQueue = (index + 1) % queues.size();
                if (Scepter) {
                    StartRootProbe(*nodeId);
                } else {
                    StartBinding(*nodeId);
                }
                return;
            }
            closest = Min(closest, next);
        }

        // nothing to bind to
        if (closest != TMonotonic::Max() && !Scheduled) {
            YDB_LOG_DEBUG("Delaying bind",
                {"marker", "NWDC30"});
            TActivationContext::Schedule(closest, IEventHandle::Create(TEvents::TSystem::Wakeup, 0, SelfId(), {}, nullptr, 0));
            Scheduled = true;
        }
    }

    void TDistributedConfigKeeper::StartBinding(ui32 nodeId) {
        Y_ABORT_UNLESS(!Binding);

        Y_ABORT_UNLESS(nodeId != SelfId().NodeId());
        Binding.emplace(nodeId, ++BindingCookie);
        TActivationContext::Schedule(BindRequestTimeout, IEventHandle::Create(TEvPrivate::EvBindingTimeout, 0,
                                                                          SelfId(), {}, nullptr, Binding->Cookie));

        const TActorId sessionId = SubscribeToPeerNode(Binding->NodeId, TActorId());
        if (sessionId) {
            BindToSession(sessionId);
        }

        YDB_LOG_DEBUG("Initiated bind",
            {"marker", "NWDC29"},
            {"nodeId", nodeId},
            {"binding", Binding},
            {"sessionId", sessionId});

        // there can't be any pending queries
        Y_ABORT_UNLESS(InvokeQ.empty());
    }

    void TDistributedConfigKeeper::BindToSession(TActorId sessionId) {
        Y_ABORT_UNLESS(Binding);
        Binding->SessionId = sessionId;

        auto ev = std::make_unique<TEvNodeConfigPush>();
        auto& record = ev->Record;

        record.SetInitial(true);
        record.SetSubtreeHeight(GetSubtreeHeight());
        record.SetSupportsMetadataOnlyCollect(true);
        if (VotingLayout.DisksSize()) {
            *record.MutableVotingLayout() = VotingLayout;
        }
        // Even a leaf with a current checkpoint needs the published commit to share it
        // with a disconnected pile during an interconnect handshake.
        if (IsBridged() && StorageConfig->GetGeneration()
            && (!CommittedStorageConfig || CommittedStorageConfig->GetGeneration() < StorageConfig->GetGeneration())) {
            record.SetRequestedCommittedConfigGeneration(StorageConfig->GetGeneration());
        }

        for (const auto& [nodeId, node] : AllBoundNodes) {
            auto *boundNode = record.AddBoundNodes();
            nodeId.Serialize(boundNode->MutableNodeId());
            boundNode->MutableMeta()->CopyFrom(node.Configs.back());
        }

        for (auto it = Cache.begin(); it != Cache.end(); ++it) {
            AddCacheUpdate(record.MutableCacheUpdate(), it, false);
        }

        SendEvent(*Binding, std::move(ev));
    }

    bool TDistributedConfigKeeper::HasStaticGroupConfig() const {
        return StorageConfig && StorageConfig->GetBlobStorageConfig().GetServiceSet().GroupsSize();
    }

    void TDistributedConfigKeeper::HandleBindingTimeout(STATEFN_SIG) {
        if (Binding && Binding->Cookie == ev->Cookie && !Binding->RootNodeId) {
            AbortBinding("binding timed out");
        }
    }

    bool TDistributedConfigKeeper::NeedsRootProbe() const {
        return !HasStaticGroupConfig() || (UsesConfigBallot(*StorageConfig) && ConfigRecoveryRequired
            && InvokeQ.empty() && !CurrentProposition);
    }

    void TDistributedConfigKeeper::StartRootProbe(ui32 nodeId) {
        Y_ABORT_UNLESS(Scepter && !Binding && !RootProbe);
        RootProbe.emplace(nodeId, ++BindingCookie);
        if (const TActorId sessionId = SubscribeToPeerNode(nodeId, {})) {
            SendRootProbe(sessionId);
        }
        TActivationContext::Schedule(BindRequestTimeout, IEventHandle::Create(TEvPrivate::EvRootProbeTimeout, 0,
                                                                          SelfId(), {}, nullptr, RootProbe->Cookie));
    }

    void TDistributedConfigKeeper::SendRootProbe(TActorId sessionId) {
        RootProbe->SessionId = sessionId;
        auto request = std::make_unique<TEvNodeConfigInvokeOnRoot>();
        if (HasStaticGroupConfig()) {
            // Only discover a newer root here. A fresh query would wait for disk
            // votes and could outlive every probe. Binding delivers the actual checkpoint.
            request->Record.MutableQueryConfig();
        } else {
            request->Record.MutableQueryWorkingRoot();
        }
        SendEvent(*RootProbe, std::move(request));
    }

    void TDistributedConfigKeeper::AbortRootProbe() {
        if (RootProbe) {
            UnsubscribeQueue.insert(RootProbe->NodeId);
            RootProbe.reset();
        }
    }

    void TDistributedConfigKeeper::HandleRootProbeTimeout(STATEFN_SIG) {
        if (RootProbe && RootProbe->Cookie == ev->Cookie) {
            AbortRootProbe();
        }
    }

    void TDistributedConfigKeeper::Handle(TEvNodeConfigInvokeOnRootResult::TPtr ev) {
        if (!RootProbe || !RootProbe->Expected(*ev)) {
            return;
        }
        const auto& record = ev->Get()->Record;
        const ui32 nodeId = RootProbe->NodeId;
        const auto it = AllNodeIds.find(nodeId);
        const auto& query = record.GetQueryConfig();
        const auto& other = query.GetConfig();
        const bool newer = UsesConfigBallot(*StorageConfig) && ConfigRecoveryRequired && query.HasConfig()
            && other.GetGeneration() > StorageConfig->GetGeneration() && other.GetSelfManagementConfig().GetEnabled()
            && !other.HasClusterState()
            && other.GetClusterUUID() == StorageConfig->GetClusterUUID()
            && other.GetSelfAssemblyUUID() == StorageConfig->GetSelfAssemblyUUID();
        const bool join = record.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK
                          && record.HasScepter() && (newer || (!HasStaticGroupConfig() && record.GetScepter().GetNodeId() == nodeId))
                          && Scepter && !Binding
                          && it != AllNodeIds.end() && !AllBoundNodes.contains(it->second);
        AbortRootProbe();
        if (join) {
            StopRootActivities("joining a working root");
            const auto session = SubscribedSessions.find(nodeId);
            if (session != SubscribedSessions.end() && session->second.SessionId == ev->InterconnectSession) {
                StartBinding(nodeId);
            }
        }
    }

    void TDistributedConfigKeeper::Handle(TEvInterconnect::TEvNodeConnected::TPtr ev) {
        const ui32 nodeId = ev->Get()->NodeId;
        const TActorId sessionId = ev->Sender;
        const ui64 cookie = ev->Cookie;

        YDB_LOG_DEBUG("TEvNodeConnected",
            {"marker", "NWDC14"},
            {"nodeId", nodeId},
            {"sessionId", sessionId},
            {"cookie", cookie},
            {"cookieInFlight", SubscriptionCookieMap.contains(cookie)},
            {"subscriptionExists", SubscribedSessions.contains(nodeId)});

        if (!IsSelfStatic) {
            return OnStaticNodeConnected(nodeId, sessionId, cookie);
        }

        // check subscription map, do we really have this subscription in flight
        const auto cookieIt = SubscriptionCookieMap.find(cookie);
        if (cookieIt == SubscriptionCookieMap.end()) {
            // we are not going to subscribe with this subscription; check if we have any other pending subscriptions
            // for this node, and unsubscribe if not
            if (!SubscribedSessions.contains(nodeId)) {
                TActivationContext::Send(IEventHandle::Create(TEvents::TSystem::Unsubscribe, 0, ev->Sender, SelfId(), nullptr, 0));
            }
            return;
        }
        Y_ABORT_UNLESS(nodeId == cookieIt->second);
        SubscriptionCookieMap.erase(cookieIt);

        // update subscription information
        const auto it = SubscribedSessions.find(nodeId);
        Y_ABORT_UNLESS(it != SubscribedSessions.end());
        TSessionSubscription& subs = it->second;

        // check the cookie
        Y_ABORT_UNLESS(subs.SubscriptionCookie == cookie);
        subs.SubscriptionCookie = 0;

        // check if the session actor has changed; if so, we have to simulate disconnection first, because this means
        // a race -- we started subscribing when knowing other session actor, and now it got changed
        if (subs.SessionId && sessionId != subs.SessionId) {
            HandleDisconnect(nodeId, subs.SessionId);
        }
        subs.SessionId = sessionId;

        if (Binding && Binding->NodeId == nodeId && !Binding->SessionId) {
            YDB_LOG_DEBUG("Continuing bind",
                {"marker", "NWDC09"},
                {"binding", Binding});
            BindToSession(sessionId);
        }
        if (RootProbe && RootProbe->NodeId == nodeId && !RootProbe->SessionId) {
            SendRootProbe(sessionId);
        }
    }

    void TDistributedConfigKeeper::Handle(TEvInterconnect::TEvNodeDisconnected::TPtr ev) {
        const ui32 nodeId = ev->Get()->NodeId;
        const TActorId sessionId = ev->Sender;
        const ui64 cookie = ev->Cookie;

        YDB_LOG_DEBUG("TEvNodeDisconnected",
            {"marker", "NWDC07"},
            {"nodeId", nodeId},
            {"sessionId", sessionId},
            {"cookie", cookie});

        if (!IsSelfStatic) {
            return OnStaticNodeDisconnected(nodeId, sessionId, cookie);
        }

        const auto it = SubscribedSessions.find(nodeId);
        if (it == SubscribedSessions.end()) {
            return; // some kind of a race with unsubscription, we don't need this notification anymore
        }
        TSessionSubscription& subs = it->second;

        if (subs.SubscriptionCookie ? cookie != subs.SubscriptionCookie : sessionId != subs.SessionId) {
            return;
        }

        if (subs.SubscriptionCookie) {
            const auto cookieIt = SubscriptionCookieMap.find(subs.SubscriptionCookie);
            Y_ABORT_UNLESS(cookieIt != SubscriptionCookieMap.end());
            Y_ABORT_UNLESS(cookieIt->second == nodeId);
            SubscriptionCookieMap.erase(cookieIt);
        }

        const TActorId subsSessionId = subs.SessionId;
        SubscribedSessions.erase(it);

        HandleDisconnect(nodeId, subsSessionId);
    }

    void TDistributedConfigKeeper::HandleDisconnect(ui32 nodeId, TActorId sessionId) {
        YDB_LOG_DEBUG("HandleDisconnect",
            {"marker", "NWDC56"},
            {"nodeId", nodeId},
            {"sessionId", sessionId});

        OnDynamicNodeDisconnected(nodeId, sessionId);

        UnbindNode(nodeId, "disconnection");

        if (Binding && Binding->NodeId == nodeId) {
            AbortBinding("disconnection", false);
        }
        if (RootProbe && RootProbe->NodeId == nodeId) {
            AbortRootProbe();
        }

        // abort or restart scatter tasks issued to newly added nodes
        const TMonotonic now = TActivationContext::Monotonic();
        for (auto it = AddedNodesScatterTasks.lower_bound({nodeId, 0});
                it != AddedNodesScatterTasks.end() && std::get<0>(*it) == nodeId; ) {
            const ui64 cookie = std::get<1>(*it);

            // find matching scatter task
            const auto jt = ScatterTasks.find(cookie);
            Y_ABORT_UNLESS(jt != ScatterTasks.end());
            TScatterTask& task = jt->second;

            if (task.StartTimestamp + TDuration::Seconds(3) <= now) { // task has timed out -- abort it
                AddedNodesScatterTasks.erase(it);
                AbortScatterTask(cookie, nodeId);
                it = AddedNodesScatterTasks.lower_bound({nodeId, 0});
            } else { // restart scatter task for this node
                IssueAddedNodeScatterTask(nodeId, cookie, task);
                ++it;
            }
        }
    }

    bool TDistributedConfigKeeper::IsProvisionalPeer(ui32 nodeId) const {
        return !IsBridged() && Scepter && CurrentProposition
               && std::ranges::binary_search(CurrentProposition->AddedOrChangedNodeIdentifiers,
                   nodeId, {}, &TNodeIdentifier::NodeId);
    }

    void TDistributedConfigKeeper::UnsubscribeInterconnect(ui32 nodeId) {
        if (Binding && Binding->NodeId == nodeId) {
            return;
        }
        if (RootProbe && RootProbe->NodeId == nodeId) {
            return;
        }
        if (DirectBoundNodes.contains(nodeId)) {
            return;
        }
        if (ConnectedDynamicNodes.contains(nodeId)) {
            return;
        }
        if (IsProvisionalPeer(nodeId)) {
            return;
        }
        if (const auto it = AddedNodesScatterTasks.lower_bound({nodeId, 0}); it != AddedNodesScatterTasks.end() &&
                std::get<0>(*it) == nodeId) {
            return;
        }
        if (const auto it = SubscribedSessions.find(nodeId); it != SubscribedSessions.end()) {
            // Dynamic peers are not listed in AllNodeIds. Dropping their distconf
            // subscription must not close the session used by other actors.
            const auto& dynamicNameserviceConfig = AppData()->DynamicNameserviceConfig;
            const bool isRemovedStaticNode = !AllNodeIds.contains(nodeId)
                && (!dynamicNameserviceConfig || nodeId <= dynamicNameserviceConfig->MaxStaticNodeId);
            TSessionSubscription& subs = it->second;
            YDB_LOG_DEBUG("UnsubscribeInterconnect",
                {"marker", "NWDC55"},
                {"nodeId", nodeId},
                {"subscription", subs});
            if (subs.SubscriptionCookie) {
                // we are waiting for TEvNodeConnected, so just drop it; we will generate unsubscribe when we get that
                // TEvNodeConnected
                const auto jt = SubscriptionCookieMap.find(subs.SubscriptionCookie);
                Y_ABORT_UNLESS(jt != SubscriptionCookieMap.end());
                Y_ABORT_UNLESS(jt->second == nodeId);
                SubscriptionCookieMap.erase(jt);
                if (isRemovedStaticNode) {
                    TActivationContext::Send(IEventHandle::Create(TEvInterconnect::EvDisconnect, 0,
                        TActivationContext::InterconnectProxy(nodeId), {}, nullptr, 0));
                }
            } else {
                // we already had TEvNodeConnected, so we have to unsubscribe
                Y_ABORT_UNLESS(subs.SessionId);
                const ui32 event = isRemovedStaticNode
                    ? TEvents::TSystem::Poison
                    : TEvents::TSystem::Unsubscribe;
                TActivationContext::Send(IEventHandle::Create(event, 0, subs.SessionId, SelfId(), nullptr, 0));
            }
            SubscribedSessions.erase(it);
        }
    }

    TActorId TDistributedConfigKeeper::SubscribeToPeerNode(ui32 nodeId, TActorId sessionId) {
        const auto [it, inserted] = SubscribedSessions.try_emplace(nodeId, sessionId);
        TSessionSubscription& subs = it->second;
        YDB_LOG_DEBUG("SubscribeToPeerNode",
            {"marker", "NWDC54"},
            {"nodeId", nodeId},
            {"sessionId", sessionId},
            {"inserted", inserted},
            {"subscription", subs},
            {"nextSubscribeCookie", NextSubscribeCookie});
        if (inserted) {
            // start subscription; always subscribe to the proxy to get the latest working session actor
            subs.SubscriptionCookie = NextSubscribeCookie++;
            SubscriptionCookieMap.emplace(subs.SubscriptionCookie, nodeId);
            TActivationContext::Send(IEventHandle::Create(TEvents::TSystem::Subscribe, 0,
                TActivationContext::InterconnectProxy(nodeId), SelfId(), nullptr, subs.SubscriptionCookie));
        } else if (!sessionId) {
            // we don't have the actual session and and only want to establish new connection; however, we have already
            // sent the subscription message, because this entry is not the new one, so just relax here and do nothing
        } else if (!subs.SessionId) {
            // we don't have confirmed session id and never received message from the peer node, but now we got one;
            // however, this may be a phantom session, which is dead already, and we can't use this actor identifier for
            // anything, but we may want to store it in order to compare with future messages to detect sudden session
            // change (this will mean reconnection)
            Y_ABORT_UNLESS(subs.SubscriptionCookie); // ensure we are expecting TEvNodeConnected
            subs.SessionId = sessionId;
        } else if (sessionId != subs.SessionId) {
            // we have session id actor changed; if this happens after we receive TEvNodeConnected, this is protocol
            // violation, some bug in message handling logic (it can't happen, because messages from further sessions
            // can be received only after TEvNodeDisconnected, which drops this record); if this happens before that,
            // we just have to simulate disconnection hoping that subscription brings us to this new session actor
            Y_ABORT_UNLESS(subs.SubscriptionCookie);
            HandleDisconnect(nodeId, std::exchange(subs.SessionId, sessionId));
        }
        return subs.SessionId;
    }

    void TDistributedConfigKeeper::AbortBinding(const char *reason, bool sendUnbindMessage, bool sendUpdate) {
        CancelBindingLiveness();
        if (Binding) {
            CancelConfigRefill();
            YDB_LOG_DEBUG("AbortBinding",
                {"marker", "NWDC03"},
                {"binding", Binding},
                {"reason", reason});

            ++BindFailuresStreak;

            constexpr ui32 kStreakThreshold = 5;
            constexpr TDuration kWarnThrottle = TDuration::Seconds(60);
            const TInstant now = TActivationContext::Now();
            if (BindFailuresStreak >= kStreakThreshold && (LastUnboundWarnAt == TInstant::Zero() || now - LastUnboundWarnAt >= kWarnThrottle)) {
                LastUnboundWarnAt = now;
                LogUnboundBindingWarning();
            }

            const TBinding binding = *std::exchange(Binding, std::nullopt);

            if (binding.SessionId && sendUnbindMessage) {
                SendEvent(binding, std::make_unique<TEvNodeConfigUnbind>());
            }

            AbortAllScatterTasks(binding);

            ApplyConfigUpdateToDynamicNodes(true);

            if (sendUpdate) {
                FanOutReversePush(nullptr); // config didn't change, but root node did
            }

            UnsubscribeQueue.insert(binding.NodeId);
        }
    }

    void TDistributedConfigKeeper::HandleWakeup() {
        Y_ABORT_UNLESS(Scheduled);
        Scheduled = false;
    }

    void TDistributedConfigKeeper::Handle(TEvNodeConfigReversePush::TPtr ev) {
        const ui32 senderNodeId = ev->Sender.NodeId();
        Y_ABORT_UNLESS(senderNodeId != SelfId().NodeId());
        auto& record = ev->Get()->Record;

        YDB_LOG_DEBUG("TEvNodeConfigReversePush",
            {"marker", "NWDC17"},
            {"nodeId", senderNodeId},
            {"cookie", ev->Cookie},
            {"sessionId", ev->InterconnectSession},
            {"binding", Binding},
            {"record", record});

        if (!Binding || !Binding->Expected(*ev)) {
            return; // possible race with unbinding
        }

        auto isTargeted = [](const TScatterTaskOrigin& origin) { return std::holds_alternative<TScatterTaskOriginTargeted>(origin); };
        Y_ABORT_UNLESS(Binding->RootNodeId || std::ranges::all_of(ScatterTasks | std::views::values, isTargeted, &TScatterTask::Origin));

        // check if this binding was accepted and if it is acceptable from our point of view
        bool bindingUpdate = false;
        if (record.GetRejected()) {
            AbortBinding("binding rejected by peer", /*sendUnbindMessage=*/ false, /*sendUpdate=*/ false);
            if (const ui32 rootNodeId = record.GetRootNodeId()) {
                StartBinding(rootNodeId);
            }
            bindingUpdate = true;
        } else {
            if (record.GetRootNodeId() == SelfId().NodeId()) {
                AbortBinding("binding cycle", /*sendUnbindMessage=*/ true, /*sendUpdate=*/ false);
                bindingUpdate = true;
            } else if (record.GetRootNodeId() != Binding->RootNodeId) {
                CancelConfigRefill();
                Binding->RootNodeId = record.GetRootNodeId();
                bindingUpdate = true;
            }

            Y_ABORT_UNLESS(!Binding || Binding->RootNodeId != SelfId().NodeId());

            if (Binding) {
                Binding->SupportsDirectRootQueries = record.GetSupportsDirectRootQueries();
                if (!Binding->SupportsDirectRootQueries) {
                    CancelBindingLiveness();
                }
                BindFailuresStreak = 0;
                LastUnboundWarnAt = TInstant::Zero();
            }
        }

        // update config if needed, or just fan-out binding changes
        if (record.HasCommittedStorageConfig()) {
            if (record.HasRecoveryTaskId()) {
                ApplyDisconnectedPileConfig(record.GetCommittedStorageConfig(), record.GetRecoveryTaskId());
            } else if (DeferConfigRefill(record.GetCommittedStorageConfig())) {
                FanOutReversePush(&*PendingConfigRefill);
            } else {
                ApplyCommittedStorageConfig(record.GetCommittedStorageConfig());
            }
        } else if (bindingUpdate) {
            FanOutReversePush(nullptr); // no configuration change, but root node has been updated
        }
        RequestConfigRefill();

        std::unique_ptr<TEvNodeConfigPush> pendingPush;
        auto getPendingPushRecord = [&] {
            if (!pendingPush) {
                pendingPush.reset(new TEvNodeConfigPush);
            }
            return &pendingPush->Record;
        };

        // process cache updates, if needed
        if (record.HasCacheUpdate()) {
            auto *cacheUpdate = record.MutableCacheUpdate();
            ApplyCacheUpdates(cacheUpdate, senderNodeId);

            if (cacheUpdate->RequestedKeysSize()) {
                for (const TString& key : cacheUpdate->GetRequestedKeys()) {
                    if (const auto it = Cache.find(key); it != Cache.end()) {
                        AddCacheUpdate(getPendingPushRecord()->MutableCacheUpdate(), it, true);
                    }
                }
            }
        }

        if (pendingPush) {
            SendEvent(*Binding, std::move(pendingPush));
        }
    }

    TBindQueue *TDistributedConfigKeeper::GetBindQueue(ui32 nodeId) {
        if (std::ranges::binary_search(NodeIdsForOutgoingBinding, nodeId)) {
            return &BindQueue;
        }
        if (std::ranges::binary_search(NodeIdsForIncomingBinding, nodeId)) {
            return &RevBindQueue;
        }
        if (std::ranges::binary_search(NodeIdsForOtherPilesOutgoingBinding, nodeId)) {
            return &OtherPilesBindQueue;
        }
        return nullptr;
    }

    bool TDistributedConfigKeeper::UpdateBound(ui32 refererNodeId, TNodeIdentifier nodeId, const TStorageConfigMeta& meta, TEvNodeConfigPush *msg) {
        YDB_LOG_DEBUG("UpdateBound",
            {"marker", "NWDC18"},
            {"refererNodeId", refererNodeId},
            {"nodeId", nodeId},
            {"meta", meta});

        const auto [it, inserted] = AllBoundNodes.try_emplace(std::move(nodeId));
        TIndirectBoundNode& node = it->second;
        QuorumValid &= !inserted;

        if (inserted) {
            const ui32 nodeId = it->first.NodeId();
            if (auto *queue = GetBindQueue(nodeId)) {
                queue->Disable(nodeId);
            }
        }

        // remember previous config meta
        const std::optional<TStorageConfigMeta> prev = node.Configs.empty()
            ? std::nullopt
            : std::make_optional(node.Configs.back());

        const auto [refIt, refInserted] = node.Refs.try_emplace(refererNodeId);
        if (refInserted) { // new entry
            refIt->second = node.Configs.emplace(node.Configs.end(), meta);
        } else { // update meta (even if it didn't change)
            refIt->second->CopyFrom(meta);
            Y_ABORT_UNLESS(!node.Configs.empty());
            if (node.Configs.back().GetGeneration() <= meta.GetGeneration()) {
                // move it to the end as it supersedes existing one
                node.Configs.splice(node.Configs.end(), node.Configs, refIt->second);
            }
        }

        const bool changed = prev != node.Configs.back();
        if (IsBridged() && changed && (meta.GetGeneration() > StorageConfig->GetGeneration()
                || BridgeInfo->SelfNodePile->State == NKikimrBridge::TClusterState::DISCONNECTED)) {
            BridgeConfigCheckPending = true;
        }
        if (msg && changed) { // update config for this node
            auto *boundNode = msg->Record.AddBoundNodes();
            it->first.Serialize(boundNode->MutableNodeId());
            boundNode->MutableMeta()->CopyFrom(node.Configs.back());
        }

        if (Scepter && !IsBridged()) {
            const bool appliedConfigChanged = RememberAppliedConfig(meta);
            if ((changed || (refInserted && !meta.GetGeneration()))
                && (!meta.GetGeneration() || meta.GetGeneration() > StorageConfig->GetGeneration()
                    || (meta.GetGeneration() == StorageConfig->GetGeneration()
                        && meta != TStorageConfigMeta(*StorageConfig)))) {
                RequestConfigRecovery(/*invalidateInFlight=*/ appliedConfigChanged);
            }
        }

        return changed;
    }

    void TDistributedConfigKeeper::DeleteBound(ui32 refererNodeId, const TNodeIdentifier& nodeId, TEvNodeConfigPush *msg) {
        YDB_LOG_DEBUG("DeleteBound",
            {"marker", "NWDC34"},
            {"refererNodeId", refererNodeId},
            {"nodeId", nodeId});

        const auto it = AllBoundNodes.find(nodeId);
        Y_ABORT_UNLESS(it != AllBoundNodes.end());
        TIndirectBoundNode& node = it->second;

        Y_ABORT_UNLESS(!node.Configs.empty());
        const TStorageConfigMeta prev = node.Configs.back();

        const auto refIt = node.Refs.find(refererNodeId);
        node.Configs.erase(refIt->second);
        node.Refs.erase(refIt);
        BridgeConfigCheckPending |= IsBridged();

        if (node.Refs.empty()) {
            AllBoundNodes.erase(it);
            QuorumValid = false;
            if (auto *queue = GetBindQueue(nodeId.NodeId())) {
                queue->Enable(nodeId.NodeId());
            }
            if (msg) {
                nodeId.Serialize(msg->Record.AddDeletedBoundNodeIds());
            }
        } else if (msg && prev != node.Configs.back()) {
            auto *boundNode = msg->Record.AddBoundNodes();
            nodeId.Serialize(boundNode->MutableNodeId());
            boundNode->MutableMeta()->CopyFrom(node.Configs.back());
        }
    }

    void TDistributedConfigKeeper::Handle(TEvNodeConfigPush::TPtr ev) {
        const ui32 senderNodeId = ev->Sender.NodeId();
        Y_ABORT_UNLESS(senderNodeId != SelfId().NodeId());
        auto& record = ev->Get()->Record;

        bool knownNode = false;
        if (const auto it = AllNodeIds.find(senderNodeId); it != AllNodeIds.end() && IsSelfStatic) {
            Y_ABORT_UNLESS(StorageConfig); // we must have the storage configuration by the time we can process this message
            if (record.GetInitial()) {
                for (const auto& item : record.GetBoundNodes()) {
                    const ui32 nodeId = item.GetNodeId().GetNodeId();
                    if (nodeId == senderNodeId) { // ensure that whole node identifier tuple matches
                        knownNode = it->second == TNodeIdentifier(item.GetNodeId());
                        break;
                    }
                }
            } else {
                knownNode = true;
            }
        }

        YDB_LOG_DEBUG("TEvNodeConfigPush",
            {"marker", "NWDC02"},
            {"nodeId", senderNodeId},
            {"cookie", ev->Cookie},
            {"sessionId", ev->InterconnectSession},
            {"binding", Binding},
            {"record", record},
            {"rootNodeId", GetRootNodeId()},
            {"storageConfigGeneration", StorageConfig ? (i64)StorageConfig->GetGeneration() : -1},
            {"knownNode", knownNode});

        if (!knownNode) {
            // node has been already deleted from the config, but new subscription is coming through -- ignoring it
            SendEvent(*ev, TEvNodeConfigReversePush::MakeRejected());
            return;
        } else if (Halted) {
            SendEvent(*ev, TEvNodeConfigReversePush::MakeRejected());
            return;
        }

        // check if we can't accept this message (or else it would make a cycle)
        if (record.GetInitial() && senderNodeId == GetRootNodeId()) {
            YDB_LOG_DEBUG("TEvNodeConfigPush rejected",
                {"marker", "NWDC28"},
                {"nodeId", senderNodeId},
                {"cookie", ev->Cookie},
                {"sessionId", ev->InterconnectSession},
                {"binding", Binding},
                {"record", record});
            SendEvent(*ev, TEvNodeConfigReversePush::MakeRejected());
            return;
        }

        // check if this is connection from another pile
        if (record.GetInitial() && !NodesFromSamePile.contains(senderNodeId) && Binding && Binding->RootNodeId) {
            // command peer to join this specific node
            auto response = TEvNodeConfigReversePush::MakeRejected();
            response->Record.SetRootNodeId(Binding->RootNodeId);
            SendEvent(*ev, std::move(response));
            return;
        }

        if (!record.GetInitial() && !DirectBoundNodes.contains(senderNodeId)) {
            return; // just a race with rejected request
        }

        // abort current outgoing binding if there is a race
        if (Binding && senderNodeId == Binding->NodeId && senderNodeId < SelfId().NodeId()) {
            AbortBinding("mutual binding", true);
        }

        // ensure we have subscription to this node
        SubscribeToPeerNode(senderNodeId, ev->InterconnectSession);

        std::unique_ptr<TEvNodeConfigPush> pushEv;
        auto getPushEv = [&] {
            if (Binding && Binding->SessionId && !pushEv) {
                pushEv = std::make_unique<TEvNodeConfigPush>();
            }
            return pushEv.get();
        };

        // insert new connection into map (if there is none)
        const ui32 previousSubtreeHeight = GetSubtreeHeight();
        const auto [it, inserted] = DirectBoundNodes.try_emplace(senderNodeId, ev->Cookie, ev->InterconnectSession,
            GetRootNodeId());
        TBoundNode& info = it->second;
        const ui32 previousChildHeight = info.GetSubtreeHeight();
        if (inserted) {
            BoundSubtreeHeights.insert(previousChildHeight);
            auto response = std::make_unique<TEvNodeConfigReversePush>(GetRootNodeId());
            if (record.GetInitial()) {
                auto *cache = record.MutableCacheUpdate();

                // scan existing cache keys to find the ones we need to ask and to report others
                THashSet<TString> keysToReport;
                for (const auto& [key, value] : Cache) {
                    keysToReport.insert(key);
                }
                for (const auto& item : cache->GetKeyValuePairs()) {
                    keysToReport.erase(item.GetKey());
                    const auto it = Cache.find(item.GetKey());
                    if (it == Cache.end() || it->second.Generation < item.GetGeneration()) {
                        response->Record.MutableCacheUpdate()->AddRequestedKeys(item.GetKey());
                    } else if (item.GetGeneration() < it->second.Generation) {
                        AddCacheUpdate(response->Record.MutableCacheUpdate(), it, true);
                    }
                }
                for (const TString& key : keysToReport) {
                    const auto it = Cache.find(key);
                    Y_ABORT_UNLESS(it != Cache.end());
                    AddCacheUpdate(response->Record.MutableCacheUpdate(), it, true);
                }
            }

            SendEvent(senderNodeId, info, std::move(response));
        } else if (ev->Cookie != info.Cookie || ev->InterconnectSession != info.SessionId) {
            YDB_LOG_CRIT("Distributed configuration protocol violation: cookie/session mismatch",
                {"marker", "NWDC12"},
                {"sender", ev->Sender},
                {"cookie", ev->Cookie},
                {"selfId", SelfId()},
                {"sessionId", ev->InterconnectSession},
                {"expectedCookie", info.Cookie},
                {"expectedSessionId", info.SessionId});
            Y_DEBUG_ABORT();
            return;
        }
        if (record.HasSubtreeHeight()) {
            info.ReportedSubtreeHeight = record.GetSubtreeHeight();
        }
        if (record.HasSupportsMetadataOnlyCollect()) {
            info.SupportsMetadataOnlyCollect = record.GetSupportsMetadataOnlyCollect();
        }

        // process updates
        if (record.HasVotingLayout() && UsesConfigBallot(*StorageConfig)) {
            ObserveVotingLayout(record.GetVotingLayout());
        }
        bool fanOutCommittedStorageConfig = false;
        for (const auto& item : record.GetBoundNodes()) {
            const auto& nodeId = item.GetNodeId();
            const bool configUpdated = UpdateBound(senderNodeId, nodeId, item.GetMeta(), getPushEv());
            info.BoundNodeIds.insert(nodeId);

            if (Scepter && configUpdated && CommittedStorageConfig &&
                    item.GetMeta().GetGeneration() < CommittedStorageConfig->GetGeneration()) {
                // a new node has arrived with stale configuration: we have to update it
                fanOutCommittedStorageConfig = true;
            }
        }
        if (fanOutCommittedStorageConfig) {
            FanOutReversePush(CommittedStorageConfig.get());
        }

        if (IsBridged() && record.GetRequestedCommittedConfigGeneration()) {
            const ui64 generation = record.GetRequestedCommittedConfigGeneration();
            if (CommittedStorageConfig && generation <= CommittedStorageConfig->GetGeneration()) {
                // A refill also reaches descendants. Let the top check stale subtrees before sending a disconnect.
                if (BridgeInfo->SelfNodePile->State == NKikimrBridge::TClusterState::DISCONNECTED &&
                        std::ranges::any_of(info.BoundNodeIds, [&](const auto& id) {
                            return *AllBoundNodes.at(id).Refs.at(senderNodeId) != TStorageConfigMeta(*CommittedStorageConfig);
                        })) {
                    BridgeConfigCheckPending = true;
                } else {
                    auto response = std::make_unique<TEvNodeConfigReversePush>(GetRootNodeId());
                    response->Record.MutableCommittedStorageConfig()->CopyFrom(*CommittedStorageConfig);
                    SendEvent(senderNodeId, info, std::move(response));
                }
            } else if (auto *push = getPushEv()) {
                push->Record.SetRequestedCommittedConfigGeneration(
                    Max(generation, push->Record.GetRequestedCommittedConfigGeneration()));
            }
        }

        // process deleted items
        for (const auto& item : record.GetDeletedBoundNodeIds()) {
            const TNodeIdentifier nodeId(item);
            if (info.BoundNodeIds.erase(nodeId)) {
                DeleteBound(senderNodeId, nodeId, getPushEv());
            } else {
                YDB_LOG_CRIT("Distributed configuration protocol violation: deleting nonexisting item",
                    {"marker", "NWDC05"},
                    {"sender", ev->Sender},
                    {"cookie", ev->Cookie},
                    {"sessionId", ev->InterconnectSession},
                    {"record", record},
                    {"nodeId", nodeId});
                Y_DEBUG_ABORT();
            }
        }

        // process cache items
        if (!record.GetInitial() && record.HasCacheUpdate()) {
            ApplyCacheUpdates(record.MutableCacheUpdate(), senderNodeId);
        }

        if (const ui32 height = info.GetSubtreeHeight(); height != previousChildHeight) {
            const auto heightIt = BoundSubtreeHeights.find(previousChildHeight);
            Y_ABORT_UNLESS(heightIt != BoundSubtreeHeights.end());
            BoundSubtreeHeights.erase(heightIt);
            BoundSubtreeHeights.insert(height);
        }
        if (GetSubtreeHeight() != previousSubtreeHeight) {
            if (auto *push = getPushEv()) {
                push->Record.SetSubtreeHeight(GetSubtreeHeight());
            }
        }
        if (inserted) {
            for (auto& [cookie, task] : ScatterTasks) {
                IssueScatterTaskForNode(senderNodeId, info, cookie, task);
            }
        }

        if (pushEv && pushEv->IsUseful()) {
            SendEvent(*Binding, std::move(pushEv));
        }
    }

    void TDistributedConfigKeeper::Handle(TEvNodeConfigUnbind::TPtr ev) {
        const ui32 senderNodeId = ev->Sender.NodeId();
        Y_ABORT_UNLESS(senderNodeId != SelfId().NodeId());

        YDB_LOG_DEBUG("TEvNodeConfigUnbind",
            {"marker", "NWDC16"},
            {"nodeId", senderNodeId},
            {"cookie", ev->Cookie},
            {"sessionId", ev->InterconnectSession},
            {"binding", Binding});

        if (const auto it = DirectBoundNodes.find(senderNodeId); it != DirectBoundNodes.end() && it->second.Expected(*ev)) {
            UnbindNode(it->first, "explicit unbind request");
        }
    }

    void TDistributedConfigKeeper::UnbindNode(ui32 nodeId, const char *reason) {
        if (const auto it = DirectBoundNodes.find(nodeId); it != DirectBoundNodes.end()) {
            YDB_LOG_DEBUG("UnbindNode",
                {"marker", "NWDC06"},
                {"nodeId", nodeId},
                {"reason", reason});

            TBoundNode& info = it->second;
            const ui32 previousSubtreeHeight = GetSubtreeHeight();

            std::unique_ptr<TEvNodeConfigPush> pushEv;
            auto getPushEv = [&] {
                if (Binding && Binding->SessionId && !pushEv) {
                    pushEv = std::make_unique<TEvNodeConfigPush>();
                }
                return pushEv.get();
            };

            for (const TNodeIdentifier& boundNodeId : info.BoundNodeIds) {
                DeleteBound(nodeId, boundNodeId, getPushEv());
            }

            const auto heightIt = BoundSubtreeHeights.find(info.GetSubtreeHeight());
            Y_ABORT_UNLESS(heightIt != BoundSubtreeHeights.end());
            BoundSubtreeHeights.erase(heightIt);
            if (GetSubtreeHeight() != previousSubtreeHeight) {
                if (auto *push = getPushEv()) {
                    push->Record.SetSubtreeHeight(GetSubtreeHeight());
                }
            }

            if (pushEv && pushEv->IsUseful()) {
                SendEvent(*Binding, std::move(pushEv));
            }

            // abort all unprocessed scatter tasks
            for (const ui64 cookie : info.ScatterTasks) {
                AbortScatterTask(cookie, nodeId);
            }

            DirectBoundNodes.erase(it);

            UnsubscribeQueue.insert(nodeId);
        }
    }

    ui32 TDistributedConfigKeeper::GetRootNodeId() const {
        return Binding && Binding->RootNodeId ? Binding->RootNodeId : SelfId().NodeId();
    }

    ui32 TDistributedConfigKeeper::GetSubtreeHeight() const {
        return BoundSubtreeHeights.empty() ? 0 : *BoundSubtreeHeights.rbegin() + 1;
    }

    bool TDistributedConfigKeeper::PartOfNodeQuorum() const {
        return Scepter || (Binding && GetRootNodeId() != SelfId().NodeId());
    }

} // NKikimr::NStorage
