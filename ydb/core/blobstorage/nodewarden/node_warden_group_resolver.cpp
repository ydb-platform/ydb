#include "node_warden_impl.h"
#include <ydb/core/base/nameservice.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

namespace NKikimr::NStorage {

    static constexpr TDuration GroupResolverStartTimeout = TDuration::Seconds(5); // time to wait before resolving
    static constexpr TDuration QueryTimeout = TDuration::Seconds(3); // timeout before considering unanswered
    static constexpr TDuration NodeTimeout = TDuration::Seconds(1); // timeout before next retry after receiving NodeDisconnected
    static constexpr ui32 MaxQueriesInFlight = 3;

    struct TNodeWarden::TGroupResolverContext::TImpl {
        std::unordered_set<ui32> NodeIds; // all static node ids of this cluster
        bool NodeIdsRequestPending = false;
        std::unordered_set<TActorId, THash<TActorId>> NodeIdsWaitQueue;

        struct TNodeInfo {
            std::vector<ui32> StartedGroupIds;
        };
        std::unordered_map<ui32, TNodeInfo> NodeInfo;
        std::set<std::pair<ui32, ui32>> StartedGroupIdToNodes;
    };

    TNodeWarden::TGroupResolverContext::TGroupResolverContext()
        : Impl(std::make_unique<TImpl>())
    {}

    TNodeWarden::TGroupResolverContext::~TGroupResolverContext()
    {}

    class TNodeWarden::TGroupResolverActor : public TActorBootstrapped<TGroupResolverActor> {
        struct TEvPrivate {
            enum {
                EvQueryTimeout = EventSpaceBegin(TEvents::ES_PRIVATE),
                EvNodeTimeout,
                EvNodeIdsObtained,
            };
            struct TEvQueryTimeout : TEventLocal<TEvQueryTimeout, EvQueryTimeout> {};
            struct TEvNodeTimeout : TEventLocal<TEvNodeTimeout, EvNodeTimeout> {};
        };

    private:
        struct TQueryTimeout {
            TMonotonic Expires;
            ui32 NodeId;
            ui64 Cookie;
        };

        struct TNodeTimeout {
            TMonotonic Expires;
            ui32 NodeId;
            ui64 Cookie;
        };

    private:
        const ui32 GroupId;
        const TIntrusivePtr<TGroupResolverContext> GroupResolverContext;
        TGroupResolverContext::TImpl& Ctx;
        std::unordered_set<ui32> NodeIdsUnprocessed;
        std::unordered_map<ui32, ui64> QueriesInFlight;
        std::unordered_set<ui32> SubscribedNodes;
        std::unordered_map<ui32, NKikimrBlobStorage::TGroupInfo> GroupInfoReceived;
        std::deque<TQueryTimeout> QueryTimeoutQ;
        std::deque<TNodeTimeout> NodeTimeoutQ;
        std::unordered_map<ui32, ui64> PendingNodeRetries;
        ui64 NextCookie = 1;
        TDuration RetryDelay = TDuration::MilliSeconds(100);
        bool RetryScheduled = false;

    public:
        TGroupResolverActor(ui32 groupId, TIntrusivePtr<TGroupResolverContext> groupResolverContext)
            : GroupId(groupId)
            , GroupResolverContext(std::move(groupResolverContext))
            , Ctx(*GroupResolverContext->Impl)
        {}

        void Bootstrap() {
            YDB_LOG_INFO("TGroupResolverActor::Bootstrap",
                {"marker", "NW79"},
                {"groupId", GroupId});
            Become(&TThis::StateWaitStart, GroupResolverStartTimeout, NActors::NewEvent<TEvents::TEvWakeup>());
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        void StartResolving() {
            RetryScheduled = false;
            YDB_LOG_INFO("TGroupResolverActor::StartResolving",
                {"marker", "NW85"},
                {"groupId", GroupId});
            Become(&TThis::StateFunc);

            if (!Ctx.NodeIds.empty()) { // we already have list of static nodes, so we can process immediately
                HandleNodeIdsObtained();
            } else if (Ctx.NodeIdsRequestPending) { // no nodes available and request is in flight, put us to queue
                Ctx.NodeIdsWaitQueue.emplace(SelfId());
            } else { // start new request
                Ctx.NodeIdsRequestPending = true;
                Send(GetNameserviceActorId(), NActors::NewEvent<TEvInterconnect::TEvListNodes>());
            }
        }

        void Handle(TEvInterconnect::TEvNodesInfo::TPtr ev) {
            const auto& dyn = AppData()->DynamicNameserviceConfig;
            ui32 maxStaticNodeId = dyn ? dyn->MaxStaticNodeId : Max<ui32>();
            for (const auto& node : ev->Get()->Nodes) {
                if (node.NodeId <= maxStaticNodeId) {
                    Ctx.NodeIds.emplace(node.NodeId);
                }
            }
            for (TActorId actorId : std::exchange(Ctx.NodeIdsWaitQueue, {})) { // notify waiting actors
                TActivationContext::Send(IEventHandle::Create(TEvPrivate::EvNodeIdsObtained, 0, actorId, {}, {}, 0));
            }
            HandleNodeIdsObtained();
        }

        void HandleNodeIdsObtained() {
            NodeIdsUnprocessed = Ctx.NodeIds;
            IssueQueriesAndCheckIfDone();
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        void IssueQueriesAndCheckIfDone() {
            // Back off new queries only. A late reply can still complete the quorum.
            while (!RetryScheduled && QueriesInFlight.size() < MaxQueriesInFlight && IssueQuery())
            {}
            if (QueriesInFlight.empty()) { // nothing more to do
                ProcessResultAndFinish();
            }
        }

        bool IssueQuery() {
            auto issueQueryToNode = [this](ui32 nodeId) {
                YDB_LOG_DEBUG("TGroupResolverActor::IssueQuery",
                    {"marker", "NW80"},
                    {"groupId", GroupId},
                    {"nodeId", nodeId});

                // A new round can reach this node before its disconnect timer expires.
                PendingNodeRetries.erase(nodeId);

                // issue message to target node
                Send(MakeBlobStorageNodeWardenID(nodeId), new TEvNodeWardenQueryGroupInfo(GroupId),
                    IEventHandle::FlagSubscribeOnSession, nodeId);

                // mark this node as subscribed one
                SubscribedNodes.insert(nodeId);

                // register in flight request and push it into timeout queue
                const ui64 cookie = NextCookie++;
                QueriesInFlight.emplace(nodeId, cookie);
                QueryTimeoutQ.push_back(TQueryTimeout{TActivationContext::Monotonic() + QueryTimeout, nodeId, cookie});
                if (QueryTimeoutQ.size() == 1) {
                    Schedule(QueryTimeoutQ.front().Expires, NActors::NewEvent<TEvPrivate::TEvQueryTimeout>());
                }

                // remove this node from unprocessed node list
                NodeIdsUnprocessed.erase(nodeId);
            };

            // try to scan all nodes that are known to contains our group at a moment of time of near past
            auto& m = Ctx.StartedGroupIdToNodes;
            for (auto it = m.lower_bound(std::make_pair(GroupId, 0)); it != m.end() && it->first == GroupId; ++it) {
                const ui32 nodeId = it->second;
                if (NodeIdsUnprocessed.count(nodeId)) {
                    issueQueryToNode(nodeId);
                    return true;
                }
            }

            // check if we have the result and we have scanned all the nodes of the group
            if (const auto *result = GetResultingGroupInfo()) {
                std::unordered_set<ui32> needed;
                for (const auto& realm : result->GetRings()) {
                    for (const auto& domain : realm.GetFailDomains()) {
                        for (const auto& vdisk : domain.GetVDiskLocations()) {
                            needed.insert(vdisk.GetNodeID());
                        }
                    }
                }
                for (auto it = m.lower_bound(std::make_pair(GroupId, 0)); it != m.end() && it->first == GroupId; ++it) {
                    needed.erase(it->second);
                }
                if (needed.empty()) {
                    Y_DEBUG_ABORT_UNLESS(GetResultingGroupInfo());
                    return false; // information we have is quite conclusive, nothing more to scan
                }
            }

            // scan all nodes one-by-one
            for (ui32 nodeId : NodeIdsUnprocessed) {
                issueQueryToNode(nodeId);
                return true;
            }

            return false; // all nodes scanned, nothing more to do
        }

        void Handle(TEvNodeWardenGroupInfo::TPtr ev) {
            const ui32 nodeId = ev->Cookie;
            const auto& record = ev->Get()->Record;
            YDB_LOG_DEBUG("TGroupResolverActor::TEvNodeWardenGroupInfo",
                {"marker", "NW84"},
                {"groupId", GroupId},
                {"nodeId", nodeId},
                {"msg", ev->Get()->ToString()});

            // remove group<->node mapping for selected node and clear started groups vector
            auto& nodeInfo = Ctx.NodeInfo[nodeId];
            for (ui32 groupId : nodeInfo.StartedGroupIds) {
                const size_t num = Ctx.StartedGroupIdToNodes.erase(std::make_pair(groupId, nodeId));
                Y_ABORT_UNLESS(num);
            }
            nodeInfo.StartedGroupIds.clear();

            // fill in new started groups vector and create appropriate map
            bool trustworthy = false;
            for (ui32 groupId : record.GetStartedGroupIds()) {
                if (Ctx.StartedGroupIdToNodes.emplace(groupId, nodeId).second) {
                    nodeInfo.StartedGroupIds.push_back(groupId);
                }
                trustworthy |= groupId == GroupId; // the group we are looking for
            }

            if (trustworthy && record.HasGroup() && record.GetGroup().GetGroupID() == GroupId) { // remember group info
                GroupInfoReceived.emplace(nodeId, record.GetGroup());
            }

            QueriesInFlight.erase(nodeId);
            IssueQueriesAndCheckIfDone();
        }

        void HandleQueryTimeout() {
            const TMonotonic now = TActivationContext::Monotonic();
            std::deque<TQueryTimeout>::iterator it;
            for (it = QueryTimeoutQ.begin(); it != QueryTimeoutQ.end() && it->Expires <= now; ++it) {
                if (const auto inflightIt = QueriesInFlight.find(it->NodeId); inflightIt != QueriesInFlight.end() &&
                        inflightIt->second == it->Cookie) {
                    QueriesInFlight.erase(inflightIt);
                }
            }
            QueryTimeoutQ.erase(QueryTimeoutQ.begin(), it);
            if (!QueryTimeoutQ.empty()) {
                Schedule(QueryTimeoutQ.front().Expires, NActors::NewEvent<TEvPrivate::TEvQueryTimeout>());
            }
            IssueQueriesAndCheckIfDone();
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        const NKikimrBlobStorage::TGroupInfo *GetResultingGroupInfo() const {
            const NKikimrBlobStorage::TGroupInfo *result = nullptr;
            for (const auto& [nodeId, group] : GroupInfoReceived) {
                if (!result || result->GetGroupGeneration() < group.GetGroupGeneration()) {
                    result = &group;
                }
            }
            if (result) {
                TIntrusivePtr<TBlobStorageGroupInfo> info = TBlobStorageGroupInfo::Parse(*result, nullptr, nullptr);
                const auto& topology = info->GetTopology();
                TBlobStorageGroupInfo::TGroupVDisks received(&topology);
                for (ui32 i = 0; i < info->GetTotalVDisksNum(); ++i) {
                    const TActorId& actorId = info->GetActorId(i);
                    if (GroupInfoReceived.count(actorId.NodeId())) {
                        received |= {&topology, info->GetVDiskId(i)};
                    }
                }
                if (!TBlobStorageGroupInfo::CheckGeometryQuorumForGroup(received)) {
                    result = nullptr;
                }
            }
            return result;
        }

        void ProcessResultAndFinish() {
            if (auto *result = GetResultingGroupInfo()) {
                YDB_LOG_INFO("TGroupResolverActor::ProcessResultAndFinish",
                    {"marker", "NW86"},
                    {"groupId", GroupId},
                    {"result", *result});
                Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), NActors::NewEvent<TEvBlobStorage::TEvUpdateGroupInfo>(TGroupId::FromValue(GroupId),
                    result->GetGroupGeneration(), *result));
                PassAway();
            } else if (!RetryScheduled) {
                // No peer may host a VDisk of this group. Avoid polling all static nodes
                // at network speed while waiting for the controller to recover.
                RetryScheduled = true;
                Schedule(RetryDelay, NActors::NewEvent<TEvents::TEvWakeup>());
                RetryDelay = Min(RetryDelay * 2, TDuration::Seconds(1));
            }
        }

        void PassAway() {
            YDB_LOG_INFO("TGroupResolverActor::PassAway",
                {"marker", "NW81"},
                {"groupId", GroupId});
            for (ui32 nodeId : SubscribedNodes) {
                Send(TActivationContext::InterconnectProxy(nodeId), NActors::NewEvent<TEvents::TEvUnsubscribe>());
            }
            TActorBootstrapped::PassAway();
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        void Handle(TEvInterconnect::TEvNodeConnected::TPtr ev) {
            YDB_LOG_DEBUG("TGroupResolverActor::TEvNodeConnected",
                {"marker", "NW82"},
                {"groupId", GroupId},
                {"nodeId", ev->Get()->NodeId});
        }

        void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr ev) {
            const ui32 nodeId = ev->Get()->NodeId;
            YDB_LOG_DEBUG("TGroupResolverActor::TEvNodeDisconnected",
                {"marker", "NW83"},
                {"groupId", GroupId},
                {"nodeId", ev->Get()->NodeId});
            QueriesInFlight.erase(nodeId);
            const ui64 cookie = NextCookie++;
            PendingNodeRetries[nodeId] = cookie;
            NodeTimeoutQ.push_back(TNodeTimeout{TActivationContext::Monotonic() + NodeTimeout, nodeId, cookie});
            if (NodeTimeoutQ.size() == 1) {
                Schedule(NodeTimeoutQ.front().Expires, NActors::NewEvent<TEvPrivate::TEvNodeTimeout>());
            }
        }

        void HandleNodeTimeout() {
            const TMonotonic now = TActivationContext::Monotonic();
            std::deque<TNodeTimeout>::iterator it;
            for (it = NodeTimeoutQ.begin(); it != NodeTimeoutQ.end() && it->Expires <= now; ++it) {
                const auto retry = PendingNodeRetries.find(it->NodeId);
                if (retry != PendingNodeRetries.end() && retry->second == it->Cookie) {
                    PendingNodeRetries.erase(retry);
                    NodeIdsUnprocessed.insert(it->NodeId);
                }
            }
            NodeTimeoutQ.erase(NodeTimeoutQ.begin(), it);
            if (!NodeTimeoutQ.empty()) {
                Schedule(NodeTimeoutQ.front().Expires, NActors::NewEvent<TEvPrivate::TEvNodeTimeout>());
            }
            IssueQueriesAndCheckIfDone();
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        STRICT_STFUNC(StateWaitStart,
            cFunc(TEvents::TSystem::Wakeup, StartResolving);
            cFunc(TEvents::TSystem::Poison, PassAway);
        )

        STRICT_STFUNC(StateFunc,
            cFunc(TEvents::TSystem::Wakeup, StartResolving);
            hFunc(TEvInterconnect::TEvNodesInfo, Handle);
            cFunc(TEvPrivate::EvNodeIdsObtained, HandleNodeIdsObtained);

            hFunc(TEvNodeWardenGroupInfo, Handle);
            cFunc(TEvPrivate::EvQueryTimeout, HandleQueryTimeout);
            hFunc(TEvInterconnect::TEvNodeConnected, Handle);
            hFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
            cFunc(TEvPrivate::EvNodeTimeout, HandleNodeTimeout);
            cFunc(TEvents::TSystem::Poison, PassAway);
        )
    };

    IActor *TNodeWarden::CreateGroupResolverActor(ui32 groupId) {
        return new TGroupResolverActor(groupId, GroupResolverContext);
    }

    void TNodeWarden::Handle(TEvNodeWardenQueryGroupInfo::TPtr ev) {
        const auto& r = ev->Get()->Record;
        auto res = std::make_unique<TEvNodeWardenGroupInfo>();
        auto& record = res->Record;
        if (const auto it = Groups.find(r.GetGroupId()); it != Groups.end() && it->second.Group) {
            record.MutableGroup()->CopyFrom(*it->second.Group);
        }
        THashSet<TGroupId> groupsAdded;
        for (const auto& [key, value] : LocalVDisks) {
            if (const auto& r = value.RuntimeData; r && !r->DonorMode && !r->DDisk) {
                if (const auto& groupId = r->GroupInfo->GroupID; groupsAdded.insert(groupId).second) {
                    record.AddStartedGroupIds(groupId.GetRawId());
                }
            }
        }
        Send(ev->Sender, res.release(), 0, ev->Cookie);
    }

} // NKikimr
