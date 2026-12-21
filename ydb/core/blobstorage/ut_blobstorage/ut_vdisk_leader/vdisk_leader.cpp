#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>

#include <ydb/core/blobstorage/vdisk/leader/vdisk_leader_events.h>
#include <ydb/core/blobstorage/vdisk/leader/vdisk_leader_state.h>

#include <unordered_set>
#include <vector>

namespace NKikimr {
namespace {

using namespace NActors;

using TLeaderSnapshot = std::shared_ptr<const TVDiskLeaderStateSnapshot>;
using TRequestVote = TEvBlobStorage::TEvVDiskLeaderElectionRequestVote;
using TRequestVoteResult = TEvBlobStorage::TEvVDiskLeaderElectionRequestVoteResult;

bool IsLeaderWireEvent(ui32 type) {
    switch (type) {
        case TEvBlobStorage::EvVDiskLeaderElectionHello:
        case TEvBlobStorage::EvVDiskLeaderElectionHelloResult:
        case TEvBlobStorage::EvVDiskLeaderElectionRequestVote:
        case TEvBlobStorage::EvVDiskLeaderElectionRequestVoteResult:
        case TEvBlobStorage::EvVDiskLeaderElectionHeartbeat:
        case TEvBlobStorage::EvVDiskLeaderElectionHeartbeatResult:
        case TEvBlobStorage::EvVDiskLeaderElectionLeaderRemoved:
        case TEvBlobStorage::EvVDiskLeaderElectionStateReport:
            return true;
        default:
            return false;
    }
}

class TLeaderTest {
public:
    using TPrepare = std::function<void(TEnvironmentSetup&)>;

    explicit TLeaderTest(bool enabled = true, TBlobStorageGroupType erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            ui32 nodeCount = 9, TPrepare prepare = {})
        : Env(MakeSettings(enabled, erasure, nodeCount))
    {
        if (prepare) {
            prepare(Env);
        }
        Env.CreateBoxAndPool(1, 1);
        Info = Env.GetGroupInfo(Env.GetGroups().front());
    }

    void Settle() {
        Env.Sim(TDuration::Seconds(30));
    }

    template<typename T>
    void WaitUntil(T&& predicate, const char* message) {
        for (ui32 i = 0; i != 600 && !predicate(); ++i) {
            Env.Sim(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_C(predicate(), message);
    }

    TLeaderSnapshot GetSnapshot(ui32 orderNumber) {
        const TActorId front = Info->GetActorId(orderNumber);
        for (ui32 attempt = 0; attempt != 100; ++attempt) {
            const TActorId edge = Env.Runtime->AllocateEdgeActor(front.NodeId(), __FILE__, __LINE__);
            TAutoPtr<IEventHandle> event = IEventHandle::Create(front, edge, NActors::NewEvent<TEvGetSkeletonState>());
            event->Rewrite(TEvBlobStorage::EvForwardToSkeleton, front);
            Env.Runtime->Send(event, front.NodeId());
            auto result = Env.WaitForEdgeActorEvent<TEvGetSkeletonStateResult>(edge, false,
                Env.Runtime->GetClock() + TDuration::Seconds(1));
            Env.Runtime->DestroyActor(edge);
            if (result) {
                UNIT_ASSERT(result->Get()->LeaderState);
                return result->Get()->LeaderState;
            }
            Env.Sim(TDuration::MilliSeconds(100));
        }
        UNIT_FAIL("Skeleton state query must succeed");
        return {};
    }

    std::vector<TLeaderSnapshot> GetSnapshots(const std::unordered_set<ui32>& skipped = {}) {
        std::vector<TLeaderSnapshot> result;
        for (ui32 i = 0; i != Info->GetTotalVDisksNum(); ++i) {
            if (!skipped.contains(i) && !StoppedNodes.contains(Info->GetActorId(i).NodeId())) {
                result.push_back(GetSnapshot(i));
            }
        }
        return result;
    }

    std::optional<TVDiskLeaderToken> WaitForLeader(const std::unordered_set<ui32>& skipped = {}, ui64 minTerm = 0) {
        std::optional<TVDiskLeaderToken> leader;
        WaitUntil([&] {
            leader.reset();
            for (const auto& snapshot : GetSnapshots(skipped)) {
                if (!snapshot->LeaderToken || !snapshot->HasQuorum || snapshot->LeaderToken->Term < minTerm) {
                    return false;
                }
                if (leader && *leader != *snapshot->LeaderToken) {
                    return false;
                }
                leader = snapshot->LeaderToken;
            }
            return leader.has_value();
        }, "A single quorum-backed leader must be visible to every running VDisk");
        return leader;
    }

    ui32 GetLeaderOrder() {
        for (ui32 i = 0; i != Info->GetTotalVDisksNum(); ++i) {
            if (StoppedNodes.contains(Info->GetActorId(i).NodeId())) {
                continue;
            }
            const auto snapshot = GetSnapshot(i);
            if (snapshot->LeaderToken && snapshot->LeaderToken->LeaderId == Info->GetVDiskId(i)
                    && snapshot->HasQuorum) {
                return i;
            }
        }
        UNIT_FAIL("No local quorum-backed leader");
        return Max<ui32>();
    }

    ui32 GetFollowerOrder(ui32 leaderOrder) {
        for (ui32 i = 0; i != Info->GetTotalVDisksNum(); ++i) {
            const ui32 nodeId = Info->GetActorId(i).NodeId();
            if (i != leaderOrder && nodeId != Env.Settings.ControllerNodeId && !StoppedNodes.contains(nodeId)) {
                return i;
            }
        }
        UNIT_FAIL("No suitable follower");
        return Max<ui32>();
    }

    ui32 GetOrderOnNode(ui32 nodeId) {
        for (ui32 i = 0; i != Info->GetTotalVDisksNum(); ++i) {
            if (Info->GetActorId(i).NodeId() == nodeId) {
                return i;
            }
        }
        UNIT_FAIL("No group member on the requested node");
        return Max<ui32>();
    }

    void Stop(ui32 orderNumber) {
        const ui32 nodeId = Info->GetActorId(orderNumber).NodeId();
        StoppedNodes.insert(nodeId);
        Env.StopNode(nodeId);
    }

    void Start(ui32 orderNumber) {
        const ui32 nodeId = Info->GetActorId(orderNumber).NodeId();
        Env.StartNode(nodeId);
        StoppedNodes.erase(nodeId);
    }

    void RestartVDisk(ui32 orderNumber) {
        ui32 nodeId, pdiskId;
        std::tie(nodeId, pdiskId, std::ignore) = DecomposeVDiskServiceId(Info->GetActorId(orderNumber));
        Env.Runtime->Send(IEventHandle::Create(MakeBlobStorageNodeWardenID(nodeId), {},
            NActors::NewEvent<TEvBlobStorage::TEvAskRestartVDisk>(pdiskId, Info->GetVDiskId(orderNumber))), nodeId);
    }

    ui32 CheckReadiness(ui32 orderNumber) {
        const TActorId front = Info->GetActorId(orderNumber);
        const TActorId edge = Env.Runtime->AllocateEdgeActor(front.NodeId(), __FILE__, __LINE__);
        auto request = std::make_unique<TEvBlobStorage::TEvVCheckReadiness>();
        VDiskIDFromVDiskID(Info->GetVDiskId(orderNumber), request->Record.MutableVDiskID());
        Env.Runtime->Send(IEventHandle::Create(front, edge, request.release()), front.NodeId());
        auto result = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVCheckReadinessResult>(edge, false,
            Env.Runtime->GetClock() + TDuration::Seconds(5));
        Env.Runtime->DestroyActor(edge);
        if (!result) {
            return 0;
        }
        return result->Get()->Record.GetStatus() == NKikimrProto::OK
            ? result->Get()->Record.GetLeaderElectionProtocolVersion() : 0;
    }

    void WaitForPeerState(ui32 leaderOrder, ui32 peerOrder, bool connected) {
        WaitUntil([&] {
            const auto snapshot = GetSnapshot(leaderOrder);
            const auto it = snapshot->VDiskStates.find(TVDiskIdShort(Info->GetVDiskId(peerOrder)));
            return snapshot->LeaderToken && snapshot->LeaderToken->LeaderId == Info->GetVDiskId(leaderOrder)
                && snapshot->HasQuorum && it != snapshot->VDiskStates.end() && it->second.Connected == connected;
        }, connected ? "The restarted peer must reconnect" : "The stopped peer must be disconnected");
    }

    struct TLeaderCounters {
        ui64 IsLeader;
        ui64 HasQuorum;
        ui64 Term;
        ui64 ConnectedPeers;
    };

    TLeaderCounters GetLeaderCounters(ui32 orderNumber) {
        const auto base = Env.FetchBaseConfig();
        const TActorId actor = Info->GetActorId(orderNumber);
        for (const auto& vslot : base.GetVSlot()) {
            const auto& id = vslot.GetVSlotId();
            if (MakeBlobStorageVDiskID(id.GetNodeId(), id.GetPDiskId(), id.GetVSlotId()) != actor) {
                continue;
            }
            auto counters = GetServiceCounters(Env.Runtime->GetNode(id.GetNodeId())->AppData->Counters, "vdisks");
            for (const auto& [name, value] : std::initializer_list<std::pair<TString, TString>>{
                    {"storagePool", Env.StoragePoolName},
                    {"group", Sprintf("%09" PRIu32, Info->GroupID.GetRawId())},
                    {"orderNumber", Sprintf("%02" PRIu32, orderNumber)},
                    {"pdisk", Sprintf("%09" PRIu32, id.GetPDiskId())},
                    {"media", "rot"}}) {
                counters = counters->FindSubgroup(name, value);
                UNIT_ASSERT(counters);
            }
            counters = counters->FindSubgroup("subsystem", "leader");
            UNIT_ASSERT(counters);
            return {
                .IsLeader = static_cast<ui64>(counters->GetCounter("IsLeader", false)->Val()),
                .HasQuorum = static_cast<ui64>(counters->GetCounter("HasQuorum", false)->Val()),
                .Term = static_cast<ui64>(counters->GetCounter("Term", false)->Val()),
                .ConnectedPeers = static_cast<ui64>(counters->GetCounter("ConnectedPeers", false)->Val()),
            };
        }
        UNIT_FAIL("No VSlot for the requested group member");
        return {};
    }

    TIntrusivePtr<TBlobStorageGroupInfo> MakeNextGeneration(std::optional<ui32> excludedRealm = {}) {
        const auto& oldTopology = Info->GetTopology();
        TBlobStorageGroupInfo::TTopology topology(Info->Type, oldTopology.GetTotalFailRealmsNum(),
            oldTopology.GetNumFailDomainsPerFailRealm(), oldTopology.GetNumVDisksPerFailDomain());
        TBlobStorageGroupInfo::TDynamicInfo dynamic(Info->GroupID, Info->GroupGeneration + 1);
        dynamic.ServiceIdForOrderNumber = Info->GetDynamicInfo().ServiceIdForOrderNumber;
        dynamic.Mirror3dcState = Info->GetMirror3dcState();
        if (excludedRealm) {
            dynamic.Mirror3dcState.State = NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2;
            dynamic.Mirror3dcState.FailRealmStates[*excludedRealm] = NKikimrBlobStorage::TDataCenterState::EXCLUDED;
        }
        return new TBlobStorageGroupInfo(std::move(topology), std::move(dynamic), Env.StoragePoolName,
            {}, Info->GetDeviceType(), Info->GroupSizeInUnits);
    }

    void SendGeneration(const TIntrusivePtr<TBlobStorageGroupInfo>& info) {
        for (ui32 i = 0; i != info->GetTotalVDisksNum(); ++i) {
            const TActorId front = info->GetActorId(i);
            Env.Runtime->Send(IEventHandle::Create(front, {}, NActors::NewEvent<TEvVGenerationChange>(info->GetVDiskId(i), info)),
                front.NodeId());
        }
        Info = info;
    }

    void CaptureFirstHeartbeat() {
        Env.Runtime->FilterFunction = [this](ui32, std::unique_ptr<IEventHandle>& event) {
            if (!CapturedHeartbeat && event->GetTypeRewrite() == TEvBlobStorage::EvVDiskLeaderElectionHeartbeat) {
                CapturedHeartbeat = std::move(event);
                return false;
            }
            return true;
        };
        WaitUntil([&] { return CapturedHeartbeat != nullptr; }, "An old-generation heartbeat must be captured");
    }

    void ReplayCapturedHeartbeat() {
        auto event = std::exchange(CapturedHeartbeat, nullptr);
        const ui32 recipientNode = event->GetRecipientRewrite().NodeId();
        Env.Runtime->FilterFunction = {};
        Env.Runtime->Send(event.release(), recipientNode);
        Env.Sim(TDuration::Seconds(2));
    }

    TEnvironmentSetup Env;
    TIntrusivePtr<TBlobStorageGroupInfo> Info;
    std::unordered_set<ui32> StoppedNodes;
    std::unique_ptr<IEventHandle> CapturedHeartbeat;

private:
    static TEnvironmentSetup::TSettings MakeSettings(bool enabled, TBlobStorageGroupType erasure, ui32 nodeCount) {
        TFeatureFlags flags;
        flags.SetEnableVDiskLeaderElection(enabled);
        return {
            .NodeCount = nodeCount,
            .Erasure = erasure,
            .ControllerNodeId = nodeCount,
            .FeatureFlags = flags,
        };
    }
};

Y_UNIT_TEST_SUITE(VDiskLeaderIntegration) {

Y_UNIT_TEST(HealthyElectionCollectsReadyStates) {
    TLeaderTest test;
    test.Settle();
    for (ui32 i = 0; i != test.Info->GetTotalVDisksNum(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL(test.CheckReadiness(i), VDiskLeaderElectionProtocolVersion);
    }
    const auto leader = test.WaitForLeader();
    const ui32 leaderOrder = test.GetLeaderOrder();
    UNIT_ASSERT_VALUES_EQUAL(leader->LeaderId, test.Info->GetVDiskId(leaderOrder));

    const auto snapshot = test.GetSnapshot(leaderOrder);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->VDiskStates.size(), test.Info->GetTotalVDisksNum());
    for (ui32 i = 0; i != test.Info->GetTotalVDisksNum(); ++i) {
        const auto it = snapshot->VDiskStates.find(TVDiskIdShort(test.Info->GetVDiskId(i)));
        UNIT_ASSERT(it != snapshot->VDiskStates.end());
        UNIT_ASSERT(it->second.Connected);
        NKikimrBlobStorage::TVDiskOperatingState state;
        UNIT_ASSERT(it->second.State.UnpackTo(&state));
        UNIT_ASSERT_VALUES_EQUAL(state.GetStatus(), NKikimrBlobStorage::READY);
    }
    const auto counters = test.GetLeaderCounters(leaderOrder);
    UNIT_ASSERT_VALUES_EQUAL(counters.IsLeader, 1u);
    UNIT_ASSERT_VALUES_EQUAL(counters.HasQuorum, 1u);
    UNIT_ASSERT_VALUES_EQUAL(counters.Term, leader->Term);
    UNIT_ASSERT_VALUES_EQUAL(counters.ConnectedPeers, test.Info->GetTotalVDisksNum() - 1);
    UNIT_ASSERT_VALUES_EQUAL(test.CheckReadiness(leaderOrder), VDiskLeaderElectionProtocolVersion);
}

Y_UNIT_TEST(PDiskErrorClearsLeaderCountersWhileTheNodeIsRunning) {
    TLeaderTest test;
    const auto oldLeader = test.WaitForLeader();
    const ui32 order = test.GetLeaderOrder();
    UNIT_ASSERT_VALUES_EQUAL(test.GetLeaderCounters(order).IsLeader, 1u);
    ui32 nodeId, pdiskId;
    std::tie(nodeId, pdiskId, std::ignore) = DecomposeVDiskServiceId(test.Info->GetActorId(order));
    test.Env.Runtime->Send(IEventHandle::Create(EvBecomeError, 0, MakeBlobStoragePDiskID(nodeId, pdiskId),
        {}, nullptr, 0), nodeId);

    test.WaitUntil([&] { return !test.CheckReadiness(order); }, "The failed VDisk must leave ready state");
    const auto replacement = test.WaitForLeader({order}, oldLeader->Term + 1);
    UNIT_ASSERT(replacement->LeaderId != test.Info->GetVDiskId(order));
    const auto counters = test.GetLeaderCounters(order);
    UNIT_ASSERT_VALUES_EQUAL(counters.IsLeader, 0u);
    UNIT_ASSERT_VALUES_EQUAL(counters.HasQuorum, 0u);
    UNIT_ASSERT_VALUES_EQUAL(counters.Term, 0u);
    UNIT_ASSERT_VALUES_EQUAL(counters.ConnectedPeers, 0u);
}

Y_UNIT_TEST(LeaderRestartReelectsAndRejoins) {
    TLeaderTest test;
    test.Settle();
    const auto oldLeader = test.WaitForLeader();
    const ui32 oldLeaderOrder = test.GetLeaderOrder();
    test.Stop(oldLeaderOrder);

    const auto newLeader = test.WaitForLeader({}, oldLeader->Term + 1);
    UNIT_ASSERT(newLeader->LeaderId != oldLeader->LeaderId);
    test.Start(oldLeaderOrder);
    const auto stable = test.WaitForLeader();
    UNIT_ASSERT(*stable == *newLeader);
    test.WaitForPeerState(test.GetLeaderOrder(), oldLeaderOrder, true);
}

Y_UNIT_TEST(VDiskOnlyRestartRejoinsAfterPendingMembership) {
    const ui32 targetNode = 2;
    ui64 previousRunGuid = 0;
    bool blockVotes = true;
    TLeaderTest test(true, TBlobStorageGroupType::Erasure4Plus2Block, 8, [&](TEnvironmentSetup& env) {
        env.Runtime->FilterFunction = [&](ui32 recipientNode, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvBlobStorage::EvVDiskLeaderElectionHello
                    && event->Sender.NodeId() == targetNode && !previousRunGuid) {
                previousRunGuid = event->Get<TEvBlobStorage::TEvVDiskLeaderElectionHello>()->Record.GetRunGuid();
            }
            if (blockVotes && event->GetTypeRewrite() == TEvBlobStorage::EvVDiskLeaderElectionRequestVote
                    && (recipientNode == targetNode || event->Sender.NodeId() == targetNode)) {
                return false;
            }
            if (event->GetTypeRewrite() == TEvBlobStorage::EvVDiskLeaderElectionHeartbeatResult
                    && event->Sender.NodeId() == targetNode
                    && event->Get<TEvBlobStorage::TEvVDiskLeaderElectionHeartbeatResult>()->Record.GetRunGuid()
                        == previousRunGuid) {
                return false;
            }
            return true;
        };
    });
    const ui32 targetOrder = test.GetOrderOnNode(targetNode);
    test.Settle();
    UNIT_ASSERT(previousRunGuid);

    ui32 leaderOrder = Max<ui32>();
    test.WaitUntil([&] {
        for (ui32 i = 0; i != test.Info->GetTotalVDisksNum(); ++i) {
            if (i == targetOrder) {
                continue;
            }
            const auto snapshot = test.GetSnapshot(i);
            if (snapshot->LeaderToken && snapshot->HasQuorum
                    && snapshot->LeaderToken->LeaderId == test.Info->GetVDiskId(i)) {
                leaderOrder = i;
                return true;
            }
        }
        return false;
    }, "A leader must win without the withheld vote");

    test.WaitUntil([&] {
        const auto snapshot = test.GetSnapshot(leaderOrder);
        const auto it = snapshot->VDiskStates.find(TVDiskIdShort(test.Info->GetVDiskId(targetOrder)));
        return it == snapshot->VDiskStates.end() || !it->second.Connected;
    }, "The old peer run must remain outside leader membership");

    blockVotes = false;
    test.RestartVDisk(targetOrder);
    test.WaitForPeerState(leaderOrder, targetOrder, true);
    const auto snapshot = test.GetSnapshot(leaderOrder);
    const auto& peer = snapshot->VDiskStates.at(TVDiskIdShort(test.Info->GetVDiskId(targetOrder)));
    UNIT_ASSERT(peer.RunGuid != previousRunGuid);
    test.Env.Runtime->FilterFunction = {};
}

Y_UNIT_TEST(FollowerRejoinAndRequiredPeerLoss) {
    TLeaderTest test;
    test.Settle();
    const auto leader = test.WaitForLeader();
    const ui32 leaderOrder = test.GetLeaderOrder();
    const ui32 follower = test.GetFollowerOrder(leaderOrder);
    test.Stop(follower);
    test.WaitForPeerState(leaderOrder, follower, false);
    UNIT_ASSERT(*test.WaitForLeader() == *leader);
    test.Start(follower);
    test.WaitForPeerState(leaderOrder, follower, true);

    std::unordered_set<ui32> stopped{follower};
    test.Stop(follower);
    while (stopped.size() != 3) {
        const ui32 order = test.GetFollowerOrder(leaderOrder);
        stopped.insert(order);
        test.Stop(order);
    }
    test.Env.Sim(TDuration::Zero());
    UNIT_ASSERT(!test.GetSnapshot(leaderOrder)->LeaderToken);
    test.WaitUntil([&] {
        for (const auto& snapshot : test.GetSnapshots()) {
            if (snapshot->LeaderToken) {
                return false;
            }
        }
        return true;
    }, "Losing a required connected peer must remove the old leader without waiting for a new election");
}

Y_UNIT_TEST(ReassignmentFencesOldLeaderHeartbeat) {
    TLeaderTest test;
    test.Settle();
    const auto oldLeader = test.WaitForLeader();
    test.CaptureFirstHeartbeat();

    std::set<ui32> groupNodes;
    for (ui32 i = 0; i != test.Info->GetTotalVDisksNum(); ++i) {
        groupNodes.insert(test.Info->GetActorId(i).NodeId());
    }
    std::optional<ui32> spare;
    std::optional<ui32> sparePDisk;
    const auto baseConfig = test.Env.FetchBaseConfig();
    for (const auto& pdisk : baseConfig.GetPDisk()) {
        if (!groupNodes.contains(pdisk.GetNodeId())) {
            spare = pdisk.GetNodeId();
            sparePDisk = pdisk.GetPDiskId();
            break;
        }
    }
    UNIT_ASSERT(sparePDisk);
    const ui32 moved = test.GetFollowerOrder(test.GetLeaderOrder());
    const TVDiskID disk = test.Info->GetVDiskId(moved);
    NKikimrBlobStorage::TConfigRequest request;
    request.SetIgnoreGroupFailModelChecks(true);
    request.SetIgnoreDegradedGroupsChecks(true);
    auto* command = request.AddCommand()->MutableReassignGroupDisk();
    command->SetGroupId(test.Info->GroupID.GetRawId());
    command->SetGroupGeneration(test.Info->GroupGeneration);
    command->SetFailRealmIdx(disk.FailRealm);
    command->SetFailDomainIdx(disk.FailDomain);
    command->SetVDiskIdx(disk.VDisk);
    command->MutableTargetPDiskId()->SetNodeId(*spare);
    command->MutableTargetPDiskId()->SetPDiskId(*sparePDisk);
    const auto response = test.Env.Invoke(request);
    UNIT_ASSERT(response.GetSuccess());
    UNIT_ASSERT(response.GetStatus(0).GetSuccess());
    test.Info = test.Env.GetGroupInfo(test.Info->GroupID.GetRawId());
    UNIT_ASSERT(test.Info->GroupGeneration > oldLeader->LeaderId.GroupGeneration);
    const auto current = test.WaitForLeader();
    UNIT_ASSERT_VALUES_EQUAL(current->LeaderId.GroupGeneration, test.Info->GroupGeneration);

    test.ReplayCapturedHeartbeat();
    UNIT_ASSERT(*test.WaitForLeader() == *current);
}

Y_UNIT_TEST(Mirror3dcRealmChangeUsesCurrentGroupInfo) {
    TLeaderTest test(true, TBlobStorageGroupType::ErasureMirror3dc, 12);
    test.Settle();
    for (ui32 i = 0; i != test.Info->GetTotalVDisksNum(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL(test.CheckReadiness(i), VDiskLeaderElectionProtocolVersion);
    }
    const auto oldLeader = test.WaitForLeader();
    test.CaptureFirstHeartbeat();

    auto next = test.MakeNextGeneration(0);
    test.SendGeneration(next);
    std::unordered_set<ui32> excluded;
    for (ui32 i = 0; i != next->GetTotalVDisksNum(); ++i) {
        if (next->GetVDiskId(i).FailRealm == 0) {
            excluded.insert(i);
        }
    }
    const auto current = test.WaitForLeader(excluded);
    UNIT_ASSERT_VALUES_EQUAL(current->LeaderId.GroupGeneration, next->GroupGeneration);
    UNIT_ASSERT(current->LeaderId.GroupGeneration > oldLeader->LeaderId.GroupGeneration);
    UNIT_ASSERT(current->LeaderId.FailRealm != 0);
    for (const ui32 order : excluded) {
        UNIT_ASSERT(!test.GetSnapshot(order)->LeaderToken);
    }

    test.ReplayCapturedHeartbeat();
    UNIT_ASSERT(*test.WaitForLeader(excluded) == *current);
}

Y_UNIT_TEST(DisabledAndIncapablePeersReceiveNoElectionWireEvents) {
    ui32 disabledWireEvents = 0;
    ui32 disabledElectionWrites = 0;
    {
        TLeaderTest test(false, TBlobStorageGroupType::Erasure4Plus2Block, 8, [&](TEnvironmentSetup& env) {
            env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
                disabledWireEvents += IsLeaderWireEvent(event->GetTypeRewrite());
                if (event->GetTypeRewrite() == TEvBlobStorage::EvLog) {
                    const auto* log = event->Get<NPDisk::TEvLog>();
                    if (log->Signature.GetUnmasked() == TLogSignature::SignatureMetadata) {
                        NKikimrVDiskData::TMetadataEntryPoint metadata;
                        UNIT_ASSERT(metadata.ParseFromArray(log->Data.GetData(), log->Data.GetSize()));
                        disabledElectionWrites += metadata.HasElection();
                    }
                }
                return true;
            };
        });
        test.Settle();
        for (ui32 i = 0; i != test.Info->GetTotalVDisksNum(); ++i) {
            UNIT_ASSERT(!test.GetSnapshot(i)->LeaderToken);
            UNIT_ASSERT_VALUES_EQUAL(test.CheckReadiness(i), 0u);
        }
        UNIT_ASSERT_VALUES_EQUAL(disabledWireEvents, 0u);
        UNIT_ASSERT_VALUES_EQUAL(disabledElectionWrites, 0u);
    }

    const ui32 oldNode = 2;
    ui32 wireEventsToOld = 0;
    TLeaderTest test(true, TBlobStorageGroupType::Erasure4Plus2Block, 8, [&](TEnvironmentSetup& env) {
        env.Runtime->FilterFunction = [&](ui32 recipientNode, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvBlobStorage::EvVCheckReadinessResult
                    && event->Sender.NodeId() == oldNode) {
                event->Get<TEvBlobStorage::TEvVCheckReadinessResult>()->Record.SetLeaderElectionProtocolVersion(0);
            }
            if (IsLeaderWireEvent(event->GetTypeRewrite())) {
                if (recipientNode == oldNode) {
                    ++wireEventsToOld;
                }
                if (recipientNode == oldNode || event->Sender.NodeId() == oldNode) {
                    return false;
                }
            }
            return true;
        };
    });
    const ui32 oldOrder = test.GetOrderOnNode(oldNode);
    test.Settle();
    UNIT_ASSERT_VALUES_EQUAL(test.CheckReadiness(oldOrder), 0u);
    UNIT_ASSERT_VALUES_EQUAL(wireEventsToOld, 0u);
}

Y_UNIT_TEST(PersistedVoteRejectsConflictingSameTermRequestAfterRestart) {
    const ui32 targetNode = 2;
    std::vector<NKikimrBlobStorage::TEvVDiskLeaderElectionRequestVote> requests;
    std::optional<NKikimrBlobStorage::TEvVDiskLeaderElectionRequestVote> savedRequest;
    std::optional<ui64> crashLsn;
    bool crashObserved = false;
    TLeaderTest test(true, TBlobStorageGroupType::Erasure4Plus2Block, 8, [&](TEnvironmentSetup& env) {
        env.Runtime->FilterFunction = [&](ui32 recipientNode, std::unique_ptr<IEventHandle>& event) {
            if (recipientNode != targetNode || crashObserved) {
                return true;
            }
            if (event->GetTypeRewrite() == TEvBlobStorage::EvVDiskLeaderElectionRequestVote) {
                requests.push_back(event->Get<TRequestVote>()->Record);
            }
            if (event->GetTypeRewrite() == TEvBlobStorage::EvLog) {
                const auto* log = event->Get<NPDisk::TEvLog>();
                if (log->Signature.GetUnmasked() == TLogSignature::SignatureMetadata) {
                    NKikimrVDiskData::TMetadataEntryPoint metadata;
                    UNIT_ASSERT(metadata.ParseFromArray(log->Data.GetData(), log->Data.GetSize()));
                    if (metadata.HasElection() && metadata.GetElection().HasVotedFor()) {
                        for (const auto& request : requests) {
                            if (metadata.GetElection().GetCurrentTerm() == request.GetTerm()
                                    && VDiskIDFromVDiskID(metadata.GetElection().GetVotedFor())
                                        == VDiskIDFromVDiskID(request.GetSourceVDiskID())
                                    && metadata.GetElection().GetCandidateRunGuid() == request.GetRunGuid()) {
                                savedRequest = request;
                                crashLsn = log->Lsn;
                                break;
                            }
                        }
                    }
                }
            }
            if (crashLsn && event->GetTypeRewrite() == TEvBlobStorage::EvLogResult) {
                const auto* result = event->Get<NPDisk::TEvLogResult>();
                for (const auto& item : result->Results) {
                    if (item.Lsn == *crashLsn) {
                        crashObserved = true;
                        return false;
                    }
                }
            }
            return true;
        };
    });
    const ui32 targetOrder = test.GetOrderOnNode(targetNode);
    test.WaitUntil([&] { return test.CheckReadiness(targetOrder) == VDiskLeaderElectionProtocolVersion; },
        "The participant must be ready to receive a vote request");
    if (!crashObserved) {
        auto request = std::make_unique<TRequestVote>();
        auto& record = request->Record;
        record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
        VDiskIDFromVDiskID(test.Info->GetVDiskId((targetOrder + 1) % test.Info->GetTotalVDisksNum()),
            record.MutableSourceVDiskID());
        VDiskIDFromVDiskID(test.Info->GetVDiskId(targetOrder), record.MutableTargetVDiskID());
        record.SetRunGuid(0x1000000000000000ULL);
        record.SetCookie(12345);
        record.SetTerm(1000);
        const TActorId edge = test.Env.Runtime->AllocateEdgeActor(targetNode, __FILE__, __LINE__);
        test.Env.Runtime->Send(IEventHandle::Create(test.Info->GetActorId(targetOrder), edge, request.release()),
            targetNode);
    }
    test.WaitUntil([&] { return crashObserved; }, "A remote vote must be persisted before the simulated crash");
    UNIT_ASSERT(savedRequest);

    test.Stop(targetOrder);
    test.Start(targetOrder);
    test.WaitUntil([&] { return test.CheckReadiness(targetOrder) == VDiskLeaderElectionProtocolVersion; },
        "The restarted participant must become ready");

    auto request = std::make_unique<TRequestVote>();
    request->Record.CopyFrom(*savedRequest);
    request->Record.SetRunGuid(savedRequest->GetRunGuid() + 1);
    const TActorId edge = test.Env.Runtime->AllocateEdgeActor(targetNode, __FILE__, __LINE__);
    test.Env.Runtime->Send(IEventHandle::Create(test.Info->GetActorId(targetOrder), edge, request.release(), 0, 900),
        targetNode);
    auto result = test.Env.WaitForEdgeActorEvent<TRequestVoteResult>(edge, false,
        test.Env.Runtime->GetClock() + TDuration::Seconds(5));
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetTerm(), savedRequest->GetTerm());
    UNIT_ASSERT(!result->Get()->Record.GetVoteGranted());
    test.Env.Runtime->FilterFunction = {};
}

} // Y_UNIT_TEST_SUITE(VDiskLeaderIntegration)

} // namespace
} // namespace NKikimr
