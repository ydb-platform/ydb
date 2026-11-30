#include <ydb/core/base/nameservice.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/cms/cms.h>

namespace NKikimr::NCmsTest {
namespace {

using namespace NCms;
using namespace NKikimrCms;
using namespace NNodeWhiteboard;
using namespace NConsole;

class TBootstrapConfigDispatcher : public TActorBootstrapped<TBootstrapConfigDispatcher> {
public:
    void Bootstrap() {
        Become(&TBootstrapConfigDispatcher::StateWork);
    }

    void Handle(TEvConfigsDispatcher::TEvGetConfigRequest::TPtr& ev) {
        auto response = std::make_unique<TEvConfigsDispatcher::TEvGetConfigResponse>();
        response->Config = std::make_shared<NKikimrConfig::TAppConfig>();
        Send(ev->Sender, response.release(), 0, ev->Cookie);
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvConfigsDispatcher::TEvGetConfigRequest, Handle);
        }
    }
};

void PauseAcceptorReplication(TVDiskConfig& config) {
    // Original disks can finish bootstrap; only the new copy waits for the test.
    config.ReplPausedAtStart = !config.BaseInfo.DonorDiskIds.empty();
}

void DisableAutomaticReassignment(ui32, TNodeWardenConfig& config) {
    config.SelfManagementConfig->SetAutomaticStaticGroupManagement(false);
    config.SelfManagementConfig->SetAutomaticStateStorageManagement(false);
    config.SelfManagementConfig->SetAutomaticStateStorageBoardManagement(false);
    config.SelfManagementConfig->SetAutomaticSchemeBoardManagement(false);
    // Keep State Storage on the controller node so its quorum cannot mask a
    // BlobStorage availability problem on the donor or the failed part holders.
    config.DomainsConfig = std::make_unique<NKikimrConfig::TDomainsConfig>();
    auto& storage = *config.DomainsConfig->AddStateStorage();
    storage.SetSSId(1);
    storage.MutableRing()->SetNToSelect(1);
    storage.MutableRing()->AddNode(1);
}

TNodeLocation GetLocation(ui32 nodeId) {
    NActorsInterconnect::TNodeLocation location;
    location.SetDataCenter("dc");
    location.SetRack(ToString(nodeId));
    location.SetUnit(ToString(nodeId));
    return TNodeLocation(location);
}

class TStaticDonorTest {
    TEnvironmentSetup Env{{
        .NodeCount = 10,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        .ConfigPreprocessor = DisableAutomaticReassignment,
        .VDiskConfigPreprocessor = PauseAcceptorReplication,
        .LocationGenerator = GetLocation,
        .SelfManagementConfig = true,
        .AutomaticBootstrap = true,
    }};
    const TString Data = TString(4096, 'd');
    const TLogoBlobID BlobId{100500, 1, 1, 0, static_cast<ui32>(Data.size()), 0};
    TActorId Edge;
    TVDiskID DonorId;
    TActorId DonorActor;
    TVDiskID AcceptorId;
    TActorId AcceptorActor;
    TVector<ui32> FailedNodes;

    void RegisterWhiteboard(ui32 nodeId) {
        auto& runtime = *Env.Runtime;
        auto& appData = *runtime.GetNode(nodeId)->AppData;
        appData.DynamicNameserviceConfig = new TDynamicNameserviceConfig();
        appData.DynamicNameserviceConfig->MaxStaticNodeId = 10;
        appData.DynamicNameserviceConfig->MinDynamicNodeId = 11;
        appData.DynamicNameserviceConfig->MaxDynamicNodeId = 20;
        runtime.RegisterService(MakeNodeWhiteboardServiceId(nodeId),
            runtime.Register(CreateNodeWhiteboardService(), nodeId));
        runtime.RegisterService(MakeConfigsDispatcherID(nodeId),
            runtime.Register(new TBootstrapConfigDispatcher(), nodeId));
    }

    void ReportMockPDisks() {
        // Mock PDisks do not publish Whiteboard health. VDisk state and placement
        // come from the real VDisks and BSC, including the donor and replication.
        const auto baseConfig = Env.FetchBaseConfig();
        for (const auto& pdisk : baseConfig.GetPDisk()) {
            auto update = std::make_unique<TEvWhiteboard::TEvPDiskStateUpdate>();
            update->Record.SetPDiskId(pdisk.GetPDiskId());
            update->Record.SetState(NKikimrBlobStorage::TPDiskState::Normal);
            Env.Runtime->Send(new IEventHandle(MakeNodeWhiteboardServiceId(pdisk.GetNodeId()), Edge,
                update.release()), Edge.NodeId());
        }
    }

    void StartCms() {
        auto& runtime = *Env.Runtime;
        runtime.CreateTestBootstrapper(TTestActorSystem::CreateTestTabletInfo(MakeCmsID(), TTabletTypes::Cms,
            TBlobStorageGroupType::Erasure4Plus2Block, 0, 3), CreateCms, 1);
        auto request = std::make_unique<TEvCms::TEvSetConfigRequest>();
        auto& config = *request->Record.MutableConfig();
        config.MutableTenantLimits()->SetDisabledNodesRatioLimit(0);
        config.MutableClusterLimits()->SetDisabledNodesRatioLimit(0);
        config.MutableSentinelConfig()->SetEnable(true);
        config.MutableSentinelConfig()->SetDryRun(true);
        config.MutableSentinelConfig()->SetEvictVDisksStatus(NKikimrCms::TCmsConfig::TSentinelConfig::FAULTY);
        runtime.SendToPipe(MakeCmsID(), Edge, request.release(), 0, TTestActorSystem::GetPipeConfigWithRetries());
        auto response = Env.WaitForEdgeActorEvent<TEvCms::TEvSetConfigResponse>(Edge, false,
            Env.Now() + TDuration::Minutes(1));
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus().GetCode(), TStatus::OK);
    }

    void WriteBlob() {
        Env.Runtime->WrapInActorContext(Edge, [&] {
            SendToBSProxy(Edge, 0, new TEvBlobStorage::TEvPut(BlobId, Data, Env.Now() + TDuration::Seconds(30)));
        });
        auto response = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(Edge, false,
            Env.Now() + TDuration::Seconds(30));
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, NKikimrProto::OK, response->Get()->ToString());
    }

    void CheckReadable(const TString& phase) {
        Env.Runtime->WrapInActorContext(Edge, [&] {
            SendToBSProxy(Edge, 0, new TEvBlobStorage::TEvGet(BlobId, 0, 0, Env.Now() + TDuration::Seconds(30),
                NKikimrBlobStorage::FastRead));
        });
        auto response = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(Edge, false,
            Env.Now() + TDuration::Seconds(35));
        UNIT_ASSERT_C(response, phase + ": read timed out");
        const auto& result = *response->Get();
        UNIT_ASSERT_VALUES_EQUAL_C(result.Status, NKikimrProto::OK, phase + ": " + result.ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.ResponseSz, 1);
        UNIT_ASSERT_VALUES_EQUAL_C(result.Responses[0].Status, NKikimrProto::OK, phase + ": " + result.ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.Responses[0].Buffer.ConvertToString(), Data);
    }

    void MoveVDisk(bool degraded) {
        const auto info = Env.GetGroupInfo(0);
        UNIT_ASSERT(info);
        TBlobStorageGroupInfo::TVDiskIds ids;
        TBlobStorageGroupInfo::TServiceIds actors;
        info->PickSubgroup(BlobId.Hash(), &ids, &actors);
        // Pick three primary part holders, keeping the CMS/BSC node alive.
        for (ui32 i = 0; i < info->Type.TotalPartCount(); ++i) {
            if (actors[i].NodeId() == 1) {
                continue;
            }
            if (!DonorActor) {
                DonorActor = actors[i];
                DonorId = ids[i];
            } else if (degraded && FailedNodes.size() < 2) {
                FailedNodes.push_back(actors[i].NodeId());
            }
        }
        UNIT_ASSERT(DonorActor);
        UNIT_ASSERT_VALUES_EQUAL(FailedNodes.size(), degraded ? 2 : 0);
        Env.WaitForSync(info, BlobId);

        auto request = std::make_unique<NStorage::TEvNodeConfigInvokeOnRoot>();
        auto& command = *request->Record.MutableReassignGroupDisk();
        VDiskIDFromVDiskID(DonorId, command.MutableVDiskId());
        command.SetConvertToDonor(true);
        THashSet<ui32> usedNodes;
        for (ui32 i = 0; i < info->GetTotalVDisksNum(); ++i) {
            usedNodes.insert(info->GetActorId(i).NodeId());
        }
        const auto baseConfig = Env.FetchBaseConfig();
        for (const auto& pdisk : baseConfig.GetPDisk()) {
            if (!usedNodes.contains(pdisk.GetNodeId()) && pdisk.GetNodeId() != Edge.NodeId()) {
                command.MutablePDiskId()->SetNodeId(pdisk.GetNodeId());
                command.MutablePDiskId()->SetPDiskId(pdisk.GetPDiskId());
                break;
            }
        }
        UNIT_ASSERT_C(command.HasPDiskId(), "no spare node for the static VDisk");
        Env.Runtime->Send(new IEventHandle(MakeBlobStorageNodeWardenID(1), Edge, request.release()), 1);
        auto response = Env.WaitForEdgeActorEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(Edge, false,
            Env.Now() + TDuration::Minutes(1));
        UNIT_ASSERT(response);
        const auto& result = response->Get()->Record;
        UNIT_ASSERT_C(result.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
            result.DebugString());
        Env.Sim(TDuration::Seconds(30));

        const auto moved = Env.GetGroupInfo(0);
        const ui32 order = info->GetOrderNumber(DonorId);
        AcceptorId = moved->GetVDiskId(order);
        AcceptorActor = moved->GetActorId(order);
        UNIT_ASSERT_VALUES_UNEQUAL(AcceptorActor.NodeId(), DonorActor.NodeId());
        CheckReplication(false);
    }

    void CheckReplication(bool expected) {
        Env.Runtime->Send(new IEventHandle(AcceptorActor, Edge, new TEvBlobStorage::TEvVStatus(AcceptorId)),
            Edge.NodeId());
        auto response = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVStatusResult>(Edge, false,
            Env.Now() + TDuration::Seconds(30));
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetReplicated(), expected);
    }

    TPermissionResponse CheckMaintenance(bool skipStatic) {
        auto request = std::make_unique<TEvCms::TEvPermissionRequest>();
        auto& record = request->Record;
        record.SetUser("donor-test");
        // Exercise the permission decision without letting Sentinel initiate
        // further relocations or adding locks between the control requests.
        record.SetDryRun(true);
        record.SetEvictVDisks(true);
        record.MutableEvictVDisksPolicy()->SetSkipWaitingForStaticVDiskEviction(skipStatic);
        auto& action = *record.AddActions();
        action.SetType(TAction::SHUTDOWN_HOST);
        action.SetHost(ToString(DonorActor.NodeId()));
        action.SetDuration(TDuration::Minutes(5).MicroSeconds());
        Env.Runtime->SendToPipe(MakeCmsID(), Edge, request.release(), 0,
            TTestActorSystem::GetPipeConfigWithRetries());
        auto response = Env.WaitForEdgeActorEvent<TEvCms::TEvPermissionResponse>(Edge, false,
            Env.Now() + TDuration::Minutes(1));
        UNIT_ASSERT(response);
        return response->Get()->Record;
    }

    void CheckCmsSnapshot() {
        Env.Runtime->SendToPipe(MakeCmsID(), Edge, new TEvCms::TEvGetClusterInfoRequest(), 0,
            TTestActorSystem::GetPipeConfigWithRetries());
        auto response = Env.WaitForEdgeActorEvent<TEvCms::TEvGetClusterInfoResponse>(Edge, false,
            Env.Now() + TDuration::Minutes(1));
        UNIT_ASSERT(response);
        const auto& info = response->Get()->Info;
        UNIT_ASSERT(info);
        UNIT_ASSERT(info->HasVDisk(DonorId));
        UNIT_ASSERT(info->VDisk(DonorId).BSGroups.empty());
        UNIT_ASSERT(info->HasVDisk(AcceptorId));
        UNIT_ASSERT(info->VDisk(AcceptorId).BSGroups.contains(0));
        UNIT_ASSERT_VALUES_EQUAL(info->VDisk(AcceptorId).State, DOWN);
        for (ui32 nodeId : FailedNodes) {
            UNIT_ASSERT_VALUES_EQUAL(info->Node(nodeId).State, DOWN);
        }
    }

public:
    TStaticDonorTest() {
        for (ui32 nodeId : Env.Runtime->GetNodes()) {
            RegisterWhiteboard(nodeId);
        }
        Edge = Env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        ReportMockPDisks();
        StartCms();
        Env.Sim(TDuration::Minutes(2));
    }

    void Run(bool degraded) {
        WriteBlob();
        CheckReadable("before relocation");
        MoveVDisk(degraded);
        for (ui32 nodeId : FailedNodes) {
            Env.StopNode(nodeId);
        }
        Env.Sim(TDuration::Seconds(30));
        // This is a necessary control: the existing failures must not already
        // make the blob unreadable before the requested maintenance.
        CheckReadable("before maintenance");
        CheckReplication(false);

        const auto ordinaryDrain = CheckMaintenance(false);
        UNIT_ASSERT_VALUES_EQUAL_C(ordinaryDrain.GetStatus().GetCode(), TStatus::DISALLOW_TEMP,
            ordinaryDrain.DebugString());
        const auto policy = CheckMaintenance(true);
        CheckCmsSnapshot();
        UNIT_ASSERT_C(policy.GetStatus().GetCode() == TStatus::ALLOW
            || policy.GetStatus().GetCode() == TStatus::DISALLOW_TEMP, policy.DebugString());
        if (policy.GetStatus().GetCode() == TStatus::ALLOW) {
            Env.StopNode(DonorActor.NodeId());
            CheckReadable("after CMS allowed stopping the donor before replication finished");
            Env.StartNode(DonorActor.NodeId());
            RegisterWhiteboard(DonorActor.NodeId());
        } else {
            const TString reason = policy.GetStatus().GetReason();
            UNIT_ASSERT_C(reason.Contains("VDisks eviction") || reason.Contains("Issue in affected group"),
                policy.DebugString());
        }

        for (ui32 nodeId : FailedNodes) {
            Env.StartNode(nodeId);
            RegisterWhiteboard(nodeId);
        }
        Env.Sim(TDuration::Seconds(30));
        Env.Runtime->Send(new IEventHandle(TEvBlobStorage::EvCommenceRepl, 0, AcceptorActor, {}, nullptr, 0),
            AcceptorActor.NodeId());
        Env.WaitForVDiskRepl(AcceptorActor, AcceptorId);
        CheckReplication(true);
        Env.Sim(TDuration::Minutes(2));
        ReportMockPDisks();
        const auto finished = CheckMaintenance(true);
        UNIT_ASSERT_VALUES_EQUAL_C(finished.GetStatus().GetCode(), TStatus::ALLOW, finished.DebugString());
        Env.StopNode(DonorActor.NodeId());
        CheckReadable("after replication and donor stop");
    }
};

} // anonymous namespace

Y_UNIT_TEST_SUITE(TCmsStaticDonorTest) {
    Y_UNIT_TEST(HealthyGroupRemainsReadableAfterAllowedDonorStop) {
        TStaticDonorTest().Run(false);
    }

    Y_UNIT_TEST(DegradedGroupRemainsReadableAfterAllowedDonorStop) {
        TStaticDonorTest().Run(true);
    }
}

} // namespace NKikimr::NCmsTest
