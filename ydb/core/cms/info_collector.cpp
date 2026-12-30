#include "cms_impl.h"
#include "info_collector.h"

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/cms/console/configs_dispatcher.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/mind/tenant_pool.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS

namespace NKikimr::NCms {

using namespace NNodeWhiteboard;
using namespace NKikimrWhiteboard;
using namespace NConsole;

class TInfoCollector: public TActorBootstrapped<TInfoCollector> {
public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::CMS_INFO_COLLECTOR;
    }

    explicit TInfoCollector(const TActorId& client, const TDuration& timeout)
        : Client(client)
        , Timeout(timeout)
        , Info(new TClusterInfo)
        , BootstrapConfigReceived(false)
        , BaseConfigReceived(false)
    {
    }

    void Bootstrap();

private:
    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            sFunc(TEvents::TEvWakeup, ReplyAndDie);
            hFunc(TEvConfigsDispatcher::TEvGetConfigResponse, Handle);

            // State Storage Config
            hFunc(TEvStateStorage::TEvListStateStorageResult, Handle);
            hFunc(TEvStateStorage::TEvListSchemeBoardResult, Handle);
            hFunc(TEvStateStorage::TEvListBoardResult, Handle);

            // Nodes
            hFunc(TEvInterconnect::TEvNodesInfo, Handle);

            // BSC
            hFunc(TEvBlobStorage::TEvControllerConfigResponse, Handle);
            hFunc(TEvTabletPipe::TEvClientConnected, Handle);
            hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);

            // Whiteboard & TenantPool
            hFunc(TEvWhiteboard::TEvSystemStateResponse, Handle);
            hFunc(TEvWhiteboard::TEvTabletStateResponse, Handle);
            hFunc(TEvWhiteboard::TEvPDiskStateResponse, Handle);
            hFunc(TEvWhiteboard::TEvVDiskStateResponse, Handle);
            hFunc(TEvTenantPool::TEvTenantPoolStatus, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            hFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
            IgnoreFunc(TEvInterconnect::TEvNodeConnected);

        default:
            YDB_LOG_ERROR("[InfoCollector] Unexpected event",
                {"type", ev->GetTypeRewrite()},
                {"ev", ev->ToString()});
        }
    }

    void ReplyAndDie();
    void MaybeReplyAndDie();
    void PassAway() override;

    // Nodes
    void Handle(TEvInterconnect::TEvNodesInfo::TPtr& ev);

    // Configs
    void RequestBootstrapConfig();
    void Handle(TEvConfigsDispatcher::TEvGetConfigResponse::TPtr& ev);

    // State Storage
    void RequestStateStorageConfig();
    void HandleReplicaConfig(TIntrusiveConstPtr<TStateStorageInfo>& target,
                             const TIntrusiveConstPtr<TStateStorageInfo>& info);
    void Handle(TEvStateStorage::TEvListStateStorageResult::TPtr& ev);
    void Handle(TEvStateStorage::TEvListSchemeBoardResult::TPtr& ev);
    void Handle(TEvStateStorage::TEvListBoardResult::TPtr& ev);

    // BSC
    void RequestBaseConfig();
    void Handle(TEvBlobStorage::TEvControllerConfigResponse::TPtr& ev);
    void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev);
    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev);
    void OnPipeDestroyed();

    // Whiteboard & TenantPool
    void SendNodeRequests(ui32 nodeId);
    void SendNodeEvent(ui32 nodeId, const TActorId& recipient, IEventBase* request, ui32 responseType);
    bool IsNodeInfoRequired(ui32 nodeId, ui32 eventType) const;
    void ResponseProcessed(ui32 nodeId, ui32 eventType);
    void Handle(TEvWhiteboard::TEvSystemStateResponse::TPtr& ev);
    void Handle(TEvWhiteboard::TEvTabletStateResponse::TPtr& ev);
    void Handle(TEvWhiteboard::TEvPDiskStateResponse::TPtr& ev);
    void Handle(TEvWhiteboard::TEvVDiskStateResponse::TPtr& ev);
    void Handle(TEvTenantPool::TEvTenantPoolStatus::TPtr& ev);
    void Handle(TEvents::TEvUndelivered::TPtr& ev);
    void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev);

private:
    const TActorId Client;
    const TDuration Timeout;

    TClusterInfoPtr Info;
    TActorId BscPipe;
    bool BootstrapConfigReceived;
    bool BaseConfigReceived;
    TIntrusiveConstPtr<TStateStorageInfo> StateStorageInfo;
    TIntrusiveConstPtr<TStateStorageInfo> SchemeBoardInfo;
    TIntrusiveConstPtr<TStateStorageInfo> BoardInfo;

    bool HasReplicaConfigs() const {
        return StateStorageInfo && SchemeBoardInfo && BoardInfo;
    }

    THashSet<ui32> UndeliveredNodes;
    THashMap<ui32, TSet<ui32>> NodeEvents; // nodeId -> expected events
    THashMap<TPDiskID, TPDiskStateInfo, TPDiskIDHash> PDiskInfo;
    THashMap<TVDiskID, TVDiskStateInfo> VDiskInfo;

}; // TInfoCollector

void TInfoCollector::ReplyAndDie() {
    auto ev = MakeHolder<TCms::TEvPrivate::TEvClusterInfo>();
    ev->Success = BaseConfigReceived
                  && BootstrapConfigReceived
                  && HasReplicaConfigs();

    if (BaseConfigReceived) {
        for (const auto& [id, info] : PDiskInfo) {
            Info->UpdatePDiskState(id, info);
        }

        for (const auto& [id, info] : VDiskInfo) {
            Info->UpdateVDiskState(id, info);
        }

        ev->Info = Info;
        ev->Info->SetTimestamp(TlsActivationContext->Now());
    }

    if (ev->Success) {
        Info->ApplyStateStorageInfo(Info->StateStorage, StateStorageInfo);
        Info->ApplyStateStorageInfo(Info->SchemeBoard, SchemeBoardInfo);
        Info->ApplyStateStorageInfo(Info->Board, BoardInfo);
    }

    // It is also necessary to mark the disks,
    // and to do this we must wait for the base config
    for (auto nodeId : UndeliveredNodes) {
        Info->ClearNode(nodeId);
    }

    Send(Client, std::move(ev));
    PassAway();
}

void TInfoCollector::MaybeReplyAndDie() {
    if (!BaseConfigReceived
        || !BootstrapConfigReceived
        || !HasReplicaConfigs()) {
        return;
    }

    for (const auto& [nodeId, events] : NodeEvents) {
        if (!events.empty()) {
            return;
        }
    }

    ReplyAndDie();
}

void TInfoCollector::PassAway() {
    for (const auto& [nodeId, _] : NodeEvents) {
        Send(TActivationContext::InterconnectProxy(nodeId), new TEvents::TEvUnsubscribe());
    }

    if (BscPipe) {
        NTabletPipe::CloseAndForgetClient(SelfId(), BscPipe);
    }

    TActorBootstrapped::PassAway();
}

void TInfoCollector::Bootstrap() {
    Send(GetNameserviceActorId(), new TEvInterconnect::TEvListNodes());
    Schedule(Timeout, NActors::NewEvent<TEvents::TEvWakeup>());
    Become(&TThis::StateWork);
}

using TPileMap = TEvInterconnect::TEvNodesInfo::TPileMap;

THashMap<ui32, ui32> FlipPileMap(const std::shared_ptr<const TPileMap> pileMap) {
    THashMap<ui32, ui32> result;

    if (!pileMap)
        return result;

    for (ui32 i = 0; i < pileMap->size(); ++i) {
        for (ui32 j : pileMap->at(i)) {
            result.emplace(j, i);
        }
    }
    return result;
}

void TInfoCollector::Handle(TEvInterconnect::TEvNodesInfo::TPtr& ev) {
    RequestBaseConfig();
    RequestBootstrapConfig();
    RequestStateStorageConfig();

    const auto& pileMap = ev->Get()->PileMap;
    Info->IsBridgeMode = static_cast<bool>(pileMap);
    Info->NodeIdToPileId = FlipPileMap(pileMap);
    for (const auto& node : ev->Get()->Nodes) {
        Info->AddNode(node, &TlsActivationContext->AsActorContext());
        SendNodeRequests(node.NodeId);
    }
}

void TInfoCollector::RequestBootstrapConfig() {
    const auto configKind = static_cast<ui32>(NKikimrConsole::TConfigItem::BootstrapConfigItem);
    Send(MakeConfigsDispatcherID(SelfId().NodeId()), new TEvConfigsDispatcher::TEvGetConfigRequest(configKind));
}

void TInfoCollector::Handle(TEvConfigsDispatcher::TEvGetConfigResponse::TPtr& ev) {
    const auto& config  = ev->Get()->Config;
    const auto& initialBootstrapConfig = AppData()->BootstrapConfig;

    BootstrapConfigReceived = true;
    if (!config->HasBootstrapConfig()) {
        YDB_LOG_INFO("[InfoCollector] Couldn't collect bootstrap config from Console. Taking the local config");
        Info->BootstrapConfig.CopyFrom(initialBootstrapConfig);
    } else {
        const auto& currentBootstrapConfig = config->GetBootstrapConfig();

        YDB_LOG_TRACE("[InfoCollector] Got Bootstrap config",
            {"record", currentBootstrapConfig.ShortDebugString()});

        if (!::google::protobuf::util::MessageDifferencer::Equals(initialBootstrapConfig, currentBootstrapConfig)) {
            YDB_LOG_DEBUG("[InfoCollector] Local Bootstrap config is different from the config from the console");
            Info->IsLocalBootConfDiffersFromConsole = true;
        }

        Info->BootstrapConfig.CopyFrom(currentBootstrapConfig);
    }

    MaybeReplyAndDie();
}

void TInfoCollector::RequestStateStorageConfig() {
    if (AppData()->DomainsInfo->Domain) {
        const auto ssProxyId = MakeStateStorageProxyID();
        Send(ssProxyId, new TEvStateStorage::TEvListStateStorage());
        Send(ssProxyId, new TEvStateStorage::TEvListSchemeBoard(false));
        Send(ssProxyId, new TEvStateStorage::TEvListBoard());
    }
}

void TInfoCollector::Handle(TEvStateStorage::TEvListStateStorageResult::TPtr& ev) {
    HandleReplicaConfig(StateStorageInfo, ev->Get()->Info);
}

void TInfoCollector::Handle(TEvStateStorage::TEvListSchemeBoardResult::TPtr& ev) {
    HandleReplicaConfig(SchemeBoardInfo, ev->Get()->Info);
}

void TInfoCollector::Handle(TEvStateStorage::TEvListBoardResult::TPtr& ev) {
    HandleReplicaConfig(BoardInfo, ev->Get()->Info);
}

void TInfoCollector::HandleReplicaConfig(TIntrusiveConstPtr<TStateStorageInfo>& target,
                                         const TIntrusiveConstPtr<TStateStorageInfo>& info) {
    if (!info || info->RingGroups.empty()) {
        YDB_LOG_ERROR("[InfoCollector] Couldn't collect replica configuration");
        ReplyAndDie();
        return;
    }

    target = info;
    MaybeReplyAndDie();
}

void TInfoCollector::RequestBaseConfig() {
    using namespace NTabletPipe;

    if (AppData()->DomainsInfo->Domain) {
        const auto bscId = MakeBSControllerID();
        BscPipe = Register(CreateClient(SelfId(), bscId, TClientConfig(TClientRetryPolicy::WithRetries())));

        auto ev = MakeHolder<TEvBlobStorage::TEvControllerConfigRequest>();
        ev->Record.MutableRequest()->AddCommand()->MutableQueryBaseConfig();
        SendData(SelfId(), BscPipe, ev.Release());
    }
}

void TInfoCollector::Handle(TEvBlobStorage::TEvControllerConfigResponse::TPtr& ev) {
    const auto& record = ev->Get()->Record.GetResponse();
    YDB_LOG_TRACE("[InfoCollector] Got base config",
        {"record", record.ShortDebugString()});

    if (!record.GetSuccess() || !record.StatusSize() || !record.GetStatus(0).GetSuccess()) {
        YDB_LOG_ERROR("[InfoCollector] Couldn't get base config");
        ReplyAndDie();
    } else {
        BaseConfigReceived = true;

        for (const auto& pdisk : record.GetStatus(0).GetBaseConfig().GetPDisk()) {
            Info->AddPDisk(pdisk);
        }

        for (const auto& vdisk : record.GetStatus(0).GetBaseConfig().GetVSlot()) {
            Info->AddVDisk(vdisk);
        }

        const auto& config = record.GetStatus(0).GetBaseConfig();
        Info->SetSupportsStaticGroupDonorReporting(config.GetSupportsStaticGroupDonorReporting());
        if (config.HasHasDDiskPools()) {
            Info->SetHasDDiskPools(config.GetHasDDiskPools());
        }
        for (const auto& group : config.GetGroup()) {
            for (const auto& slot : group.GetVSlotId()) {
                if (group.GetDDisk()) {
                    Info->AddDDiskSlot(slot);
                }
                // Pool identity remains available even when a DDisk or its node is down.
                if (!group.GetStoragePoolName().empty()) {
                    Info->SetDDiskPoolName(slot.GetNodeId(), slot.GetPDiskId(), slot.GetVSlotId(), group.GetStoragePoolName());
                }
            }
            if (!group.GetIsProxyGroup()) {
                Info->AddBSGroup(group);
            }
        }

        MaybeReplyAndDie();
    }
}

void TInfoCollector::Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
    const auto& msg = *ev->Get();
    if (msg.ClientId == BscPipe && msg.Status != NKikimrProto::OK) {
        OnPipeDestroyed();
    }
}

void TInfoCollector::Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
    const auto& msg = *ev->Get();
    if (msg.ClientId == BscPipe) {
        OnPipeDestroyed();
    }
}

void TInfoCollector::OnPipeDestroyed() {
    YDB_LOG_WARN("[InfoCollector] BscPipe destroyed");

    if (BscPipe) {
        NTabletPipe::CloseAndForgetClient(SelfId(), BscPipe);
    }

    if (!BaseConfigReceived) {
        RequestBaseConfig();
    }
}

void TInfoCollector::SendNodeRequests(ui32 nodeId) {
    const TActorId whiteBoardId = MakeNodeWhiteboardServiceId(nodeId);
    SendNodeEvent(nodeId, whiteBoardId, new TEvWhiteboard::TEvSystemStateRequest(), TEvWhiteboard::EvSystemStateResponse);
    SendNodeEvent(nodeId, whiteBoardId, new TEvWhiteboard::TEvTabletStateRequest(), TEvWhiteboard::EvTabletStateResponse);
    auto* pdiskRequest = new TEvWhiteboard::TEvPDiskStateRequest();
    pdiskRequest->Record.SetIncludeDDiskState(true);
    SendNodeEvent(nodeId, whiteBoardId, pdiskRequest, TEvWhiteboard::EvPDiskStateResponse);
    SendNodeEvent(nodeId, whiteBoardId, new TEvWhiteboard::TEvVDiskStateRequest(), TEvWhiteboard::EvVDiskStateResponse);

    if (AppData()->DomainsInfo->Domain) {
        const TActorId tenantPoolId = MakeTenantPoolID(nodeId);
        SendNodeEvent(nodeId, tenantPoolId, new TEvTenantPool::TEvGetStatus(true), TEvTenantPool::EvTenantPoolStatus);
    }
}

void TInfoCollector::SendNodeEvent(ui32 nodeId, const TActorId& recipient, IEventBase* request, ui32 responseType) {
    Send(recipient, request, IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession, nodeId);
    NodeEvents[nodeId].insert(responseType);
}

bool TInfoCollector::IsNodeInfoRequired(ui32 nodeId, ui32 eventType) const {
    auto it = NodeEvents.find(nodeId);
    if (it == NodeEvents.end()) {
        YDB_LOG_WARN("[InfoCollector] Got info from unknown node",
            {"nodeId", nodeId});
        return false;
    }

    return it->second.contains(eventType);
}

void TInfoCollector::ResponseProcessed(ui32 nodeId, ui32 eventType) {
    Y_VERIFY_S(NodeEvents.contains(nodeId), "Unexpected node"
        << ": nodeId# " << nodeId);
    Y_VERIFY_S(NodeEvents[nodeId].contains(eventType), "Unexpected event"
        << ": nodeId# " << nodeId
        << ", eventType# " << eventType);

    NodeEvents[nodeId].erase(eventType);
    if (NodeEvents[nodeId].empty()) {
        MaybeReplyAndDie();
    }
}

void TInfoCollector::Handle(TEvWhiteboard::TEvSystemStateResponse::TPtr& ev) {
    const ui32 nodeId = ev->Sender.NodeId();
    const auto& record = ev->Get()->Record;

    YDB_LOG_TRACE("[InfoCollector] Got system state",
        {"nodeId", nodeId},
        {"record", record.DebugString()});

    if (!IsNodeInfoRequired(nodeId, ev->Type)) {
        return;
    }

    if (record.SystemStateInfoSize() != 1) {
        YDB_LOG_ERROR("[InfoCollector] Unexpected system state's size",
            {"nodeId", nodeId},
            {"size", record.SystemStateInfoSize()});
        return;
    }

    Info->SetNodeState(nodeId, NKikimrCms::UP, record.GetSystemStateInfo(0));
    ResponseProcessed(nodeId, ev->Type);
}

void TInfoCollector::Handle(TEvWhiteboard::TEvTabletStateResponse::TPtr& ev) {
    const ui32 nodeId = ev->Sender.NodeId();
    const auto& record = ev->Get()->Record;

    YDB_LOG_TRACE("[InfoCollector] Got tablet state",
        {"nodeId", nodeId},
        {"record", record.DebugString()});

    if (!IsNodeInfoRequired(nodeId, ev->Type)) {
        return;
    }

    for (const auto& info : record.GetTabletStateInfo()) {
        Info->AddTablet(nodeId, info);
    }

    ResponseProcessed(nodeId, ev->Type);
}

void TInfoCollector::Handle(TEvWhiteboard::TEvPDiskStateResponse::TPtr& ev) {
    const ui32 nodeId = ev->Sender.NodeId();
    auto& record = ev->Get()->Record;

    YDB_LOG_TRACE("[InfoCollector] Got PDisk state",
        {"nodeId", nodeId},
        {"record", record.DebugString()});

    if (!IsNodeInfoRequired(nodeId, ev->Type)) {
        return;
    }

    for (ui32 i = 0; i < record.PDiskStateInfoSize(); ++i) {
        auto* info = record.MutablePDiskStateInfo(i);
        const auto id = TPDiskID(nodeId, info->GetPDiskId());
        PDiskInfo[id].Swap(info);
    }

    for (const auto& info : record.GetDDiskStateInfo()) {
        Info->UpdateDDiskState(nodeId, info);
    }

    ResponseProcessed(nodeId, ev->Type);
}

void TInfoCollector::Handle(TEvWhiteboard::TEvVDiskStateResponse::TPtr& ev) {
    const ui32 nodeId = ev->Sender.NodeId();
    auto& record = ev->Get()->Record;

    YDB_LOG_TRACE("[InfoCollector] Got VDisk state",
        {"nodeId", nodeId},
        {"record", record.DebugString()});

    if (!IsNodeInfoRequired(nodeId, ev->Type)) {
        return;
    }

    Info->AddNodeVDiskState(nodeId, record);
    for (ui32 i = 0; i < record.VDiskStateInfoSize(); ++i) {
        auto* info = record.MutableVDiskStateInfo(i);
        const auto id = VDiskIDFromVDiskID(info->GetVDiskId());
        VDiskInfo[id].Swap(info);
    }

    ResponseProcessed(nodeId, ev->Type);
}

void TInfoCollector::Handle(TEvTenantPool::TEvTenantPoolStatus::TPtr& ev) {
    const ui32 nodeId = ev->Sender.NodeId();
    const auto& record = ev->Get()->Record;

    YDB_LOG_TRACE("[InfoCollector] Got TenantPoolStatus",
        {"nodeId", nodeId},
        {"record", record.DebugString()});

    if (!IsNodeInfoRequired(nodeId, ev->Type)) {
        return;
    }

    Info->AddNodeTenants(nodeId, record);
    ResponseProcessed(nodeId, ev->Type);
}

void TInfoCollector::Handle(TEvents::TEvUndelivered::TPtr& ev) {
    const auto& msg = *ev->Get();
    const ui32 nodeId = ev->Cookie;

    YDB_LOG_TRACE("[InfoCollector] Undelivered",
        {"nodeId", nodeId},
        {"source", msg.SourceType},
        {"reason", msg.Reason});

    if (!NodeEvents.contains(nodeId)) {
        YDB_LOG_ERROR("[InfoCollector] Undelivered to unknown node",
            {"nodeId", nodeId});
        return;
    }

    if (msg.SourceType == TEvTenantPool::EvGetStatus && msg.Reason == TEvents::TEvUndelivered::ReasonActorUnknown) {
        if (IsNodeInfoRequired(nodeId, TEvTenantPool::EvTenantPoolStatus)) {
            return ResponseProcessed(nodeId, TEvTenantPool::EvTenantPoolStatus);
        }
    } else {
        UndeliveredNodes.insert(nodeId);
        NodeEvents[nodeId].clear();
    }

    MaybeReplyAndDie();
}

void TInfoCollector::Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
    const ui32 nodeId = ev->Get()->NodeId;

    YDB_LOG_TRACE("[InfoCollector] Disconnected",
        {"nodeId", nodeId});

    if (!NodeEvents.contains(nodeId)) {
        YDB_LOG_ERROR("[InfoCollector] Disconnected unknown node",
            {"nodeId", nodeId});
        return;
    }

    Info->ClearNode(nodeId);
    NodeEvents[nodeId].clear();
    MaybeReplyAndDie();
}

IActor* CreateInfoCollector(const TActorId& client, const TDuration& timeout) {
    return new TInfoCollector(client, timeout);
}

} // namespace NKikimr::NCms
