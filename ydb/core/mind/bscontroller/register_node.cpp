#include "impl.h"

#include <ydb/core/blobstorage/base/utility.h>
#include "config.h"

#define YDB_LOG_THIS_FILE_COMPONENT BS_CONTROLLER

namespace NKikimr::NBsController {

class TBlobStorageController::TTxUpdateNodeDrives
    : public TTransactionBase<TBlobStorageController>
{
    NKikimrBlobStorage::TEvControllerUpdateNodeDrives Record;
    std::optional<TConfigState> State;

    void UpdateDevicesInfo(TConfigState& state) {
        auto nodeId = Record.GetNodeId();

        auto createLog = [&] () {
            TStringStream out;
            bool first = true;
            out << "[";
            for (const auto& data : Record.GetDrivesData()) {
                out << (std::exchange(first, false) ? "" : ", ")
                    << "{"
                    << data.GetPath() << " "
                    << data.GetSerialNumber() << " "
                    << data.GetModelNumber() << " "
                    << NPDisk::DeviceTypeStr(PDiskTypeToPDiskType(data.GetDeviceType()), true) << " "
                    << "}";
            }
            out << "]";
            return out.Str();
        };
        YDB_LOG_DEBUG("Add devicesData from NodeWarden",
            {"marker", "BSCTXRN05"},
            {"nodeId", nodeId},
            {"devices", createLog()});

        std::unordered_map<TString, TString> diskSerialNumberByPath;
        for (const auto& disk : Record.GetDrivesData()) {
            diskSerialNumberByPath[disk.GetPath()] = disk.GetSerialNumber();
        }

        auto from = TPDiskId::MinForNode(nodeId);
        auto to = TPDiskId::MaxForNode(nodeId);
        state.PDisks.ScanRange(from, to, [&](const auto& pdiskId, const auto& pdiskInfo, auto& getMutableItem) {
            TString serial;

            // update pdisk's ExpectedSerial if necessary
            if (auto serialIt = diskSerialNumberByPath.find(pdiskInfo.Path); serialIt != diskSerialNumberByPath.end()) {
                serial = serialIt->second;
                if (pdiskInfo.ExpectedSerial != serial) {
                    // the disk on the node with the same label (path) as pdisk has a different serial number
                    TStringStream log;

                    switch (Self->SerialManagementStage) {
                    case NKikimrBlobStorage::TSerialManagementStage::CHECK_SERIAL:
                        if (!pdiskInfo.ExpectedSerial && !serial.empty()) {
                            // update ExpectedSerial
                            getMutableItem()->ExpectedSerial = serial;
                            log << "Set ExpectedSerial for pdisk";
                        } else {
                            log << "disk's serial reported by the node doesn't match pdisk's serial, don't update anything";
                        }
                        break;
                    case NKikimrBlobStorage::TSerialManagementStage::ONLY_SERIAL:
                        // don't update ExpectedSerial so that the corresponding PDisk wouldn't be able to start next time
                        log << "disk's serial reported by the node doesn't match pdisk's serial, don't update anything";
                        break;
                    default:
                        if (!serial.empty()) {
                            // update ExpectedSerial
                            getMutableItem()->ExpectedSerial = serial;
                            log << "disk's serial reported by the node doesn't match pdisk's serial, update ExpectedSerial for pdisk";
                        }
                        break;
                    }

                    YDB_LOG_ERROR(log.Str(),
                        {"marker", "BSCTXRN06"},
                        {"PDiskId", pdiskId},
                        {"path", pdiskInfo.Path},
                        {"oldSerial", pdiskInfo.ExpectedSerial},
                        {"newSerial", serial});
                }
            }

            // update pdisk's LastSeenSerial if necessary
            if (pdiskInfo.LastSeenSerial != serial) {
                auto *item = getMutableItem();
                item->LastSeenSerial = serial;
            }

            return true;
        });

        auto& nodeInfo = Self->GetNode(nodeId);
        Self->EraseKnownDrivesOnDisconnected(&nodeInfo);

        // Update DrivesSerials and KnownDrives
        for (const auto& data : Record.GetDrivesData()) {
            const auto& serial = data.GetSerialNumber();

            if (serial.empty()) {
                continue;
            }

            if (auto info = state.DrivesSerials.FindForUpdate(serial)) {
                if (info->LifeStage == NKikimrBlobStorage::TDriveLifeStage::ADDED_BY_DSTOOL) {
                    if (info->NodeId.GetRef() != nodeId) {
                        YDB_LOG_ERROR("Received drive from NewNodeId, but drive is reported as placed in OldNodeId",
                            {"marker", "BSCTXRN03"},
                            {"newNodeId", nodeId},
                            {"oldNodeId", info->NodeId.GetRef()},
                            {"serial", serial});
                    }
                    if (info->Path.GetRef() != data.GetPath()) {
                        YDB_LOG_ERROR("Received drive by NewPath, but drive is reported as placed by OldPath",
                            {"marker", "BSCTXRN04"},
                            {"newPath", data.GetPath()},
                            {"oldPath", info->Path.GetRef()},
                            {"serial", serial});
                    }
                } else {
                    info->NodeId = nodeId;
                    info->Path = data.GetPath();
                    info->PDiskType = data.GetDeviceType();
                }
            } else {
                auto newInfo = state.DrivesSerials.ConstructInplaceNewEntry(serial, /* BoxId*/ 0);
                newInfo->LifeStage = NKikimrBlobStorage::TDriveLifeStage::FREE;
                newInfo->NodeId = nodeId;
                newInfo->Path = data.GetPath();
                newInfo->PDiskType = data.GetDeviceType();
            }

            NPDisk::TDriveData driveData;
            DriveDataToDriveData(data, driveData);
            nodeInfo.KnownDrives.emplace(serial, driveData);
        }

        // Remove ejected disks from DrivesSerials
        std::unordered_set<TString> disksToRemove;
        state.DrivesSerials.ForEach([&](const auto& serial, const auto& info) {
            if (!info.NodeId ||
                info.NodeId.GetRef() != nodeId ||
                info.LifeStage == NKikimrBlobStorage::TDriveLifeStage::ADDED_BY_DSTOOL ||
                !info.Path ||
                diskSerialNumberByPath.contains(info.Path.GetRef()))
            {
                return true;
            }

            disksToRemove.insert(serial);
            return true;
        });

        for (const auto& serial : disksToRemove) {
            state.DrivesSerials.DeleteExistingEntry(serial);
        }
    }

public:
    TTxUpdateNodeDrives(NKikimrBlobStorage::TEvControllerUpdateNodeDrives&& rec, TBlobStorageController *controller)
        : TTransactionBase(controller)
        , Record(std::move(rec))
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_UPDATE_NODE_DRIVES; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const TNodeId nodeId = Record.GetNodeId();

        State.emplace(*Self, Self->HostRecords, TActivationContext::Now(), TActivationContext::Monotonic());
        State->CheckConsistency();

        auto updateIsSuccessful = true;
        try {
            UpdateDevicesInfo(*State);
            State->CheckConsistency();
        } catch (const TExError& e) {
            updateIsSuccessful = false;
            auto& nodeInfo = Self->GetNode(nodeId);
            Self->EraseKnownDrivesOnDisconnected(&nodeInfo);
            YDB_LOG_ERROR("Error during UpdateDevicesInfo after receiving TEvControllerRegisterNode",
                {"marker", "BSCTXRN00"},
                {"errorReason", e.what()});
        }

        bool validated = true;
        if (updateIsSuccessful) {
            validated = !Self->ValidateAndCommitConfigUpdate(State, TConfigTxFlags(), txc);
        }
        if (!updateIsSuccessful || !validated) {
            Self->RollbackConfigUpdate(State);
        }

        return true;
    }

    void Complete(const TActorContext&) override {
        if (State) {
            // Send new TNodeWardenServiceSet to NodeWarder inside
            State->ApplyConfigUpdates();
            State.reset();
        }
    }
};

class TBlobStorageController::TTxRegisterNode
    : public TTransactionBase<TBlobStorageController>
{
    TEvBlobStorage::TEvControllerRegisterNode::TPtr Request;
    std::unique_ptr<TEvBlobStorage::TEvControllerNodeServiceSetUpdate> Response;
    NKikimrBlobStorage::TEvControllerUpdateNodeDrives UpdateNodeDrivesRecord;

public:
    TTxRegisterNode(TEvBlobStorage::TEvControllerRegisterNode::TPtr& ev, TBlobStorageController *controller)
        : TTransactionBase(controller)
        , Request(ev)
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_REGISTER_NODE; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        Self->TabletCounters->Cumulative()[NBlobStorageController::COUNTER_REGISTER_NODE_COUNT].Increment(1);
        TRequestCounter counter(Self->TabletCounters, NBlobStorageController::COUNTER_REGISTER_NODE_USEC);

        const auto& record = Request->Get()->Record;
        YDB_LOG_DEBUG("Handle TEvControllerRegisterNode",
            {"marker", "BSCTXRN01"},
            {"request", record});

        if (!Self->ValidateIncomingNodeWardenEvent(*Request)) {
            return true;
        }

        const TNodeId nodeId = record.GetNodeID();
        if (nodeId != Request->Sender.NodeId()) {
            YDB_LOG_ERROR("NodeId field mismatch",
                {"marker", "BSCTXRN07"},
                {"request", record},
                {"sender", Request->Sender});
            return true;
        }

        UpdateNodeDrivesRecord.SetNodeId(nodeId);

        for (const auto& data : record.GetDrivesData()) {
            UpdateNodeDrivesRecord.AddDrivesData()->CopyFrom(data);
        }

        if (!Self->OnRegisterNode(Request->Recipient, nodeId, Request->InterconnectSession)) {
            return true;
        }
        Self->ProcessVDiskStatus(nodeId, record.GetVDiskStatus());

        // the node resubscribes to database space state after every registration
        Self->DatabaseSpace.UnsubscribeNode(nodeId);

        Response = std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(NKikimrProto::OK, nodeId);

        TSet<TGroupId> groupIDsToRead;
        TSet<TGroupId> groupsToDiscard;
        // Effective subscription set for this RegisterNode:
        // 1) groups inferred from local VSlots on this node,
        // 2) groups explicitly listed by NodeWarden in RegisterNode.Record.Groups.
        TSet<TGroupId> groupsToSubscribe;

        const TPDiskId minPDiskId(TPDiskId::MinForNode(nodeId));
        const TVSlotId vslotId = TVSlotId::MinForPDisk(minPDiskId);
        for (auto it = Self->VSlots.lower_bound(vslotId); it != Self->VSlots.end() && it->first.NodeId == nodeId; ++it) {
            Self->ReadVSlot(*it->second, Response.get());
            if (!it->second->IsBeingDeleted()) {
                groupIDsToRead.insert(it->second->GroupId);
                // Local dynamic VSlots imply local interest in group updates even without active proxy.
                if (NKikimr::IsDynamicGroup(it->second->GroupId)) {
                    groupsToSubscribe.insert(it->second->GroupId);
                }
            }
        }

        const auto& groups = record.GetGroups();
        const bool hasGenerations = groups.size() == record.GetGroupGenerations().size();
        for (int i = 0; i < groups.size(); ++i) {
            const TGroupId groupId = TGroupId::FromValue(groups[i]);
            if (const TGroupInfo *group = Self->FindGroup(groupId); !group) { // group has vanished
                groupsToDiscard.insert(groupsToDiscard.end(), groupId);
            } else if (!hasGenerations || record.GetGroupGenerations(i) < group->Generation) { // group is obsolete at NW
                groupIDsToRead.insert(groupId);
            }
        }
        for (ui32 groupIdProto : groups) {
            // Keep backward-compatible behavior: every group requested explicitly by NodeWarden
            // must remain in GroupsRequested.
            groupsToSubscribe.insert(TGroupId::FromValue(groupIdProto));
        }

        Self->ApplySyncerState(nodeId, record.GetSyncerState(), groupIDsToRead, /*comprehensive=*/ true);
        Self->SerializeSyncers(nodeId, &Response->Record, groupIDsToRead);

        Self->ReadGroups(groupIDsToRead, true, Response.get(), nodeId);
        Y_ABORT_UNLESS(groupIDsToRead.empty());

        Self->ReadGroups(groupsToDiscard, true, Response.get(), nodeId);
        Y_ABORT_UNLESS(groupsToDiscard.empty());

        for (auto it = Self->PDisks.lower_bound(minPDiskId); it != Self->PDisks.end() && it->first.NodeId == nodeId; ++it) {
            auto& pdisk = it->second;

            NKikimrBlobStorage::EEntityStatus entityStatus = NKikimrBlobStorage::INITIAL;

            if (pdisk->Mood == TPDiskMood::Restarting) {
                entityStatus = NKikimrBlobStorage::RESTART;
            }

            Self->ReadPDisk(it->first, *pdisk, Response.get(), entityStatus);

            const TPDiskId pdiskId(it->first);
            if (auto& shred = Self->ShredState; shred.ShouldShred(pdiskId, *pdisk)) {
                const auto& generation = shred.GetCurrentGeneration();
                Y_ABORT_UNLESS(generation);
                auto *m = Response->Record.MutableShredRequest();
                m->SetShredGeneration(*generation);
                m->AddPDiskIds(pdiskId.PDiskId);
            }
        }

        Response->Record.SetInstanceId(Self->InstanceId);
        Response->Record.SetComprehensive(true);
        Response->Record.SetAvailDomain(AppData()->DomainsInfo->GetDomain()->DomainUid);

        NIceDb::TNiceDb db(txc.DB);
        auto& node = Self->GetNode(nodeId);
        node.DeclarativePDiskManagement = record.GetDeclarativePDiskManagement();
        db.Table<Schema::Node>().Key(nodeId).Update<Schema::Node::LastConnectTimestamp>(node.LastConnectTimestamp);

        for (const TGroupId groupId : groupsToSubscribe) {
            Self->SubscribeNodeToGroup(nodeId, node, groupId);
        }

        for (const auto& status : record.GetShredStatus()) {
            const TPDiskId pdiskId(nodeId, status.GetPDiskId());

            switch (status.GetShredStateCase()) {
                case NKikimrBlobStorage::TEvControllerRegisterNode::TShredStatus::kShredGenerationFinished:
                    Self->ShredState.OnRegisterNode(pdiskId, status.GetShredGenerationFinished(), false, txc);
                    break;

                case NKikimrBlobStorage::TEvControllerRegisterNode::TShredStatus::kShredAborted:
                case NKikimrBlobStorage::TEvControllerRegisterNode::TShredStatus::SHREDSTATE_NOT_SET:
                    YDB_LOG_ERROR("Shred aborted due to error",
                        {"marker", "BSCTXRN08"},
                        {"PDiskId", pdiskId},
                        {"errorReason", status.GetShredAborted()});
                    Self->ShredState.OnRegisterNode(pdiskId, std::nullopt, false, txc);
                    break;

                case NKikimrBlobStorage::TEvControllerRegisterNode::TShredStatus::kShredInProgress:
                    Self->ShredState.OnRegisterNode(pdiskId, std::nullopt, true, txc);
                    break;
            }
        }

        if (Self->YamlConfig) {
            const ui64 configVersion = GetVersion(*Self->YamlConfig);
            auto *yamlConfig = Response->Record.MutableYamlConfig();
            yamlConfig->SetMainConfigVersion(configVersion);

            if (record.GetMainConfigVersion() < configVersion) {
                yamlConfig->SetCompressedMainConfig(CompressSingleConfig(*Self->YamlConfig));
            } else if (configVersion < record.GetMainConfigVersion()) {
                YDB_LOG_ALERT("Main config version on node is greater than one known to BSC",
                    {"marker", "BSCTXRN09"},
                    {"nodeId", record.GetNodeID()},
                    {"nodeVersion", record.GetMainConfigVersion()},
                    {"storedVersion", configVersion});
            } else if (record.GetMainConfigHash() != Self->YamlConfigHash) {
                YDB_LOG_ALERT("Node main config hash mismatch",
                    {"marker", "BSCTXRN11"},
                    {"nodeId", record.GetNodeID()});
            }
        } else if (record.HasMainConfigVersion()) {
            // TODO(alexvru): report?
        }

        if (Self->StorageYamlConfig) {
            const ui64 configVersion = Self->StorageYamlConfigVersion;
            auto *yamlConfig = Response->Record.MutableYamlConfig();
            yamlConfig->SetStorageConfigVersion(Self->StorageYamlConfigVersion);
            Y_DEBUG_ABORT_UNLESS(yamlConfig->HasMainConfigVersion()); // no storage config without main one

            if (!record.HasStorageConfigVersion() || record.GetStorageConfigVersion() < configVersion) {
                yamlConfig->SetCompressedStorageConfig(CompressStorageYamlConfig(*Self->StorageYamlConfig));
            } else if (configVersion < record.GetStorageConfigVersion()) {
                YDB_LOG_ALERT("Storage config version on node is greater than one known to BSC",
                    {"marker", "BSCTXRN10"},
                    {"nodeId", record.GetNodeID()},
                    {"nodeVersion", record.GetMainConfigVersion()},
                    {"storedVersion", configVersion});
            } else if (record.GetStorageConfigHash() != Self->StorageYamlConfigHash) {
                YDB_LOG_ALERT("Node storage config hash mismatch",
                    {"marker", "BSCTXRN12"},
                    {"nodeId", record.GetNodeID()});
            }
        }

        return true;
    }

    void Complete(const TActorContext&) override {
        if (Response) {
            if (const auto it = Self->PipeServerToNode.find(Request->Recipient); it != Self->PipeServerToNode.end()) {
                const TNodeId nodeId = Request->Sender.NodeId();
                Y_ABORT_UNLESS(it->second == nodeId);
                auto *node = Self->FindNode(nodeId);
                Y_ABORT_UNLESS(node);
                Y_ABORT_UNLESS(!node->Registered);
                node->Registered = true;
                // a share taken in Execute may be older than the one already sent to the node during the commit
                Self->FillBridgeSyncNodeRate(nodeId, &Response->Record);
                Self->OnStandbyWriterRegistered(nodeId, &Response->Record);
                Self->SendInReply(*Request, std::move(Response));
                Self->Execute(new TTxUpdateNodeDrives(std::move(UpdateNodeDrivesRecord), Self));
            }
            // The comprehensive report can mark standby parts dirty even if the pipe has already closed.
            Self->ScheduleSyncers();
        }
        Self->ShredState.OnNodeReportTxComplete();
    }
};

class TBlobStorageController::TTxUpdateNodeDisconnectTimestamp
    : public TTransactionBase<TBlobStorageController>
{
    TNodeId NodeId;

public:
    TTxUpdateNodeDisconnectTimestamp(TNodeId nodeId, TBlobStorageController *controller)
        : TTransactionBase(controller)
        , NodeId(nodeId)
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_UPDATE_NODE_DISCONNECT_TIMESTAMP; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        auto& node = Self->GetNode(NodeId);
        db.Table<Schema::Node>().Key(NodeId).Update<Schema::Node::LastDisconnectTimestamp>(node.LastDisconnectTimestamp);
        return true;
    }

    void Complete(const TActorContext&) override {}
};

void TBlobStorageController::ReadGroups(TSet<TGroupId>& groupIDsToRead, bool discard,
        TEvBlobStorage::TEvControllerNodeServiceSetUpdate *result, TNodeId nodeId) {
    for (auto it = groupIDsToRead.begin(); it != groupIDsToRead.end(); ) {
        const TGroupId groupId = *it;
        TGroupInfo *group = FindGroup(groupId);
        if (group || discard) {
            if (group && group->IsBackupPileMember() && nodeId) {
                // A syncer assignment supplies the child and its parent without a GetGroup request.
                // The warden can keep using both proxies after the assignment finishes.
                if (auto* node = FindNode(nodeId); node && node->ConnectedServerId) {
                    SubscribeNodeToGroup(nodeId, *node, groupId);
                    if (group->BridgeProxyGroupId) {
                        SubscribeNodeToGroup(nodeId, *node, *group->BridgeProxyGroupId);
                    }
                }
            }
            NKikimrBlobStorage::TNodeWardenServiceSet *serviceSetProto = result->Record.MutableServiceSet();
            if (!group) {
                auto *groupProto = serviceSetProto->AddGroups();
                groupProto->SetGroupID(groupId.GetRawId());
                groupProto->SetEntityStatus(NKikimrBlobStorage::DESTROY);
            } else if (group->Listable()) {
                const TStoragePoolInfo& info = StoragePools.at(group->StoragePoolId);

                TMaybe<TKikimrScopeId> scopeId;
                if (info.SchemeshardId && info.PathItemId) {
                    scopeId.ConstructInPlace(*info.SchemeshardId, *info.PathItemId);
                } else {
                    Y_ABORT_UNLESS(!info.SchemeshardId && !info.PathItemId);
                }

                SerializeGroupInfo(serviceSetProto->AddGroups(), *group, info, scopeId);
            } else if (nodeId) {
                // Publish the group once its BlobDepot setup succeeds or fails.
                group->WaitingNodes.insert(nodeId);
                GetNode(nodeId).WaitingForGroups.insert(group->ID);
            }

            // this group is processed, remove it from the set
            it = groupIDsToRead.erase(it);
        } else {
            ++it; // keep this group in the set as deleted one
        }
    }
}

void TBlobStorageController::ReadPDisk(const TPDiskId& pdiskId, const TPDiskInfo& pdisk,
        TEvBlobStorage::TEvControllerNodeServiceSetUpdate *result, const NKikimrBlobStorage::EEntityStatus entityStatus) {
    NKikimrBlobStorage::TNodeWardenServiceSet *serviceSet = result->Record.MutableServiceSet();
    NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk *pDisk = serviceSet->AddPDisks();
    if (const auto it = StaticPDiskMap.find(pdiskId); it != StaticPDiskMap.end()) {
        pDisk->CopyFrom(it->second);
    } else {
        pDisk->SetNodeID(pdiskId.NodeId);
        pDisk->SetPDiskID(pdiskId.PDiskId);
        if (pdisk.Path) {
            pDisk->SetPath(pdisk.Path);
        } else if (pdisk.LastSeenPath) {
            pDisk->SetPath(pdisk.LastSeenPath);
        }
        pDisk->SetPDiskCategory(pdisk.Kind.GetRaw());
        pDisk->SetPDiskGuid(pdisk.Guid);
        if (pdisk.PDiskConfig && !pDisk->MutablePDiskConfig()->ParseFromString(pdisk.PDiskConfig)) {
            YDB_LOG_CRIT("PDiskConfig invalid",
                {"marker", "BSCTXRN02"},
                {"nodeId", pdiskId.NodeId},
                {"PDiskId", pdiskId.PDiskId});
        }
    }
    pDisk->SetExpectedSerial(pdisk.ExpectedSerial);
    pDisk->SetManagementStage(SerialManagementStage);
    pDisk->SetSpaceColorBorder(PDiskSpaceColorBorder);
    pDisk->SetEntityStatus(entityStatus);
    if (pdisk.Mood == TPDiskMood::ReadOnly) {
        pDisk->SetReadOnly(true);
    } else if (pdisk.Mood == TPDiskMood::Stop) {
        pDisk->SetStop(true);
    }
}

void TBlobStorageController::ReadVSlot(const TVSlotInfo& vslot, TEvBlobStorage::TEvControllerNodeServiceSetUpdate *result) {
    NKikimrBlobStorage::TNodeWardenServiceSet *serviceSet = result->Record.MutableServiceSet();
    NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk *vDisk = serviceSet->AddVDisks();
    Serialize(vDisk->MutableVDiskLocation(), vslot);

    VDiskIDFromVDiskID(vslot.GetVDiskId(), vDisk->MutableVDiskID());

    vDisk->SetVDiskKind(vslot.Kind);
    if (vslot.IsBeingDeleted()) {
        vDisk->SetDoDestroy(true);
        vDisk->SetEntityStatus(NKikimrBlobStorage::DESTROY);
    } else if (vslot.Mood == TMood::Wipe) {
        vDisk->SetDoWipe(true);
    } else if (vslot.Mood == TMood::ReadOnly) {
        vDisk->SetReadOnly(true);
    }

    if (TGroupInfo *group = FindGroup(vslot.GroupId)) {
        const TStoragePoolInfo& info = StoragePools.at(group->StoragePoolId);
        vDisk->SetStoragePoolName(info.Name);
        vDisk->SetGroupSizeInUnits(group->GroupSizeInUnits);
        info.FillVDiskOverrides(vDisk);

        const TVSlotFinder vslotFinder{[this](TVSlotId vslotId, auto&& callback) {
            if (const TVSlotInfo *vslot = FindVSlot(vslotId)) {
                callback(*vslot);
            }
        }};

        SerializeDonors(vDisk, vslot, *group, vslotFinder);
    } else {
        Y_ABORT_UNLESS(vslot.Mood != TMood::Donor);
    }
}

void TBlobStorageController::Handle(TEvBlobStorage::TEvControllerRegisterNode::TPtr& ev) {
    Execute(new TTxRegisterNode(ev, this));
}

void TBlobStorageController::Handle(TEvBlobStorage::TEvControllerUpdateNodeDrives::TPtr& ev) {
    auto& record = ev->Get()->Record;
    if (record.GetNodeId() != ev->Sender.NodeId()) {
        YDB_LOG_ERROR("NodeId field mismatch",
            {"marker", "BSCTXRN13"},
            {"request", record},
            {"sender", ev->Sender});
        return;
    }
    Execute(new TTxUpdateNodeDrives(std::move(record), this));
}

void TBlobStorageController::Handle(TEvTabletPipe::TEvServerConnected::TPtr& ev) {
    auto&& [it, inserted] = PipeServerToNode.emplace(ev->Get()->ServerId, std::nullopt);
    Y_DEBUG_ABORT_UNLESS(inserted);
}

void TBlobStorageController::Handle(TEvTabletPipe::TEvServerDisconnected::TPtr& ev) {
    if (auto it = PipeServerToNode.find(ev->Get()->ServerId); it != PipeServerToNode.end()) {
        if (auto&& nodeId = it->second) {
            OnWardenDisconnected(*nodeId, it->first);
        }
        ConfigLock.erase(it->first);
        PipeServerToNode.erase(it);
    } else {
        Y_DEBUG_ABORT_UNLESS(false);
    }
}

bool TBlobStorageController::OnRegisterNode(const TActorId& serverId, TNodeId nodeId, TActorId interconnectSessionId) {
    if (auto it = PipeServerToNode.find(serverId); it != PipeServerToNode.end()) {
        Y_ABORT_UNLESS(!it->second);
        it->second = nodeId;
        OnWardenConnected(nodeId, serverId, interconnectSessionId);
        return true;
    } else {
        return false;
    }
}

void TBlobStorageController::OnWardenConnected(TNodeId nodeId, TActorId serverId, TActorId interconnectSessionId) {
    TNodeInfo& node = GetNode(nodeId);
    if (node.ConnectedServerId) { // if this is a new connection instead of obsolete one, do reset some logic
        for (const TGroupId groupId : std::exchange(node.WaitingForGroups, {})) {
            if (TGroupInfo *group = FindGroup(groupId)) {
                group->WaitingNodes.erase(nodeId);
            }
        }
        for (TGroupId groupId : std::exchange(node.GroupsRequested, {})) {
            GroupToNode.erase(std::make_tuple(groupId, nodeId));
        }
        ScrubState.OnNodeDisconnected(nodeId);
        EraseKnownDrivesOnDisconnected(&node);
        OnStandbyWriterLost(nodeId);
    }
    node.ConnectedServerId = serverId;
    node.Registered = false;
    node.InterconnectSessionId = interconnectSessionId;

    for (auto it = PDisks.lower_bound(TPDiskId::MinForNode(nodeId)); it != PDisks.end() && it->first.NodeId == nodeId; ++it) {
        it->second->UpdateOperational(true);
        SysViewChangedPDisks.insert(it->first);
    }

    // the warden (possibly restarted) numbers its metrics reports anew
    const TVSlotId startingId(nodeId, Min<Schema::VSlot::PDiskID::Type>(), Min<Schema::VSlot::VSlotID::Type>());
    for (auto it = VSlots.lower_bound(startingId); it != VSlots.end() && it->first.NodeId == nodeId; ++it) {
        it->second->LastMetricsSequence = 0;
    }

    node.LastConnectTimestamp = TInstant::Now();
    node.DisconnectedTimestampMono = TMonotonic::Max();

    ShredState.OnWardenConnected(nodeId);
}

void TBlobStorageController::OnWardenDisconnected(TNodeId nodeId, TActorId serverId) {
    TNodeInfo& node = GetNode(nodeId);
    if (node.ConnectedServerId != serverId) {
        return; // a race
    }
    node.ConnectedServerId = {};
    node.InterconnectSessionId = {};
    node.Registered = false;
    DatabaseSpace.UnsubscribeNode(nodeId);
    OnStandbyWriterLost(nodeId);

    for (const TGroupId groupId : std::exchange(node.WaitingForGroups, {})) {
        if (TGroupInfo *group = FindGroup(groupId)) {
            group->WaitingNodes.erase(nodeId);
        }
    }

    const TInstant now = TActivationContext::Now();
    const TMonotonic mono = TActivationContext::Monotonic();
    std::vector<TVDiskAvailabilityTiming> timingQ;
    for (auto it = PDisks.lower_bound(TPDiskId::MinForNode(nodeId)); it != PDisks.end() && it->first.NodeId == nodeId; ++it) {
        it->second->UpdateOperational(false);
        SysViewChangedPDisks.insert(it->first);
    }
    const TVSlotId startingId(nodeId, Min<Schema::VSlot::PDiskID::Type>(), Min<Schema::VSlot::VSlotID::Type>());
    std::vector<TEvControllerUpdateSelfHealInfo::TVDiskStatusUpdate> updates;
    for (auto it = VSlots.lower_bound(startingId); it != VSlots.end() && it->first.NodeId == nodeId; ++it) {
        ClearVDiskResourceMetrics(it->second->Metrics);
        if (it->second->Group) {
            if (it->second->IsReady) {
                NotReadyVSlotIds.insert(it->second->VSlotId);
            }
            it->second->SetStatus(NKikimrBlobStorage::EVDiskStatus::ERROR, mono, now, false, this);
            timingQ.emplace_back(*it->second);
            updates.push_back({
                .VDiskId = it->second->GetVDiskId(),
                .OnlyPhantomsRemain = it->second->IsReplicatingWithPhantomsOnly(),
                .IsReady = it->second->IsReady,
                .VDiskStatus = it->second->GetStatus(),
            });
            ScrubState.UpdateVDiskState(&*it->second);
            SysViewChangedVSlots.insert(it->second->VSlotId);
        }
    }
    for (auto it = StaticVSlots.lower_bound(startingId); it != StaticVSlots.end() && it->first.NodeId == nodeId; ++it) {
        auto& slot = it->second;
        if (slot.VDiskMetrics) {
            ClearVDiskResourceMetrics(*slot.VDiskMetrics);
        }
        slot.ReadySince = TMonotonic::Max();
        slot.VDiskStatus = NKikimrBlobStorage::EVDiskStatus::ERROR;
        slot.OnlyPhantomsRemain = false;
        updates.push_back({
            .VDiskId = slot.VDiskId,
            .OnlyPhantomsRemain = slot.IsReplicatingWithPhantomsOnly(),
            .ReadySince = slot.ReadySince,
            .VDiskStatus = slot.VDiskStatus,
        });
        SysViewChangedVSlots.insert(it->first);
    }
    if (!updates.empty()) {
        Send(SelfHealId, new TEvControllerUpdateSelfHealInfo(std::move(updates)));
    }
    ScrubState.OnNodeDisconnected(nodeId);
    EraseKnownDrivesOnDisconnected(&node);
    if (!timingQ.empty()) {
        Execute(CreateTxUpdateLastSeenReady(std::move(timingQ)));
    }
    for (TGroupId groupId : std::exchange(node.GroupsRequested, {})) {
        GroupToNode.erase(std::make_tuple(groupId, nodeId));
    }
    node.LastDisconnectTimestamp = now;
    node.DisconnectedTimestampMono = mono;
    Execute(new TTxUpdateNodeDisconnectTimestamp(nodeId, this));
    if (!StandbySealingTargets.empty()) {
        ScheduleSyncers(); // the seals waiting for the node stop waiting in a while
    }
}

void TBlobStorageController::EraseKnownDrivesOnDisconnected(TNodeInfo *nodeInfo) {
    nodeInfo->KnownDrives.clear();
}

void TBlobStorageController::SendToWarden(TNodeId nodeId, std::unique_ptr<IEventBase> ev, ui64 cookie) {
    Y_ABORT_UNLESS(nodeId);
    if (TNodeInfo* node = FindNode(nodeId); node && node->ConnectedServerId) {
        auto h = std::make_unique<IEventHandle>(MakeBlobStorageNodeWardenID(nodeId), SelfId(), ev.release(), 0, cookie);
        if (node->InterconnectSessionId) {
            h->Rewrite(TEvInterconnect::EvForward, node->InterconnectSessionId);
        }
        TActivationContext::Send(h.release());
    } else {
        YDB_LOG_WARN("SendToWarden dropped event",
            {"marker", "BSC17"},
            {"nodeId", nodeId},
            {"type", ev->Type()});
    }
}

void TBlobStorageController::SendInReply(const IEventHandle& query, std::unique_ptr<IEventBase> ev) {
    auto h = std::make_unique<IEventHandle>(query.Sender, SelfId(), ev.release(), 0, query.Cookie);
    if (query.InterconnectSession) {
        h->Rewrite(TEvInterconnect::EvForward, query.InterconnectSession);
    }
    TActivationContext::Send(h.release());
}

} // NKikimr::NBsController
