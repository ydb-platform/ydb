#include "config.h"

namespace NKikimr::NBsController {

    void TBlobStorageController::TConfigState::ExecuteStep(const NKikimrBlobStorage::TDefineBox& cmd, TStatus& /*status*/) {
        const TBoxId &id = cmd.GetBoxId();
        const ui64 nextGen = CheckGeneration(cmd, Boxes.Get(), id);

        TBoxInfo box;
        box.Name = cmd.GetName();
        box.Generation = nextGen;
        for (const auto &userId : cmd.GetUserId()) {
            box.UserIds.emplace(id, userId);
        }
        THashSet<TNodeId> usedNodes;
        for (const auto &host : cmd.GetHost()) {
            TBoxInfo::THostKey hostKey;
            hostKey.BoxId = id;

            NKikimrBlobStorage::THostKey key = NormalizeHostKey(host.GetKey());
            hostKey.Fqdn = key.GetFqdn();
            hostKey.IcPort = key.GetIcPort();

            TBoxInfo::THostInfo info;
            info.HostConfigId = host.GetHostConfigId();
            if (const ui32 nodeId = host.GetEnforcedNodeId()) {
                info.EnforcedNodeId = nodeId;
            }

            const auto &hostConfigs = HostConfigs.Get();
            if (!hostConfigs.count(info.HostConfigId)) {
                throw TExHostConfigNotFound(info.HostConfigId);
            }

            const auto [it, inserted] = box.Hosts.emplace(std::move(hostKey), std::move(info));
            if (!inserted) {
                throw TExError() << "duplicate HostKey" << TErrorParams::BoxId(id) << TErrorParams::Fqdn(it->first.Fqdn)
                    << TErrorParams::IcPort(it->first.IcPort);
            }
        }

        auto &boxes = Boxes.Unshare();
        boxes[id] = std::move(box);
        Fit.Boxes.insert(id);
    }

    void TBlobStorageController::TConfigState::ExecuteStep(const NKikimrBlobStorage::TReadBox& cmd, TStatus& status) {
        TSet<TBoxId> queryIds;
        if (cmd.BoxIdSize()) {
            const auto &ids = cmd.GetBoxId();
            queryIds.insert(ids.begin(), ids.end());
        } else {
            for (const auto &kv : Boxes.Get()) {
                queryIds.insert(kv.first);
            }
        }

        const auto &boxes = Boxes.Get();
        for (const TBoxId &id : queryIds) {
            auto it = boxes.find(id);
            if (it == boxes.end()) {
                throw TExError() << "BoxId# " << id << " not found";
            }
            Serialize(status.AddBox(), it->first, it->second);
        }
    }

    void TBlobStorageController::TConfigState::ExecuteStep(const NKikimrBlobStorage::TDeleteBox& cmd, TStatus& /*status*/) {
        const TBoxId &id = cmd.GetBoxId();
        CheckGeneration(cmd, Boxes.Get(), id);

        auto &boxes = Boxes.Unshare();
        auto it = boxes.find(id);
        if (it == boxes.end()) {
            throw TExError() << "BoxId# " << id << " not found";
        }

        const auto &storagePools = StoragePools.Get();
        using T = std::tuple_element<1, TBoxStoragePoolId>::type;
        const auto min = TBoxStoragePoolId(id, std::numeric_limits<T>::min());
        const auto max = TBoxStoragePoolId(id, std::numeric_limits<T>::max());
        if (storagePools.lower_bound(min) != storagePools.upper_bound(max)) {
            throw TExError() << "BoxId# " << id << " has storage pools";
        }

        boxes.erase(it);
        Fit.Boxes.insert(id);
    }

    void TBlobStorageController::TConfigState::ExecuteStep(const NKikimrBlobStorage::TMergeBoxes& cmd, TStatus& /*status*/) {
        auto& boxes = Boxes.Unshare();

        auto getBox = [&](ui64 boxId, ui64 boxGeneration, const char *name) -> TBoxInfo& {
            auto it = boxes.find(boxId);
            if (it == boxes.end()) {
                throw TExError() << name << " BoxId# " << boxId << " not found";
            }
            TBoxInfo& box = it->second;
            const ui64 generation = box.Generation.GetOrElse(1);
            if (generation != boxGeneration) {
                throw TExError() << name << " BoxId# " << boxId << " Generation# " << generation
                    << " does not match expected Generation# " << boxGeneration;
            }
            box.Generation = generation + 1;
            return box;
        };

        TBoxInfo& origin = getBox(cmd.GetOriginBoxId(), cmd.GetOriginBoxGeneration(), "origin");
        TBoxInfo& target = getBox(cmd.GetTargetBoxId(), cmd.GetTargetBoxGeneration(), "target");

        THashMap<std::tuple<THostConfigId, THostConfigId>, THostConfigId> mergedHostConfigs;

        for (auto& [originKey, originValue] : origin.Hosts) {
            const TBoxInfo::THostKey targetKey = originKey.ChangeBox(cmd.GetTargetBoxId()); // make new key for target set
            if (const auto [it, inserted] = target.Hosts.try_emplace(targetKey, std::move(originValue)); !inserted) {
                TBoxInfo::THostInfo& targetValue = it->second;
                if (targetValue.EnforcedNodeId != originValue.EnforcedNodeId) {
                    throw TExError() << "different EnforcedNodeId for the same HostId# " << THostId(originKey);
                } else {
                    const auto sourceConfigs = std::make_tuple(std::min(originValue.HostConfigId, targetValue.HostConfigId),
                        std::max(originValue.HostConfigId, targetValue.HostConfigId));

                    const auto [jt, inserted] = mergedHostConfigs.try_emplace(sourceConfigs);
                    if (inserted) {
                        auto& hostConfigs = HostConfigs.Unshare();
                        jt->second = hostConfigs.empty() ? 1 : std::prev(hostConfigs.end())->first + 1;
                        Y_ABORT_UNLESS(!hostConfigs.contains(jt->second));
                        THostConfigInfo& newHostConfig = hostConfigs[jt->second];
                        newHostConfig.Generation = 1;

                        auto addDrivesFrom = [&](THostConfigId hostConfigId) {
                            const auto it = hostConfigs.find(hostConfigId);
                            if (it == hostConfigs.end()) {
                                throw TExError() << "missing HostConfig for origin/target box";
                            }
                            for (const auto& [key, value] : it->second.Drives) {
                                const THostConfigInfo::TDriveKey newKey{{jt->second, key.Path}};
                                if (const auto [it, inserted] = newHostConfig.Drives.emplace(newKey, value); !inserted) {
                                    throw TExError() << "duplicate drives in origin/target host configs";
                                }
                            }
                        };
                        addDrivesFrom(originValue.HostConfigId);
                        addDrivesFrom(targetValue.HostConfigId);
                    }
                    targetValue.HostConfigId = jt->second;
                }
            }
        }

        auto& storagePools = StoragePools.Unshare();
        auto& storagePoolGroups = StoragePoolGroups.Unshare();

        for (const auto& item : cmd.GetStoragePoolIdMap()) {
            const TBoxStoragePoolId origin(cmd.GetOriginBoxId(), item.GetOriginStoragePoolId());
            auto it = storagePools.find(origin);
            if (it == storagePools.end()) {
                throw TExError() << "origin StoragePoolId# " << origin << " not found";
            }

            const TBoxStoragePoolId target(cmd.GetTargetBoxId(), item.GetTargetStoragePoolId());
            if (storagePools.count(target)) {
                throw TExError() << "target StoragePoolId# " << target << " is duplicate";
            }

            // update the key for the storage pool; also update PDiskFilters which contain BoxId/StoragePoolId
            auto node = storagePools.extract(it);
            node.key() = target;
            TStoragePoolInfo& sp = node.mapped();

            // fix PDisk filters
            TStoragePoolInfo::TPDiskFilters filters;
            while (sp.PDiskFilters) {
                auto node = sp.PDiskFilters.extract(sp.PDiskFilters.begin());
                node.value().BoxId = cmd.GetTargetBoxId();
                node.value().StoragePoolId = item.GetTargetStoragePoolId();
                filters.insert(filters.end(), std::move(node));
            }
            filters.swap(sp.PDiskFilters);

            // fix user ids
            TStoragePoolInfo::TUserIds userIds;
            while (sp.UserIds) {
                auto node = sp.UserIds.extract(sp.UserIds.begin());
                node.value() = std::tuple_cat(target, std::tie(std::get<2>(node.value())));
                userIds.insert(userIds.end(), std::move(node));
            }
            userIds.swap(sp.UserIds);

            storagePools.insert(std::move(node));

            // process storage pool to group mapping
            for (auto it = storagePoolGroups.lower_bound({origin, Min<TGroupId>()});
                    it != storagePoolGroups.end() && it->first == origin; ) {
                auto node = storagePoolGroups.extract(it++);

                // update storage pool id mapping in group itself
                TGroupInfo *group = Groups.FindForUpdate(node.value().second);
                Y_ABORT_UNLESS(group);
                Y_ABORT_UNLESS(group->StoragePoolId == origin);
                group->StoragePoolId = target;

                // update the key and insert item back into map
                node.value().first = target;
                storagePoolGroups.insert(std::move(node));
            }
        }

        auto it = storagePools.lower_bound(TBoxStoragePoolId(cmd.GetOriginBoxId(), 0));
        if (it != storagePools.end() && std::get<0>(it->first) == cmd.GetOriginBoxId()) {
            throw TExError() << "not all storage pools from origin Box are enlisted in StoragePoolIdMap field";
        }

        // process PDisks of this box
        PDisks.ForEach([&](const TPDiskId& pdiskId, const TPDiskInfo& pdiskInfo) {
            if (pdiskInfo.BoxId == cmd.GetOriginBoxId()) {
                TPDiskInfo *mut = PDisks.FindForUpdate(pdiskId);
                Y_ABORT_UNLESS(mut);
                mut->BoxId = cmd.GetTargetBoxId();
            }
        });

        // drop origin box
        boxes.erase(cmd.GetOriginBoxId());
    }

    template <class T>
    TPDiskId GetPDiskId(const TBlobStorageController::TConfigState& state, const T& command) {
        if (command.HasTargetPDiskId() && command.HasTargetPDiskLocation()) {
            throw TExError() << "Only one of TargetPDiskId or PDiskLocation can be specified";
        }

        if (command.HasTargetPDiskId()) {
            const NKikimrBlobStorage::TPDiskId& pdiskId = command.GetTargetPDiskId();
            ui32 targetNodeId = pdiskId.GetNodeId();
            ui32 targetPDiskId = pdiskId.GetPDiskId();
            if (const auto& hostId = state.HostRecords->GetHostId(targetNodeId)) {
                TPDiskId target(targetNodeId, targetPDiskId);
                if (state.PDisks.Find(target) && !state.PDisksToRemove.contains(target)) {
                    return target;
                }
                throw TExPDiskNotFound(targetNodeId, targetPDiskId);
            }
            throw TExHostNotFound(targetNodeId);
        } else if (command.HasTargetPDiskLocation()) {
            const NKikimrBlobStorage::TPDiskLocation& pdiskLocation = command.GetTargetPDiskLocation();
            const TString& targetFqdn = pdiskLocation.GetFqdn();
            const TString& targetDiskPath = pdiskLocation.GetPath();

            auto range = state.HostRecords->ResolveNodeId(targetFqdn);

            for (auto it = range.first; it != range.second; ++it) {
                const TNodeId nodeId = it->second;
                if (const auto& pdiskId = state.FindPDiskByLocation(nodeId, targetDiskPath)) {
                    return *pdiskId;
                }
            }

            throw TExPDiskNotFound(targetFqdn, targetDiskPath);
        }
        throw TExError() << "Either TargetPDiskId or PDiskLocation must be specified";
    }

    void TBlobStorageController::TConfigState::ExecuteStep(const NKikimrBlobStorage::TRestartPDisk& cmd, TStatus& /*status*/) {
        TPDiskId pdiskId = GetPDiskId(*this, cmd);

        TPDiskInfo *pdisk = PDisks.FindForUpdate(pdiskId);

        if (!pdisk) {
            throw TExPDiskNotFound(pdiskId.NodeId, pdiskId.PDiskId);
        }

        pdisk->Mood = TPDiskMood::Restarting;

        for (const auto& [id, slot] : pdisk->VSlotsOnPDisk) {
            if (slot->Group) {
                auto *m = VSlots.FindForUpdate(slot->VSlotId);
                m->VDiskStatus = NKikimrBlobStorage::EVDiskStatus::ERROR;
                m->OnlyPhantomsRemain = false;
                m->IsReady = false;
                TGroupInfo *group = Groups.FindForUpdate(slot->Group->ID);
                GroupFailureModelChanged.insert(slot->Group->ID);
                group->CalculateGroupStatus();
            }
        }
    }

    void TBlobStorageController::TConfigState::ExecuteStep(const NKikimrBlobStorage::TSetPDiskReadOnly& cmd, TStatus& /*status*/) {
        TPDiskId pdiskId = GetPDiskId(*this, cmd);

        TPDiskInfo *pdisk = PDisks.FindForUpdate(pdiskId);

        if (!pdisk) {
            throw TExPDiskNotFound(pdiskId.NodeId, pdiskId.PDiskId);
        }

        if (cmd.GetValue()) {
            pdisk->Mood = TPDiskMood::ReadOnly;

            for (const auto& [id, slot] : pdisk->VSlotsOnPDisk) {
                if (slot->Group) {
                    auto *m = VSlots.FindForUpdate(slot->VSlotId);
                    m->VDiskStatus = NKikimrBlobStorage::EVDiskStatus::ERROR;
                    m->OnlyPhantomsRemain = false;
                    m->IsReady = false;
                    TGroupInfo *group = Groups.FindForUpdate(slot->Group->ID);
                    GroupFailureModelChanged.insert(slot->Group->ID);
                    group->CalculateGroupStatus();
                }
            }
        } else {
            pdisk->Mood = TPDiskMood::Normal;
        }
    }

    void TBlobStorageController::TConfigState::ExecuteStep(const NKikimrBlobStorage::TStopPDisk& cmd, TStatus& /*status*/) {
        TPDiskId pdiskId = GetPDiskId(*this, cmd);

        TPDiskInfo *pdisk = PDisks.FindForUpdate(pdiskId);

        if (!pdisk) {
            throw TExPDiskNotFound(pdiskId.NodeId, pdiskId.PDiskId);
        }

        pdisk->Mood = TPDiskMood::Stop;

        for (const auto& [id, slot] : pdisk->VSlotsOnPDisk) {
            if (slot->Group) {
                auto *m = VSlots.FindForUpdate(slot->VSlotId);
                m->VDiskStatus = NKikimrBlobStorage::EVDiskStatus::ERROR;
                m->OnlyPhantomsRemain = false;
                m->IsReady = false;
                TGroupInfo *group = Groups.FindForUpdate(slot->Group->ID);
                GroupFailureModelChanged.insert(slot->Group->ID);
                group->CalculateGroupStatus();
            }
        }
    }

    void TBlobStorageController::TConfigState::ExecuteStep(const NKikimrBlobStorage::TPopulatePDisk& cmd, TStatus& /*status*/) {
        const TPDiskId destinationPDiskId = GetPDiskId(*this, cmd.GetDestinationPDisk());

        const TPDiskInfo *destinationPDisk = PDisks.Find(destinationPDiskId);

        if (!destinationPDisk) {
            throw TExPDiskNotFound(destinationPDiskId.NodeId, destinationPDiskId.PDiskId);
        }

        const bool hasExplicitVDisks = cmd.VDiskIdSize() != 0;
        if (!hasExplicitVDisks) {
            throw TExError() << "Specify non-empty VDiskId list";
        }

        TVector<const TVSlotInfo*> selected;
        THashSet<TVSlotId> selectedIds;

        selected.reserve(cmd.VDiskIdSize());
        for (const auto& protoVDiskId : cmd.GetVDiskId()) {
            const TVDiskID vdiskId = VDiskIDFromVDiskID(protoVDiskId);

            const TGroupInfo *group = Groups.Find(vdiskId.GroupID);
            if (!group) {
                throw TExGroupNotFound(vdiskId.GroupID.GetRawId());
            }
            if (group->VDisksInGroup.empty()) {
                throw TExReassignNotViable() << "GroupId# " << group->ID << " has no active VDisks";
            }
            if (!group->Topology->IsValidId(vdiskId)) {
                throw TExError() << "VDiskId# " << vdiskId << " out of range";
            }
            if (vdiskId.GroupGeneration && vdiskId.GroupGeneration != group->Generation) {
                throw TExGroupGenerationMismatch(group->ID.GetRawId(), vdiskId.GroupGeneration, group->Generation);
            }

            const ui32 orderNumber = group->Topology->GetOrderNumber(vdiskId);
            const TVSlotInfo *slot = group->VDisksInGroup.at(orderNumber);
            Y_ABORT_UNLESS(slot);

            if (slot->IsBeingDeleted() || slot->Mood == TMood::Donor) {
                throw TExReassignNotViable() << "VDiskId# " << vdiskId << " is not movable at the moment";
            }
            if (!selectedIds.insert(slot->VSlotId).second) {
                throw TExError() << "Duplicate VDiskId# " << vdiskId;
            }

            if (slot->VSlotId.ComprisingPDiskId() != destinationPDiskId) {
                selected.push_back(slot);
            }
        }

        for (const TVSlotInfo *slot : selected) {
            Y_ABORT_UNLESS(slot->Group);
            const auto [it, inserted] = ExplicitReconfigureMap.emplace(slot->VSlotId, destinationPDiskId);
            if (!inserted) {
                throw TExError() << "VSlotId# " << slot->VSlotId << " is already scheduled for reassignment";
            }

            if (cmd.GetSuppressDonorMode()) {
                SuppressDonorMode.insert(slot->VSlotId);
            }

            Fit.PoolsAndGroups.emplace(slot->Group->StoragePoolId, slot->Group->ID);
        }
    }

    void TBlobStorageController::TConfigState::ExecuteStep(const NKikimrBlobStorage::TMovePDisk& cmd, TStatus& /*status*/) {
        TPDiskId sourcePDiskId = GetPDiskId(*this, cmd.GetSourcePDisk());
        TPDiskId destinationPDiskId = GetPDiskId(*this, cmd.GetDestinationPDisk());

        TPDiskInfo *sourcePDisk = PDisks.FindForUpdate(sourcePDiskId);
        TPDiskInfo *destinationPDisk = PDisks.FindForUpdate(destinationPDiskId);

        if (!sourcePDisk) {
            throw TExPDiskNotFound(sourcePDiskId.NodeId, sourcePDiskId.PDiskId);
        }

        if (!destinationPDisk) {
            throw TExPDiskNotFound(destinationPDiskId.NodeId, destinationPDiskId.PDiskId);
        }

        if (sourcePDiskId == destinationPDiskId) {
            throw TExError() << "Source and destination PDiskIds are the same: " << sourcePDiskId;
        }

        if (destinationPDisk->Mood != TPDiskMood::Stop) {
            // It's a loose check, but actually destination disk can't start because the drive is locked by
            // the source disk, so we can safely assume that it is stopped if mood is Stop.
            throw TExError() << "Destination PDisk is not stopped: " << destinationPDiskId;
        }

        for (const auto& [id, srcSlot] : sourcePDisk->VSlotsOnPDisk) {
            if (!srcSlot->Group) {
                continue;
            }
            TBridgePileId requiredPileId = srcSlot->Group->BridgePileId;
            if (const auto* owner = StoragePools.Get().at(srcSlot->Group->StoragePoolId).GetBackupPile(BridgeInfo.get())) {
                requiredPileId = owner->BridgePileId;
            }
            if (requiredPileId) {
                const auto* pile = BridgeInfo->GetPileForNode(destinationPDiskId.NodeId);
                if (!pile || pile->BridgePileId != requiredPileId) {
                    throw TExError() << "Can't move VDisk of GroupId# " << srcSlot->Group->ID << " to NodeId# "
                        << destinationPDiskId.NodeId << " outside its pile";
                }
            }
        }

        if (!destinationPDisk->VSlotsOnPDisk.empty()) {
            // the destination PDisk gets the drive of the source one: its VDisks would lose their data, and a slot being
            // deleted would be slain over the new drive, which may hold the VDisk of the same group position
            const TVSlotInfo& vslot = *destinationPDisk->VSlotsOnPDisk.begin()->second;
            throw TExError() << "Destination PDisk has VSlots: " << destinationPDiskId << " VSlotId# " << vslot.VSlotId
                << (vslot.IsBeingDeleted() ? " is being deleted" : "");
        }

        // Destination PDisk's GUID is not the same as source PDisk's GUID yet,
        // set it to the source PDisk's GUID, so that it can start.
        destinationPDisk->Guid = sourcePDisk->Guid;

        for (const auto& [id, srcSlot] : sourcePDisk->VSlotsOnPDisk) {
            TVSlotId newSlotId(destinationPDiskId, srcSlot->VSlotId.VSlotId);

            if (srcSlot->Group) {
                TVDiskIdShort diskId = srcSlot->GetShortVDiskId();

                auto* group = Groups.FindForUpdate(srcSlot->Group->ID);

                // Remove source slot from the group, so ConstructInplaceNewEntry can populate it with the new slot.
                const ui32 orderNumber = group->Topology->GetOrderNumber(diskId);
                group->VDisksInGroup[orderNumber] = nullptr;
                GroupContentChanged.insert(group->ID);

                // Create a new slot on the destination PDisk.
                TVSlotInfo *dstSlot = VSlots.ConstructInplaceNewEntry(newSlotId, newSlotId, destinationPDisk,
                    srcSlot->GroupId, srcSlot->GroupGeneration, group->Generation, srcSlot->Kind, srcSlot->RingIdx,
                    srcSlot->FailDomainIdx, srcSlot->VDiskIdx, TMood::Normal, group, &Self.VSlotReadyTimestampQ,
                    TInstant::Zero(), TDuration::Zero(), 0, 0);

                dstSlot->VDiskStatusTimestamp = Mono;

                // The VDisk keeps replicating from its donors.
                dstSlot->Donors = srcSlot->Donors;

                UncommittedVSlots.insert(newSlotId);
            } else {
                // The slot is out of its group: it is either a donor or a slot being deleted that its node hasn't
                // confirmed yet. Its data is on the drive, so it moves along: the donor keeps serving its acceptor from
                // the new place, and the node of the destination PDisk destroys the slot being deleted.
                TGroupInfo *group = Groups.FindForUpdate(srcSlot->GroupId);
                if (srcSlot->Mood == TMood::Donor) {
                    Y_ABORT_UNLESS(group);
                    const ui32 orderNumber = group->Topology->GetOrderNumber(srcSlot->GetShortVDiskId());
                    TVSlotInfo *acceptor = VSlots.FindForUpdate(group->VDisksInGroup[orderNumber]->VSlotId);
                    Y_ABORT_UNLESS(acceptor);
                    const size_t numErased = acceptor->Donors.erase(srcSlot->VSlotId);
                    Y_ABORT_UNLESS(numErased);
                    acceptor->Donors.insert(newSlotId);
                } else {
                    Y_ABORT_UNLESS(srcSlot->IsBeingDeleted());
                    if (group) {
                        const size_t numErased = group->VSlotsBeingDeleted.erase(srcSlot->VSlotId);
                        Y_ABORT_UNLESS(numErased);
                        group->VSlotsBeingDeleted.insert(newSlotId);
                    }
                }

                TVSlotInfo *dstSlot = VSlots.ConstructInplaceNewEntry(newSlotId, newSlotId, destinationPDisk,
                    srcSlot->GroupId, srcSlot->GroupPrevGeneration, srcSlot->GroupGeneration, srcSlot->Kind,
                    srcSlot->RingIdx, srcSlot->FailDomainIdx, srcSlot->VDiskIdx, srcSlot->Mood, group,
                    &Self.VSlotReadyTimestampQ, srcSlot->LastSeenReady, srcSlot->ReplicationTime,
                    srcSlot->DDiskNumVChunksClaimed, srcSlot->PersistentBufferRefs);

                dstSlot->VDiskStatusTimestamp = Mono;
            }

            // Remove old slot from the source PDisk.
            VSlots.DeleteExistingEntry(srcSlot->VSlotId);
        }

        // "Move" all slots from source PDisk to destination PDisk.
        //destinationPDisk->VSlotsOnPDisk.insert(sourcePDisk->VSlotsOnPDisk.begin(), sourcePDisk->VSlotsOnPDisk.end());

        for (const auto& [id, slot] : destinationPDisk->VSlotsOnPDisk) {
            if (slot->Group) {
                TGroupInfo *group = Groups.FindForUpdate(slot->Group->ID);
                GroupFailureModelChanged.insert(slot->Group->ID);
                group->CalculateGroupStatus();
            }
        }

        destinationPDisk->Mood = TPDiskMood::Restarting;

        // And remove old pdisk altogether.
        // It will shutdown some time in the future, this can cause a race condition if destination PDisk
        // is restarted before the source PDisk is stopped, but nothing we can do here.
        PDisks.DeleteExistingEntry(sourcePDiskId);
    }

} // namespace NKikimr::NBsController
