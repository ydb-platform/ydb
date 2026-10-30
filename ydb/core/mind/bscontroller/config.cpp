#include "impl.h"
#include "config.h"
#include "diff.h"
#include "table_merger.h"
#include "group_geometry_info.h"

#include <ydb/core/blobstorage/base/data_center_states.h>
#include <ydb/core/blobstorage/base/utility.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include <google/protobuf/unknown_field_set.h>

#include <util/stream/mem.h>

#include <algorithm>
#include <map>
#include <vector>

#define YDB_LOG_THIS_FILE_COMPONENT BS_CONTROLLER_AUDIT

namespace NKikimr::NBsController {

        class TBlobStorageController::TNodeWardenUpdateNotifier {
            TBlobStorageController *Self;
            TConfigState &State;
            THashMap<TNodeId, NKikimrBlobStorage::TEvControllerNodeServiceSetUpdate> Services;
            THashSet<TPDiskId> DeletedPDiskIds;
            THashSet<TVSlotId> PublishedVSlots;
            NKikimrBlobStorage::TCacheUpdate CacheUpdate;

        public:
            TNodeWardenUpdateNotifier(TBlobStorageController *self, TConfigState &state)
                : Self(self)
                , State(state)
            {}

            void Execute() {
                ApplyUpdates();
                PublishVDiskSettings();

                for (auto &pair : Services) {
                    const TNodeId &nodeId = pair.first;

                    if (TNodeInfo *node = Self->FindNode(nodeId); node && node->ConnectedServerId) {
                        auto event = std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>();
                        auto& record = event->Record;
                        pair.second.Swap(&record);
                        record.SetStatus(NKikimrProto::OK);
                        record.SetNodeID(nodeId);
                        record.SetInstanceId(Self->InstanceId);
                        record.SetAvailDomain(AppData()->DomainsInfo->GetDomain()->DomainUid);
                        State.Outbox.emplace_back(nodeId, std::move(event), 0, false, node->ConnectedServerId);
                    }
                }

                if (CacheUpdate.KeyValuePairsSize()) {
                    State.Outbox.emplace_back(Self->SelfId().NodeId(), std::make_unique<NStorage::TEvNodeWardenUpdateCache>(
                        std::move(CacheUpdate)), 0, true);
                }
            }

        private:
            void ApplyUpdates() {
                for (auto&& [base, overlay] : State.PDisks.Diff()) {
                    if (!overlay->second) {
                        ApplyPDiskDeleted(overlay->first, *base->second);
                    } else if (!base) {
                        ApplyPDiskCreated(overlay->first, *overlay->second);
                    } else {
                        ApplyPDiskDiff(overlay->first, *base->second, *overlay->second);
                    }
                }
                for (auto&& [base, overlay] : State.VSlots.Diff()) {
                    if (!overlay->second) {
                        ApplyVSlotDeleted(overlay->first, *base->second);
                    } else if (!base) {
                        ApplyVSlotCreated(overlay->first, *overlay->second);
                    } else {
                        ApplyVSlotDiff(overlay->first, *base->second, *overlay->second);
                    }
                }
                for (auto&& [base, overlay] : State.Groups.Diff()) {
                    if (!overlay->second) {
                        ApplyGroupDeleted(overlay->first, *base->second);
                    } else if (!base) {
                        ApplyGroupCreated(overlay->first, *overlay->second);
                    } else {
                        ApplyGroupDiff(overlay->first, *base->second, *overlay->second);
                    }
                }
            }

            // Resend slot records when pool overrides may have changed or the group was resized. Donors
            // retain their own generation and receive the new size through the slot record.
            void PublishVDiskSettings() {
                THashSet<TGroupId> groups;
                const auto& storagePoolGroups = State.StoragePoolGroups.Get();
                for (const TBoxStoragePoolId& poolId : State.VDiskOverridesChanged) {
                    for (auto it = storagePoolGroups.lower_bound({poolId, Min<TGroupId>()});
                            it != storagePoolGroups.end() && it->first == poolId; ++it) {
                        groups.insert(it->second);
                    }
                }
                for (auto&& [base, overlay] : State.Groups.Diff()) {
                    if (base && overlay->second && (base->second->StoragePoolId != overlay->second->StoragePoolId ||
                            base->second->GroupSizeInUnits != overlay->second->GroupSizeInUnits)) {
                        groups.insert(overlay->first);
                    }
                }

                auto publish = [&](TVSlotId vslotId) {
                    // a slot being wiped gets its record with the mood change once the wipe is done, and NodeWarden
                    // starts the VDisk from that record
                    const TVSlotInfo *vslot = State.VSlots.Find(vslotId);
                    if (vslot && !vslot->IsBeingDeleted() && vslot->Mood != TMood::Wipe &&
                            !PublishedVSlots.contains(vslotId)) {
                        AddVSlotToProtobuf(vslotId, *vslot, static_cast<TMood::EValue>(vslot->Mood));
                    }
                };
                for (TGroupId groupId : groups) {
                    const TGroupInfo *group = State.Groups.Find(groupId);
                    Y_ABORT_UNLESS(group);
                    for (const TVSlotInfo *slot : group->VDisksInGroup) {
                        const TVSlotId vslotId = slot->VSlotId;
                        publish(vslotId);
                        if (const TVSlotInfo *vslot = State.VSlots.Find(vslotId)) {
                            for (const TVSlotId& donorId : vslot->Donors) {
                                publish(donorId);
                            }
                        }
                    }
                }
            }

            void ApplyPDiskCreated(const TPDiskId &pdiskId, const TPDiskInfo &pdiskInfo) {
                NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk *pdisk = CreatePDiskEntry(pdiskId, pdiskInfo);
                pdisk->SetEntityStatus(NKikimrBlobStorage::CREATE);
            }

            void ApplyPDiskDiff(const TPDiskId &pdiskId, const TPDiskInfo &prev, const TPDiskInfo &cur) {
                if (prev.Mood != cur.Mood ||
                        prev.ExpectedSlotCount != cur.ExpectedSlotCount ||
                        prev.SlotSizeInUnits != cur.SlotSizeInUnits ||
                        prev.ExpectedSlotSize != cur.ExpectedSlotSize ||
                        prev.MaxSlots != cur.MaxSlots) {
                    CreatePDiskEntry(pdiskId, cur);
                }
            }

            void ApplyPDiskDeleted(const TPDiskId &pdiskId, const TPDiskInfo &pdiskInfo) {
                DeletedPDiskIds.insert(pdiskId);
                TNodeInfo *nodeInfo = Self->FindNode(pdiskId.NodeId);
                if (!State.StaticPDisks.count(pdiskId) || (nodeInfo && nodeInfo->DeclarativePDiskManagement)) {
                    NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk *pdisk = CreatePDiskEntry(pdiskId, pdiskInfo);
                    pdisk->SetEntityStatus(NKikimrBlobStorage::DESTROY);
                }
            }

            NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk *CreatePDiskEntry(const TPDiskId &fullPDiskId,
                    const TPDiskInfo &pdiskInfo) {
                const ui32 nodeId = fullPDiskId.NodeId;
                const ui32 pdiskId = fullPDiskId.PDiskId;

                auto& query = Services[nodeId];
                NKikimrBlobStorage::TNodeWardenServiceSet &service = *query.MutableServiceSet();
                NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk *pdisk = service.AddPDisks();
                pdisk->SetNodeID(nodeId);
                pdisk->SetPDiskID(pdiskId);
                if (pdiskInfo.Path) {
                    pdisk->SetPath(pdiskInfo.Path);
                } else if (pdiskInfo.LastSeenPath) {
                    pdisk->SetPath(pdiskInfo.LastSeenPath);
                }
                pdisk->SetPDiskGuid(pdiskInfo.Guid);
                pdisk->SetPDiskCategory(pdiskInfo.Kind.GetRaw());
                pdisk->SetExpectedSerial(pdiskInfo.ExpectedSerial);
                pdisk->SetManagementStage(Self->SerialManagementStage);
                if (pdiskInfo.PDiskConfig && !pdisk->MutablePDiskConfig()->ParseFromString(pdiskInfo.PDiskConfig)) {
                    // TODO(alexvru): report this somehow
                }
                pdisk->SetSpaceColorBorder(Self->PDiskSpaceColorBorder);

                switch (pdiskInfo.Mood) {
                    case NBsController::TPDiskMood::EValue::Normal:
                        break;
                    case NBsController::TPDiskMood::EValue::Restarting:
                        pdisk->SetEntityStatus(NKikimrBlobStorage::RESTART);
                        break;
                    case NBsController::TPDiskMood::EValue::ReadOnly:
                        pdisk->SetReadOnly(true);
                        break;
                    case NBsController::TPDiskMood::EValue::Stop:
                        pdisk->SetStop(true);
                        break;
                }

                if (auto& shred = Self->ShredState; shred.ShouldShred(fullPDiskId, pdiskInfo)) {
                    const auto& generation = shred.GetCurrentGeneration();
                    Y_ABORT_UNLESS(generation);
                    auto *m = query.MutableShredRequest();
                    m->SetShredGeneration(*generation);
                    m->AddPDiskIds(fullPDiskId.PDiskId);
                }

                return pdisk;
            }

            ////////////////////////////////////////////////////////////////////////////////////////////////////////////
            // VSLOT OPERATIONS
            ////////////////////////////////////////////////////////////////////////////////////////////////////////////

            void AddVSlotToProtobuf(const TVSlotId &vslotId, const TVSlotInfo &vslotInfo, TMood::EValue mood,
                    TMaybe<NKikimrBlobStorage::EEntityStatus> status = Nothing()) {
                NKikimrBlobStorage::TNodeWardenServiceSet &service = *Services[vslotId.NodeId].MutableServiceSet();

                NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk &item = *service.AddVDisks();
                PublishedVSlots.insert(vslotId);

                // fill in VDiskID for this new VSlot
                VDiskIDFromVDiskID(vslotInfo.GetVDiskId(), item.MutableVDiskID());

                // fill in VDiskLocation
                const auto it = State.PDiskGuidsForDeletedVSlots.find(vslotId);
                const ui64 pdiskGuid = it != State.PDiskGuidsForDeletedVSlots.end() ? it->second : vslotInfo.PDisk->Guid;
                Serialize(item.MutableVDiskLocation(), vslotId, pdiskGuid);

                // set up kind
                item.SetVDiskKind(vslotInfo.Kind);

                // set destroy/donor flag if needed
                switch (mood) {
                    case TMood::Delete:
                        item.SetDoDestroy(true);
                        item.SetEntityStatus(NKikimrBlobStorage::DESTROY); // set explicitly
                        Y_ABORT_UNLESS(!status);
                        break;

                    case TMood::Donor:
                        Y_ABORT_UNLESS(!status);
                        break;

                    case TMood::Normal:
                        if (status) {
                            item.SetEntityStatus(*status);
                        }
                        break;

                    case TMood::Wipe:
                        item.SetDoWipe(true);
                        break;

                    case TMood::ReadOnly:
                        item.SetReadOnly(true);
                        break;

                    default:
                        Y_ABORT();
                }

                if (const TGroupInfo *group = State.Groups.Find(vslotInfo.GroupId); group && mood != TMood::Delete) {
                    const TStoragePoolInfo& pool = State.StoragePools.Get().at(group->StoragePoolId);
                    item.SetStoragePoolName(pool.Name);
                    item.SetGroupSizeInUnits(group->GroupSizeInUnits);
                    pool.FillVDiskOverrides(&item);

                    const TVSlotFinder vslotFinder{[this](TVSlotId vslotId, auto&& callback) {
                        if (const TVSlotInfo *vslot = State.VSlots.Find(vslotId)) {
                            callback(*vslot);
                        }
                    }};

                    SerializeDonors(&item, vslotInfo, *group, vslotFinder);
                } else {
                    Y_ABORT_UNLESS(mood != TMood::Donor);
                }
            }

            void ApplyVSlotCreated(const TVSlotId &vslotId, const TVSlotInfo &vslotInfo) {
                AddVSlotToProtobuf(vslotId, vslotInfo, TMood::Normal, NKikimrBlobStorage::CREATE);
            }

            void ApplyVSlotDeleted(const TVSlotId& vslotId, const TVSlotInfo& vslotInfo) {
                if (DeletedPDiskIds.contains(vslotId.ComprisingPDiskId()) && vslotInfo.IsBeingDeleted()) {
                    // the slot has been deleted along with its PDisk; although it is useless to slay slots over PDisk
                    // that is being stopped, we issue this command to terminate VDisk actors correctly
                    AddVSlotToProtobuf(vslotId, vslotInfo, TMood::Delete);
                }
            }

            void ApplyVSlotDiff(const TVSlotId &vslotId, const TVSlotInfo &prev, const TVSlotInfo &cur) {
                if (!prev.IsBeingDeleted() && cur.IsBeingDeleted()) {
                    // the slot has started deletion during this update
                    AddVSlotToProtobuf(vslotId, prev, TMood::Delete);
                } else if (prev.Mood != cur.Mood || prev.GroupGeneration != cur.GroupGeneration) {
                    // the slot mood or generation has changed; the slot keeps its mood with the new generation, as on
                    // registration of the node, so that a read-only VDisk stays read-only and the one being wiped
                    // finishes the wipe
                    AddVSlotToProtobuf(vslotId, cur, static_cast<TMood::EValue>(cur.Mood));
                }
            }

            ////////////////////////////////////////////////////////////////////////////////////////////////////////////
            // GROUP OPERATIONS
            ////////////////////////////////////////////////////////////////////////////////////////////////////////////

            void ApplyGroupCreated(const TGroupId& groupId, const TGroupInfo &groupInfo) {
                if (!groupInfo.VDisksInGroup && groupInfo.VirtualGroupState &&
                        groupInfo.VirtualGroupState != NKikimrBlobStorage::EVirtualGroupState::WORKING) {
                    return; // do not report virtual groups that are not properly created yet
                }

                // create ordered map of VDisk entries for group
                THashSet<TNodeId> nodes;
                for (const TVSlotInfo *vslot : groupInfo.VDisksInGroup) {
                    Y_ABORT_UNLESS(vslot->GroupGeneration == groupInfo.Generation);
                    nodes.insert(vslot->VSlotId.NodeId);
                }
                for (auto it = Self->GroupToNode.lower_bound(std::make_tuple(groupId, Min<TNodeId>()));
                        it != Self->GroupToNode.end() && *it <= std::make_tuple(groupId, Max<TNodeId>()); ++it) {
                    const auto [groupId, nodeId] = *it;
                    nodes.insert(nodeId);
                }

                // check tenant id, if necessary
                TMaybe<TKikimrScopeId> scopeId;
                const TStoragePoolInfo& info = State.StoragePools.Get().at(groupInfo.StoragePoolId);
                if (info.SchemeshardId && info.PathItemId) {
                    scopeId = TKikimrScopeId(*info.SchemeshardId, *info.PathItemId);
                } else {
                    Y_ABORT_UNLESS(!info.SchemeshardId && !info.PathItemId);
                }

                // push group information to each node that will receive VDisk status update
                NKikimrBlobStorage::TGroupInfo proto;
                SerializeGroupInfo(&proto, groupInfo, info, scopeId);
                for (TNodeId nodeId : nodes) {
                    NKikimrBlobStorage::TNodeWardenServiceSet *service = Services[nodeId].MutableServiceSet();
                    service->AddGroups()->CopyFrom(proto);
                }

                // push group state notification to NodeWhiteboard (for virtual groups only)
                if (groupInfo.VirtualGroupState) {
                    TBlobStorageGroupInfo::TDynamicInfo dynInfo(groupInfo.ID, groupInfo.Generation);
                    for (const auto& vdisk : groupInfo.VDisksInGroup) {
                        const auto& id = vdisk->VSlotId;
                        dynInfo.PushBackActorId(MakeBlobStorageVDiskID(id.NodeId, id.PDiskId, id.VSlotId));
                    }
                    State.NodeWhiteboardOutbox.emplace_back(new NNodeWhiteboard::TEvWhiteboard::TEvBSGroupStateUpdate(
                        MakeIntrusive<TBlobStorageGroupInfo>(groupInfo.Topology, std::move(dynInfo), info.Name,
                        scopeId, NPDisk::DEVICE_TYPE_UNKNOWN)));
                }

                auto *kvp = CacheUpdate.AddKeyValuePairs();
                kvp->SetKey(Sprintf("G%08" PRIx32, groupId));
                kvp->SetGeneration(groupInfo.Generation);
                const bool success = proto.SerializeToString(kvp->MutableValue());
                Y_DEBUG_ABORT_UNLESS(success);
            }

            void ApplyGroupDeleted(const TGroupId &groupId, const TGroupInfo& /*groupInfo*/) {
                for (const auto &kv : State.Nodes.Get()) {
                    const TNodeId nodeId = kv.first;
                    NKikimrBlobStorage::TNodeWardenServiceSet &service = *Services[nodeId].MutableServiceSet();
                    NKikimrBlobStorage::TGroupInfo &item = *service.AddGroups();
                    item.SetGroupID(groupId.GetRawId());
                    item.SetEntityStatus(NKikimrBlobStorage::DESTROY);
                }

                auto *kvp = CacheUpdate.AddKeyValuePairs();
                kvp->SetKey(Sprintf("G%08" PRIx32, groupId));
                kvp->SetGeneration(Max<ui32>());
            }

            void ApplyGroupDiff(const TGroupId &groupId, const TGroupInfo &prev, const TGroupInfo &cur) {
                if (prev.Generation != cur.Generation) {
                    ApplyGroupCreated(groupId, cur);
                }
                Y_ABORT_UNLESS(prev.VDisksInGroup.size() == cur.VDisksInGroup.size() ||
                    (cur.VDisksInGroup.empty() && cur.DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::DONE) ||
                    // inline pile has been removed along with its pile, the group serves as bridge proxy only now
                    (cur.VDisksInGroup.empty() && prev.IsInlinePile() && !cur.BridgePileId && cur.BridgeGroupInfo) ||
                    (prev.VDisksInGroup.empty() && cur.DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::RECOMMISSIONING));
                for (size_t i = 0; i < Min(prev.VDisksInGroup.size(), cur.VDisksInGroup.size()); ++i) {
                    const TVSlotInfo& prevSlot = *prev.VDisksInGroup[i];
                    const TVSlotInfo& curSlot = *cur.VDisksInGroup[i];
                    if (prevSlot.VSlotId != curSlot.VSlotId) {
                        YDB_LOG_INFO("VDisk moved",
                            {"marker", "BSCA05"},
                            {"uniqueId", State.UniqueId},
                            {"prevSlot", prevSlot.VSlotId},
                            {"curSlot", curSlot.VSlotId},
                            {"VDiskId", curSlot.GetVDiskId()});
                    }
                }
            }
        };

        // Completes the set of groups getting new generation when the changes made so far are committed. It only adds the
        // groups which would be added at commit anyway, so it may be called at any point of the transaction.
        void TBlobStorageController::PropagateGroupContentChanged(TConfigState& state) {
            // virtual group state reported to node wardens may change without explicit group content change (for
            // instance, when decommission starts or BlobDepot creation fails), deliver it with new generation
            for (const auto& [base, overlay] : state.Groups.Diff()) {
                if (base && overlay->second && base->second->GetReportedVirtualGroupState() !=
                        overlay->second->GetReportedVirtualGroupState()) {
                    state.GroupContentChanged.insert(overlay->first);
                }
            }

            // when bridged non-proxy groups get updated, we update parent group too
            THashSet<TGroupId> updates;
            for (TGroupId groupId : state.GroupContentChanged) {
                if (const TGroupInfo *group = state.Groups.Find(groupId)) {
                    // earlier versions deleted the bridge proxy group on cancelled decommission, leaving its parts
                    // referring to it
                    if (group->BridgeProxyGroupId && !state.GroupContentChanged.contains(*group->BridgeProxyGroupId) &&
                            state.Groups.Find(*group->BridgeProxyGroupId)) {
                        updates.insert(*group->BridgeProxyGroupId);
                    }
                }
            }
            state.GroupContentChanged.insert(updates.begin(), updates.end());

            // also do the reverse: when bridged proxy group gets changed, all its descendants change too
            updates.clear();
            for (TGroupId groupId : state.GroupContentChanged) {
                if (const TGroupInfo *group = state.Groups.Find(groupId); group && group->BridgeGroupInfo) {
                    NBridge::ForEachGroupPile(group->BridgeGroupInfo->GetBridgeGroupState(), [&](TBridgePileId,
                            const NKikimrBridge::TGroupState::TPile& pile) {
                        const auto groupId = TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId);
                        if (!state.GroupContentChanged.contains(groupId)) {
                            updates.insert(groupId);
                        }
                    });
                }
            }
            state.GroupContentChanged.insert(updates.begin(), updates.end());
        }

        bool TBlobStorageController::ValidateConfigUpdates(TConfigState& state, TValidateConfigUpdatesParameters parameters,
                TString *errorDescription, NKikimrBlobStorage::TConfigResponse *response) {

            if (state.PDiskKinds.Changed()) {
                if (const auto *rules = state.GetPileOverrideRules()) {
                    for (const auto& [name, kind] : PDiskKinds) {
                        if (state.PDiskKinds.Get().contains(name)) {
                            continue;
                        }
                        for (const auto& rule : *rules) {
                            if (!rule.GetAllKinds() && !rule.KindSize()) {
                                continue;
                            }
                            for (const auto& filter : rule.GetPDiskFilters().GetPDiskFilter()) {
                                for (const auto& property : filter.GetProperty()) {
                                    if ((property.HasKindName() && property.GetKindName() == name)
                                            || (property.HasKind() && property.GetKind() == kind.KindId)) {
                                        *errorDescription = TStringBuilder() << "PDisk kind KindName# " << name
                                            << " is used by storage pool pile override Piles# " << FormatList(rule.GetPileName());
                                        return false;
                                    }
                                }
                            }
                        }
                    }
                    if (auto error = ValidatePileOverrideKinds(*rules, state.PDiskKinds.Get())) {
                        *errorDescription = *error;
                        return false;
                    }
                }
            }

            if (auto result = state.ValidateMirror3dcGroupStates(parameters); !result) {
                *errorDescription = result.error();
                return false;
            }

            // a redefined PDisk kind changes the effective settings of every drive using it; they are validated here,
            // against the final state, so that the profile and conflicting drive overrides may change in one request
            if (!state.ChangedPDiskKinds.empty()) {
                for (const auto& [id, host] : state.HostConfigs.Get()) {
                    for (const auto& [key, drive] : host.Drives) {
                        if (!drive.KindName || !state.ChangedPDiskKinds.contains(*drive.KindName)) {
                            continue;
                        }
                        const TString context = TStringBuilder() << "HostConfigId# " << id << " Path# " << key.Path;
                        const auto& materialized = state.GetMaterializedPDiskConfig(key, drive);
                        NKikimrBlobStorage::TPDiskConfig config;
                        if (!materialized || !config.ParseFromString(*materialized)) {
                            *errorDescription = TStringBuilder() << context << " undeserializable PDiskConfig string";
                            return false;
                        }
                        if (auto error = ::NKikimr::ValidatePDiskConfig(config, context)) {
                            *errorDescription = std::move(*error);
                            return false;
                        }
                    }
                }
            }

            PropagateGroupContentChanged(state);

            // spin generation for every changed group
            THashSet<TGroupId> bridgeProxyGroupIds;
            for (TGroupId groupId : state.GroupContentChanged) {
                TGroupInfo *group = state.Groups.FindForUpdate(groupId);
                Y_ABORT_UNLESS(group);
                ++group->Generation;
                if (group->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::RECOMMISSIONING) {
                    NKikimrBlobDepot::TBlobDepotConfig config;
                    Y_ABORT_UNLESS(group->BlobDepotConfig && config.ParseFromString(*group->BlobDepotConfig));
                    if (config.GetRecommissionGeneration()) {
                        config.SetRecommissionGeneration(group->Generation);
                        group->BlobDepotConfig = config.SerializeAsString();
                        group->NeedAlter = true;
                    }
                }
                if (group->IsBackupPileMember()) {
                    NKikimrBlobDepot::TBlobDepotConfig config;
                    Y_ABORT_UNLESS(group->BlobDepotConfig && config.ParseFromString(*group->BlobDepotConfig));
                    config.SetBridgeGroupGeneration(group->Generation);
                    group->BlobDepotConfig = config.SerializeAsString();
                    group->NeedAlter = true;
                }
                for (const TVSlotInfo *slot : group->VDisksInGroup) {
                    if (slot->GroupGeneration != group->Generation) {
                        TVSlotInfo *mutableSlot = state.VSlots.FindForUpdate(slot->VSlotId);
                        Y_ABORT_UNLESS(mutableSlot);
                        mutableSlot->GroupGeneration = group->Generation;
                    }
                }
                if (group->BridgeGroupInfo) {
                    bridgeProxyGroupIds.insert(groupId);
                }
            }

            // now adjust referenced groups for bridge mode groups
            for (TGroupId bridgeProxyGroupId : bridgeProxyGroupIds) {
                TGroupInfo *group = state.Groups.FindForUpdate(bridgeProxyGroupId);
                Y_ABORT_UNLESS(group);
                Y_ABORT_UNLESS(group->BridgeGroupInfo);

                // set correct generations for bridge groups
                NBridge::ForEachGroupPile(group->BridgeGroupInfo->MutableBridgeGroupState(), [&](TBridgePileId,
                        NKikimrBridge::TGroupState::TPile& pile) {
                    const auto groupId = TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId);
                    Y_ABORT_UNLESS(state.GroupContentChanged.contains(groupId));
                    const TGroupInfo *referenced = state.Groups.Find(groupId);
                    Y_ABORT_UNLESS(referenced);
                    Y_DEBUG_ABORT_UNLESS(pile.GetGroupGeneration() + 1 == referenced->Generation);
                    pile.SetGroupGeneration(referenced->Generation);
                });

                // the new group state is made for the cluster state we know; proxies won't serve the group with older one
                auto *bridgeGroupState = group->BridgeGroupInfo->MutableBridgeGroupState();
                if (StorageConfig) {
                    bridgeGroupState->SetClusterStateGeneration(Max(bridgeGroupState->GetClusterStateGeneration(),
                        StorageConfig->GetClusterState().GetGeneration()));
                }
            }

            bool errors = false;
            std::vector<TGroupId> disintegratedByExpectedStatus;
            std::vector<TGroupId> disintegrated;
            std::vector<TGroupId> degraded;

            // Check Disintegrated by ExpectedStatus
            if (!parameters.SuppressDisintegratedGroupsChecking) {
                for (auto&& [base, overlay] : state.Groups.Diff()) {
                    if (base && overlay->second) {
                        const TGroupInfo::TGroupStatus& prev = base->second->Status;
                        const TGroupInfo::TGroupStatus& status = overlay->second->Status;
                        if (status.ExpectedStatus == NKikimrBlobStorage::TGroupStatus::DISINTEGRATED &&
                                status.ExpectedStatus != prev.ExpectedStatus) { // status did really change
                            disintegratedByExpectedStatus.push_back(overlay->first);
                            errors = true;
                        }
                    }
                }
            }

            // check that group modification would not degrade failure model
            if (!parameters.SuppressFailModelChecking) {
                THashSet<TGroupId> groupsToCheck;
                for (auto&& [base, overlay] : state.VSlots.Diff()) {
                    if (base && base->second->Group) {
                        if (!overlay->second || !overlay->second->Group) {
                            // Disk moved or became inactive
                            groupsToCheck.emplace(base->second->GroupId);
                        } else {
                            const NKikimrBlobStorage::EVDiskStatus prevStatus = base->second->GetStatus();
                            const NKikimrBlobStorage::EVDiskStatus curStatus = overlay->second->GetStatus();

                            if (prevStatus != NKikimrBlobStorage::EVDiskStatus::ERROR && curStatus == NKikimrBlobStorage::EVDiskStatus::ERROR) {
                                // VDisk's status has changed to ERROR
                                groupsToCheck.emplace(overlay->second->GroupId);
                            }
                        }
                    }
                }
                for (TGroupId groupId : state.GroupFailureModelChanged) {
                    if (!groupsToCheck.contains(groupId)) {
                        continue;
                    }
                    if (const TGroupInfo *group = state.Groups.Find(groupId); group && group->VDisksInGroup) {
                        // process only groups with changed content; create topology for group
                        TBlobStorageGroupInfo::TTopology& topology = *group->Topology;
                        // fill in vector of failed disks (that are not fully operational)
                        TBlobStorageGroupInfo::TGroupVDisks failed(&topology);

                        // A single non-Ready VDisk that is REPLICATING with only phantoms remaining may be ignored by
                        // the degraded check when AllowDegradedWithSinglePhantomsOnly is set. The full failure set must
                        // still pass the disintegrated check.
                        // When TreatPhantomsOnlyVDisksAsWorking is set, all such VDisks are not counted as failed ones
                        // at all, neither for the degraded check, nor for the disintegrated one.
                        TBlobStorageGroupInfo::TGroupVDisks allowedNonReady(&topology);
                        for (const TVSlotInfo *slot : group->VDisksInGroup) {
                            if (parameters.TreatPhantomsOnlyVDisksAsWorking && slot->IsReplicatingWithPhantomsOnly()) {
                                continue;
                            }
                            if (!slot->IsReady) {
                                failed |= {&topology, slot->GetShortVDiskId()};

                                if (parameters.AllowDegradedWithSinglePhantomsOnly &&
                                        slot->IsReplicatingWithPhantomsOnly() && !allowedNonReady) {
                                    allowedNonReady |= {&topology, slot->GetShortVDiskId()};
                                }
                            }
                        }
                        // check the failure model
                        if (!TBlobStorageGroupInfo::CheckGeometryFailModelForGroup(failed)) {
                            disintegrated.push_back(groupId);
                            errors = true;
                        } else {
                            TBlobStorageGroupInfo::TGroupVDisks failedWithSkip = failed - allowedNonReady;
                            if (!parameters.SuppressDegradedGroupsChecking
                                    && TBlobStorageGroupInfo::IsDegraded(failedWithSkip)) {
                                degraded.push_back(groupId);
                                errors = true;
                            }
                        }
                    } else {
                        Y_ABORT_UNLESS(group); // group must exist
                    }
                }
            }

            if (errors) {
                TStringStream msg;
                if (!degraded.empty()) {
                    msg << "Degraded GroupIds# " << FormatList(degraded) << ' ';
                    if (response) {
                        for (const auto& id: degraded) {
                            response->MutableGroupsGetDegraded()->Add(id.GetRawId());
                        }
                    }
                }
                if (!disintegrated.empty()) {
                    msg << "Disintegrated GroupIds# " << FormatList(disintegrated) << ' ';
                    if (response) {
                        for (const auto& id: disintegrated) {
                            response->MutableGroupsGetDisintegrated()->Add(id.GetRawId());
                        }
                    }
                }
                if (!disintegratedByExpectedStatus.empty()) {
                    msg << "DisintegratedByExpectedStatus GroupIds# " << FormatList(disintegratedByExpectedStatus) << ' ';
                    if (response) {
                        for (const auto& id: disintegratedByExpectedStatus) {
                            response->MutableGroupsGetDisintegratedByExpectedStatus()->Add(id.GetRawId());
                        }
                    }
                }
                *errorDescription = msg.Str();
                errorDescription->pop_back();
                return false;
            }

            // trim PDisks awaiting deletion
            for (const TPDiskId& pdiskId : state.PDisksToRemove) {
                TPDiskInfo *pdiskInfo = state.PDisks.FindForUpdate(pdiskId);
                Y_ABORT_UNLESS(pdiskInfo);
                if (pdiskInfo->NumActiveDynamicSlots) {
                    *errorDescription = TStringBuilder() << "failed to remove PDisk# " << pdiskId << " as it has active VSlots";
                    return false;
                }
                for (const auto& [vslotId, vslot] : std::exchange(pdiskInfo->VSlotsOnPDisk, {})) {
                    Y_ABORT_UNLESS(vslot->IsBeingDeleted());
                    state.DeleteDestroyedVSlot(vslot);
                }
                state.PDisks.DeleteExistingEntry(pdiskId);
            }

            return true;
        }

        std::optional<TString> TBlobStorageController::ValidateAndCommitConfigUpdate(std::optional<TConfigState>& state,
                TConfigTxFlags flags, TTransactionContext& txc,
                NKikimrBlobStorage::TConfigResponse *response, bool dryRun) {
            if (!state || !state->Changed()) {
                return std::nullopt;
            }

            TString error;
            const TValidateConfigUpdatesParameters parameters{
                .SuppressFailModelChecking = flags.SuppressFailModelChecking,
                .SuppressDegradedGroupsChecking = flags.SuppressDegradedGroupsChecking,
                .SuppressDisintegratedGroupsChecking = flags.SuppressDisintegratedGroupsChecking,
            };

            if (!ValidateConfigUpdates(*state, parameters, &error, response)) {
                RollbackConfigUpdate(state);
                return error;
            } else if (dryRun) {
                RollbackConfigUpdate(state);
                return std::nullopt;
            }

            CommitConfigUpdates(*state, txc);
            return std::nullopt;
        }

        void TBlobStorageController::RollbackConfigUpdate(std::optional<TConfigState>& state) {
            if (state) {
                state->Rollback();
                state.reset();
            }
        }

        void TBlobStorageController::CommitConfigUpdates(TConfigState& state, TTransactionContext& txc) {
            NIceDb::TNiceDb db(txc.DB);
            for (const auto& [base, overlay] : state.Groups.Diff()) {
                state.GroupStateUpdates.insert(overlay->first.GetRawId());
            }

            bool policySubmitted = state.DataCenterStates.Changed();
            bool firstPolicy = policySubmitted && !HasDataCenterPolicy;
            bool targetsChanged = policySubmitted && state.DataCenterStates.Get() != DataCenterStates;
            if (firstPolicy || targetsChanged) {
                state.Groups.ForEach([&](TGroupId id, const TGroupInfo& group) {
                    if (group.ErasureSpecies == TErasureType::ErasureMirror3dc) {
                        state.GroupStateUpdates.insert(id.GetRawId());
                    }
                });
            }

            if (state.HostConfigs.Changed()) {
                MakeTableMerger<Schema::HostConfig>(&HostConfigs, &state.HostConfigs.Get(), this)(txc);
            }
            for (const auto& [hostId, updates] : state.HostPDiskConfigUpdates) {
                for (const auto& [path, config] : updates) {
                    db.Table<Schema::HostConfigDrive>().Key(hostId, path).Update<Schema::HostConfigDrive::PDiskConfig>(*config);
                }
            }
            if (state.PDiskKinds.Changed()) {
                MakeTableMerger<Schema::PDiskKind>(&PDiskKinds, &state.PDiskKinds.Get(), this)(txc);
            }
            if (state.PileOverridesToCommit) {
                db.Table<Schema::State>().Key(true).Update<Schema::State::AppliedPileOverrides>(*state.PileOverridesToCommit);
            }
            if (state.Boxes.Changed()) {
                MakeTableMerger<Schema::Box>(&Boxes, &state.Boxes.Get(), this)(txc);
            }
            if (state.StoragePools.Changed()) {
                MakeTableMerger<Schema::BoxStoragePool>(&StoragePools, &state.StoragePools.Get(), this)(txc);
                for (const auto& [previous, current] : Diff(&StoragePools, &state.StoragePools.Get())) {
                    TStoragePoolInfo::UpdatePDiskFilters(txc.DB,
                        previous ? &previous->second.PDiskFilters : nullptr,
                        current ? &current->second.PDiskFilters : nullptr);
                    if (previous && current && previous->second.TargetInvariant != current->second.TargetInvariant) {
                        const auto& groups = state.StoragePoolGroups.Get();
                        const TBoxStoragePoolId& poolId = current->first;
                        for (auto it = groups.lower_bound({poolId, TGroupId::Zero()});
                                it != groups.end() && it->first == poolId; ++it) {
                            state.GroupStateUpdates.insert(it->second.GetRawId());
                        }
                    }
                }
            }
            if (state.Nodes.Changed()) {
                MakeTableMerger<Schema::Node>(&Nodes, &state.Nodes.Get(), this)(txc);
            }
            if (state.BackupPileS3Settings.Changed()) {
                MakeTableMerger<Schema::BackupPileS3Settings>(&BackupPileS3Settings, &state.BackupPileS3Settings.Get(), this)(txc);
                state.Callbacks.push_back([this] { UpdateBackupPileConfigs(); });
            }
            if (state.BlobDepotDeleteQueue.Changed()) {
                MakeTableMerger<Schema::BlobDepotDeleteQueue>(&BlobDepotDeleteQueue, &state.BlobDepotDeleteQueue.Get(), this)(txc);
            }

            // while converting to bridged cluster, watch for groups that have to be converted or stop blocking conversion
            if (StorageConfig && StorageConfig->GetClusterStateDetails().GetBscConversionPending()) {
                for (const auto& [base, overlay] : state.Groups.Diff()) {
                    const TGroupInfo *prev = base ? &*base->second : nullptr;
                    const TGroupInfo *cur = overlay->second.Get();
                    if ((cur && cur->IsBridgeConversionCandidate()) ||
                            (prev && prev->BlocksBridgeConversion() && !(cur && cur->BlocksBridgeConversion()))) {
                        state.Callbacks.push_back([this] { CheckBridgeConversion(); });
                        break;
                    }
                }
            }

            // the groups that didn't let BSC adopt storage pool pile overrides of StorageConfig may be gone now; only
            // the changes able to make them fit are of interest (see CheckGroupsAgainstPileOverrides), as groups change
            // all the time for other reasons (e.g. sync stages)
            if (PileOverridesError) {
                bool recheck = state.StoragePools.Changed() || state.PDiskKinds.Changed();
                if (!recheck) {
                    for (const auto& [base, overlay] : state.Groups.Diff()) {
                        const TGroupInfo *prev = base ? &*base->second : nullptr;
                        const TGroupInfo *cur = overlay->second ? &*overlay->second : nullptr;
                        if (prev && (!cur || cur->StoragePoolId != prev->StoragePoolId ||
                                cur->BridgePileId != prev->BridgePileId ||
                                cur->VDisksInGroup.empty() != prev->VDisksInGroup.empty())) {
                            recheck = true;
                            break;
                        }
                    }
                }
                if (recheck) {
                    state.Callbacks.push_back([this] { UpdatePileOverrides(); });
                }
            }

            // groups relying on single parts get synced or lose their parts, see if they are done with it
            for (const auto& [base, overlay] : state.Groups.Diff()) {
                if (const TGroupInfo *cur = overlay->second.Get(); cur && cur->BridgeGroupInfo &&
                        cur->BridgeGroupInfo->GetBridgeGroupState().GetAuthorityPileId()) {
                    state.Callbacks.push_back([this] { CheckBridgeGroupModes(); });
                    break;
                }
            }

            // apply overlay maps to their respective tables
            state.PDisks.ApplyToTable(this, txc);
            state.VSlots.ApplyToTable(this, txc);
            state.Groups.ApplyToTable(this, txc);
            state.DrivesSerials.ApplyToTable(this, txc);

            if (state.DataCenterStates.Changed()) {
                db.Table<Schema::State>().Key(true).Update<Schema::State::DataCenterStates>(
                    SerializeDataCenterStates(state.DataCenterStates.Get()));
            }
            for (const auto& [base, overlay] : state.Groups.Diff()) {
                if (overlay->second) {
                    NKikimrBlobStorage::TFailRealmStates states;
                    if (overlay->second->FailRealmStates) {
                        for (NKikimrBlobStorage::TDataCenterState::EState value : *overlay->second->FailRealmStates) {
                            states.AddState(value);
                        }
                    }
                    if (overlay->second->Mirror3dcState) {
                        states.SetGroupState(*overlay->second->Mirror3dcState);
                    }
                    db.Table<Schema::Group>().Key(overlay->first.GetRawId())
                        .Update<Schema::Group::FailRealmStates>(states);
                    if (base && base->second->GroupMetrics && !overlay->second->GroupMetrics) {
                        db.Table<Schema::Group>().Key(overlay->first.GetRawId()).UpdateToNull<Schema::Group::Metrics>();
                    }
                }
            }

            // apply group to storage pool mapping
            for (auto&& [base, overlay] : state.Groups.Diff()) {
                using Table = Schema::GroupStoragePool;
                if (!overlay->second) {
                    db.Table<Table>().Key(overlay->first.GetRawId()).Delete();
                } else if (!base || base->second->StoragePoolId != overlay->second->StoragePoolId) {
                    db.Table<Table>().Key(overlay->first.GetRawId()).Update<Table::BoxId, Table::StoragePoolId>(
                        std::get<0>(overlay->second->StoragePoolId),
                        std::get<1>(overlay->second->StoragePoolId));
                }
            }

            // trim the PDiskMetrics table
            for (auto&& [base, overlay] : state.PDisks.Diff()) {
                if (!overlay->second) {
                    db.Table<Schema::PDiskMetrics>().Key(overlay->first.GetKey()).Delete();
                } else if (!base) {
                    Y_ABORT_UNLESS(overlay->second);
                    if (const auto& m = overlay->second->PersistedMetrics; m.ByteSizeLong()) {
                        db.Table<Schema::PDiskMetrics>().Key(overlay->first.GetKey()).Update<Schema::PDiskMetrics::Metrics>(m);
                    }
                }
            }

            // remove unused group latency and vdisk metrics records
            for (auto&& [base, overlay] : state.Groups.Diff()) {
                if (!overlay->second) {
                    const TGroupId groupId = overlay->first;
                    db.Table<Schema::GroupLatencies>().Key(groupId.GetRawId()).Delete();
                }
            }

            // remove unused vdisk metrics for either deleted vslots or with changed generation
            for (auto&& [base, overlay] : state.VSlots.Diff()) {
                if (!overlay->second || (base && overlay->second->GroupGeneration != base->second->GroupGeneration)) {
                    const TVDiskID& vdiskId = base->second->GetVDiskId();
                    db.Table<Schema::VDiskMetrics>().Key(vdiskId.GroupID.GetRawId(), vdiskId.GroupGeneration, vdiskId.FailRealm,
                        vdiskId.FailDomain, vdiskId.VDisk).Delete();
                }
            }

            // write down NextGroupId if it has changed
            if (state.NextGroupId.Changed()) {
                db.Table<Schema::State>().Key(true).Update<Schema::State::NextGroupID>(state.NextGroupId.Get().GetRawId());
            }
            if (state.NextStoragePoolId.Changed()) {
                db.Table<Schema::State>().Key(true).Update<Schema::State::NextStoragePoolId>(state.NextStoragePoolId.Get());
            }
            if (state.SerialManagementStage.Changed()) {
                db.Table<Schema::State>().Key(true).Update<Schema::State::SerialManagementStage>(state.SerialManagementStage.Get());
            }
            if (state.NextVirtualGroupId.Changed()) {
                db.Table<Schema::State>().Key(true).Update<Schema::State::NextVirtualGroupId>(state.NextVirtualGroupId.Get().GetRawId());
            }

            CommitSelfHealUpdates(state);
            CommitScrubUpdates(state, txc);
            CommitStoragePoolStatUpdates(state);
            CommitDatabaseSpaceUpdates(state, db); // uses group status flags computed by CommitStoragePoolStatUpdates
            CommitSysViewUpdates(state);
            CommitVirtualGroupUpdates(state);
            CommitShredUpdates(state);
            CommitSyncerUpdates(state, txc);

            // add updated and remove deleted vslots from VSlotReadyTimestampQ
            const TMonotonic now = TActivationContext::Monotonic();
            for (auto&& [base, overlay] : state.VSlots.Diff()) {
                if (!overlay->second || !overlay->second->Group) { // deleted one
                    (overlay->second ? overlay->second : base->second)->DropFromVSlotReadyTimestampQ();
                    NotReadyVSlotIds.erase(overlay->first);
                } else if (overlay->second->GetStatus() != NKikimrBlobStorage::EVDiskStatus::READY) {
                    overlay->second->DropFromVSlotReadyTimestampQ();
                } else if (!base || base->second->GetStatus() != NKikimrBlobStorage::EVDiskStatus::READY) {
                    overlay->second->PutInVSlotReadyTimestampQ(now);
                } else {
                    Y_DEBUG_ABORT_UNLESS(overlay->second->IsReady || overlay->second->IsInVSlotReadyTimestampQ());
                }

                // Keep subscriptions for placements added after RegisterNode on the current connection.
                // Disconnected nodes will subscribe to their live placements when they register again.
                if (overlay->second && !overlay->second->IsBeingDeleted()) {
                    const TGroupId groupId = overlay->second->GroupId;
                    if (NKikimr::IsDynamicGroup(groupId)) {
                        const TNodeId nodeId = overlay->second->VSlotId.NodeId;
                        auto& node = GetNode(nodeId);
                        if (node.ConnectedServerId) {
                            SubscribeNodeToGroup(nodeId, node, groupId);
                        }
                    }
                }
            }

            for (auto&& [base, overlay] : state.Groups.Diff()) {
                if (!overlay->second) { // deleted group
                    auto begin = GroupToNode.lower_bound(std::make_tuple(overlay->first, Min<TNodeId>()));
                    auto end = GroupToNode.upper_bound(std::make_tuple(overlay->first, Max<TNodeId>()));
                    for (auto it = begin; it != end; ++it) {
                        const auto [groupId, nodeId] = *it;
                        GetNode(nodeId).GroupsRequested.erase(groupId);
                    }
                    GroupToNode.erase(begin, end);
                }
            }

            THashSet<TGroupId> groupIds;
            for (auto&& [base, overlay] : state.Groups.Diff()) {
                if (base) {
                    groupIds.emplace(overlay->first);
                }
            }

            TNodeWardenUpdateNotifier(this, state).Execute();

            state.CheckConsistency();
            HasDataCenterPolicy |= state.DataCenterStates.Changed();
            state.Commit();
            if (state.PileOverridesToCommit) {
                AppliedPileOverrides = std::exchange(state.PileOverridesToCommit, std::nullopt);
                PileOverridesError.reset();
                TabletCounters->Simple()[NBlobStorageController::COUNTER_PILE_OVERRIDES_NOT_APPLIED] = 0;
                for (auto& [groupId, group] : GroupMap) {
                    group->CalculateLayoutStatus(this, [&] {
                        return TGroupGeometryInfo::FromStoragePool(group->Topology->GType,
                            GetStoragePoolForPile(group->StoragePoolId, group->BridgePileId));
                    });
                }
                state.Callbacks.push_back([this] { InitializeSelfHealState(); });
            }
            ValidateInternalState();

            ScheduleVSlotReadyUpdate();
            UpdateWaitingGroups(groupIds);
        }

        void TBlobStorageController::CommitSelfHealUpdates(TConfigState& state) {
            auto ev = std::make_unique<TEvControllerNotifyGroupChange>();
            auto sh = MakeHolder<TEvControllerUpdateSelfHealInfo>();

            for (auto&& [base, overlay] : state.Groups.Diff()) {
                const TGroupId groupId = overlay->first;
                if (!overlay->second) { // item was deleted, drop it from the cache
                    const ui32 erased = GroupLookup.erase(groupId);
                    Y_ABORT_UNLESS(erased);
                    sh->GroupsToUpdate[groupId].reset();
                    ev->Deleted.push_back(groupId);
                } else if (base) { // item was overwritten, just update pointer in the lookup cache
                    const auto it = GroupLookup.find(groupId);
                    Y_ABORT_UNLESS(it != GroupLookup.end());
                    TGroupInfo *prev = std::exchange(it->second, overlay->second.Get());
                    Y_ABORT_UNLESS(prev == base->second.Get());
                    if (base->second->Generation != overlay->second->Generation) {
                        if (overlay->second->VDisksInGroup) {
                            // this group still contains VDisks
                            sh->GroupsToUpdate[groupId].emplace();
                        } else if (base->second->VDisksInGroup) {
                            // delete group without VDisks from SelfHeal
                            sh->GroupsToUpdate[groupId].reset();
                        }
                    }
                } else { // a new item was inserted
                    auto&& [it, inserted] = GroupLookup.emplace(groupId, overlay->second.Get());
                    Y_ABORT_UNLESS(inserted);
                    if (overlay->second->VDisksInGroup) {
                        sh->GroupsToUpdate[groupId].emplace();
                    }
                    ev->Created.push_back(groupId);
                }
            }
            for (auto&& [base, overlay] : state.PDisks.Diff()) {
                if (!overlay->second) {
                    continue; // ignore cases with PDisk was deleted -- groups over this disk must be deleted too
                } else if (base && base->second->GetSelfHealStatusTuple() == overlay->second->GetSelfHealStatusTuple()) {
                    continue; // nothing changed for this PDisk
                } else {
                    for (const auto& [id, slot] : overlay->second->VSlotsOnPDisk) {
                        if (slot->Group) {
                            sh->GroupsToUpdate[slot->GroupId].emplace();
                        }
                    }
                    if (StaticPDisks.contains(overlay->first)) {
                        state.PushStaticGroupsToSelfHeal = true;
                    }
                }
            }

            if (ev->Created || ev->Deleted) {
                state.StatProcessorOutbox.push_back(std::move(ev));
            }
            if (sh->GroupsToUpdate) {
                FillInSelfHealGroups(*sh, &state);
                state.UpdateSelfHealInfoMsg = std::move(sh);
            }
        }

        void TBlobStorageController::CommitScrubUpdates(TConfigState& state, TTransactionContext& txc) {
            // remove scrubbing entries
            for (auto&& [base, overlay] : state.PDisks.Diff()) {
                if (!overlay->second) { // PDisk deleted
                    ScrubState.OnDeletePDisk(overlay->first);
                }
            }
            for (auto&& [base, overlay] : state.VSlots.Diff()) {
                if (!overlay->second) {
                    ScrubState.OnDeleteVSlot(overlay->first, txc);
                } else if (!base) {
                    Y_DEBUG_ABORT_UNLESS(!overlay->second->IsBeingDeleted());
                    ScrubState.UpdateVDiskState(&*overlay->second);
                } else if (overlay->second->IsBeingDeleted() && !base->second->IsBeingDeleted()) {
                    ScrubState.OnDeleteVSlot(overlay->first, txc);
                }
            }
            for (auto&& [base, overlay] : state.Groups.Diff()) {
                if (!overlay->second) { // group deleted
                    ScrubState.OnDeleteGroup(overlay->first);
                }
            }
        }

        void TBlobStorageController::CommitStoragePoolStatUpdates(TConfigState& state) {
            // scan for created/renamed storage pools
            for (const auto& [prev, cur] : Diff(&StoragePools, &state.StoragePools.Get())) {
                if (!prev) { // created storage pool
                    StoragePoolStat->AddStoragePool(TStoragePoolStat::ConvertId(cur->first), cur->second.Name, 0);
                } else if (cur && prev->second.Name != cur->second.Name) { // renamed storage pool
                    StoragePoolStat->RenameStoragePool(TStoragePoolStat::ConvertId(cur->first), cur->second.Name);
                }
            }

            // apply created/deleted groups and the ones moved to another storage pool: their status and the space
            // allocated by their remaining VDisks, donors included, go along with them
            for (const auto& [base, overlay] : state.Groups.Diff()) {
                if (!base) { // newly created group
                    overlay->second->StatusFlags = overlay->second->GetStorageStatusFlags();
                    StoragePoolStat->Update(TStoragePoolStat::ConvertId(overlay->second->StoragePoolId),
                        std::nullopt, overlay->second->StatusFlags);
                } else if (!overlay->second) { // deleted group
                    if (state.StoragePools.Get().count(base->second->StoragePoolId)) {
                        StoragePoolStat->Update(TStoragePoolStat::ConvertId(base->second->StoragePoolId),
                            base->second->StatusFlags, std::nullopt);
                    }
                } else if (base->second->StoragePoolId != overlay->second->StoragePoolId) { // moved group
                    const TGroupInfo& group = *overlay->second;
                    i64 allocatedSize = 0;
                    for (const TVSlotInfo *vslot : group.VDisksInGroup) {
                        allocatedSize += vslot->Metrics.GetAllocatedSize();
                        for (const TVSlotId& donorId : vslot->Donors) {
                            if (const TVSlotInfo *donor = state.VSlots.Find(donorId)) {
                                allocatedSize += donor->Metrics.GetAllocatedSize();
                            }
                        }
                    }
                    if (state.StoragePools.Get().count(base->second->StoragePoolId)) {
                        const auto origin = TStoragePoolStat::ConvertId(base->second->StoragePoolId);
                        StoragePoolStat->Update(origin, base->second->StatusFlags, std::nullopt);
                        StoragePoolStat->UpdateAllocatedSize(origin, -allocatedSize);
                    }
                    const auto target = TStoragePoolStat::ConvertId(group.StoragePoolId);
                    StoragePoolStat->Update(target, std::nullopt, group.StatusFlags);
                    StoragePoolStat->UpdateAllocatedSize(target, allocatedSize);
                }
            }

            // apply VDisks going for destruction; their space is accounted in the pool of their group as it was before
            // this transaction, as the moved groups take only the space of the remaining VDisks to the new one
            for (const auto& [base, overlay] : state.VSlots.Diff()) {
                if (overlay->second && overlay->second->DeletedFromStoragePoolId && overlay->second->Metrics.GetAllocatedSize()) {
                    // the committed state is still in GroupMap, along with the groups this transaction deletes
                    TBoxStoragePoolId storagePoolId = *overlay->second->DeletedFromStoragePoolId;
                    if (base) {
                        const auto it = GroupMap.find(base->second->GroupId);
                        Y_DEBUG_ABORT_UNLESS(it != GroupMap.end());
                        if (it != GroupMap.end()) {
                            storagePoolId = it->second->StoragePoolId;
                        }
                    }
                    StoragePoolStat->UpdateAllocatedSize(TStoragePoolStat::ConvertId(storagePoolId),
                        -overlay->second->Metrics.GetAllocatedSize());
                }
            }

            // scan for deleted storage pools
            for (const auto& [prev, cur] : Diff(&StoragePools, &state.StoragePools.Get())) {
                if (prev && !cur) {
                    StoragePoolStat->DeleteStoragePool(TStoragePoolStat::ConvertId(prev->first));
                }
            }
        }

        void TBlobStorageController::CommitDatabaseSpaceUpdates(TConfigState& state, NIceDb::TNiceDb& db) {
            {
                TDatabaseSpaceTracker::TBatch batch(DatabaseSpace);
                const TGroupInfo::TGroupFinder finder = [&state](TGroupId groupId) {
                    return state.Groups.Find(groupId);
                };

                // created/changed/deleted groups (group may change its storage pool or stop being a physical one);
                // done first, so that deleted pools have no groups left
                for (const auto& [base, overlay] : state.Groups.Diff()) {
                    if (overlay->second) {
                        UpdateDatabaseSpaceGroup(*overlay->second, finder, state.BridgeInfo.get());
                    } else {
                        DatabaseSpace.RemoveGroup(overlay->first);
                        if (base && base->second->BridgeProxyGroupId) {
                            if (const TGroupInfo *proxy = finder(*base->second->BridgeProxyGroupId)) {
                                UpdateDatabaseSpaceGroup(*proxy, finder, state.BridgeInfo.get());
                            }
                        }
                    }
                }

                // created/changed/deleted storage pools (name and scope may change)
                for (const auto& [prev, cur] : Diff(&StoragePools, &state.StoragePools.Get())) {
                    if (cur) {
                        UpdateDatabaseSpacePool(cur->first, cur->second);
                    } else {
                        DatabaseSpace.RemovePool(prev->first);
                        // the persisted hysteresis latch goes away along with the pool
                        const auto& [boxId, storagePoolId] = prev->first;
                        db.Table<Schema::DatabaseSpaceExhaustedPool>().Key(boxId, storagePoolId).Delete();
                    }
                }
            }

            CommitDatabaseSpaceChanges(db);
        }

        void TBlobStorageController::CommitSysViewUpdates(TConfigState& state) {
            for (const auto& [base, overlay] : state.PDisks.Diff()) {
                SysViewChangedPDisks.insert(overlay->first);
            }
            for (const auto& [base, overlay] : state.VSlots.Diff()) {
                SysViewChangedPDisks.insert(overlay->first.ComprisingPDiskId());
                SysViewChangedVSlots.insert(overlay->first);
                SysViewChangedGroups.insert(overlay->second ? overlay->second->GroupId : base->second->GroupId);
            }
            for (const auto& [base, overlay] : state.Groups.Diff()) {
                SysViewChangedGroups.insert(overlay->first);
                if (overlay->second && overlay->second->BridgeProxyGroupId) {
                    SysViewChangedGroups.insert(*overlay->second->BridgeProxyGroupId);
                }
            }
            for (const auto& [prev, cur] : Diff(&StoragePools, &state.StoragePools.Get())) {
                SysViewChangedStoragePools.insert(cur ? cur->first : prev->first);
                if (prev && cur && prev->second.BridgeMode != cur->second.BridgeMode) {
                    for (auto it = StoragePoolGroups.lower_bound({cur->first, TGroupId::Zero()});
                            it != StoragePoolGroups.end() && it->first == cur->first; ++it) {
                        SysViewChangedGroups.insert(it->second);
                    }
                }
            }
        }

        ui64 TBlobStorageController::TConfigState::ApplyConfigUpdates() {
            for (TOutgoingMessage& msg : Outbox) {
                if (msg.ToLocalWarden) {
                    Self.Send(MakeBlobStorageNodeWardenID(Self.SelfId().NodeId()), std::move(msg.Event), 0, msg.Cookie);
                } else if (const auto *node = Self.FindNode(msg.NodeId);
                        node && node->ConnectedServerId == msg.ConnectedServerId) {
                    // The delta was prepared for this registration. A new NodeWarden gets a full snapshot;
                    // forwarding an old delta to it before that snapshot can start a VDisk without its PDisk.
                    Self.SendToWarden(msg.NodeId, std::move(msg.Event), msg.Cookie);
                }
            }
            for (auto& ev : StatProcessorOutbox) {
                Self.SelfId().Send(Self.StatProcessorActorId, ev.release());
            }
            for (auto& ev : NodeWhiteboardOutbox) {
                Self.SelfId().Send(NNodeWhiteboard::MakeNodeWhiteboardServiceId(Self.SelfId().NodeId()), ev.release());
            }

            if (UpdateSelfHealInfoMsg) {
                UpdateSelfHealInfoMsg->ConfigTxSeqNo = Self.NextConfigTxSeqNo;
                TActivationContext::Send(std::make_unique<IEventHandle>(Self.SelfHealId, Self.SelfId(), UpdateSelfHealInfoMsg.Release()));
            }

            for (ui32 groupId : GroupStateUpdates) {
                Self.UpdateGroupStateActor(TGroupId::FromValue(groupId));
            }
            for (auto& fn : Callbacks) {
                fn();
            }
            if (PushStaticGroupsToSelfHeal) {
                Self.PushStaticGroupsToSelfHeal();
            }
            return Self.NextConfigTxSeqNo++;
        }

        void TBlobStorageController::TConfigState::CheckBridgedPartDataRestorable(const TGroupInfo& group,
                const TBlobStorageGroupInfo::TGroupVDisks& dataless) const {
            if (!BridgeInfo) {
                return;
            }
            if (!group.BridgePileId || !group.BridgeProxyGroupId) {
                const auto& pool = StoragePools.Get().at(group.StoragePoolId);
                // A surviving BlobDepot mapping cannot restore a payload lost from its physical channel group.
                if (const auto* pile = pool.GetBackupPile(BridgeInfo.get()); pile && pool.ProvidesBackupChannels(*pile) &&
                        !TBlobStorageGroupInfo::CheckGeometryFailModelForGroup(dataless)) {
                    throw TExError() << "GroupId# " << group.ID << " backs BlobDepot channels in backup pile '" << pile->Name
                        << "', the change would leave it unable to restore its data from its pile";
                }
                return;
            }
            // The part of the pile taking part in data quorum keeps its sync stage, and the pile its state, whatever
            // happens to its VDisks: the part (the pile being SYNCHRONIZED, or becoming such) is trusted with the data
            // it has lost then, and the failover to the pile loses it. The part of the pile out of data quorum gets
            // reset and resynced when the pile gets back.
            const auto *pile = BridgeInfo->FindPile(group.BridgePileId);
            if (!pile || !NBridge::PileStateTraits(pile->State).RequiresDataQuorum) {
                return;
            }
            // the data lost by the part is lost by the group when there is no other part to resync it from, like in
            // the cluster of a single pile; the usual checks of the request decide then
            const TGroupInfo *proxy = Groups.Find(*group.BridgeProxyGroupId);
            if (!proxy || !proxy->BridgeGroupInfo || !NBridge::FindGroupPile(proxy->BridgeGroupInfo->GetBridgeGroupState(),
                    [&](TBridgePileId bridgePileId, const NKikimrBridge::TGroupState::TPile& part) {
                        const auto *source = BridgeInfo->FindPile(bridgePileId);
                        return bridgePileId != group.BridgePileId && source &&
                            source->State == NKikimrBridge::TClusterState::SYNCHRONIZED &&
                            part.GetStage() == NKikimrBridge::TGroupState::SYNCED;
                    })) {
                return;
            }
            if (!TBlobStorageGroupInfo::CheckGeometryFailModelForGroup(dataless)) {
                throw TExError() << "GroupId# " << group.ID << " is the part of the bridged group in the '" << pile->Name
                    << "' pile being " << NKikimrBridge::TClusterState::EPileState_Name(pile->State)
                    << ", the change would leave it unable to restore its data from its pile."
                    " Take the pile out and rejoin it to resync the part from another pile";
            }
        }

        void TBlobStorageController::TConfigState::DestroyVSlot(TVSlotId vslotId, const TVSlotInfo *ensureAcceptorSlot) {
            // obtain mutable slot pointer
            TVSlotInfo *mutableSlot = VSlots.FindForUpdate(vslotId);
            Y_ABORT_UNLESS(mutableSlot);

            // ensure it hasn't started deletion yet
            Y_ABORT_UNLESS(!mutableSlot->IsBeingDeleted());

            if (mutableSlot->Mood == TMood::Donor) {
                // this is the donor disk and it is being deleted; here we have to inform the acceptor disk of changed
                // donor set by simply removing the donor disk
                const TGroupInfo *group = Groups.Find(mutableSlot->GroupId);
                Y_ABORT_UNLESS(group);
                const ui32 orderNumber = group->Topology->GetOrderNumber(mutableSlot->GetShortVDiskId());
                const TVSlotInfo *acceptor = group->VDisksInGroup[orderNumber];
                Y_ABORT_UNLESS(acceptor);
                Y_ABORT_UNLESS(!acceptor->IsBeingDeleted());
                Y_ABORT_UNLESS(acceptor->Mood != TMood::Donor);
                Y_ABORT_UNLESS(mutableSlot->GroupId == acceptor->GroupId && mutableSlot->GroupGeneration < acceptor->GroupGeneration &&
                    mutableSlot->GetShortVDiskId() == acceptor->GetShortVDiskId());

                TVSlotInfo *mutableAcceptor = VSlots.FindForUpdate(acceptor->VSlotId);
                Y_ABORT_UNLESS(mutableAcceptor);
                Y_VERIFY_S(!ensureAcceptorSlot || ensureAcceptorSlot == mutableAcceptor,
                    "EnsureAcceptor# " << ensureAcceptorSlot->VSlotId << ':' << ensureAcceptorSlot->GetVDiskId()
                    << " MutableAcceptor# " << mutableAcceptor->VSlotId << ':' << mutableAcceptor->GetVDiskId()
                    << " Slot# " << mutableSlot->VSlotId << ':' << mutableSlot->GetVDiskId());

                auto& donors = mutableAcceptor->Donors;
                const size_t numErased = donors.erase(vslotId);
                Y_ABORT_UNLESS(numErased == 1);
            } else {
                Y_ABORT_UNLESS(!ensureAcceptorSlot);
            }

            // this is the acceptor disk and we have to delete all the donors as they are not needed anymore
            for (auto& donors = mutableSlot->Donors; !donors.empty(); ) {
                DestroyVSlot(*donors.begin(), mutableSlot);
            }

            // remove slot info from the PDisk
            TPDiskInfo *pdisk = PDisks.FindForUpdate(vslotId.ComprisingPDiskId());
            Y_ABORT_UNLESS(pdisk);
            const TGroupInfo *group = Groups.Find(mutableSlot->GroupId);
            Y_ABORT_UNLESS(group);
            pdisk->NumActiveDynamicSlots -= pdisk->GetOwnerWeight(group->GroupSizeInUnits);

            if (UncommittedVSlots.erase(vslotId)) {
                const ui32 erased = pdisk->VSlotsOnPDisk.erase(vslotId.VSlotId);
                Y_ABORT_UNLESS(erased);
                VSlots.DeleteExistingEntry(vslotId); // this slot hasn't been created yet and can be deleted safely
            } else {
                TGroupInfo *group = Groups.FindForUpdate(mutableSlot->GroupId);
                Y_ABORT_UNLESS(group);
                group->VSlotsBeingDeleted.insert(vslotId);
                mutableSlot->ScheduleForDeletion(group->StoragePoolId);
            }
        }

        void TBlobStorageController::TConfigState::DeleteDestroyedVSlot(const TVSlotInfo *vslot) {
            if (TGroupInfo *group = Groups.FindForUpdate(vslot->GroupId)) {
                const size_t num = group->VSlotsBeingDeleted.erase(vslot->VSlotId);
                Y_ABORT_UNLESS(num);
            }
            PDiskGuidsForDeletedVSlots.emplace(vslot->VSlotId, vslot->PDisk->Guid);
            VSlots.DeleteExistingEntry(vslot->VSlotId);
        }

        void TBlobStorageController::TConfigState::CheckConsistency() const {
#ifndef NDEBUG
            PDisks.ForEach([&](const auto& pdiskId, const auto& pdisk) {
                ui32 numActiveDynamicSlots = 0;
                for (const auto& [vslotId, vslot] : pdisk.VSlotsOnPDisk) {
                    const TVSlotInfo *vslotInTable = VSlots.Find(TVSlotId(pdiskId, vslotId));
                    Y_ABORT_UNLESS(vslot == vslotInTable);
                    Y_ABORT_UNLESS(vslot->PDisk == &pdisk);
                    if (!vslot->IsBeingDeleted()) {
                        const TGroupInfo *group = Groups.Find(vslot->GroupId);
                        Y_ABORT_UNLESS(group);
                        numActiveDynamicSlots += pdisk.GetOwnerWeight(group->GroupSizeInUnits);
                    }
                }
                Y_ABORT_UNLESS(pdisk.NumActiveDynamicSlots == numActiveDynamicSlots);
            });
            VSlots.ForEach([&](const auto& vslotId, const auto& vslot) {
                Y_ABORT_UNLESS(vslot.VSlotId == vslotId);
                const TPDiskInfo *pdisk = PDisks.Find(vslot.VSlotId.ComprisingPDiskId());
                Y_ABORT_UNLESS(vslot.PDisk == pdisk);
                const auto it = vslot.PDisk->VSlotsOnPDisk.find(vslotId.VSlotId);
                Y_ABORT_UNLESS(it != vslot.PDisk->VSlotsOnPDisk.end());
                Y_ABORT_UNLESS(it->second == &vslot);
                const TGroupInfo *group = Groups.Find(vslot.GroupId);
                if (!vslot.IsBeingDeleted() && vslot.Mood != TMood::Donor) {
                    Y_ABORT_UNLESS(group);
                    Y_ABORT_UNLESS(vslot.Group == group);
                } else {
                    Y_ABORT_UNLESS(!vslot.Group);
                }
                if (vslot.Mood == TMood::Donor) {
                    Y_ABORT_UNLESS(vslot.Donors.empty());
                    Y_ABORT_UNLESS(group);
                    const ui32 orderNumber = group->Topology->GetOrderNumber(vslot.GetShortVDiskId());
                    const TVSlotInfo *acceptor = group->VDisksInGroup[orderNumber];
                    Y_ABORT_UNLESS(acceptor);
                    Y_ABORT_UNLESS(!acceptor->IsBeingDeleted());
                    Y_ABORT_UNLESS(acceptor->Mood != TMood::Donor);
                    Y_ABORT_UNLESS(acceptor->Donors.contains(vslotId));
                }
                for (const TVSlotId& donorVSlotId : vslot.Donors) {
                    const TVSlotInfo *donor = VSlots.Find(donorVSlotId);
                    Y_ABORT_UNLESS(donor);
                    Y_ABORT_UNLESS(donor->Mood == TMood::Donor);
                    Y_ABORT_UNLESS(donor->GroupId == vslot.GroupId);
                    Y_ABORT_UNLESS(donor->GroupGeneration < vslot.GroupGeneration + GroupContentChanged.count(vslot.GroupId));
                    Y_ABORT_UNLESS(donor->GetShortVDiskId() == vslot.GetShortVDiskId());
                }
            });
            size_t numGroups = 0;
            Groups.ForEach([&](const auto& groupId, const auto& group) {
                ++numGroups;
                Y_ABORT_UNLESS(groupId == group.ID);
                for (const TVSlotInfo *vslot : group.VDisksInGroup) {
                    Y_ABORT_UNLESS(VSlots.Find(vslot->VSlotId) == vslot);
                    Y_ABORT_UNLESS(vslot->Group == &group);
                    Y_ABORT_UNLESS(vslot->GroupId == groupId);
                    Y_ABORT_UNLESS(vslot->GroupGeneration == group.Generation);
                }
                Y_ABORT_UNLESS(StoragePoolGroups.Get().contains({group.StoragePoolId, groupId}));
            });
            for (const auto& [storagePoolId, groupId] : StoragePoolGroups.Get()) {
                Y_ABORT_UNLESS(StoragePools.Get().contains(storagePoolId));
                const TGroupInfo *group = Groups.Find(groupId);
                Y_ABORT_UNLESS(group);
                Y_ABORT_UNLESS(group->StoragePoolId == storagePoolId);
            }
            // species index lists every existing group exactly once, under the group's species
            std::unordered_set<TGroupId> indexedGroups;
            for (const auto& [species, groupIds] : IndexGroupSpeciesToGroup.Get()) {
                for (const TGroupId groupId : groupIds) {
                    Y_ABORT_UNLESS(indexedGroups.insert(groupId).second);
                    const TGroupInfo *group = Groups.Find(groupId);
                    Y_ABORT_UNLESS(group);
                    Y_ABORT_UNLESS(group->GetGroupSpecies() == species);
                }
            }
            Y_ABORT_UNLESS(indexedGroups.size() == numGroups);
#endif
        }

        void TBlobStorageController::TPDiskInfo::OnCommit() {
            for (const auto& [id, slot] : VSlotsOnPDisk) {
                slot.Mutable().PDisk = this;
            }
        }

        void TBlobStorageController::TVSlotInfo::OnCommit() {
            PDisk.Mutable().VSlotsOnPDisk[VSlotId.VSlotId] = this;
            if (Group) {
                const ui32 index = Group->Topology->GetOrderNumber(GetShortVDiskId());
                Group.Mutable().VDisksInGroup[index] = this;
            }
            if (VSlotReadyTimestampIter != TVSlotReadyTimestampQ::iterator()) {
                VSlotReadyTimestampIter->second = this;
            }
            DeletedFromStoragePoolId.reset();
        }

        void TBlobStorageController::TGroupInfo::OnCommit() {
            for (const auto& slot : VDisksInGroup) {
                slot.Mutable().Group = this;
            }
        }

        void TBlobStorageController::Serialize(NKikimrBlobStorage::TDefineHostConfig *pb, const THostConfigId &id,
                const THostConfigInfo &hostConfig) {
            pb->SetHostConfigId(id);
            pb->SetName(hostConfig.Name);
            pb->SetItemConfigGeneration(hostConfig.Generation.GetOrElse(1));
            for (const auto& [key, value] : hostConfig.Drives) {
                auto &drive = *pb->AddDrive();
                drive.SetPath(key.Path);
                drive.SetType(value.Type);
                drive.SetSharedWithOs(value.SharedWithOs);
                drive.SetReadCentric(value.ReadCentric);
                drive.SetKind(value.Kind);
                if (value.KindName) {
                    drive.SetKindName(*value.KindName);
                }
                if (value.DiskScope) {
                    drive.SetDiskScope(*value.DiskScope);
                }

                if (const auto& config = value.KindName ? value.SourcePDiskConfig : value.PDiskConfig) {
                    NKikimrBlobStorage::TPDiskConfig& pb = *drive.MutablePDiskConfig();
                    if (!pb.ParseFromString(*config)) {
                        throw TExError() << "HostConfigId# " << id << " undeserializable PDiskConfig string"
                            << " Path# " << key.Path;
                    }
                }
            }
        }

        void TBlobStorageController::Serialize(NKikimrBlobStorage::TDefineBox *pb, const TBoxId &id, const TBoxInfo &box) {
            pb->SetBoxId(id);
            pb->SetName(box.Name);
            pb->SetItemConfigGeneration(box.Generation.GetOrElse(1));
            for (const auto &userId : box.UserIds) {
                pb->AddUserId(std::get<1>(userId));
            }
            for (const auto &kv : box.Hosts) {
                auto *host = pb->AddHost();
                host->SetHostConfigId(kv.second.HostConfigId);
                host->SetEnforcedNodeId(kv.second.EnforcedNodeId.GetOrElse(0));
                auto *key = host->MutableKey();
                key->SetFqdn(kv.first.Fqdn);
                key->SetIcPort(kv.first.IcPort);
            }
        }

        using TStoragePool = TBlobStorageController::TStoragePoolInfo;

        NKikimrBlobStorage::TPDiskFilterLists TStoragePool::GetAdditionalPDiskFilters() const {
            NKikimrBlobStorage::TPDiskFilterLists lists;
            if (SerializedAdditionalPDiskFilters) {
                Y_ABORT_UNLESS(lists.ParseFromString(*SerializedAdditionalPDiskFilters));
            }
            return lists;
        }

        static TStoragePool::TPDiskFilters ParseAlternatives(
                const google::protobuf::RepeatedPtrField<NKikimrBlobStorage::TPDiskFilter>& filters,
                const auto& parse, const TStoragePool::TFilterErrorHandler& onError = {}) {
            TStoragePool::TPDiskFilters alternatives;
            for (const auto& filter : filters) {
                try {
                    alternatives.insert(parse(filter));
                } catch (const TExError& ex) {
                    if (!onError) {
                        throw;
                    }
                    onError(filter, ex);
                }
            }
            return alternatives;
        }

        bool TStoragePool::UpdateAdditionalPDiskFilters(
                const google::protobuf::RepeatedPtrField<NKikimrBlobStorage::TPDiskFilterList>& replacements,
                const google::protobuf::RepeatedField<int>& resetPurposes) {
            using TList = NKikimrBlobStorage::TPDiskFilterList;
            // Stable ordering of purposes and alternatives makes equivalent updates generation-neutral.
            std::map<TList::EPurpose, std::optional<TList>> byPurpose;
            const auto addPurpose = [&](TList::EPurpose purpose) -> std::optional<TList>& {
                const auto [it, inserted] = byPurpose.try_emplace(purpose);
                if (!inserted) {
                    throw TExError() << "duplicate additional PDisk filter purpose# " << static_cast<int>(purpose);
                }
                return it->second;
            };
            for (const int purpose : resetPurposes) {
                addPurpose(static_cast<TList::EPurpose>(purpose));
            }
            for (const TList& list : replacements) {
                TList& replacement = addPurpose(list.GetPurpose()).emplace();
                replacement.SetPurpose(list.GetPurpose());
                for (const TPDiskFilter& filter : ParseAlternatives(list.GetFilters(), TPDiskFilter::ParseAdditional)) {
                    if (filter.IsUnsupported) {
                        throw TExError() << "Cannot add an unsupported PDisk filter";
                    }
                    TBlobStorageController::Serialize(replacement.AddFilters(), filter);
                }
            }
            const auto current = GetAdditionalPDiskFilters();
            for (const TList& list : current.GetLists()) {
                byPurpose.try_emplace(list.GetPurpose(), list);
            }
            NKikimrBlobStorage::TPDiskFilterLists normalized;
            for (const auto& [purpose, list] : byPurpose) {
                if (list) {
                    *normalized.AddLists() = *list;
                }
            }
            std::optional<TString> data;
            if (normalized.ListsSize()) {
                data = normalized.SerializeAsString();
            }
            if (data == SerializedAdditionalPDiskFilters) {
                return false;
            }
            SerializedAdditionalPDiskFilters = std::move(data);
            return true;
        }

        bool TStoragePool::TPDiskFilter::MatchPDisk(NKikimrBlobStorage::EPDiskType type, ui64 kind,
                TMaybe<bool> sharedWithOs, TMaybe<bool> readCentric, const TNodeLocation& location) const {
            return !IsUnsupported
                && (!Type || *Type == type)
                && (!SharedWithOs || *SharedWithOs == sharedWithOs)
                && (!ReadCentric || *ReadCentric == readCentric)
                && (!Kind || *Kind == kind)
                && (!RequiredLocation || MatchPDiskLocation(location, *RequiredLocation));
        }

        bool TStoragePool::TPDiskFilter::MatchPDisk(ui64 category, TMaybe<bool> sharedWithOs,
                TMaybe<bool> readCentric, const TNodeLocation& location) const {
            const TPDiskCategory disk(category);
            return MatchPDisk(PDiskTypeToPDiskType(disk.Type()), disk.Kind(), sharedWithOs, readCentric, location);
        }

        TStoragePool::TPlacementFilters TStoragePool::GetPlacementFilters() const {
            TPlacementFilters result;
            result.Configured = PDiskFilters;
            const auto additional = GetAdditionalPDiskFilters();
            for (const auto& list : additional.GetLists()) {
                result.Additional.push_back(ParseAlternatives(list.GetFilters(), TPDiskFilter::ParseAdditional));
            }
            return result;
        }

        TStoragePool::TPlacementFilters TStoragePool::GetPlacementFilters(const NKikimrBlobStorage::TDefineStoragePool& pool,
                const TFilterErrorHandler& onError) {
            TPlacementFilters result;
            result.Configured = ParseAlternatives(pool.GetPDiskFilter(), [&](const auto& filter) {
                return TPDiskFilter::Parse(pool.GetBoxId(), pool.GetStoragePoolId(), filter);
            }, onError);
            for (const auto& list : pool.GetAdditionalPDiskFilters()) {
                result.Additional.push_back(ParseAlternatives(list.GetFilters(), TPDiskFilter::ParseAdditional, onError));
            }
            return result;
        }

        bool TStoragePool::TPlacementFilters::Matches(NKikimrBlobStorage::EPDiskType type, ui64 kind,
                TMaybe<bool> sharedWithOs, TMaybe<bool> readCentric, const TNodeLocation& location) const {
            const auto matchesList = [&](const TPDiskFilters& list) {
                return std::ranges::any_of(list, [&](const TPDiskFilter& filter) {
                    return filter.MatchPDisk(type, kind, sharedWithOs, readCentric, location);
                });
            };
            return matchesList(Configured) && std::ranges::all_of(Additional, matchesList);
        }

        bool TStoragePool::TPlacementFilters::Matches(TPDiskCategory category, TMaybe<bool> sharedWithOs,
                TMaybe<bool> readCentric, const TNodeLocation& location) const {
            return Matches(PDiskTypeToPDiskType(category.Type()), category.Kind(), sharedWithOs, readCentric, location);
        }

        TString TStoragePool::TPlacementFilters::ToString() const {
            if (Additional.empty()) {
                return TPDiskFilter::ToString(Configured);
            }
            TStringBuilder text;
            text << "(" << TPDiskFilter::ToString(Configured) << ")";
            for (const TPDiskFilters& list : Additional) {
                text << " & (" << TPDiskFilter::ToString(list) << ")";
            }
            return text;
        }

        TString TStoragePool::TPlacementFilters::Serialize() const {
            TStringStream output;
            // Statistics and reserve grouping use only matching predicates. Keep even an empty additional
            // list because it prevents any disk from matching.
            ::Save(&output, GetMatchingFilters(Configured));
            if (!Additional.empty()) {
                std::vector<TPDiskFilters> additional;
                additional.reserve(Additional.size());
                for (const auto& list : Additional) {
                    additional.push_back(GetMatchingFilters(list));
                }
                ::Save(&output, additional);
            }
            return output.Str();
        }

        TStoragePool::TPlacementFilters TStoragePool::TPlacementFilters::Deserialize(const TString& data) {
            TMemoryInput input(data.data(), data.size());
            TPlacementFilters result;
            ::Load(&input, result.Configured);
            if (input.Avail()) {
                ::Load(&input, result.Additional);
            }
            return result;
        }

        void TBlobStorageController::Serialize(NKikimrBlobStorage::TDefineStoragePool *pb, const TBoxStoragePoolId &id, const TStoragePoolInfo &pool) {
            pb->SetBoxId(std::get<0>(id));
            pb->SetStoragePoolId(std::get<1>(id));
            pb->SetName(pool.Name);
            pb->SetItemConfigGeneration(pool.Generation.GetOrElse(1));
            pb->SetErasureSpecies(TBlobStorageGroupType::ErasureSpeciesName(pool.ErasureSpecies));
            pb->SetEncryptionMode(pool.EncryptionMode.GetOrElse(0));
            auto* geometry = pb->MutableGeometry();
            if (pool.RealmLevelBegin) {
                geometry->SetRealmLevelBegin(*pool.RealmLevelBegin);
            }
            if (pool.RealmLevelEnd) {
                geometry->SetRealmLevelEnd(*pool.RealmLevelEnd);
            }
            if (pool.DomainLevelBegin) {
                geometry->SetDomainLevelBegin(*pool.DomainLevelBegin);
            }
            if (pool.DomainLevelEnd) {
                geometry->SetDomainLevelEnd(*pool.DomainLevelEnd);
            }
            if (pool.NumFailRealms) {
                geometry->SetNumFailRealms(*pool.NumFailRealms);
            }
            if (pool.NumFailDomainsPerFailRealm) {
                geometry->SetNumFailDomainsPerFailRealm(*pool.NumFailDomainsPerFailRealm);
            }
            if (pool.NumVDisksPerFailDomain) {
                geometry->SetNumVDisksPerFailDomain(*pool.NumVDisksPerFailDomain);
            }
            if (pool.SchemeshardId && pool.PathItemId) {
                auto *x = pb->MutableScopeId();
                x->SetX1(*pool.SchemeshardId);
                x->SetX2(*pool.PathItemId);
            }

            // group geometry
            if (pool.HasGroupGeometry()) {
                pb->MutableGeometry()->CopyFrom(pool.GetGroupGeometry());
            }

            // serialize VDiskKind as a string
            {
                const google::protobuf::EnumDescriptor *descr = NKikimrBlobStorage::TVDiskKind::EVDiskKind_descriptor();
                const google::protobuf::EnumValueDescriptor *value = descr->FindValueByNumber(pool.VDiskKind);
                if (!value) {
                    throw TExError() << "invalid VDiskKind# " << pool.VDiskKind;
                }
                pb->SetVDiskKind(value->name());
            }

            // usage pattern
            if (pool.HasUsagePattern()) {
                pb->MutableUsagePattern()->CopyFrom(pool.GetUsagePattern());
            }

            pb->SetKind(pool.Kind);
            pb->SetBridgeMode(pool.BridgeMode);
            if (pool.BackupPileName) {
                pb->SetBackupPileName(*pool.BackupPileName);
            }
            const auto additional = pool.GetAdditionalPDiskFilters();
            pb->MutableAdditionalPDiskFilters()->CopyFrom(additional.GetLists());
            pb->SetNumGroups(pool.NumGroups);
            pb->SetRandomizeGroupMapping(pool.RandomizeGroupMapping);
            if (pool.DefaultGroupSizeInUnits != 0) {
                pb->SetDefaultGroupSizeInUnits(pool.DefaultGroupSizeInUnits);
            }

            for (const auto &userId : pool.UserIds) {
                pb->AddUserId(std::get<2>(userId));
            }

            for (const TStoragePoolInfo::TPDiskFilter &filter : pool.PDiskFilters) {
                Serialize(pb->AddPDiskFilter(), filter);
            }

            NKikimrBlobStorage::TStoragePoolSettings settings;
            Serialize(&settings, pool);
            if (settings.ByteSizeLong()) {
                pb->MutableSettings()->Swap(&settings);
            }
        }

        void TBlobStorageController::Serialize(NKikimrBlobStorage::TStoragePoolSettings *pb, const TStoragePoolInfo &pool) {
            pool.FillVDiskOverrides(pb);
            if (pool.TargetInvariant) {
                pb->SetTargetInvariant(*pool.TargetInvariant);
            }
            if (pool.MinHugeBlobSizeInBytes) {
                pb->SetMinHugeBlobSizeInBytes(*pool.MinHugeBlobSizeInBytes);
            }
        }

        TBlobStorageController::TStoragePoolInfo::TPDiskFilters
        TBlobStorageController::TStoragePoolInfo::GetMatchingFilters(const TPDiskFilters& filters) {
            TPDiskFilters result;
            for (const auto& filter : filters) {
                if (!filter.IsUnsupported) {
                    result.insert(TPDiskFilter{.Type = filter.Type, .SharedWithOs = filter.SharedWithOs,
                        .ReadCentric = filter.ReadCentric, .Kind = filter.Kind, .Location = filter.Location,
                        .RequiredLocation = filter.RequiredLocation});
                }
            }
            return result;
        }

        TBlobStorageController::TStoragePoolInfo::TPDiskFilters
        TBlobStorageController::TStoragePoolInfo::ParsePDiskFilters(ui64 boxId, ui64 storagePoolId,
                const google::protobuf::RepeatedPtrField<NKikimrBlobStorage::TPDiskFilter>& filters,
                const TPDiskFilters* previous, const TMap<TString, TPDiskKindInfo>& kinds) {
            // The conjunction is a set: a client such as Console may resend its entries in another order. Entries
            // are compared by their exact bytes, since the wire order inside an opaque property can decide which
            // oneof member a newer reader sees.
            auto conjunctionKey = [](const NKikimrBlobStorage::TPDiskFilter& proto) {
                NKikimrBlobStorage::TPDiskFilter sorted = proto;
                auto& entries = *sorted.MutableProperty();
                std::sort(entries.pointer_begin(), entries.pointer_end(), [](const auto* x, const auto* y) {
                    return x->SerializeAsString() < y->SerializeAsString();
                });
                return sorted.SerializeAsString();
            };
            std::map<TString, std::vector<const TPDiskFilter*>> stored;
            if (previous) {
                for (const auto& filter : *previous) {
                    NKikimrBlobStorage::TPDiskFilter proto;
                    Serialize(&proto, filter);
                    stored[conjunctionKey(proto)].push_back(&filter);
                }
            }
            struct TRequestedFilter {
                const NKikimrBlobStorage::TPDiskFilter* Proto = nullptr;
                size_t Count = 0;
            };
            std::map<TString, TRequestedFilter> requested;
            for (const auto& proto : filters) {
                auto& request = requested[conjunctionKey(proto)];
                request.Proto = &proto;
                ++request.Count;
            }
            TPDiskFilters result;
            for (const auto& [bytes, request] : requested) {
                if (const auto it = stored.find(bytes); it != stored.end()) {
                    const auto& encodings = it->second;
                    if (std::any_of(encodings.begin(), encodings.end(),
                            [](const auto* filter) { return filter->IsUnsupported; })) {
                        // A wire round trip can reorder unknown oneof alternatives, so distinct opaque keys with the
                        // same wire response may still differ in meaning. Reuse the original keys and never guess
                        // which one was removed.
                        if (request.Count < encodings.size()) {
                            throw TExError() << "Ambiguous PDisk filter edit; preserve or remove all identical branches";
                        }
                        for (const auto* filter : encodings) {
                            result.insert(*filter);
                        }
                    } else {
                        // Identical supported encodings mean the same thing, so a single row is kept. The set order
                        // puts the legacy row first, and that one stays readable by pre-V2 builds.
                        result.insert(*encodings.front());
                    }
                } else {
                    auto filter = ParsePDiskFilter(kinds, boxId, storagePoolId, *request.Proto);
                    if (filter.IsUnsupported) {
                        throw TExError() << "Cannot add an unsupported PDisk filter";
                    }
                    result.insert(std::move(filter));
                }
            }
            return result;
        }

        bool TBlobStorageController::TStoragePoolInfo::LoadPDiskFilters(NIceDb::TNiceDb& db,
                const TBoxStoragePoolId& id) {
            PDiskFilters.clear();
            auto load = [&]<typename T>() {
                auto rows = db.Table<T>().Range(std::get<0>(id), std::get<1>(id)).Select();
                if (!rows.IsReady()) {
                    return false;
                }
                while (rows.IsValid()) {
                    if constexpr (std::is_same_v<T, Schema::BoxStoragePoolPDiskFilter>) {
                        PDiskFilters.insert(TPDiskFilter::CreateFromRowset(rows));
                    } else {
                        const auto key = rows.template GetValue<typename T::Filter>();
                        const auto [boxId, poolId] = id;
                        std::optional<TPDiskFilter> filter;
                        NKikimrBlobStorage::TPDiskFilter proto;
                        if (proto.ParseFromString(key)) {
                            try {
                                filter = TPDiskFilter::Parse(boxId, poolId, proto, &key);
                            } catch (const TExError&) {
                                // A future writer may use validation rules this binary does not understand.
                            }
                        }
                        // Whatever this binary cannot decode or validate stays an inactive row: it matches no disk,
                        // survives pool edits that resend it and is erased by its key once a definition omits it.
                        PDiskFilters.insert(filter ? std::move(*filter) : TPDiskFilter{.BoxId = boxId,
                            .StoragePoolId = poolId, .SerializedFilter = key, .IsUnsupported = true});
                    }
                    if (!rows.Next()) {
                        return false;
                    }
                }
                return true;
            };
            return load.template operator()<Schema::BoxStoragePoolPDiskFilter>()
                && load.template operator()<Schema::BoxStoragePoolPDiskFilterV2>();
        }

        void TBlobStorageController::TStoragePoolInfo::UpdatePDiskFilters(NTable::TDatabase& db,
                const TPDiskFilters* previous, const TPDiskFilters* current) {
            for (const auto& [prev, cur] : Diff(previous, current)) {
                if (prev && cur) {
                    continue;
                }
                const auto op = cur ? NTable::ERowOp::Upsert : NTable::ERowOp::Erase;
                const auto& filter = cur ? *cur : *prev;
                auto update = [&]<typename T>(const auto& key) {
                    auto keyTuple = NTableAdapter::PrepareKeyTuple<T>(&key);
                    TStackVec<TRawTypeValue, std::tuple_size_v<decltype(keyTuple)>> rawKey;
                    NTableAdapter::MapKey<T>(&keyTuple, rawKey);
                    db.Update(T::TableId, op, rawKey, {});
                };
                if (filter.SerializedFilter) {
                    update.template operator()<Schema::BoxStoragePoolPDiskFilterV2>(
                        std::make_tuple(filter.BoxId, filter.StoragePoolId, *filter.SerializedFilter));
                } else {
                    update.template operator()<Schema::BoxStoragePoolPDiskFilter>(filter.GetLegacyKey());
                }
            }
        }

        TBlobStorageController::TStoragePoolInfo::TPDiskFilter
        TBlobStorageController::TStoragePoolInfo::TPDiskFilter::Parse(ui64 boxId, ui64 storagePoolId,
                const NKikimrBlobStorage::TPDiskFilter& proto, const TString* serialized,
                const TMap<TString, TPDiskKindInfo>* kinds) {
            TPDiskFilter filter = ParseProperties(proto, /*allowKindName=*/true);
            if (!filter.Type && !filter.IsUnsupported) {
                throw TExError() << "TPDiskFilter did not specify Type property";
            }
            filter.BoxId = boxId;
            filter.StoragePoolId = storagePoolId;
            if (filter.KindName && !filter.IsUnsupported) {
                if (filter.KindName->empty()) {
                    throw TExError() << "PDisk kind name is empty";
                }
                if (kinds) {
                    // Resolve new constraints before forming the V2 key, including filters with a Location.
                    const ui64 id = ResolvePDiskKind(*kinds, *filter.KindName, filter.Kind);
                    if (!filter.Kind && filter.SerializedFilter) {
                        // Retain unknown top-level metadata when adding the resolved kind.
                        auto resolved = proto;
                        resolved.AddProperty()->SetKind(id);
                        filter.SerializedFilter = resolved.SerializeAsString();
                    }
                    filter.Kind = id;
                } else if (!filter.Kind) {
                    // Stored filters and ReadStoragePool responses must already carry the numeric constraint.
                    filter.IsUnsupported = true;
                }
            }
            if (serialized) {
                // Loaded V2 rows must retain their original keys.
                filter.SerializedFilter = *serialized;
            } else if ((filter.Location || filter.KindName) && !filter.SerializedFilter) {
                // Canonicalize new V2 filters. Plain filters stay readable by pre-V2 builds.
                NKikimrBlobStorage::TPDiskFilter canonical;
                Serialize(&canonical, filter);
                filter.SerializedFilter = canonical.SerializeAsString();
            }
            return filter;
        }

        TStoragePool::TPDiskFilter TStoragePool::TPDiskFilter::ParseProperties(
                const NKikimrBlobStorage::TPDiskFilter& proto, bool allowKindName) {
            TPDiskFilter filter;
            bool hasLocation = false;

            for (const auto &property : proto.GetProperty()) {
                if (HasUnknownPDiskFilterFields(property) || (!allowKindName && property.HasKindName())) {
                    // Preserve the whole constraint if any part of it is not understood.
                    filter.IsUnsupported = true;
                    continue;
                }
                switch (property.GetPropertyCase()) {
#define PROPERTY(NAME) \
                    case NKikimrBlobStorage::TPDiskFilter::TRequiredProperty::k ## NAME: { \
                        if (filter.NAME) { \
                            throw TExError() << #NAME << " already set"; \
                        } else { \
                            filter.NAME = property.Get ## NAME(); \
                            continue; \
                        } \
                    }

                    PROPERTY(Type)
                    PROPERTY(SharedWithOs)
                    PROPERTY(ReadCentric)
                    PROPERTY(Kind)
                    PROPERTY(KindName)
#undef PROPERTY

                    case NKikimrBlobStorage::TPDiskFilter::TRequiredProperty::kLocation:
                        if (std::exchange(hasLocation, true)) {
                            throw TExError() << "Location already set";
                        }
                        if (!IsValidPDiskFilterLocation(property.GetLocation())) {
                            throw TExError() << "Location requires current string fields; legacy numeric fields are not supported";
                        }
                        // An empty location imposes no matching constraint.
                        if (TNodeLocation location(property.GetLocation()); !location.GetItems().empty()) {
                            filter.SetLocation(location.GetSerializedLocation());
                        }
                        continue;

                    case NKikimrBlobStorage::TPDiskFilter::TRequiredProperty::PROPERTY_NOT_SET:
                        throw TExError() << "TPDiskFilter.TRequiredProperty.Property not set";
                }

                throw TExError() << "TPDiskFilter.TRequiredProperty.Property has invalid case";
            }

            if (filter.IsUnsupported || !proto.GetReflection()->GetUnknownFields(proto).empty()) {
                // Keep opaque branches distinct from known alternatives with the same parsed properties.
                filter.SerializedFilter = proto.SerializeAsString();
            }
            return filter;
        }

        void TBlobStorageController::Serialize(NKikimrBlobStorage::TPDiskFilter *pb, const TStoragePoolInfo::TPDiskFilter &filter) {
            if (filter.SerializedFilter) {
                if (!pb->ParseFromString(*filter.SerializedFilter)) {
                    // Bytes this binary cannot decode were kept as an inactive row. They round-trip as an empty filter,
                    // which ParsePDiskFilters maps back to the same row, and are erased by its key when omitted.
                    pb->Clear();
                }
                return;
            }
#define SERIALIZE_VARIABLE(NAME) (filter.NAME && (pb->AddProperty()->Set##NAME(*filter.NAME), true))
            SERIALIZE_VARIABLE(Type);
            SERIALIZE_VARIABLE(SharedWithOs);
            SERIALIZE_VARIABLE(ReadCentric);
            SERIALIZE_VARIABLE(Kind);
            SERIALIZE_VARIABLE(KindName);
#undef SERIALIZE_VARIABLE
            if (filter.Location) {
                *pb->AddProperty()->MutableLocation() = TNodeLocation::ParseLocation(*filter.Location);
            }
        }

        void TBlobStorageController::Serialize(NKikimrBlobStorage::TBaseConfig::TPDisk *pb, const TPDiskId &id, const TPDiskInfo &pdisk) {
            const TPDiskCategory category(pdisk.Kind);

            pb->SetNodeId(id.NodeId);
            pb->SetPDiskId(id.PDiskId);
            pb->SetPath(pdisk.Path);
            pb->SetType(PDiskTypeToPDiskType(category.Type()));
            pb->SetSharedWithOs(!pdisk.SharedWithOs ? NKikimrBlobStorage::ETriStateBool::kNotSet
                : *pdisk.SharedWithOs ? NKikimrBlobStorage::ETriStateBool::kTrue
                : NKikimrBlobStorage::ETriStateBool::kFalse);
            pb->SetReadCentric(!pdisk.ReadCentric ? NKikimrBlobStorage::ETriStateBool::kNotSet
                : *pdisk.ReadCentric ? NKikimrBlobStorage::ETriStateBool::kTrue
                : NKikimrBlobStorage::ETriStateBool::kFalse);
            pb->SetKind(category.Kind());
            pb->SetGuid(pdisk.Guid);
            if (pdisk.PDiskConfig && !pb->MutablePDiskConfig()->ParseFromString(pdisk.PDiskConfig)) {
                throw TExError() << "failed to parse PDiskConfig for PDisk# " << id;
            }
            pb->SetBoxId(pdisk.BoxId);
            pb->SetNumStaticSlots(pdisk.StaticSlotUsage);
            pb->SetDriveStatus(pdisk.Status);
            pb->SetExpectedSlotCount(pdisk.ExpectedSlotCount);
            pb->SetExpectedSlotSize(pdisk.GetEffectiveExpectedSlotSize());
            pb->SetDriveStatusChangeTimestamp(pdisk.StatusTimestamp.GetValue());
            pb->SetDecommitStatus(pdisk.DecommitStatus);
            pb->MutablePDiskMetrics()->CopyFrom(pdisk.Metrics);
            pb->MutablePDiskMetrics()->ClearPDiskId();
            pb->MutablePDiskMetrics()->SetUpdateTimestamp(pdisk.MetricsUpdateTimestamp.GetValue());
            pb->SetExpectedSerial(pdisk.ExpectedSerial);
            pb->SetLastSeenSerial(pdisk.LastSeenSerial);
            pb->SetReadOnly(pdisk.Mood == TPDiskMood::ReadOnly);
            pb->SetMaintenanceStatus(pdisk.MaintenanceStatus);
            if (pdisk.DiskScope) {
                pb->SetDiskScope(*pdisk.DiskScope);
            }
        }

        void TBlobStorageController::Serialize(NKikimrBlobStorage::TVSlotId *pb, TVSlotId id) {
            id.Serialize(pb);
        }

        void TBlobStorageController::Serialize(NKikimrBlobStorage::TVDiskLocation *pb, const TVSlotInfo& vslot) {
            Serialize(pb, vslot.VSlotId, vslot.PDisk->Guid);
        }

        void TBlobStorageController::Serialize(NKikimrBlobStorage::TVDiskLocation *pb, const TVSlotId& vslotId,
                std::optional<ui64> pdiskGuid) {
            pb->SetNodeID(vslotId.NodeId);
            pb->SetPDiskID(vslotId.PDiskId);
            pb->SetVDiskSlotID(vslotId.VSlotId);
            if (pdiskGuid) {
                pb->SetPDiskGuid(*pdiskGuid);
            }
        }

        void TBlobStorageController::Serialize(NKikimrBlobStorage::TBaseConfig::TVSlot *pb, const TVSlotInfo &vslot,
                const TVSlotFinder& finder) {
            Serialize(pb->MutableVSlotId(), vslot.VSlotId);
            pb->SetGroupId(vslot.GroupId.GetRawId());
            pb->SetGroupGeneration(vslot.GroupGeneration);
            pb->SetVDiskKind(NKikimrBlobStorage::TVDiskKind::EVDiskKind_Name(vslot.Kind));
            pb->SetFailRealmIdx(vslot.RingIdx);
            pb->SetFailDomainIdx(vslot.FailDomainIdx);
            pb->SetVDiskIdx(vslot.VDiskIdx);
            pb->SetAllocatedSize(vslot.Metrics.GetAllocatedSize());
            pb->MutableVDiskMetrics()->CopyFrom(vslot.Metrics);
            pb->MutableVDiskMetrics()->ClearVDiskId();
            pb->SetStatus(NKikimrBlobStorage::EVDiskStatus_Name(vslot.GetStatus()));
            for (const TVSlotId& vslotId : vslot.Donors) {
                auto *item = pb->AddDonors();
                Serialize(item->MutableVSlotId(), vslotId);
                finder(vslotId, [item](const TVSlotInfo& vslot) {
                    VDiskIDFromVDiskID(vslot.GetVDiskId(), item->MutableVDiskId());
                    item->MutableVDiskMetrics()->CopyFrom(vslot.Metrics);
                    item->MutableVDiskMetrics()->ClearVDiskId();
                });
            }
            pb->SetReady(vslot.IsReady);
            pb->SetReadOnly(vslot.Mood == TMood::ReadOnly);
        }

        void TBlobStorageController::Serialize(NKikimrBlobStorage::TBaseConfig::TGroup *pb, const TGroupInfo &group,
                const TGroupInfo::TGroupFinder& finder, const TBridgeInfo *bridgeInfo) {
            pb->SetGroupId(group.ID.GetRawId());
            pb->SetGroupGeneration(group.Generation);
            if (group.Mirror3dcState) {
                pb->SetMirror3dcState(*group.Mirror3dcState);
            }
            pb->SetErasureSpecies(TBlobStorageGroupType::ErasureSpeciesName(group.ErasureSpecies));
            if (group.ErasureSpecies == TErasureType::ErasureMirror3dc) {
                for (ui32 realm = 0; realm < 3; ++realm) {
                    pb->AddFailRealms()->SetState(group.FailRealmStates ? (*group.FailRealmStates)[realm]
                        : NKikimrBlobStorage::TDataCenterState::INCLUDED);
                }
            }
            for (const TVSlotInfo *vslot : group.VDisksInGroup) {
                Serialize(pb->AddVSlotId(), vslot->VSlotId);
            }
            pb->SetBoxId(std::get<0>(group.StoragePoolId));
            pb->SetStoragePoolId(std::get<1>(group.StoragePoolId));
            pb->SetSeenOperational(group.SeenOperational);
            if (group.DDisk) {
                pb->SetDDisk(true);
            }
            if (group.GroupSizeInUnits != 0) {
                pb->SetGroupSizeInUnits(group.GroupSizeInUnits);
            }

            const auto& status = group.GetStatus(finder, bridgeInfo);
            pb->SetOperatingStatus(status.OperatingStatus);
            pb->SetExpectedStatus(status.ExpectedStatus);

            if (group.BridgeGroupInfo && !group.IsInlinePile()) { // inline pile has its own VDisks
                pb->SetIsProxyGroup(true);
            }

            if (group.DecommitStatus != NKikimrBlobStorage::TGroupDecommitStatus::NONE || group.VirtualGroupState) {
                auto *vgi = pb->MutableVirtualGroupInfo();
                if (group.VirtualGroupState) {
                    vgi->SetState(*group.VirtualGroupState);
                }
                if (group.VirtualGroupName) {
                    vgi->SetName(*group.VirtualGroupName);
                }
                if (group.BlobDepotId) {
                    vgi->SetBlobDepotId(*group.BlobDepotId);
                }
                if (group.ErrorReason) {
                    vgi->SetErrorReason(*group.ErrorReason);
                }
                vgi->SetDecommitStatus(group.DecommitStatus);
                using D = NKikimrBlobStorage::TGroupDecommitStatus;
                if (group.DecommitStatus == D::DONE && !group.NeedAlter.GetOrElse(false)) {
                    vgi->SetRecommissionPhase("decommitted");
                } else if (group.BlobDepotConfig && (group.DecommitStatus == D::DONE ||
                        group.DecommitStatus == D::RECOMMISSIONING ||
                        group.VirtualGroupState == NKikimrBlobStorage::EVirtualGroupState::DELETING)) {
                    NKikimrBlobDepot::TBlobDepotConfig config;
                    if (config.ParseFromString(*group.BlobDepotConfig) && config.GetRecommissionGeneration()) {
                        if (group.IsPhysicalGroup()) {
                            vgi->SetRecommissionPhase("retiring");
                        } else if (config.GetCancelRecommission()) {
                            vgi->SetRecommissionPhase("cancelling");
                        } else if (config.GetPrepareRecommission()) {
                            vgi->SetRecommissionPhase("preparing");
                        } else {
                            vgi->SetRecommissionPhase(group.IsRecommissionTargetReady() ? "copying" : "waiting for slots");
                        }
                    }
                }
            }
        }

        void TBlobStorageController::SerializeDonors(NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk *vdisk,
                const TVSlotInfo& vslot, const TGroupInfo& group, const TVSlotFinder& finder) {
            if (vslot.Mood == TMood::Donor) {
                ui32 numFailRealms = 0, numFailDomainsPerFailRealm = 0, numVDisksPerFailDomain = 0;
                for (const TVSlotInfo *slot : group.VDisksInGroup) {
                    numFailRealms = Max(numFailRealms, slot->RingIdx + 1);
                    numFailDomainsPerFailRealm = Max(numFailDomainsPerFailRealm, slot->FailDomainIdx + 1);
                    numVDisksPerFailDomain = Max(numVDisksPerFailDomain, slot->VDiskIdx + 1);
                }
                Y_ABORT_UNLESS(numFailRealms * numFailDomainsPerFailRealm * numVDisksPerFailDomain == group.VDisksInGroup.size());
                auto *pb = vdisk->MutableDonorMode();
                pb->SetNumFailRealms(numFailRealms);
                pb->SetNumFailDomainsPerFailRealm(numFailDomainsPerFailRealm);
                pb->SetNumVDisksPerFailDomain(numVDisksPerFailDomain);
                pb->SetErasureSpecies(group.ErasureSpecies);
            }

            std::vector<std::pair<TVDiskID, TVSlotId>> donors;
            for (const TVSlotId& donorVSlotId : vslot.Donors) {
                std::optional<TVDiskID> vdiskId;
                finder(donorVSlotId, [&](const TVSlotInfo& donor) {
                    vdiskId.emplace(donor.GetVDiskId());
                });
                Y_ABORT_UNLESS(vdiskId);
                donors.emplace_back(*vdiskId, donorVSlotId);
            }

            std::sort(donors.begin(), donors.end());
            if (!donors.empty()) {
                for (size_t i = 0; i < donors.size() - 1; ++i) {
                    const auto& x = donors[i].first;
                    const auto& y = donors[i + 1].first;
                    Y_ABORT_UNLESS(x.GroupID == y.GroupID);
                    Y_ABORT_UNLESS(x.GroupGeneration < y.GroupGeneration);
                    Y_ABORT_UNLESS(TVDiskIdShort(x) == TVDiskIdShort(y));
                }
            }

            for (const auto& [donorVDiskId, donorVSlotId] : donors) {
                auto *pb = vdisk->AddDonors();
                VDiskIDFromVDiskID(donorVDiskId, pb->MutableVDiskId());
                Serialize(pb->MutableVDiskLocation(), donorVSlotId);
            }
        }

        void TBlobStorageController::SerializeGroupInfo(NKikimrBlobStorage::TGroupInfo *group, const TGroupInfo& groupInfo,
                const TStoragePoolInfo& poolInfo, const TMaybe<TKikimrScopeId>& scopeId) {
            group->SetGroupID(groupInfo.ID.GetRawId());
            group->SetGroupGeneration(groupInfo.Generation);
            group->SetStoragePoolName(poolInfo.Name);
            if (poolInfo.MinHugeBlobSizeInBytes) {
                group->SetMinHugeBlobSizeInBytes(*poolInfo.MinHugeBlobSizeInBytes);
            }

            group->SetEncryptionMode(groupInfo.EncryptionMode.GetOrElse(0));
            group->SetLifeCyclePhase(groupInfo.LifeCyclePhase.GetOrElse(0));
            group->SetMainKeyId(groupInfo.MainKeyId.GetOrElse(""));
            group->SetEncryptedGroupKey(groupInfo.EncryptedGroupKey.GetOrElse(""));
            group->SetGroupKeyNonce(groupInfo.GroupKeyNonce.GetOrElse(0));
            group->SetMainKeyVersion(groupInfo.MainKeyVersion.GetOrElse(0));

            if (scopeId) {
                auto *pb = group->MutableAcceptedScope();
                const TScopeId& x = scopeId->GetInterconnectScopeId();
                pb->SetX1(x.first);
                pb->SetX2(x.second);
            }

            if (groupInfo.Mirror3dcState) {
                group->SetMirror3dcState(*groupInfo.Mirror3dcState);
            }
            if (groupInfo.VDisksInGroup) {
                group->SetErasureSpecies(groupInfo.ErasureSpecies);
                group->SetDeviceType(PDiskTypeToPDiskType(groupInfo.GetCommonDeviceType()));

                std::vector<std::pair<TVDiskID, const TVSlotInfo*>> vdisks;
                for (const auto& vslot : groupInfo.VDisksInGroup) {
                    vdisks.emplace_back(vslot->GetVDiskId(), vslot);
                }
                auto comp = [](const auto& x, const auto& y) { return x.first < y.first; };
                std::sort(vdisks.begin(), vdisks.end(), comp);

                TVDiskID prevVDiskId;
                NKikimrBlobStorage::TGroupInfo::TFailRealm *realm = nullptr;
                NKikimrBlobStorage::TGroupInfo::TFailRealm::TFailDomain *domain = nullptr;
                for (const auto& [vdiskId, vslot] : vdisks) {
                    if (!realm || prevVDiskId.FailRealm != vdiskId.FailRealm) {
                        realm = group->AddRings();
                        if (groupInfo.FailRealmStates) {
                            realm->SetState((*groupInfo.FailRealmStates)[vdiskId.FailRealm]);
                        }
                        domain = nullptr;
                    }
                    if (!domain || prevVDiskId.FailDomain != vdiskId.FailDomain) {
                        Y_ABORT_UNLESS(realm);
                        domain = realm->AddFailDomains();
                    }
                    prevVDiskId = vdiskId;

                    Serialize(domain->AddVDiskLocations(), *vslot);
                }
            }

            if (const auto blobDepotId = groupInfo.GetReportedBlobDepotId()) {
                group->SetBlobDepotId(*blobDepotId);
            }

            if (groupInfo.DecommitStatus != NKikimrBlobStorage::TGroupDecommitStatus::NONE) {
                group->SetDecommitStatus(groupInfo.DecommitStatus);
            }

            if (groupInfo.GroupSizeInUnits != 0) {
                group->SetGroupSizeInUnits(groupInfo.GroupSizeInUnits);
            }

            if (groupInfo.BridgeGroupInfo) {
                group->MergeFrom(*groupInfo.BridgeGroupInfo);
            }
            if (groupInfo.BridgeProxyGroupId) {
                groupInfo.BridgeProxyGroupId->CopyToProto(group, &NKikimrBlobStorage::TGroupInfo::SetBridgeProxyGroupId);
            }
            groupInfo.BridgePileId.CopyToProto(group, &NKikimrBlobStorage::TGroupInfo::SetBridgePileId);

            if (poolInfo.DDisk) {
                group->SetDDisk(true);
            }
        }

        void TBlobStorageController::SerializeSettings(NKikimrBlobStorage::TUpdateSettings *settings) {
            settings->AddDefaultMaxSlots(DefaultMaxSlots);
            settings->AddEnableSelfHeal(SelfHealEnable);
            settings->AddEnableDonorMode(DonorMode);
            settings->AddScrubPeriodicitySeconds(ScrubPeriodicity.Seconds());
            settings->AddPDiskSpaceMarginPromille(PDiskSpaceMarginPromille);
            settings->AddGroupReserveMin(GroupReserveMin);
            settings->AddGroupReservePartPPM(GroupReservePart);
            settings->AddMaxScrubbedDisksAtOnce(MaxScrubbedDisksAtOnce);
            settings->AddPDiskSpaceColorBorder(PDiskSpaceColorBorder);
            settings->AddDatabaseSpaceBlockColor(DatabaseSpace.GetBlockColor());
            settings->AddDatabaseSpaceUnblockColor(DatabaseSpace.GetUnblockColor());
            settings->AddEnableGroupLayoutSanitizer(GroupLayoutSanitizerEnabled);
            // TODO: settings->AddSerialManagementStage(SerialManagementStage);
            settings->AddAllowMultipleRealmsOccupation(AllowMultipleRealmsOccupation);
            settings->AddUseSelfHealLocalPolicy(UseSelfHealLocalPolicy);
            settings->AddTryToRelocateBrokenDisksLocallyFirst(TryToRelocateBrokenDisksLocallyFirst);
            settings->AddBridgeSyncTotalRateBytesPerSecond(BridgeSyncTotalRate);
            settings->AddBridgeSyncMaxSyncers(BridgeSyncMaxSyncers);
        }

        void TBlobStorageController::TConfigState::ExecuteStep(const NKikimrBlobStorage::TGetInterfaceVersion& /*cmd*/,
                TStatus& status) {
            status.SetInterfaceVersion(BSC_INTERFACE_VERSION);
        }

} // NKikimr::NBsController
