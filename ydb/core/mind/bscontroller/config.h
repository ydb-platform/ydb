#pragma once

#include "defs.h"
#include "error.h"
#include "impl.h"

#include <ydb/core/blobstorage/base/pdisk_config_validation.h>
#include <ydb/core/protos/blob_depot_config.pb.h>

#include <expected>

namespace NKikimr {
    namespace NBsController {

        inline void ValidatePDiskConfig(const NKikimrBlobStorage::TPDiskConfig& config,
                TStringBuf context) {
            if (auto error = ::NKikimr::ValidatePDiskConfig(config, context)) {
                throw TExError() << *error;
            }
        }

        struct TConfigFitAction {
            std::set<TBoxId> Boxes;
            std::multiset<std::tuple<TBoxStoragePoolId, std::optional<TGroupId>>> PoolsAndGroups; // nullopt goes first and means 'cover all groups in the pool'
            THashMap<TGroupId, ui64> GroupsToAllocate; // logical bytes to restore
            bool OnlyToLessOccupiedPDisk = false;
            bool PreferLessOccupiedRack = false;
            bool WithAttentionToReplication = false;

            operator bool() const {
                return !Boxes.empty() || !PoolsAndGroups.empty();
            }
        };

        class TBlobStorageController::TConfigState {
            template<typename T>
            class TCowHolder {
                T *Origin;
                THolder<T> Ptr;
                std::function<THolder<T> (T*)> Clone;

            public:
                TCowHolder(T *ptr, std::function<THolder<T> (T*)> clone = {})
                    : Origin(ptr)
                    , Clone(std::move(clone))
                {}

                const T &Get() const {
                    return *(Ptr ? Ptr.Get() : Origin);
                }

                T &Unshare() {
                    if (!Ptr) {
                        Ptr = Clone ? Clone(Origin) : MakeHolder<T>(*Origin);
                    }
                    return *Ptr;
                }

                bool Changed() const {
                    return Ptr != nullptr;
                }

                void Commit() {
                    if (Ptr) {
                        std::swap(*Origin, *Ptr);
                    }
                }
            };

        public:
            TBlobStorageController& Self;

            // user-defined configuration
            TCowHolder<TDataCenterStates> DataCenterStates;
            TCowHolder<TMap<THostConfigId, THostConfigInfo>> HostConfigs;
            TCowHolder<TMap<TBoxId, TBoxInfo>> Boxes;
            TCowHolder<TMap<TBoxStoragePoolId, TStoragePoolInfo>> StoragePools;
            TCowHolder<std::set<std::pair<TBoxStoragePoolId, TGroupId>>> StoragePoolGroups;
            TCowHolder<TMap<TGroupId, TBlobDepotDeleteQueueInfo>> BlobDepotDeleteQueue;
            TCowHolder<TMap<TString, TPDiskKindInfo>> PDiskKinds;
            TCowHolder<THashMap<TPDiskKindId, TString>> PDiskKindNames;

            TCowHolder<TBackupPileSettingsMap> BackupPileS3Settings;

            // system-level configuration
            TOverlayMap<TPDiskId, TPDiskInfo> PDisks;
            TOverlayMap<TSerial, TDriveSerialInfo> DrivesSerials;
            TCowHolder<TMap<TNodeId, TNodeInfo>> Nodes;
            TOverlayMap<TVSlotId, TVSlotInfo> VSlots;
            TOverlayMap<TGroupId, TGroupInfo> Groups;
            TCowHolder<TMap<TGroupSpecies, TVector<TGroupId>>> IndexGroupSpeciesToGroup;
            TCowHolder<Schema::Group::ID::Type> NextGroupId;
            TCowHolder<Schema::Group::ID::Type> NextVirtualGroupId;
            TCowHolder<Schema::State::NextStoragePoolId::Type> NextStoragePoolId;

            // helper classes
            THostRecordMap HostRecords;

            ui64 UniqueId = RandomNumber<ui64>();

            // volatile reconfiguration state
            THashMap<TVSlotId, TPDiskId> ExplicitReconfigureMap;
            std::set<TVSlotId> SuppressDonorMode;
            std::unordered_set<TGroupId> SanitizingRequests;

            // just-created vslots, which are not yet committed to the storage
            TSet<TVSlotId> UncommittedVSlots;

            // PDisks we are going to delete
            THashSet<TPDiskId> PDisksToRemove;

            // outgoing messages
            struct TOutgoingMessage {
                TNodeId NodeId;
                std::unique_ptr<IEventBase> Event;
                ui64 Cookie;
                bool ToLocalWarden;
                TActorId ConnectedServerId;

                TOutgoingMessage(TNodeId nodeId, std::unique_ptr<IEventBase>&& event,
                        ui64 cookie, bool toLocalWarden = false, TActorId connectedServerId = {})
                    : NodeId(nodeId)
                    , Event(std::forward<std::unique_ptr<IEventBase>>(event))
                    , Cookie(cookie)
                    , ToLocalWarden(toLocalWarden)
                    , ConnectedServerId(connectedServerId)
                {}
            };

            std::deque<TOutgoingMessage> Outbox;
            std::deque<std::unique_ptr<IEventBase>> StatProcessorOutbox;
            std::deque<std::unique_ptr<IEventBase>> NodeWhiteboardOutbox;
            THolder<TEvControllerUpdateSelfHealInfo> UpdateSelfHealInfoMsg;

            // deferred callbacks
            std::deque<std::function<void()>> Callbacks;

            // when the config cmd received
            const TInstant Timestamp;
            const TMonotonic Mono;

            // various settings from controller
            const bool DonorMode;

            // default number for ExpectedSlotCount
            const ui32 DefaultMaxSlots;

            // static pdisk/vdisk states
            std::map<TVSlotId, TStaticVSlotInfo> NewStaticVSlots;
            std::map<TPDiskId, TStaticPDiskInfo> NewStaticPDisks;
            std::map<TGroupId, TStaticGroupInfo> NewStaticGroups;
            std::map<TVSlotId, TStaticVSlotInfo>& StaticVSlots;
            std::map<TPDiskId, TStaticPDiskInfo>& StaticPDisks;
            std::map<TGroupId, TStaticGroupInfo>& StaticGroups;

            TCowHolder<Schema::State::SerialManagementStage::Type> SerialManagementStage;

            TStoragePoolStat& StoragePoolStat;

            TConfigFitAction Fit;
            THashSet<TString> ChangedPDiskKinds; // redefined in this request; their drives are validated on commit
            THashSet<TString> PendingPDiskKindUpdates;
            THashSet<TPDiskKindId> ReservedPDiskKindIds;
            std::optional<THashSet<TPDiskKindId>> UsedPDiskKindIds;
            TPDiskKindId NextPDiskKindId = 1;

            // Effective settings are written separately to avoid copying all host definitions on a profile update.
            THashMap<THostConfigId, THashMap<TString, TMaybe<TString>>> HostPDiskConfigUpdates;

            const TMaybe<TString>& GetMaterializedPDiskConfig(const THostConfigInfo::TDriveKey& key,
                    const THostConfigInfo::TDriveInfo& drive) const {
                if (!drive.KindName) {
                    return drive.PDiskConfig;
                }
                if (const auto host = HostPDiskConfigUpdates.find(key.HostConfigId); host != HostPDiskConfigUpdates.end()) {
                    if (const auto it = host->second.find(key.Path); it != host->second.end()) {
                        return it->second;
                    }
                }
                return drive.PDiskConfig;
            }

            ui64 ResolvePDiskKind(const TString& name, ui64 explicitKind) const;
            ui64 ResolvePDiskKind(const TString& name, TMaybe<ui64> explicitKind) const;
            TMaybe<TString> MaterializePDiskConfig(const TString& name,
                const TMaybe<TString>& overrides, TStringBuf context) const;
            void PreparePDiskKindUpdates();

            THashSet<TGroupId> GroupContentChanged;
            TSet<ui32> GroupStateUpdates;
            THashSet<TGroupId> GroupFailureModelChanged;
            // Pools whose leading-disk override changed. Their VDisk service-set records are resent
            // without touching group generation.
            THashSet<TBoxStoragePoolId> VDiskOverridesChanged;

            std::expected<void, TString> ValidateMirror3dcGroupStates(const TValidateConfigUpdatesParameters& parameters);

            bool PushStaticGroupsToSelfHeal = false;

            TBridgeInfo::TPtr BridgeInfo;
            std::shared_ptr<const NKikimrBlobStorage::TStorageConfig> StorageConfig;

            // Storage pool pile overrides this transaction follows instead of the adopted ones. It is set by a dry run
            // of the operation BSC is going to execute after it gets the StorageConfig being proposed, and hence after
            // it adopts the overrides of that config.
            const TStoragePoolPileOverrideRules *PileOverrideRules = nullptr;
            std::optional<NKikimrBlobStorage::TStoragePoolPileOverrides> PileOverridesToCommit;

            std::optional<TString> PreparePileOverrides();

            const TStoragePoolPileOverrideRules *GetPileOverrideRules() const {
                return PileOverrideRules ? PileOverrideRules
                    : PileOverridesToCommit ? &PileOverridesToCommit->GetRule()
                    : Self.GetPileOverrideRules();
            }

            TStoragePoolInfo GetStoragePoolForPile(const TBoxStoragePoolId& id, TBridgePileId pileId) const {
                return Self.ResolveStoragePoolForPile(id, StoragePools.Get().at(id), pileId, BridgeInfo.get(),
                    GetPileOverrideRules(), PDiskKinds.Get());
            }

            THashMap<TVSlotId, ui64> PDiskGuidsForDeletedVSlots;

        public:
            TConfigState(TBlobStorageController &controller, const THostRecordMap &hostRecords, TInstant timestamp,
                    TMonotonic mono, const NKikimrBlobStorage::TStorageConfig *storageConfig = nullptr)
                : Self(controller)
                , DataCenterStates(&controller.DataCenterStates)
                , HostConfigs(&controller.HostConfigs)
                , Boxes(&controller.Boxes)
                , StoragePools(&controller.StoragePools)
                , StoragePoolGroups(&controller.StoragePoolGroups)
                , BlobDepotDeleteQueue(&controller.BlobDepotDeleteQueue)
                , PDiskKinds(&controller.PDiskKinds)
                , PDiskKindNames(&controller.PDiskKindNames)
                , BackupPileS3Settings(&controller.BackupPileS3Settings)
                , PDisks(controller.PDisks)
                , DrivesSerials(controller.DrivesSerials)
                , Nodes(&controller.Nodes)
                , VSlots(controller.VSlots)
                , Groups(controller.GroupMap)
                , IndexGroupSpeciesToGroup(&controller.IndexGroupSpeciesToGroup)
                , NextGroupId(&controller.NextGroupID)
                , NextVirtualGroupId(&controller.NextVirtualGroupId)
                , NextStoragePoolId(&controller.NextStoragePoolId)
                , HostRecords(hostRecords)
                , Timestamp(timestamp)
                , Mono(mono)
                , DonorMode(controller.DonorMode)
                , DefaultMaxSlots(controller.DefaultMaxSlots)
                , StaticVSlots(storageConfig && storageConfig->HasBlobStorageConfig() ? NewStaticVSlots : controller.StaticVSlots)
                , StaticPDisks(storageConfig && storageConfig->HasBlobStorageConfig() ? NewStaticPDisks : controller.StaticPDisks)
                , StaticGroups(storageConfig && storageConfig->HasBlobStorageConfig() ? NewStaticGroups : controller.StaticGroups)
                , SerialManagementStage(&controller.SerialManagementStage)
                , StoragePoolStat(*controller.StoragePoolStat)
                , BridgeInfo(controller.BridgeInfo)
                , StorageConfig(storageConfig ? std::make_shared<const NKikimrBlobStorage::TStorageConfig>(*storageConfig) : controller.StorageConfig)
            {
                Y_ABORT_UNLESS(HostRecords);
                if (storageConfig && storageConfig->HasBlobStorageConfig()) {
                    const auto& bsConfig = storageConfig->GetBlobStorageConfig();
                    const auto& ss = bsConfig.GetServiceSet();
                    for (const auto& pdisk : ss.GetPDisks()) {
                        const TPDiskId pdiskId(pdisk.GetNodeID(), pdisk.GetPDiskID());
                        NewStaticPDisks.try_emplace(pdiskId, pdisk, controller.StaticPDisks);
                    }
                    for (const auto& vslot : ss.GetVDisks()) {
                        const auto& location = vslot.GetVDiskLocation();
                        const TPDiskId pdiskId(location.GetNodeID(), location.GetPDiskID());
                        const TVSlotId vslotId(pdiskId, location.GetVDiskSlotID());
                        NewStaticVSlots.try_emplace(vslotId, vslot, controller.StaticVSlots, Mono);
                        ++StaticPDisks.at(pdiskId).StaticSlotUsage;
                    }
                    for (const auto& group : ss.GetGroups()) {
                        const auto groupId = TGroupId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetGroupID);
                        NewStaticGroups.try_emplace(groupId, group, controller.StaticGroups);
                    }
                }
            }

            void Commit() {
                Y_ABORT_UNLESS(!Fit);

                DataCenterStates.Commit();
                HostConfigs.Commit();
                Boxes.Commit();
                StoragePools.Commit();
                StoragePoolGroups.Commit();
                BlobDepotDeleteQueue.Commit();
                PDiskKinds.Commit();
                PDiskKindNames.Commit();
                BackupPileS3Settings.Commit();
                PDisks.Commit();
                DrivesSerials.Commit();
                Nodes.Commit();
                VSlots.Commit();
                Groups.Commit();
                IndexGroupSpeciesToGroup.Commit();
                NextGroupId.Commit();
                NextVirtualGroupId.Commit();
                NextStoragePoolId.Commit();
                SerialManagementStage.Commit();

                for (auto& [hostId, updates] : HostPDiskConfigUpdates) {
                    auto& drives = Self.HostConfigs.at(hostId).Drives;
                    for (auto& [path, config] : updates) {
                        drives.at(THostConfigInfo::TDriveKey{{hostId, path}}).PDiskConfig = std::move(config);
                    }
                }
            }

            void Rollback() {
                PDisks.Rollback();
                VSlots.Rollback();
                Groups.Rollback();
            }

            bool Changed() const {
                return DataCenterStates.Changed() || HostConfigs.Changed() || Boxes.Changed() || StoragePools.Changed() ||
                    StoragePoolGroups.Changed() || BackupPileS3Settings.Changed() || BlobDepotDeleteQueue.Changed() ||
                    PDiskKinds.Changed() || PDisks.Changed() ||
                    DrivesSerials.Changed() || Nodes.Changed() || VSlots.Changed() || Groups.Changed() ||
                    IndexGroupSpeciesToGroup.Changed() || NextGroupId.Changed() || NextStoragePoolId.Changed() ||
                    SerialManagementStage.Changed() || NextVirtualGroupId.Changed() || PileOverridesToCommit.has_value();
            }

            bool NormalizeHostKey(NKikimrBlobStorage::THostKey *host) const {
                if (!host->GetNodeId()) {
                    const THostId key(host->GetFqdn(), host->GetIcPort());
                    if (const auto& nodeId = HostRecords->ResolveNodeId(key)) {
                        host->SetNodeId(*nodeId);
                        return true;
                    } else {
                        return false;
                    }
                }

                if (!host->GetFqdn() && !host->GetIcPort()) {
                    if (const auto& hostId = HostRecords->GetHostId(host->GetNodeId())) {
                        host->SetFqdn(std::get<0>(*hostId));
                        host->SetIcPort(std::get<1>(*hostId));
                        return true;
                    } else {
                        return false;
                    }
                }

                // when both fqdn:port and node id were filled, we have to ensure that they match each other
                return HostRecords->GetHostId(host->GetNodeId()) == std::make_tuple(host->GetFqdn(), host->GetIcPort());
            }

            NKikimrBlobStorage::THostKey NormalizeHostKey(const NKikimrBlobStorage::THostKey& host) const {
                NKikimrBlobStorage::THostKey res(host);
                if (!NormalizeHostKey(&res)) {
                    throw TExHostNotFound(host) << " HostKey# " << host.DebugString() << " incorrect";
                }
                return res;
            }

            void DestroyVSlot(TVSlotId vslotId, const TVSlotInfo *ensureAcceptorSlot = nullptr);
            void DeleteDestroyedVSlot(const TVSlotInfo *vslot);

            void CheckConsistency() const;

            void CheckStoragePoolName(const TString& name, bool forBackupPile) const;

            // Protect bridged parts in data quorum and the physical groups backing BlobDepot channels in any pile state.
            // Dataless includes every VDisk that may lack data after the change.
            void CheckBridgedPartDataRestorable(const TGroupInfo& group,
                const TBlobStorageGroupInfo::TGroupVDisks& dataless) const;

            ui64 ApplyConfigUpdates();

            std::optional<TPDiskId> FindStaticPDiskByLocation(ui32 nodeId, const TString& path) const {
                for (auto it = StaticPDisks.lower_bound(TPDiskId::MinForNode(nodeId)); it != StaticPDisks.end() &&
                        it->first.NodeId == nodeId; ++it) {
                    if (it->second.Path == path) {
                        return it->first;
                    }
                }
                return std::nullopt;
            }

            std::optional<TPDiskId> FindPDiskByLocation(ui32 nodeId, const TString& path) const {
                std::optional<TPDiskId> res;
                auto callback = [&](const TPDiskId& id, const TPDiskInfo& info) {
                    if (info.Path == path) {
                        res = id;
                        return false;
                    }
                    return true;
                };
                PDisks.ForEachInRange(TPDiskId::MinForNode(nodeId), TPDiskId::MaxForNode(nodeId), callback);
                return res;
            }

            void UpdateBlobDepotS3(const NKikimrBlobStorage::TUpdateBlobDepotS3& cmd);
            NKikimrBlobDepot::TS3BackendSettings GetBackupPileS3Backend(const TBridgeInfo::TPile& pile) const;
            void ReconfigureVirtualGroup(const TString& name, bool confirmRouteChange,
                const NKikimrBlobDepot::TS3BackendSettings* replacement, const NKikimrBlobStorage::TBlobDepotS3Update* update);
            void ValidateBackupPileInfrastructure(const TBridgeInfo::TPile& pile) const;

            TGroupId CreateVirtualGroup(const NKikimrBlobStorage::TAllocateVirtualGroup& cmd,
                TBoxStoragePoolId poolId, TBridgePileId pileId, std::optional<TGroupId> proxyId, ui32 groupSize);

            // delete the group along with its VDisks
            void DeleteExistingGroupWithVSlots(const TGroupInfo& group) {
                const TGroupId groupId = group.ID;
                for (const TVSlotInfo *vslot : group.VDisksInGroup) {
                    DestroyVSlot(vslot->VSlotId);
                }
                DeleteExistingGroup(groupId);
            }

            void DeleteExistingGroup(TGroupId groupId) {
                const TGroupInfo *group = Groups.Find(groupId);
                Y_ABORT_UNLESS(group);
                if (group->VirtualGroupState) { // this was a BlobDepot-based group, enqueue BlobDepot for deletion
                    // parse blob depot config to figure out whether hive was contacted; if not, skip the HiveId field
                    Y_ABORT_UNLESS(group->BlobDepotConfig);
                    NKikimrBlobDepot::TBlobDepotConfig config;
                    const bool success = config.ParseFromString(*group->BlobDepotConfig);
                    Y_ABORT_UNLESS(success);
                    if (config.GetHiveContacted()) {
                        const auto [it, inserted] = BlobDepotDeleteQueue.Unshare().try_emplace(groupId, group->HiveId,
                            config.HasTabletId() ? MakeMaybe(config.GetTabletId()) : Nothing());
                        Y_ABORT_UNLESS(inserted);
                    }
                }

                // unbind group from its storage pool; bridge pile groups are not counted in NumGroups
                auto& storagePools = StoragePools.Unshare();
                const auto spIt = storagePools.find(group->StoragePoolId);
                Y_ABORT_UNLESS(spIt != storagePools.end());
                if (auto& numGroups = spIt->second.NumGroups; !group->IsBridgePileOnly() && numGroups) {
                    --numGroups;
                } else {
                    Y_DEBUG_ABORT_UNLESS(group->IsBridgePileOnly());
                }
                const size_t numErased = StoragePoolGroups.Unshare().erase({spIt->first, groupId});
                Y_ABORT_UNLESS(numErased == 1);

                // remove group from species index
                auto& index = IndexGroupSpeciesToGroup.Unshare();
                const auto indexIt = index.find(group->GetGroupSpecies());
                Y_ABORT_UNLESS(indexIt != index.end());
                auto& speciesGroups = indexIt->second;
                const auto groupIt = std::find(speciesGroups.begin(), speciesGroups.end(), groupId);
                Y_ABORT_UNLESS(groupIt != speciesGroups.end());
                speciesGroups.erase(groupIt);
                if (speciesGroups.empty()) {
                    index.erase(indexIt);
                }

                Groups.DeleteExistingEntry(groupId);
                GroupContentChanged.erase(groupId);
                GroupFailureModelChanged.erase(groupId);
            }

            // the bridge proxy group the part belongs to; nullptr for groups that are not parts of existing bridged ones
            const TGroupInfo *FindBridgeProxyGroup(const TGroupInfo& group) const {
                return group.IsBridgePileOnly() && group.BridgeProxyGroupId
                    ? Groups.Find(*group.BridgeProxyGroupId)
                    : nullptr;
            }

            // the parts of the bridged group, but the inline pile, which is the group itself; none for other groups
            static std::vector<TGroupId> GetBridgeParts(const TGroupInfo& group) {
                std::vector<TGroupId> parts;
                if (group.BridgeGroupInfo) {
                    NBridge::ForEachGroupPile(group.BridgeGroupInfo->GetBridgeGroupState(), [&](TBridgePileId,
                            const NKikimrBridge::TGroupState::TPile& pile) {
                        if (const auto partId = TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId);
                                partId != group.ID) {
                            parts.push_back(partId);
                        }
                    });
                }
                return parts;
            }

            // delete the group along with its VDisks and, for a bridge proxy group, along with its parts, which nothing
            // else refers to then; every deleted group is removed from the set of the ones to process
            void DeleteGroupWithBridgeParts(const TGroupInfo& group, THashSet<TGroupId>& pending) {
                for (const TGroupId partId : GetBridgeParts(group)) {
                    // group entries are held by pointers, so deleting other groups keeps `group` valid
                    if (const TGroupInfo *part = Groups.Find(partId)) {
                        DeleteExistingGroupWithVSlots(*part);
                        pending.erase(partId);
                    }
                }
                pending.erase(group.ID);
                DeleteExistingGroupWithVSlots(group);
            }

            // delete the listed groups along with the parts of the bridged ones; a part can't go without its bridge proxy
            // group, as the proxy group would refer to a group that doesn't exist; the callbacks throw the errors of the
            // command for a missing group and for such a part
            template<typename TNotFound, typename TPartAlone>
            void DeleteGroupsWithBridgeParts(const std::vector<TGroupId>& groups, TNotFound&& notFound,
                    TPartAlone&& partAlone) {
                THashSet<TGroupId> pending(groups.begin(), groups.end());
                for (const TGroupId groupId : groups) {
                    if (!pending.contains(groupId)) {
                        continue; // deleted along with its bridge proxy group, or listed twice
                    } else if (const TGroupInfo *group = Groups.Find(groupId); !group) {
                        notFound(groupId);
                    } else if (const TGroupInfo *proxy = FindBridgeProxyGroup(*group);
                            proxy && !pending.contains(proxy->ID)) { // an existing proxy group is pending when listed
                        partAlone(groupId, proxy->ID);
                    } else {
                        DeleteGroupWithBridgeParts(*group, pending);
                    }
                }
            }

        private:
            template<typename TCommand, typename TKey, typename TValue>
            static ui64 CheckGeneration(const TCommand &cmd, const TMap<TKey, TValue> &map, const TKey &id) {
                const ui64 cmdGen = cmd.GetItemConfigGeneration();
                const auto it = map.find(id);
                const ui64 itemGen = it != map.end() ? it->second.Generation.GetOrElse(1) : 0;
                if (cmdGen != Max<ui64>() && cmdGen != itemGen) {
                    throw TExItemConfigGenerationMismatch(cmdGen, itemGen);
                }
                return itemGen + 1;
            }

            friend class TBlobStorageController::TTxConfigCmd;
            using TStatus = NKikimrBlobStorage::TConfigResponse::TStatus;
            void ExecuteStep(const NKikimrBlobStorage::TDefineBox& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TReadBox& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TDeleteBox& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TMergeBoxes& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TUpdateDriveStatus& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TReadDriveStatus& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TDefineHostConfig& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TReadHostConfig& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TDeleteHostConfig& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TDefinePDiskKind& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TDeletePDiskKind& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TDefineStoragePool& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TReadStoragePool& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TDeleteStoragePool& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TUpdateStoragePoolSettings& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TChangeStoragePoolBridgeMode& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TUpdateStoragePoolPDiskFilters& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TProposeStoragePools& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TReassignGroupDisk& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TMoveGroups& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TChangeGroupSizeInUnits& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TQueryBaseConfig& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TReadSettings& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TDropDonorDisk& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TAddDriveSerial& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TRemoveDriveSerial& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TForgetDriveSerial& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TMigrateToSerial& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TAllocateVirtualGroup& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TDecommitGroups& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TWipeVDisk& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TSanitizeGroup& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TCancelVirtualGroup& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TSetVDiskReadOnly& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TRestartPDisk& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TSetPDiskReadOnly& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TStopPDisk& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TGetInterfaceVersion& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TMovePDisk& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TPopulatePDisk& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TUpdateBridgeGroupInfo& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TUpdateBlobDepotS3& cmd, TStatus&) { UpdateBlobDepotS3(cmd); }
            void ExecuteStep(const NKikimrBlobStorage::TReconfigureVirtualGroup& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TRecommissionGroups& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TDefineDDiskPool& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TReadDDiskPool& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TDeleteDDiskPool& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TMoveDDisk& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TDeleteSpecificGroups& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TDefineDataCenterStates& cmd, TStatus& status);
            void ExecuteStep(const NKikimrBlobStorage::TDefineGroupState& cmd, TStatus& status);

            template<typename TCallback>
            void ForEachStoragePoolGroup(TBoxStoragePoolId storagePoolId, TCallback&& callback);

            // turn ordinary groups of the storage pool being made bridged into inline piles, and give every bridged
            // group of the pool its parts in all piles
            void MakeStoragePoolGroupsBridged(TBoxStoragePoolId storagePoolId);

            // designate the part every bridged group of the storage pool being made ordinary keeps
            void MakeStoragePoolGroupsOrdinary(TBoxStoragePoolId storagePoolId, const TString& retainPileName);
        };

    } // NBsController
} // NKikimr
