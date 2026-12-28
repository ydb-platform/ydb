#include "impl.h"
#include "config.h"
#include "group_mapper.h"
#include "group_geometry_info.h"
#include "layout_helpers.h"

namespace NKikimr {
    namespace NBsController {

        class TBlobStorageController::TGroupFitter {
            TConfigState& State;
            const ui32 AvailabilityDomainId;
            const bool IgnoreGroupSanityChecks;
            const bool IgnoreGroupFailModelChecks;
            const TGroupLayoutPolicy LayoutPolicy;
            const bool IgnoreDegradedGroupsChecks;
            const bool IgnoreVSlotQuotaCheck;
            const bool AllowUnusableDisks;
            const bool SettleOnlyOnOperationalDisks;
            bool IsSelfHealReasonDecommit;
            THashSet<TPDiskId> RequiredPDisks;
            const bool DDisk;
            std::deque<ui64> ExpectedSlotSize;
            const ui32 PDiskSpaceMarginPromille;
            TGroupGeometryInfo Geometry;
            const TBoxStoragePoolId StoragePoolId;
            TStoragePoolInfo StoragePool;
            std::set<TBridgePileId>& ValidatedBackupPiles;
            TBridgePileId CurrentPileId;
            std::map<TBridgePileId, std::unique_ptr<TGroupMapper>> Mappers;
            TGroupMapper *Mapper = nullptr;
            NKikimrBlobStorage::TConfigResponse::TStatus& Status;
            TVSlotReadyTimestampQ& VSlotReadyTimestampQ;

        public:
            TGroupFitter(TConfigState& state, ui32 availabilityDomainId, const NKikimrBlobStorage::TConfigRequest& cmd,
                    std::deque<ui64>& expectedSlotSize, const TVector<TGroupId>& groupsToProcess,
                    ui32 pdiskSpaceMarginPromille,
                    const TBoxStoragePoolId& storagePoolId, const TStoragePoolInfo& storagePool,
                    NKikimrBlobStorage::TConfigResponse::TStatus& status, TVSlotReadyTimestampQ& vslotReadyTimestampQ,
                    bool requireCorrectLayout, std::set<TBridgePileId>& validatedBackupPiles)
                : State(state)
                , AvailabilityDomainId(availabilityDomainId)
                , IgnoreGroupSanityChecks(cmd.GetIgnoreGroupSanityChecks())
                , IgnoreGroupFailModelChecks(cmd.GetIgnoreGroupFailModelChecks())
                , LayoutPolicy(TGroupLayoutPolicy::FromFlags(cmd.GetIgnoreGroupLayoutChecks(), requireCorrectLayout))
                , IgnoreDegradedGroupsChecks(cmd.GetIgnoreDegradedGroupsChecks())
                , IgnoreVSlotQuotaCheck(cmd.GetIgnoreVSlotQuotaCheck())
                , AllowUnusableDisks(cmd.GetAllowUnusableDisks())
                , SettleOnlyOnOperationalDisks(cmd.GetSettleOnlyOnOperationalDisks())
                , IsSelfHealReasonDecommit(cmd.GetIsSelfHealReasonDecommit())
                , DDisk(storagePool.DDisk)
                , ExpectedSlotSize(expectedSlotSize)
                , PDiskSpaceMarginPromille(pdiskSpaceMarginPromille)
                , Geometry(TGroupGeometryInfo::FromStoragePool(TBlobStorageGroupType(storagePool.ErasureSpecies), storagePool))
                , StoragePoolId(storagePoolId)
                , StoragePool(storagePool)
                , ValidatedBackupPiles(validatedBackupPiles)
                , Status(status)
                , VSlotReadyTimestampQ(vslotReadyTimestampQ)
            {
                if (AllowUnusableDisks) {
                    for (const TGroupId groupId : groupsToProcess) {
                        if (const TGroupInfo *group = State.Groups.Find(groupId)) {
                            for (const TVSlotInfo *vslot : group->VDisksInGroup) {
                                RequiredPDisks.insert(vslot->VSlotId.ComprisingPDiskId());
                                if (const auto it = State.ExplicitReconfigureMap.find(vslot->VSlotId);
                                    it != State.ExplicitReconfigureMap.end() && it->second != TPDiskId()) {
                                    RequiredPDisks.insert(it->second);
                                }
                            }
                        }
                    }
                }
            }

            void SelectPile(TBridgePileId pileId) {
                if (CurrentPileId != pileId) {
                    CurrentPileId = pileId;
                    StoragePool = State.GetStoragePoolForPile(StoragePoolId, pileId);
                    Geometry = TGroupGeometryInfo::FromStoragePool(TBlobStorageGroupType(StoragePool.ErasureSpecies), StoragePool);
                    const auto it = Mappers.find(pileId);
                    Mapper = it == Mappers.end() ? nullptr : it->second.get();
                }
            }

            bool CanAllocatePart(const TBridgeInfo::TPile& pile) const {
                // Add-pile allocates missing parts itself using the resources checked by its dry run.
                return pile.State != NKikimrBridge::TClusterState::INACTIVE &&
                    !State.Self.IsBridgePileBeingRemoved(pile.BridgePileId) && !State.Self.IsBridgePileAwaitingParts(pile.BridgePileId);
            }

            bool CanAllocatePhysicalPart(TBridgePileId pileId) const {
                const auto& pile = *State.BridgeInfo->GetPile(pileId);
                return pile.Type != NKikimrBridge::BACKUP && CanAllocatePart(pile);
            }

            void CheckReserve(ui32 total, ui32 min, ui32 part) {
                auto check = [&](TBridgePileId pileId) {
                    SelectPile(pileId);
                    ui32 numGroups = total;
                    for (ui64 reserve = 0; reserve < min || (reserve - min) * 1000000 / Max<ui64>(1, numGroups) < part;
                            ++reserve, ++numGroups) {
                        TGroupMapper::TGroupDefinition group;
                        try {
                            AllocateNewGroup(TGroupId::Zero(), group, 1u, 0, pileId);
                        } catch (const TExFitGroupError&) {
                            throw TExError() << "group reserve constraint hit";
                        }
                    }
                };
                if (StoragePool.BridgeMode && State.BridgeInfo) {
                    State.BridgeInfo->ForEachPile([&](TBridgePileId pileId) {
                        if (CanAllocatePhysicalPart(pileId)) {
                            check(pileId);
                        }
                    });
                } else {
                    check({});
                }
            }

            TGroupId AllocateGroupId() {
                TGroupId groupId;
                for (;;) {
                    // obtain group local id
                    auto& nextGroupId = State.NextGroupId.Unshare();
                    const ui32 groupLocalId = nextGroupId.GetRawId() ? TGroupID(nextGroupId).GroupLocalID() : 0;

                    // create new full group id
                    TGroupID fullGroupId(EGroupConfigurationType::Dynamic, AvailabilityDomainId, groupLocalId);
                    TGroupID nextFullGroupId = fullGroupId;
                    ++nextFullGroupId;

                    // write down NextGroupId
                    nextGroupId = TGroupId::FromValue(nextFullGroupId.GetRaw());

                    // exit if there is no collision
                    groupId = TGroupId::FromValue(fullGroupId.GetRaw());
                    if (!State.Groups.Find(groupId)) {
                        break;
                    }
                }

                return groupId;
            }

            // The pile new bridged groups are inline piles in: the implicit one, which is the original pile of the cluster
            // converted from ordinary one. Such group keeps the id of its physical group in this pile whatever piles are
            // added and removed later, like the groups converted along with the cluster do, so it can become ordinary
            // one again when the original pile is the only one left. Groups of the cluster bridged from the very
            // beginning with several piles have no implicit pile, and get separate bridge proxy groups.
            TBridgePileId GetInlinePileIdForNewGroup() const {
                const auto pileId = NBridge::GetImplicitPileId(State.BridgeInfo.get());
                return pileId && CanAllocatePhysicalPart(pileId) ? pileId : TBridgePileId();
            }

            void CreateGroup() {
                if (!StoragePool.BridgeMode) {
                    CreateGroup(TBridgePileId(), std::nullopt); // regular single group
                } else if (const TBridgePileId inlinePileId = GetInlinePileIdForNewGroup()) {
                    CreateInlinePileGroup(inlinePileId);
                } else {
                    const TGroupId mainGroupId = AllocateGroupId();

                    TGroupInfo *groupInfo = State.Groups.ConstructInplaceNewEntry(
                        mainGroupId,
                        mainGroupId, /* id */
                        1, /* generation */
                        0, /* owner */
                        TBlobStorageGroupType::ErasureNone, /* erasureSpecies */
                        0, /* desiredPDiskCategory */
                        NKikimrBlobStorage::TVDiskKind::Default, /* desiredVDiskCategory */
                        0, /* encryptionMode */
                        0, /* lifeCyclePhase */
                        TString(), /* mainKeyId */
                        TString(), /* encryptedGroupKey */
                        mainGroupId.GetRawId(), /* groupKeyNonce */
                        0, /* mainKeyVersion */
                        false, /* down */
                        false, /* seenOperational */
                        0, /* groupSizeInUnits */
                        TBridgePileId(), /* bridgePileId */
                        StoragePoolId, /* storagePoolId */
                        0, /* numFailRealms */
                        0, /* numFailDomainsPerFailRealm */
                        0, /* numVDisksPerFailDomain */
                        false); /* ddisk */

                    // bind group to storage pool
                    State.StoragePoolGroups.Unshare().emplace(StoragePoolId, mainGroupId);

                    const TGroupSpecies species = groupInfo->GetGroupSpecies();
                    auto& index = State.IndexGroupSpeciesToGroup.Unshare();
                    index[species].push_back(mainGroupId);

                    // bridge proxy group without VDisks of its own, all of its parts are separate groups
                    FillNewBridgeGroupParts(mainGroupId, groupInfo->BridgeGroupInfo.emplace().MutableBridgeGroupState(),
                        TBridgePileId());
                }
            }

            // new bridged group is the physical group in the designated pile, serving as its own bridge proxy group, with
            // separate parts in other piles; it is created this way at once, never being an ordinary group
            void CreateInlinePileGroup(TBridgePileId inlinePileId) {
                const TGroupId mainGroupId = CreateGroup(inlinePileId, std::nullopt);
                TGroupInfo *groupInfo = State.Groups.FindForUpdate(mainGroupId);
                Y_ABORT_UNLESS(groupInfo);
                groupInfo->BridgeProxyGroupId = mainGroupId;
                Y_ABORT_UNLESS(groupInfo->IsInlinePile() && groupInfo->BridgePileId == inlinePileId);
                FillNewBridgeGroupParts(mainGroupId, groupInfo->BridgeGroupInfo.emplace().MutableBridgeGroupState(),
                    inlinePileId);
            }

            // fill in the state of new bridged group, creating its parts in every pile having resources; the part in the
            // pile of the inline pile group (if set) is the group itself, which has its VDisks already
            void FillNewBridgeGroupParts(TGroupId mainGroupId, NKikimrBridge::TGroupState *mainGroupState,
                    TBridgePileId inlinePileId) {
                const auto& bridgeInfo = State.BridgeInfo;
                Y_ABORT_UNLESS(bridgeInfo);
                if (State.StorageConfig) {
                    // New groups bypass GroupContentChanged, but their initial SYNCED parts already depend on
                    // this cluster state: a proxy with an older view must not acknowledge writes skipping a part.
                    mainGroupState->SetClusterStateGeneration(State.StorageConfig->GetClusterState().GetGeneration());
                }
                bridgeInfo->ForEachPile([&](TBridgePileId bridgePileId) {
                    NKikimrBridge::TGroupState::TPile *pile = mainGroupState->AddPile();
                    if (bridgePileId != inlinePileId && !CanAllocatePart(*bridgeInfo->GetPile(bridgePileId))) {
                        pile->SetAbsent(true);
                        return;
                    }
                    const TGroupId groupId = bridgePileId == inlinePileId
                        ? mainGroupId
                        : CreateGroup(bridgePileId, mainGroupId);
                    groupId.CopyToProto(pile, &NKikimrBridge::TGroupState::TPile::SetGroupId);
                    pile->SetGroupGeneration(1); // the same as the one of the group, the inline pile one included
                    // the part belongs to the current sync of the pile, if there is one going
                    if (const auto *pss = State.Self.FindPileSyncState(bridgePileId)) {
                        pile->SetBecameUnsyncedGeneration(pss->GetBecameUnsyncedGeneration());
                    }
                    if (NBridge::PileStateTraits(bridgeInfo->GetPile(bridgePileId)->State).RequiresDataQuorum) {
                        pile->SetStage(NKikimrBridge::TGroupState::SYNCED); // gets every write from the very beginning
                    } else {
                        // writes skip the pile, so its part is to be synced when the pile gets back
                        State.Callbacks.push_back([&self = State.Self, mainGroupId, groupId] {
                            const auto [it, inserted] = self.TargetGroupToSyncerState.try_emplace(groupId,
                                mainGroupId, groupId);
                            if (inserted) {
                                self.EnqueueSyncer(it->second);
                            }
                        });
                    }
                });
                while (mainGroupState->PileSize() && mainGroupState->GetPile(mainGroupState->PileSize() - 1).GetAbsent()) {
                    mainGroupState->MutablePile()->RemoveLast(); // absent piles at the end are not stored
                }
            }

            // create the part of existing bridged group in the pile it has no part in yet; the part is unsynced
            TGroupId AddPileToGroup(TGroupId proxyGroupId, TBridgePileId bridgePileId, ui64 becameUnsyncedGeneration) {
                const TGroupInfo *proxyGroup = State.Groups.Find(proxyGroupId);
                Y_ABORT_UNLESS(proxyGroup && proxyGroup->BridgeGroupInfo);
                std::optional<ui32> groupSizeInUnits; // the same as other parts of the group have
                NBridge::FindGroupPile(proxyGroup->BridgeGroupInfo->GetBridgeGroupState(), [&](TBridgePileId,
                        const NKikimrBridge::TGroupState::TPile& pile) {
                    const TGroupInfo *group = State.Groups.Find(TGroupId::FromProto(&pile,
                        &NKikimrBridge::TGroupState::TPile::GetGroupId));
                    if (group) {
                        groupSizeInUnits = group->GroupSizeInUnits;
                    }
                    return group != nullptr;
                });

                const TGroupId groupId = CreateGroup(bridgePileId, proxyGroupId, groupSizeInUnits);

                TGroupInfo *mutableProxyGroup = State.Groups.FindForUpdate(proxyGroupId);
                auto *state = mutableProxyGroup->BridgeGroupInfo->MutableBridgeGroupState();
                if (const auto authorityPileId = NBridge::GetAuthorityPileId(*state); authorityPileId &&
                        !state->GetAuthorityPileId()) {
                    // the only part of the group remains the one the group relies on until the new part is synced
                    authorityPileId.CopyToProto(state, &NKikimrBridge::TGroupState::SetAuthorityPileId);
                }
                auto *pile = NBridge::AddGroupPile(state, bridgePileId);
                groupId.CopyToProto(pile, &NKikimrBridge::TGroupState::TPile::SetGroupId);
                pile->SetGroupGeneration(1); // gets adjusted along with generation bump on commit
                pile->SetBecameUnsyncedGeneration(becameUnsyncedGeneration);
                State.GroupContentChanged.insert(proxyGroupId);
                return groupId;
            }

            TGroupId CreateGroup(TBridgePileId bridgePileId, std::optional<TGroupId> bridgeProxyGroupId,
                    std::optional<ui32> groupSizeInUnitsOverride = std::nullopt) {
                if (bridgeProxyGroupId) {
                    const auto *pile = State.BridgeInfo->GetPile(bridgePileId);
                    if (pile->Type == NKikimrBridge::BACKUP) {
                        if (ValidatedBackupPiles.insert(bridgePileId).second) {
                            State.ValidateBackupPileInfrastructure(*pile);
                        }
                        NKikimrBlobStorage::TAllocateVirtualGroup cmd;
                        cmd.SetHiveId(AppData()->DomainsInfo->GetHive());
                        cmd.MutableChannelProfiles()->CopyFrom(pile->Backup.GetChannelProfiles());
                        *cmd.MutableS3BackendSettings() = State.GetBackupPileS3Backend(*pile);
                        return State.CreateVirtualGroup(cmd, StoragePoolId, bridgePileId, bridgeProxyGroupId,
                            groupSizeInUnitsOverride.value_or(StoragePool.DefaultGroupSizeInUnits));
                    }
                }
                SelectPile(bridgePileId);
                ////////////////////////////////////////////////////////////////////////////////////////////
                // ALLOCATE GROUP ID FOR THE NEW GROUP
                ////////////////////////////////////////////////////////////////////////////////////////////
                TGroupId groupId = AllocateGroupId();

                ////////////////////////////////////////////////////////////////////////////////////////////////
                // CREATE MORE GROUPS
                ////////////////////////////////////////////////////////////////////////////////////////////////
                TGroupMapper::TGroupDefinition group;
                i64 requiredSpace = Min<i64>();
                if (!ExpectedSlotSize.empty()) {
                    requiredSpace = ExpectedSlotSize.front();
                    ExpectedSlotSize.pop_front();
                }
                ui32 groupSizeInUnits = groupSizeInUnitsOverride.value_or(StoragePool.DefaultGroupSizeInUnits);
                AllocateNewGroup(groupId, group, groupSizeInUnits, requiredSpace, bridgePileId);

                // scan all comprising PDisks for PDiskCategory
                TMaybe<TPDiskCategory> desiredPDiskCategory;

                for (const auto& realm : group) {
                    for (const auto& domain : realm) {
                        for (const TPDiskId& disk : domain) {
                            if (const TPDiskInfo *pdisk = State.PDisks.Find(disk); pdisk && !State.PDisksToRemove.find(disk)) {
                                if (requiredSpace != Min<i64>() && !pdisk->SlotSpaceEnforced(State.Self)) {
                                    Mapper->AdjustSpaceAvailable(disk, -requiredSpace);
                                }
                                if (!desiredPDiskCategory) {
                                    desiredPDiskCategory = pdisk->Kind;
                                } else if (*desiredPDiskCategory != pdisk->Kind) {
                                    desiredPDiskCategory = 0;
                                }
                            } else {
                                throw TExFitGroupError() << "can't find PDisk# " << disk;
                            }
                        }
                    }
                }

                // create group info
                const ui64 MainKeyVersion = 0;
                ui32 lifeCyclePhase = 0;
                TString mainKeyId = "";
                TString encryptedGroupKey = "";
                ui64 groupKeyNonce = groupId.GetRawId(); // For the first time use groupId, then use low 32 bits of the
                                              // NextGroupKeyNonce to produce high 32 bits of the groupKeyNonce.

                TGroupInfo *groupInfo = State.Groups.ConstructInplaceNewEntry(groupId, groupId, 1,
                    0, Geometry.GetErasure(), desiredPDiskCategory.GetOrElse(0), StoragePool.VDiskKind,
                    StoragePool.EncryptionMode.GetOrElse(0), lifeCyclePhase, mainKeyId, encryptedGroupKey,
                    groupKeyNonce, MainKeyVersion, false, false, groupSizeInUnits, bridgePileId, StoragePoolId,
                    Geometry.GetNumFailRealms(), Geometry.GetNumFailDomainsPerFailRealm(), Geometry.GetNumVDisksPerFailDomain(),
                    DDisk);

                groupInfo->BridgeProxyGroupId = bridgeProxyGroupId;

                // bind group to storage pool
                State.StoragePoolGroups.Unshare().emplace(StoragePoolId, groupId);

                const TGroupSpecies species = groupInfo->GetGroupSpecies();
                auto& index = State.IndexGroupSpeciesToGroup.Unshare();
                index[species].push_back(groupId);

                // create VSlots
                CreateVSlotsForGroup(groupInfo, group, {});

                return groupId;
            }

            void FitExistingGroup(TGroupId groupId, bool allocate) {
                const TGroupInfo *groupInfo = State.Groups.Find(groupId);
                if (!groupInfo) {
                    throw TExFitGroupError() << "GroupId# " << groupId << " not found";
                }

                SelectPile(groupInfo->BridgePileId);
                if (!groupInfo->VDisksInGroup.empty() && !Geometry.MatchesGroup(*groupInfo)) {
                    throw TExFitGroupError() << "can't change erasure or topology of existing GroupId# " << groupId;
                }

                if (allocate) {
                    TGroupInfo *groupInfo = State.Groups.FindForUpdate(groupId);
                    Y_ABORT_UNLESS(groupInfo);
                    if (groupInfo->VDisksInGroup || StoragePool.BridgeMode || DDisk ||
                            Geometry.GetErasure() != groupInfo->ErasureSpecies) {
                        throw TExFitGroupError() << "incompatible storage pool for recommission of GroupId# " << groupId;
                    }
                    groupInfo->Topology = Geometry.CreateTopology();
                    groupInfo->Topology->FinalizeConstruction();
                    groupInfo->VDisksInGroup.resize(groupInfo->Topology->GetTotalVDisksNum());

                    // PDisk identifies the owner without its group generation. An old slay must never hit a new VDisk.
                    TGroupMapper::TForbiddenPDisks forbidden;
                    for (const TVSlotId& id : groupInfo->VSlotsBeingDeleted) {
                        forbidden.insert(id.ComprisingPDiskId());
                    }
                    // Reverse ScaleGroupResource, rounding up. The mapper also enforces its configured space margin.
                    const auto type = Geometry.GetType();
                    const auto bytes = static_cast<unsigned __int128>(State.Fit.GroupsToAllocate.at(groupId)) * type.TotalPartCount();
                    const ui64 divisor = groupInfo->VDisksInGroup.size() * type.DataParts();
                    const auto space = (bytes + divisor - 1) / divisor;
                    if (space > Max<i64>()) {
                        throw TExFitGroupError() << "recommission data size exceeds VDisk capacity";
                    }
                    TGroupMapper::TGroupDefinition group;
                    AllocateNewGroup(groupId, group, groupInfo->GroupSizeInUnits, static_cast<i64>(space),
                        groupInfo->BridgePileId, std::move(forbidden));
                    CreateVSlotsForGroup(groupInfo, group, {});
                    return;
                }

                const bool layoutRepairRequested = State.SanitizingRequests.contains(groupId);
                if (layoutRepairRequested && groupInfo->VDisksInGroup.empty()) {
                    throw TExFitGroupError() << "Group has no VDisks to sanitize";
                }

                auto reassignment = PrepareGroupReassignment(*groupInfo);
                if (!reassignment.ReplacedSlots.empty()) {
                    CheckBridgedPartReassignment(*groupInfo, reassignment); // before looking for the place for it
                }
                if (layoutRepairRequested) {
                    if (TBlobStorageGroupInfo::OneStepFromDegradedOrWorse(reassignment.NonOperationalVDisks)) {
                        throw TExFitGroupError() << "Sanitizing requst was blocked, group is one step from DEGRADED or worse";
                    }
                }

                if (!reassignment.ReplacedSlots.empty() || layoutRepairRequested) {
                    TGroupInfo *mutableGroup = State.Groups.FindForUpdate(groupId);
                    auto placement = AllocateGroupPlacement(*mutableGroup, reassignment, layoutRepairRequested);
                    ApplyGroupReassignment(mutableGroup, reassignment, placement);
                }
                State.CheckConsistency();
            }

        private:
            struct TGroupReassignment {
                TVector<TGroupMapper::TVDiskPlacement> Disks;
                TMap<TVDiskIdShort, TVSlotId> ReplacedSlots;
                TBlobStorageGroupInfo::TGroupVDisks NonOperationalVDisks;

                explicit TGroupReassignment(const TBlobStorageGroupInfo::TTopology *topology)
                    : NonOperationalVDisks(topology)
                {}
            };

            struct TGroupPlacement {
                TGroupMapper::TGroupDefinition Group;
                i64 RequiredSpace = Min<i64>();
                bool AccountSpace = false;
            };

            TGroupReassignment PrepareGroupReassignment(const TGroupInfo& groupInfo) const {
                TGroupReassignment result(groupInfo.Topology.get());
                for (const TVSlotInfo *vslot : groupInfo.VDisksInGroup) {
                    if (!vslot->IsOperational()) {
                        result.NonOperationalVDisks |= {groupInfo.Topology.get(), vslot->GetShortVDiskId()};
                    }

                    const auto it = State.ExplicitReconfigureMap.find(vslot->VSlotId);
                    bool replace = it != State.ExplicitReconfigureMap.end();
                    const TPDiskId targetPDiskId = replace ? it->second : TPDiskId();
                    if (!replace) {
                        switch (vslot->PDisk->Status) {
                            case NKikimrBlobStorage::EDriveStatus::ACTIVE:
                            case NKikimrBlobStorage::EDriveStatus::INACTIVE:
                            case NKikimrBlobStorage::EDriveStatus::FAULTY:
                            case NKikimrBlobStorage::EDriveStatus::TO_BE_REMOVED:
                                break;
                            case NKikimrBlobStorage::EDriveStatus::BROKEN:
                                replace = true;
                                break;
                            default:
                                Y_ABORT("unexpected drive status");
                        }
                    }

                    auto& disk = result.Disks.emplace_back();
                    disk.VDiskId = vslot->GetShortVDiskId();
                    disk.PDiskId = vslot->VSlotId.ComprisingPDiskId();
                    if (vslot->Metrics.HasAllocatedSize()) {
                        disk.AllocatedSize = static_cast<i64>(vslot->Metrics.GetAllocatedSize());
                    }
                    if (!replace) {
                        continue;
                    }

                    if (targetPDiskId == TPDiskId()) {
                        disk.Reassignment = TGroupMapper::TReplaceVDisk{
                            .RequireSameNode = !State.TargetLocationMigration && State.Self.UseSelfHealLocalPolicy
                                               && it != State.ExplicitReconfigureMap.end(),
                        };
                    } else if (IgnoreGroupSanityChecks) {
                        if (const auto* owner = StoragePool.GetBackupPile(State.BridgeInfo.get());
                                owner && owner != State.BridgeInfo->GetPileForNode(targetPDiskId.NodeId)) {
                            throw TExFitGroupError() << "cannot force a backup infrastructure VDisk outside its pile";
                        }
                        disk.Reassignment = TGroupMapper::TForceVDiskOnPDisk{targetPDiskId};
                    } else {
                        disk.Reassignment = TGroupMapper::TReplaceVDiskOnPDisk{targetPDiskId};
                    }
                    result.ReplacedSlots.emplace(disk.VDiskId, vslot->VSlotId);
                }
                return result;
            }

            TGroupMapper::TForbiddenPDisks CollectForbiddenPDisks(const TGroupInfo& groupInfo,
                                                                  const TGroupMapper::TGroupDefinition& group) const {
                auto needsPlacement = [&](TVDiskIdShort id) {
                    return group[id.FailRealm][id.FailDomain][id.VDisk] == TPDiskId();
                };
                TGroupMapper::TForbiddenPDisks forbidden;
                for (const TVSlotInfo *vslot : groupInfo.VDisksInGroup) {
                    if (needsPlacement(vslot->GetShortVDiskId())) {
                        for (const TVSlotId& donor : vslot->Donors) {
                            forbidden.insert(donor.ComprisingPDiskId());
                        }
                    }
                }
                for (const TVSlotId& id : groupInfo.VSlotsBeingDeleted) {
                    // A previous physical layout may have had a different geometry.
                    const auto disk = State.VSlots.Find(id)->GetShortVDiskId();
                    if (disk.FailRealm >= group.size() || disk.FailDomain >= group[disk.FailRealm].size() ||
                            disk.VDisk >= group[disk.FailRealm][disk.FailDomain].size() || needsPlacement(disk)) {
                        forbidden.insert(id.ComprisingPDiskId());
                    }
                }
                return forbidden;
            }

            TGroupPlacement AllocateGroupPlacement(const TGroupInfo& groupInfo, TGroupReassignment& reassignment,
                                                   bool layoutRepairRequested) {
                TGroupPlacement placement;
                auto& group = placement.Group;
                Geometry.ResizeGroup(group);
                NLayoutChecker::TDomainMapper domainMapper;
                std::unordered_map<TPDiskId, NLayoutChecker::TPDiskLayoutPosition> pdiskLocations;
                for (const TVSlotInfo *vslot : groupInfo.VDisksInGroup) {
                    const TPDiskId pdiskId = vslot->VSlotId.ComprisingPDiskId();
                    group[vslot->RingIdx][vslot->FailDomainIdx][vslot->VDiskIdx] = pdiskId;
                    pdiskLocations[pdiskId] = NLayoutChecker::TPDiskLayoutPosition(
                        domainMapper, State.HostRecords->GetLocation(pdiskId.NodeId), vslot->PDisk->DiskScope, pdiskId, Geometry);
                }
                TString errorReason;
                const bool layoutIsValid = CheckLayoutByGroupDefinition(group, pdiskLocations, Geometry,
                                                                        State.Self.AllowMultipleRealmsOccupation, errorReason);
                for (const auto& disk : reassignment.Disks) {
                    auto& pdiskId = group[disk.VDiskId.FailRealm][disk.VDiskId.FailDomain][disk.VDiskId.VDisk];
                    if (const auto *force = std::get_if<TGroupMapper::TForceVDiskOnPDisk>(&disk.Reassignment)) {
                        pdiskId = force->PDiskId;
                    } else if (!std::holds_alternative<TGroupMapper::TKeepVDisk>(disk.Reassignment)) {
                        pdiskId = TPDiskId();
                    }
                }

                bool hasMissingSlots = false;
                TGroupMapper::Traverse(group, [&](TVDiskIdShort, TPDiskId pdiskId) {
                    hasMissingSlots |= pdiskId == TPDiskId();
                });
                if (!hasMissingSlots && IgnoreGroupSanityChecks) {
                    return placement;
                }

                auto forbidden = CollectForbiddenPDisks(groupInfo, group);
                if (ShouldRepairLayout(reassignment, layoutRepairRequested, layoutIsValid)) {
                    RepairGroupLayout(groupInfo, reassignment, placement, std::move(forbidden));
                } else {
                    AllocateReplacementSlots(groupInfo, reassignment, placement, std::move(forbidden));
                }
                placement.AccountSpace = !IgnoreVSlotQuotaCheck;
                return placement;
            }

            bool ShouldRepairLayout(const TGroupReassignment& reassignment, bool layoutRepairRequested,
                                    bool layoutIsValid) const {
                if (reassignment.ReplacedSlots.empty()) {
                    return layoutRepairRequested;
                }
                if (State.TargetLocationMigration || !State.Self.IsGroupLayoutSanitizerEnabled()
                    || LayoutPolicy.AllowsRelaxedPlacement() || layoutIsValid || reassignment.ReplacedSlots.size() != 1) {
                    return false;
                }

                // Layout repair chooses its own destination and cannot satisfy target constraints.
                return std::ranges::any_of(reassignment.Disks, [](const auto& disk) {
                    const auto *automatic = std::get_if<TGroupMapper::TReplaceVDisk>(&disk.Reassignment);
                    return automatic && !automatic->RequireSameNode;
                });
            }

            void RepairGroupLayout(const TGroupInfo& groupInfo, TGroupReassignment& reassignment,
                                   TGroupPlacement& placement, TGroupMapper::TForbiddenPDisks forbidden) {
                YDB_LOG_INFO_COMP(BS_CONTROLLER, "Attempt to sanitize group layout",
                    {"marker", "BSCFG01"},
                    {"groupId", groupInfo.ID});
                EnsureGroupMapper();
                placement.RequiredSpace = TGroupMapper::CalculateRequiredSpace(reassignment.Disks);
                const TVDiskIdShort replacedVDisk = Geometry.RepairGroupLayout(*Mapper, groupInfo.ID, placement.Group,
                                                                             std::move(forbidden), groupInfo.GroupSizeInUnits,
                                                                             placement.RequiredSpace,
                                                                             GetPlacementScope(groupInfo.BridgePileId));
                if (reassignment.ReplacedSlots.empty()) {
                    const TVSlotInfo *slot = groupInfo.VDisksInGroup[groupInfo.Topology->GetOrderNumber(replacedVDisk)];
                    reassignment.ReplacedSlots.emplace(replacedVDisk, slot->VSlotId);
                }
            }

            void EnsureReplacementMapper(const TGroupInfo& groupInfo, const TGroupReassignment& reassignment) {
                if (State.TargetLocationMigration) {
                    const bool evacuating = std::ranges::any_of(groupInfo.VDisksInGroup, [&](const TVSlotInfo* slot) {
                        return slot->PDisk->DecommitStatus == NKikimrBlobStorage::DECOMMIT_IMMINENT
                            && reassignment.ReplacedSlots.contains(slot->GetShortVDiskId());
                    });
                    // Destination eligibility is fixed when the mapper is populated. A failed
                    // minimal search leaves no reservations if the fallback adds an evacuation.
                    if (evacuating != IsSelfHealReasonDecommit) {
                        IsSelfHealReasonDecommit = evacuating;
                        Mappers.erase(CurrentPileId);
                        Mapper = nullptr;
                    }
                }
                EnsureGroupMapper();
            }

            TGroupMapper::TReassignmentOutcome AllocateWithRealmFallback(const TGroupInfo& groupInfo,
                    TGroupReassignment& reassignment, TGroupPlacement& placement, TGroupMapper::TReassignmentRequest request) {
                // Keep matching slots whenever possible. A failed search reserves nothing, so we can
                // retry once without the slots that pin this fail realm to its original DC.
                TGroupMapper::TReassignmentOutcome outcome = Mapper->AllocateGroupReassignment(request);
                if (outcome.Success) {
                    return outcome;
                }

                const ui32 realm = reassignment.ReplacedSlots.begin()->first.FailRealm;
                for (TGroupMapper::TVDiskPlacement& disk : request.VDisks) {
                    const TVDiskIdShort& id = disk.VDiskId;
                    if (id.FailRealm == realm && std::holds_alternative<TGroupMapper::TKeepVDisk>(disk.Reassignment)) {
                        const TVSlotInfo* slot = groupInfo.VDisksInGroup[groupInfo.Topology->GetOrderNumber(id)];
                        reassignment.ReplacedSlots.emplace(id, slot->VSlotId);
                        disk.Reassignment = TGroupMapper::TReplaceVDisk{};
                        placement.Group[realm][id.FailDomain][id.VDisk] = TPDiskId();
                    }
                }
                CheckBridgedPartReassignment(groupInfo, reassignment);
                request.ForbiddenPDisks = CollectForbiddenPDisks(groupInfo, placement.Group);
                EnsureReplacementMapper(groupInfo, reassignment);
                return Mapper->AllocateGroupReassignment(std::move(request));
            }

            void AllocateReplacementSlots(const TGroupInfo& groupInfo, TGroupReassignment& reassignment,
                                          TGroupPlacement& placement, TGroupMapper::TForbiddenPDisks forbidden) {
                TGroupMapper::TReassignmentRequest request;
                request.GroupId = groupInfo.ID.GetRawId();
                request.GroupGeneration = groupInfo.Generation;
                request.VDisks = std::move(reassignment.Disks);
                request.ForbiddenPDisks = std::move(forbidden);
                request.GroupSizeInUnits = groupInfo.GroupSizeInUnits;
                request.TryToRelocateLocallyFirst = !State.TargetLocationMigration && State.Self.TryToRelocateBrokenDisksLocallyFirst;
                request.IgnoreGroupLayoutChecks = LayoutPolicy.AllowsRelaxedPlacement();
                request.PileScope = GetPlacementScope(groupInfo.BridgePileId);

                EnsureReplacementMapper(groupInfo, reassignment);
                TGroupMapper::TReassignmentOutcome outcome;
                const ui32 slotsPerRealm = Geometry.GetNumFailDomainsPerFailRealm() * Geometry.GetNumVDisksPerFailDomain();
                if (State.TargetLocationMigration && groupInfo.ErasureSpecies == TBlobStorageGroupType::ErasureMirror3dc
                        && !reassignment.ReplacedSlots.empty() && reassignment.ReplacedSlots.size() < slotsPerRealm) {
                    outcome = AllocateWithRealmFallback(groupInfo, reassignment, placement, std::move(request));
                } else {
                    outcome = Mapper->AllocateGroupReassignment(std::move(request));
                }
                if (!outcome.Success) {
                    TExFitGroupError errorException;
                    errorException << "failed to allocate group: " << outcome.Error.ErrorMessage;
                    errorException.GroupMapperError = std::move(outcome.Error);
                    throw errorException;
                }
                placement.RequiredSpace = outcome.RequiredSpace;
                placement.Group = std::move(outcome.Group);
            }

            void CheckBridgedPartReassignment(const TGroupInfo& groupInfo, const TGroupReassignment& reassignment) const {
                // the replacing VDisk has no data of its own, even with the donor: the one being replaced may be
                // unreadable; the VDisks not ready may miss data too
                TBlobStorageGroupInfo::TGroupVDisks dataless(groupInfo.Topology.get());
                for (const TVSlotInfo *slot : groupInfo.VDisksInGroup) {
                    if (reassignment.ReplacedSlots.contains(slot->GetShortVDiskId()) || !slot->IsReady) {
                        dataless |= {groupInfo.Topology.get(), slot->GetShortVDiskId()};
                    }
                }
                State.CheckBridgedPartDataRestorable(groupInfo, dataless);
            }

            void ApplyGroupReassignment(TGroupInfo *groupInfo, const TGroupReassignment& reassignment,
                                        const TGroupPlacement& placement) {
                if (!reassignment.ReplacedSlots.empty()) {
                    CheckBridgedPartReassignment(*groupInfo, reassignment); // layout repair may have added the slot
                }

                TMap<TVDiskID, TVSlotId> preservedSlots;
                for (const TVSlotInfo *slot : groupInfo->VDisksInGroup) {
                    if (!reassignment.ReplacedSlots.contains(slot->GetShortVDiskId())) {
                        preservedSlots.emplace(slot->GetVDiskId(), slot->VSlotId);
                    }
                }
                const auto& group = placement.Group;
                if (placement.AccountSpace) {
                    for (const auto& [pos, vslotId] : reassignment.ReplacedSlots) {
                        const TPDiskId pdiskId = group[pos.FailRealm][pos.FailDomain][pos.VDisk];
                        const TPDiskInfo *pdisk = State.PDisks.Find(pdiskId);
                        if (placement.RequiredSpace != Min<i64>() && !pdisk->SlotSpaceEnforced(State.Self)) {
                            Mapper->AdjustSpaceAvailable(pdiskId, -placement.RequiredSpace);
                        }
                    }
                }

                std::vector<TVSlotId> donors;
                for (const auto& [vdiskId, vslotId] : reassignment.ReplacedSlots) {
                    const bool suppressDonorMode = State.SuppressDonorMode.contains(vslotId);
                    if (State.DonorMode && !suppressDonorMode && !State.UncommittedVSlots.count(vslotId)) {
                        donors.push_back(vslotId);
                    } else {
                        if (placement.AccountSpace) {
                            const TVSlotInfo *slot = State.VSlots.Find(vslotId);
                            Y_ABORT_UNLESS(slot);
                            if (!slot->PDisk->SlotSpaceEnforced(State.Self)) {
                                Mapper->AdjustSpaceAvailable(vslotId.ComprisingPDiskId(), slot->Metrics.GetAllocatedSize());
                            }
                        }
                        State.DestroyVSlot(vslotId);
                    }
                }

                auto newSlots = CreateVSlotsForGroup(groupInfo, group, preservedSlots);
                State.GroupContentChanged.insert(groupInfo->ID);
                State.GroupFailureModelChanged.insert(groupInfo->ID);
                if (!reassignment.ReplacedSlots.empty()) {
                    CheckGroupReassignment(*groupInfo, reassignment.NonOperationalVDisks);
                    CheckAndReportReassignment(groupInfo, reassignment.ReplacedSlots, group);
                }

                for (const TVSlotId& vslotId : donors) {
                    TVSlotInfo *mutableSlot = State.VSlots.FindForUpdate(vslotId);
                    Y_ABORT_UNLESS(mutableSlot);
                    const auto it = newSlots.find(mutableSlot->GetShortVDiskId());
                    Y_ABORT_UNLESS(it != newSlots.end());
                    mutableSlot->MakeDonorFor(it->second);
                }
            }

            void CheckGroupReassignment(const TGroupInfo& groupInfo,
                                        const TBlobStorageGroupInfo::TGroupVDisks& nonOperationalVDisks) const {
                if (!LayoutPolicy.Accepts(groupInfo.LayoutCorrect)) {
                    throw TExGroupLayoutIncorrect(groupInfo.ID.GetRawId());
                }
                if (!IgnoreGroupFailModelChecks) {
                    if (!TBlobStorageGroupInfo::CheckGeometryFailModelForGroup(nonOperationalVDisks)) {
                        throw TExMayLoseData(groupInfo.ID.GetRawId());
                    } else if (!IgnoreDegradedGroupsChecks && TBlobStorageGroupInfo::IsDegraded(nonOperationalVDisks)) {
                        throw TExMayGetDegraded(groupInfo.ID.GetRawId());
                    }
                }
            }

            void CheckReassignmentOccupancy(TPDiskId fromPDiskId, TPDiskId toPDiskId,
                                            const TPDiskInfo *fromPDisk, const TPDiskInfo *toPDisk) const {
                if (!State.Fit.OnlyToLessOccupiedPDisk || !fromPDisk || !toPDisk) {
                    return;
                }
                const size_t fromPDiskSlots = fromPDisk->VSlotsOnPDisk.size() - 1; // -1 because we are removing the slot
                const size_t toPDiskSlots = toPDisk->VSlotsOnPDisk.size();
                if (toPDiskSlots > fromPDiskSlots) {
                    throw TExReassignNotViable() << "Reassignment from PDisk# " << fromPDiskId
                                                 << " to PDisk# " << toPDiskId
                                                 << " is not allowed with OnlyToLessOccupiedPDisk=true, target PDisk will have " << toPDiskSlots
                                                 << " slot(s), while source PDisk will have " << fromPDiskSlots << " slot(s)";
                }
            }

            void CheckAndReportReassignment(const TGroupInfo *groupInfo, const TMap<TVDiskIdShort, TVSlotId>& replacedSlots,
                                            const TGroupMapper::TGroupDefinition& group) {
                for (const TVSlotInfo *slot : groupInfo->VDisksInGroup) {
                    const TVDiskIdShort pos(slot->RingIdx, slot->FailDomainIdx, slot->VDiskIdx);
                    if (const auto it = replacedSlots.find(pos); it != replacedSlots.end()) {
                        TVSlotId fromVSlotId = it->second;
                        TVSlotId toVSlotId = slot->VSlotId;

                        TPDiskId fromPDiskId = fromVSlotId.ComprisingPDiskId();
                        TPDiskId toPDiskId = toVSlotId.ComprisingPDiskId();

                        auto *fromPDisk = State.PDisks.Find(fromPDiskId);
                        auto *toPDisk = State.PDisks.Find(toPDiskId);

                        CheckReassignmentOccupancy(fromPDiskId, toPDiskId, fromPDisk, toPDisk);

                        auto *item = Status.AddReassignedItem();
                        VDiskIDFromVDiskID(TVDiskID(groupInfo->ID, groupInfo->Generation, pos), item->MutableVDiskId());

                        Serialize(item->MutableFrom(), fromVSlotId);
                        Serialize(item->MutableTo(), toVSlotId);
                        if (fromPDisk) {
                            item->SetFromFqdn(std::get<0>(fromPDisk->HostId));
                            item->SetFromPath(fromPDisk->Path);
                        }
                        if (toPDisk) {
                            item->SetToFqdn(std::get<0>(toPDisk->HostId));
                            item->SetToPath(toPDisk->Path);
                        }
                    }
                }

                auto makeReplacements = [&] {
                    TStringBuilder s;
                    s << "[";
                    bool first = true;
                    for (const auto& kv : replacedSlots) {
                        s << (std::exchange(first, false) ? "" : " ")
                          << "{" << kv.first << " from# " << kv.second << " to# "
                          << group[kv.first.FailRealm][kv.first.FailDomain][kv.first.VDisk] << "}";
                    }
                    return static_cast<TString>(s << "]");
                };
                YDB_LOG_INFO_COMP(BS_CONTROLLER_AUDIT, "ReconfigGroup",
                    {"marker", "BSCA04"},
                    {"uniqueId", State.UniqueId},
                    {"groupId", groupInfo->ID},
                    {"groupGeneration", groupInfo->Generation},
                    {"replacements", makeReplacements()});
            }

            void EnsureGroupMapper() {
                if (!Mapper) {
                    auto mapper = std::make_unique<TGroupMapper>(Geometry, TGroupMapper::TOptions{
                        .Randomize = StoragePool.RandomizeGroupMapping,
                        .PreferLessOccupiedRack = State.Fit.PreferLessOccupiedRack,
                        .WithAttentionToReplication = State.Fit.WithAttentionToReplication,
                        .IgnoreVSlotQuotaCheck = IgnoreVSlotQuotaCheck,
                        .SettleOnlyOnOperationalDisks = SettleOnlyOnOperationalDisks,
                        .IsSelfHealReasonDecommit = IsSelfHealReasonDecommit,
                        .SpaceColorBorder = State.Self.PDiskSpaceColorBorder,
                        .SpaceMarginPromille = PDiskSpaceMarginPromille,
                    });
                    Mapper = mapper.get();
                    Mappers.emplace(CurrentPileId, std::move(mapper));
                    PopulateGroupMapper();
                }
            }

            bool UsesCrossPilePlacement() const {
                // Activation requires completed BSC conversion. Until then legacy ordinary pools
                // must remain confined to the implicit pile.
                return !StoragePool.BridgeMode && !StoragePool.BackupPileName && !DDisk && State.Self.StorageConfig
                    && State.Self.StorageConfig->GetClusterStateDetails().GetNonUniformStorageEnabled();
            }

            TGroupMapper::TPileScope GetPlacementScope(TBridgePileId groupPileId) const {
                if (const auto* pile = StoragePool.GetBackupPile(State.BridgeInfo.get())) {
                    return pile->BridgePileId;
                }
                if (UsesCrossPilePlacement() && !groupPileId) {
                    return TGroupMapper::TPileScope::AcrossPiles();
                }
                // the part of bridged group stays in its pile, even when the group is being made ordinary one
                return NBridge::GetPlacementPileId(groupPileId, State.BridgeInfo.get());
            }

            void AllocateNewGroup(TGroupId groupId, TGroupMapper::TGroupDefinition& group, ui32 groupSizeInUnits,
                                  i64 requiredSpace, TBridgePileId bridgePileId, TGroupMapper::TForbiddenPDisks forbidden = {}) {
                EnsureGroupMapper();
                TGroupMapper::TGroupConstraintsDefinition constraints;
                Geometry.AllocateGroup(*Mapper, groupId, group, constraints, {}, std::move(forbidden), groupSizeInUnits, requiredSpace,
                    GetPlacementScope(bridgePileId));
            }

            void PopulateGroupMapper() {
                const TBoxId boxId = std::get<0>(StoragePoolId);
                TGroupMapper::TPlacementBuilder builder(*Mapper);
                THashSet<std::pair<ui32, ui32>> capturedGroups;

                if (State.Fit.WithAttentionToReplication) {
                    TPDiskSlotTracker tracker;
                    State.VSlots.ForEach([&](const TVSlotId& id, const TVSlotInfo& info) {
                        if (!info.IsBeingDeleted()
                            && info.GetStatus() == NKikimrBlobStorage::EVDiskStatus::REPLICATING) {
                            tracker.AddReplicatingVSlot(id.ComprisingPDiskId());
                        }
                    });
                    builder.SetPrecomputedReplicationTracker(std::move(tracker));
                }

                const TStoragePoolInfo::TPlacementFilters filters = StoragePool.GetPlacementFilters();
                const bool strictMirrorLayout = StoragePool.ErasureSpecies == TBlobStorageGroupType::ErasureMirror3dc
                    && !State.Self.AllowMultipleRealmsOccupation;
                State.PDisks.ForEach([&](const TPDiskId& id, const TPDiskInfo& info) {
                    bool usable = info.BoxId == boxId && !State.PDisksToRemove.contains(id)
                        && (!State.TargetLocationMigration || info.Mood == TPDiskMood::Normal);
                    if (!usable && !RequiredPDisks.contains(id)) {
                        return;
                    }
                    const TNodeLocation* location = State.HostRecords->FindLocation(id.NodeId);
                    if (!location && State.TargetLocationMigration) {
                        return;
                    }
                    Y_ABORT_UNLESS(location);
                    if (usable && !filters.Matches(info.Kind, info.SharedWithOs, info.ReadCentric, *location)) {
                        if (!RequiredPDisks.contains(id)) {
                            return;
                        }
                        usable = false;
                    }

                    if (UsesCrossPilePlacement() && State.BridgeInfo) {
                        const auto *pile = State.BridgeInfo->GetPileForNode(id.NodeId);
                        // Keep existing placements for accounting, but don't allocate into disconnected,
                        // inactive or suspended piles. Ordinary VDisks recover without bridge synchronization.
                        usable &= pile && NBridge::PileStateTraits(pile->State).AllowsConnection
                            && pile->State != NKikimrBridge::TClusterState::SUSPENDED;
                    }

                    TGroupMapper::TPDiskState pdisk;
                    pdisk.PDiskId = id;
                    pdisk.Location = *location;
                    pdisk.Usable = usable;
                    // static usage comes from the storage config of the state, which may be the one being validated
                    const auto staticIt = State.StaticPDisks.find(id);
                    const ui32 staticSlotUsage = staticIt != State.StaticPDisks.end() ? staticIt->second.StaticSlotUsage : 0;
                    pdisk.NumActiveSlots = info.NumActiveDynamicSlots + staticSlotUsage;
                    pdisk.NumActiveUnits = staticSlotUsage; // static groups are single-unit
                    for (const auto& [_, slot] : info.VSlotsOnPDisk) {
                        if (!slot->IsBeingDeleted()) {
                            const auto* group = State.Groups.Find(slot->GroupId);
                            Y_ABORT_UNLESS(group);
                            pdisk.NumActiveUnits += Max(1u, group->GroupSizeInUnits);
                        }
                    }
                    info.ExtractInferredPDiskSettings(pdisk.ExpectedSlotCount, pdisk.SlotSizeInUnits);
                    pdisk.SlotSizeInBytes = info.GetEffectiveExpectedSlotSize();
                    pdisk.Space = TGroupMapper::CapturePDiskSpace(info.Metrics);
                    pdisk.Operational = info.Operational;
                    pdisk.DriveStatus = info.Status;
                    pdisk.MaintenanceStatus = info.MaintenanceStatus;
                    pdisk.DecommitStatus = info.DecommitStatus;
                    // Score eligible migration destinations (including DECOMMIT_REJECTED) as ordinary disks.
                    // Under strict layout checks, retained disks must also pin their realm during search.
                    pdisk.CountDecommittedDiskInLayout = State.TargetLocationMigration
                        && (strictMirrorLayout || !RequiredPDisks.contains(id));
                    if (!usable) {
                        pdisk.WhyUnusable += 'X';
                    }
                    pdisk.DiskScope = info.DiskScope;

                    if (const auto& bridgeInfo = State.BridgeInfo) {
                        if (const TBridgeInfo::TPile *pile = bridgeInfo->GetPileForNode(id.NodeId)) {
                            pdisk.BridgePileId = pile->BridgePileId;
                        } else {
                            Y_DEBUG_ABORT_S("can't find pile for NodeId# " << id.NodeId);
                        }
                    }

                    builder.AddPDisk(std::move(pdisk));

                    for (const auto& [_, item] : info.VSlotsOnPDisk) {
                        const TVSlotInfo& vslotInfo = *item;
                        if (vslotInfo.Group) {
                            const TGroupInfo& group = *vslotInfo.Group;
                            const auto groupKey = std::make_pair(group.ID.GetRawId(), group.Generation);
                            if (capturedGroups.insert(groupKey).second) {
                                i64 maxVDiskAllocatedSize = 0;
                                for (const TVSlotInfo *peer : group.VDisksInGroup) {
                                    maxVDiskAllocatedSize = Max(maxVDiskAllocatedSize,
                                                                static_cast<i64>(peer->Metrics.GetAllocatedSize()));
                                }
                                builder.AddGroup({
                                    .GroupId = group.ID.GetRawId(),
                                    .GroupGeneration = group.Generation,
                                    .GroupSizeInUnits = group.GroupSizeInUnits,
                                    .MaxVDiskAllocatedSize = maxVDiskAllocatedSize,
                                });
                            }
                        }

                        TGroupMapper::TVSlotState vslot{
                            .VSlotId = vslotInfo.VSlotId,
                            .PDiskId = vslotInfo.VSlotId.ComprisingPDiskId(),
                            .GroupId = vslotInfo.GroupId.GetRawId(),
                            .GroupGeneration = vslotInfo.GroupGeneration,
                            .VDiskId = vslotInfo.GetShortVDiskId(),
                            .CountedInNumActiveSlots = false,
                            .OccupiedByGroup = !vslotInfo.IsBeingDeleted(),
                            .Ready = vslotInfo.GetStatus() == NKikimrBlobStorage::EVDiskStatus::READY,
                            .Replicating = !vslotInfo.IsBeingDeleted()
                                           && vslotInfo.GetStatus() == NKikimrBlobStorage::EVDiskStatus::REPLICATING,
                        };
                        if (vslotInfo.Group) {
                            vslot.SpaceUsed = static_cast<i64>(vslotInfo.Metrics.GetAllocatedSize());
                        }
                        builder.AddVSlot(vslot);
                    }
                });

                builder.Finish();
            }

            std::map<TVDiskIdShort, TVSlotInfo*> CreateVSlotsForGroup(TGroupInfo *groupInfo,
                    const TGroupMapper::TGroupDefinition& group, const TMap<TVDiskID, TVSlotId>& preservedSlots) {
                std::map<TVDiskIdShort, TVSlotInfo*> res;

                // reset group contents as we are going to fill it right now
                groupInfo->ClearVDisksInGroup();

                for (ui32 failRealmIdx = 0; failRealmIdx < group.size(); ++failRealmIdx) {
                    const auto& realm = group[failRealmIdx];
                    for (ui32 failDomainIdx = 0; failDomainIdx < realm.size(); ++failDomainIdx) {
                        const auto& domain = realm[failDomainIdx];
                        for (ui32 vdiskIdx = 0; vdiskIdx < domain.size(); ++vdiskIdx) {
                            const TVDiskID vdiskId(groupInfo->ID, groupInfo->Generation, failRealmIdx, failDomainIdx, vdiskIdx);
                            if (auto it = preservedSlots.find(vdiskId); it != preservedSlots.end()) {
                                const TVSlotInfo *vslotInfo = State.VSlots.Find(it->second);
                                Y_ABORT_UNLESS(vslotInfo);
                                groupInfo->AddVSlot(vslotInfo);
                            } else {
                                const TPDiskId pdiskId = domain[vdiskIdx];
                                Y_ABORT_UNLESS(!State.PDisksToRemove.count(pdiskId));
                                TPDiskInfo *pdiskInfo = State.PDisks.FindForUpdate(pdiskId);
                                Y_ABORT_UNLESS(pdiskInfo);
                                TVSlotId vslotId;

                                // allocate new VSlot id; avoid collisions
                                for (;;) {
                                    const auto currentVSlotId = pdiskInfo->NextVSlotId;
                                    pdiskInfo->NextVSlotId = currentVSlotId + 1;
                                    vslotId = TVSlotId(pdiskId, currentVSlotId);
                                    if (!State.VSlots.Find(vslotId) && !State.StaticVSlots.contains(vslotId)) {
                                        break; // static VDisks may be placed on PDisks of BSC too
                                    }
                                }

                                // insert new VSlot
                                TVSlotInfo *vslotInfo = State.VSlots.ConstructInplaceNewEntry(vslotId, vslotId, pdiskInfo,
                                    groupInfo->ID, 0, groupInfo->Generation, StoragePool.VDiskKind, failRealmIdx,
                                    failDomainIdx, vdiskIdx, TMood::Normal, groupInfo, &VSlotReadyTimestampQ,
                                    TInstant::Zero(), TDuration::Zero(), 0, 0);
                                vslotInfo->VDiskStatusTimestamp = State.Mono;

                                // mark as uncommitted
                                State.UncommittedVSlots.insert(vslotId);

                                // remember newly created slot
                                res.emplace(vdiskId, vslotInfo);
                            }
                        }
                    }
                }

                groupInfo->FinishVDisksInGroup();
                groupInfo->CalculateGroupStatus();
                groupInfo->CalculateLayoutStatus(&State.Self, [&] {
                    const auto& pools = State.StoragePools.Get();
                    if (const auto it = pools.find(groupInfo->StoragePoolId); it != pools.end()) {
                        return TGroupGeometryInfo::FromStoragePool(groupInfo->Topology->GType,
                            State.GetStoragePoolForPile(groupInfo->StoragePoolId, groupInfo->BridgePileId));
                    }
                    Y_DEBUG_ABORT(); // this can't normally happen
                    return TGroupGeometryInfo();
                });

                return res;
            }
        };

        void FillGroupMapperError(NKikimrBlobStorage::TGroupMapperError& groupMapperErrorProto, const TGroupMapperError& error) {
            auto fillStats = [](NKikimrBlobStorage::TGroupMapperError::TStats& statsProto, const TGroupMapperError::TStats& stats) {
                statsProto.SetDomain(stats.Domain);
                statsProto.SetAllSlotsAreOccupied(stats.AllSlotsAreOccupied);
                statsProto.SetNotEnoughSpace(stats.NotEnoughSpace);
                statsProto.SetNotAcceptingNewSlots(stats.NotAcceptingNewSlots);
                statsProto.SetNotOperational(stats.NotOperational);
                statsProto.SetDecommission(stats.Decommission);
            };
            fillStats(*groupMapperErrorProto.MutableTotalStats(), error.TotalStats);
            for (const auto& domainStat : error.MatchingDomainsStats) {
                auto* domainStatsProto = groupMapperErrorProto.AddMatchingDomainsStats();
                fillStats(*domainStatsProto, domainStat);
            }
            groupMapperErrorProto.SetMissingFailRealmsCount(error.MissingFailRealmsCount);
            groupMapperErrorProto.SetFailRealmsWithMissingDomainsCount(error.FailRealmsWithMissingDomainsCount);
            groupMapperErrorProto.SetOkDisksCount(error.OkDisksCount);
            groupMapperErrorProto.SetRealmLocationKey(error.RealmLocationKey);
            groupMapperErrorProto.SetDomainLocationKey(error.DomainLocationKey);
        }

        void TBlobStorageController::FitGroupsForUserConfig(TConfigState& state, ui32 availabilityDomainId,
                const NKikimrBlobStorage::TConfigRequest& cmd, std::deque<ui64> expectedSlotSize,
                NKikimrBlobStorage::TConfigResponse::TStatus& status, bool requireCorrectLayout) {
            Y_DEFER {
                // reset Fit options so they do not affect further commands
                state.Fit.OnlyToLessOccupiedPDisk = false;
                state.Fit.PreferLessOccupiedRack = false;
                state.Fit.WithAttentionToReplication = false;
                state.Fit.GroupsToAllocate.clear();
            };

            auto poolsAndGroups = std::exchange(state.Fit.PoolsAndGroups, {});
            if (poolsAndGroups.empty()) {
                return; // nothing to do
            }

            std::unordered_map<TString, std::pair<ui32, TBoxStoragePoolId>> filterMap;
            std::unordered_set<TString> changedFilters;
            std::set<TBridgePileId> validatedBackupPiles;

            for (auto it = poolsAndGroups.begin(); it != poolsAndGroups.end(); ) {
                const auto& [storagePoolId, firstGroupId] = *it;
                const auto& storagePool = state.StoragePools.Get().at(storagePoolId);
                const bool createNewGroups = !firstGroupId; // the whole-pool request sorts first
                TVector<TGroupId> groupIds;
                do {
                    if (!createNewGroups) {
                        groupIds.push_back(*std::get<1>(*it));
                    }
                    ++it;
                } while (it != poolsAndGroups.end() && std::get<0>(*it) == storagePoolId);

                if (storagePool.BackupPileName) {
                    const auto *pile = storagePool.GetBackupPile(state.BridgeInfo.get());
                    if (!pile || !storagePool.ProvidesBackupChannels(*pile) || !state.StorageConfig ||
                            NBridge::GetPileState(state.StorageConfig->GetClusterState(), pile->BridgePileId) ==
                                NKikimrBridge::TClusterState::INACTIVE ||
                            state.Self.IsBridgePileBeingRemoved(pile->BridgePileId)) {
                        if (!createNewGroups) {
                            throw TExError() << "cannot fit individual groups in dormant backup storage pool " << storagePool.Name;
                        }
                        continue; // allocate capacity when the provisioned pile needs this pool for its channels
                    }
                }
                if (createNewGroups) {
                    const auto& groups = state.StoragePoolGroups.Get();
                    for (auto group = groups.lower_bound({storagePoolId, Min<TGroupId>()});
                            group != groups.end() && group->first == storagePoolId; ++group) {
                        groupIds.push_back(group->second);
                    }
                }

                TGroupFitter fitter(state, availabilityDomainId, cmd, expectedSlotSize, groupIds, PDiskSpaceMarginPromille,
                    storagePoolId, storagePool, status, VSlotReadyTimestampQ, requireCorrectLayout, validatedBackupPiles);

                ui32 numActualGroups = 0;

                try {
                    TStringBuilder identifier;
                    identifier << "Kind# " << storagePool.Kind.size() << ":" << storagePool.Kind
                        << " Erasure# " << storagePool.ErasureSpecies
                        << " BackupPile# " << storagePool.BackupPileName << " BridgeMode# " << storagePool.BridgeMode
                        << " Geometry# " << storagePool.RealmLevelBegin << "," << storagePool.RealmLevelEnd
                        << "," << storagePool.DomainLevelBegin << "," << storagePool.DomainLevelEnd
                        << "," << storagePool.NumFailRealms << "," << storagePool.NumFailDomainsPerFailRealm
                        << "," << storagePool.NumVDisksPerFailDomain;
                    const TString filterData = storagePool.GetPlacementFilters().Serialize();
                    identifier << " Filters# " << filterData.size() << ":" << filterData;
                    auto& [numGroups, id] = filterMap[identifier];
                    numGroups += storagePool.NumGroups;
                    id = storagePoolId;

                    for (const TGroupId groupId : groupIds) {
                        const bool allocate = state.Fit.GroupsToAllocate.contains(groupId);
                        fitter.FitExistingGroup(groupId, allocate);
                        if (allocate) {
                            changedFilters.insert(identifier);
                        }
                        if (const TGroupInfo *group = state.Groups.Find(groupId); group && !group->IsBridgePileOnly()) {
                            ++numActualGroups;
                        }
                    }
                    if (createNewGroups) {
                        if (numActualGroups < storagePool.NumGroups) {
                            changedFilters.insert(identifier);
                        }
                        for (; numActualGroups < storagePool.NumGroups; ++numActualGroups) {
                            fitter.CreateGroup();
                        }
                    }
                } catch (const TExFitGroupError& ex) {
                    TExError err;
                    err << "Group fit error"
                        << " BoxId# " << std::get<0>(storagePoolId)
                        << " StoragePoolId# " << std::get<1>(storagePoolId)
                        << " Error# " << ex.what();
                    if (ex.GroupMapperError) {
                        auto& failParam = err.FailParams.emplace_back();
                        FillGroupMapperError(*failParam.MutableGroupMapperError(), *ex.GroupMapperError);
                    }
                    throw err;
                }
                if (storagePool.NumGroups < numActualGroups) {
                    throw TExError() << "Storage pool modification error"
                        << " BoxId# " << std::get<0>(storagePoolId)
                        << " StoragePoolId# " << std::get<1>(storagePoolId)
                        << " impossible to reduce number of groups";
                }
            }

            if (!cmd.GetIgnoreGroupReserve()) {
                for (const auto& identifier : changedFilters) {
                    auto& [numGroups, storagePoolId] = filterMap.at(identifier);
                    const auto& storagePool = state.StoragePools.Get().at(storagePoolId);
                    TGroupFitter fitter(state, availabilityDomainId, cmd, expectedSlotSize, {}, PDiskSpaceMarginPromille,
                        storagePoolId, storagePool, status, VSlotReadyTimestampQ, requireCorrectLayout, validatedBackupPiles);
                    fitter.CheckReserve(numGroups, GroupReserveMin, GroupReservePart);
                }
            }

            state.CheckConsistency();
        }

        void TBlobStorageController::AddBridgePileGroups(TConfigState& state, TBridgePileId pileId,
                ui64 becameUnsyncedGeneration, std::vector<std::tuple<TGroupId, TGroupId>> *added) {
            std::set<TBridgePileId> validatedBackupPiles;
            if (const auto* pile = state.BridgeInfo->GetPile(pileId); pile->Type == NKikimrBridge::BACKUP) {
                state.ValidateBackupPileInfrastructure(*pile);
                validatedBackupPiles.insert(pileId);
                for (const auto& [id, pool] : state.StoragePools.Get()) {
                    if (pool.BackupPileName && *pool.BackupPileName == pile->Name) {
                        state.Fit.PoolsAndGroups.emplace(id, std::nullopt);
                    }
                }
                NKikimrBlobStorage::TConfigResponse::TStatus status;
                const ui32 domain = AppData()->DomainsInfo->GetDomain()->DomainUid;
                FitGroupsForUserConfig(state, domain, {}, {}, status, true);
            }

            // bridged groups of bridged pools lacking their part in the pile; the ones of ordinary pools are going to
            // lose their parts but the authority one
            std::vector<TBridgeGroupPart> parts;
            const auto& storagePools = state.StoragePools.Get();
            state.Groups.ForEach([&](TGroupId groupId, const TGroupInfo& group) {
                if (!group.BridgeGroupInfo ||
                        NBridge::GetGroupPile(group.BridgeGroupInfo->GetBridgeGroupState(), pileId)) {
                    return;
                } else if (const auto it = storagePools.find(group.StoragePoolId); it != storagePools.end() &&
                        !it->second.BridgeMode) {
                    return;
                }
                parts.push_back({groupId, pileId, becameUnsyncedGeneration});
            });
            AddBridgeGroupParts(state, parts, added, std::move(validatedBackupPiles));
        }

        void TBlobStorageController::AddBridgeGroupParts(TConfigState& state,
                const std::vector<TBridgeGroupPart>& parts, std::vector<std::tuple<TGroupId, TGroupId>> *added,
                std::set<TBridgePileId> validatedBackupPiles) {
            // parts to add by storage pool of their groups
            std::map<TBoxStoragePoolId, std::vector<const TBridgeGroupPart*>> partsByPool;
            for (const auto& part : parts) {
                const TGroupInfo *group = state.Groups.Find(part.ProxyGroupId);
                Y_ABORT_UNLESS(group && group->BridgeGroupInfo);
                partsByPool[group->StoragePoolId].push_back(&part);
            }

            const NKikimrBlobStorage::TConfigRequest cmd; // default allocation settings
            const auto availabilityDomainId = AppData()->DomainsInfo->GetDomain()->DomainUid;
            for (const auto& [storagePoolId, poolParts] : partsByPool) {
                const auto& storagePools = state.StoragePools.Get();
                const auto it = storagePools.find(storagePoolId);
                if (it == storagePools.end()) {
                    throw TExError() << "storage pool of bridged group not found"
                        << " BoxId# " << std::get<0>(storagePoolId)
                        << " StoragePoolId# " << std::get<1>(storagePoolId);
                }
                NKikimrBlobStorage::TConfigResponse::TStatus status;
                std::deque<ui64> expectedSlotSize;
                TGroupFitter fitter(state, availabilityDomainId, cmd, expectedSlotSize, {}, PDiskSpaceMarginPromille, storagePoolId,
                    it->second, status, VSlotReadyTimestampQ, false, validatedBackupPiles);
                for (const TBridgeGroupPart *part : poolParts) {
                    try {
                        added->emplace_back(part->ProxyGroupId, fitter.AddPileToGroup(part->ProxyGroupId, part->PileId,
                            part->BecameUnsyncedGeneration));
                    } catch (const TExFitGroupError& ex) {
                        throw TExError() << "Group fit error"
                            << " BoxId# " << std::get<0>(storagePoolId)
                            << " StoragePoolId# " << std::get<1>(storagePoolId)
                            << " GroupId# " << part->ProxyGroupId
                            << " Error# " << ex.what();
                    }
                }
            }

            state.CheckConsistency();
        }

    } // NBsController
} // NKikimr
