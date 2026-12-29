#include "hive_impl.h"

namespace NKikimr {
namespace NHive {

TString TLeaderTabletInfo::DEFAULT_STORAGE_POOL_NAME = "default";

TPathId TLeaderTabletInfo::GetTenant() const {
    // todo: must be explicit TenantPathId
    if (!ObjectDomain)
        return TPathId();

    return TPathId(ObjectDomain.GetSchemeShard(), ObjectDomain.GetPathId());
}

bool TLeaderTabletInfo::IsSomeoneAliveOnNode(TNodeId nodeId) const {
    if (CanBeAlive() && Node->Id == nodeId) {
        return true;
    }
    for (const TTabletInfo& follower : Followers) {
        if (follower.CanBeAlive() && follower.Node->Id == nodeId)
            return true;
    }
    return false;
}

ui32 TLeaderTabletInfo::GetFollowersAliveOnDataCenter(TDataCenterId dataCenterId) const {
    ui32 followers = 0;
    for (const TTabletInfo& follower : Followers) {
        if (follower.CanBeAlive() && follower.Node->Location.GetDataCenterId() == dataCenterId) {
            ++followers;
        }
    }
    return followers;
}

ui32 TLeaderTabletInfo::GetFollowersAliveOnDataCenterExcludingFollower(TDataCenterId dataCenterId, const TTabletInfo& excludingFollower) const {
    ui32 followers = 0;
    for (const TTabletInfo& follower : Followers) {
        if (follower == excludingFollower)
            continue;
        if (follower.CanBeAlive() && follower.Node->Location.GetDataCenterId() == dataCenterId) {
            ++followers;
        }
    }
    return followers;
}

bool TLeaderTabletInfo::IsFollowerPromotableOnNode(TNodeId nodeId) const {
    for (const TFollowerTabletInfo& follower : Followers) {
        if (follower.IsRunning() && follower.NodeId == nodeId && follower.FollowerGroup.AllowLeaderPromotion)
            return true;
    }
    return false;
}

TFollowerId TLeaderTabletInfo::GetFollowerPromotableOnNode(TNodeId nodeId) const {
    for (const TFollowerTabletInfo& follower : Followers) {
        if (follower.IsRunning() && follower.NodeId == nodeId && follower.FollowerGroup.AllowLeaderPromotion)
            return follower.Id;
    }
    return 0;
}

void TLeaderTabletInfo::AssignDomains(const TSubDomainKey& objectDomain, const TVector<TSubDomainKey>& allowedDomains) {
    const TSubDomainKey oldObjectDomain = ObjectDomain;

    if (!allowedDomains.empty()) {
        NodeFilter.AllowedDomains = allowedDomains;
        if (!objectDomain) {
            ObjectDomain = allowedDomains.front();
        } else {
            ObjectDomain = objectDomain;
        }
    } else if (objectDomain) {
        NodeFilter.AllowedDomains = { objectDomain };
        ObjectDomain = objectDomain;
    } else  {
        NodeFilter.AllowedDomains = { Hive.GetRootDomainKey() };
        ObjectDomain = { Hive.GetRootDomainKey() };
    }
    NodeFilter.ObjectDomain = ObjectDomain;
    for (auto& followerGroup : FollowerGroups) {
        followerGroup.NodeFilter.AllowedDomains = NodeFilter.AllowedDomains;
        followerGroup.NodeFilter.ObjectDomain = NodeFilter.ObjectDomain;
    }

    const ui64 leaderAndFollowers = 1 + Followers.size();
    Hive.UpdateDomainTabletsTotal(oldObjectDomain, -leaderAndFollowers);
    Hive.UpdateDomainTabletsTotal(ObjectDomain, +leaderAndFollowers);

    if (IsAlive()) {
        Hive.UpdateDomainTabletsAlive(oldObjectDomain, -1, Node->GetServicedDomain());
        Hive.UpdateDomainTabletsAlive(ObjectDomain, +1, Node->GetServicedDomain());
    }

    for (const auto& follower : Followers) {
        if (follower.IsAlive()) {
            Hive.UpdateDomainTabletsAlive(oldObjectDomain, -1, follower.Node->GetServicedDomain());
            Hive.UpdateDomainTabletsAlive(ObjectDomain, +1, follower.Node->GetServicedDomain());
        }
    }
}

bool TLeaderTabletInfo::InitiateAssignTabletGroups() {
    Hive.AssignTabletGroups(*this);
    return true;
}

ui32 TLeaderTabletInfo::GetBlockStorageGeneration() const {
    // We block right below the first unconfirmed history entry: a tablet running at that generation
    // or later has blocked at least this generation itself, so our versioned block fails and reveals it.
    // KnownGeneration can't always be used here, since it is increased on reassign and may be updated by the tablet.
    ui32 firstUnconfirmedGeneration = KnownGeneration + 1;
    for (const TTabletChannelInfo& channel : TabletStorageInfo->Channels) {
        auto unconfirmedIt = std::ranges::upper_bound(channel.History, ConfirmedStorageVersion, std::less<ui32>(), [] (auto&& entry) { return entry.Version; });
        if (unconfirmedIt != channel.History.end() && unconfirmedIt->FromGeneration > 0) {
            firstUnconfirmedGeneration = std::min(firstUnconfirmedGeneration, unconfirmedIt->FromGeneration);
        }
    }
    return firstUnconfirmedGeneration - 1;
}

bool TLeaderTabletInfo::InitiateBlockStorage(TSideEffects& sideEffects) {
    // attempt to kill tablet before blocking the storage group
    Kill(sideEffects);
    // blocks PREVIOUS entry of tablet history
    IActor* x = CreateTabletReqBlockBlobStorage(Hive.SelfId(), TabletStorageInfo.Get(), GetBlockStorageGeneration(), true);
    sideEffects.RegisterAndTrack(x, YDB_LOG_CREATE_MESSAGE({"description", "BlockStorage"}, {"tabletId", Id}));
    return true;
}

bool TLeaderTabletInfo::InitiateBlockStorage(TSideEffects& sideEffects, ui32 generation) {
    // attempt to kill tablet before blocking the storage group
    Kill(sideEffects);
    // blocks LATEST entry of tablet history
    const TTabletChannelInfo* channel = TabletStorageInfo->ChannelInfo(0);
    if (IsDeleting() && channel == nullptr) {
        return false;
    }
    Y_ABORT_UNLESS(channel != nullptr && !channel->History.empty());
    IActor* x = CreateTabletReqBlockBlobStorage(Hive.SelfId(), TabletStorageInfo.Get(), generation, false);
    sideEffects.RegisterAndTrack(x, YDB_LOG_CREATE_MESSAGE({"description", "BlockStorage"}, {"tabletId", Id}));
    return true;
}

bool TLeaderTabletInfo::InitiateDeleteStorage(TSideEffects& sideEffects) {
    IActor* x = CreateTabletReqDelete(Hive.SelfId(), TabletStorageInfo);
    sideEffects.RegisterAndTrack(x, YDB_LOG_CREATE_MESSAGE({"description", "DeleteStorage"}, {"tabletId", Id}));
    return true;
}

TFollowerTabletInfo& TLeaderTabletInfo::AddFollower(TFollowerGroup& followerGroup, TFollowerId followerId) {
    Followers.emplace_back(*this, followerId, followerGroup);
    TFollowerTabletInfo& follower = Followers.back();
    if (followerId == 0) {
        follower.Id = GenerateFollowerId();
    } else {
        follower.Id = followerId;
    }
    follower.NodeFilter = followerGroup.NodeFilter;
    Hive.UpdateCounterTabletsTotal(+1);
    Hive.UpdateDomainTabletsTotal(ObjectDomain, +1);
    return follower;
}

TFollowerGroupId TLeaderTabletInfo::GenerateFollowerGroupId() const {
    return GenerateId(FollowerGroups);
}

TFollowerGroup& TLeaderTabletInfo::AddFollowerGroup(TFollowerGroupId followerGroupId) {
    FollowerGroups.emplace_back(Hive);
    TFollowerGroup& followerGroup = FollowerGroups.back();
    if (followerGroupId == 0) {
        followerGroup.Id = GenerateFollowerGroupId();
    } else {
        followerGroup.Id = followerGroupId;
    }
    followerGroup.NodeFilter.AllowedDomains = NodeFilter.AllowedDomains;
    followerGroup.NodeFilter.ObjectDomain = NodeFilter.ObjectDomain;
    followerGroup.NodeFilter.TabletType = Type;
    return followerGroup;
}

ui32 TLeaderTabletInfo::GetActualFollowerCount(TFollowerGroupId followerGroupId) const {
    ui32 count = 0;
    for (const auto& follower : Followers) {
        if (follower.FollowerGroup.Id == followerGroupId) {
            ++count;
        }
    }
    return count;
}

TActorId TLeaderTabletInfo::SetLockedToActor(const TActorId& actor, const TDuration& timeout) {
    TActorId previousOwner = LockedToActor;
    if (LockedToActor != actor) {
        if (LockedToActor.NodeId() != actor.NodeId()) {
            if (LockedToActor) {
                TNodeId oldNodeId = LockedToActor.NodeId();
                Y_ABORT_UNLESS(oldNodeId != 0, "Unexpected oldNodeId == 0");
                Hive.GetNode(oldNodeId).LockedTablets.erase(this);
            }
            if (actor) {
                TNodeId newNodeId = actor.NodeId();
                Y_ABORT_UNLESS(newNodeId != 0, "Unexpected newNodeId == 0");
                Hive.GetNode(newNodeId).LockedTablets.insert(this);
            }
        }
        LockedToActor = actor;
    }
    LockedReconnectTimeout = timeout;
    PendingUnlockSeqNo = 0;
    return previousOwner;
}

void TLeaderTabletInfo::RestoreLockedTabletMetrics() {
    if (Hive.CurrentConfig.GetLockedTabletsSendMetrics()
            && IsLockedToActor()
            && !IsDeleting())
    {
        BecomeUnknown(&Hive.GetNode(LockedToActor.NodeId()));
    }
}

void TLeaderTabletInfo::AcquireAllocationUnits() {
    for (const auto& channel : TabletStorageInfo->Channels) {
        if (!channel.History.empty()) {
            TStoragePoolInfo& storagePool = Hive.GetStoragePool(GetChannelStoragePoolName(channel));
            storagePool.AcquireAllocationUnit(this, channel.Channel, channel.History.back().GroupID);
        }
    }
}

void TLeaderTabletInfo::ReleaseAllocationUnits() {
    for (ui32 channel = 0; channel < TabletStorageInfo->Channels.size(); ++channel) {
        ReleaseAllocationUnit(channel);
    }
}

bool TLeaderTabletInfo::AcquireAllocationUnit(ui32 channelId) {
    if (channelId < TabletStorageInfo->Channels.size()) {
        const TTabletChannelInfo& channel = TabletStorageInfo->Channels[channelId];
        if (!channel.History.empty()) {
            TStoragePoolInfo& storagePool = Hive.GetStoragePool(GetChannelStoragePoolName(channel));
            return storagePool.AcquireAllocationUnit(this, channel.Channel, channel.History.back().GroupID);
        }
    }
    return false;
}

bool TLeaderTabletInfo::ReleaseAllocationUnit(ui32 channelId) {
    if (channelId < TabletStorageInfo->Channels.size()) {
        const TTabletChannelInfo& channel = TabletStorageInfo->Channels[channelId];
        if (!channel.History.empty()) {
            TStoragePoolInfo& storagePool = Hive.GetStoragePool(GetChannelStoragePoolName(channel));
            return storagePool.ReleaseAllocationUnit(this, channel.Channel, channel.History.back().GroupID);
        }
    }
    return false;
}

const NKikimrBlobStorage::TGroupMetrics::TGroupParameters* TLeaderTabletInfo::FindFreeAllocationUnit(ui32 channelId) {
    if (NodeFilter.BackupPileId && !Hive.FindBackupPile(NodeFilter.BackupPileId, NodeFilter.BackupPileAddedGeneration)) {
        return nullptr;
    }

    TStoragePoolInfo* storagePool = Hive.FindStoragePool(GetChannelStoragePoolName(channelId));
    const auto target = ForcedGroupTargets.find(channelId);
    const bool forced = target != ForcedGroupTargets.end();
    if (forced && !Hive.RequiresForcedReassignValidation(*this)) {
        return &target->second;
    }
    if (storagePool && (!NodeFilter.BackupPileId || storagePool->BackupPileAddedGeneration == NodeFilter.BackupPileAddedGeneration)) {
        auto params = Hive.BuildGroupParametersForChannel(*this, channelId);
        if (forced) {
            // On replay, check the exact target against the current bridge placement.
            const auto group = storagePool->Groups.find(target->second.GetGroupID());
            if (group != storagePool->Groups.end() && group->second.IsActive()
                    && TStorageGroupInfo::MatchesPlacement(group->second.GroupParameters, *params)) {
                return &group->second.GroupParameters;
            }
        }
        const TStorageGroupInfo* currentGroup = nullptr;

        // searching for last change of this channel
        if (TabletStorageInfo && TabletStorageInfo->Channels.size() > channelId && !TabletStorageInfo->Channels[channelId].History.empty()) {
            TTabletChannelInfo::THistoryEntry& lastHistory = TabletStorageInfo->Channels[channelId].History.back();
            auto itGroup = storagePool->Groups.find(lastHistory.GroupID);
            if (itGroup != storagePool->Groups.end()) {
                currentGroup = &itGroup->second;
            }
        }

        // If the forced target disappeared on replay, keep the previous placement when it is still eligible.
        if (forced && currentGroup && currentGroup->IsMatchesParameters(*params)) {
            return &currentGroup->GroupParameters;
        }

        switch (ChannelProfileReassignReason) {
            default:
            case NKikimrHive::TEvReassignTablet::HIVE_REASSIGN_REASON_NO: {
                return storagePool->FindFreeAllocationUnit([params = *params, currentGroup](const TStorageGroupInfo& newGroup) -> bool {
                    if (newGroup.IsMatchesParameters(params)) {
                        if (currentGroup) {
                            return newGroup.Id != currentGroup->Id;
                        }
                        return true;
                    }
                    return false;
                });
                break;
            }
            case NKikimrHive::TEvReassignTablet::HIVE_REASSIGN_REASON_BALANCE: {
                auto channel = GetChannel(channelId);
                auto filter = [&params](const TStorageGroupInfo& newGroup) -> bool {
                    return newGroup.IsMatchesParameters(*params);
                };
                auto calculateUsageWithTablet = [&channel](const TStorageGroupInfo* newGroup) -> double {
                    return newGroup->GetUsageForChannel(channel);
                };
                return storagePool->FindFreeAllocationUnit(filter, calculateUsageWithTablet);
                break;
            }
            case NKikimrHive::TEvReassignTablet::HIVE_REASSIGN_REASON_SPACE: {
                NKikimrConfig::THiveConfig::EHiveStorageBalanceStrategy balanceStrategy = Hive.CurrentConfig.GetStorageBalanceStrategy();
                Hive.CurrentConfig.SetStorageBalanceStrategy(NKikimrConfig::THiveConfig::HIVE_STORAGE_BALANCE_STRATEGY_SIZE);
                std::optional<double> maxUsage;
                bool areAllWeightsSame = true;
                auto filterBySpace = [params = *params, currentGroup, &maxUsage, &areAllWeightsSame](const TStorageGroupInfo& newGroup) -> bool {
                    bool result = false;
                    if (newGroup.IsMatchesParameters(params)) {
                        if (currentGroup) {
                            result = newGroup.Id != currentGroup->Id;
                            if (currentGroup->GroupParameters.GetCurrentResources().HasOccupancy()) {
                                result &= newGroup.GroupParameters.GetCurrentResources().GetOccupancy()
                                          < currentGroup->GroupParameters.GetCurrentResources().GetOccupancy();
                            }
                        } else {
                            result = true;
                        }
                    }
                    if (result) {
                        double usage = newGroup.GetUsage();
                        if (maxUsage) {
                            if (fabs(usage - *maxUsage) > 1e-10) {
                                areAllWeightsSame = false;
                            }
                            maxUsage = std::max(*maxUsage, usage);
                        } else {
                            maxUsage = usage;
                        }
                    }
                    return result;
                };
                double maxUsageFound = maxUsage.value_or(0.0);
                if (areAllWeightsSame) {
                    // In this case all weights get turned into zero
                    // and multiplicative penalty does nothing.
                    // To avoid this, we modify maxUsageFound so there is room to add penalty
                    maxUsageFound += 1;
                }
                double spacePenaltyThreshold = Hive.GetSpaceUsagePenaltyThreshold();
                double spacePenalty = Hive.GetSpaceUsagePenalty();
                auto calculateUsageWithSpacePenalty = [currentGroup, maxUsageFound, spacePenaltyThreshold, spacePenalty](const TStorageGroupInfo* newGroup) -> double {
                    double usage = newGroup->GetUsage();
                    if (currentGroup && currentGroup->GroupParameters.GetCurrentResources().HasOccupancy()) {
                        if (!newGroup->GroupParameters.GetCurrentResources().HasOccupancy()) {
                            return maxUsageFound;
                        }
                        if (1 - newGroup->GroupParameters.GetCurrentResources().GetOccupancy()
                            < spacePenaltyThreshold * (1 - currentGroup->GroupParameters.GetCurrentResources().GetOccupancy())) {
                            double avail = maxUsageFound - usage;
                            usage = maxUsageFound - avail * spacePenalty;
                        }
                    }
                    return usage;
                };
                auto result = storagePool->FindFreeAllocationUnit(filterBySpace, calculateUsageWithSpacePenalty);
                Hive.CurrentConfig.SetStorageBalanceStrategy(balanceStrategy);
                return result;
                break;
            }
        }
    }
    return nullptr;
}

TString TLeaderTabletInfo::GetChannelStoragePoolName(const TTabletChannelInfo& channel) const {
    return NormalizeStoragePoolName(channel.StoragePool);
}

TString TLeaderTabletInfo::GetChannelStoragePoolName(const TChannelProfiles::TProfile::TChannel& channel) const {
    return NormalizeStoragePoolName(channel.PoolKind);
}

TString TLeaderTabletInfo::GetChannelStoragePoolName(ui32 channelId) const {
    if (BoundChannels.size() > channelId && !BoundChannels[channelId].GetStoragePoolName().empty()) {
        return BoundChannels[channelId].GetStoragePoolName();
    }
    if (TabletStorageInfo && TabletStorageInfo->Channels.size() > channelId) {
        return GetChannelStoragePoolName(TabletStorageInfo->Channels[channelId]);
    }
    return DEFAULT_STORAGE_POOL_NAME;
}

TStoragePoolInfo& TLeaderTabletInfo::GetStoragePool(ui32 channelId) const {
    TStoragePoolInfo& storagePool = Hive.GetStoragePool(GetChannelStoragePoolName(channelId));
    return storagePool;
}

void TLeaderTabletInfo::ActualizeTabletStatistics(TInstant now) {
    TTabletInfo::ActualizeTabletStatistics(now);
    for (TTabletInfo& follower : Followers) {
        follower.ActualizeTabletStatistics(now);
    }
}

void TLeaderTabletInfo::NotifyTabletCreated(TTransactionContext& txc, TSideEffects& sideEffects) {
    if (ActorsToNotify.empty()) {
        return;
    }
    for (const TActorId& actor : ActorsToNotify) {
        sideEffects.Send(actor, new TEvHive::TEvTabletCreationResult(NKikimrProto::OK, Id));
    }
    ActorsToNotify.clear();
    NIceDb::TNiceDb db(txc.DB);
    db.Table<Schema::Tablet>().Key(Id).UpdateToNull<Schema::Tablet::ActorsToNotify, Schema::Tablet::ActorToNotify>();
}

void TLeaderTabletInfo::RestoreDeletedHistory(TTransactionContext& txc) {
    NIceDb::TNiceDb db(txc.DB);
    while (!DeletedHistory.empty()) {
        const auto& entry = DeletedHistory.front();
        if (entry.Channel >= TabletStorageInfo->Channels.size()) {
            continue;
        }
        TabletStorageInfo->Channels[entry.Channel].History.push_back(entry.Entry);
        db.Table<Schema::TabletChannelGen>().Key(Id, entry.Channel, entry.Entry.FromGeneration).Update<Schema::TabletChannelGen::DeletedAtGeneration>(0);
        DeletedHistory.pop();
    }

    for (auto& channel : TabletStorageInfo->Channels) {
        using TEntry = decltype(channel.History)::value_type;
        std::sort(channel.History.begin(), channel.History.end(), [] (const TEntry& lhs, const TEntry& rhs) {
            return lhs.FromGeneration < rhs.FromGeneration;
        });
    }
}

void TLeaderTabletInfo::SetType(TTabletTypes::EType type) {
    Type = type;
    NodeFilter.TabletType = type;
    Hive.SeenTabletTypes.insert(type);
}
}
}
