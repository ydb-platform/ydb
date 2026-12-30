#include "hive_impl.h"
#include "hive_log.h"

#include <map>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxUpdateTabletGroups : public TTransactionBase<THive> {
    TTabletId TabletId;
    TVector<NKikimrBlobStorage::TGroupMetrics::TGroupParameters> Groups;
    std::optional<THive::TForcedReassign> ForcedReassign;
    TEvHive::TEvReassignTablet::TPtr ForcedRequest;
    TSideEffects SideEffects;

public:
    TTxUpdateTabletGroups(TTabletId tabletId, TEvHive::TEvReassignTablet::TPtr forcedRequest, THive* hive)
        : TBase(hive)
        , TabletId(tabletId)
        , ForcedRequest(std::move(forcedRequest))
    {}

    TTxUpdateTabletGroups(THive::TForcedReassign reassign, THive* hive)
        : TBase(hive)
        , TabletId(reassign.Request.GetTabletID())
        , ForcedReassign(std::move(reassign))
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_UPDATE_TABLET_GROUPS; }

    static bool MaySkipChannelReassign(const TLeaderTabletInfo* tablet, const TTabletChannelInfo* channel,
            const TGroupMetrics::TGroupParameters* group, NKikimrHive::TEvReassignTablet::EHiveReassignReason reason) {
        if (reason == NKikimrHive::TEvReassignTablet::HIVE_REASSIGN_REASON_BALANCE) {
            // Only a reassign for balancing may be skipped
            if (channel->History.back().GroupID == group->GetGroupID()) {
                // We decided to keep the group the same
                return true;
            }
            auto channelId = channel->Channel;
            auto tabletChannel = tablet->GetChannel(channelId);
            auto oldGroupId = channel->History.back().GroupID;
            auto& pool = tablet->GetStoragePool(channelId);
            auto& oldGroup = pool.GetStorageGroup(oldGroupId);
            auto& newGroup = pool.GetStorageGroup(group->GetGroupID());
            auto usageBefore = oldGroup.GetUsageForChannel(tabletChannel);
            auto usageAfter = newGroup.GetUsageForChannel(tabletChannel);
            if (usageAfter > usageBefore) {
                return true;
            }
        }
        return false;
    }

    void NotifyCancel(const TLeaderTabletInfo* tablet) {
        if (ForcedReassign) {
            const auto& requester = ForcedReassign->Requester;
            if (requester && requester.NodeId() == Self->SelfId().NodeId()) {
                SideEffects.Send(requester, new TEvPrivate::TEvRestartCancelled({TabletId, 0}, ForcedReassign->NotifyOnRestart));
            }
            return;
        }
        for (const TActorId& actor : tablet->ActorsToNotifyOnRestart) {
            SideEffects.Send(actor, new TEvPrivate::TEvRestartCancelled(tablet->GetFullTabletId()));
        }
    }

    bool PrepareForcedReassign(const TLeaderTabletInfo* tablet, std::bitset<MAX_TABLET_CHANNELS>& channels) {
        const auto& request = ForcedReassign->Request;
        const auto& snapshot = *ForcedReassign->Snapshot;
        if (!tablet || !tablet->IsReadyToReassignTablet() || tablet->NeedToReleaseFromParent
                || request.ChannelsSize() == 0 || request.ChannelsSize() != request.ForcedGroupIDsSize()) {
            return false;
        }
        const auto& filter = tablet->NodeFilter;
        if (filter.BackupPileId && !Self->FindBackupPile(filter.BackupPileId, filter.BackupPileAddedGeneration)) {
            return false;
        }

        std::map<ui32, ui32> channelPositions;
        for (ui32 i = 0; i < request.ChannelsSize(); ++i) {
            const ui32 channel = request.GetChannels(i);
            if (channel >= tablet->GetChannelCount() || !channelPositions.emplace(channel, i).second) {
                return false;
            }
        }
        for (const auto& [channel, position] : channelPositions) {
            // Ordinary tablets consume forced group IDs in ascending channel order.
            const ui32 groupId = request.GetForcedGroupIDs(filter.BackupPileId ? position : Groups.size());
            const auto group = snapshot.Groups.find(groupId);
            const auto placement = Self->BuildGroupParametersForChannel(*tablet, channel);
            if (group == snapshot.Groups.end() || !TStorageGroupInfo::MatchesPlacement(group->second, *placement)) {
                return false;
            }
            if (const auto* pool = Self->FindStoragePool(group->second.GetStoragePoolName())) {
                const auto cached = pool->Groups.find(groupId);
                if (pool->InactiveGroups.contains(groupId)) {
                    return false;
                }
                if (pool->RefreshRevision > snapshot.StoragePoolRefreshRevision
                        && (cached == pool->Groups.end()
                            || !TStorageGroupInfo::MatchesPlacement(cached->second.GroupParameters, *placement))) {
                    return false;
                }
            }
            channels.set(channel);
            auto& target = Groups.emplace_back();
            target.SetGroupID(groupId);
            target.SetStoragePoolName(group->second.GetStoragePoolName());
        }
        return true;
    }

    static bool CanDiscardPendingChannels(const TLeaderTabletInfo& tablet, const std::bitset<MAX_TABLET_CHANNELS>& discarded) {
        for (ui32 channel = 0; channel < tablet.GetChannelCount(); ++channel) {
            if (discarded.test(channel)) {
                const auto* info = tablet.TabletStorageInfo->ChannelInfo(channel);
                // A new channel or a change of storage pool still needs its initial placement.
                if (!info || info->History.empty() || tablet.GetChannelStoragePoolName(*info) != tablet.GetChannelStoragePoolName(channel)) {
                    return false;
                }
            }
        }
        return true;
    }

    bool ReplacePendingReassign(TLeaderTabletInfo& tablet) {
        const auto& request = ForcedRequest->Get()->Record;
        std::bitset<MAX_TABLET_CHANNELS> channels;
        for (ui32 channel : request.GetChannels()) {
            if (channel >= tablet.GetChannelCount()) {
                break;
            }
            channels.set(channel);
        }
        if (!tablet.CanParticipateInReassign() || channels.count() != request.ForcedGroupIDsSize()
                || request.ChannelsSize() != request.ForcedGroupIDsSize()
                || !CanDiscardPendingChannels(tablet, tablet.ChannelProfileNewGroup & ~channels)) {
            if (Find(tablet.ActorsToNotifyOnRestart, ForcedRequest->Sender) != tablet.ActorsToNotifyOnRestart.end()) {
                SideEffects.Send(ForcedRequest->Sender, new TEvPrivate::TEvRestartCancelled(tablet.GetFullTabletId()));
            }
            return false;
        }

        tablet.ForcedGroupTargets.clear();
        size_t index = 0;
        for (ui32 channel = 0; channel < tablet.GetChannelCount(); ++channel) {
            if (tablet.ChannelProfileNewGroup.test(channel)) {
                std::erase(tablet.GetStoragePool(channel).TabletsWaiting, tablet.Id);
            }
            if (channels.test(channel)) {
                // Ordinary tablets consume the supplied group IDs in ascending channel order.
                auto& target = tablet.ForcedGroupTargets[channel];
                target.SetGroupID(request.GetForcedGroupIDs(index++));
                target.SetStoragePoolName(tablet.BoundChannels[channel].GetStoragePoolName());
            }
        }
        tablet.ChannelProfileNewGroup = channels;
        tablet.ChannelProfileReassignReason = request.GetReassignReason();
        if (!std::exchange(tablet.IsMarkedForReassign, true)) {
            Self->UpdateCounterTabletsReassigning(+1);
        }
        return true;
    }

    bool Execute(TTransactionContext &txc, const TActorContext& ctx) override {
        SideEffects.Reset(Self->SelfId());

        ETabletState newTabletState = ETabletState::GroupAssignment;
        bool needToBlockStorage = false;
        bool needToIncreaseGeneration = false;
        bool changed = false;
        TStringBuilder tabletBootState;

        TLeaderTabletInfo* tablet = Self->FindTablet(TabletId);
        std::bitset<MAX_TABLET_CHANNELS> forcedChannels;
        if (ForcedReassign) {
            if (ForcedReassign->Snapshot->Cancelled) {
                return true;
            }
            if (!PrepareForcedReassign(tablet, forcedChannels)) {
                YDB_LOG_WARN("Forced channel reassignment rejected",
                    {"logPrefix", GetLogPrefix()},
                    {"request", ForcedReassign->Request});
                NotifyCancel(tablet);
                return true;
            }
        }
        if (!tablet) {
            YDB_LOG_WARN("THive::TTxUpdateTabletGroups::Execute tablet not found",
                {"logPrefix", GetLogPrefix()},
                {"tabletId", TabletId});
            return true;
        }
        if (ForcedRequest && !ReplacePendingReassign(*tablet)) {
            return true;
        }

        // A deferred reassign can start from ReadyToWork. A late reply must respect a stop or storage block.
        if (!tablet->IsReadyToAssignGroups() && !tablet->IsReadyToReassignTablet()) {
            // An in-flight block still owns the restart notification.
            if (!tablet->CanParticipateInReassign()) {
                NotifyCancel(tablet);
            }
            return true;
        }
        auto& channelsToReassign = ForcedReassign ? forcedChannels : tablet->ChannelProfileNewGroup;
        const auto reassignReason = ForcedReassign ? ForcedReassign->Request.GetReassignReason() : tablet->ChannelProfileReassignReason;
        YDB_LOG_DEBUG("THive::TTxUpdateTabletGroups::Execute updating tablet groups",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", tablet->Id},
            {"reassignReason", reassignReason},
            {"groups", Groups});

        Y_ABORT_UNLESS(tablet->TabletStorageInfo);
        TIntrusivePtr<TTabletStorageInfo>& tabletStorageInfo(tablet->TabletStorageInfo);
        ui32 channels = tablet->GetChannelCount();
        NIceDb::TNiceDb db(txc.DB);

        if (channelsToReassign.count() != Groups.size() && !Groups.empty()) {
            YDB_LOG_ERROR("THive::TTxUpdateTabletGroups::Execute channel profile new group has incorrect size",
                {"logPrefix", GetLogPrefix()},
                {"tabletId", tablet->Id});
            db.Table<Schema::Tablet>().Key(tablet->Id).Update<Schema::Tablet::State>(ETabletState::ReadyToWork);
            tablet->State = ETabletState::ReadyToWork;
            tablet->TryToBoot();
            NotifyCancel(tablet);
            return true;
        }

        if (channelsToReassign.none()) {
            YDB_LOG_WARN("THive::TTxUpdateTabletGroups::Execute channel profile new group is empty",
                {"logPrefix", GetLogPrefix()},
                {"tabletId", tablet->Id});
            db.Table<Schema::Tablet>().Key(tablet->Id).Update<Schema::Tablet::State>(ETabletState::ReadyToWork);
            tablet->State = ETabletState::ReadyToWork;
            tablet->TryToBoot();
            NotifyCancel(tablet);
            return true;
        }

        if (reassignReason == NKikimrHive::TEvReassignTablet::HIVE_REASSIGN_REASON_SPACE) {
            TInstant lastChangeTimestamp;

            for (ui32 channelId = 0; channelId < channels; ++channelId) {
                if (channelsToReassign.test(channelId)) {
                    // searching for last change of this channel
                    if (tabletStorageInfo && tabletStorageInfo->Channels.size() > channelId
                        && tabletStorageInfo->Channels[channelId].History.size() > 1) {
                        TTabletChannelInfo::THistoryEntry& lastHistory = tabletStorageInfo->Channels[channelId].History.back();
                        lastChangeTimestamp = std::max(lastChangeTimestamp, lastHistory.Timestamp);
                    }
                }
            }

            TDuration timeSinceLastReassign = ctx.Now() - lastChangeTimestamp;
            if (lastChangeTimestamp && Self->GetMinPeriodBetweenReassign() && timeSinceLastReassign < Self->GetMinPeriodBetweenReassign() && !tablet->HasUnconfirmedStorage()) {
                YDB_LOG_WARN("THive::TTxUpdateTabletGroups::Execute space reassign too soon, ignored",
                    {"logPrefix", GetLogPrefix()},
                    {"tabletId", tablet->Id});
                if (!ForcedReassign) {
                    db.Table<Schema::Tablet>().Key(tablet->Id).Update<Schema::Tablet::State>(ETabletState::ReadyToWork);
                    tablet->State = ETabletState::ReadyToWork;
                    tablet->TryToBoot();
                }
                NotifyCancel(tablet);
                return true;
            }
        }

        // updating tablet channels
        TVector<TTabletChannelInfo>& tabletChannels = tablet->TabletStorageInfo->Channels;
        ui32 orderNumber = 0;
        for (ui32 channelId = 0; channelId < channels; ++channelId) {
            if (!channelsToReassign.test(channelId)) {
                // we are skipping this channel because we haven't asked for it
                continue;
            }

            const NKikimrBlobStorage::TGroupMetrics::TGroupParameters* group;

            if (Groups.size() > orderNumber) {
                group = &Groups[orderNumber];
            } else {
                group = tablet->FindFreeAllocationUnit(channelId);
                if (group == nullptr) {
                    YDB_LOG_ERROR("THive::TTxUpdateTabletGroups::Execute could not find group for channel pool",
                        {"logPrefix", GetLogPrefix()},
                        {"tabletId", tablet->Id},
                        {"channelId", channelId},
                        {"storagePoolName", tablet->GetChannelStoragePoolName(channelId)});
                    if (tabletBootState.empty()) {
                        tabletBootState << "Couldn't find a group for channel: ";
                        tabletBootState << channelId;
                    } else {
                        tabletBootState << ", ";
                        tabletBootState << channelId;
                    }
                    ++orderNumber;
                    continue;
                } else {
                    YDB_LOG_DEBUG("THive::TTxUpdateTabletGroups::Execute channel assigned to group",
                        {"logPrefix", GetLogPrefix()},
                        {"tabletId", tablet->Id},
                        {"channelId", channelId},
                        {"groupId", group->GetGroupID()});
                }
            }

            TTabletChannelInfo* channel;

            if (channelId < tabletChannels.size()) {
                channel = &tabletChannels[channelId];
                Y_ABORT_UNLESS(channel->Channel == channelId);
            } else {
                // increasing number of tablet channels
                tabletChannels.emplace_back();
                channel = &tabletChannels.back();
                channel->Channel = channelId;
            }

            if (MaySkipChannelReassign(tablet, channel, group, reassignReason)) {
                YDB_LOG_DEBUG("THive::TTxUpdateTabletGroups::Execute skipped channel reassign",
                    {"logPrefix", GetLogPrefix()},
                    {"tabletId", tablet->Id},
                    {"channelId", channelId});
                if (ForcedReassign) {
                    ++orderNumber;
                }
                continue;
            }

            if (group->HasStoragePoolName()) {
                channel->StoragePool = group->GetStoragePoolName();
            } else if (group->HasErasureSpecies()) {
                channel->Type = TBlobStorageGroupType(static_cast<TErasureType::EErasureSpecies>(group->GetErasureSpecies()));
            } else {
                Y_ABORT_UNLESS(channelId < tablet->BoundChannels.size());
                auto& boundChannel = tablet->BoundChannels[channelId];
                channel->StoragePool = boundChannel.GetStoragePoolName();
            }

            db.Table<Schema::TabletChannel>().Key(tablet->Id, channelId).Update<Schema::TabletChannel::NeedNewGroup>(false);

            ui32 fromGeneration;
            if (channel->History.empty()) {
                fromGeneration = 0;
            } else {
                needToIncreaseGeneration = true;
                fromGeneration = tablet->KnownGeneration + 1;
            }

            if (!changed) {
                if (tablet->ConfirmedStorageVersion == Max<ui32>()) {
                    tablet->ConfirmedStorageVersion = tabletStorageInfo->Version;
                    db.Table<Schema::Tablet>().Key(tablet->Id).Update<Schema::Tablet::ConfirmedStorageVersion>(
                        tablet->ConfirmedStorageVersion);
                }
                Y_ABORT_UNLESS(tabletStorageInfo->Version < Max<ui32>());
                ++tabletStorageInfo->Version;
                db.Table<Schema::Tablet>().Key(tablet->Id).Update<Schema::Tablet::TabletStorageVersion>(tabletStorageInfo->Version);
            }

            TInstant timestamp = ctx.Now();
            db.Table<Schema::TabletChannelGen>().Key(tablet->Id, channelId, fromGeneration).Update(
                        NIceDb::TUpdate<Schema::TabletChannelGen::Group>(group->GetGroupID()),
                        NIceDb::TUpdate<Schema::TabletChannelGen::Version>(tabletStorageInfo->Version),
                        NIceDb::TUpdate<Schema::TabletChannelGen::Timestamp>(timestamp.MilliSeconds()));
            tablet->ReleaseAllocationUnit(channelId);
            if (!channel->History.empty() && fromGeneration == channel->History.back().FromGeneration) {
                channel->History.back().GroupID = group->GetGroupID(); // we overwrite history item when generation is the same as previous one (so the tablet didn't run yet)
                channel->History.back().Timestamp = timestamp;
                channel->History.back().Version = tabletStorageInfo->Version;
            } else {
                auto& histogram = Self->TabletCounters->Percentile()[NHive::COUNTER_TABLET_CHANNEL_HISTORY_SIZE];
                if (channel->History.size() > 0) {
                    histogram.DecrementFor(channel->History.size());
                }
                channel->History.emplace_back(fromGeneration, group->GetGroupID(), timestamp, tabletStorageInfo->Version);
                histogram.IncrementFor(channel->History.size());
            }
            if (channel->History.size() > 1) {
                // now we block storage for every change of a group's history
                needToBlockStorage = true;
            }
            changed = true;

            if (!tablet->AcquireAllocationUnit(channelId)) {
                YDB_LOG_ERROR("THive::TTxUpdateTabletGroups::Execute failed to acquire allocation unit for channel",
                    {"logPrefix", GetLogPrefix()},
                    {"tabletId", tablet->Id},
                    {"channelId", channelId});
            }
            if (ForcedReassign || tablet->ForcedGroupTargets.contains(channelId)) {
                tablet->UnconfirmedForcedGroupTargets[channelId] = *group;
                tablet->ForcedGroupTargets.erase(channelId);
            }
            tablet->ChannelProfileNewGroup.reset(channelId);
            channelsToReassign.reset(channelId);
            ++orderNumber;
        }

        bool hasEmptyChannel = false;
        for (ui32 channelId = 0; channelId < channels; ++channelId) {
            if (tabletStorageInfo->Channels.size() <= channelId || tabletStorageInfo->Channels[channelId].History.empty()) {
                hasEmptyChannel = true;
                break;
            }
        }

        if (changed && (channelsToReassign.none() || !hasEmptyChannel)) {
            if (channelsToReassign.any()) {
                YDB_LOG_WARN("THive::TTxUpdateTabletGroups::Execute tablet partially changed",
                    {"logPrefix", GetLogPrefix()},
                    {"tabletId", tablet->Id});
            }

            for (ui32 channelId = 0; channelId < channels; ++channelId) {
                if (channelsToReassign.test(channelId)) {
                    YDB_LOG_WARN("THive::TTxUpdateTabletGroups::Execute skipped channel",
                        {"logPrefix", GetLogPrefix()},
                        {"tabletId", tablet->Id},
                        {"channelId", channelId});
                    db.Table<Schema::TabletChannel>().Key(tablet->Id, channelId).Update<Schema::TabletChannel::NeedNewGroup>(false);
                    tablet->ChannelProfileNewGroup.reset(channelId);
                    tablet->ForcedGroupTargets.erase(channelId);
                }
            }

            if (needToBlockStorage) {
                newTabletState = ETabletState::BlockStorage;
            } else {
                newTabletState = ETabletState::ReadyToWork;
            }

            if (tablet->IsBootingSuppressed()) {
                // Tablet will never boot, so will notify about creation right after commit
                tablet->NotifyTabletCreated(txc, SideEffects);
                // // Initial assignment skips BlockStorage, so no block result will wake the recovery actor.
                if (!needToBlockStorage) {
                    tablet->NotifyOnRestart("external restart", SideEffects);
                }
            }
        } else {
            YDB_LOG_WARN("THive::TTxUpdateTabletGroups::Execute tablet not changed",
                {"logPrefix", GetLogPrefix()},
                {"tabletId", tablet->Id});
            NotifyCancel(tablet);
            if (ForcedReassign && !changed) {
                return true;
            }
            if (hasEmptyChannel || tablet->HasUnconfirmedStorage()) {
                // we can't continue with partial/unsuccessfull reassign on 0 generation
                newTabletState = ETabletState::GroupAssignment;
            } else {
                // we will continue to boot tablet even with unsuccessfull reassign
                for (ui32 channelId = 0; channelId < channels; ++channelId) {
                    if (tablet->ChannelProfileNewGroup.test(channelId)) {
                        YDB_LOG_WARN("THive::TTxUpdateTabletGroups::Execute skipped channel",
                            {"logPrefix", GetLogPrefix()},
                            {"tabletId", tablet->Id},
                            {"channelId", channelId});
                        db.Table<Schema::TabletChannel>().Key(tablet->Id, channelId).Update<Schema::TabletChannel::NeedNewGroup>(false);
                        tablet->ChannelProfileNewGroup.reset(channelId);
                        tablet->ForcedGroupTargets.erase(channelId);
                    }
                }
                newTabletState = ETabletState::ReadyToWork;
            }
        }

        if (tablet->ChannelProfileNewGroup.none()) {
            tablet->ChannelProfileReassignReason = reassignReason;
            if (std::exchange(tablet->IsMarkedForReassign, false)) {
                Self->UpdateCounterTabletsReassigning(-1);
            }
        }

        if (changed && ForcedReassign && ForcedReassign->NotifyOnRestart) {
            tablet->ActorsToNotifyOnRestart.push_back(ForcedReassign->Requester);
        }
        db.Table<Schema::Tablet>().Key(tablet->Id).Update<Schema::Tablet::State>(newTabletState);
        Self->RecordTabletEvent(*tablet, EHiveEventType::GroupsReassigned, EHiveEventReason::StorageReassign,
            TStringBuilder() << "reassignReason=" << NKikimrHive::TEvReassignTablet::EHiveReassignReason_Name(reassignReason)
                << " changed=" << changed << " from=" << ETabletStateName(tablet->State) << " to=" << ETabletStateName(newTabletState), true);
        tablet->State = newTabletState;
        if (changed && newTabletState == ETabletState::ReadyToWork) {
            // initial group assignment is considered automatically confirmed
            tablet->UnconfirmedForcedGroupTargets.clear();
            tablet->ConfirmedStorageVersion = tabletStorageInfo->Version;
            db.Table<Schema::Tablet>().Key(tablet->Id).Update<Schema::Tablet::ConfirmedStorageVersion>(
                tablet->ConfirmedStorageVersion);
        }

        if (!tabletBootState.empty()) {
            tablet->BootState = tabletBootState;
        } else {
            tablet->BootState = {};
        }

        if (changed) {
            if (!tablet->HasUnconfirmedStorage()) {
                tablet->NotifyStorageInfo(SideEffects);
            }
            if (tablet->IsReadyToBlockStorage()) {
                if (!tablet->InitiateBlockStorage(SideEffects)) {
                    YDB_LOG_WARN("THive::TTxUpdateTabletGroups::Execute failed to initiate storage block",
                        {"logPrefix", GetLogPrefix()},
                        {"tabletId", TabletId});
                }
            } else if (tablet->IsReadyToWork()) {
                if (!tablet->InitiateStop(SideEffects, EHiveEventReason::GroupsChanged)) {
                    YDB_LOG_WARN("THive::TTxUpdateTabletGroups::Execute failed to initiate tablet stop",
                        {"logPrefix", GetLogPrefix()},
                        {"tabletId", TabletId});
                }
            } else if (tablet->IsBootingSuppressed()) {
                // Use best effort to kill currently running tablet
                SideEffects.Register(CreateTabletKiller(TabletId, /* nodeId */ 0, tablet->KnownGeneration));
            }
            SideEffects.Callback([counters = Self->TabletCounters] { counters->Cumulative()[NHive::COUNTER_TABLETS_STORAGE_REASSIGNED].Increment(1); });
        }
        if (needToIncreaseGeneration) {
            tablet->IncreaseGeneration();
            db.Table<Schema::Tablet>().Key(tablet->Id).Update<Schema::Tablet::KnownGeneration>(tablet->KnownGeneration);
        }
        if (!tablet->TryToBoot()) {
            YDB_LOG_NOTICE("THive::TTxUpdateTabletGroups::Execute tablet boot deferred",
                {"logPrefix", GetLogPrefix()},
                {"tabletId", TabletId});
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG("THive::TTxUpdateTabletGroups::Complete",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", TabletId},
            {"sideEffects", SideEffects});
        SideEffects.Complete(ctx, Self->Requests);
    }
};

ITransaction* THive::CreateUpdateTabletGroups(TTabletId tabletId, TEvHive::TEvReassignTablet::TPtr forcedRequest) {
    return new TTxUpdateTabletGroups(tabletId, std::move(forcedRequest), this);
}

ITransaction* THive::CreateUpdateTabletGroups(TForcedReassign reassign) {
    return new TTxUpdateTabletGroups(std::move(reassign), this);
}

} // NHive
} // NKikimr
