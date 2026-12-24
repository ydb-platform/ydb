#include "group_state.h"
#include "group_state_barrier.h"
#include "syncer.h"

#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/blobstorage/base/blobstorage_space_color.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_sets.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>

#include <map>
#include <set>

namespace NKikimr::NGroupSyncer {

namespace {
std::optional<TMirror3dcGroupConfiguration> GetConfiguration(const TGroupReplicationInfo& info) {
    if (info.GroupState) {
        TMirror3dcGroupConfiguration config{*info.GroupState, info.States};
        return IsValidMirror3dcGroupConfiguration(config) ? std::optional(config) : std::nullopt;
    }
    return std::nullopt;
}

// W expands from 2 in Included to 2+2 in Included and Recovering on these edges.
bool WaitForRecoveringVDiskStartup(EMirror3dcGroupState state) {
    using TGroupState = NKikimrBlobStorage::TGroupState;
    return state == TGroupState::DC_SOLO_RECOVERY_INV1_PENDING || state == TGroupState::DC_SOLO_RECOVERY_INV2_PENDING;
}
} // namespace

bool ConfirmsTransition(const NKikimrBlobStorage::TEvVStatusResult& status, const TVDiskID& expected,
        const TMirror3dcGroupConfiguration& current, const TMirror3dcGroupConfiguration& next) {
    if (!status.HasVDiskID() || VDiskIDFromVDiskID(status.GetVDiskID()) != expected
            || status.GetStatus() != NKikimrProto::OK || !status.GetJoinedGroup()
            || status.GetIsReadOnly()) {
        return false;
    }
    if (status.GetReplicated() && status.GetDurabilityReplicated()) {
        return true;
    }
    // Only active Solo recovery needs the returning realm for metadata sync (W=2+2).
    // Both before and during recovery every acknowledged Keep reaches the original
    // realm on all three disks (INV1) or at least two (INV2). The new Solo generation
    // syncs against that same realm before applying soft barriers. PENDING and
    // DC_RECOVERY_INV1 can already finish sync using just the included realms.
    using G = NKikimrBlobStorage::TGroupState;
    const bool cancel = (current.State == G::DC_SOLO_RECOVERY_INV1 && next.State == G::DC_SOLO_INV1)
        || (current.State == G::DC_SOLO_RECOVERY_INV2 && next.State == G::DC_SOLO_INV2);
    const ui32 proof = status.GetDurabilityReplicatedGeneration();
    const bool verified = proof && proof <= expected.GroupGeneration && expected.GroupGeneration - proof <= 1;
    return cancel && (status.GetReplicated() || verified)
        && IsAllowedMirror3dcGroupTransition(current, next)
        && IsIncluded(current.Realms[expected.FailRealm]) && IsIncluded(next.Realms[expected.FailRealm]);
}

bool HasTransitionQuorum(const TMirror3dcGroupConfiguration& next,
        const TBlobStorageGroupInfo::TGroupVDisks& unconfirmed) {
    return TBlobStorageGroupInfo::HasMirror3dcEnsuredLayout(next, unconfirmed)
        && !TBlobStorageGroupInfo::CanHideMirror3dcEnsuredLayout(next, unconfirmed);
}

class TGroupStateActor : public TActorBootstrapped<TGroupStateActor> {
    const TActorId OwnerId;
    TGroupStateBarrierControls BarrierControls;
    static constexpr ui32 GroupsPerRound = 64;
    static constexpr ui32 MaxRunningRepairs = 16;
    static constexpr TDuration PollInterval = TDuration::Seconds(5);
    enum class EStage {
        ConfirmConfig,
        Repair,
        CheckPromotion,
        CheckStartup,
    };

    struct TGroup {
        TGroupReplicationInfo Info;
        TMirror3dcGroupConfiguration Next;
        TVector<bool> ConfirmedDisks;
        ui32 Pending = 0;
        ui32 PendingSpaceChecks = 0;
        ui64 ProposalCookie = 0;
        ui64 RepairCookie = 0;
        ui32 RepairNode = 0;
        ui32 NextRepairDisk = 0;
        EStage Stage = EStage::ConfirmConfig;
        std::unique_ptr<TGroupStateBarrier> Barrier;

        bool CanProposeAfterStatusRound() const {
            return Stage == EStage::CheckPromotion || WaitForRecoveringVDiskStartup(*Info.GroupState);
        }

        bool RequiresStartupConfirmation(ui32 realm) const {
            return WaitForRecoveringVDiskStartup(*Info.GroupState) && IsRecovering(Info.States[realm]);
        }
    };
    struct TQuery {
        ui32 GroupId;
        ui32 Disk;
    };
    std::map<ui32, TGroup> Groups;
    std::map<ui64, TQuery> Queries;
    std::map<ui32, TVector<ui64>> QueryCookiesByGroup;
    std::map<ui64, ui32> Proposals;
    std::map<ui64, ui32> RunningRepairs;
    std::map<ui32, ui32> RepairNodeSubscriptions;
    std::set<ui32> StatusPollGroups;
    std::set<ui32> RepairGroups;
    TVector<ui32> ActiveGroups;
    ui32 Cursor = 0;
    std::optional<ui32> LastStartedRepairGroup;
    ui64 NextCookie = 0;

    void EraseQueries(ui32 groupId) {
        std::map<ui32, TVector<ui64>>::iterator it = QueryCookiesByGroup.find(groupId);
        if (it != QueryCookiesByGroup.end()) {
            for (ui64 cookie : it->second) {
                Queries.erase(cookie);
            }
            QueryCookiesByGroup.erase(it);
        }
    }

    void ClearRepair(TGroup* group, bool cancel) {
        if (!group->RepairCookie) {
            return;
        }
        if (cancel) {
            std::unique_ptr<TEvRunMirror3dcRepair> request = std::make_unique<TEvRunMirror3dcRepair>();
            request->Record.SetGroupId(group->Info.VDisks.front().Id.GroupID.GetRawId());
            request->Record.SetGeneration(group->Info.Generation);
            request->Record.SetCancel(true);
            Send(MakeBlobStorageNodeWardenID(group->RepairNode), request.release(), 0, group->RepairCookie);
        }
        if (group->RepairNode != SelfId().NodeId() && !--RepairNodeSubscriptions.at(group->RepairNode)) {
            Send(TActivationContext::InterconnectProxy(group->RepairNode), NActors::NewEvent<TEvents::TEvUnsubscribe>());
            RepairNodeSubscriptions.erase(group->RepairNode);
        }
        RunningRepairs.erase(group->RepairCookie);
        group->RepairCookie = 0;
    }

    void PassAway() override {
        for (auto& [groupId, group] : Groups) {
            ClearRepair(&group, true);
        }
        TActorBootstrapped::PassAway();
    }

    void CancelRepairsOnNode(ui32 nodeId) {
        TVector<ui32> groups;
        for (const auto& [cookie, groupId] : RunningRepairs) {
            if (Groups.at(groupId).RepairNode == nodeId) {
                groups.push_back(groupId);
            }
        }
        for (ui32 groupId : groups) {
            ClearRepair(&Groups.at(groupId), true);
        }
    }

    void Handle(TEvGroupState::TEvUpdate::TPtr& ev) {
        if (ev->Sender != OwnerId) {
            return;
        }
        const TEvGroupState::TEvUpdate& message = *ev->Get();
        std::map<ui32, TGroup>::iterator it = Groups.find(message.GroupId);
        if (it != Groups.end() && message.Info
                && it->second.Info.Generation == message.Info->Generation
                && it->second.Info.PolicyStep == message.Info->PolicyStep) {
            return;
        }
        EraseQueries(message.GroupId);
        StatusPollGroups.erase(message.GroupId);
        RepairGroups.erase(message.GroupId);
        if (it != Groups.end()) {
            ClearRepair(&it->second, true);
            Proposals.erase(it->second.ProposalCookie);
            Groups.erase(it);
        }
        std::optional<TMirror3dcGroupConfiguration> config = message.Info ? GetConfiguration(*message.Info) : std::nullopt;
        if (config && message.Info->Topology && !message.Info->VDisks.empty()) {
            std::optional<TMirror3dcGroupConfiguration> next = message.Info->PolicyStep
                ? message.Info->PolicyStep : RecoveringComplete(*config);
            if (!next) {
                return;
            }
            TGroup& group = Groups[message.GroupId];
            group.Info = *message.Info;
            group.Next = *next;
            group.ConfirmedDisks.resize(group.Info.VDisks.size());
            StatusPollGroups.insert(message.GroupId);
            if (message.Info->PolicyStep) {
                group.Stage = EStage::CheckPromotion;
                if (ActiveGroups.size() < GroupsPerRound) {
                    QueryStatus(message.GroupId, group);
                }
            }
        }
    }

    bool HasStatusQuorum(ui32 groupId, const TGroup& group) const {
        const TBlobStorageGroupInfo::TTopology* topology = group.Info.Topology.get();
        TBlobStorageGroupInfo::TGroupVDisks uncertain(topology);
        for (ui32 index = 0; index < group.Info.VDisks.size(); ++index) {
            if (!group.ConfirmedDisks[index]) {
                const TVDiskID& disk = group.Info.VDisks[index].Id;
                if ((group.Stage == EStage::ConfirmConfig || group.Stage == EStage::CheckStartup)
                        && group.RequiresStartupConfirmation(disk.FailRealm)) {
                    return false;
                }
                uncertain |= TBlobStorageGroupInfo::TGroupVDisks(topology, TVDiskIdShort(disk));
            }
        }
        if (group.Stage == EStage::CheckPromotion) {
            return HasTransitionQuorum(group.Next, uncertain);
        }
        TBlobStorageGroupInfo::TDynamicInfo dynamic(TGroupId::FromValue(groupId), group.Info.Generation);
        dynamic.Mirror3dcState = {*group.Info.GroupState, group.Info.States};
        dynamic.ServiceIdForOrderNumber.resize(topology->GetTotalVDisksNum());
        TBlobStorageGroupInfo info(group.Info.Topology, std::move(dynamic), TString(), {}, NPDisk::DEVICE_TYPE_UNKNOWN);
        return info.CheckFailureModelForGroup(uncertain);
    }

    void StartRepair(ui32 groupId, TGroup* group) {
        Y_ABORT_UNLESS(!group->RepairCookie && !group->ProposalCookie && group->Stage == EStage::Repair);
        ui32 diskIndex = group->NextRepairDisk;
        while (!group->ConfirmedDisks[diskIndex]) {
            diskIndex = (diskIndex + 1) % group->ConfirmedDisks.size();
        }
        group->NextRepairDisk = (diskIndex + 1) % group->ConfirmedDisks.size();
        group->RepairNode = group->Info.VDisks[diskIndex].ActorId.NodeId();
        group->RepairCookie = ++NextCookie;
        RunningRepairs.emplace(group->RepairCookie, groupId);
        ui32 flags = IEventHandle::FlagTrackDelivery;
        if (group->RepairNode != SelfId().NodeId()) {
            ++RepairNodeSubscriptions[group->RepairNode];
            flags |= IEventHandle::FlagSubscribeOnSession;
        }
        std::unique_ptr<TEvRunMirror3dcRepair> request = std::make_unique<TEvRunMirror3dcRepair>();
        request->Record.SetGroupId(groupId);
        request->Record.SetGeneration(group->Info.Generation);
        Send(MakeBlobStorageNodeWardenID(group->RepairNode), request.release(), flags, group->RepairCookie);
    }

    void ProposeState(ui32 groupId, TGroup* group) {
        if (group->ProposalCookie) {
            return;
        }
        Y_ABORT_UNLESS(IsAllowedMirror3dcGroupTransition(*group->Info.GroupState, group->Next.State));
        // Policy-driven proposals must still be able to cancel recovery.
        if (!group->Info.PolicyStep && !group->Barrier && BarrierControls.IsSelected(groupId)) {
            group->Barrier = std::make_unique<TGroupStateBarrier>(groupId, SelfId(), BarrierControls);
        }
        if (group->Barrier && group->Barrier->ShouldHold(group->Info.Generation, *group->Info.GroupState, group->Next.State)) {
            if (WaitForRecoveringVDiskStartup(*group->Info.GroupState)) {
                // Startup confirmations may become stale during a hold. Recheck all returning VDisks
                // before expanding W from 2 to 2+2, including after the barrier is released.
                group->Stage = EStage::CheckStartup;
                group->ConfirmedDisks.assign(group->Info.VDisks.size(), false);
                RepairGroups.erase(groupId);
                StatusPollGroups.insert(groupId);
            }
            return;
        }
        group->ProposalCookie = ++NextCookie;
        Proposals.emplace(group->ProposalCookie, groupId);
        Send(OwnerId, NActors::NewEvent<TEvGroupState::TEvPropose>(groupId, group->Info.Generation, group->Next), 0, group->ProposalCookie);
    }

    void FinishStatusRound(ui32 groupId, TGroup* group) {
        // A metadata quorum can miss a full disk. Before adding a realm to W or making
        // it Included, require a fresh space report from every returning VDisk.
        if (group->PendingSpaceChecks || !HasStatusQuorum(groupId, *group)) {
            return;
        }
        EraseQueries(groupId);
        group->Pending = 0;
        if (group->CanProposeAfterStatusRound()) {
            ProposeState(groupId, group);
            return;
        }
        StatusPollGroups.erase(groupId);
        group->Stage = EStage::Repair;
        RepairGroups.insert(groupId);
    }

    void RunRepairs() {
        std::set<ui32>::iterator it = LastStartedRepairGroup
            ? RepairGroups.upper_bound(*LastStartedRepairGroup) : RepairGroups.begin();
        for (size_t remaining = RepairGroups.size(); remaining; --remaining) {
            if (it == RepairGroups.end()) {
                it = RepairGroups.begin();
            }
            ui32 groupId = *it++;
            TGroup& group = Groups.at(groupId);
            if (!group.RepairCookie && !group.ProposalCookie && RunningRepairs.size() < MaxRunningRepairs) {
                StartRepair(groupId, &group);
                LastStartedRepairGroup = groupId;
            }
        }
    }

    void QueryStatus(ui32 groupId, TGroup& group) {
        const bool checkPromotion = group.Stage == EStage::CheckPromotion;
        if (group.CanProposeAfterStatusRound()) {
            // These transitions require a fresh set of replies, including on proposal retries.
            group.ConfirmedDisks.assign(group.Info.VDisks.size(), false);
        }
        group.PendingSpaceChecks = 0;
        ActiveGroups.push_back(groupId);
        for (ui32 disk = 0; disk < group.Info.VDisks.size(); ++disk) {
            const TGroupReplicationInfo::TVDisk& vdisk = group.Info.VDisks[disk];
            ui32 realm = vdisk.Id.FailRealm;
            const bool pollRealm = checkPromotion ? IsIncluded(group.Next.Realms[realm]) : !IsExcluded(group.Info.States[realm]);
            if (pollRealm && !group.ConfirmedDisks[disk]) {
                ui64 cookie = ++NextCookie;
                Queries.emplace(cookie, TQuery{groupId, disk});
                QueryCookiesByGroup[groupId].push_back(cookie);
                ++group.Pending;
                if (group.CanProposeAfterStatusRound() && IsRecovering(group.Info.States[realm])) {
                    ++group.PendingSpaceChecks;
                }
                Send(vdisk.ActorId, new TEvBlobStorage::TEvVStatus(vdisk.Id), 0, cookie);
            }
        }
    }

    void Poll() {
        for (ui32 groupId : ActiveGroups) {
            if (std::map<ui32, TGroup>::iterator it = Groups.find(groupId); it != Groups.end() && it->second.Pending) {
                it->second.Pending = 0;
                FinishStatusRound(groupId, &it->second);
            }
        }
        ActiveGroups.clear();
        Queries.clear();
        QueryCookiesByGroup.clear();
        if (!StatusPollGroups.empty()) {
            std::set<ui32>::iterator it = StatusPollGroups.lower_bound(Cursor);
            ui32 count = Min<ui32>(GroupsPerRound, StatusPollGroups.size());
            for (ui32 index = 0; index < count; ++index) {
                if (it == StatusPollGroups.end()) {
                    it = StatusPollGroups.begin();
                }
                ui32 groupId = *it++;
                TGroup& group = Groups.at(groupId);
                if (group.Barrier && !BarrierControls.IsSelected(groupId)) {
                    group.Barrier.reset();
                } else if (group.Barrier && !group.Barrier->IsEnabled(group.Info.Generation, *group.Info.GroupState)) {
                    group.Barrier->Reset();
                }
                if (group.ProposalCookie) {
                    continue;
                }
                QueryStatus(groupId, group);
            }
            Cursor = it == StatusPollGroups.end() ? *StatusPollGroups.begin() : *it;
        }
        RunRepairs();
        Schedule(PollInterval, NActors::NewEvent<TEvents::TEvWakeup>());
    }

    void Handle(TEvGroupState::TEvProposalResult::TPtr& ev) {
        std::map<ui64, ui32>::iterator proposal = Proposals.find(ev->Cookie);
        if (proposal == Proposals.end() || ev->Sender != OwnerId) {
            return;
        }
        if (std::map<ui32, TGroup>::iterator group = Groups.find(proposal->second); group != Groups.end()
                && group->second.ProposalCookie == ev->Cookie) {
            group->second.ProposalCookie = 0;
        }
        Proposals.erase(proposal);
    }

    void Handle(TEvBlobStorage::TEvVStatusResult::TPtr& ev) {
        std::map<ui64, TQuery>::iterator it = Queries.find(ev->Cookie);
        if (it == Queries.end()) {
            return;
        }
        TQuery query = it->second;
        Queries.erase(it);
        TGroup& group = Groups.at(query.GroupId);
        const NKikimrBlobStorage::TEvVStatusResult& record = ev->Get()->Record;
        TVDiskID reported = record.HasVDiskID() ? VDiskIDFromVDiskID(record.GetVDiskID()) : TVDiskID();
        const TVDiskID& expected = group.Info.VDisks[query.Disk].Id;
        EMirror3dcFailRealmState role = group.Info.States[expected.FailRealm];
        // Read-only VDisks can report both replication flags without syncing this generation.
        const bool canPropose = group.CanProposeAfterStatusRound();
        const bool valid = record.HasVDiskID() && reported == expected && record.GetStatus() == NKikimrProto::OK;
        if (canPropose && IsRecovering(role) && valid) {
            const auto color = StatusFlagToValidSpaceColor(record.GetStatusFlags());
            if (color && *color < NKikimrBlobStorage::TPDiskSpaceColor::RED) {
                --group.PendingSpaceChecks;
            }
        }
        group.ConfirmedDisks[query.Disk] = canPropose
            ? ConfirmsTransition(record, expected, {*group.Info.GroupState, group.Info.States}, group.Next)
            : valid && record.GetJoinedGroup() && record.GetReplicated() && (!record.GetIsReadOnly() || IsLeaving(role));
        if (!--group.Pending) {
            FinishStatusRound(query.GroupId, &group);
            RunRepairs();
        }
    }

    void Handle(TEvRunMirror3dcRepairResult::TPtr& ev) {
        std::map<ui64, ui32>::iterator running = RunningRepairs.find(ev->Cookie);
        if (running == RunningRepairs.end()) {
            return;
        }
        ui32 groupId = running->second;
        TGroup& group = Groups.at(groupId);
        const NKikimrBlobStorage::TEvRunMirror3dcRepairResult& result = ev->Get()->Record;
        bool expectedSender = ev->Sender.NodeId() == group.RepairNode;
        if (!expectedSender || !result.HasStatus() || result.GetGroupId() != groupId
                || result.GetGeneration() != group.Info.Generation) {
            return;
        }
        ClearRepair(&group, false);
        if (result.GetStatus() == NKikimrProto::OK) {
            group.Stage = EStage::CheckPromotion;
            RepairGroups.erase(groupId);
            StatusPollGroups.insert(groupId);
        }
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        std::map<ui64, ui32>::iterator it = RunningRepairs.find(ev->Cookie);
        if (it != RunningRepairs.end() && ev->Get()->SourceType == TEvRunMirror3dcRepair::EventType) {
            ClearRepair(&Groups.at(it->second), true);
        }
    }

    void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
        CancelRepairsOnNode(ev->Get()->NodeId);
    }

public:
    explicit TGroupStateActor(const TActorId& ownerId) : OwnerId(ownerId) {}

    void Bootstrap() {
        BarrierControls.Register();
        Become(&TThis::StateWork);
        Poll();
    }

    STRICT_STFUNC(StateWork,
        hFunc(TEvGroupState::TEvUpdate, Handle)
        hFunc(TEvBlobStorage::TEvVStatusResult, Handle)
        hFunc(TEvGroupState::TEvProposalResult, Handle)
        hFunc(TEvRunMirror3dcRepairResult, Handle)
        hFunc(TEvents::TEvUndelivered, Handle)
        hFunc(TEvInterconnect::TEvNodeDisconnected, Handle)
        IgnoreFunc(TEvInterconnect::TEvNodeConnected)
        cFunc(TEvents::TSystem::Wakeup, Poll)
        cFunc(TEvents::TSystem::Poison, PassAway)
    )
};

IActor* CreateGroupStateActor(const TActorId& ownerId) {
    return new TGroupStateActor(ownerId);
}

} // namespace NKikimr::NGroupSyncer
