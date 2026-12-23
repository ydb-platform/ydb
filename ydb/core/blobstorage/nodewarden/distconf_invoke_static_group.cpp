#include "distconf_invoke.h"

#include <ydb/core/blobstorage/base/data_center_states.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_mirror3dc_state.h>
#include <ydb/core/blobstorage/syncer/group_state.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

namespace NKikimr::NStorage {

    using TInvokeRequestHandlerActor = TDistributedConfigKeeper::TInvokeRequestHandlerActor;

    bool IsOrdinaryMirror3dcGroup(const NKikimrBlobStorage::TGroupInfo& group) {
        return group.GetErasureSpecies() == TBlobStorageGroupType::ErasureMirror3dc
            && !group.HasBridgeGroupState() && !group.HasBridgeProxyGroupId();
    }

    static TMirror3dcGroupConfiguration ReadMirror3dcConfiguration(const NKikimrBlobStorage::TGroupInfo& group) {
        TMirror3dcGroupConfiguration config{group.GetMirror3dcState(), {}};
        for (ui32 realm = 0; realm < config.Realms.size(); ++realm) {
            config.Realms[realm] = group.GetRings(realm).GetState();
        }
        return config;
    }

    static void AdvanceStaticGroup(NKikimrBlobStorage::TGroupInfo *group, const TMirror3dcGroupConfiguration& next) {
        group->SetGroupGeneration(group->GetGroupGeneration() + 1);
        group->SetMirror3dcState(next.State);
        for (ui32 realm = 0; realm < next.Realms.size(); ++realm) {
            group->MutableRings(realm)->SetState(next.Realms[realm]);
        }
    }

    static THashMap<ui32, TString> GetNodeDataCenters(const NKikimrBlobStorage::TStorageConfig& config) {
        THashMap<ui32, TString> dataCenters;
        for (const auto& node : config.GetAllNodes()) {
            dataCenters.emplace(node.GetNodeId(), node.GetLocation().GetDataCenter());
        }
        return dataCenters;
    }

    static std::array<bool, 3> GetExcludedRealms(const NKikimrBlobStorage::TGroupInfo& group,
            const TDataCenterStates& nextStates, const THashMap<ui32, TString>& dataCenters, bool dcQuorum) {
        std::array<bool, 3> excluded{};
        THashSet<TString> realmDataCenters;
        for (ui32 realm = 0; realm < 3; ++realm) {
            const auto& ring = group.GetRings(realm);
            std::optional<TString> realmDataCenter;
            for (const auto& domain : ring.GetFailDomains()) {
                for (const auto& disk : domain.GetVDiskLocations()) {
                    auto it = dataCenters.find(disk.GetNodeID());
                    Y_ENSURE(it != dataCenters.end(), "Unknown static VDisk node");
                    Y_ENSURE(!realmDataCenter || *realmDataCenter == it->second,
                        "Static fail realm spans different data centers");
                    realmDataCenter = it->second;
                }
            }
            Y_ENSURE(realmDataCenter, "Empty static fail realm");
            Y_ENSURE(!dcQuorum || realmDataCenters.insert(*realmDataCenter).second,
                "DC failover requires one static fail realm per data center");
            auto it = nextStates.find(*realmDataCenter);
            excluded[realm] = it != nextStates.end() && it->second == NKikimrBlobStorage::TDataCenterState::EXCLUDED;
        }
        return excluded;
    }

    static std::optional<TMirror3dcGroupConfiguration> PendingPolicyStep(
            const NKikimrBlobStorage::TGroupInfo& group, const TDataCenterStates& states,
            const THashMap<ui32, TString>& dataCenters) {
        if (states.empty()) {
            return std::nullopt;
        }
        const auto current = ReadMirror3dcConfiguration(group);
        const auto excluded = GetExcludedRealms(group, states, dataCenters, false);
        for (ui32 realm = 0; realm < excluded.size(); ++realm) {
            if (auto next = ChangeMirror3dcRealmAvailability(current, realm, excluded[realm]);
                    next && ChangesMirror3dcInvariant(current, *next)) {
                return next;
            }
        }
        return std::nullopt;
    }

    void TInvokeRequestHandlerActor::CheckStaticGroupStateUpdate(const NKikimrBlobStorage::TStorageConfig& proposed) const {
        THashMap<ui32, const NKikimrBlobStorage::TGroupInfo*> managedGroups;
        for (const auto& group : Self->StorageConfig->GetBlobStorageConfig().GetServiceSet().GetGroups()) {
            if (IsOrdinaryMirror3dcGroup(group)) {
                managedGroups.emplace(group.GetGroupID(), &group);
            }
        }
        const auto role = &NKikimrBlobStorage::TGroupInfo::TFailRealm::GetState;
        for (const auto& group : proposed.GetBlobStorageConfig().GetServiceSet().GetGroups()) {
            if (const auto it = managedGroups.find(group.GetGroupID()); it != managedGroups.end()) {
                const auto& existing = *it->second;
                bool sameRoles = std::ranges::equal(group.GetRings(), existing.GetRings(), std::ranges::equal_to{}, role, role);
                if (group.GetMirror3dcState() != existing.GetMirror3dcState() || !sameRoles) {
                    throw TExError() << "UpdateConfig cannot change mirror-3-dc state or realm roles for static group "
                        << group.GetGroupID();
                }
            }
        }
    }

    static std::optional<NGroupSyncer::TGroupReplicationInfo> GetStaticGroupReplicationInfo(
            const NKikimrBlobStorage::TGroupInfo& group, const TDataCenterStates& states,
            const THashMap<ui32, TString>& dataCenters) {
        auto step = PendingPolicyStep(group, states, dataCenters);
        if (!step && !RecoveringComplete(ReadMirror3dcConfiguration(group))) {
            return std::nullopt;
        }
        TIntrusivePtr<TBlobStorageGroupInfo> info = TBlobStorageGroupInfo::Parse(group, nullptr, nullptr);
        const TMirror3dcGroupState& state = info->GetMirror3dcState();
        NGroupSyncer::TGroupReplicationInfo result;
        result.PolicyStep = step;
        result.Generation = info->GroupGeneration;
        result.Topology = info->PickTopology();
        result.GroupState = state.State;
        result.States = state.FailRealmStates;
        for (ui32 i = 0; i < info->GetTotalVDisksNum(); ++i) {
            result.VDisks.push_back({info->GetVDiskId(i), info->GetActorId(i)});
        }
        return result;
    }

    bool ApplyStaticDataCenterStates(NKikimrBlobStorage::TStorageConfig *config,
            const NKikimrBlobStorage::TDataCenterStates& command) {
        auto states = ParseDataCenterStates(command);
        Y_ENSURE(states, states.error());
        std::expected<TDataCenterStates, TString> previous = ParseDataCenterStates(config->GetDataCenterStates());
        Y_ENSURE(previous, previous.error());
        return ApplyStaticDataCenterStates(config, *previous, *states);
    }

    bool ApplyStaticDataCenterStates(NKikimrBlobStorage::TStorageConfig *config,
            const TDataCenterStates& previous, const TDataCenterStates& nextStates) {
        auto dataCenters = GetNodeDataCenters(*config);
        auto *serviceSet = config->MutableBlobStorageConfig()->MutableServiceSet();
        bool dcQuorum = std::ranges::any_of(nextStates, [](const auto& item) {
            return item.second == NKikimrBlobStorage::TDataCenterState::EXCLUDED;
        });
        Y_ENSURE(!dcQuorum || serviceSet->GroupsSize(), "DC failover requires static mirror-3-dc groups");
        THashMap<TGroupId, ui32> generations;
        for (auto& group : *serviceSet->MutableGroups()) {
            if (!IsOrdinaryMirror3dcGroup(group)) {
                Y_ENSURE(!dcQuorum, "DC failover requires ordinary mirror-3-dc static groups");
                continue;
            }
            Y_ENSURE(group.RingsSize() == 3, "Static mirror-3-dc group must have three realms");
            TMirror3dcGroupConfiguration current = ReadMirror3dcConfiguration(group);
            const auto excluded = GetExcludedRealms(group, nextStates, dataCenters, dcQuorum);
            Y_ENSURE(IsValidMirror3dcGroupConfiguration(current), "Invalid static mirror-3-dc configuration");
            ui32 changes = 0;
            for (ui32 realm = 0; realm < 3; ++realm) {
                if (IsDown(current.Realms[realm]) == excluded[realm]) {
                    continue;
                }
                Y_ENSURE(++changes == 1, "Only one static fail realm may change availability at a time");
                auto next = excluded[realm] ? TakeDownFailRealm(current, realm) : ReturnFailRealm(current, realm);
                Y_ENSURE(next, "Invalid static mirror-3-dc transition");
                current = *next;
            }
            // Persist the target first. The group actor checks the surviving VDisks.
            if (changes && !ChangesMirror3dcInvariant(ReadMirror3dcConfiguration(group), current)) {
                Y_ENSURE(group.GetGroupGeneration() != Max<ui32>(), "Static group generation overflow");
                AdvanceStaticGroup(&group, current);
                generations.emplace(TGroupId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetGroupID),
                    group.GetGroupGeneration());
            }
        }
        UpdateStaticVDiskGenerations(serviceSet, generations);
        bool changed = !generations.empty() || !config->HasDataCenterStates() || previous != nextStates;
        if (changed) {
            *config->MutableDataCenterStates() = SerializeDataCenterStates(nextStates);
        }
        return changed;
    }

    void TDistributedConfigKeeper::RefreshStaticGroupRepairs() {
        if (!Scepter || !SelfManagementEnabled || !StorageConfig || !StorageConfig->GetGeneration()) {
            return StopStaticGroupRepairs();
        }

        const auto states = ParseDataCenterStates(StorageConfig->GetDataCenterStates());
        Y_ENSURE(states, states.error());
        const auto dataCenters = GetNodeDataCenters(*StorageConfig);
        THashMap<ui32, ui64> generations;
        for (const auto& group : StorageConfig->GetBlobStorageConfig().GetServiceSet().GetGroups()) {
            ui32 id = group.GetGroupID();
            if (!IsOrdinaryMirror3dcGroup(group) || group.RingsSize() != 3) {
                continue;
            }
            ui64 generation = StorageConfig->GetGeneration();
            if (auto it = StaticGroupRepairGenerations.find(id); it != StaticGroupRepairGenerations.end() && it->second == generation) {
                generations.emplace(id, generation);
                continue;
            }
            auto info = GetStaticGroupReplicationInfo(group, *states, dataCenters);
            if (!info) {
                continue;
            }
            if (!StaticGroupStateActor) {
                StaticGroupStateActor = Register(NGroupSyncer::CreateGroupStateActor(SelfId()));
            }
            auto update = NActors::MakeEventUnique<NGroupSyncer::TEvGroupState::TEvUpdate>(id);
            update->Info = std::move(info);
            Send(StaticGroupStateActor, update.release());
            generations.emplace(id, generation);
        }
        if (generations.empty()) {
            return StopStaticGroupRepairs();
        }
        for (const auto& [id, generation] : StaticGroupRepairGenerations) {
            if (!generations.contains(id)) {
                Send(StaticGroupStateActor, NActors::NewEvent<NGroupSyncer::TEvGroupState::TEvUpdate>(id));
            }
        }
        StaticGroupRepairGenerations = std::move(generations);
    }

    void TDistributedConfigKeeper::StopStaticGroupRepairs() {
        if (StaticGroupStateActor) {
            Send(std::exchange(StaticGroupStateActor, {}), new TEvents::TEvPoisonPill);
        }
        StaticGroupRepairGenerations.clear();
    }

    void TDistributedConfigKeeper::Handle(NGroupSyncer::TEvGroupState::TEvPropose::TPtr ev) {
        if (!StaticGroupStateActor || ev->Sender != StaticGroupStateActor) {
            return;
        }
        const auto& msg = *ev->Get();
        Invoke(TPromoteStaticGroup{ev->Sender, ev->Cookie, msg.GroupId, msg.Generation, msg.Next});
    }

    void TInvokeRequestHandlerActor::PromoteStaticGroup(const TPromoteStaticGroup& op) {
        RunCommonChecks();
        if (Self->StaticGroupStateActor != op.Sender) {
            throw TExRace() << "Static group repair coordinator changed";
        }
        auto config = *Self->StorageConfig;
        auto *ss = config.MutableBlobStorageConfig()->MutableServiceSet();
        for (auto& group : *ss->MutableGroups()) {
            if (group.GetGroupID() != op.GroupId) {
                continue;
            }
            if (group.GetGroupGeneration() != op.Generation) {
                throw TExRace() << "Static group generation changed";
            }
            const auto states = ParseDataCenterStates(config.GetDataCenterStates());
            Y_ENSURE(states, states.error());
            if (!IsOrdinaryMirror3dcGroup(group) || group.RingsSize() != 3) {
                throw TExRace() << "Static group is no longer managed";
            }
            auto next = PendingPolicyStep(group, *states, GetNodeDataCenters(config));
            if (!next) {
                next = RecoveringComplete(ReadMirror3dcConfiguration(group));
            }
            if (next != op.Next) {
                throw TExRace() << "Static group recovery target changed";
            }
            if (op.Generation == Max<ui32>()) {
                throw TExError() << "Static group generation overflow";
            }
            AdvanceStaticGroup(&group, op.Next);
            UpdateStaticVDiskGenerations(ss, {{TGroupId::FromValue(op.GroupId), group.GetGroupGeneration()}});
            return StartProposition(&config);
        }
        throw TExRace() << "Static group removed";
    }

    namespace {

        // Propagate new generation of the group to the bridge group state referencing it; the referencing bridge proxy
        // group gets its generation bumped too, unless this is an inline pile referencing itself.
        void UpdateBridgePileGeneration(NKikimrBlobStorage::TNodeWardenServiceSet *ss, TGroupId groupId) {
            std::optional<ui32> generation;
            for (const auto& group : ss->GetGroups()) {
                if (TGroupId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetGroupID) == groupId) {
                    generation.emplace(group.GetGroupGeneration());
                    break;
                }
            }
            Y_ABORT_UNLESS(generation);

            THashMap<TGroupId, ui32> bumpedInlineGroups;
            for (auto& group : *ss->MutableGroups()) {
                if (!group.HasBridgeGroupState()) {
                    continue;
                }
                bool updated = false;
                NBridge::ForEachGroupPile(group.MutableBridgeGroupState(), [&](TBridgePileId,
                        NKikimrBridge::TGroupState::TPile& pile) {
                    if (TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId) == groupId) {
                        pile.SetGroupGeneration(*generation);
                        updated = true;
                    }
                });
                if (updated) {
                    BumpBridgeProxyGeneration(&group, [&](TGroupId id) { return id == groupId; });
                    // The proxy may still contain the original pile's VDisks. Reassigning another pile bumps
                    // this physical group's generation too, including its self-reference and live VDisks.
                    const auto proxyId = TGroupId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetGroupID);
                    if (auto *inlinePile = NBridge::FindGroupPileByGroupId(group.MutableBridgeGroupState(), proxyId);
                            inlinePile && proxyId != groupId) {
                        inlinePile->SetGroupGeneration(group.GetGroupGeneration());
                        bumpedInlineGroups.emplace(proxyId, group.GetGroupGeneration());
                    }
                }
            }
            UpdateStaticVDiskGenerations(ss, bumpedInlineGroups);
        }

    }

    TDistributedConfigKeeper::TAllocateStaticGroupParams
    TDistributedConfigKeeper::BuildStaticGroupReassignParams(NKikimrBlobStorage::TStorageConfig *config,
                                                             const NKikimrBlobStorage::TBaseConfig *baseConfig,
                                                             const NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot::TReassignGroupDisk& command,
                                                             const NKikimrBlobStorage::TGroupInfo& group,
                                                             const NKikimrBlobStorage::TNodeWardenServiceSet& serviceSet,
                                                             TStaticGroupReassignments *reassignments) {
        const TVDiskID vdiskId = VDiskIDFromVDiskID(command.GetVDiskId());
        THashMap<TVDiskIdShort, NBsController::TPDiskId> replacedDisks;
        NBsController::TGroupMapper::TForbiddenPDisks forbiddenPDisks;

        for (const auto& vdisk : serviceSet.GetVDisks()) {
            const TVDiskID currentVDiskId = VDiskIDFromVDiskID(vdisk.GetVDiskID());
            if (!currentVDiskId.SameExceptGeneration(vdiskId)) {
                continue;
            }
            if (currentVDiskId == vdiskId) {
                NBsController::TPDiskId pdiskId;
                if (command.HasPDiskId()) {
                    const auto& target = command.GetPDiskId();
                    pdiskId = {target.GetNodeId(), target.GetPDiskId()};
                }
                replacedDisks.emplace(vdiskId, pdiskId);
            } else {
                Y_DEBUG_ABORT_UNLESS(vdisk.GetEntityStatus() == NKikimrBlobStorage::EEntityStatus::DESTROY || vdisk.HasDonorMode());
                const auto& location = vdisk.GetVDiskLocation();
                forbiddenPDisks.emplace(location.GetNodeID(), location.GetPDiskID());
            }
        }

        const TBridgePileId bridgePileId = TBridgePileId::FromProto(&group,
                                                                    &NKikimrBlobStorage::TGroupInfo::GetBridgePileId);
        const std::optional<TGroupId> bridgeProxyGroupId = group.HasBridgeProxyGroupId()
                                                           ? std::make_optional(TGroupId::FromProto(&group,
                                                                                                   &NKikimrBlobStorage::TGroupInfo::GetBridgeProxyGroupId))
                                                           : std::nullopt;

        return {
            .Config = config,
            .GroupId = vdiskId.GroupID,
            .GroupGeneration = vdiskId.GroupGeneration + 1,
            .GroupType = TBlobStorageGroupType(static_cast<TBlobStorageGroupType::EErasureSpecies>(group.GetErasureSpecies())),
            .ReplacedDisks = std::move(replacedDisks),
            .ForbiddenPDisks = std::move(forbiddenPDisks),
            .BaseConfig = baseConfig,
            .ConvertToDonor = command.GetConvertToDonor(),
            .IgnoreVSlotQuotaCheck = command.GetIgnoreVSlotQuotaCheck(),
            .LayoutPolicy = NBsController::TGroupLayoutPolicy::FromFlags(command.GetIgnoreGroupLayoutChecks(),
                                                                         !command.GetFromSelfHeal()),
            .AllowUnusableDisks = command.GetAllowUnusableDisks(),
            .SettleOnlyOnOperationalDisks = command.GetSettleOnlyOnOperationalDisks(),
            .IsSelfHealReasonDecommit = command.GetIsSelfHealReasonDecommit(),
            .PreferLessOccupiedRack = command.GetPreferLessOccupiedRack(),
            .WithAttentionToReplication = command.GetWithAttentionToReplication(),
            .UseSelfHealLocalPolicy = command.GetUseSelfHealLocalPolicy(),
            .TryToRelocateBrokenDisksLocallyFirst = command.GetTryToRelocateBrokenDisksLocallyFirst(),
            .BridgePileId = bridgePileId,
            .BridgeProxyGroupId = bridgeProxyGroupId,
            .ApplySelfHealNodeAllowList = command.GetFromSelfHeal(),
            .Reassignments = reassignments,
        };
    }

    void TInvokeRequestHandlerActor::ReassignGroupDisk(const TQuery::TReassignGroupDisk& cmd) {
        RunCommonChecks();

        if (cmd.GetFromSelfHeal() && !Self->StorageConfig->GetSelfManagementConfig().GetAutomaticStaticGroupManagement()) {
            throw TExError() << "Operation forbidden: automatic static group management disabled";
        }

        bool found = false;
        const TVDiskID vdiskId = VDiskIDFromVDiskID(cmd.GetVDiskId());
        for (const auto& group : Self->StorageConfig->GetBlobStorageConfig().GetServiceSet().GetGroups()) {
            if (group.GetGroupID() == vdiskId.GroupID.GetRawId()) {
                if (group.GetGroupGeneration() != vdiskId.GroupGeneration) {
                    throw TExError() << "Group generation mismatch"
                        << " GroupId# " << group.GetGroupID()
                        << " Generation# " << group.GetGroupGeneration()
                        << " VDiskId# " << vdiskId;
                }
                if (vdiskId.FailRealm >= group.RingsSize() || vdiskId.FailDomain >= group.GetRings(vdiskId.FailRealm).FailDomainsSize()
                    || vdiskId.VDisk >= group.GetRings(vdiskId.FailRealm)
                            .GetFailDomains(vdiskId.FailDomain).VDiskLocationsSize()) {
                    throw TExError() << "VDiskId# " << vdiskId << " not found in group";
                }
                found = true;
                if (!cmd.GetIgnoreGroupFailModelChecks()) {
                    IssueVStatusQueries(group);
                }
                break;
            }
        }
        if (!found) {
            throw TExError() << "GroupId# " << vdiskId.GroupID << " not found";
        }

        WaitingForReassignInputs = true;
        HandleFailoverQueued();
        Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), NActors::NewEvent<TEvNodeWardenQueryBaseConfig>());
    }

    void TInvokeRequestHandlerActor::IssueVStatusQueries(const NKikimrBlobStorage::TGroupInfo& group) {
        TStringStream err;
        GroupInfo = TBlobStorageGroupInfo::Parse(group, nullptr, &err);
        if (!GroupInfo) {
            throw TExError() << "Failed to parse group info: " << err.Str();
        }
        SuccessfulVDisks.emplace(&GroupInfo->GetTopology());

        for (ui32 i = 0; i < GroupInfo->GetTotalVDisksNum(); ++i) {
            IssueVStatusQuery(GroupInfo->GetActorId(i), GroupInfo->GetVDiskId(i));
        }
    }

    void TInvokeRequestHandlerActor::IssueVStatusQuery(TActorId actorId, TVDiskID vdiskId) {
        if (PendingVDiskIds.empty()) {
            TActivationContext::Schedule(TDuration::Seconds(30), IEventHandle::Create(TEvents::TSystem::Wakeup, 0,
                SelfId(), {}, nullptr, VStatusTimeoutCookie));
        }
        ActorToVDisk.emplace(actorId, vdiskId);
        PendingVDiskIds.emplace(vdiskId);

        const ui32 nodeId = actorId.NodeId();
        if (nodeId == SelfId().NodeId()) {
            SendVStatusQuery(actorId, vdiskId);
        } else {
            NodeToVDisk.emplace(nodeId, vdiskId);
            const auto [it, inserted] = Subscriptions.try_emplace(nodeId);
            if (it->second) {
                SendVStatusQuery(actorId, vdiskId, it->second);
            } else {
                VStatusQueriesAwaitingConnection[nodeId].emplace_back(actorId, vdiskId);
            }
            if (inserted) {
                Send(TActivationContext::InterconnectProxy(nodeId), NActors::NewEvent<TEvInterconnect::TEvConnectNode>());
            }
        }
    }

    void TInvokeRequestHandlerActor::SendVStatusQuery(TActorId actorId, TVDiskID vdiskId, TActorId sessionId) {
        YDB_LOG_DEBUG("Sending TEvVStatus",
            {"marker", "NWDC73"},
            {"selfId", SelfId()},
            {"VDiskId", vdiskId},
            {"actorId", actorId});

        auto ev = IEventHandle::CreateUnique(actorId, SelfId(), new TEvBlobStorage::TEvVStatus(vdiskId), IEventHandle::FlagTrackDelivery);
        if (sessionId) {
            ev->Rewrite(TEvInterconnect::EvForward, sessionId);
        }
        TActivationContext::Send(std::move(ev));
    }

    void TInvokeRequestHandlerActor::SendPendingVStatusQueries(ui32 nodeId, TActorId sessionId) {
        if (const auto it = VStatusQueriesAwaitingConnection.find(nodeId); it != VStatusQueriesAwaitingConnection.end()) {
            auto queries = std::move(it->second);
            VStatusQueriesAwaitingConnection.erase(it);
            for (const auto& [actorId, vdiskId] : queries) {
                SendVStatusQuery(actorId, vdiskId, sessionId);
            }
        }
    }

    void TInvokeRequestHandlerActor::Handle(TEvBlobStorage::TEvVStatusResult::TPtr ev) {
        const auto& record = ev->Get()->Record;
        const TVDiskID vdiskId = VDiskIDFromVDiskID(record.GetVDiskID());
        YDB_LOG_DEBUG("TEvVStatusResult",
            {"marker", "NWDC74"},
            {"selfId", SelfId()},
            {"record", record},
            {"VDiskId", vdiskId});
        if (DropAllDonorsBase) {
            const auto& slot = std::get<TInvokeExternalOperation>(Query).Command.GetDropDonor().GetVSlotId();
            if (PendingVDiskIds.empty() || ev->Sender.NodeId() != slot.GetNodeId()) {
                return;
            }
            if (!PendingVDiskIds.erase(vdiskId) || Self->StorageConfig != DropAllDonorsBase) {
                throw TExRace() << "Donor recipient changed while checking its status";
            }
            if (record.GetStatus() != NKikimrProto::OK || record.GetIsReadOnly()
                    || !record.GetJoinedGroup() || !record.GetDurabilityReplicated()) {
                throw TExRace() << "The donor recipient has not confirmed durable replication";
            }
            return StartProposition(&ProposedStorageConfig);
        }
        if (!PendingVDiskIds.erase(vdiskId)) {
            return;
        }
        if (record.GetJoinedGroup() && record.GetReplicated()) {
            *SuccessfulVDisks |= {&GroupInfo->GetTopology(), vdiskId};
        }
        CheckReassignGroupDisk();
    }

    void TInvokeRequestHandlerActor::Handle(TEvents::TEvUndelivered::TPtr ev) {
        if (const auto it = ActorToVDisk.find(ev->Sender); it != ActorToVDisk.end()) {
            Y_ABORT_UNLESS(ev->Get()->SourceType == TEvBlobStorage::EvVStatus);
            OnVStatusError(it->second);
        }
    }

    void TInvokeRequestHandlerActor::OnVStatusError(TVDiskID vdiskId) {
        if (!PendingVDiskIds.erase(vdiskId)) {
            return;
        }
        if (DropAllDonorsBase) {
            throw TExRace() << "Could not obtain the donor recipient status";
        }
        CheckReassignGroupDisk();
    }

    void TInvokeRequestHandlerActor::Handle(TEvNodeWardenBaseConfig::TPtr ev) {
        if (const auto& error = ev->Get()->ErrorReason) {
            // static groups can't be placed without knowing PDisks of BSC, they would get conflicting ones otherwise
            throw TExError() << "Can't get base config: " << *error;
        }
        BaseConfig.emplace(std::move(ev->Get()->BaseConfig));
        if (BridgePileOpPileId) {
            AddBridgePileWithBaseConfig();
        } else {
            CheckReassignGroupDisk();
        }
    }

    void TInvokeRequestHandlerActor::CheckReassignGroupDisk() {
        if (BaseConfig && PendingVDiskIds.empty()) {
            HandleFailoverQueued();
            WaitingForReassignInputs = false;
            ReassignGroupDiskExecute();
        }
    }

    void TInvokeRequestHandlerActor::ReassignGroupDiskExecute() {
        RunCommonChecks();

        if (!Self->SelfManagementEnabled) {
            throw TExError() << "Self-management is not enabled";
        }

        auto *op = std::get_if<TInvokeExternalOperation>(&Query);
        Y_ABORT_UNLESS(op);
        const auto& record = op->Command;
        const auto& cmd = record.GetReassignGroupDisk();

        YDB_LOG_DEBUG("ReassignGroupDiskExecute",
            {"marker", "NWDC75"},
            {"selfId", SelfId()});

        const TVDiskID vdiskId = VDiskIDFromVDiskID(cmd.GetVDiskId());

        if (SuccessfulVDisks) {
            TBlobStorageGroupInfo::TGroupVDisks failedVDisks(&GroupInfo->GetTopology());
            for (const auto& vslot : BaseConfig->GetVSlot()) {
                if (vslot.GetGroupId() != vdiskId.GroupID.GetRawId() || vslot.GetGroupGeneration() != vdiskId.GroupGeneration) {
                    continue;
                }
                if (!vslot.GetReady()) {
                    const auto groupId = TGroupId::FromProto(&vslot, &NKikimrBlobStorage::TBaseConfig::TVSlot::GetGroupId);
                    const TVDiskID failedVDiskId(groupId, vslot.GetGroupGeneration(), vslot.GetFailRealmIdx(),
                        vslot.GetFailDomainIdx(), vslot.GetVDiskIdx());
                    failedVDisks |= {&GroupInfo->GetTopology(), failedVDiskId};
                }
            }
            const auto& topology = GroupInfo->GetTopology();

            auto check = [&](auto failed, const char *base) {
                const bool wasDegraded = TBlobStorageGroupInfo::IsDegraded(failed)
                    && TBlobStorageGroupInfo::CheckGeometryFailModelForGroup(failed);
                failed |= {&topology, vdiskId};

                if (!TBlobStorageGroupInfo::CheckGeometryFailModelForGroup(failed)) {
                    throw TExError() << "ReassignGroupDisk would render group inoperable (" << base << ')';
                } else if (!cmd.GetIgnoreDegradedGroupsChecks() && !wasDegraded
                        && TBlobStorageGroupInfo::IsDegraded(failed)) {
                    throw TExError() << "ReassignGroupDisk would drive group into degraded state (" << base << ')';
                }
            };

            check(~SuccessfulVDisks.value(), "polling");
            check(failedVDisks, "BS_CONTROLLER state");
        }

        NKikimrBlobStorage::TStorageConfig config = *Self->StorageConfig;

        if (!config.HasBlobStorageConfig()) {
            throw TExError() << "No BlobStorageConfig defined";
        }
        const auto& bsConfig = config.GetBlobStorageConfig();

        if (!bsConfig.HasServiceSet()) {
            throw TExError() << "No ServiceSet defined";
        }
        const auto& ss = bsConfig.GetServiceSet();

        for (const auto& group : ss.GetGroups()) {
            if (group.GetGroupID() == vdiskId.GroupID.GetRawId()) {
                CheckBridgedPartDataRestorable(config, group, vdiskId);

                TDistributedConfigKeeper::TStaticGroupReassignments reassignments;
                try {
                    Self->AllocateStaticGroup(BuildStaticGroupReassignParams(&config, &BaseConfig.value(), cmd, group, ss,
                                                                             &reassignments));
                } catch (const TExConfigError& ex) {
                    YDB_LOG_NOTICE("ReassignGroupDisk failed to allocate group",
                        {"marker", "NWDC76"},
                        {"selfId", SelfId()},
                        {"config", config},
                        {"baseConfig", *BaseConfig},
                        {"error", ex.what()});
                    throw TExError() << "Failed to allocate group: " << ex.what();
                }

                UpdateBridgePileGeneration(config.MutableBlobStorageConfig()->MutableServiceSet(), vdiskId.GroupID);

                const auto it = reassignments.find(vdiskId);
                if (it == reassignments.end() || !it->second.SourceSlotId || !it->second.TargetSlotId) {
                    throw TExError() << "Failed to obtain reassigned VSlotIds";
                }
                auto& result = ReassignGroupDiskResult.emplace();
                result.MutableSourceSlotId()->CopyFrom(*it->second.SourceSlotId);
                result.MutableTargetSlotId()->CopyFrom(*it->second.TargetSlotId);

                return StartProposition(&config);
            }
        }

        throw TExError() << "Group not found";
    }

    void TInvokeRequestHandlerActor::CheckBridgedPartDataRestorable(const NKikimrBlobStorage::TStorageConfig& config,
            const NKikimrBlobStorage::TGroupInfo& group, TVDiskID vdiskId) {
        if (!config.HasClusterState()) {
            return;
        }
        const auto& clusterState = config.GetClusterState();
        const auto groupId = TGroupId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetGroupID);
        std::optional<TBridgePileId> bridgePileId;
        const NKikimrBridge::TGroupState *proxyState = nullptr;
        for (const auto& proxyGroup : config.GetBlobStorageConfig().GetServiceSet().GetGroups()) {
            if (proxyGroup.HasBridgeGroupState()) {
                NBridge::FindGroupPile(proxyGroup.GetBridgeGroupState(), [&](TBridgePileId id,
                        const NKikimrBridge::TGroupState::TPile& pile) {
                    if (TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId) == groupId) {
                        bridgePileId.emplace(id);
                        proxyState = &proxyGroup.GetBridgeGroupState();
                        return true;
                    }
                    return false;
                });
            }
        }
        if (!bridgePileId) {
            return; // not a part of the bridged group
        }
        // the part of the pile taking part in data quorum keeps its sync stage, and the pile its state, whatever
        // happens to its VDisks, so it is trusted with the data it has lost then; the part of the pile out of data
        // quorum gets reset and resynced when the pile gets back
        const auto state = NBridge::GetPileState(clusterState, *bridgePileId);
        if (!NBridge::PileStateTraits(state).RequiresDataQuorum) {
            return;
        }
        // the data lost by the part is lost by the group when there is no other part to resync it from, like in the
        // cluster of a single pile; the usual checks of the request decide then
        if (!NBridge::FindGroupPile(*proxyState, [&](TBridgePileId id, const NKikimrBridge::TGroupState::TPile& part) {
                    return id != *bridgePileId &&
                        NBridge::GetPileState(clusterState, id) == NKikimrBridge::TClusterState::SYNCHRONIZED &&
                        part.GetStage() == NKikimrBridge::TGroupState::SYNCED;
                })) {
            return;
        }

        TStringStream err;
        const auto info = TBlobStorageGroupInfo::Parse(group, nullptr, &err);
        if (!info) {
            throw TExError() << "Failed to parse group info: " << err.Str();
        }
        const auto& topology = info->GetTopology();
        // the replacing VDisk has no data of its own, even with the donor: the one being replaced may be unreadable;
        // the VDisks not ready may miss data too
        TBlobStorageGroupInfo::TGroupVDisks dataless(&topology, vdiskId);
        Y_ABORT_UNLESS(BaseConfig);
        for (const auto& vslot : BaseConfig->GetVSlot()) {
            if (vslot.GetGroupId() == vdiskId.GroupID.GetRawId() && vslot.GetGroupGeneration() == vdiskId.GroupGeneration &&
                    !vslot.GetReady()) {
                dataless |= {&topology, TVDiskIdShort(vslot.GetFailRealmIdx(), vslot.GetFailDomainIdx(),
                    vslot.GetVDiskIdx())};
            }
        }
        if (!TBlobStorageGroupInfo::CheckGeometryFailModelForGroup(dataless)) {
            const TString pileName = Self->BridgeInfo && bridgePileId->GetPileIndex() < Self->BridgeInfo->Piles.size()
                ? Self->BridgeInfo->Piles[bridgePileId->GetPileIndex()].Name
                : TString();
            throw TExError() << "GroupId# " << groupId << " is the part of the bridged group in the '" << pileName
                << "' pile being " << NKikimrBridge::TClusterState::EPileState_Name(state)
                << ", the reassignment would leave it unable to restore its data from its pile."
                " Take the pile out and rejoin it to resync the part from another pile";
        }
    }

    void TInvokeRequestHandlerActor::StaticVDiskSlain(const TQuery::TStaticVDiskSlain& cmd) {
        HandleDropDonorAndSlain(VDiskIDFromVDiskID(cmd.GetVDiskId()), cmd.GetVSlotId(), false);
    }

    void TInvokeRequestHandlerActor::DropDonor(const TQuery::TDropDonor& cmd) {
        HandleDropDonorAndSlain(VDiskIDFromVDiskID(cmd.GetVDiskId()), cmd.GetVSlotId(), true);
    }

    void TInvokeRequestHandlerActor::HandleDropDonorAndSlain(TVDiskID vdiskId, const NKikimrBlobStorage::TVSlotId& vslotId, bool isDropDonor) {
        RunCommonChecks();

        NKikimrBlobStorage::TStorageConfig config = *Self->StorageConfig;

        if (!config.HasBlobStorageConfig()) {
            throw TExError() << "No BlobStorageConfig defined";
        }
        auto *bsConfig = config.MutableBlobStorageConfig();

        if (!bsConfig->HasServiceSet()) {
            throw TExError() << "No ServiceSet defined";
        }
        auto *ss = bsConfig->MutableServiceSet();

        auto matchesSlot = [&](const auto& loc) {
            return loc.GetNodeID() == vslotId.GetNodeId() && loc.GetPDiskID() == vslotId.GetPDiskId()
                && loc.GetVDiskSlotID() == vslotId.GetVSlotId();
        };
        bool changes = false;
        bool slotReused = false;

        ui32 actualGroupGeneration = 0;
        for (const auto& group : ss->GetGroups()) {
            if (group.GetGroupID() == vdiskId.GroupID.GetRawId()) {
                actualGroupGeneration = group.GetGroupGeneration();
                break;
            }
        }
        // the group may have been removed along with the pile it was a part of, then its VDisks are destroyed ones
        const bool groupRemoved = !actualGroupGeneration;
        if (groupRemoved && isDropDonor) {
            throw TExError() << "Group not found";
        }
        if (!groupRemoved && vdiskId.GroupGeneration >= actualGroupGeneration) {
            // A node may have applied the replacement config before the newly elected root has recovered it.
            // Keep the slot intact and let the sender retry after the root catches up.
            throw TExRace() << "Static VDisk report is ahead of current group configuration VDiskId# " << vdiskId
                << " ActualGroupGeneration# " << actualGroupGeneration;
        }

        if (isDropDonor && !vdiskId.GroupGeneration) {
            const TVDiskID activeId(vdiskId.GroupID, actualGroupGeneration, vdiskId);
            auto& disks = *ss->MutableVDisks();
            auto active = std::ranges::find_if(disks, [&](const auto& disk) {
                return !disk.HasDonorMode() && disk.GetEntityStatus() != NKikimrBlobStorage::EEntityStatus::DESTROY
                    && VDiskIDFromVDiskID(disk.GetVDiskID()) == activeId;
            });
            if (active == disks.end() || !matchesSlot(active->GetVDiskLocation())) {
                if (Self->ConfigRecoveryScheduled) {
                    throw TExRace() << "Cannot verify donor recipient slot until configuration recovery completes";
                }
                return Finish(TResult::OK, std::nullopt);
            }
            if (!active->DonorsSize()) {
                if (!config.GetGeneration()) {
                    return Finish(TResult::OK, std::nullopt);
                }
                return StartCommitConfirmation();
            }

            THashSet<TVDiskID> donors;
            for (const auto& donor : active->GetDonors()) {
                donors.insert(VDiskIDFromVDiskID(donor.GetVDiskId()));
            }
            active->ClearDonors();
            for (auto& disk : disks) {
                if (disk.HasDonorMode() && disk.GetEntityStatus() != NKikimrBlobStorage::EEntityStatus::DESTROY
                        && donors.contains(VDiskIDFromVDiskID(disk.GetVDiskID()))) {
                    disk.ClearDonorMode();
                    disk.SetEntityStatus(NKikimrBlobStorage::EEntityStatus::DESTROY);
                }
            }
            DropAllDonorsBase = Self->StorageConfig;
            ProposedStorageConfig.Swap(&config);
            return IssueVStatusQuery(MakeBlobStorageVDiskID(vslotId.GetNodeId(), vslotId.GetPDiskId(), vslotId.GetVSlotId()), activeId);
        }

        for (size_t i = 0; i < ss->VDisksSize(); ++i) {
            if (const auto& vdisk = ss->GetVDisks(i); vdisk.HasVDiskID() && vdisk.HasVDiskLocation()) {
                const TVDiskID currentVDiskId = VDiskIDFromVDiskID(vdisk.GetVDiskID());
                const bool samePosition = currentVDiskId.SameExceptGeneration(vdiskId);
                slotReused |= currentVDiskId != vdiskId && matchesSlot(vdisk.GetVDiskLocation());
                if (!samePosition) {
                    continue; // definitely incorrect group or position in group
                }
                if (!isDropDonor && currentVDiskId != vdiskId) {
                    continue;
                }
                if (isDropDonor && vdisk.GetEntityStatus() == NKikimrBlobStorage::EEntityStatus::DESTROY) {
                    continue; // dropping donor and this entity is already destroyed
                }

                if (isDropDonor && !vdisk.HasDonorMode()) {
                    // this is the active disk and we want to drop its donor
                    Y_ABORT_UNLESS(currentVDiskId.GroupGeneration == actualGroupGeneration);
                    auto *m = ss->MutableVDisks(i);
                    for (size_t k = 0; k < m->DonorsSize(); ++k) {
                        const auto& donor = m->GetDonors(k);
                        if (VDiskIDFromVDiskID(donor.GetVDiskId()) == vdiskId && matchesSlot(donor.GetVDiskLocation())) {
                            m->MutableDonors()->DeleteSubrange(k, 1);
                            changes = true;
                            break;
                        }
                    }
                    continue;
                }

                if (!matchesSlot(vdisk.GetVDiskLocation())) {
                    continue; // doesn't match our pdisk
                }

                if (groupRemoved && vdisk.GetEntityStatus() != NKikimrBlobStorage::EEntityStatus::DESTROY) {
                    continue; // VDisk of the removed group can only be a destroyed one
                }

                // this must be the obsolete disk (donor has generation from the past, destroyed disks too)
                Y_ABORT_UNLESS(groupRemoved || currentVDiskId.GroupGeneration < actualGroupGeneration);

                if (!isDropDonor) {
                    // destroying slot on this disk
                    ss->MutableVDisks()->DeleteSubrange(i--, 1);
                    changes = true;
                } else {
                    Y_ABORT_UNLESS(vdisk.HasDonorMode()); // we have already checked this case by now
                    if (vdiskId == currentVDiskId) {
                        // sign up this entity for destruction
                        auto *m = ss->MutableVDisks(i);
                        m->ClearDonorMode();
                        m->SetEntityStatus(NKikimrBlobStorage::EEntityStatus::DESTROY);
                        changes = true;
                    }
                }
            }
        }

        if (!changes) {
            if (!slotReused && config.GetGeneration()) {
                return StartCommitConfirmation();
            }
            return Finish(TResult::OK, std::nullopt);
        }

        bool unusedPDisk = true;
        for (const auto& vdisk : ss->GetVDisks()) {
            if (vdisk.HasVDiskLocation()) {
                const auto& loc = vdisk.GetVDiskLocation();
                if (loc.GetNodeID() == vslotId.GetNodeId() && loc.GetPDiskID() == vslotId.GetPDiskId()) {
                    unusedPDisk = false;
                    break;
                }
            }
        }
        if (unusedPDisk) {
            for (size_t i = 0; i < ss->PDisksSize(); ++i) {
                if (const auto& pdisk = ss->GetPDisks(i); pdisk.HasNodeID() && pdisk.HasPDiskID() &&
                        pdisk.GetNodeID() == vslotId.GetNodeId() && pdisk.GetPDiskID() == vslotId.GetPDiskId()) {
                    ss->MutablePDisks()->DeleteSubrange(i, 1);
                    break;
                }
            }
        }

        StartProposition(&config);
    }

} // NKikimr::NStorage
