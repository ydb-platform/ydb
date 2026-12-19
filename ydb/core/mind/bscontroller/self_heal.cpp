#include "self_heal.h"
#include "impl.h"
#include "config.h"
#include "group_geometry_info.h"
#include "group_layout_checker.h"
#include "layout_helpers.h"

#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>
#include <ydb/core/debug_tools/operation_log.h>

#include <functional>
#include <set>

#define YDB_LOG_THIS_FILE_COMPONENT BS_SELFHEAL

namespace NKikimr::NBsController {
    enum class EGroupRepairOperation : ui8 {
        SelfHeal = 0,
        GroupLayoutSanitizer,
        TargetLocationMigration,
    };

    enum {
        EvReassignerDone = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
    };

    struct TEvReassignerDone : TEventLocal<TEvReassignerDone, EvReassignerDone> {
        TGroupId GroupId;
        bool Success;
        EGroupRepairOperation Operation;
        TString ErrorReason;
        ui64 ConfigTxSeqNo;

        TEvReassignerDone(TGroupId groupId, bool success, EGroupRepairOperation operation, ui64 configTxSeqNo, TString errorReason = "")
            : GroupId(groupId)
            , Success(success)
            , Operation(operation)
            , ErrorReason(errorReason)
            , ConfigTxSeqNo(configTxSeqNo)
        {}
    };

    class TReassignerActor : public TActorBootstrapped<TReassignerActor> {
        const TActorId ControllerId;
        TActorId SelfHealId; // filled on bootstrap
        const TGroupId GroupId;
        const TEvControllerUpdateSelfHealInfo::TGroupContent Group;
        const EGroupRepairOperation Operation;
        const std::optional<TVDiskID> VDiskToReplace;
        std::shared_ptr<TBlobStorageGroupInfo::TTopology> Topology;
        TBlobStorageGroupInfo::TGroupVDisks FailedGroupDisks;
        const bool IsSelfHealReasonDecommit;
        const bool IgnoreDegradedGroupsChecks;
        const bool DonorMode;
        const bool PreferLessOccupiedRack;
        const bool WithAttentionToReplication;
        const bool UseSelfHealLocalPolicy;
        const bool TryToRelocateBrokenDisksLocallyFirst;
        THashSet<TVDiskID> PendingVDisks;
        THashMap<TActorId, TVDiskID> ActorToDiskMap;
        THashMap<TNodeId, TVector<TVDiskID>> NodeToDiskMap;

    public:
        TReassignerActor(TActorId controllerId, TGroupId groupId, TEvControllerUpdateSelfHealInfo::TGroupContent group,
                EGroupRepairOperation operation, std::optional<TVDiskID> vdiskToReplace,
                std::shared_ptr<TBlobStorageGroupInfo::TTopology> topology,
                bool isSelfHealReasonDecommit, bool ignoreDegradedGroupsChecks, bool donorMode, bool preferLessOccupiedRack,
                bool withAttentionToReplication,
                bool useSelfHealLocalPolicy, bool tryToRelocateBrokenDisksLocallyFirst)
            : ControllerId(controllerId)
            , GroupId(groupId)
            , Group(std::move(group))
            , Operation(operation)
            , VDiskToReplace(vdiskToReplace)
            , Topology(std::move(topology))
            , FailedGroupDisks(Topology.get())
            , IsSelfHealReasonDecommit(isSelfHealReasonDecommit)
            , IgnoreDegradedGroupsChecks(ignoreDegradedGroupsChecks)
            , DonorMode(donorMode)
            , PreferLessOccupiedRack(preferLessOccupiedRack)
            , WithAttentionToReplication(withAttentionToReplication)
            , UseSelfHealLocalPolicy(useSelfHealLocalPolicy)
            , TryToRelocateBrokenDisksLocallyFirst(tryToRelocateBrokenDisksLocallyFirst)
        {}

        void Bootstrap(const TActorId& parent) {
            SelfHealId = parent;
            TDuration timeout = TDuration::Seconds(60);
            if (Operation == EGroupRepairOperation::TargetLocationMigration) {
                // Yield the reassigner to repairs before the next migration scan.
                timeout = TDuration::Seconds(5);
            }
            Become(&TThis::StateFunc, timeout, new TEvents::TEvWakeup);

            YDB_LOG_DEBUG("Reassigner starting",
                {"marker", "BSSH01"},
                {"groupId", GroupId});

            for (const auto& [vdiskId, vdisk] : Group.VDisks) {
                if (Operation == EGroupRepairOperation::SelfHeal && vdiskId == *VDiskToReplace) {
                    FailedGroupDisks |= {Topology.get(), vdiskId};
                    continue; // skip disk we are going to replcate -- it will be wiped out anyway
                }

                // send TEvVStatus message to disk
                const auto& l = vdisk.Location;
                const TActorId& vdiskActorId = MakeBlobStorageVDiskID(l.NodeId, l.PDiskId, l.VSlotId);
                Send(vdiskActorId, new TEvBlobStorage::TEvVStatus(vdiskId), IEventHandle::MakeFlags(0,
                    IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession));
                ActorToDiskMap.emplace(vdiskActorId, vdiskId);
                NodeToDiskMap[l.NodeId].push_back(vdiskId);
                PendingVDisks.insert(vdiskId);
            }

            if (!PendingVDisks) {
                ProcessResult();
            }
        }

        void ProcessVDiskReply(const TVDiskID& vdiskId, bool diskIsOk) {
            YDB_LOG_DEBUG("Reassigner ProcessVDiskReply",
                {"marker", "BSSH02"},
                {"groupId", GroupId},
                {"VDiskId", vdiskId},
                {"diskIsOk", diskIsOk});
            if (PendingVDisks.erase(vdiskId)) {
                if (!diskIsOk) {
                    FailedGroupDisks |= {Topology.get(), vdiskId};
                }
                if (!PendingVDisks) {
                    ProcessResult();
                }
            }
        }

        void Handle(TEvBlobStorage::TEvVStatusResult::TPtr& ev) {
            const auto& record = ev->Get()->Record;
            YDB_LOG_DEBUG("Reassigner TEvVStatusResult",
                {"marker", "BSSH03"},
                {"groupId", GroupId},
                {"status", record.GetStatus()},
                {"joinedGroup", record.GetJoinedGroup()},
                {"replicated", record.GetReplicated()});

            bool diskIsOk = false;
            if (record.GetStatus() == NKikimrProto::RACE) {
                return Finish(false, 0, "Race occured"); // group reconfigured while we were querying it
            } else if (record.GetStatus() == NKikimrProto::OK) {
                diskIsOk = record.GetJoinedGroup() && record.GetReplicated();
            }
            ProcessVDiskReply(VDiskIDFromVDiskID(record.GetVDiskID()), diskIsOk);
        }

        void Handle(TEvInterconnect::TEvNodeConnected::TPtr&) {} // not interesting

        void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
            YDB_LOG_DEBUG("Reassigner TEvNodeDisconnected",
                {"marker", "BSSH04"},
                {"groupId", GroupId},
                {"nodeId", ev->Get()->NodeId});
            for (const auto& vdiskId : NodeToDiskMap[ev->Get()->NodeId]) {
                ProcessVDiskReply(vdiskId, false);
            }
        }

        void Handle(TEvents::TEvUndelivered::TPtr& ev) {
            auto it = ActorToDiskMap.find(ev->Sender);
            Y_ABORT_UNLESS(it != ActorToDiskMap.end());
            YDB_LOG_DEBUG("Reassigner TEvUndelivered",
                {"marker", "BSSH05"},
                {"groupId", GroupId},
                {"sender", ev->Sender},
                {"VDiskId", it->second});
            ProcessVDiskReply(it->second, false);
            ActorToDiskMap.erase(it);
        }

        void ProcessResult() {
            if (!TBlobStorageGroupInfo::CheckGeometryFailModelForGroup(FailedGroupDisks)) {
                YDB_LOG_DEBUG("Reassigner ProcessResult quorum checker failed",
                    {"marker", "BSSH06"},
                    {"groupId", GroupId});
                return Finish(false, 0, "Reassigner ProcessResult quorum checker failed"); // this change will render group unusable
            }

            if (Operation != EGroupRepairOperation::SelfHeal && FailedGroupDisks) {
                YDB_LOG_DEBUG("Cannot reconfigure group with non-operational disks",
                    {"marker", "BSSH10"},
                    {"groupId", GroupId});
                return Finish(false, 0, "Cannot reconfigure group with non-operational disks");
            }

            if (VDiskToReplace && TGroupID(VDiskToReplace->GroupID).ConfigurationType() == EGroupConfigurationType::Static) {
                // special treat for static groups
                auto ev = std::make_unique<NStorage::TEvNodeConfigInvokeOnRoot>();
                auto& record = ev->Record;
                auto *cmd = record.MutableReassignGroupDisk();
                VDiskIDFromVDiskID(*VDiskToReplace, cmd->MutableVDiskId());
                cmd->SetConvertToDonor(DonorMode);
                cmd->SetAllowUnusableDisks(true);
                cmd->SetSettleOnlyOnOperationalDisks(true);
                cmd->SetIsSelfHealReasonDecommit(IsSelfHealReasonDecommit);
                cmd->SetFromSelfHeal(true);
                cmd->SetPreferLessOccupiedRack(PreferLessOccupiedRack);
                cmd->SetWithAttentionToReplication(WithAttentionToReplication);
                cmd->SetUseSelfHealLocalPolicy(UseSelfHealLocalPolicy);
                cmd->SetTryToRelocateBrokenDisksLocallyFirst(TryToRelocateBrokenDisksLocallyFirst);
                Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), ev.release());
                return;
            }

            auto ev = MakeHolder<TEvBlobStorage::TEvControllerConfigRequest>();
            auto& record = ev->Record;
            auto *request = record.MutableRequest();
            request->SetIgnoreGroupReserve(true);
            request->SetSettleOnlyOnOperationalDisks(true);
            request->SetIsSelfHealReasonDecommit(IsSelfHealReasonDecommit);
            if (IgnoreDegradedGroupsChecks) {
                request->SetIgnoreDegradedGroupsChecks(IgnoreDegradedGroupsChecks);
            }
            request->SetAllowUnusableDisks(true);
            if (VDiskToReplace) {
                ev->SelfHeal = Operation == EGroupRepairOperation::SelfHeal;
                ev->TargetLocationMigration = Operation == EGroupRepairOperation::TargetLocationMigration;
                auto *cmd = request->AddCommand()->MutableReassignGroupDisk();
                cmd->SetGroupId(VDiskToReplace->GroupID.GetRawId());
                cmd->SetGroupGeneration(VDiskToReplace->GroupGeneration);
                cmd->SetFailRealmIdx(VDiskToReplace->FailRealm);
                cmd->SetFailDomainIdx(VDiskToReplace->FailDomain);
                cmd->SetVDiskIdx(VDiskToReplace->VDisk);
                cmd->SetPreferLessOccupiedRack(PreferLessOccupiedRack);
                cmd->SetWithAttentionToReplication(WithAttentionToReplication);
            } else {
                ev->GroupLayoutSanitizer = true;
                auto *cmd = request->AddCommand()->MutableSanitizeGroup();
                cmd->SetGroupId(GroupId.GetRawId());
            }

            Send(ControllerId, ev.Release());
        }

        void Handle(TEvBlobStorage::TEvControllerConfigResponse::TPtr& ev) {
            const auto& record = ev->Get()->Record;
            if (!record.GetResponse().GetSuccess()) {
                YDB_LOG_WARN("Reassigner ReassignGroupDisk request failed",
                    {"marker", "BSSH07"},
                    {"groupId", GroupId},
                    {"VDiskToReplace", VDiskToReplace},
                    {"response", record});
                Finish(false, 0, record.GetResponse().GetErrorDescription());
            } else {
                ui64 configTxSeqNo = record.GetResponse().GetConfigTxSeqNo();
                Y_DEBUG_ABORT_UNLESS(configTxSeqNo != 0);
                TStringBuilder items;
                for (const auto& item : record.GetResponse().GetStatus(0).GetReassignedItem()) {
                    items << VDiskIDFromVDiskID(item.GetVDiskId()) << ": "
                        << TVSlotId(item.GetFrom()) << " -> " << TVSlotId(item.GetTo()) << " ";
                }
                YDB_LOG_INFO("Reassigner succeeded",
                    {"marker", "BSSH09"},
                    {"groupId", GroupId},
                    {"items", items},
                    {"configTxSeqNo", configTxSeqNo});
                Finish(true, configTxSeqNo);
            }
        }

        void Handle(NStorage::TEvNodeConfigInvokeOnRootResult::TPtr ev) {
            const auto& record = ev->Get()->Record;
            Finish(record.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK, 0, record.GetErrorReason());
        }

        void Finish(bool success, ui64 configTxSeqNo, TString errorReason = "") {
            YDB_LOG_DEBUG("Reassigner finished",
                {"marker", "BSSH08"},
                {"groupId", GroupId},
                {"success", success});
            Send(SelfHealId, new TEvReassignerDone(GroupId, success, Operation, configTxSeqNo, errorReason));
            PassAway();
        }

        void HandleWakeup() {
            // actually it is watchdog timer for VDisk status query
            if (PendingVDisks) {
                Finish(false, 0, "VDisk status query timer expired");
            }
        }

        void PassAway() override {
            for (const auto& [nodeId, info] : NodeToDiskMap) {
                Send(TActivationContext::InterconnectProxy(nodeId), new TEvents::TEvUnsubscribe);
            }
            TActorBootstrapped::PassAway();
        }

        STRICT_STFUNC(StateFunc, {
            hFunc(TEvBlobStorage::TEvVStatusResult, Handle);
            hFunc(TEvInterconnect::TEvNodeConnected, Handle);
            hFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            hFunc(TEvBlobStorage::TEvControllerConfigResponse, Handle);
            hFunc(NStorage::TEvNodeConfigInvokeOnRootResult, Handle);
            cFunc(TEvents::TSystem::Poison, PassAway);
            cFunc(TEvents::TSystem::Wakeup, HandleWakeup);
        })
    };

    class TBlobStorageController::TSelfHealActor : public TActorBootstrapped<TSelfHealActor> {
        static constexpr TDuration MinRetryTimeout = TDuration::Seconds(1);
        static constexpr TDuration MaxRetryTimeout = TDuration::Seconds(60);

        struct TWithFaultyDisks {};
        struct TWithInvalidLayout {};

        enum class EReassignStatus : ui8 {
            NotNeeded = 0,
            Enqueued,
            Active,
        };

        struct TGroupRecord
            : TIntrusiveListItem<TGroupRecord, TWithFaultyDisks>
            , TIntrusiveListItem<TGroupRecord, TWithInvalidLayout>
        {
            const TGroupId GroupId;
            TEvControllerUpdateSelfHealInfo::TGroupContent Content;
            EReassignStatus ReassignStatus = EReassignStatus::NotNeeded;
            TDuration RetryTimeout = MinRetryTimeout;
            TMonotonic NextRetryTimestamp = TMonotonic::Zero();
            std::shared_ptr<TBlobStorageGroupInfo::TTopology> Topology;

            bool LayoutValid = true;
            TString LayoutError;

            ui64 ResponseConfigTxSeqNo = 0;
            ui64 UpdateConfigTxSeqNo = 0;

            TGroupRecord(TGroupId groupId) : GroupId(groupId) {}
        };

        const ui64 TabletId;
        TActorId ControllerId;
        THashMap<TGroupId, TGroupRecord> Groups;
        TIntrusiveList<TGroupRecord, TWithFaultyDisks> GroupsWithVDisksToReassign;
        TIntrusiveList<TGroupRecord, TWithInvalidLayout> GroupsWithInvalidLayout;
        std::unordered_set<TGroupId> UnreassignableGroups;
        std::shared_ptr<std::atomic_uint64_t> UnreassignableGroupsCount;
        bool GroupLayoutSanitizerEnabled;
        bool AllowMultipleRealmsOccupation;
        bool DonorMode;
        bool UseSelfHealLocalPolicy;
        bool TryToRelocateBrokenDisksLocallyFirst;
        THostRecordMap HostRecords;
        std::shared_ptr<TControlWrapper> EnableSelfHealWithDegraded;
        std::shared_ptr<std::atomic_uint64_t> GroupsWithInvalidLayoutCounter;
        const TSelfHealSettings SelfHealSettings;

        using TTopologyDescr = std::tuple<TBlobStorageGroupType::EErasureSpecies, ui32, ui32, ui32>;
        THashMap<TTopologyDescr, std::shared_ptr<TBlobStorageGroupInfo::TTopology>> Topologies;

        static constexpr TDuration SelfHealWakeupPeriod = TDuration::Seconds(10);

        static constexpr uint32_t GroupLayoutSanitizerOperationLogSize = 128;
        TOperationLog<GroupLayoutSanitizerOperationLogSize> GroupLayoutSanitizerOperationLog;

        std::deque<TGroupId> SelfHealReassignQueue;
        std::deque<TGroupId> GroupLayoutSanitizerReassignQueue;
        std::optional<TActorId> ActiveReassignerActorId = std::nullopt;

    public:
        TSelfHealActor(ui64 tabletId, std::shared_ptr<std::atomic_uint64_t> unreassignableGroups, THostRecordMap hostRecords,
                bool groupLayoutSanitizerEnabled, bool allowMultipleRealmsOccupation, bool donorMode,
                std::shared_ptr<TControlWrapper> enableSelfHealWithDegraded,
                std::shared_ptr<std::atomic_uint64_t> groupsWithInvalidLayoutCounter,
                const TSelfHealSettings& selfHealSettings,
                bool useSelfHealLocalPolicy, bool tryToRelocateBrokenDisksLocallyFirst)
            : TabletId(tabletId)
            , UnreassignableGroupsCount(std::move(unreassignableGroups))
            , GroupLayoutSanitizerEnabled(groupLayoutSanitizerEnabled)
            , AllowMultipleRealmsOccupation(allowMultipleRealmsOccupation)
            , DonorMode(donorMode)
            , UseSelfHealLocalPolicy(useSelfHealLocalPolicy)
            , TryToRelocateBrokenDisksLocallyFirst(tryToRelocateBrokenDisksLocallyFirst)
            , HostRecords(std::move(hostRecords))
            , EnableSelfHealWithDegraded(std::move(enableSelfHealWithDegraded))
            , GroupsWithInvalidLayoutCounter(std::move(groupsWithInvalidLayoutCounter))
            , SelfHealSettings(selfHealSettings)
        {}

        void Bootstrap(const TActorId& parentId) {
            ControllerId = parentId;
            Become(&TThis::StateFunc);
            HandleWakeup();
        }

        static bool IsReady(const TEvControllerUpdateSelfHealInfo::TGroupContent::TVDiskInfo& vdisk, TMonotonic now) {
            return vdisk.IsReady && now >= vdisk.ReadySince;
        }

        void Handle(TEvControllerUpdateSelfHealInfo::TPtr& ev) {
            if (const auto& setting = ev->Get()->GroupLayoutSanitizerEnabled) {
                std::exchange(GroupLayoutSanitizerEnabled, *setting);
            }

            if (const auto& setting = ev->Get()->AllowMultipleRealmsOccupation) {
                bool previousSetting = std::exchange(AllowMultipleRealmsOccupation, *setting);
                if (previousSetting != AllowMultipleRealmsOccupation) {
                    UpdateLayoutInformationForAllGroups();
                }
            }

            if (const auto& setting = ev->Get()->DonorMode) {
                DonorMode = *setting;
            }
            if (const auto& setting = ev->Get()->UseSelfHealLocalPolicy) {
                UseSelfHealLocalPolicy = *setting;
            }
            if (const auto& setting = ev->Get()->TryToRelocateBrokenDisksLocallyFirst) {
                TryToRelocateBrokenDisksLocallyFirst = *setting;
            }
            bool groupsDeleted = false;
            for (const auto& [groupId, data] : ev->Get()->GroupsToUpdate) {
                if (data) {
                    if (!data->VDisks) {
                        continue; // virtual-only group
                    }

                    const auto [it, inserted] = Groups.try_emplace(groupId, groupId);
                    auto& g = it->second;
                    bool hasVDisksToReassign = false;

                    g.Content = std::move(*data);

                    UpdateGroupLayoutInformation(g);

                    ui32 numFailRealms = 0;
                    ui32 numFailDomainsPerFailRealm = 0;
                    ui32 numVDisksPerFailDomain = 0;

                    for (const auto& [vdiskId, vdisk] : g.Content.VDisks) {
                        hasVDisksToReassign |= vdisk.RequiresReassignment();
                        numFailRealms = Max<ui32>(numFailRealms, 1 + vdiskId.FailRealm);
                        numFailDomainsPerFailRealm = Max<ui32>(numFailDomainsPerFailRealm, 1 + vdiskId.FailDomain);
                        numVDisksPerFailDomain = Max<ui32>(numVDisksPerFailDomain, 1 + vdiskId.VDisk);
                    }
                    if (hasVDisksToReassign) {
                        GroupsWithVDisksToReassign.PushBack(&g);
                    } else {
                        GroupsWithVDisksToReassign.Remove(&g);
                    }

                    Y_ABORT_UNLESS(numFailRealms && numFailDomainsPerFailRealm && numVDisksPerFailDomain);
                    TTopologyDescr descr(g.Content.Type.GetErasure(), numFailRealms, numFailDomainsPerFailRealm,
                        numVDisksPerFailDomain);
                    auto& topology = Topologies[descr];
                    if (!topology) {
                        topology = std::make_shared<TBlobStorageGroupInfo::TTopology>(std::get<0>(descr),
                            std::get<1>(descr), std::get<2>(descr), std::get<3>(descr), true);
                    }
                    g.Topology = topology;
                    g.UpdateConfigTxSeqNo = ev->Get()->ConfigTxSeqNo;
                } else {
                    // find the group to delete
                    const auto it = Groups.find(groupId);
                    if (it == Groups.end()) {
                        continue; // TODO(alexvru): this should not happen
                    }
                    Y_ABORT_UNLESS(it != Groups.end());
                    TGroupRecord& group = it->second;

                    // kill reassigner, if it is working
                    if (group.ReassignStatus == EReassignStatus::Active) {
                        Y_DEBUG_ABORT_UNLESS(ActiveReassignerActorId);
                        if (ActiveReassignerActorId) {
                            Send(*ActiveReassignerActorId, new TEvents::TEvPoison);
                            ActiveReassignerActorId.reset();
                        }
                    }

                    // remove the group
                    Groups.erase(it);
                    UnreassignableGroups.erase(groupId);

                    groupsDeleted = true;
                }
            }
            if (groupsDeleted) {
                for (auto it = Topologies.begin(); it != Topologies.end(); ) {
                    if (it->second.use_count() == 1) {
                        Topologies.erase(it++);
                    } else {
                        ++it;
                    }
                }
            }
            for (const auto& item : ev->Get()->VDiskStatusUpdate) {
                if (const auto it = Groups.find(item.VDiskId.GroupID); it != Groups.end()) {
                    auto& group = it->second;
                    if (const auto it = group.Content.VDisks.find(item.VDiskId); it != group.Content.VDisks.end()) {
                        auto& vdisk = it->second;
                        vdisk.IsReady = item.IsReady.value_or(vdisk.IsReady);
                        vdisk.ReadySince = item.ReadySince.value_or(vdisk.ReadySince);
                        vdisk.VDiskStatus = item.VDiskStatus.value_or(vdisk.VDiskStatus);
                        vdisk.OnlyPhantomsRemain = item.OnlyPhantomsRemain.value_or(vdisk.OnlyPhantomsRemain);
                        if (vdisk.VDiskStatus != NKikimrBlobStorage::EVDiskStatus::REPLICATING) {
                            vdisk.OnlyPhantomsRemain = false;
                        }
                    }
                }
            }
            CheckGroups();

            // Repairs take priority. Discard busy or stale hints instead of building a second queue.
            if (const std::optional<TVDiskID>& candidate = ev->Get()->TargetLocationCandidate;
                    candidate && !ActiveReassignerActorId) {
                const auto it = Groups.find(candidate->GroupID);
                if (it != Groups.end() && it->second.Content.VDisks.contains(*candidate)
                        && it->second.UpdateConfigTxSeqNo >= it->second.ResponseConfigTxSeqNo) {
                    CreateReassignerActor(it->second, EGroupRepairOperation::TargetLocationMigration, candidate, false, false);
                }
            }
        }

        void CheckGroups() {
            const TMonotonic now = TActivationContext::Monotonic();

            for (TGroupRecord& group : GroupsWithVDisksToReassign) {
                if (group.ReassignStatus != EReassignStatus::NotNeeded || now < group.NextRetryTimestamp) {
                    continue; // reassign is already enqueued
                }

                if (group.UpdateConfigTxSeqNo < group.ResponseConfigTxSeqNo) {
                    continue; // response from bsc was received before selfheal info update
                }

                EnqueueReassign(group, EGroupRepairOperation::SelfHeal);
            }

            if (GroupLayoutSanitizerEnabled) {
                for (auto it = GroupsWithInvalidLayout.begin(); it != GroupsWithInvalidLayout.end(); ) {
                    TGroupRecord& group = *it++;
                    if (group.UpdateConfigTxSeqNo < group.ResponseConfigTxSeqNo) {
                        continue; // response from bsc was received before selfheal info update
                    }

                    bool allDisksAreFullyOperational = true;
                    for (const auto& [vdiskId, vdisk] : group.Content.VDisks) {
                        if (vdisk.UnavailabilityRisk || vdisk.RequiresReassignment() || !IsReady(vdisk, now)) {
                            // don't sanitize groups with non-operational or replicating disks
                            allDisksAreFullyOperational = false;
                            break;
                        }
                    }

                    if (!allDisksAreFullyOperational) {
                        continue;
                    }

                    Y_ABORT_UNLESS(!group.LayoutValid);
                    if (group.ReassignStatus != EReassignStatus::NotNeeded || now < group.NextRetryTimestamp) {
                        // nothing to do
                    } else {
                        ADD_RECORD_WITH_TIMESTAMP_TO_OPERATION_LOG(GroupLayoutSanitizerOperationLog,
                                "Start sanitizing GroupId# " << group.GroupId << " GroupGeneration# " << group.Content.Generation);
                        EnqueueReassign(group, EGroupRepairOperation::GroupLayoutSanitizer);
                    }
                }
            }

            ProcessReassignQueues();
            GroupsWithInvalidLayoutCounter->store(GroupsWithInvalidLayout.Size());
            UnreassignableGroupsCount->store(UnreassignableGroups.size());
        }

        void UpdateGroupLayoutInformation(TGroupRecord& group) {
            NLayoutChecker::TDomainMapper domainMapper;
            Y_ABORT_UNLESS(group.Content.Geometry);
            Y_ABORT_UNLESS(HostRecords);
            auto groupDef = MakeGroupDefinition(group.Content.VDisks, *group.Content.Geometry);

            std::unordered_map<TPDiskId, NLayoutChecker::TPDiskLayoutPosition> pdisks;
            for (const auto& [vdiskId, vdisk] : group.Content.VDisks) {
                ui32 nodeId = vdisk.Location.NodeId;
                TPDiskId pdiskId = vdisk.Location.ComprisingPDiskId();
                if (HostRecords->GetHostId(nodeId)) {
                    pdisks[pdiskId] = NLayoutChecker::TPDiskLayoutPosition(domainMapper,
                            HostRecords->GetLocation(nodeId),
                            vdisk.DiskScope,
                            pdiskId,
                            *group.Content.Geometry);
                } else {
                    // Node location cannot be obtained, assume group layout is valid
                    return;
                }
            }

            TString error;
            bool isValid = CheckLayoutByGroupDefinition(groupDef, pdisks, *group.Content.Geometry,
                    AllowMultipleRealmsOccupation, error);

            if (group.LayoutValid && !isValid) {
                group.LayoutError = error;
                GroupsWithInvalidLayout.PushBack(&group);
            } else if (!group.LayoutValid && isValid) {
                group.LayoutError.clear();
                GroupsWithInvalidLayout.Remove(&group);
            }
            group.LayoutValid = isValid;
        }

        void UpdateLayoutInformationForAllGroups() {
            for (auto& [_, group] : Groups) {
                UpdateGroupLayoutInformation(group);
            }
        }

        std::optional<TVDiskID> FindVDiskToReplace(const TEvControllerUpdateSelfHealInfo::TGroupContent& content,
                TMonotonic now, TBlobStorageGroupInfo::TTopology *topology, bool *isSelfHealReasonDecommit,
                bool *ignoreDegradedGroupsChecks) {
            using TGroupVDisks = TBlobStorageGroupInfo::TGroupVDisks;
            // SelfHeal actor requests step-by-step reassignment of unhealthy VDisks
            // of the storage group until all are fully operational
            //
            // SelfHeal evicts VDisks marked as required for reassignment due to either:
            // 1. DriveStatus
            // 2. DecommitStatus
            // 3. MaintenanceStatus
            // In this exact order of priority
            //
            // SelfHeal requests reassignment of an unhealthy VDisk except for the following cases:
            // 1. Non-degraded group will become degraded in terms of non-Ready VDisks
            //    after the reassignment
            // 2. Immediate failure of all VDisks with UnavailabilityRisk after the reassignment
            //    leads to the group disintegration
            // 3. Reassignment is not urgent and there is other non-Ready VDisk in the same group
            // 4. There is *actively* replicating VDisk in the same group
            //    VDisks with PhantomsOnly status are not considered actively replicating,
            //    exactly one such VDisk is allowed

            TGroupVDisks nonReady(topology);
            TGroupVDisks withUnavailabilityRisk(topology);
            TGroupVDisks replicatingWithPhantomsOnly(topology);

            for (const auto& [vdiskId, vdisk] : content.VDisks) {
                switch (vdisk.VDiskStatus) {
                    case NKikimrBlobStorage::EVDiskStatus::REPLICATING:
                        if (vdisk.OnlyPhantomsRemain && !replicatingWithPhantomsOnly) {
                            replicatingWithPhantomsOnly = TGroupVDisks(topology, vdiskId);
                            break;
                        }
                        [[fallthrough]];
                    case NKikimrBlobStorage::EVDiskStatus::INIT_PENDING:
                        // reject the reassignment due to replicating VDisks
                        return std::nullopt;

                    default:
                        break;
                }

                if (!IsReady(vdisk, now)) {
                    nonReady |= {topology, vdiskId};
                }

                if (vdisk.UnavailabilityRisk) {
                    withUnavailabilityRisk |= {topology, vdiskId};
                }
            }

            std::multimap<ESelfHealReassignmentPriority, TVDiskID,
                std::greater<ESelfHealReassignmentPriority>> candidates;

            for (const auto& [vdiskId, vdisk] : content.VDisks) {
                if (vdisk.RequiresReassignment()) {
                    candidates.emplace(vdisk.ReassignmentPriority, vdiskId);
                }
            }

            for (const auto& [priority, vdiskId] : candidates) {
                const auto& vdisk = content.VDisks.at(vdiskId);

                const TGroupVDisks candidateMask = TGroupVDisks(topology, vdiskId);
                const TGroupVDisks newNonReady = nonReady | candidateMask;

                if (TBlobStorageGroupInfo::IsDegraded(nonReady) < TBlobStorageGroupInfo::IsDegraded(newNonReady)) {
                    // failure model degradation
                    continue;
                }

                if (!TBlobStorageGroupInfo::CheckGeometryFailModelForGroup(newNonReady | withUnavailabilityRisk)) {
                    // risk of disintegration
                    continue;
                }

                if (!vdisk.IsReassignmentUrgent() && newNonReady != candidateMask) {
                    // non-urgent reassignment in a group with another non-Ready VDisk
                    continue;
                }

                *isSelfHealReasonDecommit = priority == ESelfHealReassignmentPriority::DecommitStatus;
                *ignoreDegradedGroupsChecks = TBlobStorageGroupInfo::IsDegraded(nonReady) && *EnableSelfHealWithDegraded;
                return vdiskId;
            }

            // no options for this group
            return std::nullopt;
        }

        void Handle(TEvReassignerDone::TPtr& ev) {
            if (!ActiveReassignerActorId || *ActiveReassignerActorId != ev->Sender) {
                return;
            }
            ActiveReassignerActorId.reset();

            if (const auto it = Groups.find(ev->Get()->GroupId); it != Groups.end()) {
                auto& group = it->second;
                group.ReassignStatus = EReassignStatus::NotNeeded;

                const TMonotonic now = TActivationContext::Monotonic();
                if (ev->Get()->Success) {
                    group.NextRetryTimestamp = now;
                    group.RetryTimeout = MinRetryTimeout;
                    group.ResponseConfigTxSeqNo = ev->Get()->ConfigTxSeqNo;
                    if (ev->Get()->Operation == EGroupRepairOperation::GroupLayoutSanitizer) {
                        ADD_RECORD_WITH_TIMESTAMP_TO_OPERATION_LOG(GroupLayoutSanitizerOperationLog,
                                "Sanitizing succeeded GroupId# " << group.GroupId);
                    }
                } else if (ev->Get()->Operation != EGroupRepairOperation::TargetLocationMigration) {
                    group.NextRetryTimestamp = now + group.RetryTimeout;
                    group.RetryTimeout = std::min(MaxRetryTimeout, group.RetryTimeout * 3 / 2);
                    if (ev->Get()->Operation == EGroupRepairOperation::GroupLayoutSanitizer) {
                        ADD_RECORD_WITH_TIMESTAMP_TO_OPERATION_LOG(GroupLayoutSanitizerOperationLog,
                                "Sanitizing failed GroupId# " << group.GroupId << " ErrorReason# " << ev->Get()->ErrorReason);
                    }
                }
                CheckGroups();
            }
            ProcessReassignQueues();
        }

        using TVDiskInfo = TEvControllerUpdateSelfHealInfo::TGroupContent::TVDiskInfo;
        TGroupMapper::TGroupDefinition MakeGroupDefinition(const TMap<TVDiskID, TVDiskInfo>& vdisks,
                const TGroupGeometryInfo& geom) {
            TGroupMapper::TGroupDefinition groupDefinition;
            geom.ResizeGroup(groupDefinition);

            for (const auto& [vdiskId, vdisk] : vdisks) {
                groupDefinition[vdiskId.FailRealm][vdiskId.FailDomain][vdiskId.VDisk] = vdisk.Location.ComprisingPDiskId();
            }

            return std::move(groupDefinition);
        }

        void HandleWakeup() {
            CheckGroups();
            Schedule(SelfHealWakeupPeriod, new TEvents::TEvWakeup());
        }

        void Handle(NMon::TEvRemoteHttpInfo::TPtr& ev) {
            TStringStream str;
            RenderMonPage(str, ev->Cookie, ev->Get()->GetCookie("csrf_token"));
            Send(ev->Sender, new NMon::TEvRemoteHttpInfoRes(str.Str()));
        }

        void ProcessReassignQueues() {
            while (!ActiveReassignerActorId && !SelfHealReassignQueue.empty()) {
                TGroupId groupId = SelfHealReassignQueue.front();
                SelfHealReassignQueue.pop_front();
                CreateReassignerActorIfNeededForSelfHeal(groupId);
            }

            while (!ActiveReassignerActorId && !GroupLayoutSanitizerReassignQueue.empty()) {
                TGroupId groupId = GroupLayoutSanitizerReassignQueue.front();
                GroupLayoutSanitizerReassignQueue.pop_front();
                auto it = Groups.find(groupId);
                if (it != Groups.end()) {
                    TGroupRecord& group = it->second;
                    CreateReassignerActor(group, EGroupRepairOperation::GroupLayoutSanitizer, std::nullopt, false, false);
                }
            }
        }

        bool CreateReassignerActorIfNeededForSelfHeal(TGroupId groupId) {
            auto it = Groups.find(groupId);
            if (it == Groups.end()) {
                // group is deleted
                return false;
            }

            TGroupRecord& group = it->second;
            if (group.ReassignStatus == EReassignStatus::NotNeeded) {
                // Group is already fully healed
                return false;
            }

            // check if it is possible to move anything out
            bool isSelfHealReasonDecommit;
            bool ignoreDegradedGroupsChecks;
            if (const std::optional<TVDiskID> vdiskId = FindVDiskToReplace(group.Content, TActivationContext::Monotonic(),
                    group.Topology.get(), &isSelfHealReasonDecommit, &ignoreDegradedGroupsChecks)) {
                if (auto it = UnreassignableGroups.find(groupId); it != UnreassignableGroups.end()) {
                    UnreassignableGroups.erase(it);
                }
                CreateReassignerActor(group, EGroupRepairOperation::SelfHeal, vdiskId, isSelfHealReasonDecommit,
                    ignoreDegradedGroupsChecks);
                return true;
            } else {
                // unable to reassign VDisk
                UnreassignableGroups.insert(groupId);
                group.ReassignStatus = EReassignStatus::NotNeeded;

                TMonotonic now = TActivationContext::Monotonic();
                auto log = [&]() {
                    TStringStream ss;
                    ss << "[";
                    bool first = true;
                    for (const auto& [vdiskId, vdisk] : group.Content.VDisks) {
                        if (!std::exchange(first, false)) {
                            ss << ",";
                        }
                        ss << "{";
                        ss << vdiskId;
                        ss << (IsReady(vdisk, now) ? " Ready" : " NotReady");
                        if (vdisk.RequiresReassignment()) {
                            ss << " ReassignmentPriority# " << static_cast<ui32>(vdisk.ReassignmentPriority);
                        }
                        ss << (vdisk.UnavailabilityRisk ? " UnavailabilityRisk" : "");
                        ss << (vdisk.Decommitted ? " Decommitted" : "");
                        ss << "}";
                    }
                    ss << "]";
                    return ss.Str();
                };

                YDB_LOG_INFO("Group can't be reassigned right now",
                    {"marker", "BSSH11"},
                    {"log", log()},
                    {"groupId", groupId});
            }
            return false;
        }


        void CreateReassignerActor(TGroupRecord& group, EGroupRepairOperation operation, std::optional<TVDiskID> vdiskId,
                bool isSelfHealReasonDecommit, bool ignoreDegradedGroupsChecks) {
            group.ReassignStatus = EReassignStatus::Active;
            Y_ABORT_UNLESS(!ActiveReassignerActorId);
            ActiveReassignerActorId = Register(new TReassignerActor(ControllerId, group.GroupId, group.Content,
                    operation, vdiskId, group.Topology, isSelfHealReasonDecommit, ignoreDegradedGroupsChecks, DonorMode,
                    SelfHealSettings.PreferLessOccupiedRack, SelfHealSettings.WithAttentionToReplication,
                    UseSelfHealLocalPolicy, TryToRelocateBrokenDisksLocallyFirst));
        }

        void EnqueueReassign(TGroupRecord& group, EGroupRepairOperation operation) {
            group.ReassignStatus = EReassignStatus::Enqueued;
            switch (operation) {
            case EGroupRepairOperation::SelfHeal:
                SelfHealReassignQueue.push_back(group.GroupId);
                break;
            case EGroupRepairOperation::GroupLayoutSanitizer:
                GroupLayoutSanitizerReassignQueue.push_back(group.GroupId);
                break;
            default:
                Y_ABORT("Unknown operation");
            }
        }

        void RenderMonPage(IOutputStream& out, bool selfHealEnabled, const TString& csrfToken = {}) {
            HTML(out) {
                TAG(TH2) {
                    out << "BlobStorage Controller";
                }
                DIV_CLASS("panel panel-info") {
                    DIV_CLASS("panel-heading") {
                        out << "Self-Heal status";
                    }
                    DIV_CLASS("panel-body") {
                        out << (selfHealEnabled ? "Enabled" : "Disabled");
                        if (selfHealEnabled) {
                            out << "<br/>" << Endl;
                            out << "<form method='POST'>" << Endl;
                            out << "<input type='hidden' name='TabletID' value='" << TabletId << "'>" << Endl;
                            out << "<input type='hidden' name='page' value='SelfHeal'>" << Endl;
                            out << "<input type='hidden' name='disable' value='1'>" << Endl;
                            out << "<input type='hidden' name='action' value='disableSelfHeal'>" << Endl;
                            out << "<input type='hidden' name='csrf_token' value='";
                            for (char c : csrfToken) {
                                switch (c) {
                                    case '&': out << "&amp;"; break;
                                    case '<': out << "&lt;"; break;
                                    case '>': out << "&gt;"; break;
                                    case '\'': out << "&#39;"; break;
                                    case '"': out << "&quot;"; break;
                                    default: out << c; break;
                                }
                            }
                            out << "'>" << Endl;
                            out << "<input class='btn btn-primary' type='submit' value='DISABLE NOW'/>" << Endl;
                            out << "</form>";
                        }
                    }
                }
                DIV_CLASS("panel panel-info") {
                    DIV_CLASS("panel-heading") {
                        out << "VDisk states";
                    }
                    DIV_CLASS("panel-body") {
                        TABLE_CLASS("table") {
                            TABLEHEAD() {
                                TABLER() {
                                    TABLEH() { out << "State"; }
                                    TABLEH() { out << "Description"; }
                                }
                            }
                            TABLEBODY() {
                                TABLER() {
                                    TABLED() { out << "ERROR"; }
                                    TABLED() { out << "VDisk is not available now or is in error state"; }
                                }
                                TABLER() {
                                    TABLED() { out << "INIT_PENDING"; }
                                    TABLED() { out << "VDisk is being initialized or synced with other disks in the group"; }
                                }
                                TABLER() {
                                    TABLED() { out << "REPLICATING"; }
                                    TABLED() { out << "VDisk is being currently replicated"; }
                                }
                                TABLER() {
                                    TABLED() { out << "READY"; }
                                    TABLED() { out << "VDisk is replicated and ready"; }
                                }
                            }
                        }
                    }
                }
                DIV_CLASS("panel panel-info") {
                    DIV_CLASS("panel-heading") {
                        out << "Broken groups";
                    }
                    DIV_CLASS("panel-body") {
                        out << "Legend:" << Endl;
                        out << "<strong>VDisk requires reassignment</strong>" << Endl;
                        out << "<font color='red'>VDisk is considered unreliable</font>" << Endl;

                        TABLE_CLASS("table-sortable table") {
                            TABLEHEAD() {
                                ui32 numCols = 0;
                                for (const TGroupRecord& group : GroupsWithVDisksToReassign) {
                                    numCols = Max<ui32>(numCols, group.Content.VDisks.size());
                                }

                                TABLER() {
                                    TABLEH() { out << "GroupId:Gen"; }
                                    for (ui32 i = 0; i < numCols; ++i) {
                                        TABLEH() { out << "OrderNum# " << i; }
                                    }
                                }
                            }
                            TABLEBODY() {
                                for (const TGroupRecord& group : GroupsWithVDisksToReassign) {
                                    TABLER() {
                                        out << "<td rowspan='2'><a href='?TabletID=" << TabletId
                                            << "&page=GroupDetail&GroupId=" << group.GroupId << "'>"
                                            << group.GroupId << "</a>:" << group.Content.Generation << "</td>";

                                        for (const auto& [vdiskId, vdisk] : group.Content.VDisks) {
                                            TABLED() {
                                                out << vdiskId.ToString();
                                                out << "<br/>";
                                                out << vdisk.VDiskStatus;
                                                out << "<br/><strong>";
                                                out << (vdisk.IsReady ? "ready" : "not_ready");
                                                out << "</strong>";
                                            }
                                        }
                                    }
                                    TABLER() {
                                        for (const auto& [vdiskId, vdisk] : group.Content.VDisks) {
                                            TABLED() {
                                                const auto& l = vdisk.Location;
                                                if (vdisk.RequiresReassignment()) {
                                                    out << "<strong>";
                                                }
                                                if (vdisk.UnavailabilityRisk) {
                                                    out << "<font color='red'>";
                                                }
                                                out << "[" << l.NodeId << ":" << l.PDiskId << ":" << l.VSlotId << "]";
                                                if (vdisk.UnavailabilityRisk) {
                                                    out << "</font>";
                                                }
                                                if (vdisk.RequiresReassignment()) {
                                                    out << "</strong>";
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }

                DIV_CLASS("panel panel-info") {
                    DIV_CLASS("panel-heading") {
                        out << "Group Layout Sanitizer";
                    }
                    DIV_CLASS("panel-body") {
                        out << "Status: " << (GroupLayoutSanitizerEnabled ? "enabled" : "disabled");

                        out << "<br/>";

                        out << "<button type='button' class='btn btn-default' data-toggle='collapse' style='margin:5px' \
                            data-target='#operationLogCollapse'>Operation Log</button>";
                        out << "<div id='operationLogCollapse' class='collapse'>";
                        TABLE_CLASS("table") {
                            TABLEHEAD() {
                                TABLER() {
                                    TABLEH() { out << "Index"; }
                                    TABLEH() { out << "Record"; }
                                }
                            }

                            ui32 logSize = GroupLayoutSanitizerOperationLog.Size();
                            TABLEBODY() {
                                for (ui32 i = 0; i < logSize; ++i) {
                                    TABLER() {
                                        TABLED() {
                                            out << i;
                                        }
                                        TABLED() {
                                            auto record = GroupLayoutSanitizerOperationLog.BorrowByIdx(i);
                                            if (record) {
                                                out << *record;
                                                GroupLayoutSanitizerOperationLog.ReturnBorrowedRecord(record);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        out << "</div>";
                    }
                }

                DIV_CLASS("panel panel-info") {
                    DIV_CLASS("panel-heading") {
                        out << "Groups with invalid layout";
                    }
                    DIV_CLASS("panel-body") {
                        TABLE_CLASS("table-sortable table") {
                            TABLEHEAD() {
                                ui32 numCols = 0;
                                for (const TGroupRecord& group : GroupsWithInvalidLayout) {
                                    numCols = Max<ui32>(numCols, group.Content.VDisks.size());
                                }

                                TABLER() {
                                    TABLEH() { out << "GroupId:Gen"; }
                                    for (ui32 i = 0; i < numCols; ++i) {
                                        TABLEH() { out << "OrderNum# " << i; }
                                    }
                                    TABLEH() { out << "LayoutErrorReason# "; }
                                }
                            }
                            TABLEBODY() {
                                for (const TGroupRecord& group : GroupsWithInvalidLayout) {
                                    TABLER() {
                                        out << "<td rowspan='2'><a href='?TabletID=" << TabletId
                                            << "&page=GroupDetail&GroupId=" << group.GroupId << "'>"
                                            << group.GroupId << "</a>:" << group.Content.Generation << "</td>";

                                        for (const auto& [vdiskId, vdisk] : group.Content.VDisks) {
                                            TABLED() {
                                                out << vdiskId.ToString();
                                                out << "<br/>";
                                                out << vdisk.VDiskStatus;
                                                out << "<br/><strong>";
                                                out << (vdisk.IsReady ? "ready" : "not_ready");
                                                out << "</strong>";
                                            }
                                        }

                                        out << "<td rowspan='2'>" << group.LayoutError << "</td>";
                                    }
                                    TABLER() {
                                        for (const auto& [vdiskId, vdisk] : group.Content.VDisks) {
                                            TABLED() {
                                                const auto& l = vdisk.Location;
                                                if (vdisk.RequiresReassignment()) {
                                                    out << "<strong>";
                                                }
                                                if (vdisk.UnavailabilityRisk) {
                                                    out << "<font color='red'>";
                                                }
                                                out << "[" << l.NodeId << ":" << l.PDiskId << ":" << l.VSlotId << "]";
                                                if (vdisk.UnavailabilityRisk) {
                                                    out << "</font>";
                                                }
                                                if (vdisk.RequiresReassignment()) {
                                                    out << "</strong>";
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        void Handle(TEvPrivate::TEvUpdateHostRecords::TPtr ev) {
            HostRecords = std::move(ev->Get()->HostRecords);
        }

        STRICT_STFUNC(StateFunc, {
            cFunc(TEvents::TSystem::Poison, PassAway);
            hFunc(TEvControllerUpdateSelfHealInfo, Handle);
            hFunc(NMon::TEvRemoteHttpInfo, Handle);
            hFunc(TEvReassignerDone, Handle);
            cFunc(TEvents::TSystem::Wakeup, HandleWakeup);
            hFunc(TEvPrivate::TEvUpdateHostRecords, Handle);
        })
    };

    IActor *TBlobStorageController::CreateSelfHealActor() {
        Y_ABORT_UNLESS(HostRecords);
        return new TSelfHealActor(TabletID(), SelfHealUnreassignableGroups, HostRecords, GroupLayoutSanitizerEnabled,
            AllowMultipleRealmsOccupation, DonorMode, EnableSelfHealWithDegraded, GroupLayoutSanitizerInvalidGroups, SelfHealSettings,
            UseSelfHealLocalPolicy, TryToRelocateBrokenDisksLocallyFirst);
    }

    void TBlobStorageController::InitializeSelfHealState() {
        auto ev = MakeHolder<TEvControllerUpdateSelfHealInfo>();
        for (const auto& [groupId, group] : GroupMap) {
            if (group->VDisksInGroup) {
                ev->GroupsToUpdate.emplace(groupId, TEvControllerUpdateSelfHealInfo::TGroupContent());
            }
        }
        FillInSelfHealGroups(*ev, nullptr);
        // the snapshot is as fresh as the last config transaction; with a smaller number self-heal would take the groups
        // it has just changed for not updated yet, and would not touch them until their next change
        ev->ConfigTxSeqNo = NextConfigTxSeqNo - 1;
        ev->GroupLayoutSanitizerEnabled = GroupLayoutSanitizerEnabled;
        ev->AllowMultipleRealmsOccupation = AllowMultipleRealmsOccupation;
        ev->DonorMode = DonorMode;
        ev->UseSelfHealLocalPolicy = UseSelfHealLocalPolicy;
        ev->TryToRelocateBrokenDisksLocallyFirst = TryToRelocateBrokenDisksLocallyFirst;
        Send(SelfHealId, ev.Release());
    }

    void TBlobStorageController::FillInSelfHealGroups(TEvControllerUpdateSelfHealInfo& msg, TConfigState *state) {
        std::map<std::pair<TBoxStoragePoolId, TBridgePileId>, std::shared_ptr<TGroupGeometryInfo>> geomCache;

        for (auto& [groupId, group] : msg.GroupsToUpdate) {
            if (!group) {
                continue;
            }

            const TGroupInfo *groupInfo = state ? state->Groups.Find(groupId) : FindGroup(groupId);
            Y_ABORT_UNLESS(groupInfo);

            group->Generation = groupInfo->Generation;
            group->Type = TBlobStorageGroupType(groupInfo->ErasureSpecies);

            const auto geometryKey = std::make_pair(groupInfo->StoragePoolId, groupInfo->BridgePileId);
            if (auto it = geomCache.find(geometryKey); it != geomCache.end()) {
                group->Geometry = it->second;
            } else {
                const TMap<TBoxStoragePoolId, TStoragePoolInfo>& storagePools = state
                    ? state->StoragePools.Get()
                    : StoragePools;
                const auto spIt = storagePools.find(groupInfo->StoragePoolId);
                Y_ABORT_UNLESS(spIt != storagePools.end());
                group->Geometry = std::make_unique<TGroupGeometryInfo>(
                    TGroupGeometryInfo::FromStoragePool(group->Type, state
                        ? state->GetStoragePoolForPile(groupInfo->StoragePoolId, groupInfo->BridgePileId)
                        : GetStoragePoolForPile(groupInfo->StoragePoolId, groupInfo->BridgePileId)));
                geomCache.emplace(geometryKey, group->Geometry);
            }

            for (const TVSlotInfo *slot : groupInfo->VDisksInGroup) {
                group->VDisks[slot->GetVDiskId()] = {
                    .Location = slot->VSlotId,
                    .ReassignmentPriority = slot->PDisk->GetSelfHealReassignmentPriority(),
                    .UnavailabilityRisk = slot->PDisk->BadInTermsOfSelfHeal(),
                    .Decommitted =  slot->PDisk->Decommitted(),
                    .OnlyPhantomsRemain = slot->IsReplicatingWithPhantomsOnly(),
                    .IsReady = slot->IsReady,
                    .ReadySince = TMonotonic::Zero(),
                    .VDiskStatus = slot->GetStatus(),
                    .DiskScope = slot->PDisk->DiskScope,
                };
            }
        }
    }

    void TBlobStorageController::PushStaticGroupsToSelfHeal() {
        if (!SelfHealId || !StorageConfig || !StorageConfig->HasBlobStorageConfig() || !SelfManagementEnabled) {
            return;
        }

        auto sh = std::make_unique<TEvControllerUpdateSelfHealInfo>();
        auto prevStaticGroups = std::exchange(StaticGroupsInSelfHeal, {});

        if (const auto& bsConfig = StorageConfig->GetBlobStorageConfig(); bsConfig.HasServiceSet()) {
            const auto& ss = bsConfig.GetServiceSet();
            for (const auto& group : ss.GetGroups()) {
                if (!group.RingsSize()) {
                    continue; // bridged group probably
                }
                const auto groupId = TGroupId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetGroupID);
                StaticGroupsInSelfHeal.insert(groupId);
                prevStaticGroups.erase(groupId);
                auto& content = sh->GroupsToUpdate[groupId];
                const TBlobStorageGroupType gtype(static_cast<TBlobStorageGroupType::EErasureSpecies>(group.GetErasureSpecies()));
                const auto pileId = TBridgePileId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetBridgePileId);
                content = TEvControllerUpdateSelfHealInfo::TGroupContent{
                    .Generation = group.GetGroupGeneration(),
                    .Type = gtype,
                    .Geometry = std::make_shared<TGroupGeometryInfo>(GetStaticGroupGeometry(gtype, pileId)),
                };

                const TVDiskID vdiskId(TGroupId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetGroupID), group.GetGroupGeneration(), 0, 0, 0);
                for (auto it = StaticVDiskMap.lower_bound(vdiskId); it != StaticVDiskMap.end() &&
                        it->first.GroupID.GetRawId() == group.GetGroupID() &&
                        it->first.GroupGeneration == group.GetGroupGeneration(); ++it) {
                    const TVSlotId vslotId = it->second;
                    auto& vdiskInfo = content->VDisks[it->first];
                    const TStaticVSlotInfo& info = StaticVSlots.at(vslotId);

                    TPDiskInfo *pdiskInfo = nullptr;
                    if (const auto it = PDisks.find(vslotId.ComprisingPDiskId()); it != PDisks.end()) {
                        pdiskInfo = it->second.Get();
                    }

                    vdiskInfo = {
                        .Location = vslotId,
                        .ReassignmentPriority = pdiskInfo
                            ? pdiskInfo->GetSelfHealReassignmentPriority()
                            : ESelfHealReassignmentPriority::None,
                        .UnavailabilityRisk = pdiskInfo ? pdiskInfo->BadInTermsOfSelfHeal() : false,
                        .Decommitted = pdiskInfo ? pdiskInfo->Decommitted() : false,
                        .OnlyPhantomsRemain = info.IsReplicatingWithPhantomsOnly(),
                        .IsReady = true, // decision is based on ReadySince
                        .ReadySince = info.ReadySince,
                        .VDiskStatus = info.VDiskStatus.value_or(NKikimrBlobStorage::EVDiskStatus::ERROR),
                        .DiskScope = pdiskInfo ? pdiskInfo->DiskScope : std::nullopt,
                    };
                }
            }
        }

        // static groups gone (along with the pile removed) or left without VDisks (inline pile removed) are deleted
        for (const TGroupId groupId : prevStaticGroups) {
            sh->GroupsToUpdate[groupId].reset();
        }

        Send(SelfHealId, sh.release());
    }

    void TBlobStorageController::ProcessVDiskStatus(TNodeId nodeId,
            const google::protobuf::RepeatedPtrField<NKikimrBlobStorage::TVDiskStatus>& s) {
        THashSet<TGroupInfo*> groups;
        const TInstant now = TActivationContext::Now();
        const TMonotonic mono = TActivationContext::Monotonic();
        std::vector<TVDiskAvailabilityTiming> timingQ;

        std::unique_ptr<TEvPrivate::TEvDropDonor> dropDonorEv;

        std::vector<TEvControllerUpdateSelfHealInfo::TVDiskStatusUpdate> updates;
        for (const auto& m : s) {
            if (m.GetNodeId() != nodeId) {
                continue;
            }
            const TVSlotId vslotId(nodeId, m.GetPDiskId(), m.GetVSlotId());
            const auto vdiskId = VDiskIDFromVDiskID(m.GetVDiskId());
            const bool onlyPhantomsRemain = m.GetStatus() == NKikimrBlobStorage::EVDiskStatus::REPLICATING &&
                m.GetOnlyPhantomsRemain();
            if (TVSlotInfo *slot = FindVSlot(vslotId); slot && !slot->IsBeingDeleted() &&
                    slot->PDisk->Guid == m.GetPDiskGuid() && vdiskId.SameExceptGeneration(slot->GetVDiskId())) {
                const bool was = slot->IsOperational();
                if (const TGroupInfo *group = slot->Group) {
                    const bool wasReady = slot->IsReady;
                    if (slot->GetStatus() != m.GetStatus() || slot->OnlyPhantomsRemain != onlyPhantomsRemain) {
                        slot->SetStatus(m.GetStatus(), mono, now, onlyPhantomsRemain, this);
                        if (slot->IsReady != wasReady) {
                            ScrubState.UpdateVDiskState(slot);
                            if (wasReady) {
                                NotReadyVSlotIds.insert(slot->VSlotId);
                            }
                        }
                        timingQ.emplace_back(*slot);
                    }
                    updates.push_back({
                        .VDiskId = vdiskId,
                        .OnlyPhantomsRemain = slot->IsReplicatingWithPhantomsOnly(),
                        .IsReady = slot->IsReady,
                        .VDiskStatus = slot->GetStatus(),
                    });
                    if (!was && slot->IsOperational() && !group->SeenOperational) {
                        groups.insert(const_cast<TGroupInfo*>(group));
                    }
                    SysViewChangedVSlots.insert(vslotId);
                }
                if (slot->GetStatus() == NKikimrBlobStorage::EVDiskStatus::READY) {
                    // we can release donor slots without further notice then the VDisk is completely replicated; we
                    // intentionally use GetStatus() here instead of IsReady() to prevent waiting
                    for (const TVSlotId& donorVSlotId : slot->Donors) {
                        if (!dropDonorEv) {
                            dropDonorEv.reset(new TEvPrivate::TEvDropDonor);
                        }
                        dropDonorEv->VSlotIds.push_back(donorVSlotId);
                    }
                }
            }
            if (const auto it = StaticVSlots.find(vslotId); it != StaticVSlots.end() &&
                    vdiskId.SameExceptGeneration(it->second.VDiskId)) {
                auto& vslot = it->second;
                vslot.VDiskStatus = m.GetStatus();
                vslot.OnlyPhantomsRemain = onlyPhantomsRemain;
                if (vslot.VDiskStatus == NKikimrBlobStorage::EVDiskStatus::READY) {
                    vslot.ReadySince = Min(vslot.ReadySince, mono + ReadyStablePeriod);
                } else {
                    vslot.ReadySince = TMonotonic::Max();
                }
                updates.push_back({
                    .VDiskId = vslot.VDiskId,
                    .OnlyPhantomsRemain = vslot.IsReplicatingWithPhantomsOnly(),
                    .ReadySince = vslot.ReadySince,
                    .VDiskStatus = vslot.VDiskStatus,
                });
                SysViewChangedVSlots.insert(vslotId);
            }
        }

        if (dropDonorEv) {
            Send(SelfId(), dropDonorEv.release());
        }

        // issue updated statuses to self-healer
        if (!updates.empty()) {
            Send(SelfHealId, new TEvControllerUpdateSelfHealInfo(std::move(updates)));
        }

        // update operational status for groups
        TVector<TGroupId> groupIds;
        for (TGroupInfo *group : groups) {
            group->UpdateSeenOperational();
            if (group->SeenOperational) {
                groupIds.push_back(group->ID);
            }
        }
        if (groupIds) {
            Execute(CreateTxUpdateSeenOperational(std::move(groupIds)));
        }

        if (!timingQ.empty()) {
            Execute(CreateTxUpdateLastSeenReady(std::move(timingQ)));
        }

        ScheduleVSlotReadyUpdate();
    }

    std::vector<const TBlobStorageController::TVSlotInfo*> TBlobStorageController::SelectTargetLocationMoves(
            const TGroupInfo& group, const TStoragePoolInfo::TPDiskFilters& targets) const {
        if (targets.empty() || !IsDynamicGroup(group.ID) || group.DDisk || group.Down || !group.IsPhysicalGroup()
                || group.VDisksInGroup.empty() || group.GetMirror3dcConfiguration() != TMirror3dcGroupConfiguration{}) {
            return {};
        }

        // Keep the other mirror-3-dc realms intact until the replacements have replicated.
        const bool mirror3dc = group.ErasureSpecies == TBlobStorageGroupType::ErasureMirror3dc;
        std::set<ui32> evacuatingRealms;
        std::vector<const TVSlotInfo*> moves;
        for (const TVSlotInfo* slot : group.VDisksInGroup) {
            const TPDiskInfo& disk = *slot->PDisk;
            if (mirror3dc && disk.DecommitStatus == NKikimrBlobStorage::DECOMMIT_IMMINENT) {
                evacuatingRealms.insert(slot->RingIdx);
            }
            if (!slot->IsReady || slot->Mood != TMood::Normal || !slot->Donors.empty()
                    || !disk.Operational || disk.Mood != TPDiskMood::Normal || disk.Status != NKikimrBlobStorage::ACTIVE) {
                return {};
            }
            const TNodeLocation* location = HostRecords->FindLocation(slot->VSlotId.NodeId);
            if (!location) {
                return {};
            }
            const bool matches = std::ranges::any_of(targets, [&](const TStoragePoolInfo::TPDiskFilter& filter) {
                return filter.MatchPDisk(disk, *location);
            });
            if (!matches) {
                moves.push_back(slot);
            }
        }
        if (mirror3dc && !moves.empty()) {
            // Prefer a realm that also needs evacuation. Local self-heal can be blocked
            // indefinitely in a compliant realm, so it must not veto other moves.
            ui32 realm = moves.front()->RingIdx;
            const auto preferred = std::ranges::find_if(moves, [&](const TVSlotInfo* slot) {
                return evacuatingRealms.contains(slot->RingIdx);
            });
            if (preferred != moves.end()) {
                realm = (*preferred)->RingIdx;
            }
            std::erase_if(moves, [realm](const TVSlotInfo* slot) {
                return slot->RingIdx != realm;
            });
        }
        if (moves.size() > 1) {
            // The mapper requires DECOMMIT_NONE for an entire evacuation batch.
            // Leave ordinary moves for DECOMMIT_REJECTED spares on a later scan.
            // If the realm cannot move in parts, the fitter retries it as a whole.
            const auto evacuating = [](const TVSlotInfo* slot) {
                return slot->PDisk->DecommitStatus == NKikimrBlobStorage::DECOMMIT_IMMINENT;
            };
            if (std::ranges::any_of(moves, evacuating)) {
                std::erase_if(moves, std::not_fn(evacuating));
            }
            if (!mirror3dc) {
                moves.resize(1);
            }
        }
        return moves;
    }

    void TBlobStorageController::CheckTargetLocations() {
        Schedule(TDuration::Seconds(10), new TEvPrivate::TEvCheckTargetLocations);
        // Keep only a key across activations. Pool changes can replace the whole index.
        // Advance before probing so an unplaceable group cannot monopolize retries.
        constexpr size_t scanLimit = 128;
        auto it = StoragePoolGroups.begin();
        if (TargetLocationCursor) {
            it = StoragePoolGroups.upper_bound(*TargetLocationCursor);
        }
        std::optional<TBoxStoragePoolId> currentPool;
        TStoragePoolInfo::TPDiskFilters targets;
        for (size_t scanned = 0; scanned < scanLimit && it != StoragePoolGroups.end(); ++scanned) {
            const auto& [poolId, groupId] = *it++;
            TargetLocationCursor.emplace(poolId, groupId);
            if (currentPool != poolId) {
                currentPool = poolId;
                targets = StoragePools.at(poolId).GetTargetLocationFilters();
                // Both an absent policy and an explicitly empty list preclude a move.
                if (targets.empty()) {
                    it = StoragePoolGroups.upper_bound({poolId, TGroupId::FromValue(Max<ui32>())});
                    continue;
                }
            }
            const std::vector<const TVSlotInfo*> moves = SelectTargetLocationMoves(*FindGroup(groupId), targets);
            if (!moves.empty()) {
                auto update = std::make_unique<TEvControllerUpdateSelfHealInfo>();
                update->TargetLocationCandidate = moves.front()->GetVDiskId();
                Send(SelfHealId, update.release());
                break;
            }
        }
        if (it == StoragePoolGroups.end()) {
            TargetLocationCursor.reset();
        }
    }

    void TBlobStorageController::UpdateSelfHealCounters() {
        // WARNING: keep this logic consistent with updateSelfHealCounters flag calculation in CommitConfigUpdates
        const TInstant now = TActivationContext::Now();
        bool reschedule = false;

        auto updateDiskCounters = [&](
                NKikimrBlobStorage::EDriveStatus status,
                NBlobStorageController::EPercentileCounters histCounter,
                NBlobStorageController::ESimpleCounters groups,
                NBlobStorageController::ESimpleCounters slots,
                NBlobStorageController::ESimpleCounters bytes) {

            // build histogram of PDisks in faulty state with VSlots over 'em
            auto& histo = TabletCounters->Percentile()[histCounter];
            histo.Clear();
            const auto& ranges = histo.GetRanges(); // a sorted vector of ranges
            for (const auto& [pdiskId, pdisk] : PDisks) {
               if (pdisk->Status == status && pdisk->NumActiveDynamicSlots) {
                    const ui64 passed = (now - pdisk->StatusTimestamp).Seconds();
                    auto comp = [](const ui64 value, const auto& range) { return value < range.RangeVal; };
                    const size_t idx = std::upper_bound(ranges.begin(), ranges.end(), passed, comp) - ranges.begin() - 1;
                    histo.IncrementForRange(idx);
                    reschedule = true;
                }
            }

            // calculate some simple counters
            ui64 vslotsOnFaultyPDisks = 0;
            ui64 bytesOnFaultyPDisks = 0;
            std::unordered_set<TGroupId> groupsWithSlotsOnFaultyPDisks;
            for (const auto& [vslotId, vslot] : VSlots) {
                if (!vslot->IsBeingDeleted() && vslot->PDisk->Status == status) {
                    ++vslotsOnFaultyPDisks;
                    bytesOnFaultyPDisks += vslot->Metrics.GetAllocatedSize();
                    groupsWithSlotsOnFaultyPDisks.insert(vslot->GroupId);
                }
            }
            auto& s = TabletCounters->Simple();
            s[groups].Set(groupsWithSlotsOnFaultyPDisks.size());
            s[slots].Set(vslotsOnFaultyPDisks);
            s[bytes].Set(bytesOnFaultyPDisks);
        };

        updateDiskCounters(
            NKikimrBlobStorage::EDriveStatus::FAULTY,
            NBlobStorageController::COUNTER_FAULTY_USETTLED_PDISKS,
            NBlobStorageController::COUNTER_GROUPS_WITH_SLOTS_ON_FAULTY_DISKS,
            NBlobStorageController::COUNTER_SLOTS_ON_FAULTY_DISKS,
            NBlobStorageController::COUNTER_BYTES_ON_FAULTY_DISKS
        );

        updateDiskCounters(
            NKikimrBlobStorage::EDriveStatus::TO_BE_REMOVED,
            NBlobStorageController::COUNTER_TO_BE_REMOVED_USETTLED_PDISKS,
            NBlobStorageController::COUNTER_GROUPS_WITH_SLOTS_ON_TO_BE_REMOVED_DISKS,
            NBlobStorageController::COUNTER_SLOTS_ON_TO_BE_REMOVED_DISKS,
            NBlobStorageController::COUNTER_BYTES_ON_TO_BE_REMOVED_DISKS
        );

        TabletCounters->Simple()[NBlobStorageController::COUNTER_SELF_HEAL_UNREASSIGNABLE_GROUPS] = SelfHealUnreassignableGroups->load();
        TabletCounters->Simple()[NBlobStorageController::COUNTER_GROUP_LAYOUT_SANITIZER_INVALID_GROUPS] = GroupLayoutSanitizerInvalidGroups->load();

        Schedule(TDuration::Seconds(15), new TEvPrivate::TEvUpdateSelfHealCounters);
    }

    TSelfHealSettings ParseSelfHealSettings(const std::shared_ptr<const NKikimrBlobStorage::TStorageConfig> storageConfig) {
        TSelfHealSettings settings;

        if (!storageConfig->HasBlobStorageConfig()) {
            return settings;
        }

        const auto& bsConfig = storageConfig->GetBlobStorageConfig();

        if (!bsConfig.HasBscSettings()) {
            return settings;
        }

        const auto& bscSettings = bsConfig.GetBscSettings();

        if (!bscSettings.HasSelfHealSettings()) {
            return settings;
        }

        const auto& selfHealSettings = bscSettings.GetSelfHealSettings();

        if (selfHealSettings.HasPreferLessOccupiedRack()) {
            settings.PreferLessOccupiedRack = selfHealSettings.GetPreferLessOccupiedRack();
        }
        if (selfHealSettings.HasWithAttentionToReplication()) {
            settings.WithAttentionToReplication = selfHealSettings.GetWithAttentionToReplication();
        }

        return settings;
    }

} // NKikimr::NBsController

template<>
void Out<std::nullopt_t>(IOutputStream& out, const std::nullopt_t&) {
    out << "null";
}

template<>
void Out<std::optional<NKikimrBlobStorage::EVDiskStatus>>(IOutputStream& out, const std::optional<NKikimrBlobStorage::EVDiskStatus>& s) {
    if (s) {
        out << *s;
    } else {
        out << std::nullopt;
    }
}
