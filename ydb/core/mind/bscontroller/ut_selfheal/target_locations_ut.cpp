#include <library/cpp/testing/unittest/registar.h>
#include <ydb/core/mind/bscontroller/ut_helpers.h>

#include "env.h"

#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/mind/bscontroller/layout_helpers.h>
#include <ydb/library/testlib/helpers.h>

#include <algorithm>
#include <set>

namespace {

using TBaseConfig = NKikimrBlobStorage::TBaseConfig;
using TRequest = NKikimrBlobStorage::TConfigRequest;
using TResponse = NKikimrBlobStorage::TConfigResponse;
using TFilterList = NKikimrBlobStorage::TPDiskFilterList;

ui32 DataCenter(ui32 nodeId, ui32 racksPerDC = 4) {
    return 1 + (nodeId - 1) / racksPerDC;
}

void SetLocations(TFilterList* list, TFilterList::EPurpose purpose, std::initializer_list<ui32> targets) {
    list->SetPurpose(purpose);
    for (const ui32 target : targets) {
        list->AddFilters()->AddProperty()->MutableLocation()->SetDataCenter(ToString(target));
    }
}

struct TMigrationEnv : TEnvironmentSetup {
    const TGroupGeometryInfo Geometry;

    explicit TMigrationEnv(ui32 pools = 1, TErasureType::EErasureSpecies erasure = TBlobStorageGroupType::ErasureMirror3dc,
            ui32 racksPerDC = 4, ui32 nodesPerRack = 1)
        : TEnvironmentSetup(4 * racksPerDC * nodesPerRack, [erasure, racksPerDC, nodesPerRack](ui32 nodeId) {
            const ui32 rack = 1 + (nodeId - 1) / nodesPerRack;
            ui32 dataCenter = DataCenter(rack, racksPerDC);
            if (erasure == TBlobStorageGroupType::Erasure4Plus2Block) {
                dataCenter = 1;
            }
            return TNodeLocation(ToString(dataCenter), TString(), ToString(rack), ToString(nodeId));
        })
        , Geometry(CreateGroupGeometry(erasure))
    {
        TRequest request;
        DefineBox(1, {{"/dev/rot", NKikimrBlobStorage::ROT}, {"/dev/ssd", NKikimrBlobStorage::SSD}},
            {{1, NodeCount}}, &request);
        for (ui32 pool = 1; pool <= pools; ++pool) {
            NKikimrBlobStorage::EPDiskType type = NKikimrBlobStorage::ROT;
            if (pool == 2) {
                type = NKikimrBlobStorage::SSD;
            }
            DefineStoragePool(1, pool, 1, type, {}, &request, TBlobStorageGroupType::ErasureSpeciesName(erasure));
            auto* definition = request.MutableCommand(request.CommandSize() - 1)->MutableDefineStoragePool();
            SetLocations(definition->AddAdditionalPDiskFilters(), TFilterList::TargetLocations, {1, 2, 3});
        }
        Apply(request);
        WaitForNodeWardensToConnect();
        request.Clear();
        auto* settings = request.AddCommand()->MutableUpdateSettings();
        settings->AddEnableDonorMode(true);
        settings->AddUseSelfHealLocalPolicy(true);
        Apply(request);

        Sim(TDuration::Minutes(1));
    }

    TResponse Apply(const TRequest& request) {
        const auto response = Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        return response;
    }

    TBaseConfig Read() {
        TRequest request;
        QueryBaseConfig(&request);
        const auto config = Apply(request).GetStatus(0).GetBaseConfig();
        TString error;
        UNIT_ASSERT_C(CheckBaseConfigLayout(Geometry, config, false, error), error);
        return config;
    }

    void Update(ui64 pool, std::initializer_list<ui32> targets, bool reset = false,
            TFilterList::EPurpose purpose = TFilterList::TargetLocations) {
        TFilterList list;
        SetLocations(&list, purpose, targets);
        UpdateFilters(pool, list, reset);
    }

    void UpdateFilters(ui64 pool, const TFilterList& list, bool reset = false) {
        TRequest request;
        auto* change = request.AddCommand()->MutableUpdateStoragePoolPDiskFilters();
        change->SetBoxId(1);
        change->SetStoragePoolId(pool);
        change->SetItemConfigGeneration(Max<ui64>());
        if (reset) {
            change->AddResetPurposes(list.GetPurpose());
        } else {
            change->AddAdditionalPDiskFilters()->CopyFrom(list);
        }
        Apply(request);
    }

    std::unique_ptr<IEventHandle> HoldMigration(TDuration timeout = TDuration::Minutes(1)) {
        std::unique_ptr<IEventHandle> held;
        Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvBlobStorage::EvControllerConfigRequest
                    && event->Get<TEvBlobStorage::TEvControllerConfigRequest>()->RepairOperation
                        == EGroupRepairOperation::TargetLocationMigration) {
                held = std::move(event);
                return false;
            }
            return true;
        };
        const TInstant deadline = Runtime->GetClock() + timeout;
        Runtime->Sim([&] { return !held && Runtime->GetClock() < deadline; });
        Runtime->FilterFunction = {};
        UNIT_ASSERT(held);
        return held;
    }

    TResponse ReleaseMigration(std::unique_ptr<IEventHandle> held) {
        const TActorId reassigner = held->Sender;
        std::optional<TResponse> result;
        Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            if (event->Recipient == reassigner && event->GetTypeRewrite() == TEvBlobStorage::EvControllerConfigResponse) {
                result = event->Get<TEvBlobStorage::TEvControllerConfigResponse>()->Record.GetResponse();
            }
            return true;
        };
        Runtime->Send(std::move(held), NodeId);
        const TInstant deadline = Runtime->GetClock() + TDuration::Seconds(5);
        Runtime->Sim([&] { return !result && Runtime->GetClock() < deadline; });
        Runtime->FilterFunction = {};
        UNIT_ASSERT(result);
        return *result;
    }
};

const TBaseConfig::TGroup& Group(const TBaseConfig& config, ui64 pool) {
    const auto it = std::ranges::find_if(config.GetGroup(), [pool](const auto& group) {
        return group.GetStoragePoolId() == pool;
    });
    UNIT_ASSERT(it != config.GetGroup().end());
    return *it;
}

void CheckMove(const TBaseConfig::TGroup& before, const TBaseConfig::TGroup& after, ui32 source) {
    UNIT_ASSERT_VALUES_EQUAL(after.GetGroupId(), before.GetGroupId());
    UNIT_ASSERT_VALUES_EQUAL(after.GetGroupGeneration(), before.GetGroupGeneration() + 1);
    UNIT_ASSERT_VALUES_EQUAL(after.GetOperatingStatus(), NKikimrBlobStorage::TGroupStatus::FULL);
    UNIT_ASSERT_VALUES_EQUAL(after.VSlotIdSize(), 9);
    ui32 moved = 0;
    for (size_t position = 0; position < before.VSlotIdSize(); ++position) {
        const TVSlotId from(before.GetVSlotId(position));
        const TVSlotId to(after.GetVSlotId(position));
        if (DataCenter(from.NodeId) == source) {
            UNIT_ASSERT_VALUES_EQUAL(DataCenter(to.NodeId), 4);
            ++moved;
        } else {
            UNIT_ASSERT(from == to);
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(moved, 3);
}

} // namespace

Y_UNIT_TEST_SUITE(StoragePoolTargetLocations) {
    Y_UNIT_TEST(KeepMatchingRacksUnlessTheyPreventPlacement) {
        TMigrationEnv env;
        const auto before = env.Read();
        const auto& original = Group(before, 1);
        std::vector<ui32> occupied;
        for (const auto& slot : original.GetVSlotId()) {
            if (DataCenter(slot.GetNodeId()) == 1) {
                occupied.push_back(slot.GetNodeId());
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(occupied.size(), 3);
        const auto updateRacks = [&](std::initializer_list<ui32> racks) {
            TFilterList targets;
            SetLocations(&targets, TFilterList::TargetLocations, {2, 3, 4});
            for (const ui32 rack : racks) {
                auto* location = targets.AddFilters()->AddProperty()->MutableLocation();
                location->SetDataCenter("1");
                location->SetRack(ToString(rack));
            }
            env.UpdateFilters(1, targets);
            return env.ReleaseMigration(env.HoldMigration());
        };

        // Each node is its own rack. Allow two occupied racks and the spare in DC1.
        ui32 spare = 1;
        while (std::ranges::find(occupied, spare) != occupied.end()) {
            ++spare;
        }
        UNIT_ASSERT_VALUES_EQUAL(DataCenter(spare), 1);
        const auto partial = updateRacks({occupied[0], occupied[1], spare});
        UNIT_ASSERT_C(partial.GetSuccess(), partial.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(partial.GetStatus(0).ReassignedItemSize(), 1);
        env.Sim(TDuration::Minutes(2));
        const auto intermediate = env.Read();
        const auto& retained = Group(intermediate, 1);
        UNIT_ASSERT_VALUES_EQUAL(retained.GetGroupId(), original.GetGroupId());
        UNIT_ASSERT_VALUES_EQUAL(retained.GetGroupGeneration(), original.GetGroupGeneration() + 1);
        UNIT_ASSERT_VALUES_EQUAL(retained.GetOperatingStatus(), NKikimrBlobStorage::TGroupStatus::FULL);
        for (size_t position = 0; position < original.VSlotIdSize(); ++position) {
            const TVSlotId from(original.GetVSlotId(position));
            const TVSlotId to(retained.GetVSlotId(position));
            if (from.NodeId == occupied[2]) {
                UNIT_ASSERT_VALUES_EQUAL(to.NodeId, spare);
            } else {
                UNIT_ASSERT(from == to);
            }
        }

        // One allowed rack cannot host the realm. The retry must include that rack too.
        const auto whole = updateRacks({occupied[0]});
        UNIT_ASSERT_C(whole.GetSuccess(), whole.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(whole.GetStatus(0).ReassignedItemSize(), 3);
        env.Sim(TDuration::Minutes(2));
        const auto after = env.Read();
        CheckMove(retained, Group(after, 1), 1);
        for (const auto& item : whole.GetStatus(0).GetReassignedItem()) {
            const TVDiskID disk = VDiskIDFromVDiskID(item.GetVDiskId());
            const size_t position = disk.FailRealm * 3u + disk.FailDomain;
            UNIT_ASSERT_VALUES_EQUAL(disk.GroupGeneration, retained.GetGroupGeneration());
            UNIT_ASSERT(TVSlotId(item.GetFrom()) == TVSlotId(retained.GetVSlotId(position)));
            UNIT_ASSERT(TVSlotId(item.GetTo()) == TVSlotId(Group(after, 1).GetVSlotId(position)));
        }
    }

    Y_UNIT_TEST(DestinationMoodChangesDuringProbe) {
        TMigrationEnv env;
        const auto before = env.Read();
        env.Update(1, {2, 3, 4});
        std::unique_ptr<IEventHandle> held = env.HoldMigration();

        // The mock still reports normal metrics. Either unavailable disk would give DC4 a third rack.
        std::vector<NKikimrBlobStorage::TPDiskId> destinations;
        for (const auto& disk : before.GetPDisk()) {
            if (DataCenter(disk.GetNodeId()) == 4 && disk.GetType() == NKikimrBlobStorage::ROT) {
                auto& target = destinations.emplace_back();
                target.SetNodeId(disk.GetNodeId());
                target.SetPDiskId(disk.GetPDiskId());
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(destinations.size(), 4);
        TRequest stop;
        stop.AddCommand()->MutableStopPDisk()->MutableTargetPDiskId()->CopyFrom(destinations[0]);
        env.Apply(stop);
        TRequest readOnly;
        auto* change = readOnly.AddCommand()->MutableSetPDiskReadOnly();
        change->MutableTargetPDiskId()->CopyFrom(destinations[1]);
        change->SetValue(true);
        env.Apply(readOnly);
        const auto blocked = env.ReleaseMigration(std::move(held));
        UNIT_ASSERT(!blocked.GetSuccess());
        UNIT_ASSERT_VALUES_EQUAL(blocked.GetStatus(0).ReassignedItemSize(), 0);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_VALUES_EQUAL(Group(env.Read(), 1).SerializeAsString(), Group(before, 1).SerializeAsString());

        change->SetValue(false);
        env.Apply(readOnly);
        env.Sim(TDuration::Minutes(2));
        const auto after = env.Read();
        CheckMove(Group(before, 1), Group(after, 1), 1);
        for (const auto& slot : Group(after, 1).GetVSlotId()) {
            UNIT_ASSERT_UNEQUAL(slot.GetNodeId(), destinations[0].GetNodeId());
        }
    }

    void CheckDonor(const TBaseConfig& during, TVSlotId from, TVSlotId to) {
        const auto it = std::ranges::find_if(during.GetVSlot(), [&](const auto& slot) {
            return TVSlotId(slot.GetVSlotId()) == to;
        });
        UNIT_ASSERT(it != during.GetVSlot().end());
        UNIT_ASSERT(!it->GetReady());
        UNIT_ASSERT_VALUES_EQUAL(it->DonorsSize(), 1);
        UNIT_ASSERT(TVSlotId(it->GetDonors(0).GetVSlotId()) == from);
    }

    TBaseConfig CheckRealmReplacementAndRetireDonors(TMigrationEnv& env, const TBaseConfig::TGroup& original,
            const TResponse& response, ui32 source = 1) {
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(0).ReassignedItemSize(), 3);
        const auto during = env.Read();
        UNIT_ASSERT_VALUES_EQUAL(Group(during, 1).GetOperatingStatus(), NKikimrBlobStorage::TGroupStatus::PARTIAL);
        std::set<size_t> positions;
        for (const auto& item : response.GetStatus(0).GetReassignedItem()) {
            const TVDiskID disk = VDiskIDFromVDiskID(item.GetVDiskId());
            UNIT_ASSERT_VALUES_EQUAL(disk.GroupGeneration, original.GetGroupGeneration());
            const size_t position = disk.FailRealm * 3u + disk.FailDomain;
            UNIT_ASSERT(positions.insert(position).second);
            UNIT_ASSERT_VALUES_EQUAL(DataCenter(item.GetFrom().GetNodeId()), source);
            UNIT_ASSERT(TVSlotId(item.GetFrom()) == TVSlotId(original.GetVSlotId(position)));
            UNIT_ASSERT(TVSlotId(item.GetTo()) == TVSlotId(Group(during, 1).GetVSlotId(position)));
            CheckDonor(during, TVSlotId(item.GetFrom()), TVSlotId(item.GetTo()));
        }
        env.Sim(TDuration::Minutes(2));
        auto after = env.Read();
        CheckMove(original, Group(after, 1), source);
        for (const auto& slot : after.GetVSlot()) {
            UNIT_ASSERT(slot.GetReady());
            UNIT_ASSERT_VALUES_EQUAL(slot.DonorsSize(), 0);
        }
        return after;
    }

    Y_UNIT_TEST(PendingDecommitCannotSplitStrictRealm) {
        TMigrationEnv env;
        TRequest settings;
        settings.AddCommand()->MutableUpdateSettings()->AddAllowMultipleRealmsOccupation(false);
        env.Apply(settings);
        const auto before = env.Read();
        const auto& original = Group(before, 1);
        const auto source = std::ranges::find_if(original.GetVSlotId(), [](const auto& slot) {
            return DataCenter(slot.GetNodeId()) == 1;
        });
        UNIT_ASSERT(source != original.GetVSlotId().end());

        TFilterList targets;
        SetLocations(&targets, TFilterList::TargetLocations, {2, 3, 4});
        auto* location = targets.AddFilters()->AddProperty()->MutableLocation();
        location->SetDataCenter("1");
        location->SetRack(ToString(source->GetNodeId()));
        env.UpdateFilters(1, targets);
        std::unique_ptr<IEventHandle> held = env.HoldMigration();

        // The only matching DC1 rack becomes pending after the probe. Keeping it
        // and placing its two peers in DC4 would violate the controller's layout.
        TRequest request;
        auto* change = request.AddCommand()->MutableUpdateDriveStatus();
        change->MutableHostKey()->SetNodeId(source->GetNodeId());
        change->SetPDiskId(source->GetPDiskId());
        change->SetDecommitStatus(NKikimrBlobStorage::DECOMMIT_PENDING);
        env.Apply(request);
        CheckRealmReplacementAndRetireDonors(env, original, env.ReleaseMigration(std::move(held)));
    }

    Y_UNIT_TEST_TWIN(ReplaceRealmAndRetireDonors, plannedMaintenance) {
        TMigrationEnv env;
        const auto before = env.Read();
        env.Update(1, {2, 3, 4});
        const auto& original = Group(before, 1);
        const auto source = std::ranges::find_if(original.GetVSlotId(), [](const auto& slot) {
            return DataCenter(slot.GetNodeId()) == 1;
        });
        UNIT_ASSERT(source != original.GetVSlotId().end());
        if (plannedMaintenance) {
            TRequest request;
            auto* change = request.AddCommand()->MutableUpdateDriveStatus();
            change->MutableHostKey()->SetNodeId(source->GetNodeId());
            change->SetPDiskId(source->GetPDiskId());
            change->SetMaintenanceStatus(NKikimrBlobStorage::TMaintenanceStatus::LONG_TERM_MAINTENANCE_PLANNED);
            env.Apply(request);
        }
        // Allow time for single-slot maintenance retries to back off between scans.
        std::unique_ptr<IEventHandle> held = env.HoldMigration(TDuration::Minutes(2));
        env.Update(1, {4, 3, 2});
        const auto response = env.ReleaseMigration(std::move(held));
        const auto after = CheckRealmReplacementAndRetireDonors(env, original, response);
        if (plannedMaintenance) {
            const auto disk = std::ranges::find_if(after.GetPDisk(), [&](const auto& pdisk) {
                return pdisk.GetNodeId() == source->GetNodeId() && pdisk.GetPDiskId() == source->GetPDiskId();
            });
            UNIT_ASSERT(disk != after.GetPDisk().end());
            UNIT_ASSERT_VALUES_EQUAL(disk->GetMaintenanceStatus(),
                NKikimrBlobStorage::TMaintenanceStatus::LONG_TERM_MAINTENANCE_PLANNED);
        }
    }

    void RejectDecommissioningInDC4(TMigrationEnv& env, const TBaseConfig& before) {
        // All four target racks still accept ordinary moves, but no decommissioning moves.
        TRequest request;
        for (const auto& disk : before.GetPDisk()) {
            if (DataCenter(disk.GetNodeId()) == 4 && disk.GetType() == NKikimrBlobStorage::ROT) {
                auto* change = request.AddCommand()->MutableUpdateDriveStatus();
                change->MutableHostKey()->SetNodeId(disk.GetNodeId());
                change->SetPDiskId(disk.GetPDiskId());
                change->SetDecommitStatus(NKikimrBlobStorage::DECOMMIT_REJECTED);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(request.CommandSize(), 4);
        env.Apply(request);
    }

    Y_UNIT_TEST(OrdinaryMigrationToDecommitRejectedDisks) {
        TMigrationEnv env;
        const auto before = env.Read();
        env.Update(1, {2, 3, 4});
        std::unique_ptr<IEventHandle> held = env.HoldMigration();

        RejectDecommissioningInDC4(env, before);
        const auto response = env.ReleaseMigration(std::move(held));
        const auto after = CheckRealmReplacementAndRetireDonors(env, Group(before, 1), response);
        std::set<TPDiskId> rejected;
        for (const auto& disk : after.GetPDisk()) {
            if (DataCenter(disk.GetNodeId()) == 4 && disk.GetType() == NKikimrBlobStorage::ROT) {
                UNIT_ASSERT_VALUES_EQUAL(disk.GetDecommitStatus(), NKikimrBlobStorage::DECOMMIT_REJECTED);
                rejected.emplace(disk.GetNodeId(), disk.GetPDiskId());
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(rejected.size(), 4);
        for (const auto& item : response.GetStatus(0).GetReassignedItem()) {
            UNIT_ASSERT(rejected.contains(TVSlotId(item.GetTo()).ComprisingPDiskId()));
        }
    }

    Y_UNIT_TEST_TWIN(DecommissionDuringRealmMigration, evacuateOnlyOnFallback) {
        TMigrationEnv env;
        TRequest enable;
        auto* settings = enable.AddCommand()->MutableUpdateSettings();
        settings->AddEnableSelfHeal(true);
        if (evacuateOnlyOnFallback) {
            settings->AddAllowMultipleRealmsOccupation(false);
        }
        env.Apply(enable);
        const auto before = env.Read();
        const auto& original = Group(before, 1);
        const google::protobuf::RepeatedPtrField<NKikimrBlobStorage::TVSlotId>& slots = original.GetVSlotId();
        const auto source = std::find_if(slots.rbegin(), slots.rend(), [](const auto& slot) {
            return DataCenter(slot.GetNodeId()) == 1;
        });
        UNIT_ASSERT(source != slots.rend());
        const TPDiskId evacuating(source->GetNodeId(), source->GetPDiskId());
        TFilterList targets;
        SetLocations(&targets, TFilterList::TargetLocations, {2, 3, 4});
        if (evacuateOnlyOnFallback) {
            // Only the whole-realm retry needs to move this matching rack.
            auto* location = targets.AddFilters()->AddProperty()->MutableLocation();
            location->SetDataCenter("1");
            location->SetRack(ToString(evacuating.NodeId));
        }
        env.UpdateFilters(1, targets);
        std::unique_ptr<IEventHandle> held = env.HoldMigration();

        // Start evacuation after the probe, on a peer other than the first migration candidate.
        const auto setDecommit = [&](TPDiskId id, NKikimrBlobStorage::EDecommitStatus status) {
            TRequest request;
            auto* change = request.AddCommand()->MutableUpdateDriveStatus();
            change->MutableHostKey()->SetNodeId(id.NodeId);
            change->SetPDiskId(id.PDiskId);
            change->SetDecommitStatus(status);
            env.Apply(request);
        };
        setDecommit(evacuating, NKikimrBlobStorage::DECOMMIT_IMMINENT);
        std::vector<TPDiskId> destinations;
        for (const auto& disk : before.GetPDisk()) {
            if (DataCenter(disk.GetNodeId()) == 4 && disk.GetType() == NKikimrBlobStorage::ROT) {
                destinations.emplace_back(disk.GetNodeId(), disk.GetPDiskId());
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(destinations.size(), 4);
        setDecommit(destinations[0], NKikimrBlobStorage::DECOMMIT_REJECTED);
        setDecommit(destinations[1], NKikimrBlobStorage::DECOMMIT_REJECTED);
        if (!evacuateOnlyOnFallback) {
            // The imminent peer is now the first candidate. Only a fresh probe can try it.
            const auto stale = env.ReleaseMigration(std::move(held));
            UNIT_ASSERT(!stale.GetSuccess());
            UNIT_ASSERT_VALUES_EQUAL(stale.GetStatus(0).ReassignedItemSize(), 0);
            held = env.HoldMigration(TDuration::Minutes(2));
        }
        const auto blocked = env.ReleaseMigration(std::move(held));
        UNIT_ASSERT(!blocked.GetSuccess());
        UNIT_ASSERT_VALUES_EQUAL(blocked.GetStatus(0).ReassignedItemSize(), 0);
        UNIT_ASSERT(std::ranges::any_of(blocked.GetStatus(0).GetFailParam(), [](const auto& param) {
            // The mapper must exclude both rejected destinations in addition to the evacuating source.
            return param.GetGroupMapperError().GetTotalStats().GetDecommission() == 3;
        }));
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_VALUES_EQUAL(Group(env.Read(), 1).SerializeAsString(), original.SerializeAsString());

        // Restore just enough eligible racks, leaving one rejected destination and the evacuation active.
        setDecommit(destinations[1], NKikimrBlobStorage::DECOMMIT_NONE);
        const auto response = env.ReleaseMigration(env.HoldMigration(TDuration::Minutes(2)));
        const auto after = CheckRealmReplacementAndRetireDonors(env, original, response);
        for (const auto& slot : Group(after, 1).GetVSlotId()) {
            UNIT_ASSERT(TVSlotId(slot).ComprisingPDiskId() != destinations[0]);
        }
        const auto disk = std::ranges::find_if(after.GetPDisk(), [&](const auto& pdisk) {
            return TPDiskId(pdisk.GetNodeId(), pdisk.GetPDiskId()) == evacuating;
        });
        UNIT_ASSERT(disk != after.GetPDisk().end());
        UNIT_ASSERT_VALUES_EQUAL(disk->GetDecommitStatus(), NKikimrBlobStorage::DECOMMIT_IMMINENT);
    }

    void CheckMigrationWithRetainedEvacuation(TMigrationEnv& env, bool migrateFirstRealm,
            std::initializer_list<int> evacuatingPositions, bool rejectDecommissioning = false) {
        TRequest enable;
        enable.AddCommand()->MutableEnableSelfHeal()->SetEnable(true);
        env.Apply(enable);
        const auto before = env.Read();
        const auto& original = Group(before, 1);
        UNIT_ASSERT_VALUES_EQUAL(original.VSlotIdSize(), 9);

        // Each node has just one ROT disk, so local self-heal cannot evacuate it.
        TRequest request;
        for (const int position : evacuatingPositions) {
            const auto& slot = original.GetVSlotId(position);
            auto* change = request.AddCommand()->MutableUpdateDriveStatus();
            change->MutableHostKey()->SetNodeId(slot.GetNodeId());
            change->SetPDiskId(slot.GetPDiskId());
            change->SetDecommitStatus(NKikimrBlobStorage::DECOMMIT_IMMINENT);
        }
        env.Apply(request);

        // Realm order need not match DC order. Keep one evacuating realm and the third realm.
        int sourcePosition = 0;
        int retainedPosition = 3;
        if (!migrateFirstRealm) {
            std::swap(sourcePosition, retainedPosition);
        }
        const auto& retained = original.GetVSlotId(retainedPosition);
        env.Update(1, {DataCenter(retained.GetNodeId()), DataCenter(original.GetVSlotId(6).GetNodeId()), 4});
        std::unique_ptr<IEventHandle> held = env.HoldMigration(TDuration::Minutes(2));
        if (rejectDecommissioning) {
            RejectDecommissioningInDC4(env, before);
        }
        const auto response = env.ReleaseMigration(std::move(held));
        const ui32 source = DataCenter(original.GetVSlotId(sourcePosition).GetNodeId());
        const auto after = CheckRealmReplacementAndRetireDonors(env, original, response, source);
        const auto disk = std::ranges::find_if(after.GetPDisk(), [&](const auto& pdisk) {
            return pdisk.GetNodeId() == retained.GetNodeId() && pdisk.GetPDiskId() == retained.GetPDiskId();
        });
        UNIT_ASSERT(disk != after.GetPDisk().end());
        UNIT_ASSERT_VALUES_EQUAL(disk->GetDecommitStatus(), NKikimrBlobStorage::DECOMMIT_IMMINENT);
    }

    Y_UNIT_TEST_TWIN(DecommissionInTwoRealms, migrateFirstRealm) {
        // Require a single generation change even when the imminent slot could move first.
        TMigrationEnv env;
        TRequest settings;
        settings.AddCommand()->MutableUpdateSettings()->AddAllowMultipleRealmsOccupation(false);
        env.Apply(settings);
        CheckMigrationWithRetainedEvacuation(env, migrateFirstRealm, {0, 3});
    }

    Y_UNIT_TEST_TWIN(DecommissionOnlyInRetainedRealm, rejectDecommissioning) {
        TMigrationEnv env;
        CheckMigrationWithRetainedEvacuation(env, true, {3}, rejectDecommissioning);
    }

    Y_UNIT_TEST(DecommissionBlock42ToSpareRack) {
        TMigrationEnv env(1, TBlobStorageGroupType::Erasure4Plus2Block);
        TRequest enable;
        enable.AddCommand()->MutableEnableSelfHeal()->SetEnable(true);
        env.Apply(enable);
        const auto before = env.Read();
        const auto& original = Group(before, 1);
        UNIT_ASSERT_VALUES_EQUAL(original.VSlotIdSize(), 8);
        const TVSlotId source(original.GetVSlotId(0));
        TRequest request;
        auto* change = request.AddCommand()->MutableUpdateDriveStatus();
        change->MutableHostKey()->SetNodeId(source.NodeId);
        change->SetPDiskId(source.PDiskId);
        change->SetDecommitStatus(NKikimrBlobStorage::DECOMMIT_IMMINENT);
        env.Apply(request);

        // Local repair cannot leave the excluded node. Allow exactly one spare rack in the same DC.
        std::set<ui32> racks;
        for (const auto& slot : original.GetVSlotId()) {
            racks.insert(slot.GetNodeId());
        }
        ui32 spare = 1;
        while (racks.contains(spare)) {
            ++spare;
        }
        racks.erase(source.NodeId);
        racks.insert(spare);
        TFilterList targets;
        targets.SetPurpose(TFilterList::TargetLocations);
        for (const ui32 rack : racks) {
            auto* location = targets.AddFilters()->AddProperty()->MutableLocation();
            location->SetDataCenter("1");
            location->SetRack(ToString(rack));
        }
        env.UpdateFilters(1, targets);
        const auto response = env.ReleaseMigration(env.HoldMigration(TDuration::Minutes(2)));
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(0).ReassignedItemSize(), 1);
        const auto& item = response.GetStatus(0).GetReassignedItem(0);
        UNIT_ASSERT_VALUES_EQUAL(VDiskIDFromVDiskID(item.GetVDiskId()).GroupGeneration, original.GetGroupGeneration());
        UNIT_ASSERT(TVSlotId(item.GetFrom()) == source);
        const TVSlotId destination(item.GetTo());
        UNIT_ASSERT_VALUES_EQUAL(destination.NodeId, spare);
        CheckDonor(env.Read(), source, destination);

        env.Sim(TDuration::Minutes(2));
        const auto after = env.Read();
        const auto& migrated = Group(after, 1);
        UNIT_ASSERT_VALUES_EQUAL(migrated.GetGroupId(), original.GetGroupId());
        UNIT_ASSERT_VALUES_EQUAL(migrated.GetGroupGeneration(), original.GetGroupGeneration() + 1);
        UNIT_ASSERT_VALUES_EQUAL(migrated.GetOperatingStatus(), NKikimrBlobStorage::TGroupStatus::FULL);
        UNIT_ASSERT_VALUES_EQUAL(migrated.VSlotIdSize(), original.VSlotIdSize());
        UNIT_ASSERT(TVSlotId(migrated.GetVSlotId(0)) == destination);
        for (size_t position = 1; position < original.VSlotIdSize(); ++position) {
            UNIT_ASSERT(TVSlotId(migrated.GetVSlotId(position)) == TVSlotId(original.GetVSlotId(position)));
        }
        for (const auto& slot : after.GetVSlot()) {
            UNIT_ASSERT(slot.GetReady());
            UNIT_ASSERT_VALUES_EQUAL(slot.DonorsSize(), 0);
        }
        const auto disk = std::ranges::find_if(after.GetPDisk(), [&](const auto& pdisk) {
            return TPDiskId(pdisk.GetNodeId(), pdisk.GetPDiskId()) == source.ComprisingPDiskId();
        });
        UNIT_ASSERT(disk != after.GetPDisk().end());
        UNIT_ASSERT_VALUES_EQUAL(disk->GetDecommitStatus(), NKikimrBlobStorage::DECOMMIT_IMMINENT);
    }

    void CheckEvacuationOrder(TMigrationEnv& env, ui32 groupSize, bool freeRackFirst = false) {
        TRequest enable;
        enable.AddCommand()->MutableEnableSelfHeal()->SetEnable(true);
        env.Apply(enable);
        const auto before = env.Read();
        const auto& original = Group(before, 1);
        UNIT_ASSERT_VALUES_EQUAL(original.VSlotIdSize(), groupSize);
        std::vector<TVSlotId> expected;
        std::set<ui32> nodes;
        std::set<TString> occupiedRacks;
        for (const auto& slot : original.GetVSlotId()) {
            expected.emplace_back(slot);
            nodes.insert(slot.GetNodeId());
            occupiedRacks.insert(env.LocationGenerator(slot.GetNodeId()).GetRackId());
        }
        const TNodeLocation source = env.LocationGenerator(expected[0].NodeId);
        UNIT_ASSERT(env.LocationGenerator(expected[1].NodeId).GetDataCenter() == source.GetDataCenter());
        std::set<TPDiskId> freeRackSpares;
        std::optional<TPDiskId> sameRackSpare;
        for (const auto& disk : before.GetPDisk()) {
            const ui32 nodeId = disk.GetNodeId();
            const TNodeLocation location = env.LocationGenerator(nodeId);
            if (disk.GetType() != NKikimrBlobStorage::ROT || nodes.contains(nodeId)
                    || location.GetDataCenter() != source.GetDataCenter()) {
                continue;
            }
            if (location.GetRackId() == source.GetRackId()) {
                sameRackSpare.emplace(nodeId, disk.GetPDiskId());
            } else if (!occupiedRacks.contains(location.GetRackId())) {
                freeRackSpares.emplace(nodeId, disk.GetPDiskId());
            }
        }
        UNIT_ASSERT(freeRackSpares.size() >= 2);
        UNIT_ASSERT_VALUES_EQUAL(sameRackSpare.has_value(), freeRackFirst);
        // Prefer the unrestricted spare on a tie. With two nodes per rack it is
        // in position 0's rack, so position 0 must leave before position 1 can use it.
        const TPDiskId unrestricted = sameRackSpare.value_or(*freeRackSpares.begin());
        const TPDiskId ordinaryOnly = *freeRackSpares.rbegin();
        nodes.erase(expected[0].NodeId);
        nodes.erase(expected[1].NodeId);
        nodes.insert(unrestricted.NodeId);
        nodes.insert(ordinaryOnly.NodeId);
        TFilterList targets;
        targets.SetPurpose(TFilterList::TargetLocations);
        for (const ui32 nodeId : nodes) {
            targets.AddFilters()->AddProperty()->MutableLocation()->SetUnit(ToString(nodeId));
        }
        env.UpdateFilters(1, targets);
        std::unique_ptr<IEventHandle> held = env.HoldMigration();

        // Position 0 was probed before position 1 needed the only unrestricted spare.
        TRequest request;
        auto* reject = request.AddCommand()->MutableUpdateDriveStatus();
        reject->MutableHostKey()->SetNodeId(ordinaryOnly.NodeId);
        reject->SetPDiskId(ordinaryOnly.PDiskId);
        reject->SetDecommitStatus(NKikimrBlobStorage::DECOMMIT_REJECTED);
        auto* evacuate = request.AddCommand()->MutableUpdateDriveStatus();
        evacuate->MutableHostKey()->SetNodeId(expected[1].NodeId);
        evacuate->SetPDiskId(expected[1].PDiskId);
        evacuate->SetDecommitStatus(NKikimrBlobStorage::DECOMMIT_IMMINENT);
        env.Apply(request);
        const auto stale = env.ReleaseMigration(std::move(held));
        UNIT_ASSERT(!stale.GetSuccess());
        UNIT_ASSERT_VALUES_EQUAL(stale.GetStatus(0).ReassignedItemSize(), 0);

        ui32 generation = original.GetGroupGeneration();
        const auto checkReady = [&] {
            const auto config = env.Read();
            const auto& group = Group(config, 1);
            UNIT_ASSERT_VALUES_EQUAL(group.GetGroupId(), original.GetGroupId());
            UNIT_ASSERT_VALUES_EQUAL(group.GetGroupGeneration(), generation);
            UNIT_ASSERT_VALUES_EQUAL(group.GetOperatingStatus(), NKikimrBlobStorage::TGroupStatus::FULL);
            UNIT_ASSERT_VALUES_EQUAL(group.VSlotIdSize(), expected.size());
            for (size_t position = 0; position < group.VSlotIdSize(); ++position) {
                UNIT_ASSERT(TVSlotId(group.GetVSlotId(position)) == expected[position]);
            }
            for (const auto& slot : config.GetVSlot()) {
                UNIT_ASSERT(slot.GetReady());
                UNIT_ASSERT_VALUES_EQUAL(slot.DonorsSize(), 0);
            }
        };
        const auto move = [&](ui32 position, TPDiskId spare) {
            std::unique_ptr<IEventHandle> next = env.HoldMigration(TDuration::Minutes(2));
            checkReady();
            const auto response = env.ReleaseMigration(std::move(next));
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(0).ReassignedItemSize(), 1);
            const auto& item = response.GetStatus(0).GetReassignedItem(0);
            const TVDiskID disk = VDiskIDFromVDiskID(item.GetVDiskId());
            UNIT_ASSERT_VALUES_EQUAL(disk.GroupGeneration, generation);
            UNIT_ASSERT_VALUES_EQUAL(disk.FailRealm, 0);
            UNIT_ASSERT_VALUES_EQUAL(disk.FailDomain, position);
            UNIT_ASSERT(TVSlotId(item.GetFrom()) == expected[position]);
            const TVSlotId destination(item.GetTo());
            UNIT_ASSERT(destination.ComprisingPDiskId() == spare);
            CheckDonor(env.Read(), expected[position], destination);
            expected[position] = destination;
            ++generation;
        };
        if (freeRackFirst) {
            move(0, ordinaryOnly);
            move(1, unrestricted);
        } else {
            move(1, unrestricted);
            move(0, ordinaryOnly);
        }
        env.Sim(TDuration::Minutes(2));
        checkReady();
    }

    Y_UNIT_TEST(Block42EvacuatesBeforeUsingOrdinarySpare) {
        TMigrationEnv env(1, TBlobStorageGroupType::Erasure4Plus2Block);
        CheckEvacuationOrder(env, 8);
    }

    Y_UNIT_TEST(Block42FreesRackForBlockedEvacuation) {
        TMigrationEnv env(1, TBlobStorageGroupType::Erasure4Plus2Block, 4, 2);
        CheckEvacuationOrder(env, 8, true);
    }

    Y_UNIT_TEST(Mirror3dcEvacuatesBeforeUsingOrdinarySpare) {
        // Three occupied racks and two spares in the same DC. Keep the third slot in place.
        TMigrationEnv env(1, TBlobStorageGroupType::ErasureMirror3dc, 5);
        TRequest settings;
        settings.AddCommand()->MutableUpdateSettings()->AddAllowMultipleRealmsOccupation(false);
        env.Apply(settings);
        CheckEvacuationOrder(env, 9);
    }

    Y_UNIT_TEST(BlockedPoolDoesNotStallOthersAndResumesAfterRestart) {
        TMigrationEnv env(2);
        const auto before = env.Read();
        const auto setCapacity = [&](NKikimrBlobStorage::EDriveStatus status) {
            TRequest request;
            for (const auto& disk : before.GetPDisk()) {
                if (DataCenter(disk.GetNodeId()) == 4 && disk.GetType() == NKikimrBlobStorage::ROT) {
                    env.UpdateDriveStatus({disk.GetNodeId(), disk.GetPDiskId()}, status, &request);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(request.CommandSize(), 4);
            env.Apply(request);
        };
        setCapacity(NKikimrBlobStorage::INACTIVE);
        env.Update(1, {2, 3, 4});
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_VALUES_EQUAL(Group(env.Read(), 1).SerializeAsString(), Group(before, 1).SerializeAsString());

        const TActorId sender = env.Runtime->AllocateEdgeActor(env.NodeId);
        auto* poison = new IEventHandle(TActorId(), sender, new TEvents::TEvPoison);
        env.Runtime->Send(new IEventHandle(MakeTabletResolverID(), sender,
            new TEvTabletResolver::TEvForward(env.TabletId, poison)), env.NodeId);
        const auto forwarded = env.WaitForEdgeActorEvent<TEvTabletResolver::TEvForwardResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(forwarded->Get()->Status, NKikimrProto::OK);
        bool rebooted = false;
        const TInstant deadline = env.Runtime->GetClock() + TDuration::Minutes(1);
        env.Runtime->Sim([&] { return !rebooted && env.Runtime->GetClock() < deadline; },
            [&](IEventHandle& event) { rebooted = event.GetTypeRewrite() == TEvTablet::EvBoot; });
        UNIT_ASSERT(rebooted);
        env.WaitForNodeWardensToConnect();
        env.Update(2, {2, 3, 4});
        env.Sim(TDuration::Minutes(2));
        const auto blocked = env.Read();
        UNIT_ASSERT_VALUES_EQUAL(Group(blocked, 1).SerializeAsString(), Group(before, 1).SerializeAsString());
        CheckMove(Group(before, 2), Group(blocked, 2), 1);

        setCapacity(NKikimrBlobStorage::ACTIVE);
        env.Sim(TDuration::Minutes(2));
        const auto after = env.Read();
        CheckMove(Group(before, 1), Group(after, 1), 1);
        CheckMove(Group(before, 2), Group(after, 2), 1);
    }

    Y_UNIT_TEST(AdditionalFilterChangesDuringProbe) {
        TMigrationEnv env;
        const auto before = env.Read();
        env.Update(1, {2, 3, 4});
        std::unique_ptr<IEventHandle> held = env.HoldMigration();
        // A newer writer can independently restrict placement without changing TargetLocations.
        constexpr TFilterList::EPurpose otherPurpose = static_cast<TFilterList::EPurpose>(42);
        env.Update(1, {1, 2, 3}, false, otherPurpose);
        UNIT_ASSERT(!env.ReleaseMigration(std::move(held)).GetSuccess());
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_VALUES_EQUAL(Group(env.Read(), 1).GetGroupGeneration(), Group(before, 1).GetGroupGeneration());
        env.Update(1, {}, true, otherPurpose);
        env.Sim(TDuration::Minutes(2));
        CheckMove(Group(before, 1), Group(env.Read(), 1), 1);
    }

    Y_UNIT_TEST(WaitForHealthAndRetry) {
        TMigrationEnv env;
        const auto before = env.Read();
        env.Update(1, {2, 3, 4});
        std::unique_ptr<IEventHandle> held = env.HoldMigration();
        const TVSlotId slot(Group(before, 1).GetVSlotId(0));
        TRequest request;
        env.UpdateDriveStatus(slot.ComprisingPDiskId(), NKikimrBlobStorage::INACTIVE, &request);
        env.Apply(request);
        UNIT_ASSERT(!env.ReleaseMigration(std::move(held)).GetSuccess());
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_VALUES_EQUAL(Group(env.Read(), 1).GetGroupGeneration(), Group(before, 1).GetGroupGeneration());
        request.Clear();
        env.UpdateDriveStatus(slot.ComprisingPDiskId(), NKikimrBlobStorage::ACTIVE, &request);
        env.Apply(request);
        env.Sim(TDuration::Minutes(2));
        CheckMove(Group(before, 1), Group(env.Read(), 1), 1);
    }

    Y_UNIT_TEST(ConcurrentReassignmentInvalidatesProbe) {
        TMigrationEnv env;
        const auto before = env.Read();
        env.Update(1, {2, 3, 4});
        std::unique_ptr<IEventHandle> held = env.HoldMigration();

        // Move a different position in the same group while the migration request is in flight.
        TRequest request;
        request.SetAllowUnusableDisks(true);
        const auto& slots = before.GetVSlot();
        const auto source = std::ranges::find_if(slots, [](const auto& slot) {
            return DataCenter(slot.GetVSlotId().GetNodeId()) == 2;
        });
        UNIT_ASSERT(source != slots.end());
        auto* repair = request.AddCommand()->MutableReassignGroupDisk();
        repair->SetGroupId(source->GetGroupId());
        repair->SetGroupGeneration(source->GetGroupGeneration());
        repair->SetFailRealmIdx(source->GetFailRealmIdx());
        repair->SetFailDomainIdx(source->GetFailDomainIdx());
        repair->SetVDiskIdx(source->GetVDiskIdx());
        for (const auto& disk : before.GetPDisk()) {
            if (DataCenter(disk.GetNodeId()) == 2 && disk.GetType() == NKikimrBlobStorage::ROT
                    && std::ranges::none_of(slots, [&](const auto& slot) {
                        return slot.GetVSlotId().GetNodeId() == disk.GetNodeId();
                    })) {
                repair->MutableTargetPDiskId()->SetNodeId(disk.GetNodeId());
                repair->MutableTargetPDiskId()->SetPDiskId(disk.GetPDiskId());
                break;
            }
        }
        UNIT_ASSERT(repair->HasTargetPDiskId());
        env.Apply(request);
        const auto repaired = env.Read();
        UNIT_ASSERT(!env.ReleaseMigration(std::move(held)).GetSuccess());
        env.Sim(TDuration::Minutes(3));
        CheckMove(Group(repaired, 1), Group(env.Read(), 1), 1);
    }

    Y_UNIT_TEST(ResetAndRetargetDuringProbe) {
        TMigrationEnv env;
        const auto before = env.Read();
        env.Update(1, {2, 3, 4});
        std::unique_ptr<IEventHandle> held = env.HoldMigration();
        env.Update(1, {}, true);
        UNIT_ASSERT(!env.ReleaseMigration(std::move(held)).GetSuccess());
        env.Sim(TDuration::Minutes(1));
        env.Update(1, {});
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_VALUES_EQUAL(Group(env.Read(), 1).SerializeAsString(), Group(before, 1).SerializeAsString());

        env.Update(1, {2, 3, 4});
        held = env.HoldMigration();
        env.Update(1, {1, 3, 4});
        UNIT_ASSERT(!env.ReleaseMigration(std::move(held)).GetSuccess());
        env.Sim(TDuration::Minutes(2));
        CheckMove(Group(before, 1), Group(env.Read(), 1), 2);
    }
}
