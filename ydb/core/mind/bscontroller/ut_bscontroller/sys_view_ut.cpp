#include <ydb/core/mind/bscontroller/sys_view.h>
#include <ydb/core/protos/blobstorage_distributed_config.pb.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NActors;
using namespace NKikimr;
using namespace NKikimr::NBsController;

namespace {

struct TFixture {
    TTestBasicRuntime Runtime;
    ::NMonitoring::TDynamicCounterPtr Counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
    TActorId Collector;
    TActorId Edge;
    TBlobStorageController::THostRecordMap Hosts;
    ui32 Calculations = 0;
    bool BlockResponses = false;
    TEvCalculateStorageStatsResponse::TPtr DelayedResponse;
    TTestActorRuntimeBase::TEventObserverHolder Observer;

    TFixture() {
        TAppPrepare app;
        Runtime.Initialize(app.Unwrap());
        Edge = Runtime.AllocateEdgeActor();
        Collector = Runtime.Register(CreateSystemViewsCollector(Counters));
        Runtime.EnableScheduleForActor(Collector);
        Observer = Runtime.AddObserver<TEvCalculateStorageStatsResponse>([&](auto& ev) {
            if (BlockResponses) {
                UNIT_ASSERT(!DelayedResponse);
                DelayedResponse = ev.Release();
            } else {
                ++Calculations;
            }
        });

        NKikimrBlobStorage::TStorageConfig config;
        for (ui32 i = 0; i < 8; ++i) {
            auto* node = config.AddAllNodes();
            node->SetNodeId(Runtime.GetNodeId(0) + i);
            node->SetHost(TStringBuilder() << "host" << i);
            node->SetPort(19001);
            node->MutableLocation()->SetDataCenter("dc");
            node->MutableLocation()->SetRack(TStringBuilder() << "rack" << i);
        }
        Hosts = std::make_shared<TBlobStorageController::THostRecordMapImpl>(config);
    }

    TPDiskId PDiskId(ui32 index = 0) {
        return {Runtime.GetNodeId(0) + index, 1};
    }

    std::unique_ptr<TEvControllerUpdateSystemViews> MakeUpdate() {
        auto update = std::make_unique<TEvControllerUpdateSystemViews>();
        update->HostRecords = Hosts;
        update->GroupReserveMin = 0;
        update->GroupReservePart = 0;
        return update;
    }

    // Without reported metrics the disks look the way they do right after DefineBox.
    void AddPDisks(TEvControllerUpdateSystemViews& update, bool reportedMetrics = true) {
        for (ui32 i = 0; i < 8; ++i) {
            auto& disk = update.State.PDisks[PDiskId(i)];
            disk.SetBoxId(1);
            disk.SetCategory(TPDiskCategory(NPDisk::DEVICE_TYPE_ROT, 0).GetRaw());
            disk.SetExpectedSlotCount(6);
            disk.SetExpectedSlotSize(100);
            disk.SetDecommitStatus("DECOMMIT_NONE");
            if (reportedMetrics) {
                disk.SetEnforcedDynamicSlotSize(100);
                disk.SetTotalSize(600);
            }
        }
    }

    // The static group is known from the very first update, and its PDisk is outside of any box.
    void AddStaticGroup(TEvControllerUpdateSystemViews& update) {
        const auto groupId = TGroupId::FromValue(0);
        auto& disk = update.State.PDisks[PDiskId()];
        disk.SetCategory(TPDiskCategory(NPDisk::DEVICE_TYPE_ROT, 0).GetRaw());
        disk.SetTotalSize(600);
        disk.SetNumActiveSlots(1);
        update.State.VSlots[TVSlotId(PDiskId(), 0)].SetGroupId(groupId.GetRawId());
        update.State.Groups[groupId];
    }

    void AddPool(TEvControllerUpdateSystemViews& update) {
        TSet<TBlobStorageController::TStoragePoolInfo::TPDiskFilter> filters{
            {.Type = NKikimrBlobStorage::ROT}};
        TStringStream data;
        Save(&data, filters);
        auto& pool = update.State.StoragePools[{1, 1}];
        pool.SetPDiskFilter(TBlobStorageController::TStoragePoolInfo::TPDiskFilter::ToString(filters));
        pool.SetPDiskFilterData(data.Str());
        pool.SetErasureSpeciesV2("none");
    }

    void Send(std::unique_ptr<TEvControllerUpdateSystemViews> update) {
        Runtime.Send(new IEventHandle(Collector, Edge, update.release()), 0, true);
    }

    auto ReadStats() {
        using TEvSysView = NSysView::TEvSysView;
        Runtime.Send(new IEventHandle(Collector, Edge, new TEvSysView::TEvGetStorageStatsRequest), 0, true);
        return Runtime.GrabEdgeEventRethrow<TEvSysView::TEvGetStorageStatsResponse>(Edge)->Get()->Record;
    }

    auto FinishCalculation(ui32 expectedCalculations) {
        Runtime.WaitFor("storage stats calculation", [&] { return Calculations >= expectedCalculations; },
            TDuration::Seconds(1));
        // Drain runnable events, including any follow-up calculation, before checking the count.
        Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        auto stats = ReadStats();
        UNIT_ASSERT_VALUES_EQUAL(Calculations, expectedCalculations);
        return stats;
    }

    NKikimrSysView::TStorageStatsEntry FindEntry(const TString& erasure) {
        const auto stats = ReadStats();
        for (const auto& entry : stats.GetEntries()) {
            if (entry.GetErasureSpecies() == erasure && entry.GetPDiskFilter() == "Type:ROT") {
                return entry;
            }
        }
        UNIT_FAIL("Missing storage stats for " << erasure);
        return {};
    }
};

} // namespace

Y_UNIT_TEST_SUITE(BsControllerSystemViews) {
    Y_UNIT_TEST(EmptyStateWaitsForUpdateAndHostRecords) {
        TFixture f;
        UNIT_ASSERT_VALUES_EQUAL(f.ReadStats().EntriesSize(), 0);
        auto update = f.MakeUpdate();
        update->HostRecords.reset();
        f.Send(std::move(update));
        UNIT_ASSERT_VALUES_EQUAL(f.ReadStats().EntriesSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Calculations, 0);

        f.Send(f.MakeUpdate());
        const auto stats = f.FinishCalculation(1);
        UNIT_ASSERT_VALUES_EQUAL(stats.EntriesSize(), 4);
        for (const auto& entry : stats.GetEntries()) {
            UNIT_ASSERT_VALUES_EQUAL(entry.GetCurrentGroupsCreated(), 0);
            UNIT_ASSERT_VALUES_EQUAL(entry.GetAvailableGroupsToCreate(), 0);
            auto counters = f.Counters->FindSubgroup("subsystem", "storage_stats")
                ->FindSubgroup("pdiskFilter", entry.GetPDiskFilter())
                ->FindSubgroup("erasureSpecies", entry.GetErasureSpecies());
            UNIT_ASSERT_VALUES_EQUAL(counters->FindCounter("AvailableGroupsToCreate")->Val(), 0);
        }
    }

    Y_UNIT_TEST(RecalculatesWhenDisksGroupsOrPoolsChange) {
        TFixture f;
        f.Send(f.MakeUpdate());
        f.FinishCalculation(1);

        auto update = f.MakeUpdate();
        f.AddPDisks(*update);
        const auto pdiskInfo = update->State.PDisks[f.PDiskId()];
        f.Send(std::move(update));
        f.FinishCalculation(2);
        const auto capacity = f.FindEntry("block-4-2");
        UNIT_ASSERT_VALUES_EQUAL(capacity.GetCurrentGroupsCreated(), 0);
        UNIT_ASSERT(capacity.GetAvailableGroupsToCreate() > 0);
        UNIT_ASSERT(capacity.GetAvailableSizeToCreate() > 0);

        update = f.MakeUpdate();
        f.AddPool(*update);
        f.Send(std::move(update));
        f.FinishCalculation(3);
        UNIT_ASSERT_VALUES_EQUAL(f.FindEntry("none").GetAvailableGroupsToCreate(), 48);

        const auto groupId = TGroupId::FromValue(0x80000001);
        update = f.MakeUpdate();
        auto& group = update->State.Groups[groupId];
        group.SetBoxId(1);
        group.SetStoragePoolId(1);
        group.SetAllocatedSize(20);
        group.SetAvailableSize(80);
        const auto groupInfo = group;
        // A group arrives together with its slots.
        const TVSlotId vslotId(f.PDiskId(), 1);
        update->State.VSlots[vslotId].SetGroupId(groupId.GetRawId());
        update->State.PDisks[f.PDiskId()] = pdiskInfo;
        update->State.PDisks[f.PDiskId()].SetNumActiveSlots(1);
        f.Send(std::move(update));
        f.FinishCalculation(4);
        UNIT_ASSERT_VALUES_EQUAL(f.FindEntry("none").GetCurrentGroupsCreated(), 1);
        UNIT_ASSERT_VALUES_EQUAL(f.FindEntry("none").GetCurrentAllocatedSize(), 20);
        UNIT_ASSERT_VALUES_EQUAL(f.FindEntry("none").GetAvailableGroupsToCreate(), 47);
        UNIT_ASSERT_VALUES_EQUAL(f.FindEntry("none").GetAvailableSizeToCreate(), 4700);

        // Ordinary updates use the periodic refresh, without starting another timer per calculation.
        update = f.MakeUpdate();
        update->State.Groups[groupId] = groupInfo;
        update->State.Groups[groupId].SetAllocatedSize(40);
        f.Send(std::move(update));
        f.Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(f.Calculations, 4);
        UNIT_ASSERT_VALUES_EQUAL(f.FindEntry("none").GetCurrentAllocatedSize(), 20);
        f.Runtime.SimulateSleep(TDuration::Minutes(10));
        f.FinishCalculation(5);
        UNIT_ASSERT_VALUES_EQUAL(f.FindEntry("none").GetCurrentAllocatedSize(), 40);

        // Removals are picked up as well.
        update = f.MakeUpdate();
        update->DeletedGroups.insert(groupId);
        update->DeletedVSlots.insert(vslotId);
        update->State.PDisks[f.PDiskId()] = pdiskInfo;
        f.Send(std::move(update));
        f.FinishCalculation(6);
        UNIT_ASSERT_VALUES_EQUAL(f.FindEntry("none").GetCurrentGroupsCreated(), 0);
        UNIT_ASSERT_VALUES_EQUAL(f.FindEntry("none").GetAvailableGroupsToCreate(), 48);

        update = f.MakeUpdate();
        update->DeletedStoragePools.insert({1, 1});
        f.Send(std::move(update));
        UNIT_ASSERT_VALUES_EQUAL(f.FinishCalculation(7).EntriesSize(), 4);
    }

    Y_UNIT_TEST(RecalculatesWhenDisksAreAddedOrRemovedButNotOnMetrics) {
        TFixture f;
        auto update = f.MakeUpdate();
        f.AddStaticGroup(*update);
        f.Send(std::move(update));
        f.FinishCalculation(1);
        UNIT_ASSERT_VALUES_EQUAL(f.FindEntry("block-4-2").GetAvailableGroupsToCreate(), 0);

        // DefineBox adds new disks, which have no metrics yet.
        update = f.MakeUpdate();
        f.AddPDisks(*update, false);
        f.Send(std::move(update));
        f.FinishCalculation(2);

        // The metrics arrive under the same keys and wait for the periodic recalculation. So does an update
        // of the static group, which the controller reports as deleted and added at once.
        update = f.MakeUpdate();
        f.AddPDisks(*update);
        update->DeletedGroups.insert(TGroupId::FromValue(0));
        update->State.Groups[TGroupId::FromValue(0)];
        f.Send(std::move(update));
        f.Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(f.Calculations, 2);
        f.Runtime.SimulateSleep(TDuration::Minutes(10));
        f.FinishCalculation(3);
        const auto capacity = f.FindEntry("block-4-2");
        UNIT_ASSERT(capacity.GetAvailableGroupsToCreate() > 0);
        UNIT_ASSERT(capacity.GetAvailableSizeToCreate() > 0);

        // A removed disk takes its capacity away.
        update = f.MakeUpdate();
        update->DeletedPDisks.insert(f.PDiskId(7));
        f.Send(std::move(update));
        f.FinishCalculation(4);
        UNIT_ASSERT(f.FindEntry("block-4-2").GetAvailableGroupsToCreate() < capacity.GetAvailableGroupsToCreate());
    }

    Y_UNIT_TEST(PeriodicCalculationWaitsForHostRecords) {
        TFixture f;
        auto update = f.MakeUpdate();
        f.AddPDisks(*update);
        f.Send(std::move(update));
        f.FinishCalculation(1);

        update = f.MakeUpdate();
        update->HostRecords.reset();
        f.Send(std::move(update));
        f.Runtime.SimulateSleep(TDuration::Minutes(10));
        UNIT_ASSERT_VALUES_EQUAL(f.Calculations, 1);

        f.Send(f.MakeUpdate());
        f.Runtime.SimulateSleep(TDuration::Minutes(10));
        f.FinishCalculation(2);
    }

    Y_UNIT_TEST(TimersDuringCalculationQueueSingleRerun) {
        TFixture f;
        const auto groupId = TGroupId::FromValue(0x80000001);
        auto update = f.MakeUpdate();
        f.AddPDisks(*update);
        f.AddPool(*update);
        auto& group = update->State.Groups[groupId];
        group.SetBoxId(1);
        group.SetStoragePoolId(1);
        group.SetAllocatedSize(20);
        const auto groupInfo = group;
        f.Send(std::move(update));
        f.FinishCalculation(1);

        // A periodic calculation starts and stays in progress.
        f.BlockResponses = true;
        f.Runtime.SimulateSleep(TDuration::Minutes(10));
        f.Runtime.WaitFor("delayed calculation response", [&] { return bool(f.DelayedResponse); },
            TDuration::Seconds(1));

        // It has missed this update, which does not start a recalculation by itself. Two more ticks follow.
        update = f.MakeUpdate();
        update->State.Groups[groupId] = groupInfo;
        update->State.Groups[groupId].SetAllocatedSize(40);
        f.Send(std::move(update));
        f.Runtime.SimulateSleep(TDuration::Minutes(25));
        UNIT_ASSERT_VALUES_EQUAL(f.Calculations, 1);

        // Exactly one rerun follows the calculation in progress and picks the update up.
        f.BlockResponses = false;
        f.Runtime.Send(f.DelayedResponse.Release(), 0, true);
        f.FinishCalculation(3);
        f.Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(f.Calculations, 3);
        UNIT_ASSERT_VALUES_EQUAL(f.FindEntry("none").GetCurrentAllocatedSize(), 40);
    }

    Y_UNIT_TEST(CollectionArrivalsDuringCalculationAreCoalesced) {
        TFixture f;
        f.BlockResponses = true;
        f.Send(f.MakeUpdate());
        f.Runtime.WaitFor("delayed calculation response", [&] { return bool(f.DelayedResponse); },
            TDuration::Seconds(1));

        auto update = f.MakeUpdate();
        f.AddPDisks(*update);
        f.Send(std::move(update));
        update = f.MakeUpdate();
        f.AddPool(*update);
        f.Send(std::move(update));
        UNIT_ASSERT_VALUES_EQUAL(f.ReadStats().EntriesSize(), 0);

        f.BlockResponses = false;
        f.Runtime.Send(f.DelayedResponse.Release(), 0, true);
        f.FinishCalculation(2);
        const auto capacity = f.FindEntry("none");
        UNIT_ASSERT_VALUES_EQUAL(capacity.GetAvailableGroupsToCreate(), 48);
        UNIT_ASSERT_VALUES_EQUAL(capacity.GetAvailableSizeToCreate(), 4800);
    }
}
