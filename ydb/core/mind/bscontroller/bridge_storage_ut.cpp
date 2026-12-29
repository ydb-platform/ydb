#include "backup_pile_configs.h"
#include "bridge_storage.h"

#include <ydb/core/blobstorage/base/bridge_events.h>
#include <util/system/rusage.h>
#include <util/stream/output.h>
#include <library/cpp/testing/unittest/registar.h>

#include <google/protobuf/timestamp.pb.h>

#include <set>

using namespace NKikimr;
using namespace NKikimr::NBsController;
using namespace NKikimr::NBsController::NBridgeStorage;

namespace {

    using TGroup = NKikimrBridge::TGroupState;
    using TCluster = NKikimrBridge::TClusterState;

    const TBridgePileId SecondPile = TBridgePileId::FromPileIndex(1);

    TGroup MakeGroup() {
        TGroup group;
        for (ui32 i = 0; i < 2; ++i) {
            auto* pile = group.AddPile();
            pile->SetGroupId(100 + i);
            pile->SetGroupGeneration(1);
            pile->SetStage(TGroup::SYNCED);
            pile->SetBecameUnsyncedGeneration(10);
        }
        return group;
    }

} // namespace

Y_UNIT_TEST_SUITE(BridgeStorageState) {
    Y_UNIT_TEST(CopyRateAfterWaitingForSlot) {
        const auto start = TMonotonic::Seconds(120);
        TNodeCopyWindow window;
        window.Include(start, TMonotonic::Seconds(80));
        UNIT_ASSERT_VALUES_EQUAL(window.GetRate(start, 0, 3000), 0);
        UNIT_ASSERT_VALUES_EQUAL(window.GetRate(start + TDuration::Seconds(10), 1000, 4000), 100);
        UNIT_ASSERT_VALUES_EQUAL(window.GetRate(start + TDuration::Seconds(15), 1000, 4000), 66);

        TNodeCopyWindow rolling;
        rolling.Include(start, start + TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(rolling.GetRate(start + TDuration::Seconds(70), 6000, 5000), 83);
        UNIT_ASSERT_VALUES_EQUAL(rolling.GetRate(start + TDuration::Seconds(70), 6000, 0), 0);
    }

    Y_UNIT_TEST(DisjointCopiesShareNodeWindow) {
        TNodeCopyWindow window;
        const auto now = TMonotonic::Seconds(45);
        window.Include(TMonotonic::Max(), TMonotonic::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(window.GetRate(now, 0, 0), 0);
        // The two syncers copied 1000 MiB each at 100 MiB/s, in seconds 10-20 and 30-40.
        window.Include(TMonotonic::Seconds(10), TMonotonic::Seconds(5));
        window.Include(TMonotonic::Seconds(30), TMonotonic::Seconds(25));
        constexpr ui64 bytes = 1000ull << 20;
        const ui64 first = window.GetRate(now, bytes, bytes + 100);
        const ui64 second = window.GetRate(now, bytes, bytes + 200);
        UNIT_ASSERT_VALUES_EQUAL(first + second, 2 * (bytes / 35));
        UNIT_ASSERT_VALUES_EQUAL(window.GetRate(now, 0, bytes), 0);
    }

    Y_UNIT_TEST(RejoiningCopyUsesPileSyncGenerationAndRealStage) {
        auto group = MakeGroup();
        NKikimrBridge::TClusterStateDetails::TPileSyncState sync;
        sync.SetBecameUnsyncedGeneration(42);
        TCopyContext context{
            .Group = TGroupContext(&group),
            .PileId = SecondPile,
            .PileState = TCluster::NOT_SYNCHRONIZED_2,
            .PileSyncState = &sync,
        };
        // The stored SYNCED stage predates this rejoin and cannot establish completion.
        UNIT_ASSERT(ObserveCopy(context).State == NKikimrBridge::PENDING);
        context.SyncerRunning = true;
        UNIT_ASSERT(ObserveCopy(context).State == NKikimrBridge::PENDING);
        group.MutablePile(1)->SetBecameUnsyncedGeneration(42);
        group.MutablePile(1)->SetStage(TGroup::BLOCKS);
        UNIT_ASSERT(ObserveCopy(context).State == NKikimrBridge::SYNCING);
        context.SyncerRunning = false;
        UNIT_ASSERT(ObserveCopy(context).State == NKikimrBridge::PENDING);
        group.MutablePile(1)->SetStage(TGroup::SYNCED);
        UNIT_ASSERT(ObserveCopy(context).State == NKikimrBridge::SYNCED);
    }

    Y_UNIT_TEST(DisconnectedStoredCompletionIsUnknownUnlessCopyIsAuthoritative) {
        auto group = MakeGroup();
        TCopyContext context{
            .Group = TGroupContext(&group),
            .PileId = SecondPile,
            .PileState = TCluster::DISCONNECTED,
        };
        UNIT_ASSERT(ObserveCopy(context).State == NKikimrBridge::UNKNOWN);
        context.PileState = TCluster::SUSPENDED;
        UNIT_ASSERT(ObserveCopy(context).State == NKikimrBridge::UNKNOWN);

        NKikimrBridge::TClusterStateDetails::TPileSyncState sync;
        sync.SetBecameUnsyncedGeneration(42);
        context.PileSyncState = &sync;
        group.SetAuthorityPileId(SecondPile.GetLocalDb());
        context.Group = TGroupContext(&group);
        UNIT_ASSERT(ObserveCopy(context).State == NKikimrBridge::SYNCED);
        // A sole part is authoritative even without an explicit AuthorityPileId.
        group.ClearAuthorityPileId();
        group.MutablePile(0)->SetAbsent(true);
        context.Group = TGroupContext(&group);
        UNIT_ASSERT(ObserveCopy(context).State == NKikimrBridge::SYNCED);
    }

    Y_UNIT_TEST(AbsentPartsAndOrdinaryOrInactiveStorageRemainDistinct) {
        auto group = MakeGroup();
        group.MutablePile(1)->SetAbsent(true);
        TCopyContext context{
            .Group = TGroupContext(&group),
            .PileId = SecondPile,
            .PileState = TCluster::NOT_SYNCHRONIZED_1,
        };
        UNIT_ASSERT(ObserveCopy(context).State == NKikimrBridge::PENDING);
        context.BridgeMode = false;
        UNIT_ASSERT(ObserveCopy(context).State == NKikimrBridge::NOT_REQUIRED);
        context.BridgeMode = true;
        context.PileState = TCluster::INACTIVE;
        UNIT_ASSERT(ObserveCopy(context).State == NKikimrBridge::NOT_REQUIRED);
        context.Group = TGroupContext();
        context.PileState = TCluster::SYNCHRONIZED;
        UNIT_ASSERT(ObserveCopy(context).State == NKikimrBridge::UNKNOWN);
    }

    Y_UNIT_TEST(RequiredCountsExcludeOrdinaryStorage) {
        TCounts counts;
        for (const auto status : {NKikimrBridge::SYNCED, NKikimrBridge::SYNCING, NKikimrBridge::PENDING,
                                  NKikimrBridge::UNKNOWN, NKikimrBridge::NOT_REQUIRED}) {
            counts.Count(status);
        }
        NKikimrBridge::TGroupSyncCounts proto;
        counts.ToProto(&proto);
        UNIT_ASSERT_VALUES_EQUAL(proto.required(), 4);
        UNIT_ASSERT_VALUES_EQUAL(proto.synced(), 1);
        UNIT_ASSERT_VALUES_EQUAL(proto.syncing(), 1);
        UNIT_ASSERT_VALUES_EQUAL(proto.pending(), 1);
        UNIT_ASSERT_VALUES_EQUAL(proto.unknown(), 1);
        NKikimrBridge::TDatabaseSyncCounts databases;
        counts.ToProto(&databases);
        UNIT_ASSERT_VALUES_EQUAL(databases.total(), 4);
        UNIT_ASSERT_VALUES_EQUAL(databases.synced(), 1);
        UNIT_ASSERT_VALUES_EQUAL(databases.syncing(), 1);
        UNIT_ASSERT_VALUES_EQUAL(databases.pending(), 1);
        UNIT_ASSERT_VALUES_EQUAL(databases.unknown(), 1);
        UNIT_ASSERT_VALUES_EQUAL(databases.not_required(), 0);
        UNIT_ASSERT(counts.GetStatus() == NKikimrBridge::SYNCING);
    }

    Y_UNIT_TEST(DatabaseStatusUsesRequiredGroupAggregate) {
        TCounts groups;
        UNIT_ASSERT(groups.GetStatus() == NKikimrBridge::NOT_REQUIRED);
        groups.Count(NKikimrBridge::PENDING);
        UNIT_ASSERT(groups.GetStatus() == NKikimrBridge::PENDING);
        groups.Count(NKikimrBridge::UNKNOWN);
        UNIT_ASSERT(groups.GetStatus() == NKikimrBridge::UNKNOWN);
        groups.Count(NKikimrBridge::SYNCING);
        UNIT_ASSERT(groups.GetStatus() == NKikimrBridge::SYNCING);
        TCounts complete;
        complete.Count(NKikimrBridge::SYNCED);
        complete.Count(NKikimrBridge::SYNCED);
        UNIT_ASSERT(complete.GetStatus() == NKikimrBridge::SYNCED);
    }

    Y_UNIT_TEST(DatabaseCountsPartitionIncludesNotRequired) {
        TCounts counts;
        for (const auto status : {NKikimrBridge::SYNCED, NKikimrBridge::SYNCING, NKikimrBridge::PENDING,
                                  NKikimrBridge::UNKNOWN, NKikimrBridge::NOT_REQUIRED}) {
            counts.CountDatabase(status);
        }
        NKikimrBridge::TDatabaseSyncCounts proto;
        counts.ToProto(&proto);
        UNIT_ASSERT_VALUES_EQUAL(proto.total(), 5);
        UNIT_ASSERT_VALUES_EQUAL(proto.synced(), 1);
        UNIT_ASSERT_VALUES_EQUAL(proto.syncing(), 1);
        UNIT_ASSERT_VALUES_EQUAL(proto.pending(), 1);
        UNIT_ASSERT_VALUES_EQUAL(proto.unknown(), 1);
        UNIT_ASSERT_VALUES_EQUAL(proto.not_required(), 1);
        TCounts ordinary;
        ordinary.CountDatabase(NKikimrBridge::NOT_REQUIRED);
        ordinary.CountDatabase(NKikimrBridge::NOT_REQUIRED);
        UNIT_ASSERT(ordinary.GetStatus() == NKikimrBridge::NOT_REQUIRED);
    }

    Y_UNIT_TEST(AppendGroupPreservesPoolAndOptionalPlacement) {
        NKikimrBridge::TStoragePool pool;
        pool.mutable_id()->set_box_id(2);
        pool.mutable_id()->set_pool_id(5);
        pool.set_name("pool,ssd");
        TReportBudget budget;
        NKikimrBridge::TGroupSynchronizationResult result;
        UNIT_ASSERT(AppendGroup({100, std::nullopt, &pool, TStringBuf(""),
                                 {.State = NKikimrBridge::PENDING}}, budget, result));
        const auto& pending = result.groups(0);
        UNIT_ASSERT(pending.has_pile_name());
        UNIT_ASSERT(pending.pile_name().empty());
        UNIT_ASSERT(!pending.has_physical_group_id());
        UNIT_ASSERT_VALUES_EQUAL(pending.storage_pool().id().box_id(), 2);
        UNIT_ASSERT_VALUES_EQUAL(pending.storage_pool().id().pool_id(), 5);
        UNIT_ASSERT_VALUES_EQUAL(pending.storage_pool().name(), "pool,ssd");
        UNIT_ASSERT(AppendGroup({101, 101, &pool, std::nullopt,
                                 {.State = NKikimrBridge::NOT_REQUIRED}}, budget, result));
        UNIT_ASSERT(!result.groups(1).has_pile_name());
        UNIT_ASSERT_VALUES_EQUAL(result.groups(1).physical_group_id(), 101);
        UNIT_ASSERT(AppendGroup({0, 0, nullptr, TStringBuf("pile"),
                                 {.State = NKikimrBridge::SYNCED}}, budget, result));
        UNIT_ASSERT_VALUES_EQUAL(result.groups(2).group_id(), 0);
        UNIT_ASSERT(result.groups(2).has_physical_group_id());
        UNIT_ASSERT_VALUES_EQUAL(result.groups(2).physical_group_id(), 0);
        UNIT_ASSERT(!result.groups(2).has_storage_pool());
    }

    Y_UNIT_TEST(BackupConfigRolloutContinuesWhenAnInflightMemberIsDeleted) {
        TBackupPileConfigs members;
        std::set<TGroupId> remaining;
        for (ui32 i = 1; i <= 10; ++i) {
            const auto id = TGroupId::FromValue(i);
            remaining.insert(id);
            members.Add(id, {1, 1, false});
        }
        const auto first = members.Next(2);
        UNIT_ASSERT_VALUES_EQUAL(first.size(), 8);
        for (const auto id : first) {
            UNIT_ASSERT(remaining.erase(id));
            members.Remove(id, {1, 1, false});
            members.Add(id, {2, 1, true});
        }
        UNIT_ASSERT(!members.HasUpdates(2));
        members.Remove(first.front(), {2, 1, true});
        UNIT_ASSERT(members.HasUpdates(2));
        const auto next = members.Next(2);
        UNIT_ASSERT_VALUES_EQUAL(next.size(), 1);
        UNIT_ASSERT(remaining.erase(next.front()));
        members.Remove(next.front(), {1, 1, false});
        members.Add(next.front(), {2, 1, true});
        members.Remove(first.back(), {2, 1, true});
        members.Add(first.back(), {2, 2, false});
        const auto last = members.Next(2);
        UNIT_ASSERT_VALUES_EQUAL(last.size(), 1);
        UNIT_ASSERT(remaining.erase(last.front()));
        UNIT_ASSERT(remaining.empty());
    }

    Y_UNIT_TEST(BackupConfigRolloutSupersedesAttemptsLoadedAfterRestart) {
        TBackupPileConfigs members;
        for (ui32 i = 1; i <= 8; ++i) {
            members.Add(TGroupId::FromValue(i), {2, 1, true});
        }
        const auto initial = TGroupId::FromValue(9);
        members.Add(initial, {3, Nothing(), true});
        UNIT_ASSERT(!members.HasUpdates(2));
        UNIT_ASSERT(members.HasUpdates(3));
        const auto batch = members.Next(3);
        UNIT_ASSERT_VALUES_EQUAL(batch.size(), 8);
        for (const auto id : batch) {
            members.Remove(id, {2, 1, true});
            members.Add(id, {3, 1, true});
        }
        UNIT_ASSERT(!members.HasUpdates(3));
        members.Remove(initial, {3, Nothing(), true});
        members.Add(initial, {1, Nothing(), true});
        UNIT_ASSERT(members.HasUpdates(3));
        const auto repair = members.Next(3);
        UNIT_ASSERT_VALUES_EQUAL(repair.size(), 1);
        UNIT_ASSERT(repair.front() == initial);
    }

    Y_UNIT_TEST(BackupPileWaitsForGenerationFencesAtTheAppliedRevision) {
        TBackupPileConfigs members;
        const auto first = TGroupId::FromValue(1);
        const auto second = TGroupId::FromValue(2);
        members.Add(first, {1, 1, true});
        members.Add(second, {1, 1, true});
        UNIT_ASSERT(!members.HasUpdates(1));
        UNIT_ASSERT(!members.AllReady());
        members.Remove(first, {1, 1, true});
        members.Add(first, {1, 1, false});
        UNIT_ASSERT(!members.AllReady());
        members.Remove(second, {1, 1, true});
        UNIT_ASSERT(members.AllReady());
    }

    Y_UNIT_TEST(BackupMemberReportsVirtualGroupAndRolloutProgress) {
        TReportBudget budget;
        NKikimrBridge::TGroupSynchronizationResult result;
        const TString error = "waiting for BlobDepot";
        const TBackupMember member{NKikimrBlobStorage::WORKING, 891u, 3u, 2u, &error};
        UNIT_ASSERT(AppendGroup({501, 703, nullptr, TStringBuf("backup"),
            {.State = NKikimrBridge::SYNCING}, member}, budget, result));
        const auto& row = result.groups(0);
        UNIT_ASSERT_VALUES_EQUAL(row.group_id(), 501);
        UNIT_ASSERT(!row.has_physical_group_id());
        UNIT_ASSERT_VALUES_EQUAL(row.virtual_group_id(), 703u);
        UNIT_ASSERT_VALUES_EQUAL(row.blob_depot_id(), 891u);
        UNIT_ASSERT_VALUES_EQUAL(row.virtual_group_state(), "WORKING");
        UNIT_ASSERT_VALUES_EQUAL(row.desired_config_revision(), 3);
        UNIT_ASSERT_VALUES_EQUAL(row.applied_config_revision(), 2);
        UNIT_ASSERT_VALUES_EQUAL(row.provisioning_error(), error);
    }

    Y_UNIT_TEST(LargeUpstreamErrorIsRejectedBeforeAppending) {
        const TString error(TEvBlobStorage::TEvControllerQueryBridgeStorage::MaxResultBytes, 'x');
        NKikimrBridge::TStoragePool pool;
        pool.set_name("pool");
        TReportBudget budget;
        NKikimrBridge::TGroupSynchronizationResult result;
        UNIT_ASSERT(!AppendGroup({100, 101, &pool, TStringBuf("pile"),
                                  {.State = NKikimrBridge::PENDING, .LastError = &error}}, budget, result));
        UNIT_ASSERT_VALUES_EQUAL(result.groups_size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(budget.Bytes, 1024);
    }

    Y_UNIT_TEST(ScanBudgetStopsWithoutAContinuation) {
        TReportBudget budget;
        for (ui64 i = 0; i < TEvBlobStorage::TEvControllerQueryBridgeStorage::MaxVisitedCandidates; ++i) {
            UNIT_ASSERT(budget.Visit());
        }
        UNIT_ASSERT(!budget.Visit());
    }

    Y_UNIT_TEST(MaterializationBenchmark10kAnd100k) {
        // Measures the production classifier/row builder, not actor scheduling, index traversal or RPC latency.
        for (const ui32 groupCount : {10'000u, 100'000u}) {
            auto group = MakeGroup();
            auto* third = group.AddPile();
            third->SetGroupGeneration(1);
            third->SetStage(TGroup::SYNCED);
            third->SetBecameUnsyncedGeneration(10);
            const TStringBuf pileNames[] = {"dc-1", "dc-2", "dc-3"};
            NKikimrBridge::TStoragePool pool;
            pool.mutable_id()->set_box_id(1);
            pool.mutable_id()->set_pool_id(42);
            pool.set_name("/Root/production/orders:ssd");
            TReportBudget budget;
            NKikimrBridge::TGroupSynchronizationResult result;
            result.set_cluster_state_generation(42);
            result.mutable_observed_at()->set_seconds(1'700'000'000);
            result.mutable_observed_at()->set_nanos(123'456'000);
            const auto usageBefore = TRusage::Get();
            const auto rssBefore = TRusage::GetCurrentRSS();
            const auto started = TInstant::Now();
            for (ui32 i = 0; i < groupCount; ++i) {
                UNIT_ASSERT(budget.Visit());
                for (ui32 pile = 0; pile < 3; ++pile) {
                    group.MutablePile(pile)->SetGroupId(0x83000000 + 3 * i + pile);
                }
                const TGroupContext context(&group);
                for (ui32 pile = 0; pile < 3; ++pile) {
                    UNIT_ASSERT(budget.Visit());
                    const auto copy = ObserveCopy({.Group = context, .PileId = TBridgePileId::FromPileIndex(pile),
                                                   .PileState = TCluster::SYNCHRONIZED});
                    UNIT_ASSERT(AppendGroup({0x82000000 + i, copy.Part->GetGroupId(), &pool,
                                             pileNames[pile], copy}, budget, result));
                }
            }
            const auto elapsed = TInstant::Now() - started;
            const auto usageAfter = TRusage::Get();
            UNIT_ASSERT_VALUES_EQUAL(result.groups_size(), 3 * groupCount);
            UNIT_ASSERT(result.ByteSizeLong() < TEvBlobStorage::TEvControllerQueryBridgeStorage::MaxResultBytes);
            Cerr << "Bridge diagnostics materialization: groups=" << groupCount << " rows=" << result.groups_size()
                 << " protobuf_bytes=" << result.ByteSizeLong() << " protobuf_heap_bytes=" << result.SpaceUsedLong()
                 << " elapsed_us=" << elapsed.MicroSeconds()
                 << " cpu_us=" << ((usageAfter.Utime - usageBefore.Utime) + (usageAfter.Stime - usageBefore.Stime)).MicroSeconds()
                 << " rss_before=" << rssBefore << " rss_after=" << TRusage::GetCurrentRSS()
                 << " peak_rss=" << usageAfter.MaxRss << Endl;
        }
    }
} // Y_UNIT_TEST_SUITE(BridgeStorageState)
