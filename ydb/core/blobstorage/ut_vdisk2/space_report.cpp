#include "env.h"

#include <ydb/core/blobstorage/vdisk/huge/blobstorage_hullhuge.h>

using namespace NKikimr;

namespace {

    ui64 SumBreakdown(const NKikimrVDisk::TVDiskSpaceBreakdown& breakdown) {
        return breakdown.GetUsefulBlobDataBytes()
            + breakdown.GetLiveMetadataBytes()
            + breakdown.GetLiveAuxiliaryDataBytes()
            + breakdown.GetGcDeadBlobDataBytes()
            + breakdown.GetGcDeadMetadataBytes()
            + breakdown.GetMergeRedundantBlobDataBytes()
            + breakdown.GetMergeRedundantMetadataBytes()
            + breakdown.GetWritePaddingBytes()
            + breakdown.GetSlotInternalFragmentationBytes()
            + breakdown.GetFreeSlotBytes()
            + breakdown.GetChunkTailBytes()
            + breakdown.GetFreeChunkReserveBytes()
            + breakdown.GetLockedOrQuarantinedBytes()
            + breakdown.GetUnclassifiedBytes()
            + breakdown.GetFreeStripeBytes();
    }

    void AssertComponentAllocation(
            const NKikimrVDisk::TVDiskSpaceComponent& component,
            ui64 chunkSize) {
        UNIT_ASSERT_VALUES_EQUAL(
            component.GetAllocatedBytes(),
            component.GetChunkCount() * chunkSize + component.GetStripedBytes());
    }

    void AssertReportIsConsistent(const NKikimrVDisk::TVDiskSpaceReport& report) {
        UNIT_ASSERT_VALUES_EQUAL(
            report.GetPDiskAllocatedBytes(),
            report.GetPDiskAllocatedChunks() * report.GetChunkSizeBytes());
        UNIT_ASSERT_VALUES_EQUAL(report.GetAccountedBytes(), SumBreakdown(report.GetTotal()));

        AssertComponentAllocation(report.GetLogoBlobs(), report.GetChunkSizeBytes());
        AssertComponentAllocation(report.GetBlocks(), report.GetChunkSizeBytes());
        AssertComponentAllocation(report.GetBarriers(), report.GetChunkSizeBytes());
        AssertComponentAllocation(report.GetHuge().GetTotal(), report.GetChunkSizeBytes());
        AssertComponentAllocation(report.GetSyncLog(), report.GetChunkSizeBytes());
        for (const auto& chunkKeeper : report.GetChunkKeeper()) {
            AssertComponentAllocation(chunkKeeper.GetTotal(), report.GetChunkSizeBytes());
        }
        AssertComponentAllocation(report.GetUnattributed(), report.GetChunkSizeBytes());

        ui64 componentBytes = SumBreakdown(report.GetLogoBlobs().GetBreakdown())
            + SumBreakdown(report.GetBlocks().GetBreakdown())
            + SumBreakdown(report.GetBarriers().GetBreakdown())
            + SumBreakdown(report.GetHuge().GetTotal().GetBreakdown())
            + SumBreakdown(report.GetSyncLog().GetBreakdown())
            + SumBreakdown(report.GetUnattributed().GetBreakdown());
        for (const auto& chunkKeeper : report.GetChunkKeeper()) {
            componentBytes += SumBreakdown(chunkKeeper.GetTotal().GetBreakdown());
        }
        UNIT_ASSERT_VALUES_EQUAL(report.GetAccountedBytes(), componentBytes);

        const i64 expectedDelta = static_cast<i64>(report.GetPDiskAllocatedBytes())
            - static_cast<i64>(report.GetAccountedBytes());
        UNIT_ASSERT_VALUES_EQUAL(report.GetReconciliationDeltaBytes(), expectedDelta);

        UNIT_ASSERT_VALUES_EQUAL(
            report.GetStripeHeap().GetAllocatedBytes(),
            report.GetStripeHeap().GetChunkCount() * report.GetChunkSizeBytes());
        UNIT_ASSERT_VALUES_EQUAL(
            report.GetStripeHeap().GetAllocatedBytes(),
            report.GetStripeHeap().GetUsedBytes()
                + report.GetStripeHeap().GetFreeBytes()
                + report.GetStripeHeap().GetLockedFreeBytes());

        for (const auto& sizeClass : report.GetHuge().GetSizeClasses()) {
            UNIT_ASSERT_VALUES_EQUAL(
                SumBreakdown(sizeClass.GetBreakdown()),
                sizeClass.GetChunkCount() * report.GetChunkSizeBytes());
        }
    }

    void SendSpaceReportRequest(TTestEnv& env, const TActorId& edge, bool forceRecalculation = false) {
        auto request = std::make_unique<TEvGetVDiskSpaceReportRequest>();
        request->Record.SetForceRecalculation(forceRecalculation);
        env.GetRuntime()->Send(IEventHandle::Create(
            env.GetVDiskServiceId(), edge, request.release()), 1);
    }

    const NKikimrVDisk::TGetVDiskSpaceReportResponse& WaitForSpaceReport(
            TTestEnv& env,
            const TActorId& edge,
            std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>>& handle) {
        handle = env.GetRuntime()->WaitForEdgeActorEvent<TEvGetVDiskSpaceReportResponse>(edge);
        return handle->Get()->Record;
    }

    void AssertCompletedReport(const NKikimrVDisk::TGetVDiskSpaceReportResponse& response) {
        UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), NKikimrProto::EReplyStatus_Name(NKikimrProto::OK));
        UNIT_ASSERT(response.HasReport());
        AssertReportIsConsistent(response.GetReport());
        UNIT_ASSERT(response.GetReport().GetCollectionCompletedAtUnixMs()
            >= response.GetReport().GetCollectionStartedAtUnixMs());
    }

    ::NMonitoring::TDynamicCounterPtr FindVDiskCounters(TTestEnv& env, const TString& service) {
        auto vdisk = env.GetCounters()->FindSubgroup("subsystem", "vdisk");
        if (!vdisk) {
            return {};
        }
        auto counters = vdisk->FindSubgroup("counters", service);
        if (!counters) {
            return {};
        }
        auto pool = counters->FindSubgroup("storagePool", "static");
        if (!pool) {
            return {};
        }
        auto group = pool->FindSubgroup("group", "000000000");
        if (!group) {
            return {};
        }
        auto order = group->FindSubgroup("orderNumber", "00");
        if (!order) {
            return {};
        }
        auto pdisk = order->FindSubgroup("pdisk", "000000001");
        if (!pdisk) {
            return {};
        }
        return pdisk->FindSubgroup("media", "ssd");
    }

    ::NMonitoring::TDynamicCounterPtr HeapAllocatorState(TTestEnv& env) {
        auto counters = FindVDiskCounters(env, "vdisks");
        return counters ? counters->FindSubgroup("subsystem", "state") : nullptr;
    }

    ::NMonitoring::TDynamicCounterPtr GetSpaceReportCounters(TTestEnv& env) {
        auto counters = FindVDiskCounters(env, "vdisk_space_report");
        UNIT_ASSERT(counters);
        return counters;
    }

    void WaitForSuccessfulRefresh(TTestEnv& env, ui64 previousSuccesses = 0) {
        const auto counter = GetSpaceReportCounters(env)->GetCounter("RefreshSuccesses", true);
        env.GetRuntime()->Sim([&] {
            return static_cast<ui64>(counter->Val()) <= previousSuccesses;
        });
    }

    void AssertReportCounters(
            TTestEnv& env,
            const NKikimrVDisk::TVDiskSpaceReport& report) {
        const auto counters = GetSpaceReportCounters(env);
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("ChunkSizeBytes")->Val(), report.GetChunkSizeBytes());
        UNIT_ASSERT_VALUES_EQUAL(
            counters->GetCounter("PDiskAllocatedChunks")->Val(), report.GetPDiskAllocatedChunks());
        UNIT_ASSERT_VALUES_EQUAL(
            counters->GetCounter("PDiskAllocatedBytes")->Val(), report.GetPDiskAllocatedBytes());
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("AccountedBytes")->Val(), report.GetAccountedBytes());
        UNIT_ASSERT_VALUES_EQUAL(
            counters->GetCounter("ReconciliationDeltaBytes")->Val(),
            report.GetReconciliationDeltaBytes());

        const auto total = counters->GetSubgroup("scope", "total");
        UNIT_ASSERT_VALUES_EQUAL(
            total->GetCounter("UsefulBlobDataBytes")->Val(),
            report.GetTotal().GetUsefulBlobDataBytes());
        const auto inplaceBlobs = counters->GetSubgroup("component", "inplace_blobs");
        UNIT_ASSERT_VALUES_EQUAL(
            inplaceBlobs->GetCounter("ChunkCount")->Val(), report.GetLogoBlobs().GetChunkCount());
        UNIT_ASSERT_VALUES_EQUAL(
            inplaceBlobs->GetCounter("UsefulBlobDataBytes")->Val(),
            report.GetLogoBlobs().GetBreakdown().GetUsefulBlobDataBytes());
    }

} // anonymous namespace

Y_UNIT_TEST_SUITE(VDiskSpaceReportTests) {

    Y_UNIT_TEST(ReportsConsistentSpaceBreakdown) {
        TTestEnv env;
        const TString data(100, 'x');
        const TLogoBlobID id(1, 1, 1, 0, data.size(), 0, 1);
        UNIT_ASSERT_VALUES_EQUAL(env.Put(id, data).GetStatus(), NKikimrProto::OK);
        env.Compact();

        const TActorId edge = env.GetRuntime()->AllocateEdgeActor(1);

        SendSpaceReportRequest(env, edge);

        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> coldHandle;
        const auto& cold = WaitForSpaceReport(env, edge, coldHandle);
        UNIT_ASSERT_VALUES_EQUAL(cold.GetStatus(), NKikimrProto::EReplyStatus_Name(NKikimrProto::NOTREADY));
        UNIT_ASSERT(!cold.HasReport());
        UNIT_ASSERT_VALUES_EQUAL(
            GetSpaceReportCounters(env)->GetCounter("RefreshInProgress")->Val(), 0);

        const TActorId reportEdge = env.GetRuntime()->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, reportEdge, true);

        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> reportHandle;
        const auto& response = WaitForSpaceReport(env, reportEdge, reportHandle);
        AssertCompletedReport(response);
        UNIT_ASSERT(response.GetReport().GetLogoBlobs().GetBreakdown().GetUsefulBlobDataBytes() > 0);
        AssertReportCounters(env, response.GetReport());
        UNIT_ASSERT(!FindVDiskCounters(env, "vdisks")->FindSubgroup("subsystem", "vdisk_space_report"));

        const ui64 completedAt = response.GetReport().GetCollectionCompletedAtUnixMs();
        const TActorId cachedEdge = env.GetRuntime()->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, cachedEdge);
        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> cachedHandle;
        const auto& cached = WaitForSpaceReport(env, cachedEdge, cachedHandle);
        AssertCompletedReport(cached);
        UNIT_ASSERT_VALUES_EQUAL(cached.GetReport().GetCollectionCompletedAtUnixMs(), completedAt);
    }

    Y_UNIT_TEST(ReportsSharedStripedChunk) {
        TTestEnv env(nullptr, true);
        env.ChangeMinHugeBlobSize(32_KB);

        const TString data(64_KB, 'x');
        const TLogoBlobID id(1, 1, 1, 0, data.size(), 0, 1);
        UNIT_ASSERT_VALUES_EQUAL(env.Put(id, data).GetStatus(), NKikimrProto::OK);
        env.Compact();
        UNIT_ASSERT_VALUES_EQUAL(env.Block(2, 1).GetStatus(), NKikimrProto::OK);
        env.Compact(EHullDbType::Blocks, true);

        const TActorId edge = env.GetRuntime()->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, edge);

        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> coldHandle;
        const auto& cold = WaitForSpaceReport(env, edge, coldHandle);
        UNIT_ASSERT_VALUES_EQUAL(cold.GetStatus(), NKikimrProto::EReplyStatus_Name(NKikimrProto::NOTREADY));
        UNIT_ASSERT_VALUES_EQUAL(
            GetSpaceReportCounters(env)->GetCounter("RefreshInProgress")->Val(), 0);

        const TActorId reportEdge = env.GetRuntime()->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, reportEdge, true);
        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> reportHandle;
        const auto& response = WaitForSpaceReport(env, reportEdge, reportHandle);
        AssertCompletedReport(response);

        const auto& report = response.GetReport();
        UNIT_ASSERT_VALUES_EQUAL(report.GetStripeHeap().GetChunkCount(), 1);
        UNIT_ASSERT(report.GetStripeHeap().GetUsedBytes() > 0);
        UNIT_ASSERT(report.GetHuge().GetTotal().GetStripedBytes() > 0);
        UNIT_ASSERT(report.GetBlocks().GetStripedBytes() > 0);
        UNIT_ASSERT(report.GetHuge().GetTotal().GetBreakdown().GetUsefulBlobDataBytes() > 0);
        UNIT_ASSERT_VALUES_EQUAL(
            report.GetLogoBlobs().GetStripedBytes()
                + report.GetBlocks().GetStripedBytes()
                + report.GetBarriers().GetStripedBytes()
                + report.GetHuge().GetTotal().GetStripedBytes(),
            report.GetStripeHeap().GetAllocatedBytes());
        UNIT_ASSERT_VALUES_EQUAL(report.GetReconciliationDeltaBytes(), 0);
    }

    Y_UNIT_TEST(ForcedRequestRefreshesCachedReport) {
        TTestEnv env;

        const TActorId coldEdge = env.GetRuntime()->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, coldEdge);
        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> coldHandle;
        const auto& cold = WaitForSpaceReport(env, coldEdge, coldHandle);
        UNIT_ASSERT_VALUES_EQUAL(
            cold.GetStatus(), NKikimrProto::EReplyStatus_Name(NKikimrProto::NOTREADY));

        const TActorId initialReportEdge = env.GetRuntime()->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, initialReportEdge, true);
        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> initialReportHandle;
        const auto& initialReport = WaitForSpaceReport(env, initialReportEdge, initialReportHandle);
        AssertCompletedReport(initialReport);

        const TActorId cachedEdge = env.GetRuntime()->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, cachedEdge);
        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> cachedHandle;
        const auto& cached = WaitForSpaceReport(env, cachedEdge, cachedHandle);
        AssertCompletedReport(cached);
        const ui64 oldUsefulBytes = cached.GetReport().GetTotal().GetUsefulBlobDataBytes();

        const TString data(100, 'x');
        const TLogoBlobID id(1, 1, 1, 0, data.size(), 0, 1);
        UNIT_ASSERT_VALUES_EQUAL(env.Put(id, data).GetStatus(), NKikimrProto::OK);
        env.Compact();

        const TActorId forcedEdge = env.GetRuntime()->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, forcedEdge, true);
        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> forcedHandle;
        const auto& forced = WaitForSpaceReport(env, forcedEdge, forcedHandle);
        AssertCompletedReport(forced);
        UNIT_ASSERT(forced.GetReport().GetTotal().GetUsefulBlobDataBytes() > oldUsefulBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            GetSpaceReportCounters(env)->GetCounter("RefreshSuccesses", true)->Val(), 2);
    }

    Y_UNIT_TEST(ReportsHugeStatsTimeoutOnColdCache) {
        TTestEnv env(nullptr, true);
        env.ChangeMinHugeBlobSize(32_KB);

        const TString data(64_KB, 'x');
        const TLogoBlobID id(1, 1, 1, 0, data.size(), 0, 1);
        UNIT_ASSERT_VALUES_EQUAL(env.Put(id, data).GetStatus(), NKikimrProto::OK);
        env.Compact();
        UNIT_ASSERT_VALUES_EQUAL(env.Block(2, 1).GetStatus(), NKikimrProto::OK);
        env.Compact(EHullDbType::Blocks, true);

        TTestActorSystem* const runtime = env.GetRuntime();
        runtime->FilterFunction = [](ui32, std::unique_ptr<IEventHandle>& ev) {
            return ev->GetTypeRewrite() != TEvHugeSpaceStatResult::EventType;
        };

        const TActorId edge = runtime->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, edge);

        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> coldHandle;
        const auto& cold = WaitForSpaceReport(env, edge, coldHandle);
        UNIT_ASSERT_VALUES_EQUAL(cold.GetStatus(), NKikimrProto::EReplyStatus_Name(NKikimrProto::NOTREADY));

        const TActorId forcedEdge = runtime->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, forcedEdge, true);
        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> forcedHandle;
        const auto& forced = WaitForSpaceReport(env, forcedEdge, forcedHandle);
        UNIT_ASSERT_VALUES_EQUAL(forced.GetStatus(), NKikimrProto::EReplyStatus_Name(NKikimrProto::ERROR));
        UNIT_ASSERT_STRING_CONTAINS(forced.GetErrorReason(), "HugeKeeper space counters timed out");

        runtime->FilterFunction = {};

        const TActorId retryEdge = runtime->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, retryEdge);
        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> retryHandle;
        const auto& retry = WaitForSpaceReport(env, retryEdge, retryHandle);
        UNIT_ASSERT_VALUES_EQUAL(retry.GetStatus(), NKikimrProto::EReplyStatus_Name(NKikimrProto::NOTREADY));
        UNIT_ASSERT_STRING_CONTAINS(retry.GetErrorReason(), "HugeKeeper space counters timed out");
        UNIT_ASSERT(!retry.HasReport());
    }

    Y_UNIT_TEST(ColdRequestsDoNotRefreshAndForcedRequestsCoalesce) {
        TTestEnv env;
        TTestActorSystem* const runtime = env.GetRuntime();
        std::unique_ptr<IEventHandle> detainedHugeStat;
        ui32 detainedNodeId = 0;
        TActorId secondForcedEdge;
        bool secondForcedRequestObserved = false;
        runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvGetVDiskSpaceReportRequest::EventType
                    && ev->Sender == secondForcedEdge) {
                secondForcedRequestObserved = true;
            }
            if (!detainedHugeStat && ev->GetTypeRewrite() == TEvHugeSpaceStatResult::EventType) {
                detainedNodeId = nodeId;
                detainedHugeStat = std::move(ev);
                return false;
            }
            return true;
        };

        const TActorId firstEdge = runtime->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, firstEdge);
        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> firstColdHandle;
        const auto& firstCold = WaitForSpaceReport(env, firstEdge, firstColdHandle);
        UNIT_ASSERT_VALUES_EQUAL(
            firstCold.GetStatus(), NKikimrProto::EReplyStatus_Name(NKikimrProto::NOTREADY));

        const TActorId secondEdge = runtime->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, secondEdge);
        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> secondHandle;
        const auto& second = WaitForSpaceReport(env, secondEdge, secondHandle);
        UNIT_ASSERT_VALUES_EQUAL(second.GetStatus(), NKikimrProto::EReplyStatus_Name(NKikimrProto::NOTREADY));
        UNIT_ASSERT(!second.HasReport());
        UNIT_ASSERT_VALUES_EQUAL(
            GetSpaceReportCounters(env)->GetCounter("RefreshInProgress")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            GetSpaceReportCounters(env)->GetCounter("RefreshSuccesses", true)->Val(), 0);
        UNIT_ASSERT(!detainedHugeStat);

        const TActorId firstForcedEdge = runtime->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, firstForcedEdge, true);
        runtime->Sim([&] { return !detainedHugeStat; });
        UNIT_ASSERT(detainedHugeStat);

        secondForcedEdge = runtime->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, secondForcedEdge, true);
        runtime->Sim([&] { return !secondForcedRequestObserved; });
        UNIT_ASSERT_VALUES_EQUAL(
            GetSpaceReportCounters(env)->GetCounter("RefreshInProgress")->Val(), 1);

        runtime->FilterFunction = {};
        runtime->Send(detainedHugeStat.release(), detainedNodeId);

        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> firstForcedHandle;
        const auto& firstForced = WaitForSpaceReport(env, firstForcedEdge, firstForcedHandle);
        AssertCompletedReport(firstForced);
        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> secondForcedHandle;
        const auto& secondForced = WaitForSpaceReport(env, secondForcedEdge, secondForcedHandle);
        AssertCompletedReport(secondForced);
        UNIT_ASSERT_VALUES_EQUAL(
            firstForced.GetReport().GetCollectionCompletedAtUnixMs(),
            secondForced.GetReport().GetCollectionCompletedAtUnixMs());

        const TActorId cachedEdge = runtime->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, cachedEdge);
        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> cachedHandle;
        const auto& cached = WaitForSpaceReport(env, cachedEdge, cachedHandle);
        AssertCompletedReport(cached);
        UNIT_ASSERT_VALUES_EQUAL(
            GetSpaceReportCounters(env)->GetCounter("RefreshSuccesses", true)->Val(), 1);
    }

    Y_UNIT_TEST(HeapAllocatorModeCounters) {
        {
            TTestEnv sizeClass;
            const auto state = HeapAllocatorState(sizeClass);
            UNIT_ASSERT(state);
            UNIT_ASSERT_VALUES_EQUAL(state->FindCounter("HeapAllocatorSizeClass")->Val(), 1);
            UNIT_ASSERT_VALUES_EQUAL(state->FindCounter("HeapAllocatorStripe")->Val(), 0);
        }
        TTestEnv env(nullptr, true);
        const auto state = HeapAllocatorState(env);
        UNIT_ASSERT(state);
        UNIT_ASSERT_VALUES_EQUAL(state->FindCounter("HeapAllocatorSizeClass")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(state->FindCounter("HeapAllocatorStripe")->Val(), 1);
        UNIT_ASSERT(GetSpaceReportCounters(env));

        const TActorId edge = env.GetRuntime()->AllocateEdgeActor(1);
        env.GetRuntime()->Send(IEventHandle::Create(env.GetVDiskServiceId(), edge, new TEvents::TEvPoisonPill()), 1);
        bool drained = false;
        env.GetRuntime()->Sim([&] {
            if (!drained) {
                drained = true;
                return true;
            }
            return env.GetRuntime()->HasImmediateEvents();
        });
        UNIT_ASSERT(!HeapAllocatorState(env));
        UNIT_ASSERT(!FindVDiskCounters(env, "vdisk_space_report"));
    }

    Y_UNIT_TEST(PeriodicRefreshPopulatesCache) {
        TTestEnv env;
        env.SetSpaceReportPeriodSeconds(1);

        WaitForSuccessfulRefresh(env);
        UNIT_ASSERT_VALUES_EQUAL(
            GetSpaceReportCounters(env)->GetCounter("ColdCacheRequests", true)->Val(), 0);

        const TActorId edge = env.GetRuntime()->AllocateEdgeActor(1);
        SendSpaceReportRequest(env, edge);
        std::unique_ptr<TEventHandle<TEvGetVDiskSpaceReportResponse>> handle;
        const auto& response = WaitForSpaceReport(env, edge, handle);
        AssertCompletedReport(response);
        AssertReportCounters(env, response.GetReport());
    }

}
