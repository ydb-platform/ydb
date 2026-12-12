#include "fast_path_service.h"

#include "direct_block_group_mock.h"
#include "direct_block_group_test_fixture.h"
#include "vchunk.h"

#include <ydb/core/nbs/cloud/blockstore/config/config.h>
#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/context.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/request.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/protos/dirty_map.pb.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/storage_transport/chaos_injector_control.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/scheduler_test.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/timer_test.h>
#include <ydb/core/nbs/cloud/storage/core/libs/coroutine/executor_ut.h>

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/testlib/actors/test_runtime.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/bitmap.h>
#include <util/generic/set.h>
#include <util/generic/vector.h>

#include <algorithm>
#include <atomic>
#include <thread>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

namespace {

using EChaosMode = TChaosConfig::TChaosNodeConfig::EChaosMode;

// Supplies the persisted touched state for the first region.
class TTouchedProvider final: public ITouchedProvider
{
public:
    explicit TTouchedProvider(TRegionVChunks touched)
        : Touched(std::move(touched))
    {}

    [[nodiscard]] bool Get(ui32 vChunkIndex) const override
    {
        return vChunkIndex < VChunkPerRegionCount && Touched.Get(vChunkIndex);
    }

    [[nodiscard]] TRegionVChunks GetTouchedVChunks(
        ui32 regionIndex) const override
    {
        return regionIndex == 0 ? Touched : TRegionVChunks{};
    }

private:
    const TRegionVChunks Touched;
};

// Completes persistence without a partition tablet in the fixture.
class TFastPathServiceWithImmediatePersistence final: public TFastPathService
{
public:
    using TFastPathService::TFastPathService;

    TPersistResultFuture UpdateVChunkState(
        const TVChunkConfig& config,
        TDirtyMapStateProto state) override
    {
        Y_UNUSED(config);
        Y_UNUSED(state);
        return NThreading::MakeFuture(EPersistResult::Success);
    }

    TPersistResultFuture UpdateDirtyMapState(
        ui32 vChunkIndex,
        TDirtyMapStateProto state) override
    {
        Y_UNUSED(vChunkIndex);
        Y_UNUSED(state);
        return NThreading::MakeFuture(EPersistResult::Success);
    }
};

// Keeps I/O pending until the test delivers the transport replies.
class TShutdownTransport final: public NTransport::TStorageTransportMock
{
public:
    NThreading::TPromise<void> ListStarted = NThreading::NewPromise();
    NThreading::TPromise<void> ReadStarted = NThreading::NewPromise();
    NThreading::TPromise<TEvReadResult> ReadResponse =
        NThreading::NewPromise<TEvReadResult>();

    // Signals that the real DBG has started listing persistent buffers.
    NThreading::TFuture<TEvListPersistentBufferResult> ListPBufferEntries(
        const NTransport::THostConnection& connection) override
    {
        auto result = TStorageTransportMock::ListPBufferEntries(connection);
        ListStarted.TrySetValue();
        return result;
    }

    // Returns a reply controlled by the test once the read reaches transport.
    NThreading::TFuture<TEvReadResult> ReadFromDDisk(
        const NTransport::THostConnection& connection,
        const NKikimr::NDDisk::TBlockSelector& selector,
        NKikimr::NDDisk::TReadInstruction instruction,
        const TGuardedSgList& data,
        NWilson::TSpan* span) override
    {
        Y_UNUSED(connection, selector, instruction, data, span);
        ReadStarted.TrySetValue();
        return ReadResponse.GetFuture();
    }
};

// Runs one real DBG through the fast-path service with manual timer delivery.
struct TShutdownFixture: public TDBGFixture
{
    const std::shared_ptr<TTestScheduler> Scheduler =
        std::make_shared<TTestScheduler>();
    const std::shared_ptr<TTestTimer> Timer = std::make_shared<TTestTimer>();

    // Starts with one touched vchunk so a clean range is read from DDisk.
    std::shared_ptr<TFastPathService> MakeService(IDirectBlockGroupPtr group)
    {
        TRegionVChunks touched;
        touched.Set(0);
        TTouchedProvider touchedProvider(touched);

        // The other vchunks in the region need groups even though only
        // the first vchunk exercises the real DBG and its transport.
        TVector<IDirectBlockGroupPtr> groups;
        groups.reserve(DefaultVolumeDirectBlockGroupCount);
        groups.push_back(std::move(group));
        for (size_t i = 1; i < DefaultVolumeDirectBlockGroupCount; ++i) {
            auto mock = std::make_shared<TDirectBlockGroupMock>();
            mock->RestoreDBGPBuffersHandler = [](ui32)
            {
                return NThreading::MakeFuture(TDBGRestoreResponse{});
            };
            mock->ScheduleHandler = [](TDuration, TCallback) {
            };
            groups.push_back(std::move(mock));
        }

        return std::make_shared<TFastPathServiceWithImmediatePersistence>(
            Runtime->GetActorSystem(0),
            NActors::TActorId(),
            DiskDescription,
            MaxVChunkBlockCount,
            DefaultBlockSize,
            std::move(groups),
            TVector<NTransport::IChaosInjectorControlPtr>(
                DefaultVolumeDirectBlockGroupCount),
            TVChunkConfigs{},
            &touchedProvider,
            TDirtyMapStateProtos{},
            std::make_shared<TStorageConfig>(StorageServiceConfig),
            Scheduler,
            Timer,
            MakeIntrusive<NMonitoring::TDynamicCounters>());
    }

    // Runs the queued callbacks on the same executor as the real scheduler.
    void DeliverTimers(const TExecutorPtr& executor)
    {
        RunOnExecutor(
            executor,
            [&]
            {
                Scheduler->RunAllScheduledTasks();
                return true;
            })
            .GetValue(DefaultWaitFutureTimeout);
        DrainExecutor(executor, DefaultWaitFutureTimeout);
    }
};

// Records which groups the fast-path service stops.
class TStoppingDirectBlockGroupMock final: public TDirectBlockGroupMock
{
public:
    std::atomic<ui32> StopCalls{0};
    NThreading::TFuture<void> StopResult = NThreading::MakeFuture();

    NThreading::TFuture<void> Stop() override
    {
        ++StopCalls;
        return StopResult;
    }
};

// Records node state changes issued by TFastPathService for one DBG.
class TChaosInjectorControlMock final: public NTransport::IChaosInjectorControl
{
public:
    void DisableNode(ui32 nodeId) override
    {
        DisabledNodes.insert(nodeId);
    }

    void EnableNode(ui32 nodeId) override
    {
        DisabledNodes.erase(nodeId);
    }

    [[nodiscard]] bool IsNodeDisabled(ui32 nodeId) const override
    {
        return DisabledNodes.contains(nodeId);
    }

    void ArmFaultRule(NTransport::TFaultRule rule) override
    {
        Rules.push_back(std::move(rule));
    }

    void ClearFaultRules() override
    {
        Rules.clear();
    }

    [[nodiscard]] TVector<NTransport::TFaultRule> GetFaultRules() const override
    {
        return Rules;
    }

private:
    TSet<ui32> DisabledNodes;
    TVector<NTransport::TFaultRule> Rules;
};

void AssertChaosMode(
    const TFastPathService& service,
    ui32 nodeId,
    ui32 dbgIndex,
    EChaosMode expectedMode)
{
    const auto* config = service.GetChaosConfig().NodeConfigs.FindPtr(
        TChaosConfig::TDbgAndNodeId{
            .NodeId = nodeId,
            .DbgIndex = dbgIndex,
        });
    UNIT_ASSERT(config);
    UNIT_ASSERT(config->Mode == expectedMode);
}

struct TFixture: public NUnitTest::TBaseFixture
{
    std::unique_ptr<NActors::TTestActorRuntime> Runtime;
    TIntrusivePtr<NMonitoring::TDynamicCounters> Counters{
        new NMonitoring::TDynamicCounters()};
    TVector<std::shared_ptr<TChaosInjectorControlMock>> ChaosInjectorControls;
    TVector<std::shared_ptr<TStoppingDirectBlockGroupMock>> Groups;

    void SetUp(NUnitTest::TTestContext& context) override
    {
        Y_UNUSED(context);

        Runtime = std::make_unique<NActors::TTestActorRuntime>();
        Runtime->Initialize(NActors::TTestActorRuntime::TEgg{
            .App0 = new NKikimr::
                TAppData(0, 0, 0, 0, {}, nullptr, nullptr, nullptr, nullptr),
            .Opaque = nullptr,
            .KeyConfigGenerator = nullptr,
            .Icb = {},
            .Dcb = {}});
    }

    std::shared_ptr<TFastPathService> MakeService(
        ui64 copyRangeBandwidthMbs,
        ui64 blockCount = 0,
        TRegionVChunks touched = {})
    {
        NProto::TStorageServiceConfig storageServiceConfig;
        storageServiceConfig.SetCopyRangeBandwidthMbs(copyRangeBandwidthMbs);

        TVector<IDirectBlockGroupPtr> directBlockGroups;
        directBlockGroups.reserve(VChunkPerRegionCount);
        TVector<NTransport::IChaosInjectorControlPtr> chaosInjectorControls;
        chaosInjectorControls.reserve(VChunkPerRegionCount);
        ChaosInjectorControls.clear();
        ChaosInjectorControls.reserve(VChunkPerRegionCount);
        Groups.clear();
        Groups.reserve(VChunkPerRegionCount);

        for (ui32 i = 0; i < VChunkPerRegionCount; ++i) {
            auto group = std::make_shared<TStoppingDirectBlockGroupMock>();
            group->RestoreDBGPBuffersHandler = [](ui32 vChunkIndex)
            {
                Y_UNUSED(vChunkIndex);
                return NThreading::MakeFuture(TDBGRestoreResponse{});
            };
            group->ScheduleHandler = [](TDuration delay, TCallback callback)
            {
                Y_UNUSED(delay);
                Y_UNUSED(callback);
            };
            directBlockGroups.push_back(group);
            Groups.push_back(std::move(group));
            auto control = std::make_shared<TChaosInjectorControlMock>();
            chaosInjectorControls.push_back(control);
            ChaosInjectorControls.push_back(std::move(control));
        }

        TTouchedProvider touchedProvider(std::move(touched));

        return std::make_shared<TFastPathServiceWithImmediatePersistence>(
            Runtime->GetActorSystem(0),
            NActors::TActorId(),
            TDiskDescription{
                .DiskId = "disk-id",
                .TabletId = 100,
                .Generation = 1},
            blockCount,
            DefaultBlockSize,
            std::move(directBlockGroups),
            std::move(chaosInjectorControls),
            TVChunkConfigs{},
            &touchedProvider,
            TDirtyMapStateProtos{},
            std::make_shared<TStorageConfig>(std::move(storageServiceConfig)),
            nullptr,
            nullptr,
            Counters);
    }

    static TVector<TDuration> TakeBudgetConcurrently(
        const std::shared_ptr<TFastPathService>& service,
        size_t requestCount)
    {
        TVector<TDuration> delays(requestCount);
        TVector<std::thread> threads;
        threads.reserve(requestCount);

        for (size_t i = 0; i < requestCount; ++i) {
            threads.emplace_back(
                [&, i] {
                    delays[i] =
                        service->TakeVolumeCopyRangeBudget(CopyRangeSize);
                });
        }
        for (auto& thread: threads) {
            thread.join();
        }

        std::sort(delays.begin(), delays.end());
        return delays;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TFastPathServiceTest)
{
    Y_UNIT_TEST_F(ShouldCancelDBGRecoveryWhenStoppingService, TShutdownFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TShutdownTransport>();
        const auto buffers = transport->GetPBufferIds();
        auto list = NThreading::NewPromise<
            TShutdownTransport::TEvListPersistentBufferResult>();
        transport->ListResponsesByPBufferId[buffers.front()] = list.GetFuture();
        auto connect = transport->SetPendingConnect(
            TShutdownTransport::EConnectionType::PBuffer,
            buffers.back());

        auto group = MakeDirectBlockGroup(executor, transport);
        auto service = MakeService(group);
        service->Run();
        transport->ListStarted.GetFuture().GetValue(DefaultWaitFutureTimeout);
        auto recovered = RunOnExecutor(
                             executor,
                             [&] { return group->RestoreDBGPBuffers(0); })
                             .GetValue(DefaultWaitFutureTimeout);
        UNIT_ASSERT(!recovered.IsReady());

        service->Stop().GetValue(DefaultWaitFutureTimeout);
        UNIT_ASSERT(recovered.IsReady());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            recovered.GetValue().Error.GetCode());
        service.reset();

        // Keep the group alive so late callbacks exercise its stopped state.
        list.SetValue(TShutdownTransport::MakeListing({}));
        connect.SetValue(TShutdownTransport::MakeConnectResult());
        DeliverTimers(executor);
        const auto listed = RunOnExecutor(
                                executor,
                                [&] { return transport->RequestedPBufferIds; })
                                .GetValue(DefaultWaitFutureTimeout);
        UNIT_ASSERT(
            listed == TVector<TShutdownTransport::TDDiskId>(
                          buffers.begin(),
                          buffers.end() - 1));
    }

    Y_UNIT_TEST_F(ShouldTimeOutReadAfterServiceIsReleased, TShutdownFixture)
    {
        using EConnectionType = TShutdownTransport::EConnectionType;

        auto executor = MakeExecutor();
        auto transport = std::make_shared<TShutdownTransport>();
        auto group = MakeDirectBlockGroup(executor, transport);
        std::weak_ptr<TDirectBlockGroup> weakGroup = group;
        auto service = MakeService(std::move(group));
        service->Run().GetValue(DefaultWaitFutureTimeout);

        TString buffer(DefaultBlockSize, 'r');
        auto request =
            std::make_shared<TReadBlocksLocalRequest>(TRequestHeaders{
                .VolumeConfig = service->GetVolumeConfig(),
                .RequestId = 1,
                .Range = TBlockRange64::WithLength(0, 1)});
        request->Sglist = TGuardedSgList(
            TSgList{TBlockDataRef{buffer.data(), buffer.size()}});
        auto callContext = MakeIntrusive<TCallContext>(ui64{1});
        auto read = service->ReadBlocksLocal(
            std::move(callContext),
            std::move(request));
        transport->ReadStarted.GetFuture().GetValue(DefaultWaitFutureTimeout);

        // Queue a reconnect before stopping the group.
        const auto disk = transport->GetDDiskIds().back();
        auto reconnectScheduled = Scheduler->WaitForTaskSchedule();
        RunOnExecutor(
            executor,
            [&]
            {
                transport->FireDisconnect(EConnectionType::DDisk, disk);
                return true;
            })
            .GetValue(DefaultWaitFutureTimeout);
        reconnectScheduled.GetValue(DefaultWaitFutureTimeout);

        auto stopped = service->Stop();
        stopped.GetValue(DefaultWaitFutureTimeout);
        std::weak_ptr<TFastPathService> weakService = service;
        service.reset();
        DrainExecutor(executor, DefaultWaitFutureTimeout);
        UNIT_ASSERT(weakService.expired());
        UNIT_ASSERT(!weakGroup.expired());
        UNIT_ASSERT(!read.IsReady());

        // The timeout must still reply. The Oracle must not arm another timer.
        auto newTimer = Scheduler->WaitForTaskSchedule();
        DeliverTimers(executor);
        const auto readError = read.GetValue(DefaultWaitFutureTimeout).Error;
        const auto connectAttempts =
            RunOnExecutor(
                executor,
                [&]
                {
                    return transport
                        ->GetConnectCredentials(EConnectionType::DDisk, disk)
                        .size();
                })
                .GetValue(DefaultWaitFutureTimeout);
        const bool timerRearmed = newTimer.IsReady();

        TShutdownTransport::TEvReadResult lateReply;
        lateReply.SetStatus(TShutdownTransport::TReplyStatus::OK);
        transport->ReadResponse.SetValue(std::move(lateReply));
        DeliverTimers(executor);

        UNIT_ASSERT_VALUES_EQUAL(E_TIMEOUT, readError.GetCode());
        UNIT_ASSERT_VALUES_EQUAL(E_TIMEOUT, read.GetValue().Error.GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, connectAttempts);
        UNIT_ASSERT(!timerRearmed);
        UNIT_ASSERT(!newTimer.IsReady());
        UNIT_ASSERT(weakGroup.expired());
    }

    Y_UNIT_TEST_F(
        ShouldStopWhileCopierWaitsForDDiskConnection,
        TShutdownFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TShutdownTransport>();
        // With host 0 offline, vchunk 0 promotes host 3 to replace it.
        constexpr THostIndex targetHost = 3;
        auto targetConnect = transport->SetPendingConnect(
            TShutdownTransport::EConnectionType::DDisk,
            transport->GetDDiskIds()[targetHost]);
        auto group = MakeDirectBlockGroup(executor, transport);
        auto service = MakeService(group);
        service->Run().GetValue(DefaultWaitFutureTimeout);

        RunOnExecutor(
            executor,
            [group]
            {
                group->SetHostState(0, EHostState::Online, EHostState::Offline);
                return true;
            })
            .GetValue(DefaultWaitFutureTimeout);
        transport->ReadStarted.GetFuture().GetValue(DefaultWaitFutureTimeout);
        const auto snapshot = service->GatherVChunkMonSnapshot(0).GetValue(
            DefaultWaitFutureTimeout);
        UNIT_ASSERT(
            snapshot && snapshot->VChunkConfig.GetDDisks().Get(targetHost));

        TShutdownTransport::TEvReadResult read;
        read.SetStatus(TShutdownTransport::TReplyStatus::OK);
        transport->ReadResponse.SetValue(std::move(read));
        DrainExecutor(executor, DefaultWaitFutureTimeout);

        // The copier has data to write, but its target has not connected.
        // Shutdown must finish before the reply or any retry timer.
        service->Stop().GetValue(DefaultWaitFutureTimeout);
        targetConnect.SetValue(TShutdownTransport::MakeConnectResult());
        DrainExecutor(executor, DefaultWaitFutureTimeout);
    }

    Y_UNIT_TEST_F(ShouldStopWhileDDiskRecoveryReadIsPending, TFixture)
    {
        const auto timeout = TDuration::Seconds(10);
        TRegionVChunks touched;
        touched.Set(0);
        auto service = MakeService(0, MaxVChunkBlockCount, touched);
        const auto& group = Groups.front();
        auto readStarted = NThreading::NewPromise();
        auto readResponse = NThreading::NewPromise<TDBGReadBlocksResponse>();
        group->ReadBlocksFromDDiskHandler = [&](const auto&...)
        {
            readStarted.TrySetValue();
            return readResponse.GetFuture();
        };
        group->WriteBlocksToDDiskHandler = [](const auto&...)
        {
            return NThreading::MakeFuture(TDBGWriteBlocksResponse{});
        };

        service->Run().GetValue(timeout);
        const auto executor = group->GetExecutor();
        RunOnExecutor(
            executor,
            [&]
            {
                auto vChunk = group->VChunks.front().lock();
                vChunk->BalanceDDisks(0, 3);
                return true;
            })
            .GetValue(timeout);
        readStarted.GetFuture().GetValue(timeout);

        auto stopped = service->Stop();
        DrainExecutor(executor, timeout);
        const bool stoppedBeforeRead = stopped.HasValue();

        RunOnExecutor(
            executor,
            [&]
            {
                readResponse.SetValue(TDBGReadBlocksResponse{});
                return true;
            })
            .GetValue(timeout);

        UNIT_ASSERT(!stoppedBeforeRead);
        stopped.GetValue(timeout);
        for (const auto& directBlockGroup: Groups) {
            UNIT_ASSERT_VALUES_EQUAL(1u, directBlockGroup->StopCalls.load());
            DrainExecutor(directBlockGroup->GetExecutor(), timeout);
        }
    }

    Y_UNIT_TEST_F(ShouldKeepServiceAliveUntilLastGroupStops, TFixture)
    {
        const auto timeout = TDuration::Seconds(10);
        auto service = MakeService(0);
        service->Run().GetValue(timeout);
        auto groupStopped = NThreading::NewPromise();
        Groups.back()->StopResult = groupStopped.GetFuture();

        auto stopped = service->Stop();
        std::weak_ptr<TFastPathService> weakService = service;
        service.reset();
        UNIT_ASSERT(!stopped.IsReady());
        UNIT_ASSERT(!weakService.expired());

        groupStopped.SetValue();
        stopped.GetValue(timeout);
        UNIT_ASSERT(weakService.expired());
    }

    Y_UNIT_TEST_F(ShouldNotThrottleCopyRangeWhenDisabled, TFixture)
    {
        auto service = MakeService(0);

        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Zero(),
            service->TakeVolumeCopyRangeBudget(CopyRangeSize));
    }

    Y_UNIT_TEST_F(ShouldShareCopyRangeBudgetAcrossThreads, TFixture)
    {
        auto service = MakeService(2);

        const auto checkBudget = [&]
        {
            const auto delays = TakeBudgetConcurrently(service, 4);
            UNIT_ASSERT_VALUES_EQUAL(4u, delays.size());
            UNIT_ASSERT_VALUES_EQUAL(TDuration::Zero(), delays[0]);
            UNIT_ASSERT_VALUES_EQUAL(TDuration::Zero(), delays[1]);
            UNIT_ASSERT_VALUES_EQUAL(TDuration::MilliSeconds(500), delays[2]);
            UNIT_ASSERT_VALUES_EQUAL(TDuration::Seconds(1), delays[3]);
        };

        // A 2 MB/s bucket allows a 2 MB initial burst shared by all callers.
        checkBudget();

        // The maximum accumulated budget remains one second of bandwidth.
        Runtime->AdvanceCurrentTime(TDuration::Seconds(10));
        checkBudget();
    }

    Y_UNIT_TEST_F(ShouldUpdateChaosNodeConfig, TFixture)
    {
        auto service = MakeService(0);
        UNIT_ASSERT(service->GetChaosConfig().NodeConfigs.empty());

        service->SetNodeChaosMode(42, 0, EChaosMode::Disabled);
        AssertChaosMode(*service, 42, 0, EChaosMode::Disabled);
        UNIT_ASSERT(ChaosInjectorControls[0]->IsNodeDisabled(42));
        UNIT_ASSERT(!ChaosInjectorControls[1]->IsNodeDisabled(42));

        service->SetNodeChaosMode(42, 0, EChaosMode::Enabled);
        AssertChaosMode(*service, 42, 0, EChaosMode::Enabled);
        UNIT_ASSERT(!ChaosInjectorControls[0]->IsNodeDisabled(42));

        service->SetNodeChaosMode(42, 1, EChaosMode::Disabled);
        AssertChaosMode(*service, 42, 1, EChaosMode::Disabled);
        UNIT_ASSERT(ChaosInjectorControls[1]->IsNodeDisabled(42));

        const auto& configs = service->GetChaosConfig().NodeConfigs;
        UNIT_ASSERT_VALUES_EQUAL(2, configs.size());
    }

    Y_UNIT_TEST_F(ShouldUpdateChaosNodeConfigForAllDbgs, TFixture)
    {
        auto service = MakeService(0);

        service->SetNodeChaosMode(42, std::nullopt, EChaosMode::Disabled);
        UNIT_ASSERT_VALUES_EQUAL(
            VChunkPerRegionCount,
            service->GetChaosConfig().NodeConfigs.size());
        for (ui32 i = 0; i < VChunkPerRegionCount; ++i) {
            AssertChaosMode(*service, 42, i, EChaosMode::Disabled);
            UNIT_ASSERT(ChaosInjectorControls[i]->IsNodeDisabled(42));
        }

        service->SetNodeChaosMode(42, std::nullopt, EChaosMode::Enabled);
        for (ui32 i = 0; i < VChunkPerRegionCount; ++i) {
            AssertChaosMode(*service, 42, i, EChaosMode::Enabled);
            UNIT_ASSERT(!ChaosInjectorControls[i]->IsNodeDisabled(42));
        }
    }

    Y_UNIT_TEST_F(ShouldIgnoreChaosNodeConfigForMissingDbg, TFixture)
    {
        auto service = MakeService(0);

        service->SetNodeChaosMode(
            42,
            VChunkPerRegionCount,
            EChaosMode::Disabled);

        UNIT_ASSERT(service->GetChaosConfig().NodeConfigs.empty());
        for (const auto& control: ChaosInjectorControls) {
            UNIT_ASSERT(!control->IsNodeDisabled(42));
        }
    }

    Y_UNIT_TEST_F(ShouldReturnDirectBlockGroupByIndex, TFixture)
    {
        auto service = MakeService(0);

        for (ui32 i = 0; i < VChunkPerRegionCount; ++i) {
            UNIT_ASSERT(service->GetDirectBlockGroup(i));
        }
        UNIT_ASSERT(!service->GetDirectBlockGroup(VChunkPerRegionCount));
    }

    Y_UNIT_TEST_F(ShouldTrackInflightWritesInOnWriteStarted, TFixture)
    {
        auto service = MakeService(0);

        const ui64 first = service->OnWriteStarted();
        UNIT_ASSERT_VALUES_EQUAL(1u, first);
        UNIT_ASSERT_VALUES_EQUAL(1u, service->GetInflightWriteCount());
        UNIT_ASSERT_VALUES_EQUAL(1u, service->GetMonInfo().InflightWriteCount);

        const ui64 second = service->OnWriteStarted();
        UNIT_ASSERT_VALUES_EQUAL(2u, second);
        UNIT_ASSERT_VALUES_EQUAL(2u, service->GetInflightWriteCount());
        UNIT_ASSERT_VALUES_EQUAL(2u, service->GetMonInfo().InflightWriteCount);

        service->OnWriteFinished();
        UNIT_ASSERT_VALUES_EQUAL(1u, service->GetInflightWriteCount());
        UNIT_ASSERT_VALUES_EQUAL(1u, service->GetMonInfo().InflightWriteCount);

        service->OnWriteFinished();
        UNIT_ASSERT_VALUES_EQUAL(0u, service->GetInflightWriteCount());
        UNIT_ASSERT_VALUES_EQUAL(0u, service->GetMonInfo().InflightWriteCount);
    }
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
