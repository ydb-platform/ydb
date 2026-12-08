#include "fast_path_service.h"

#include "direct_block_group_mock.h"
#include "vchunk.h"

#include <ydb/core/nbs/cloud/blockstore/config/config.h>
#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/protos/dirty_map.pb.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/storage_transport/chaos_injector_control.h>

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

// Records which groups the fast-path service stops.
class TStoppingDirectBlockGroupMock final: public TDirectBlockGroupMock
{
public:
    std::atomic<ui32> StopCalls{0};

    NThreading::TFuture<void> Stop() override
    {
        ++StopCalls;
        return TDirectBlockGroupMock::Stop();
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
