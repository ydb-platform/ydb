#include "queue_backpressure_client.h"
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/core/executor_pool_basic.h>
#include <ydb/library/actors/core/executor_pool_io.h>
#include <ydb/library/actors/core/scheduler_basic.h>
#include <ydb/library/actors/protos/services_common.pb.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_tools.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>
#include <ydb/core/blobstorage/vdisk/vdisk_actor.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_config.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <util/folder/tempdir.h>

using namespace NKikimr;
using namespace NActors;

class TFilterActor : public TActorBootstrapped<TFilterActor> {
public:
    using TFilterFunc = std::function<bool (IEventHandle&)>;

private:
    TActorId QueueId;
    TActorId VDiskId;
    TFilterFunc FilterFunc;

public:
    TFilterActor(const TActorId& queueId, const TActorId& vdiskId, TFilterFunc&& filterFunc)
        : QueueId(queueId)
        , VDiskId(vdiskId)
        , FilterFunc(filterFunc)
    {}

    void Bootstrap(const TActorContext& /*ctx*/) {
        Become(&TFilterActor::StateFunc);
    }

    template<typename TPtr>
    void HandleFw(TPtr& ev, const TActorContext& ctx) {
        ctx.Send(IEventHandle::Create(VDiskId, ctx.SelfID, ev->Release().Release(), 0, ev->Cookie));
    }

    template<typename TPtr>
    void HandleBw(TPtr& ev, const TActorContext& ctx) {
        ctx.Send(ev->Forward(QueueId));
    }

    template<typename TPtr>
    void HandleForward(TPtr& ev, const TActorContext& ctx) {
        ctx.Send(ev->Forward(VDiskId));
    }

    STFUNC(StateFunc) {
        if (FilterFunc(*ev)) {
            switch (ev->GetTypeRewrite()) {
                HFunc(TEvBlobStorage::TEvVCheckReadiness, HandleFw);
                HFunc(TEvBlobStorage::TEvVGet, HandleFw);
                HFunc(TEvBlobStorage::TEvVCheckReadinessResult, HandleBw);
                HFunc(TEvBlobStorage::TEvVGetResult, HandleBw);
                HFunc(TEvBlobStorage::TEvVReadyNotify, HandleBw);
                HFunc(TEvBlobStorage::TEvVWindowChange, HandleBw);
                HFunc(TEvBlobStorage::TEvVSyncGuid, HandleForward);
                default: Y_ABORT("unexpected event Type# 0x%08" PRIx32, ev->GetTypeRewrite());
            }
        }
    }
};

class TProxyActor : public TActorBootstrapped<TProxyActor> {
    const TIntrusivePtr<TBlobStorageGroupInfo> Info;
    const TVDiskID VDiskId;
    const TIntrusivePtr<::NMonitoring::TDynamicCounters> Counters;
    const TActorId QueueActorId;

public:
    TProxyActor(TIntrusivePtr<TBlobStorageGroupInfo> info, const TVDiskID& vdiskId,
            TIntrusivePtr<::NMonitoring::TDynamicCounters> counters,
            const TActorId& queueActorId)
        : Info(std::move(info))
        , VDiskId(vdiskId)
        , Counters(std::move(counters))
        , QueueActorId(queueActorId)
    {}

    void Bootstrap(const TActorContext& ctx) {
        Become(&TProxyActor::StateFunc);

        TBSProxyContextPtr bsCtx;
        bsCtx = new TBSProxyContext{Counters};
        TIntrusivePtr<NBackpressure::TFlowRecord> flowRecord(new NBackpressure::TFlowRecord);

        TActorId actorId = ctx.Register(CreateVDiskBackpressureClient(Info, VDiskId, NKikimrBlobStorage::PutTabletLog,
                Counters, bsCtx, NBackpressure::TQueueClientId(), "PutTabletLog", 0, false, TDuration::Minutes(1),
                flowRecord, NMonitoring::TCountableBase::EVisibility::Public));

        ctx.ActorSystem()->RegisterLocalService(QueueActorId, actorId);
    }

    void Handle(TEvProxyQueueState::TPtr& ev, const TActorContext& /*ctx*/) {
        if (ev->Get()->IsConnected) {
            ConnectedEvent.Signal();
        }
    }

    void Handle(TEvBlobStorage::TEvVGetResult::TPtr& /*ev*/, const TActorContext& /*ctx*/) {
        if (!--NumResponsesPending) {
            CompletedEvent.Signal();
        }
    }

    STRICT_STFUNC(StateFunc,
        HFunc(TEvProxyQueueState, Handle)
        HFunc(TEvBlobStorage::TEvVGetResult, Handle)
    )

    TAutoEvent ConnectedEvent;
    TAutoEvent CompletedEvent;
    ui32 NumResponsesPending = 0;
};

class TQueueTestRuntime {
    TTempDir TempDir;
    TIntrusivePtr<::NMonitoring::TDynamicCounters> Counters;
    TIntrusivePtr<TBlobStorageGroupInfo> Info;
    std::unique_ptr<TActorSystem> ActorSystem;
    TString Path;
    ui64 DiskSize;
    ui32 ChunkSize;
    ui64 PDiskGuid;
    NPDisk::TKey PDiskKey;
    NPDisk::TMainKey MainKey;
    TActorId PDiskId;
    std::unique_ptr<TAppData> AppData;
    TVDiskID VDiskId;
    TActorId VDiskActorId;
    TActorId QueueActorId;
    TActorId FilterActorId;
    TActorId ProxyActorId;
    TProxyActor *Proxy;
    TIntrusivePtr<NPDisk::TSectorMap> SectorMap;

public:
    TQueueTestRuntime(TFilterActor::TFilterFunc&& func) {
        Counters.Reset(new ::NMonitoring::TDynamicCounters);

        auto setup = MakeHolder<TActorSystemSetup>();
        setup->NodeId = 1;
        setup->ExecutorsCount = 3;
        setup->Executors.Reset(new TAutoPtr<IExecutorPool>[3]);
        setup->Executors[0].Reset(new TBasicExecutorPool(0, 2, 20));
        setup->Executors[1].Reset(new TBasicExecutorPool(1, 2, 20));
        setup->Executors[2].Reset(new TIOExecutorPool(2, 10));
        setup->Scheduler.Reset(new TBasicSchedulerThread(TSchedulerConfig(512, 100)));

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // PDisk
        SectorMap.Reset(new NPDisk::TSectorMap(128ull << 30));
        Cerr << Path << Endl;
        ChunkSize = 128 << 20;
        DiskSize = SectorMap->DeviceSize;
        PDiskGuid = 1;
        PDiskKey = 1;
        MainKey = NPDisk::TMainKey{ .Keys = { 1 } };
        TFormatOptions options;
        options.SectorMap = SectorMap;
        options.EnableSmallDiskOptimization = false;
        FormatPDisk(Path, DiskSize, 4096, ChunkSize, PDiskGuid, PDiskKey, PDiskKey, PDiskKey, MainKey.Keys.back(),
                "queue_test", options);

        PDiskId = MakeBlobStoragePDiskID(1, 1);
        ui64 pDiskCategory = 0;
        TIntrusivePtr<TPDiskConfig> pDiskConfig = new TPDiskConfig(Path, PDiskGuid, 1, pDiskCategory);
        pDiskConfig->GetDriveDataSwitch = NKikimrBlobStorage::TPDiskConfig::DoNotTouch;
        pDiskConfig->WriteCacheSwitch = NKikimrBlobStorage::TPDiskConfig::DoNotTouch;
        pDiskConfig->SectorMap = SectorMap;
        pDiskConfig->FeatureFlags.SetEnablePDiskDataEncryption(!pDiskConfig->SectorMap);
        TActorSetupCmd pDiskSetup(CreatePDisk(pDiskConfig.Get(), MainKey, Counters), TMailboxType::Revolving, 0);
        setup->LocalServices.emplace_back(PDiskId, std::move(pDiskSetup));

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // BlobStorage group info
        FilterActorId = TActorId{1, "filter"};
        QueueActorId = TActorId{1, "queue"};
        ProxyActorId = TActorId{1, "proxy"};
        VDiskActorId = TActorId{1, "vdisk"};

        TVector<TActorId> actorIds{
            {FilterActorId} // actor id for our single VDisk that will be used by queue
        };

        VDiskId = TVDiskID{0, 1, 0, 0, 0};
        Info = new TBlobStorageGroupInfo(TBlobStorageGroupType::ErasureNone, 1, 1, 1, &actorIds);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // VDisk
        TVDiskConfig::TBaseInfo baseInfo(
            VDiskId,
            PDiskId,
            PDiskGuid,
            1,
            NPDisk::DEVICE_TYPE_ROT,
            0,
            NKikimrBlobStorage::TVDiskKind::Default,
            2,
            {});
        TIntrusivePtr<TVDiskConfig> vDiskConfig = new TVDiskConfig(baseInfo);

        IActor* vDisk = CreateVDisk(vDiskConfig, Info, Counters);
        TActorSetupCmd vDiskSetup(vDisk, TMailboxType::Revolving, 0);
        setup->LocalServices.emplace_back(VDiskActorId, std::move(vDiskSetup));

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Filter
        IActor *filter = new TFilterActor{QueueActorId, VDiskActorId, std::move(func)};
        setup->LocalServices.emplace_back(FilterActorId, TActorSetupCmd{filter, TMailboxType::Simple, 0});

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Proxy
        Proxy = new TProxyActor(Info, VDiskId, Counters, QueueActorId);
        setup->LocalServices.emplace_back(ProxyActorId, TActorSetupCmd{Proxy, TMailboxType::Simple, 0});

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // LOGGER
        NActors::TActorId loggerActorId{1, "logger"};
        TIntrusivePtr<NActors::NLog::TSettings> logSettings{new NActors::NLog::TSettings{loggerActorId,
            NActorsServices::LOGGER, NActors::NLog::PRI_ERROR, NActors::NLog::PRI_ERROR, 0}};
        logSettings->Append(
            NActorsServices::EServiceCommon_MIN,
            NActorsServices::EServiceCommon_MAX,
            NActorsServices::EServiceCommon_Name
        );
        logSettings->Append(
            NKikimrServices::EServiceKikimr_MIN,
            NKikimrServices::EServiceKikimr_MAX,
            NKikimrServices::EServiceKikimr_Name
        );

        TString explanation;
        logSettings->SetLevel(NLog::PRI_DEBUG, NKikimrServices::BS_QUEUE, explanation);

        NActors::TLoggerActor *loggerActor = new NActors::TLoggerActor{logSettings, NActors::CreateStderrBackend(),
            Counters};
        NActors::TActorSetupCmd loggerActorCmd{loggerActor, NActors::TMailboxType::Simple, 2};
        setup->LocalServices.emplace_back(loggerActorId, std::move(loggerActorCmd));
        AppData.reset(new TAppData(0, 1, 2, 1, TMap<TString, ui32>(), nullptr, nullptr, nullptr, nullptr));

        ActorSystem.reset(new TActorSystem{setup, AppData.get(), logSettings});
    }

    void Start() {
        ActorSystem->Start();
    }

    void Stop() {
        ActorSystem->Stop();
        ActorSystem.reset();
    }

    void SetNumResponsesPending(ui32 num) {
        Proxy->NumResponsesPending = num;
    }

    void WaitConnected() {
        Proxy->ConnectedEvent.WaitI();
    }

    void WaitCompleted() {
        Proxy->CompletedEvent.WaitI();
    }

    void Send(TAutoPtr<IEventHandle> ev) {
        ActorSystem->Send(ev);
    }

    const TActorId& GetProxyActorId() const {
        return ProxyActorId;
    }

    const TActorId& GetQueueActorId() const {
        return QueueActorId;
    }

    const TVDiskID& GetVDiskId() const {
        return VDiskId;
    }
};

Y_UNIT_TEST_SUITE(TBlobStorageQueueTest) {

    Y_UNIT_TEST(TMessageLost) {
        // KIKIMR-9570 this test not is incorrect because we don't allow 'lost messages'
        // without proper interconnect notification; local messages can't be just lost while VDisk is operational
        return; // TODO(alexvru)

        TVector<std::pair<ui64, ui64>> sequence;
        auto filterFunc = [&](IEventHandle& ev) {
            if (ev.GetTypeRewrite() == TEvBlobStorage::TEvVGet::EventType) {
                TEventHandle<TEvBlobStorage::TEvVGet>& evv = reinterpret_cast<TEventHandle<TEvBlobStorage::TEvVGet>&>(ev);
                const auto& record = evv.Get()->Record;
                const auto& msgQoS = record.GetMsgQoS();
                const auto& id = msgQoS.GetMsgId();
                ui64 sequenceId = id.GetSequenceId();
                ui64 msgId = id.GetMsgId();
                sequence.emplace_back(sequenceId, msgId);
                if (sequenceId == 1 && msgId == 1) {
                    return false;
                }
            }
            return true;
        };
        TQueueTestRuntime runtime{std::move(filterFunc)};
        runtime.Start();
        runtime.WaitConnected();
        runtime.SetNumResponsesPending(3);
        for (ui32 i = 0; i < 3; ++i) {
            auto req = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(runtime.GetVDiskId(),
                                                                       TInstant::Max(),
                                                                       NKikimrBlobStorage::EGetHandleClass::AsyncRead,
                                                                       TEvBlobStorage::TEvVGet::EFlags::None,
                                                                       {},
                                                                       {TLogoBlobID(1, 1, 1, 0, 10, i)});
            runtime.Send(IEventHandle::Create(runtime.GetQueueActorId(), runtime.GetProxyActorId(), req.release()));
        }
        runtime.WaitCompleted();
        runtime.Stop();
        UNIT_ASSERT_VALUES_EQUAL(sequence, (TVector<std::pair<ui64, ui64>>{{1, 0}, {1, 1}, {1, 2}, {2, 1}, {2, 2}}));
    }

}

class TQueueClockTest {
    static constexpr TDuration WatchdogTimeout = TDuration::Seconds(10);

    TTestActorRuntime Runtime;
    TIntrusivePtr<::NMonitoring::TDynamicCounters> Counters;
    TActorId Edge;
    TActorId VDisk;
    TActorId Queue;
    TVDiskID VDiskId{0, 1, 0, 0, 0};
    TIntrusivePtr<NBackpressure::TFlowRecord> FlowRecord = MakeIntrusive<NBackpressure::TFlowRecord>();

public:
    static constexpr ui64 InitialRecoveryEpoch = 1;

    TQueueClockTest()
        : Counters(MakeIntrusive<::NMonitoring::TDynamicCounters>())
    {
        auto appData = MakeHolder<TAppData>(0, 1, 2, 1, TMap<TString, ui32>(), nullptr, nullptr, nullptr, nullptr);
        Runtime.Initialize(TTestActorRuntime::TEgg{appData.Release(), nullptr, {}, {}, {}});
        Edge = Runtime.AllocateEdgeActor();
        VDisk = Runtime.AllocateEdgeActor();
        TVector<TActorId> actorIds{VDisk};
        auto info = MakeIntrusive<TBlobStorageGroupInfo>(TBlobStorageGroupType::ErasureNone, 1U, 1U, 1U, &actorIds);
        TBSProxyContextPtr bsCtx = new TBSProxyContext{Counters};
        Queue = Runtime.Register(CreateVDiskBackpressureClient(info, VDiskId, NKikimrBlobStorage::PutTabletLog,
            Counters, bsCtx, NBackpressure::TQueueClientId(), "PutTabletLog", 0, false, WatchdogTimeout,
            FlowRecord, NMonitoring::TCountableBase::EVisibility::Public), 0, 0, TMailboxType::Simple, 0, Edge);

        auto readiness = Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVCheckReadiness>(VDisk);
        auto ready = std::make_unique<TEvBlobStorage::TEvVCheckReadinessResult>(NKikimrProto::OK, false);
        ready->Record.SetRecoveryEpoch(InitialRecoveryEpoch);
        Runtime.Send(IEventHandle::Create(Queue, VDisk, ready.release(), 0, readiness->Cookie));
        auto state = Runtime.GrabEdgeEventRethrow<TEvProxyQueueState>(Edge);
        UNIT_ASSERT(state->Get()->IsConnected);
        Runtime.UpdateCurrentTime(TInstant::Hours(2));
        Runtime.EnableScheduleForActor(Queue);
    }

    TEvBlobStorage::TEvVGet::TPtr SendGet() {
        auto request = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(VDiskId, TInstant::Max(),
            NKikimrBlobStorage::EGetHandleClass::AsyncRead, TEvBlobStorage::TEvVGet::EFlags::None,
            {}, {TLogoBlobID(1, 1, 1, 0, 10, 0)});
        Runtime.Send(IEventHandle::Create(Queue, Edge, request.release()));
        return Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVGet>(VDisk);
    }

    TEvBlobStorage::TEvVAssimilate::TPtr SendAssimilate() {
        auto request = std::make_unique<TEvBlobStorage::TEvVAssimilate>(VDiskId,
            std::nullopt, std::nullopt, std::nullopt, false, false);
        Runtime.Send(IEventHandle::Create(Queue, Edge, request.release()));
        return Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVAssimilate>(VDisk);
    }

    void RequestStatus(ui64 cookie) {
        Runtime.Send(IEventHandle::Create(Queue, Edge, new TEvBlobStorage::TEvVStatus(VDiskId), 0, cookie));
    }

    TEvBlobStorage::TEvVStatus::TPtr GrabStatusRequest() {
        return Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVStatus>(VDisk, TDuration::Seconds(1));
    }

    void ReplyStatus(const TEvBlobStorage::TEvVStatus::TPtr& request, ui64 incarnationGuid) {
        Runtime.Send(IEventHandle::Create(Queue, VDisk, new TEvBlobStorage::TEvVStatusResult(NKikimrProto::OK, VDiskId,
            true, true, false, incarnationGuid), 0, request->Cookie));
    }

    void ExpectStatus(ui64 cookie, ui64 incarnationGuid) {
        auto result = Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVStatusResult>(Edge, TDuration::Seconds(1));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Cookie, cookie);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetIncarnationGuid(), incarnationGuid);
    }

    void AdvanceTime(TDuration duration) {
        Runtime.SimulateSleep(duration);
    }

    void ScheduleEarlierWatchdog() {
        // The completed request leaves a wakeup due before the next request's deadline.
        CompleteGet(SendGet());
        AdvanceTime(TDuration::Seconds(2));
    }

    void StepWallClockForward() {
        Runtime.UpdateCurrentWallTime(Runtime.GetCurrentTime() + TDuration::Hours(1));
        AdvanceTime(WatchdogTimeout - TDuration::Seconds(1));
        UNIT_ASSERT(Runtime.CaptureMailboxEvents(Edge.Hint(), Edge.NodeId()).empty());
    }

    ui64 GetRecoveryEpoch() const {
        return FlowRecord->RecoveryEpoch.load();
    }

    void CompleteGet(const TEvBlobStorage::TEvVGet::TPtr& request, ui64 recoveryEpoch = 0) {
        auto response = std::make_unique<TEvBlobStorage::TEvVGetResult>();
        response->Record.SetStatus(NKikimrProto::OK);
        if (recoveryEpoch) {
            response->Record.SetRecoveryEpoch(recoveryEpoch);
        }
        VDiskIDFromVDiskID(VDiskId, response->Record.MutableVDiskID());
        *response->Record.MutableMsgQoS()->MutableMsgId() =
            request->Get()->Record.GetMsgQoS().GetMsgId();
        Runtime.Send(IEventHandle::Create(Queue, VDisk, response.release(), 0, request->Cookie));
        auto result = Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVGetResult>(Edge);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::OK);
    }

    void CompleteAssimilate(const TEvBlobStorage::TEvVAssimilate::TPtr& request) {
        Runtime.Send(IEventHandle::Create(Queue, VDisk,
            new TEvBlobStorage::TEvVAssimilateResult(NKikimrProto::OK, {}, VDiskId), 0, request->Cookie));
        auto result = Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVAssimilateResult>(Edge);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::OK);
    }

    template <typename TEvent>
    void ExpectTimeoutAfterWallClockStepBack(TStringBuf reason, TDuration remaining = WatchdogTimeout) {
        const auto deadline = Runtime.GetCurrentMonotonicTime() + remaining;
        Runtime.UpdateCurrentWallTime(Runtime.GetCurrentTime() - TDuration::Hours(1));
        auto result = Runtime.GrabEdgeEventRethrow<TEvent>(Edge, remaining);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(Runtime.GetCurrentMonotonicTime(), deadline);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::ERROR);
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->Record.GetErrorReason(), reason);
    }
};

Y_UNIT_TEST_SUITE(TBlobStorageQueueStatusTest) {
    Y_UNIT_TEST(PendingStatusDoesNotAnswerLaterRequests) {
        TQueueClockTest test;
        test.RequestStatus(1);
        const auto first = test.GrabStatusRequest();
        UNIT_ASSERT(first);
        test.RequestStatus(2);
        test.RequestStatus(3);

        test.ReplyStatus(first, 100);
        test.ExpectStatus(1, 100);
        const auto second = test.GrabStatusRequest();
        UNIT_ASSERT(second);
        test.ReplyStatus(second, 200);
        test.ExpectStatus(2, 200);
        test.ExpectStatus(3, 200);
    }
}

Y_UNIT_TEST_SUITE(TBlobStorageQueueRecoveryEpochTest) {
    Y_UNIT_TEST(FollowsRepliesUntilDisconnect) {
        TQueueClockTest test;
        UNIT_ASSERT_VALUES_EQUAL(test.GetRecoveryEpoch(), TQueueClockTest::InitialRecoveryEpoch);
        test.CompleteGet(test.SendGet(), 2);
        UNIT_ASSERT_VALUES_EQUAL(test.GetRecoveryEpoch(), 2);
        test.CompleteGet(test.SendGet()); // an untagged reply says nothing about the epoch
        UNIT_ASSERT_VALUES_EQUAL(test.GetRecoveryEpoch(), 2);

        test.SendGet();
        test.ExpectTimeoutAfterWallClockStepBack<TEvBlobStorage::TEvVGetResult>("watchdog timer hit");
        UNIT_ASSERT_VALUES_EQUAL(test.GetRecoveryEpoch(), 0);
    }
}

Y_UNIT_TEST_SUITE(TBlobStorageQueueClockTest) {
    Y_UNIT_TEST(ForwardWallClockStepDoesNotResetHealthyQueue) {
        TQueueClockTest test;
        test.ScheduleEarlierWatchdog();
        const auto request = test.SendGet();
        test.StepWallClockForward();
        test.CompleteGet(request);
    }

    Y_UNIT_TEST(BackwardWallClockStepDoesNotDelayWatchdog) {
        TQueueClockTest test;
        test.SendGet();
        test.ExpectTimeoutAfterWallClockStepBack<TEvBlobStorage::TEvVGetResult>("watchdog timer hit");
    }

    Y_UNIT_TEST(ForwardWallClockStepDoesNotExpireAssimilation) {
        TQueueClockTest test;
        test.ScheduleEarlierWatchdog();
        const auto request = test.SendAssimilate();
        test.StepWallClockForward();
        test.CompleteAssimilate(request);
    }

    Y_UNIT_TEST(BackwardWallClockStepDoesNotDelayAssimilationExpiry) {
        TQueueClockTest test;
        test.SendAssimilate();
        test.AdvanceTime(TDuration::Seconds(1));
        test.CompleteGet(test.SendGet());
        test.ExpectTimeoutAfterWallClockStepBack<TEvBlobStorage::TEvVAssimilateResult>(
            "assimilation request timed out", TDuration::Seconds(9));
    }
}
