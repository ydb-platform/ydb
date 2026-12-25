#include <ydb/core/nbs/cloud/blockstore/libs/storage/volume/volume_actor.h>

#include <ydb/core/engine/minikql/flat_local_tx_factory.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/testlib/tablet_helpers.h>

#include <ydb/library/actors/core/events.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>
#include <util/system/hostname.h>

#include <array>

namespace NYdb::NBS::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

using TNbs1Volume = NNbs1CompatApi::NBlockStore::TEvVolume;
using TNbs1Service = NNbs1CompatApi::NBlockStore::TEvService;

namespace NCompatProto = NNbs1CompatApi::NBlockStore::NProto;

constexpr auto DirectMediaKind =
    NNbs1CompatApi::NProto::STORAGE_MEDIA_SSD_DIRECT_MIRROR3OF5_GROUP;

// The test controls when the applied disk description becomes available.
class TFakePartitionActor final
    : public NKikimr::NTabletFlatExecutor::TTabletActor<
          TActor<TFakePartitionActor>>
    , public NTabletFlatExecutor::TTabletExecutedFlat
{
    const NCompatProto::TStatVolumeResponse& Stat;

public:
    TFakePartitionActor(
        const TActorId& tablet,
        TTabletStorageInfo* info,
        const NCompatProto::TStatVolumeResponse& stat)
        : TTabletActor(&TThis::StateInit)
        , TTabletExecutedFlat(info, tablet, new NMiniKQL::TMiniKQLFactory)
        , Stat(stat)
    {}

private:
    void StateInit(TAutoPtr<IEventHandle>& ev)
    {
        StateInitImpl(ev, SelfId());
    }

    void OnActivateExecutor(const TActorContext& ctx) override
    {
        Become(&TThis::StateWork);
        SignalTabletActive(ctx);
    }

    void OnDetach(const TActorContext& ctx) override
    {
        Die(ctx);
    }

    void OnTabletDead(
        TEvTablet::TEvTabletDead::TPtr& ev,
        const TActorContext& ctx) override
    {
        Y_UNUSED(ev);
        Die(ctx);
    }

    void DefaultSignalTabletActive(const TActorContext&) override
    {}

    STFUNC(StateWork)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(
                TEvBlockStore::TEvUpdateVolumeConfig,
                HandleUpdateVolumeConfig);
            HFunc(TNbs1Service::TEvStatVolumeRequest, HandleStatVolume);
            default:
                HandleDefaultEvents(ev, SelfId());
                break;
        }
    }

    void HandleUpdateVolumeConfig(
        TEvBlockStore::TEvUpdateVolumeConfig::TPtr& ev,
        const TActorContext& ctx)
    {
        auto response =
            std::make_unique<TEvBlockStore::TEvUpdateVolumeConfigResponse>();
        response->Record.SetTxId(ev->Get()->Record.GetTxId());
        response->Record.SetOrigin(TabletID());
        response->Record.SetStatus(NKikimrBlockStore::OK);
        ctx.Send(ev->Sender, response.release());
    }

    void HandleStatVolume(
        const TNbs1Service::TEvStatVolumeRequest::TPtr& ev,
        const TActorContext& ctx)
    {
        UNIT_ASSERT(ev->Get()->Record.GetNoPartition());

        auto response = std::make_unique<TNbs1Service::TEvStatVolumeResponse>();
        response->Record = Stat;
        ctx.Send(ev->Sender, response.release(), 0, ev->Cookie);
    }
};

////////////////////////////////////////////////////////////////////////////////

// Boots a volume and one fake partition, and counts config forwards.
class TVolumeTestEnv
{
public:
    static constexpr ui64 VolumeTabletId = MakeTabletID(false, 1);
    static constexpr ui64 PartitionTabletId = MakeTabletID(false, 2);

    // Boots the volume tablet and its fake partition tablet.
    TVolumeTestEnv()
    {
        SetupTabletServices(Runtime);
        Runtime.SetLogPriority(NKikimrServices::NBS_VOLUME, NLog::PRI_DEBUG);

        auto* volume = PartitionStat.MutableVolume();
        volume->SetDiskId("test-volume");
        volume->SetBlockSize(4096);
        volume->SetBlocksCount(1024);
        volume->SetPartitionsCount(1);
        volume->SetStorageMediaKind(DirectMediaKind);

        BootObserver = Runtime.AddObserver<TEvTablet::TEvBoot>(
            [this](TEvTablet::TEvBoot::TPtr& ev)
            {
                if (ev->Get()->TabletID == PartitionTabletId) {
                    PartitionActor = ev->GetRecipientRewrite();
                }
            });

        StatObserver = Runtime.AddObserver<TNbs1Service::TEvStatVolumeResponse>(
            [this](TNbs1Service::TEvStatVolumeResponse::TPtr& ev)
            {
                if (ev->Sender == PartitionActor) {
                    ++StatResponses;
                }
            });

        ForwardObserver =
            Runtime.AddObserver<TEvBlockStore::TEvUpdateVolumeConfig>(
                [this](TEvBlockStore::TEvUpdateVolumeConfig::TPtr& ev)
                {
                    // Pipe delivery rewrites the recipient; Recipient stays the
                    // pipe server.
                    if (!PartitionActor ||
                        ev->GetRecipientRewrite() != PartitionActor) {
                        return;
                    }

                    ++Deliveries;
                    if (DropDeliveries == 0) {
                        return;
                    }

                    --DropDeliveries;
                    ev.Reset();
                });

        ConnectObserver =
            Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>(
                [this](TEvTabletPipe::TEvClientConnected::TPtr& ev)
                {
                    const auto* msg = ev->Get();
                    if (!FailNextPartitionConnect ||
                        msg->TabletId != PartitionTabletId ||
                        msg->Status != NKikimrProto::OK)
                    {
                        return;
                    }

                    FailNextPartitionConnect = false;
                    Runtime.Schedule(
                        new IEventHandle(
                            ev->Recipient,
                            ev->Sender,
                            new TEvTabletPipe::TEvClientConnected(
                                msg->TabletId,
                                NKikimrProto::ERROR,
                                msg->ClientId,
                                msg->ServerId,
                                msg->Leader,
                                msg->Dead,
                                msg->Generation)),
                        TDuration::MilliSeconds(1));
                    ev.Reset();
                });

        Boot(
            VolumeTabletId,
            TTabletTypes::BlockStoreVolumeDirect,
            [](const TActorId& tablet, TTabletStorageInfo* info) -> IActor*
            { return new TVolumeActor(tablet, info); });
        Boot(
            PartitionTabletId,
            TTabletTypes::BlockStorePartitionDirect,
            [this](const TActorId& tablet, TTabletStorageInfo* info) -> IActor*
            { return new TFakePartitionActor(tablet, info, PartitionStat); });
        UNIT_ASSERT(PartitionActor);
    }

    // Sends UpdateVolumeConfig to the volume as SchemeShard would.
    TActorId SendUpdate(ui64 txId)
    {
        const TActorId edge = Runtime.AllocateEdgeActor();

        auto request = std::make_unique<TEvBlockStore::TEvUpdateVolumeConfig>();
        request->Record.SetTxId(txId);

        auto* config = request->Record.MutableVolumeConfig();
        config->SetDiskId("test-volume");
        config->SetBlockSize(4096);
        config->AddPartitions()->SetBlockCount(1024);

        auto* partition = request->Record.AddPartitions();
        partition->SetPartitionId(0);
        partition->SetTabletId(PartitionTabletId);

        Runtime.SendToPipe(VolumeTabletId, edge, request.release());
        return edge;
    }

    // Waits until the partition has been offered count config forwards.
    void WaitForDeliveries(ui32 count)
    {
        if (Deliveries >= count) {
            return;
        }

        TDispatchOptions options;
        options.CustomFinalCondition = [this, count]
        {
            return Deliveries >= count;
        };
        options.FinalEvents.emplace_back([](IEventHandle&) { return false; });
        Runtime.DispatchEvents(options);
        UNIT_ASSERT_C(Deliveries >= count, Deliveries);
    }

    // Returns the volume reply delivered to edge.
    NKikimrBlockStore::TUpdateVolumeConfigResponse GrabResponse(
        const TActorId& edge)
    {
        auto response =
            Runtime.GrabEdgeEvent<TEvBlockStore::TEvUpdateVolumeConfigResponse>(
                edge);
        UNIT_ASSERT(response);
        return response->Get()->Record;
    }

    // Waits for replies from the partition, including retriable errors.
    void WaitForStatResponses(ui32 count)
    {
        Runtime.WaitFor(
            "partition StatVolume response",
            [this, count] { return StatResponses >= count; },
            TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(count, StatResponses);
    }

    // The configuration acknowledgement may precede the metadata reply.
    void ConfigureVolume()
    {
        GrabResponse(SendUpdate(1));
        WaitForStatResponses(1);
    }

    // Queries the disk description through the NBS1 control API.
    auto WaitReady()
    {
        auto request = std::make_unique<TNbs1Volume::TEvWaitReadyRequest>();
        request->Record.SetDiskId("test-volume");

        const auto edge = Runtime.AllocateEdgeActor();
        Runtime.SendToPipe(VolumeTabletId, edge, request.release());
        auto response =
            Runtime.GrabEdgeEvent<TNbs1Volume::TEvWaitReadyResponse>(edge);
        UNIT_ASSERT(response);

        return response->Get()->Record;
    }

    // Restarts the partition tablet.
    void RebootPartition()
    {
        const TActorId edge = Runtime.AllocateEdgeActor();
        RebootTablet(Runtime, PartitionTabletId, edge);
    }

    // Runs the actor system for timeout of simulated time.
    void DispatchFor(TDuration timeout)
    {
        TDispatchOptions options;
        options.FinalEvents.emplace_back([](IEventHandle&) { return false; });
        Runtime.DispatchEvents(options, timeout);
    }

    NCompatProto::TStatVolumeResponse PartitionStat;
    TTestBasicRuntime Runtime;
    TActorId PartitionActor;
    ui32 StatResponses = 0;
    ui32 Deliveries = 0;
    ui32 DropDeliveries = 0;
    bool FailNextPartitionConnect = false;

private:
    void Boot(
        ui64 tabletId,
        TTabletTypes::EType type,
        std::function<IActor*(const TActorId&, TTabletStorageInfo*)> factory)
    {
        CreateTestBootstrapper(
            Runtime,
            CreateTestTabletInfo(tabletId, type),
            std::move(factory));

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvTablet::EvBoot, 1);
        Runtime.DispatchEvents(options);
    }

    TTestActorRuntime::TEventObserverHolder BootObserver;
    TTestActorRuntime::TEventObserverHolder StatObserver;
    TTestActorRuntime::TEventObserverHolder ForwardObserver;
    TTestActorRuntime::TEventObserverHolder ConnectObserver;
};

////////////////////////////////////////////////////////////////////////////////

// Uses one explicit pipe per service host, preserving the response cookie.
template <typename TResponse, typename TRequest>
auto SendVolumeRequest(
    TVolumeTestEnv& env,
    const TActorId& edge,
    const TActorId& pipe,
    std::unique_ptr<TRequest> request)
{
    env.Runtime.SendToPipe(pipe, edge, request.release(), 0, 42);
    auto response = env.Runtime.GrabEdgeEvent<TResponse>(edge);
    UNIT_ASSERT(response);
    UNIT_ASSERT_VALUES_EQUAL(42u, response->Cookie);

    return response->Get()->Record;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TVolumeTest)
{
    Y_UNIT_TEST(ShouldRetryStatVolumeUntilPartitionMetadataIsReady)
    {
        TVolumeTestEnv env;
        env.Runtime.EnableScheduleForActor(
            ResolveTablet(env.Runtime, TVolumeTestEnv::VolumeTabletId));
        *env.PartitionStat.MutableError() =
            MakeError(E_REJECTED, "volume config is not loaded");

        env.ConfigureVolume();

        const auto pending = env.WaitReady();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, pending.GetError().GetCode());
        UNIT_ASSERT(!pending.HasVolume());

        // The applied size can differ from the requested size.
        env.PartitionStat.ClearError();
        env.PartitionStat.MutableVolume()->SetBlocksCount(512);
        env.WaitForStatResponses(2);

        const auto ready = env.WaitReady();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, ready.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(512u, ready.GetVolume().GetBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(1u, env.Deliveries);

        env.DispatchFor(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(2u, env.StatResponses);
    }

    Y_UNIT_TEST(ShouldNotReloadMetadataOnUnrelatedWakeup)
    {
        TVolumeTestEnv env;
        env.ConfigureVolume();
        const auto volumeActorId =
            ResolveTablet(env.Runtime, TVolumeTestEnv::VolumeTabletId);

        env.Runtime.Send(volumeActorId, TActorId(), new TEvents::TEvWakeup());
        env.DispatchFor(TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(1u, env.StatResponses);
    }

    Y_UNIT_TEST(ShouldReloadVolumeMetadataFromPartitionAfterRestart)
    {
        TVolumeTestEnv env;
        env.ConfigureVolume();

        env.PartitionStat.MutableVolume()->SetConfigVersion(7);
        const auto edge = env.Runtime.AllocateEdgeActor();
        RebootTablet(env.Runtime, TVolumeTestEnv::VolumeTabletId, edge);
        env.WaitForStatResponses(2);

        const auto ready = env.WaitReady();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, ready.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL("test-volume", ready.GetVolume().GetDiskId());
        UNIT_ASSERT_VALUES_EQUAL(4096u, ready.GetVolume().GetBlockSize());
        UNIT_ASSERT_VALUES_EQUAL(1024u, ready.GetVolume().GetBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(7u, ready.GetVolume().GetConfigVersion());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(DirectMediaKind),
            static_cast<ui32>(ready.GetVolume().GetStorageMediaKind()));
        UNIT_ASSERT_VALUES_EQUAL(1u, env.Deliveries);
    }

    Y_UNIT_TEST(ShouldRecoverFromTabletRestartDuringStatVolume)
    {
        using TStatRequest = TNbs1Service::TEvStatVolumeRequest;
        constexpr std::array tablets = {
            TVolumeTestEnv::PartitionTabletId,
            TVolumeTestEnv::VolumeTabletId};

        for (const auto tablet: tablets) {
            TVolumeTestEnv env;
            TActorId firstServer;
            ui32 requests = 0;
            auto observer = env.Runtime.AddObserver<TStatRequest>(
                [&](TStatRequest::TPtr& ev)
                {
                    if (ev->GetRecipientRewrite() != env.PartitionActor) {
                        return;
                    }

                    ++requests;
                    if (requests == 1) {
                        firstServer = ev->Recipient;
                        ev.Reset();
                    }
                });

            env.GrabResponse(env.SendUpdate(1));
            env.Runtime.WaitFor(
                "first StatVolume request",
                [&] { return requests == 1; },
                TDuration::Seconds(2));
            UNIT_ASSERT(env.Runtime.FindActor(firstServer));

            const auto edge = env.Runtime.AllocateEdgeActor();
            RebootTablet(env.Runtime, tablet, edge);
            env.WaitForStatResponses(1);

            const auto ready = env.WaitReady();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, ready.GetError().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(2u, requests);
            UNIT_ASSERT_VALUES_EQUAL(1u, env.Deliveries);
            UNIT_ASSERT_C(!env.Runtime.FindActor(firstServer), tablet);
        }
    }

    Y_UNIT_TEST(ShouldAnswerStatVolume)
    {
        TVolumeTestEnv env;
        env.ConfigureVolume();

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto pipe = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        auto request = std::make_unique<TNbs1Service::TEvStatVolumeRequest>();
        request->Record.SetDiskId("test-volume");
        request->Record.SetNoPartition(true);

        const auto response =
            SendVolumeRequest<TNbs1Service::TEvStatVolumeResponse>(
                env,
                edge,
                pipe,
                std::move(request));

        UNIT_ASSERT_VALUES_EQUAL(S_OK, response.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            "test-volume",
            response.GetVolume().GetDiskId());
        UNIT_ASSERT_VALUES_EQUAL(4096u, response.GetVolume().GetBlockSize());
        UNIT_ASSERT_VALUES_EQUAL(1024u, response.GetVolume().GetBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(1u, response.GetVolume().GetPartitionsCount());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(DirectMediaKind),
            static_cast<ui32>(response.GetVolume().GetStorageMediaKind()));
    }

    Y_UNIT_TEST(ShouldRejectStatVolumeWithInvalidDiskId)
    {
        TVolumeTestEnv env;
        env.ConfigureVolume();

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto pipe = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        const std::array<TString, 2> diskIds = {"", "other-volume"};

        for (const auto& diskId: diskIds) {
            auto request =
                std::make_unique<TNbs1Service::TEvStatVolumeRequest>();
            request->Record.SetDiskId(diskId);
            request->Record.SetNoPartition(true);

            const auto response =
                SendVolumeRequest<TNbs1Service::TEvStatVolumeResponse>(
                    env,
                    edge,
                    pipe,
                    std::move(request));

            UNIT_ASSERT_VALUES_EQUAL(
                diskId.empty() ? E_ARGUMENT : E_NOT_FOUND,
                response.GetError().GetCode());
            UNIT_ASSERT(!response.HasVolume());
        }
    }

    Y_UNIT_TEST(ShouldKeepNewClientPipeWhenOldServiceUnmounts)
    {
        TVolumeTestEnv env;
        env.ConfigureVolume();

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto pipeA = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());
        const auto pipeB = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        const std::array addPipes = {pipeA, pipeA, pipeB};

        for (const auto& pipe: addPipes) {
            auto request = std::make_unique<TNbs1Volume::TEvAddClientRequest>();
            request->Record.SetDiskId("test-volume");
            request->Record.MutableHeaders()->SetClientId("client");

            auto response =
                SendVolumeRequest<TNbs1Volume::TEvAddClientResponse>(
                    env,
                    edge,
                    pipe,
                    std::move(request));

            UNIT_ASSERT_VALUES_EQUAL(S_OK, response.GetError().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(
                TVolumeTestEnv::VolumeTabletId,
                response.GetTabletId());
            UNIT_ASSERT_VALUES_EQUAL("client", response.GetClientId());
            UNIT_ASSERT_VALUES_EQUAL(FQDNHostName(), response.GetTabletHost());
            UNIT_ASSERT_VALUES_EQUAL(
                4096u,
                response.GetVolume().GetBlockSize());
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<ui32>(DirectMediaKind),
                static_cast<ui32>(response.GetVolume().GetStorageMediaKind()));
        }

        const std::array removePipes = {pipeA, pipeB};

        for (const auto& pipe: removePipes) {
            auto request =
                std::make_unique<TNbs1Volume::TEvRemoveClientRequest>();
            request->Record.SetDiskId("test-volume");
            request->Record.MutableHeaders()->SetClientId("client");

            const auto response =
                SendVolumeRequest<TNbs1Volume::TEvRemoveClientResponse>(
                    env,
                    edge,
                    pipe,
                    std::move(request));

            UNIT_ASSERT_VALUES_EQUAL(S_OK, response.GetError().GetCode());

            // Repeated removal must report that this pipe is already gone.
            auto repeated =
                std::make_unique<TNbs1Volume::TEvRemoveClientRequest>();
            repeated->Record.SetDiskId("test-volume");
            repeated->Record.MutableHeaders()->SetClientId("client");

            const auto repeatResponse =
                SendVolumeRequest<TNbs1Volume::TEvRemoveClientResponse>(
                    env,
                    edge,
                    pipe,
                    std::move(repeated));

            UNIT_ASSERT_VALUES_EQUAL(
                S_ALREADY,
                repeatResponse.GetError().GetCode());
        }
    }

    Y_UNIT_TEST(ShouldRejectAnotherRegisteredClient)
    {
        TVolumeTestEnv env;
        env.ConfigureVolume();

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto pipeA = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());
        const auto pipeB = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        const auto addClient =
            [&](const TString& clientId, const TActorId& pipe)
        {
            auto request = std::make_unique<TNbs1Volume::TEvAddClientRequest>();
            request->Record.SetDiskId("test-volume");
            request->Record.MutableHeaders()->SetClientId(clientId);

            return SendVolumeRequest<TNbs1Volume::TEvAddClientResponse>(
                       env,
                       edge,
                       pipe,
                       std::move(request))
                .GetError()
                .GetCode();
        };

        const auto removeClient =
            [&](const TString& clientId, const TActorId& pipe)
        {
            auto request =
                std::make_unique<TNbs1Volume::TEvRemoveClientRequest>();
            request->Record.SetDiskId("test-volume");
            request->Record.MutableHeaders()->SetClientId(clientId);

            return SendVolumeRequest<TNbs1Volume::TEvRemoveClientResponse>(
                       env,
                       edge,
                       pipe,
                       std::move(request))
                .GetError()
                .GetCode();
        };

        UNIT_ASSERT_VALUES_EQUAL(S_OK, addClient("client-a", pipeA));
        UNIT_ASSERT_VALUES_EQUAL(S_OK, addClient("client-a", pipeB));

        UNIT_ASSERT_VALUES_EQUAL(
            E_BS_MOUNT_CONFLICT,
            addClient("client-b", pipeB));
        UNIT_ASSERT_VALUES_EQUAL(S_ALREADY, removeClient("client-b", pipeB));

        UNIT_ASSERT_VALUES_EQUAL(S_OK, removeClient("client-a", pipeA));
        UNIT_ASSERT_VALUES_EQUAL(
            E_BS_MOUNT_CONFLICT,
            addClient("client-b", pipeA));

        UNIT_ASSERT_VALUES_EQUAL(S_OK, removeClient("client-a", pipeB));
        UNIT_ASSERT_VALUES_EQUAL(S_OK, addClient("client-b", pipeA));

        using TDisconnect = TEvTabletPipe::TEvServerDisconnected;
        TDispatchOptions options;
        options.FinalEvents.emplace_back(
            [&](IEventHandle& ev)
            {
                return ev.GetTypeRewrite() == TDisconnect::EventType &&
                       ev.Get<TDisconnect>()->ClientId == pipeA;
            });

        env.Runtime.ClosePipe(pipeA, edge, 0);
        UNIT_ASSERT(env.Runtime.DispatchEvents(options, TDuration::Seconds(1)));

        UNIT_ASSERT_VALUES_EQUAL(S_OK, addClient("client-a", pipeB));
    }

    Y_UNIT_TEST(ShouldRejectUnsupportedMountParameters)
    {
        TVector<NCompatProto::TAddClientRequest> invalid;
        constexpr std::array unsupportedAccessModes = {
            NCompatProto::VOLUME_ACCESS_READ_ONLY,
            NCompatProto::VOLUME_ACCESS_REPAIR,
            NCompatProto::VOLUME_ACCESS_USER_READ_ONLY,
            static_cast<NCompatProto::EVolumeAccessMode>(42),
        };

        for (const auto accessMode: unsupportedAccessModes) {
            invalid.emplace_back().SetVolumeAccessMode(accessMode);
        }

        invalid.emplace_back().SetVolumeMountMode(
            static_cast<NCompatProto::EVolumeMountMode>(42));
        invalid.emplace_back().SetMountSeqNumber(1);
        invalid.emplace_back().SetFillSeqNumber(1);
        invalid.emplace_back().SetFillGeneration(1);
        invalid.emplace_back().SetMountFlags(1);
        invalid.emplace_back().SetThrottlingDisabled(true);

        TVolumeTestEnv env;
        env.ConfigureVolume();

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto registeredPipe = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());
        const auto rejectedPipe = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        constexpr std::array clientStates = {false, true};
        const std::array pipesToCheck = {rejectedPipe, registeredPipe};

        for (const auto& record: invalid) {
            for (const bool hasClient: clientStates) {
                if (hasClient) {
                    auto request =
                        std::make_unique<TNbs1Volume::TEvAddClientRequest>();
                    request->Record.SetDiskId("test-volume");
                    request->Record.MutableHeaders()->SetClientId("client");

                    const auto response =
                        SendVolumeRequest<TNbs1Volume::TEvAddClientResponse>(
                            env,
                            edge,
                            registeredPipe,
                            std::move(request));

                    UNIT_ASSERT_VALUES_EQUAL(
                        S_OK,
                        response.GetError().GetCode());
                }

                auto request =
                    std::make_unique<TNbs1Volume::TEvAddClientRequest>();
                request->Record = record;
                request->Record.SetDiskId("test-volume");
                request->Record.MutableHeaders()->SetClientId("client");

                const auto response =
                    SendVolumeRequest<TNbs1Volume::TEvAddClientResponse>(
                        env,
                        edge,
                        rejectedPipe,
                        std::move(request));

                UNIT_ASSERT_VALUES_EQUAL(
                    E_NOT_IMPLEMENTED,
                    response.GetError().GetCode());

                for (const auto& pipe: pipesToCheck) {
                    auto remove =
                        std::make_unique<TNbs1Volume::TEvRemoveClientRequest>();
                    remove->Record.SetDiskId("test-volume");
                    remove->Record.MutableHeaders()->SetClientId("client");

                    const auto removed =
                        SendVolumeRequest<TNbs1Volume::TEvRemoveClientResponse>(
                            env,
                            edge,
                            pipe,
                            std::move(remove));

                    UNIT_ASSERT_VALUES_EQUAL(
                        hasClient && pipe == registeredPipe ? S_OK : S_ALREADY,
                        removed.GetError().GetCode());
                }
            }
        }
    }

    Y_UNIT_TEST(ShouldAcceptSupportedMountModes)
    {
        TVolumeTestEnv env;
        env.ConfigureVolume();

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto pipe = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        constexpr std::array mountModes = {
            NCompatProto::VOLUME_MOUNT_LOCAL,
            NCompatProto::VOLUME_MOUNT_REMOTE,
        };

        for (const auto mountMode: mountModes) {
            auto request = std::make_unique<TNbs1Volume::TEvAddClientRequest>();
            request->Record.SetDiskId("test-volume");
            request->Record.MutableHeaders()->SetClientId("client");
            request->Record.SetVolumeAccessMode(
                NCompatProto::VOLUME_ACCESS_READ_WRITE);
            request->Record.SetVolumeMountMode(mountMode);

            const auto response =
                SendVolumeRequest<TNbs1Volume::TEvAddClientResponse>(
                    env,
                    edge,
                    pipe,
                    std::move(request));

            UNIT_ASSERT_VALUES_EQUAL(S_OK, response.GetError().GetCode());
        }
    }

    Y_UNIT_TEST(ShouldRejectMissingClientAndWrongDisk)
    {
        TVolumeTestEnv env;
        env.ConfigureVolume();

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto pipe = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        auto request = std::make_unique<TNbs1Volume::TEvAddClientRequest>();
        request->Record.SetDiskId("test-volume");

        const auto missing =
            SendVolumeRequest<TNbs1Volume::TEvAddClientResponse>(
                env,
                edge,
                pipe,
                std::move(request));

        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, missing.GetError().GetCode());

        auto ready = std::make_unique<TNbs1Volume::TEvWaitReadyRequest>();
        ready->Record.SetDiskId("other-volume");

        const auto wrong = SendVolumeRequest<TNbs1Volume::TEvWaitReadyResponse>(
            env,
            edge,
            pipe,
            std::move(ready));

        UNIT_ASSERT_VALUES_EQUAL(E_NOT_FOUND, wrong.GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldExplicitlyRejectUnimplementedTabletIo)
    {
        TVolumeTestEnv env;

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto pipe = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        const auto read =
            SendVolumeRequest<TNbs1Service::TEvReadBlocksResponse>(
                env,
                edge,
                pipe,
                std::make_unique<TNbs1Service::TEvReadBlocksRequest>());
        const auto write =
            SendVolumeRequest<TNbs1Service::TEvWriteBlocksResponse>(
                env,
                edge,
                pipe,
                std::make_unique<TNbs1Service::TEvWriteBlocksRequest>());
        const auto zero =
            SendVolumeRequest<TNbs1Service::TEvZeroBlocksResponse>(
                env,
                edge,
                pipe,
                std::make_unique<TNbs1Service::TEvZeroBlocksRequest>());

        UNIT_ASSERT_VALUES_EQUAL(E_NOT_IMPLEMENTED, read.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(E_NOT_IMPLEMENTED, write.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(E_NOT_IMPLEMENTED, zero.GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldForwardUpdateVolumeConfigToPartition)
    {
        TVolumeTestEnv env;

        const TActorId edge = env.SendUpdate(1);
        const auto response = env.GrabResponse(edge);

        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(response.GetStatus()),
            static_cast<int>(NKikimrBlockStore::OK));
        UNIT_ASSERT_VALUES_EQUAL(response.GetTxId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            response.GetOrigin(),
            TVolumeTestEnv::VolumeTabletId);
        UNIT_ASSERT_VALUES_EQUAL(env.Deliveries, 1);
    }

    Y_UNIT_TEST(ShouldResendUpdateVolumeConfigWhenPartitionPipeIsDestroyed)
    {
        TVolumeTestEnv env;
        env.DropDeliveries = 1;

        const TActorId edge = env.SendUpdate(1);
        env.WaitForDeliveries(1);

        env.RebootPartition();

        const auto response = env.GrabResponse(edge);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(response.GetStatus()),
            static_cast<int>(NKikimrBlockStore::OK));
        UNIT_ASSERT_VALUES_EQUAL(response.GetTxId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            response.GetOrigin(),
            TVolumeTestEnv::VolumeTabletId);
        UNIT_ASSERT_VALUES_EQUAL(env.Deliveries, 2);
    }

    Y_UNIT_TEST(ShouldResendUpdateVolumeConfigWhenPartitionPipeConnectFails)
    {
        TVolumeTestEnv env;
        env.DropDeliveries = 1;
        env.FailNextPartitionConnect = true;

        const TActorId edge = env.SendUpdate(1);
        const auto response = env.GrabResponse(edge);

        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(response.GetStatus()),
            static_cast<int>(NKikimrBlockStore::OK));
        UNIT_ASSERT_VALUES_EQUAL(response.GetTxId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            response.GetOrigin(),
            TVolumeTestEnv::VolumeTabletId);
        UNIT_ASSERT_VALUES_EQUAL(env.Deliveries, 2);
    }

    Y_UNIT_TEST(ShouldNotResendAfterPipeIsClosed)
    {
        TVolumeTestEnv env;

        const TActorId first = env.SendUpdate(1);
        const auto firstResponse = env.GrabResponse(first);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(firstResponse.GetStatus()),
            static_cast<int>(NKikimrBlockStore::OK));
        UNIT_ASSERT_VALUES_EQUAL(env.Deliveries, 1);

        env.RebootPartition();
        env.DispatchFor(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(env.Deliveries, 1);

        const TActorId second = env.SendUpdate(2);
        const auto secondResponse = env.GrabResponse(second);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(secondResponse.GetStatus()),
            static_cast<int>(NKikimrBlockStore::OK));
        UNIT_ASSERT_VALUES_EQUAL(secondResponse.GetTxId(), 2);
        UNIT_ASSERT_VALUES_EQUAL(
            secondResponse.GetOrigin(),
            TVolumeTestEnv::VolumeTabletId);
        UNIT_ASSERT_VALUES_EQUAL(env.Deliveries, 2);
    }

    Y_UNIT_TEST(ShouldReplyToLatestSenderOnRepeatedTxId)
    {
        TVolumeTestEnv env;
        env.DropDeliveries = 1;

        const TActorId firstSender = env.SendUpdate(1);
        env.WaitForDeliveries(1);

        const TActorId latestSender = env.SendUpdate(1);
        env.RebootPartition();

        const auto response = env.GrabResponse(latestSender);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(response.GetStatus()),
            static_cast<int>(NKikimrBlockStore::OK));
        UNIT_ASSERT_VALUES_EQUAL(response.GetTxId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            response.GetOrigin(),
            TVolumeTestEnv::VolumeTabletId);

        auto firstResponse =
            env.Runtime
                .GrabEdgeEvent<TEvBlockStore::TEvUpdateVolumeConfigResponse>(
                    firstSender,
                    TDuration::Seconds(1));
        UNIT_ASSERT(!firstResponse);
        UNIT_ASSERT_VALUES_EQUAL(env.Deliveries, 2);
    }

    Y_UNIT_TEST(ShouldResendAllPendingEventsWhenPartitionPipeFails)
    {
        TVolumeTestEnv env;
        env.DropDeliveries = 1;

        const TActorId firstSender = env.SendUpdate(1);
        env.WaitForDeliveries(1);

        const TActorId secondSender = env.SendUpdate(2);
        const auto secondResponse = env.GrabResponse(secondSender);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(secondResponse.GetStatus()),
            static_cast<int>(NKikimrBlockStore::OK));
        UNIT_ASSERT_VALUES_EQUAL(secondResponse.GetTxId(), 2);
        UNIT_ASSERT_VALUES_EQUAL(
            secondResponse.GetOrigin(),
            TVolumeTestEnv::VolumeTabletId);

        env.RebootPartition();

        const auto firstResponse = env.GrabResponse(firstSender);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(firstResponse.GetStatus()),
            static_cast<int>(NKikimrBlockStore::OK));
        UNIT_ASSERT_VALUES_EQUAL(firstResponse.GetTxId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            firstResponse.GetOrigin(),
            TVolumeTestEnv::VolumeTabletId);
        UNIT_ASSERT_VALUES_EQUAL(env.Deliveries, 3);
    }
}

}   // namespace NYdb::NBS::NStorage
