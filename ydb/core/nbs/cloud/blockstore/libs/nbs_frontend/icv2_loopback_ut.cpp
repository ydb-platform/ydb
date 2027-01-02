#include "blockstore_facade.h"
#include "frontend_test.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/icv2/data/counters.h>
#include <ydb/core/nbs/cloud/blockstore/libs/icv2/data/endpoint.h>
#include <ydb/core/nbs/cloud/blockstore/libs/icv2/data/protocol.h>
#include <ydb/core/nbs/cloud/blockstore/libs/icv2/service/config.h>
#include <ydb/core/nbs/cloud/blockstore/libs/icv2/service/service.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/context.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/storage_test.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/error.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/guarded_sglist.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/scheduler.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/sglist.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/thread_pool.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/timer.h>
#include <ydb/core/nbs/cloud/storage/core/libs/diagnostics/logging.h>
#include <ydb/core/nbs/cloud/storage/core/libs/icv2/handshake/handshake.h>
#include <ydb/core/nbs/cloud/storage/core/libs/icv2/request_channel/request_channel.h>
#include <ydb/core/nbs/cloud/storage/core/libs/icv2/tcp/connector.h>
#include <ydb/core/nbs/cloud/storage/core/libs/icv2/transport/transport.h>

#include <ydb/core/protos/blockstore_config.pb.h>

#include <ydb/library/actors/interconnect/interconnect_common.h>
#include <ydb/library/actors/interconnect/interconnect_uring_engine.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/hash.h>
#include <util/generic/maybe.h>
#include <util/generic/size_literals.h>
#include <util/network/socket.h>

#include <arpa/inet.h>

#include <thread>

namespace NYdb::NBS::NBlockStore {

namespace {

using namespace NTests;
using namespace NIcV2;
namespace NCompatProto = NNbs1CompatApi::NBlockStore::NProto;

ui32 PickFreePort()
{
    SOCKET sock = socket(AF_INET6, SOCK_STREAM, 0);
    UNIT_ASSERT(sock != INVALID_SOCKET);
    sockaddr_in6 addr{};
    addr.sin6_family = AF_INET6;
    addr.sin6_addr = in6addr_any;
    UNIT_ASSERT_VALUES_EQUAL(
        bind(sock, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)),
        0);
    socklen_t size = sizeof(addr);
    UNIT_ASSERT_VALUES_EQUAL(
        getsockname(sock, reinterpret_cast<sockaddr*>(&addr), &size),
        0);
    const ui32 port = ntohs(addr.sin6_port);
    close(sock);
    UNIT_ASSERT(port);
    return port;
}

class TRejectIncoming final: public NYdb::NBS::NIcV2::IRequestChannelHandler
{
public:
    void HandleRequest(NYdb::NBS::NIcV2::IIncomingRequestPtr request) override
    {
        request->CloseChannel();
    }
};

class TChannelRequestSender final: public IDataRequestSender
{
    const NYdb::NBS::NIcV2::IRequestChannelPtr Channel;

public:
    explicit TChannelRequestSender(NYdb::NBS::NIcV2::IRequestChannelPtr channel)
        : Channel(std::move(channel))
    {}

    TDataResponseFuture Request(
        std::unique_ptr<NActors::IEventBase> event,
        TDuration timeout) override
    {
        auto promise = NThreading::NewPromise<TDataResponseResult>();
        auto future = promise.GetFuture();
        Channel->Request(std::move(event), timeout)
            .Subscribe(
                [promise = std::move(promise),
                 source = std::weak_ptr<NYdb::NBS::NIcV2::IRequestChannel>(
                     Channel)](auto resultFuture) mutable
                {
                    auto result = resultFuture.ExtractValue();
                    if (HasError(result.GetError())) {
                        promise.SetValue(result.GetError());
                        return;
                    }
                    promise.SetValue(TDataResponse{
                        .Event = result.ExtractResult(),
                        .SourceChannel = std::move(source),
                    });
                });
        return future;
    }

    NThreading::TFuture<void> Close() override
    {
        Channel->Close({});
        return Channel->WhenClosed().Apply([](const auto&) {});
    }
};

class TLoopbackClient
{
public:
    TLoopbackClient(
        const NInterconnect::TAddress& address,
        bool enableXdc,
        ITimerPtr timer,
        ISchedulerPtr scheduler,
        ITaskQueuePtr completions,
        bool requireSuccess = true)
        : Timer(std::move(timer))
        , Scheduler(std::move(scheduler))
        , Completions(std::move(completions))
    {
        auto [createdConnector, connectorError] =
            NYdb::NBS::NIcV2::CreateConnector();
        UNIT_ASSERT_C(!HasError(connectorError), FormatError(connectorError));
        Connector = std::move(createdConnector);
        Connector->Start();

        auto socketResult =
            Connector->Connect(address, TDuration::Seconds(10)).GetValueSync();
        if (HasError(socketResult.GetError())) {
            UNIT_ASSERT_C(
                !requireSuccess,
                FormatError(socketResult.GetError()));
            Failed = true;
            return;
        }

        auto [hello, helloError] = NYdb::NBS::NIcV2::CreateHandshakeProvider(
            NYdb::NBS::NIcV2::THandshakeConfig{enableXdc});
        UNIT_ASSERT_C(!HasError(helloError), FormatError(helloError));
        Handshake = std::move(hello);
        Handshake->Start();
        auto handshake =
            Handshake
                ->Connect(socketResult.ExtractResult(), TDuration::Seconds(10))
                .GetValueSync();
        if (HasError(handshake.GetError())) {
            UNIT_ASSERT_C(!requireSuccess, FormatError(handshake.GetError()));
            Failed = true;
            return;
        }

        auto common = MakeIntrusive<NActors::TInterconnectProxyCommon>();
        common->MonCounters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        common->Settings.V2.Threads = 1;
        common->Settings.V2.EnableSQPOLL = false;
        common->Settings.V2.EnableFixedFiles = false;
        common->Settings.V2.EnableProvidedBuffers = false;
        Transport = NYdb::NBS::NIcV2::CreateTransport(
            NActors::CreateUringEngine(std::move(common)),
            64_MB,
            {},
            NYdb::NBS::NIcV2::CreateTransportMetricsStub());
        UNIT_ASSERT(Transport);

        NYdb::NBS::NIcV2::TRequestChannelConfig channelConfig;
        channelConfig.EventTypes.assign(
            DataEventTypes.begin(),
            DataEventTypes.end());
        auto [channel, channelError] = NYdb::NBS::NIcV2::CreateRequestChannel(
            Transport,
            handshake.GetResult().Socket,
            handshake.GetResult().XdcSocket,
            channelConfig,
            Timer,
            Scheduler,
            Completions,
            std::make_shared<TRejectIncoming>());
        if (HasError(channelError)) {
            UNIT_ASSERT_C(!requireSuccess, FormatError(channelError));
            Failed = true;
            return;
        }
        Channel = std::move(channel);
        Endpoint = CreateDataEndpoint(
            std::make_shared<TChannelRequestSender>(Channel),
            {},
            CreateDataCountersStub());
        if (!Channel->Activate()) {
            UNIT_ASSERT(!requireSuccess);
            Failed = true;
            return;
        }
        Endpoint->Start();
    }

    ~TLoopbackClient()
    {
        Stop();
    }

    void Stop()
    {
        if (Endpoint) {
            Endpoint->RequestStop().Wait();
            Endpoint->Stop();
            Endpoint.reset();
        }
        if (Channel) {
            Channel->Close({});
            Channel->WhenClosed().Wait();
            Channel.reset();
        }
        if (Transport) {
            Transport->Stop();
            Transport.reset();
        }
        if (Handshake) {
            Handshake->Stop();
            Handshake.reset();
        }
        if (Connector) {
            Connector->Stop();
            Connector.reset();
        }
    }

    IDataEndpointPtr Endpoint;
    bool Failed = false;

private:
    ITimerPtr Timer;
    ISchedulerPtr Scheduler;
    ITaskQueuePtr Completions;
    NYdb::NBS::NIcV2::IConnectorPtr Connector;
    NYdb::NBS::NIcV2::IHandshakeProviderPtr Handshake;
    NYdb::NBS::NIcV2::ITransportPtr Transport;
    NYdb::NBS::NIcV2::IRequestChannelPtr Channel;
};

class TFacadeLoopback
{
public:
    explicit TFacadeLoopback(
        bool enableXdc = false,
        ui32 maxIncomingConnections = 128)
    {
        Storage->WriteBlocksLocalHandler =
            [this](TCallContextPtr context, auto request)
        {
            Y_UNUSED(context);
            const auto guard = request->Sglist.Acquire();
            UNIT_ASSERT(guard);
            const auto& range = request->Headers.Range;
            TString data(range.Size() * DefaultBlockSize, '\0');
            UNIT_ASSERT_VALUES_EQUAL(
                SgListCopy(
                    guard.Get(),
                    TBlockDataRef(data.data(), data.size())),
                data.size());
            for (ui64 i = 0; i != range.Size(); ++i) {
                Blocks[range.Start + i] =
                    data.substr(i * DefaultBlockSize, DefaultBlockSize);
            }
            return NThreading::MakeFuture<TWriteBlocksLocalResponse>();
        };
        Storage->ReadBlocksLocalHandler =
            [this](TCallContextPtr context, auto request)
        {
            Y_UNUSED(context);
            if (ReadGate) {
                ReadStarted.SetValue();
                ReadGate->Wait();
            }
            const auto guard = request->Sglist.Acquire();
            UNIT_ASSERT(guard);
            const auto& range = request->Headers.Range;
            TString data(range.Size() * DefaultBlockSize, '\0');
            for (ui64 i = 0; i != range.Size(); ++i) {
                if (const auto it = Blocks.find(range.Start + i);
                    it != Blocks.end())
                {
                    data.replace(
                        i * DefaultBlockSize,
                        DefaultBlockSize,
                        it->second);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(
                SgListCopy(
                    TBlockDataRef(data.data(), data.size()),
                    guard.Get()),
                data.size());
            return NThreading::MakeFuture<TReadBlocksLocalResponse>();
        };

        const auto volume = MakeTestVolumeConfig();
        UNIT_ASSERT(!HasError(FrontendEnv.RegisterVolume(
            volume,
            Storage,
            MakeTestIoConfig(volume))));
        FrontendEnv.Facade->Start();

        auto mount = std::make_shared<NCompatProto::TMountVolumeRequest>();
        mount->SetDiskId(TestDiskId);
        mount->MutableHeaders()->SetClientId(TestClientId);
        const auto mounted =
            FrontendEnv.Facade->MountVolume(Context, mount).GetValueSync();
        UNIT_ASSERT(!HasError(mounted));
        SessionId = mounted.GetSessionId();

        Timer = CreateWallClockTimer();
        Scheduler = CreateScheduler(Timer);
        Scheduler->Start();
        Completions = CreateThreadPool("ICV2Loopback", 2);
        Completions->Start();
        Logging = CreateLoggingService("console");

        NKikimrConfig::TNbsIcv2Config proto;
        proto.SetEnabled(true);
        proto.SetListenAddress("::");
        proto.SetPort(PickFreePort());
        proto.SetEnableXdc(enableXdc);
        proto.SetMaxIncomingConnections(maxIncomingConnections);
        auto [created, error] = CreateService(
            TNbsIcv2Config(proto),
            FrontendEnv.Facade,
            Timer,
            Scheduler,
            Logging,
            {});
        UNIT_ASSERT_C(!HasError(error), FormatError(error));
        Server = std::move(created);
        Server->Start();
        UNIT_ASSERT(!HasError(Server->GetError()));
        EnableXdc = enableXdc;
    }

    ~TFacadeLoopback()
    {
        if (Server) {
            Server->Stop();
        }
        if (Completions) {
            Completions->Stop();
        }
        if (Scheduler) {
            Scheduler->Stop();
        }
        FrontendEnv.Facade->Stop();
    }

    std::unique_ptr<TLoopbackClient> Connect(bool requireSuccess = true)
    {
        return std::make_unique<TLoopbackClient>(
            Server->GetAddress(),
            EnableXdc,
            Timer,
            Scheduler,
            Completions,
            requireSuccess);
    }

    std::shared_ptr<NCompatProto::TWriteBlocksLocalRequest> WriteRequest(
        const TString& data,
        const TString& sessionId) const
    {
        auto request =
            std::make_shared<NCompatProto::TWriteBlocksLocalRequest>();
        request->SetDiskId(TestDiskId);
        request->SetSessionId(sessionId);
        request->SetStartIndex(0);
        request->SetBlockSize(DefaultBlockSize);
        request->BlocksCount = data.size() / DefaultBlockSize;
        request->MutableHeaders()->SetClientId(TestClientId);
        request->MutableHeaders()->SetRequestTimeout(5000);
        request->Sglist = TGuardedSgList(CreateSgList(data));
        return request;
    }

    std::shared_ptr<NCompatProto::TReadBlocksLocalRequest> ReadRequest(
        TString& buffer,
        const TString& sessionId) const
    {
        auto request =
            std::make_shared<NCompatProto::TReadBlocksLocalRequest>();
        request->SetDiskId(TestDiskId);
        request->SetSessionId(sessionId);
        request->SetStartIndex(0);
        request->SetBlocksCount(buffer.size() / DefaultBlockSize);
        request->SetBlockSize(DefaultBlockSize);
        request->MutableHeaders()->SetClientId(TestClientId);
        request->MutableHeaders()->SetRequestTimeout(5000);
        request->Sglist = TGuardedSgList(CreateSgList(buffer));
        return request;
    }

    TFrontendTestEnv FrontendEnv;
    std::shared_ptr<TTestStorage> Storage = std::make_shared<TTestStorage>();
    TCallContextPtr Context = MakeIntrusive<TCallContext>(ui64{7});
    TString SessionId;
    THashMap<ui64, TString> Blocks;
    TMaybe<NThreading::TFuture<void>> ReadGate;
    NThreading::TPromise<void> ReadStarted = NThreading::NewPromise<void>();
    ITimerPtr Timer;
    ISchedulerPtr Scheduler;
    ITaskQueuePtr Completions;
    ILoggingServicePtr Logging;
    IServicePtr Server;
    bool EnableXdc = false;
};

Y_UNIT_TEST_SUITE(TNbsIcv2LoopbackTest)
{
    Y_UNIT_TEST(ShouldReadAndWriteOverLoopback)
    {
        for (bool enableXdc: {false, true}) {
            TFacadeLoopback env(enableXdc);
            auto client = env.Connect();
            const TString written(DefaultBlockSize, 'w');
            UNIT_ASSERT(
                !HasError(client->Endpoint
                              ->WriteBlocksLocal(
                                  MakeIntrusive<TCallContext>(),
                                  env.WriteRequest(written, env.SessionId))
                              .GetValueSync()));
            TString read(DefaultBlockSize, '\0');
            UNIT_ASSERT(!HasError(client->Endpoint
                                      ->ReadBlocksLocal(
                                          MakeIntrusive<TCallContext>(),
                                          env.ReadRequest(read, env.SessionId))
                                      .GetValueSync()));
            UNIT_ASSERT_VALUES_EQUAL(written, read);

            auto zero = std::make_shared<NCompatProto::TZeroBlocksRequest>();
            zero->SetDiskId(TestDiskId);
            zero->SetSessionId(env.SessionId);
            zero->SetStartIndex(0);
            zero->SetBlocksCount(1);
            zero->MutableHeaders()->SetClientId(TestClientId);
            zero->MutableHeaders()->SetRequestTimeout(5000);
            UNIT_ASSERT_VALUES_EQUAL(
                client->Endpoint
                    ->ZeroBlocks(MakeIntrusive<TCallContext>(), zero)
                    .GetValueSync()
                    .GetError()
                    .GetCode(),
                E_NOT_IMPLEMENTED);
        }
    }

    Y_UNIT_TEST(ShouldRejectTheWrongSession)
    {
        TFacadeLoopback env;
        auto client = env.Connect();
        TString read(DefaultBlockSize, '\0');
        UNIT_ASSERT_VALUES_EQUAL(
            client->Endpoint
                ->ReadBlocksLocal(
                    MakeIntrusive<TCallContext>(),
                    env.ReadRequest(read, "wrong-session"))
                .GetValueSync()
                .GetError()
                .GetCode(),
            E_BS_INVALID_SESSION);
    }

    Y_UNIT_TEST(ShouldKeepTheFirstConnectionWhenTheLimitIsReached)
    {
        TFacadeLoopback env(false, 1);
        auto first = env.Connect();
        TString read(DefaultBlockSize, '\0');
        UNIT_ASSERT(!HasError(first->Endpoint
                                  ->ReadBlocksLocal(
                                      MakeIntrusive<TCallContext>(),
                                      env.ReadRequest(read, env.SessionId))
                                  .GetValueSync()));

        auto second = env.Connect(false);
        bool secondFailed = second->Failed || !second->Endpoint;
        if (!secondFailed) {
            TString extra(DefaultBlockSize, '\0');
            auto pending = second->Endpoint->ReadBlocksLocal(
                MakeIntrusive<TCallContext>(),
                env.ReadRequest(extra, env.SessionId));
            secondFailed = !pending.Wait(TDuration::Seconds(5)) ||
                           HasError(pending.GetValue().GetError());
        }
        UNIT_ASSERT(secondFailed);

        UNIT_ASSERT(!HasError(first->Endpoint
                                  ->ReadBlocksLocal(
                                      MakeIntrusive<TCallContext>(),
                                      env.ReadRequest(read, env.SessionId))
                                  .GetValueSync()));
    }

    Y_UNIT_TEST(ShouldStopWithARequestInFlight)
    {
        TFacadeLoopback env;
        auto gate = NThreading::NewPromise<void>();
        env.ReadGate = gate.GetFuture();
        auto client = env.Connect();
        TString read(DefaultBlockSize, '\0');
        auto pending = client->Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            env.ReadRequest(read, env.SessionId));
        UNIT_ASSERT(env.ReadStarted.GetFuture().Wait(TDuration::Seconds(5)));

        // Stop waits for the in-flight storage callback, which is blocked on
        // the gate. Release the gate from this thread so Stop can finish.
        std::thread stop(
            [&]
            {
                client->Stop();
                env.Server->Stop();
                env.Server.reset();
            });
        gate.SetValue();
        stop.join();
        UNIT_ASSERT(pending.Wait(TDuration::Seconds(5)));
    }
}

}   // namespace

}   // namespace NYdb::NBS::NBlockStore
