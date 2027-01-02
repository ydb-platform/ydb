#include "service.h"

#include "public.h"

#include <ydb/core/nbs/cloud/blockstore/libs/icv2/data/counters.h>
#include <ydb/core/nbs/cloud/blockstore/libs/icv2/data/protocol.h>
#include <ydb/core/nbs/cloud/blockstore/libs/icv2/data/target.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/task_queue.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/thread_pool.h>
#include <ydb/core/nbs/cloud/storage/core/libs/diagnostics/logging.h>
#include <ydb/core/nbs/cloud/storage/core/libs/icv2/handshake/handshake.h>
#include <ydb/core/nbs/cloud/storage/core/libs/icv2/request_channel/request_channel.h>
#include <ydb/core/nbs/cloud/storage/core/libs/icv2/tcp/listener.h>
#include <ydb/core/nbs/cloud/storage/core/libs/icv2/transport/transport.h>

#include <ydb/library/actors/interconnect/interconnect_common.h>
#include <ydb/library/actors/interconnect/interconnect_uring_engine.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/generic/hash.h>
#include <util/generic/vector.h>
#include <util/network/address.h>
#include <util/system/guard.h>
#include <util/system/mutex.h>

#include <arpa/inet.h>

#include <memory>

namespace NYdb::NBS::NBlockStore::NIcV2 {

using NYdb::NBS::NIcV2::CreateHandshakeProvider;
using NYdb::NBS::NIcV2::CreateListener;
using NYdb::NBS::NIcV2::CreateRequestChannel;
using NYdb::NBS::NIcV2::CreateTransport;
using NYdb::NBS::NIcV2::CreateTransportMetricsStub;
using NYdb::NBS::NIcV2::IHandshakeProviderPtr;
using NYdb::NBS::NIcV2::IListenerHandler;
using NYdb::NBS::NIcV2::IListenerPtr;
using NYdb::NBS::NIcV2::IRequestChannelPtr;
using NYdb::NBS::NIcV2::TAcceptHandshakeFuture;
using NYdb::NBS::NIcV2::TAcceptHandshakeResult;
using NYdb::NBS::NIcV2::THandshakeConfig;
using NYdb::NBS::NIcV2::THandshakeIncomplete;
using NYdb::NBS::NIcV2::THandshakeReady;
using NYdb::NBS::NIcV2::TSocketPtr;

namespace {

////////////////////////////////////////////////////////////////////////////////

enum class EServicePhase
{
    Created,
    Running,
    Stopping,
    Stopped,
};

struct TServiceCounters
{
    NMonitoring::TDynamicCounters::TCounterPtr Listening;
    NMonitoring::TDynamicCounters::TCounterPtr ListenerErrors;
    NMonitoring::TDynamicCounters::TCounterPtr AcceptedConnections;
    NMonitoring::TDynamicCounters::TCounterPtr RejectedConnections;
    NMonitoring::TDynamicCounters::TCounterPtr PendingHandshakes;
    NMonitoring::TDynamicCounters::TCounterPtr ChannelSetupErrors;
    NMonitoring::TDynamicCounters::TCounterPtr ActiveConnections;
};

TServiceCounters MakeServiceCounters(
    const NMonitoring::TDynamicCountersPtr& counters)
{
    return {
        .Listening = counters->GetCounter("Listening", false),
        .ListenerErrors = counters->GetCounter("ListenerErrors", true),
        .AcceptedConnections =
            counters->GetCounter("AcceptedConnections", true),
        .RejectedConnections =
            counters->GetCounter("RejectedConnections", true),
        .PendingHandshakes = counters->GetCounter("PendingHandshakes", false),
        .ChannelSetupErrors = counters->GetCounter("ChannelSetupErrors", true),
        .ActiveConnections = counters->GetCounter("ActiveConnections", false),
    };
}

struct TServiceState: public std::enable_shared_from_this<TServiceState>
{
    const TNbsIcv2Config Config;
    const ITimerPtr Timer;
    const ISchedulerPtr Scheduler;
    TLog Log;
    const ITaskQueuePtr Completions;
    const ITaskQueuePtr DataExecutor;
    IDataTargetPtr DataTarget;
    TServiceCounters Stats;
    IHandshakeProviderPtr Handshake;
    NYdb::NBS::NIcV2::ITransportPtr Transport;

    TMutex Mutex;
    EServicePhase Phase = EServicePhase::Created;
    NProto::TError ListenerError;
    size_t ConnectionCount = 0;
    ui64 NextConnectionId = 1;
    THashMap<ui64, IRequestChannelPtr> Channels;

    TServiceState(
        TNbsIcv2Config config,
        ITimerPtr timer,
        ISchedulerPtr scheduler,
        TLog log,
        TServiceCounters stats)
        : Config(std::move(config))
        , Timer(std::move(timer))
        , Scheduler(std::move(scheduler))
        , Log(std::move(log))
        , Completions(CreateTaskQueueStub())
        , DataExecutor(
              Config.GetIncomingRequestThreads()
                  ? CreateThreadPool(
                        "ICV2Data",
                        Config.GetIncomingRequestThreads(),
                        Config.GetWorkerSpinTimeout())
                  : CreateThreadPool("ICV2Close", 1))
        , Stats(std::move(stats))
    {}

    void RequestStop()
    {
        TGuard<TMutex> guard(Mutex);
        if (Phase == EServicePhase::Stopped) {
            return;
        }
        Phase = EServicePhase::Stopping;
        if (Stats.Listening) {
            *Stats.Listening = 0;
        }
        if (DataTarget) {
            DataTarget->RequestStop();
        }
        if (Handshake) {
            Handshake->RequestStop();
        }
        if (Transport) {
            Transport->RequestStop();
        }
    }

    void OnListenerError(const NProto::TError& error)
    {
        {
            TGuard<TMutex> guard(Mutex);
            if (Phase >= EServicePhase::Stopping) {
                return;
            }
            ListenerError = error;
            if (Stats.Listening) {
                *Stats.Listening = 0;
            }
            if (Stats.ListenerErrors) {
                ++*Stats.ListenerErrors;
            }
        }
        STORAGE_ERROR("IC V2 listener stopped: " << FormatError(error));
    }

    void Accept(TSocketPtr socket)
    {
        {
            TGuard<TMutex> guard(Mutex);
            if (Phase >= EServicePhase::Stopping) {
                return;
            }
            const ui64 socketLimit = ui64(Config.GetMaxIncomingConnections()) *
                                     (Config.GetEnableXdc() ? 2 : 1);
            if (ConnectionCount >= socketLimit) {
                if (Stats.RejectedConnections) {
                    ++*Stats.RejectedConnections;
                }
                return;
            }
            ++ConnectionCount;
        }
        if (Stats.AcceptedConnections) {
            ++*Stats.AcceptedConnections;
        }
        if (Stats.PendingHandshakes) {
            ++*Stats.PendingHandshakes;
        }
        auto future =
            Handshake->Accept(std::move(socket), Config.GetHandshakeTimeout());
        future.Subscribe(
            [weak = weak_from_this()](const TAcceptHandshakeFuture& future)
            {
                if (auto state = weak.lock()) {
                    state->OnHello(future.GetValue());
                }
            });
    }

    void OnHello(const TAcceptHandshakeResult& result)
    {
        if (Stats.PendingHandshakes) {
            --*Stats.PendingHandshakes;
        }
        {
            TGuard<TMutex> guard(Mutex);
            if (Phase >= EServicePhase::Stopping ||
                HasError(result.GetError()) ||
                std::holds_alternative<THandshakeIncomplete>(
                    result.GetResult()))
            {
                --ConnectionCount;
                if (Phase >= EServicePhase::Stopping) {
                    return;
                }
            }
        }
        if (HasError(result.GetError())) {
            STORAGE_ERROR(
                "IC V2 handshake failed: " << FormatError(result.GetError()));
            return;
        }
        if (std::holds_alternative<THandshakeIncomplete>(result.GetResult())) {
            return;
        }

        auto [channel, error] =
            MakeChannel(std::get<THandshakeReady>(result.GetResult()), false);
        if (HasError(error)) {
            {
                TGuard<TMutex> guard(Mutex);
                --ConnectionCount;
            }
            if (Stats.ChannelSetupErrors) {
                ++*Stats.ChannelSetupErrors;
            }
            STORAGE_ERROR(
                "IC V2 channel creation failed: " << FormatError(error));
            return;
        }
        ui64 id = 0;
        {
            TGuard<TMutex> guard(Mutex);
            if (Phase < EServicePhase::Stopping &&
                Channels.size() < Config.GetMaxIncomingConnections())
            {
                Y_ABORT_UNLESS(
                    NextConnectionId,
                    "IC V2 connection IDs exhausted");
                id = NextConnectionId++;
                Channels.emplace(id, channel);
                if (Stats.ActiveConnections) {
                    ++*Stats.ActiveConnections;
                }
            } else {
                --ConnectionCount;
                if (Phase < EServicePhase::Stopping &&
                    Stats.RejectedConnections)
                {
                    ++*Stats.RejectedConnections;
                }
            }
        }
        if (!id) {
            channel->Close({});
            return;
        }
        channel->WhenClosed().Subscribe(
            [weak = weak_from_this(), id](const auto&)
            {
                if (auto state = weak.lock()) {
                    {
                        TGuard<TMutex> guard(state->Mutex);
                        state->Channels.erase(id);
                        if (state->Stats.ActiveConnections) {
                            --*state->Stats.ActiveConnections;
                        }
                        --state->ConnectionCount;
                    }
                    auto& Log = state->Log;
                    STORAGE_INFO("IC V2 connection closed: id=" << id);
                }
            });
        if (channel->Activate()) {
            STORAGE_INFO("IC V2 connection accepted: id=" << id);
        } else if (Stats.ChannelSetupErrors) {
            ++*Stats.ChannelSetupErrors;
        }
    }

    TResultOrError<IRequestChannelPtr> MakeChannel(
        const THandshakeReady& connection,
        bool sendPings)
    {
        return CreateRequestChannel(
            Transport,
            connection.Socket,
            connection.XdcSocket,
            {
                .EventTypes = {DataEventTypes.begin(), DataEventTypes.end()},
                .SendPings = sendPings,
                .MaxPendingRequests = Config.GetMaxIncomingInflightRequests(),
            },
            Timer,
            Scheduler,
            Completions,
            DataTarget);
    }
};

////////////////////////////////////////////////////////////////////////////////

class TListenerHandler final: public IListenerHandler
{
    const std::weak_ptr<TServiceState> State;

public:
    explicit TListenerHandler(std::weak_ptr<TServiceState> state)
        : State(std::move(state))
    {}

    void OnSocketAccepted(TSocketPtr socket) override
    {
        if (auto state = State.lock()) {
            state->Accept(std::move(socket));
        }
    }

    void OnError(const NProto::TError& error) override
    {
        if (auto state = State.lock()) {
            state->OnListenerError(error);
        }
    }
};

class TService final: public IService
{
    const std::shared_ptr<TServiceState> State;
    const IListenerPtr Listener;
    TMutex LifecycleMutex;

public:
    TService(std::shared_ptr<TServiceState> state, IListenerPtr listener)
        : State(std::move(state))
        , Listener(std::move(listener))
    {}

    ~TService() override
    {
        Stop();
    }

    const NInterconnect::TAddress& GetAddress() const override
    {
        return Listener->GetAddress();
    }

    NProto::TError GetError() const override
    {
        TGuard<TMutex> guard(State->Mutex);
        return State->ListenerError;
    }

    void Start() override
    {
        TGuard<TMutex> lifecycle(LifecycleMutex);
        {
            TGuard<TMutex> guard(State->Mutex);
            Y_ABORT_UNLESS(State->Phase == EServicePhase::Created);
        }

        State->Completions->Start();
        State->DataExecutor->Start();
        State->Handshake->Start();
        if (State->Stats.Listening) {
            *State->Stats.Listening = 1;
        }
        Listener->Start();
        {
            TGuard<TMutex> guard(State->Mutex);
            if (State->Phase == EServicePhase::Created) {
                State->Phase = EServicePhase::Running;
            }
        }
        auto& Log = State->Log;
        STORAGE_INFO("IC V2 listening: address=" << GetAddress().ToString());
    }

    void RequestStop() override
    {
        State->RequestStop();
        Listener->RequestStop();
    }

    void Stop() override
    {
        TGuard<TMutex> lifecycle(LifecycleMutex);
        {
            TGuard<TMutex> guard(State->Mutex);
            if (State->Phase == EServicePhase::Stopped) {
                return;
            }
        }
        RequestStop();
        Listener->Stop();
        State->Handshake->Stop();
        TVector<IRequestChannelPtr> channels;
        {
            TGuard<TMutex> guard(State->Mutex);
            channels.reserve(State->Channels.size());
            for (const auto& [id, channel]: State->Channels) {
                channels.push_back(channel);
            }
        }
        for (const auto& channel: channels) {
            channel->Close({});
        }
        State->Transport->Stop();
        for (const auto& channel: channels) {
            channel->WhenClosed().Wait();
        }
        State->DataTarget->Stop();
        State->DataExecutor->Stop();
        State->Completions->Stop();
        TGuard<TMutex> guard(State->Mutex);
        State->Phase = EServicePhase::Stopped;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TResultOrError<IServicePtr> CreateService(
    TNbsIcv2Config config,
    NNbs1CompatApi::NBlockStore::IBlockStorePtr dataService,
    ITimerPtr timer,
    ISchedulerPtr scheduler,
    ILoggingServicePtr logging,
    NMonitoring::TDynamicCountersPtr counters)
{
    if (!dataService || !timer || !scheduler || !logging) {
        return MakeError(
            E_ARGUMENT,
            "IC V2 service requires data service, timer, scheduler and "
            "logging");
    }
    if (!counters) {
        counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
    }
    if (!config.GetEnabled() || !config.GetPort() || config.GetPort() > 65535 ||
        !config.GetHandshakeTimeout() || !config.GetMaxIncomingConnections() ||
        !config.GetMaxIncomingInflightRequests() ||
        !config.GetMaxIncomingInflightBytes() ||
        !config.GetMaxTotalOutputQueueBytes() || !config.GetNetworkIoThreads())
    {
        return MakeError(E_ARGUMENT, "invalid IC V2 service configuration");
    }

    NInterconnect::TAddress address;
    in_addr ipv4;
    in6_addr ipv6;
    const auto listenAddress = config.GetListenAddress();
    if (inet_pton(AF_INET, listenAddress.c_str(), &ipv4) == 1) {
        address = NInterconnect::TAddress(ipv4, config.GetPort());
    } else if (inet_pton(AF_INET6, listenAddress.c_str(), &ipv6) == 1) {
        address = NInterconnect::TAddress(ipv6, config.GetPort());
    } else {
        return MakeError(
            E_ARGUMENT,
            "IC V2 listen address must be a numeric IPv4 or IPv6 address");
    }

    THandshakeConfig helloConfig{config.GetEnableXdc()};
    auto [hello, helloError] = CreateHandshakeProvider(helloConfig);
    if (HasError(helloError)) {
        return helloError;
    }

    auto state = std::make_shared<TServiceState>(
        config,
        std::move(timer),
        std::move(scheduler),
        logging->CreateLog("NBS2_ICV2"),
        MakeServiceCounters(counters));

    auto [target, targetError] = CreateDataTarget(
        std::move(dataService),
        state->DataExecutor,
        {
            .MaxInflightRequests = config.GetMaxIncomingInflightRequests(),
            .MaxInflightBytes = config.GetMaxIncomingInflightBytes(),
            .SyncExecute = config.GetIncomingRequestThreads() == 0,
        },
        MakeIncomingDataCounters(counters));
    if (HasError(targetError)) {
        return targetError;
    }
    state->DataTarget = std::move(target);
    state->Handshake = std::move(hello);

    const std::weak_ptr<TServiceState> weak = state;
    auto listenerHandler = std::make_shared<TListenerHandler>(weak);
    auto [listener, listenError] =
        CreateListener(address, std::move(listenerHandler));
    if (HasError(listenError)) {
        return listenError;
    }

    auto common = MakeIntrusive<NActors::TInterconnectProxyCommon>();
    common->MonCounters = counters;
    common->Settings.V2.Threads = config.GetNetworkIoThreads();
    common->Settings.V2.ChecksumEvents = config.GetChecksumEvents();
    common->Settings.V2.EnableSQPOLL = false;
    // Kernel 5.4 cannot register a 4096-entry fixed-file table under a small
    // fd limit, and it has neither provided buffers nor buf_ring.
    common->Settings.V2.EnableFixedFiles = false;
    common->Settings.V2.EnableProvidedBuffers = false;
    state->Transport = CreateTransport(
        NActors::CreateUringEngine(std::move(common)),
        config.GetMaxTotalOutputQueueBytes(),
        {},
        CreateTransportMetricsStub());
    if (!state->Transport) {
        return MakeError(E_NOT_IMPLEMENTED, "IC V2 engine is unavailable");
    }
    return IServicePtr(
        std::make_shared<TService>(std::move(state), std::move(listener)));
}

}   // namespace NYdb::NBS::NBlockStore::NIcV2
