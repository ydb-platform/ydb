#include "endpoint.h"

#include "compat.h"
#include "counters.h"
#include "protocol.h"
#include "target.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/context.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/scheduler_test.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/thread_pool.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/timer_test.h>
#include <ydb/core/nbs/cloud/storage/core/libs/icv2/handshake/handshake.h>
#include <ydb/core/nbs/cloud/storage/core/libs/icv2/tcp/testlib/socket_test.h>
#include <ydb/core/nbs/cloud/storage/core/libs/icv2/transport/testlib/event_test.h>

#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/service/service_test.h>

#include <ydb/library/actors/interconnect/interconnect_common.h>
#include <ydb/library/actors/interconnect/interconnect_uring_engine.h>
#include <ydb/library/actors/interconnect/uring_context.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>
#include <util/generic/size_literals.h>
#include <util/system/mutex.h>

#include <future>
#include <thread>

namespace NYdb::NBS::NBlockStore::NIcV2 {

namespace {

using NYdb::NBS::NIcV2::CreateRequestChannel;
using NYdb::NBS::NIcV2::IIncomingRequest;
using NYdb::NBS::NIcV2::IIncomingRequestPtr;
using NYdb::NBS::NIcV2::IRequestChannel;
using NYdb::NBS::NIcV2::IRequestChannelPtr;
using NYdb::NBS::NIcV2::TRequestChannelConfig;
using NYdb::NBS::NIcV2::TResponseFuture;
using NYdb::NBS::NIcV2::TResponseResult;

using NYdb::NBS::NIcV2::CreateHandshakeProvider;
using NYdb::NBS::NIcV2::IHandshakeProviderPtr;
using NYdb::NBS::NIcV2::THandshakeConfig;
using NYdb::NBS::NIcV2::THandshakeIncomplete;
using NYdb::NBS::NIcV2::THandshakeReady;

using NYdb::NBS::NIcV2::ITransportPtr;

using NYdb::NBS::NIcV2::TSocketPtr;

using NYdb::NBS::NNbs1CompatApi::NBlockStore::TTestService;

////////////////////////////////////////////////////////////////////////////////

using NStorage::TEvService;
using namespace std::chrono_literals;
constexpr size_t BlockSize = 4_KB;
constexpr ui32 BlockCount = 8;

template <typename T>
T Wait(NThreading::TFuture<T> future)
{
    UNIT_ASSERT(future.Wait(TDuration::Seconds(10)));
    return future.ExtractValue();
}

class TManualExecutor final: public ITaskQueue
{
    TMutex Mutex;
    TVector<ITaskPtr> Tasks;

public:
    void Start() override
    {}

    void Stop() override
    {}

    void Enqueue(ITaskPtr task) override
    {
        TGuard<TMutex> guard(Mutex);
        Tasks.push_back(std::move(task));
    }

    void Run()
    {
        for (;;) {
            TVector<ITaskPtr> tasks;
            {
                TGuard<TMutex> guard(Mutex);
                tasks.swap(Tasks);
            }
            if (tasks.empty()) {
                return;
            }
            for (auto& task: tasks) {
                task->Execute();
            }
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestChannel final: IRequestChannel
{
    struct TRequest
    {
        std::unique_ptr<NActors::IEventBase> Event;
        TDuration Timeout;
        NThreading::TPromise<TResponseResult> Promise =
            NThreading::NewPromise<TResponseResult>();
        bool Completed = false;
    };

    TMutex Mutex;
    TVector<TRequest> Requests;
    TCallback BeforeRequestAdmission;
    bool Closing = false;
    NProto::TError CloseReason;
    bool FailOnClose = false;
    size_t ActiveCompletions = 0;
    NThreading::TPromise<NProto::TError> Closed =
        NThreading::NewPromise<NProto::TError>();

    bool Activate() override
    {
        return true;
    }

    TResponseFuture Request(
        std::unique_ptr<NActors::IEventBase> event,
        TDuration timeout) override
    {
        if (BeforeRequestAdmission) {
            BeforeRequestAdmission();
        }
        TGuard<TMutex> guard(Mutex);
        if (Closing) {
            return NThreading::MakeFuture<TResponseResult>(
                MakeError(E_REJECTED, "closed"));
        }
        auto& request = Requests.emplace_back(std::move(event), timeout);
        return request.Promise.GetFuture();
    }

    bool Reply(ui64 cookie, std::unique_ptr<NActors::IEventBase> event)
    {
        NThreading::TPromise<TResponseResult> promise;
        {
            TGuard<TMutex> guard(Mutex);
            if (Closing || !cookie || cookie > Requests.size()) {
                return false;
            }
            auto& request = Requests[cookie - 1];
            if (request.Completed) {
                return true;
            }
            request.Completed = true;
            promise = request.Promise;
            ++ActiveCompletions;
        }
        Y_DEFER
        {
            FinishCompletion();
        };
        auto handle = std::make_unique<NActors::IEventHandle>(
            NActors::TActorId(),
            NActors::TActorId(),
            event.release(),
            0,
            cookie);
        NYdb::NBS::NIcV2::NTests::PreserializeEvent(handle);
        promise.SetValue(TResponseResult(std::move(handle)));
        return true;
    }

    void Fail(size_t index, ui32 code)
    {
        NThreading::TPromise<TResponseResult> promise;
        {
            TGuard<TMutex> guard(Mutex);
            auto& request = Requests.at(index);
            if (request.Completed) {
                return;
            }
            request.Completed = true;
            promise = request.Promise;
            ++ActiveCompletions;
        }
        Y_DEFER
        {
            FinishCompletion();
        };
        promise.SetValue(MakeError(code, "test error"));
    }

    void Close(NProto::TError reason) override
    {
        size_t count = 0;
        {
            TGuard<TMutex> guard(Mutex);
            if (Closing) {
                return;
            }
            Closing = true;
            CloseReason = std::move(reason);
            count = Requests.size();
            ++ActiveCompletions;
        }
        for (size_t i = 0; i < count; ++i) {
            Fail(i, E_REJECTED);
        }
        FinishCompletion();
    }

    NThreading::TFuture<NProto::TError> WhenClosed() const override
    {
        return Closed.GetFuture();
    }

    std::unique_ptr<NActors::IEventHandle> Take(size_t index)
    {
        TGuard<TMutex> guard(Mutex);
        auto handle = std::make_unique<NActors::IEventHandle>(
            NActors::TActorId(),
            NActors::TActorId(),
            Requests.at(index).Event.release(),
            0,
            index + 1);
        NYdb::NBS::NIcV2::NTests::PreserializeEvent(handle);
        return handle;
    }

private:
    void FinishCompletion()
    {
        bool closed = false;
        {
            TGuard<TMutex> guard(Mutex);
            Y_DEBUG_ABORT_UNLESS(ActiveCompletions);

            --ActiveCompletions;
            closed = Closing && !ActiveCompletions;
        }
        if (closed) {
            if (FailOnClose) {
                Closed.SetException("test channel close failed");
            } else {
                Closed.SetValue(CloseReason);
            }
        }
    }
};

class TTestDataRequestSender final: public IDataRequestSender
{
    const IRequestChannelPtr Channel;
    const NThreading::TFuture<void> Closed;

public:
    explicit TTestDataRequestSender(IRequestChannelPtr channel)
        : Channel(std::move(channel))
        , Closed(Channel->WhenClosed().IgnoreResult())
    {}

    TDataResponseFuture Request(
        std::unique_ptr<NActors::IEventBase> event,
        TDuration timeout) override
    {
        const auto channel = Channel;
        return channel->Request(std::move(event), timeout)
            .Apply(
                [source = std::weak_ptr<IRequestChannel>(channel)]   //
                (TResponseFuture future) mutable -> TDataResponseResult
                {
                    auto result = future.ExtractValue();
                    if (HasError(result)) {
                        return result.GetError();
                    }
                    return TDataResponse{
                        .Event = result.ExtractResult(),
                        .SourceChannel = std::move(source),
                    };
                });
    }

    NThreading::TFuture<void> Close() override
    {
        auto closed = Closed;
        Channel->Close({});
        return closed;
    }
};

template <typename T>
std::shared_ptr<T> MakeRequest()
{
    auto request = std::make_shared<T>();
    request->SetDiskId("disk");
    request->SetSessionId("session");
    request->SetStartIndex(1);
    request->MutableHeaders()->SetClientId("client");
    request->MutableHeaders()->SetRequestId(123);
    request->MutableHeaders()->SetRequestTimeout(1000);
    return request;
}

auto MakeRead(TString& buffer)
{
    auto request = MakeRequest<NCompatProto::TReadBlocksLocalRequest>();
    request->SetBlockSize(BlockSize);
    request->SetBlocksCount(buffer.size() / BlockSize);
    request->Sglist = TGuardedSgList({{buffer.data(), buffer.size()}});
    return request;
}

auto MakeWrite(const TString& buffer)
{
    auto request = MakeRequest<NCompatProto::TWriteBlocksLocalRequest>();
    request->SetBlockSize(BlockSize);
    request->BlocksCount = buffer.size() / BlockSize;
    request->Sglist = TGuardedSgList(
        {{buffer.data(), 17}, {buffer.data() + 17, buffer.size() - 17}});
    return request;
}

auto MakeZero()
{
    auto request = MakeRequest<NCompatProto::TZeroBlocksRequest>();
    request->SetBlocksCount(2);
    return request;
}

class TTestIncomingRequest final: public IIncomingRequest
{
    const std::weak_ptr<TTestChannel> Channel;
    const std::unique_ptr<NActors::IEventHandle> Event;
    const bool RejectReply;

public:
    TTestIncomingRequest(
        std::weak_ptr<TTestChannel> channel,
        std::unique_ptr<NActors::IEventHandle> event,
        bool rejectReply = false)
        : Channel(std::move(channel))
        , Event(std::move(event))
        , RejectReply(rejectReply)
    {}

    NActors::IEventHandle& GetEvent() override
    {
        return *Event;
    }

    NProto::TError Reply(std::unique_ptr<NActors::IEventBase> response) override
    {
        if (RejectReply) {
            return MakeError(E_REJECTED, "test reply queue is full");
        }
        if (auto channel = Channel.lock()) {
            if (channel->Reply(Event->Cookie, std::move(response))) {
                return {};
            }
        }
        return MakeError(E_REJECTED, "test reply rejected");
    }

    void CloseChannel() override
    {
        if (auto channel = Channel.lock()) {
            channel->Close({});
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TFixture
{
    std::shared_ptr<TTestChannel> Channel = std::make_shared<TTestChannel>();
    std::shared_ptr<TManualExecutor> Executor =
        std::make_shared<TManualExecutor>();
    std::shared_ptr<TTestTimer> Timer = std::make_shared<TTestTimer>();
    std::shared_ptr<TTestService> Service = std::make_shared<TTestService>();
    NMonitoring::TDynamicCountersPtr Counters =
        MakeIntrusive<NMonitoring::TDynamicCounters>();
    TDataPlaneCounters CellCounters = MakeOutgoingDataCounters(Counters);
    TDataPlaneCounters IncomingCounters = MakeIncomingDataCounters(Counters);
    IDataEndpointPtr Endpoint;
    IDataTargetPtr Target;
    TString Data = TString(BlockSize * BlockCount, 'x');
    size_t Reads = 0;
    size_t Writes = 0;
    size_t Zeroes = 0;
    NThreading::TPromise<NCompatProto::TReadBlocksLocalResponse>
        ReadCompletion =
            NThreading::NewPromise<NCompatProto::TReadBlocksLocalResponse>();
    NThreading::TPromise<NCompatProto::TWriteBlocksLocalResponse>
        WriteCompletion =
            NThreading::NewPromise<NCompatProto::TWriteBlocksLocalResponse>();
    std::shared_ptr<NCompatProto::TReadBlocksLocalRequest> DelayedRead;
    std::shared_ptr<NCompatProto::TWriteBlocksLocalRequest> DelayedWrite;

    explicit TFixture(
        TDataConfig endpointConfig = {},
        TDataConfig targetConfig = {})
    {
        Endpoint = CreateDataEndpoint(
            std::make_shared<TTestDataRequestSender>(Channel),
            endpointConfig,
            CellCounters);
        auto [target, targetError] =
            CreateDataTarget(Service, Executor, targetConfig, IncomingCounters);
        UNIT_ASSERT_C(!HasError(targetError), FormatError(targetError));
        Target = std::move(target);
        Service->ReadBlocksLocalHandler = [&](const auto& request)
        {
            ++Reads;
            auto guard = request->Sglist.Acquire();
            UNIT_ASSERT(guard);
            SgListCopy(
                {Data.data() + request->GetStartIndex() * BlockSize,
                 static_cast<size_t>(request->GetBlocksCount()) * BlockSize},
                guard.Get());
            return NThreading::MakeFuture<
                NCompatProto::TReadBlocksLocalResponse>();
        };
        Service->WriteBlocksLocalHandler = [&](const auto& request)
        {
            ++Writes;
            auto guard = request->Sglist.Acquire();
            UNIT_ASSERT(guard);
            SgListCopy(
                guard.Get(),
                {Data.Detach() + request->GetStartIndex() * BlockSize,
                 static_cast<size_t>(request->BlocksCount) * BlockSize});
            return NThreading::MakeFuture<
                NCompatProto::TWriteBlocksLocalResponse>();
        };
        Service->ZeroBlocksHandler = [&](const auto& request)
        {
            ++Zeroes;
            memset(
                Data.Detach() + request->GetStartIndex() * BlockSize,
                0,
                request->GetBlocksCount() * BlockSize);
            return NThreading::MakeFuture<NCompatProto::TZeroBlocksResponse>();
        };
    }

    ~TFixture()
    {
        Endpoint->RequestStop();
        if (Target) {
            Target->RequestStop();
        }
        if (!ReadCompletion.GetFuture().HasValue()) {
            ReadCompletion.SetValue(TErrorResponse(E_REJECTED, "fixture stop"));
        }
        if (!WriteCompletion.GetFuture().HasValue()) {
            WriteCompletion.SetValue(
                TErrorResponse(E_REJECTED, "fixture stop"));
        }
        Executor->Run();
        if (Target) {
            Target->Stop();
        }
        Endpoint->Stop();
    }

    void Run(size_t index)
    {
        Target->HandleRequest(std::make_unique<TTestIncomingRequest>(
            Channel,
            Channel->Take(index)));
        Executor->Run();
    }

    void DelayRead()
    {
        Service->ReadBlocksLocalHandler = [&](const auto& request)
        {
            ++Reads;
            DelayedRead = request;
            {
                auto guard = DelayedRead->Sglist.Acquire();
                for (const auto& block: guard.Get()) {
                    memset(const_cast<char*>(block.Data()), 'r', block.Size());
                }
            }
            return ReadCompletion.GetFuture();
        };
    }

    void DelayWrite()
    {
        Service->WriteBlocksLocalHandler = [&](const auto& request)
        {
            ++Writes;
            DelayedWrite = request;
            return WriteCompletion.GetFuture();
        };
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TNetworkFixture
{
    std::array<TFixture, 2> Peers;
    std::array<ITransportPtr, 2> Transports;
    std::array<IRequestChannelPtr, 2> Channels;
    std::array<IDataEndpointPtr, 2> Endpoints;
    ITaskQueuePtr Completions = CreateThreadPool("ICV2DataTest", 2);

    explicit TNetworkFixture(bool checksums, bool xdc = false)
    {
        Completions->Start();
        NYdb::NBS::NIcV2::NTests::TTestListener listener;
        listener.Listener->Start();
        auto connector = NYdb::NBS::NIcV2::NTests::CreateTestConnector();
        connector->Start();
        std::array<TSocketPtr, 2> sockets{
            NYdb::NBS::NIcV2::NTests::WaitSocket(connector->Connect(
                listener.Listener->GetAddress(),
                TDuration::Seconds(10))),
            listener.Accept()};
        connector->Stop();
        std::array<IHandshakeProviderPtr, 2> hellos;
        Y_DEFER
        {
            for (const auto& hello: hellos) {
                if (hello) {
                    hello->Stop();
                }
            }
        };
        for (size_t i = 0; i < hellos.size(); ++i) {
            auto [hello, error] =
                CreateHandshakeProvider(THandshakeConfig{xdc});
            UNIT_ASSERT_C(!HasError(error), FormatError(error));
            hellos[i] = std::move(hello);
            hellos[i]->Start();
        }
        const auto outgoing =
            hellos[0]->Connect(std::move(sockets[0]), TDuration::Seconds(10));
        const auto incoming =
            hellos[1]->Accept(std::move(sockets[1]), TDuration::Seconds(10));
        if (xdc) {
            auto auxiliary = Wait(
                hellos[1]->Accept(listener.Accept(), TDuration::Seconds(10)));
            UNIT_ASSERT_C(
                !HasError(auxiliary.GetError()),
                FormatError(auxiliary.GetError()));
            UNIT_ASSERT(std::holds_alternative<THandshakeIncomplete>(
                auxiliary.GetResult()));
        }
        const auto outgoingResult = Wait(outgoing);
        const auto incomingResult = Wait(incoming);
        UNIT_ASSERT_C(
            !HasError(outgoingResult.GetError()),
            FormatError(outgoingResult.GetError()));
        UNIT_ASSERT_C(
            !HasError(incomingResult.GetError()),
            FormatError(incomingResult.GetError()));
        const std::array<THandshakeReady, 2> connected{
            outgoingResult.GetResult(),
            std::get<THandshakeReady>(incomingResult.GetResult())};
        for (size_t i = 0; i < Channels.size(); ++i) {
            const auto& connection = connected[i];
            hellos[i]->Stop();
            auto common = MakeIntrusive<NActors::TInterconnectProxyCommon>();
            common->MonCounters =
                MakeIntrusive<NMonitoring::TDynamicCounters>();
            common->Settings.V2.Threads = 1;
            common->Settings.V2.EnableSQPOLL = false;
            common->Settings.V2.EnableFixedFiles = false;
            common->Settings.V2.EnableProvidedBuffers = false;
            common->Settings.V2.ChecksumEvents = checksums;
            Transports[i] = NYdb::NBS::NIcV2::CreateTransport(
                NActors::CreateUringEngine(std::move(common)),
                64_MB,
                {},
                NYdb::NBS::NIcV2::CreateTransportMetricsStub());
            UNIT_ASSERT(Transports[i]);
            TRequestChannelConfig config;
            config.EventTypes.assign(
                DataEventTypes.begin(),
                DataEventTypes.end());
            auto [channel, error] = CreateRequestChannel(
                Transports[i],
                connection.Socket,
                connection.XdcSocket,
                config,
                Peers[i].Timer,
                std::make_shared<TTestScheduler>(),
                Completions,
                Peers[i].Target);
            UNIT_ASSERT_C(!HasError(error), FormatError(error));
            Channels[i] = std::move(channel);
            Endpoints[i] = CreateDataEndpoint(
                std::make_shared<TTestDataRequestSender>(Channels[i]),
                {},
                CreateDataCountersStub());
            Peers[i].Data.resize(8 * 1024 * 1024, 'x');
        }
        for (auto& channel: Channels) {
            UNIT_ASSERT(channel->Activate());
        }
    }

    ~TNetworkFixture()
    {
        for (auto& endpoint: Endpoints) {
            if (endpoint) {
                endpoint->RequestStop();
            }
        }
        for (auto& transport: Transports) {
            if (transport) {
                transport->Stop();
            }
        }
        for (auto& peer: Peers) {
            peer.Executor->Run();
            peer.Target->Stop();
        }
        for (auto& endpoint: Endpoints) {
            if (endpoint) {
                endpoint->Stop();
            }
        }
        Completions->Stop();
    }

    template <typename T>
    T Pump(const NThreading::TFuture<T>& future)
    {
        const auto deadline = std::chrono::steady_clock::now() + 10s;
        while (!future.HasValue() &&
               std::chrono::steady_clock::now() < deadline)
        {
            for (auto& peer: Peers) {
                peer.Executor->Run();
            }
            future.Wait(TDuration::MilliSeconds(1));
        }
        return Wait(future);
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TIcV2DataEndpointTest)
{
    Y_UNIT_TEST(RepliesInlineWithAndWithoutRequestQueue)
    {
        for (bool inlineRequest: {false, true}) {
            TFixture f({}, {.SyncExecute = inlineRequest});
            f.DelayWrite();
            TString data(2 * BlockSize, 'w');
            auto write = f.Endpoint->WriteBlocksLocal(
                MakeIntrusive<TCallContext>(),
                MakeWrite(data));
            f.Target->HandleRequest(std::make_unique<TTestIncomingRequest>(
                f.Channel,
                f.Channel->Take(0)));
            UNIT_ASSERT_VALUES_EQUAL(inlineRequest ? 1u : 0u, f.Writes);
            f.Executor->Run();
            UNIT_ASSERT_VALUES_EQUAL(1u, f.Writes);
            UNIT_ASSERT(!write.HasValue());

            f.WriteCompletion.SetValue(
                NCompatProto::TWriteBlocksLocalResponse{});
            UNIT_ASSERT(write.HasValue());
            UNIT_ASSERT(!HasError(Wait(write)));
        }
    }

    Y_UNIT_TEST(DefersStorageErrorUntilWriteGuardIsReleased)
    {
        for (bool inlineRequest: {false, true}) {
            TFixture f({}, {.SyncExecute = inlineRequest});
            f.DelayWrite();
            TString data(2 * BlockSize, 'w');
            auto write = f.Endpoint->WriteBlocksLocal(
                MakeIntrusive<TCallContext>(),
                MakeWrite(data));
            f.Run(0);
            {
                auto guard = f.DelayedWrite->Sglist.Acquire();
                UNIT_ASSERT(guard);
                f.WriteCompletion.SetValue(
                    TErrorResponse(E_IO, "write failed"));
                UNIT_ASSERT(!write.HasValue());
                UNIT_ASSERT_VALUES_EQUAL('w', guard.Get().front().Data()[0]);
            }

            f.Executor->Run();
            UNIT_ASSERT_VALUES_EQUAL(E_IO, Wait(write).GetError().GetCode());
            UNIT_ASSERT(!f.DelayedWrite->Sglist.Acquire());
        }
    }

    Y_UNIT_TEST(WriteReadAndZeroPreserveDataAndRequestMetadata)
    {
        TFixture f;
        TString data(2 * BlockSize, 'w');
        data[0] = '\0';
        auto write = f.Endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeWrite(data));
        const auto* sent = static_cast<TEvService::TEvWriteBlocksRequest*>(
            f.Channel->Requests[0].Event.get());
        UNIT_ASSERT_VALUES_EQUAL(0, sent->Record.GetBlocks().BuffersSize());
        UNIT_ASSERT_VALUES_EQUAL(1, sent->GetPayloadCount());
        UNIT_ASSERT_VALUES_EQUAL(data, sent->GetPayload(0).ConvertToString());
        f.Run(0);
        UNIT_ASSERT(!HasError(Wait(write)));
        TString buffer(data.size(), '?');
        auto read = f.Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeRead(buffer));
        f.Run(1);
        UNIT_ASSERT(!HasError(Wait(read)));
        UNIT_ASSERT_VALUES_EQUAL(data, buffer);
        auto zero =
            f.Endpoint->ZeroBlocks(MakeIntrusive<TCallContext>(), MakeZero());
        f.Run(2);
        UNIT_ASSERT(!HasError(Wait(zero)));
        auto again = f.Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeRead(buffer));
        f.Run(3);
        UNIT_ASSERT(!HasError(Wait(again)));
        UNIT_ASSERT_VALUES_EQUAL(TString(data.size(), '\0'), buffer);
        UNIT_ASSERT_VALUES_EQUAL(2, f.Reads);
        UNIT_ASSERT_VALUES_EQUAL(1, f.Writes);
        UNIT_ASSERT_VALUES_EQUAL(1, f.Zeroes);
    }

    Y_UNIT_TEST(RejectsOutgoingCountersForIncomingTarget)
    {
        TFixture f;
        const auto result =
            CreateDataTarget(f.Service, f.Executor, {}, f.CellCounters);
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, result.GetError().GetCode());
    }

    Y_UNIT_TEST(ReportsCompletedRequests)
    {
        TFixture f;
        TString data(2 * BlockSize, 'w');
        auto write = f.Endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeWrite(data));
        UNIT_ASSERT_VALUES_EQUAL(1, f.CellCounters.Write->Requests->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            f.CellCounters.Tracker.InflightRequests->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            2 * BlockSize,
            f.CellCounters.Tracker.InflightBytes->Val());
        f.Run(0);
        UNIT_ASSERT(!HasError(Wait(write)));

        TString buffer(2 * BlockSize, '?');
        auto read = f.Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeRead(buffer));
        f.Run(1);
        UNIT_ASSERT(!HasError(Wait(read)));
        auto zero =
            f.Endpoint->ZeroBlocks(MakeIntrusive<TCallContext>(), MakeZero());
        f.Run(2);
        UNIT_ASSERT(!HasError(Wait(zero)));

        UNIT_ASSERT_VALUES_EQUAL(1, f.CellCounters.Read->Requests->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, f.CellCounters.Zero->Requests->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, f.CellCounters.Read->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, f.CellCounters.Write->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, f.CellCounters.Zero->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            2 * BlockSize,
            f.CellCounters.Read->Bytes->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            2 * BlockSize,
            f.CellCounters.Write->Bytes->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            f.CellCounters.Tracker.InflightRequests->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            f.CellCounters.Tracker.InflightBytes->Val());

        // The counters are published under their names.
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            f.Counters->GetCounter("OutgoingZeroRequests", true)->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            2 * BlockSize,
            f.Counters->GetCounter("OutgoingReadBytes", true)->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            f.Counters->GetCounter("OutgoingInflightBytes", false)->Val());
    }

    Y_UNIT_TEST(ClassifiesRequestErrors)
    {
        TFixture f;
        TString data(2 * BlockSize, 'w');
        auto write = f.Endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeWrite(data));
        f.Channel->Fail(0, E_TIMEOUT);
        UNIT_ASSERT_VALUES_EQUAL(E_TIMEOUT, Wait(write).GetError().GetCode());

        TString buffer(2 * BlockSize, '?');
        auto read = f.Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeRead(buffer));
        f.Channel->Fail(1, E_REJECTED);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, Wait(read).GetError().GetCode());

        auto zero =
            f.Endpoint->ZeroBlocks(MakeIntrusive<TCallContext>(), MakeZero());
        f.Channel->Fail(2, E_UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(
            E_UNAVAILABLE,
            Wait(zero).GetError().GetCode());

        // A storage error is reported as an error only.
        f.Service->ZeroBlocksHandler = [](const auto& request)
            -> NThreading::TFuture<NCompatProto::TZeroBlocksResponse>
        {
            Y_UNUSED(request);

            return NThreading::MakeFuture<NCompatProto::TZeroBlocksResponse>(
                TErrorResponse(E_IO, "storage error"));
        };
        auto failed =
            f.Endpoint->ZeroBlocks(MakeIntrusive<TCallContext>(), MakeZero());
        f.Run(3);
        UNIT_ASSERT_VALUES_EQUAL(E_IO, Wait(failed).GetError().GetCode());

        UNIT_ASSERT_VALUES_EQUAL(1, f.CellCounters.Write->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, f.CellCounters.Read->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL(2, f.CellCounters.Zero->Errors->Val());
        // Shared by all request kinds.
        UNIT_ASSERT_VALUES_EQUAL(1, f.CellCounters.Write->Timeouts->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, f.CellCounters.Read->Rejected->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, f.CellCounters.Zero->Unavailable->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, f.CellCounters.Read->Bytes->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, f.CellCounters.Write->Bytes->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            f.CellCounters.Tracker.InflightRequests->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            f.CellCounters.Tracker.InflightBytes->Val());
    }

    Y_UNIT_TEST(CountsLocalRejections)
    {
        TDataConfig config;
        config.MaxInflightRequests = 1;
        config.MaxInflightBytes = 2 * BlockSize;
        TFixture f(config);
        f.DelayRead();
        TString buffer(2 * BlockSize, '?');
        auto read = f.Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeRead(buffer));
        f.Run(0);

        auto rejected =
            f.Endpoint->ZeroBlocks(MakeIntrusive<TCallContext>(), MakeZero());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            Wait(rejected).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, f.CellCounters.Zero->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, f.CellCounters.Read->Rejected->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            f.CellCounters.Tracker.AdmissionLimitReached->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            f.CellCounters.Tracker.InflightRequests->Val());

        f.ReadCompletion.SetValue({});
        f.Executor->Run();
        UNIT_ASSERT(!HasError(Wait(read)));
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            f.CellCounters.Tracker.InflightRequests->Val());

        TString oversized(4 * BlockSize, 'w');
        auto overBudget = f.Endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeWrite(oversized));
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            Wait(overBudget).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, f.CellCounters.Write->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL(2, f.CellCounters.Read->Rejected->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            f.CellCounters.Tracker.ByteBudgetExceeded->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            f.CellCounters.Tracker.InflightRequests->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            f.CellCounters.Tracker.InflightBytes->Val());

        auto malformed = MakeRead(buffer);
        malformed->SetBlockSize(0);
        auto invalid = f.Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            malformed);
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            Wait(invalid).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, f.CellCounters.Read->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL(2, f.CellCounters.Read->Rejected->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, f.Channel->Requests.size());
    }

    Y_UNIT_TEST(ReportsIncomingRequests)
    {
        TFixture f;
        f.DelayWrite();
        TString data(2 * BlockSize, 'w');
        auto write = f.Endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeWrite(data));
        f.Run(0);
        UNIT_ASSERT_VALUES_EQUAL(1, f.IncomingCounters.Write->Requests->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            f.IncomingCounters.Tracker.InflightRequests->Val());
        UNIT_ASSERT(f.IncomingCounters.Tracker.InflightBytes->Val() > 0);
        f.WriteCompletion.SetValue({});
        f.Executor->Run();
        UNIT_ASSERT(!HasError(Wait(write)));
        UNIT_ASSERT_VALUES_EQUAL(
            2 * BlockSize,
            f.IncomingCounters.Write->Bytes->Val());

        TString buffer(2 * BlockSize, '?');
        auto read = f.Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeRead(buffer));
        f.Run(1);
        UNIT_ASSERT(!HasError(Wait(read)));
        auto zero =
            f.Endpoint->ZeroBlocks(MakeIntrusive<TCallContext>(), MakeZero());
        f.Run(2);
        UNIT_ASSERT(!HasError(Wait(zero)));

        UNIT_ASSERT_VALUES_EQUAL(1, f.IncomingCounters.Read->Requests->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, f.IncomingCounters.Zero->Requests->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, f.IncomingCounters.Read->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, f.IncomingCounters.Write->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, f.IncomingCounters.Zero->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            2 * BlockSize,
            f.IncomingCounters.Read->Bytes->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            f.IncomingCounters.Tracker.InflightRequests->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            f.IncomingCounters.Tracker.InflightBytes->Val());

        // The counters are published under their names.
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            f.Counters->GetCounter("IncomingReadRequests", true)->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            2 * BlockSize,
            f.Counters->GetCounter("IncomingWriteBytes", true)->Val());
    }

    Y_UNIT_TEST(CountsIncomingRejectionsAndErrors)
    {
        // The incoming byte budget also covers the request event itself.
        TDataConfig config;
        config.MaxInflightRequests = 1;
        config.MaxInflightBytes = 3 * BlockSize;
        TFixture f({}, config);
        f.DelayRead();
        TString buffer(2 * BlockSize, '?');
        auto read = f.Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeRead(buffer));
        f.Run(0);

        auto rejected =
            f.Endpoint->ZeroBlocks(MakeIntrusive<TCallContext>(), MakeZero());
        f.Run(1);
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            Wait(rejected).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, f.IncomingCounters.Zero->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, f.IncomingCounters.Read->Rejected->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            f.IncomingCounters.Tracker.AdmissionLimitReached->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            f.IncomingCounters.Tracker.InflightRequests->Val());

        f.ReadCompletion.SetValue({});
        f.Executor->Run();
        UNIT_ASSERT(!HasError(Wait(read)));
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            f.IncomingCounters.Tracker.InflightRequests->Val());

        TString large(4 * BlockSize, '?');
        auto overBudget = f.Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeRead(large));
        f.Run(2);
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            Wait(overBudget).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, f.IncomingCounters.Read->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL(2, f.IncomingCounters.Read->Rejected->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            f.IncomingCounters.Tracker.ByteBudgetExceeded->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, f.Reads);
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            f.IncomingCounters.Tracker.InflightRequests->Val());

        // A storage error is reported as an error only.
        f.Service->ZeroBlocksHandler = [](const auto& request)
            -> NThreading::TFuture<NCompatProto::TZeroBlocksResponse>
        {
            Y_UNUSED(request);

            return NThreading::MakeFuture<NCompatProto::TZeroBlocksResponse>(
                TErrorResponse(E_IO, "storage error"));
        };
        auto failed =
            f.Endpoint->ZeroBlocks(MakeIntrusive<TCallContext>(), MakeZero());
        f.Run(3);
        UNIT_ASSERT_VALUES_EQUAL(E_IO, Wait(failed).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(2, f.IncomingCounters.Zero->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL(2, f.IncomingCounters.Read->Rejected->Val());
    }

    Y_UNIT_TEST(ProtobufAndLocalRequestsUseTheSameWireFormat)
    {
        TFixture f;
        TString data(2 * BlockSize, 'w');
        data[0] = '\0';
        auto request = MakeRequest<NCompatProto::TWriteBlocksRequest>();
        request->SetBlockSize(BlockSize);
        request->MutableBlocks()->AddBuffers(data.substr(0, 17));
        request->MutableBlocks()->AddBuffers(data.substr(17));
        auto write =
            f.Endpoint->WriteBlocks(MakeIntrusive<TCallContext>(), request);
        const auto* sent = static_cast<TEvService::TEvWriteBlocksRequest*>(
            f.Channel->Requests[0].Event.get());
        UNIT_ASSERT_VALUES_EQUAL(0, sent->Record.GetBlocks().BuffersSize());
        UNIT_ASSERT_VALUES_EQUAL(1, sent->GetPayloadCount());
        UNIT_ASSERT_VALUES_EQUAL(data, sent->GetPayload(0).ConvertToString());
        request->ClearBlocks();
        f.Run(0);
        UNIT_ASSERT(!HasError(Wait(write)));

        auto readRequest = MakeRequest<NCompatProto::TReadBlocksRequest>();
        readRequest->SetBlockSize(BlockSize);
        readRequest->SetBlocksCount(2);
        auto read =
            f.Endpoint->ReadBlocks(MakeIntrusive<TCallContext>(), readRequest);
        f.Run(1);
        auto response = Wait(read);
        UNIT_ASSERT(!HasError(response));
        UNIT_ASSERT_VALUES_EQUAL(2, response.GetBlocks().BuffersSize());
        UNIT_ASSERT_VALUES_EQUAL(
            data,
            response.GetBlocks().GetBuffers(0) +
                response.GetBlocks().GetBuffers(1));

        TString localBuffer(data.size(), '?');
        auto localRead = f.Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeRead(localBuffer));
        f.Run(2);
        UNIT_ASSERT(!HasError(Wait(localRead)));
        UNIT_ASSERT_VALUES_EQUAL(data, localBuffer);

        data = TString(data.size(), 'l');
        auto localWrite = f.Endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeWrite(data));
        f.Run(3);
        UNIT_ASSERT(!HasError(Wait(localWrite)));
        read =
            f.Endpoint->ReadBlocks(MakeIntrusive<TCallContext>(), readRequest);
        f.Run(4);
        response = Wait(read);
        UNIT_ASSERT(!HasError(response));
        UNIT_ASSERT_VALUES_EQUAL(
            data,
            response.GetBlocks().GetBuffers(0) +
                response.GetBlocks().GetBuffers(1));
    }

    Y_UNIT_TEST(ProtobufWriteUsesPayloadBudget)
    {
        TDataConfig config;
        config.MaxInflightBytes = BlockSize;
        TFixture f(config);
        auto request = MakeRequest<NCompatProto::TWriteBlocksRequest>();
        request->SetBlockSize(BlockSize);
        request->MutableBlocks()->AddBuffers(TString(2 * BlockSize, 'w'));
        auto write =
            f.Endpoint->WriteBlocks(MakeIntrusive<TCallContext>(), request);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, Wait(write).GetError().GetCode());
        UNIT_ASSERT(f.Channel->Requests.empty());
    }

    Y_UNIT_TEST(RejectsEmptyProtobufWrite)
    {
        TFixture f;
        auto request = MakeRequest<NCompatProto::TWriteBlocksRequest>();
        request->SetBlockSize(BlockSize);

        auto write =
            f.Endpoint->WriteBlocks(MakeIntrusive<TCallContext>(), request);

        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, Wait(write).GetError().GetCode());
        UNIT_ASSERT(f.Channel->Requests.empty());
        UNIT_ASSERT_VALUES_EQUAL(1, f.CellCounters.Write->Requests->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, f.CellCounters.Write->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, f.CellCounters.Write->Bytes->Val());
    }

    Y_UNIT_TEST(RejectsEmptyLocalWrite)
    {
        const TString data(BlockSize, 'w');
        TFixture f;
        auto request = MakeRequest<NCompatProto::TWriteBlocksLocalRequest>();
        request->SetBlockSize(BlockSize);
        request->BlocksCount = 0;
        request->Sglist = TGuardedSgList(TSgList{});

        auto write = f.Endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            request);

        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, Wait(write).GetError().GetCode());
        UNIT_ASSERT(f.Channel->Requests.empty());
        UNIT_ASSERT_VALUES_EQUAL(1, f.CellCounters.Write->Requests->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, f.CellCounters.Write->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, f.CellCounters.Write->Bytes->Val());

        request->BlocksCount = 1;
        request->Sglist = TGuardedSgList({{data.data(), data.size()}});
        write = f.Endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            request);

        UNIT_ASSERT_VALUES_EQUAL(1, f.Channel->Requests.size());
        f.Run(0);
        UNIT_ASSERT(!HasError(Wait(write)));
    }

    Y_UNIT_TEST(WriteSnapshotOutlivesCallerAndTargetClosesStorageSglist)
    {
        TFixture f;
        f.DelayWrite();
        TString data(2 * BlockSize, 'a');
        auto request = MakeWrite(data);
        auto future = f.Endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            request);
        request->Sglist.Close();
        data = TString(data.size(), 'b');
        request.reset();
        f.Run(0);
        auto captured = f.DelayedWrite;
        TString snapshot(2 * BlockSize, '?');
        {
            auto guard = captured->Sglist.Acquire();
            UNIT_ASSERT(guard);
            SgListCopy(guard.Get(), {snapshot.Detach(), snapshot.size()});
        }
        const bool metadata =
            captured->GetSessionId() == "session" &&
            captured->GetHeaders().GetClientId() == "client" &&
            captured->GetHeaders().GetRequestId() == 123 &&
            captured->BlocksCount == 2;
        f.WriteCompletion.SetValue({});
        f.Executor->Run();
        UNIT_ASSERT(!HasError(Wait(future)));
        UNIT_ASSERT(metadata);
        UNIT_ASSERT_VALUES_EQUAL(TString(snapshot.size(), 'a'), snapshot);
        UNIT_ASSERT(!captured->Sglist.Acquire());
    }

    Y_UNIT_TEST(LateReadAfterTimeoutDoesNotTouchCallerBuffer)
    {
        TFixture f;
        f.DelayRead();
        TString buffer(2 * BlockSize, '?');
        auto request = MakeRead(buffer);
        auto future =
            f.Endpoint->ReadBlocksLocal(MakeIntrusive<TCallContext>(), request);
        f.Run(0);
        f.Channel->Fail(0, E_TIMEOUT);
        request->Sglist.Close();
        f.ReadCompletion.SetValue({});
        f.Executor->Run();
        UNIT_ASSERT_VALUES_EQUAL(E_TIMEOUT, Wait(future).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(TString(buffer.size(), '?'), buffer);
        UNIT_ASSERT(!f.DelayedRead->Sglist.Acquire());
    }

    Y_UNIT_TEST(ClosedCallerSglistRejectsReadCopy)
    {
        TFixture f;
        f.DelayRead();
        TString buffer(2 * BlockSize, '?');
        auto request = MakeRead(buffer);
        auto future =
            f.Endpoint->ReadBlocksLocal(MakeIntrusive<TCallContext>(), request);
        f.Run(0);
        request->Sglist.Close();
        f.ReadCompletion.SetValue({});
        f.Executor->Run();
        UNIT_ASSERT_VALUES_EQUAL(
            E_CANCELLED,
            Wait(future).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(TString(buffer.size(), '?'), buffer);
    }

    Y_UNIT_TEST(ClosedWaitsForWriteBeforeChannelAdmission)
    {
        for (bool failOnClose: {false, true}) {
            TFixture f;
            f.Channel->FailOnClose = failOnClose;
            NThreading::TFuture<void> closed;
            bool closedWhileSubmitting = true;
            f.Channel->BeforeRequestAdmission = [&]
            {
                closed = f.Endpoint->RequestStop();
                closedWhileSubmitting = closed.IsReady();
            };

            auto request = MakeRequest<NCompatProto::TWriteBlocksRequest>();
            request->SetBlockSize(BlockSize);
            request->MutableBlocks()->AddBuffers(TString(BlockSize, 'w'));
            auto response = f.Endpoint->WriteBlocks(
                MakeIntrusive<TCallContext>(),
                std::move(request));

            UNIT_ASSERT(!closedWhileSubmitting);
            UNIT_ASSERT(f.Channel->Requests.empty());
            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                Wait(response).GetError().GetCode());
            UNIT_ASSERT(closed.HasValue());
            UNIT_ASSERT_NO_EXCEPTION(f.Endpoint->Stop());
        }
    }

    Y_UNIT_TEST(TargetStopWaitsForActualStorageCompletionAfterDisconnect)
    {
        TFixture f;
        f.DelayRead();
        TString buffer(2 * BlockSize, '?');
        auto future = f.Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeRead(buffer));
        f.Run(0);
        f.Endpoint->RequestStop();
        auto stopping =
            std::async(std::launch::async, [&] { f.Target->Stop(); });
        const bool waits =
            stopping.wait_for(30ms) == std::future_status::timeout;
        const bool alive = static_cast<bool>(f.DelayedRead->Sglist.Acquire());
        f.ReadCompletion.SetValue({});
        f.Executor->Run();
        stopping.get();
        UNIT_ASSERT(waits);
        UNIT_ASSERT(alive);
        UNIT_ASSERT(!f.DelayedRead->Sglist.Acquire());
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, Wait(future).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(TString(buffer.size(), '?'), buffer);
    }

    Y_UNIT_TEST(EndpointAndTargetApplySharedAdmissionLimits)
    {
        for (bool targetLimit: {false, true}) {
            TDataConfig config;
            config.MaxInflightRequests = 1;
            TFixture f(
                targetLimit ? TDataConfig{} : config,
                targetLimit ? config : TDataConfig{});
            f.DelayRead();
            TString buffer(2 * BlockSize, '?');
            auto read = f.Endpoint->ReadBlocksLocal(
                MakeIntrusive<TCallContext>(),
                MakeRead(buffer));
            f.Run(0);
            auto zero = f.Endpoint->ZeroBlocks(
                MakeIntrusive<TCallContext>(),
                MakeZero());
            if (targetLimit) {
                f.Run(1);
            }
            const auto code = Wait(zero).GetError().GetCode();
            f.ReadCompletion.SetValue({});
            f.Executor->Run();
            UNIT_ASSERT(!HasError(Wait(read)));
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, code);
            UNIT_ASSERT_VALUES_EQUAL(0, f.Zeroes);
            auto next = f.Endpoint->ZeroBlocks(
                MakeIntrusive<TCallContext>(),
                MakeZero());
            f.Run(targetLimit ? 2 : 1);
            UNIT_ASSERT(!HasError(Wait(next)));
        }
    }

    Y_UNIT_TEST(TargetRejectsReadBufferThatExceedsBudget)
    {
        TDataConfig config;
        config.MaxInflightBytes = BlockSize;
        TFixture f({}, config);
        TString buffer(2 * BlockSize, '?');
        auto read = f.Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeRead(buffer));
        f.Run(0);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, Wait(read).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(0, f.Reads);
        auto zero =
            f.Endpoint->ZeroBlocks(MakeIntrusive<TCallContext>(), MakeZero());
        f.Run(1);
        UNIT_ASSERT(!HasError(Wait(zero)));
    }

    Y_UNIT_TEST(EndpointRejectsPayloadOverMemoryBudgetBeforeSending)
    {
        TDataConfig config;
        config.MaxInflightBytes = BlockSize;
        TFixture f(config);
        TString buffer(2 * BlockSize, '?');
        auto future = f.Endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeWrite(buffer));
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, Wait(future).GetError().GetCode());
        UNIT_ASSERT(f.Channel->Requests.empty());
    }

    Y_UNIT_TEST(CompletionReleasesLimitsBeforeContinuation)
    {
        TDataConfig config;
        config.MaxInflightRequests = 1;
        config.MaxInflightBytes = 2 * BlockSize;
        TFixture f(config);
        TString data(config.MaxInflightBytes, 'w');
        auto first = f.Endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeWrite(data));
        NThreading::TFuture<NCompatProto::TWriteBlocksLocalResponse> second;
        first.Subscribe(
            [&](const auto& response)
            {
                Y_UNUSED(response);

                second = f.Endpoint->WriteBlocksLocal(
                    MakeIntrusive<TCallContext>(),
                    MakeWrite(data));
            });
        f.Run(0);
        UNIT_ASSERT(!HasError(Wait(first)));
        UNIT_ASSERT(second.Initialized());
        UNIT_ASSERT_VALUES_EQUAL(2, f.Channel->Requests.size());
        f.Run(1);
        UNIT_ASSERT(!HasError(Wait(second)));
        UNIT_ASSERT_VALUES_EQUAL(2, f.Writes);
    }

    Y_UNIT_TEST(TargetSharesByteBudgetBetweenReadsAndWrites)
    {
        TString readBuffer(2 * BlockSize, '?');
        const TString writeBuffer(2 * BlockSize, 'w');
        TDataConfig targetConfig;
        targetConfig.MaxInflightRequests = 2;
        targetConfig.MaxInflightBytes = 3 * BlockSize;
        TFixture f({}, targetConfig);
        f.DelayRead();
        auto read = f.Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeRead(readBuffer));
        f.Run(0);
        UNIT_ASSERT_VALUES_EQUAL(1, f.Reads);

        auto write = f.Endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeWrite(writeBuffer));
        f.Target->HandleRequest(std::make_unique<TTestIncomingRequest>(
            f.Channel,
            f.Channel->Take(1)));
        UNIT_ASSERT(write.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, Wait(write).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(0, f.Writes);

        f.ReadCompletion.SetValue({});
        f.Executor->Run();
        UNIT_ASSERT(!HasError(Wait(read)));

        auto retry = f.Endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeWrite(writeBuffer));
        f.Run(2);
        UNIT_ASSERT(!HasError(Wait(retry)));
        UNIT_ASSERT_VALUES_EQUAL(1, f.Writes);
    }

    Y_UNIT_TEST(StorageErrorsAndExceptionsAreReturnedWithoutRetry)
    {
        for (ui32 code: {E_BS_INVALID_SESSION, E_BADMSG, E_FAIL}) {
            TFixture f;
            f.Service->ZeroBlocksHandler = [&](const auto& request)
                -> NThreading::TFuture<NCompatProto::TZeroBlocksResponse>
            {
                Y_UNUSED(request);

                ++f.Zeroes;
                if (code == E_FAIL) {
                    ythrow yexception() << "storage failure";
                }
                return NThreading::MakeFuture<
                    NCompatProto::TZeroBlocksResponse>(
                    TErrorResponse(code, "storage error"));
            };
            auto future = f.Endpoint->ZeroBlocks(
                MakeIntrusive<TCallContext>(),
                MakeZero());
            f.Run(0);
            UNIT_ASSERT_VALUES_EQUAL(code, Wait(future).GetError().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(1, f.Zeroes);
            UNIT_ASSERT_VALUES_EQUAL(1, f.Channel->Requests.size());
            UNIT_ASSERT(!f.Channel->Closing);
        }
    }

    Y_UNIT_TEST(UninitializedStorageFutureReturnsErrorAndReleasesReservation)
    {
        TDataConfig config;
        config.MaxInflightRequests = 1;
        TFixture f({}, config);
        f.Service->ReadBlocksLocalHandler = [](const auto& request)
        {
            Y_UNUSED(request);
            return NThreading::TFuture<
                NCompatProto::TReadBlocksLocalResponse>();
        };
        f.Service->WriteBlocksLocalHandler = [](const auto& request)
        {
            Y_UNUSED(request);
            return NThreading::TFuture<
                NCompatProto::TWriteBlocksLocalResponse>();
        };
        f.Service->ZeroBlocksHandler = [](const auto& request)
        {
            Y_UNUSED(request);
            return NThreading::TFuture<NCompatProto::TZeroBlocksResponse>();
        };
        TString buffer(2 * BlockSize, '?');
        auto read = f.Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeRead(buffer));
        f.Run(0);
        UNIT_ASSERT_VALUES_EQUAL(E_FAIL, Wait(read).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(TString(buffer.size(), '?'), buffer);

        auto write = f.Endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeWrite(buffer));
        f.Run(1);
        UNIT_ASSERT_VALUES_EQUAL(E_FAIL, Wait(write).GetError().GetCode());

        auto zero =
            f.Endpoint->ZeroBlocks(MakeIntrusive<TCallContext>(), MakeZero());
        f.Run(2);
        UNIT_ASSERT_VALUES_EQUAL(E_FAIL, Wait(zero).GetError().GetCode());

        f.Service->ZeroBlocksHandler = [](const auto& request)
        {
            Y_UNUSED(request);
            return NThreading::MakeFuture<NCompatProto::TZeroBlocksResponse>();
        };
        auto next =
            f.Endpoint->ZeroBlocks(MakeIntrusive<TCallContext>(), MakeZero());
        f.Run(3);
        UNIT_ASSERT(!HasError(Wait(next)));
        UNIT_ASSERT(!f.Channel->Closing);
        f.Target->Stop();
    }

    Y_UNIT_TEST(RejectsMalformedReadResponseBeforeCopyingAnyData)
    {
        for (size_t variant = 0; variant < 6; ++variant) {
            TFixture f;
            TString buffer(2 * BlockSize, '?');
            auto future = f.Endpoint->ReadBlocksLocal(
                MakeIntrusive<TCallContext>(),
                MakeRead(buffer));
            auto pendingZero = f.Endpoint->ZeroBlocks(
                MakeIntrusive<TCallContext>(),
                MakeZero());
            auto response =
                std::make_unique<TEvService::TEvReadBlocksResponse>();
            switch (variant) {
                case 0:   // Missing payload.
                    break;
                case 1:   // Short payload.
                    response->AddPayload(TRope(TString(BlockSize, 'x')));
                    break;
                case 2:   // Oversized payload.
                    response->AddPayload(TRope(TString(3 * BlockSize, 'x')));
                    break;
                case 3:   // Multiple payloads.
                    response->AddPayload(TRope(TString(BlockSize, 'x')));
                    response->AddPayload(TRope(TString(BlockSize, 'y')));
                    break;
                case 4:   // Mixed protobuf blocks and payload.
                    response->Record.MutableBlocks()->AddBuffers(
                        TString(BlockSize, 'x'));
                    response->AddPayload(TRope(TString(2 * BlockSize, 'x')));
                    break;
                case 5:   // Error responses carry no data.
                    *response->Record.MutableError() =
                        MakeError(E_FAIL, "storage failure");
                    response->AddPayload(TRope(TString(2 * BlockSize, 'x')));
                    break;
            }
            f.Channel->Reply(1, std::move(response));
            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                Wait(future).GetError().GetCode());
            UNIT_ASSERT(f.Channel->Closing);
            UNIT_ASSERT_VALUES_EQUAL(
                E_BADMSG,
                f.Channel->WhenClosed().GetValue().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                Wait(pendingZero).GetError().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(TString(buffer.size(), '?'), buffer);
        }
    }

    Y_UNIT_TEST(CopiesFragmentedReadPayloadIntoFragmentedCallerBuffers)
    {
        TFixture f;
        TString buffer(2 * BlockSize, '?');
        auto request = MakeRead(buffer);
        request->Sglist = TGuardedSgList(
            {{buffer.data(), 123}, {buffer.data() + 123, buffer.size() - 123}});
        auto future =
            f.Endpoint->ReadBlocksLocal(MakeIntrusive<TCallContext>(), request);
        auto response = std::make_unique<TEvService::TEvReadBlocksResponse>();
        TRope payload(TString(17, 'a'));
        payload.Insert(payload.End(), TRope(TString(buffer.size() - 17, 'b')));
        response->AddPayload(std::move(payload));
        f.Channel->Reply(1, std::move(response));
        UNIT_ASSERT(!HasError(Wait(future)));
        UNIT_ASSERT_VALUES_EQUAL(
            TString(17, 'a') + TString(buffer.size() - 17, 'b'),
            buffer);
    }

    Y_UNIT_TEST(StorageReadErrorHasNoPayloadAndDoesNotCopyData)
    {
        TFixture f;
        f.Service->ReadBlocksLocalHandler = [](auto request)
        {
            Y_UNUSED(request);

            return NThreading::MakeFuture<
                NCompatProto::TReadBlocksLocalResponse>(
                TErrorResponse(E_IO, "storage failure"));
        };
        TString buffer(2 * BlockSize, '?');
        auto read = f.Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeRead(buffer));
        f.Run(0);
        UNIT_ASSERT_VALUES_EQUAL(E_IO, Wait(read).GetError().GetCode());
        UNIT_ASSERT(!f.Channel->Closing);
        UNIT_ASSERT_VALUES_EQUAL(TString(buffer.size(), '?'), buffer);
    }

    Y_UNIT_TEST(FragmentedWritePayloadOutlivesReceivedEvent)
    {
        TFixture f;
        f.DelayWrite();
        auto write = std::make_unique<TEvService::TEvWriteBlocksRequest>();
        write->Record.CopyFrom(
            *MakeRequest<NCompatProto::TWriteBlocksRequest>());
        write->Record.SetBlockSize(BlockSize);
        TRope payload(TString(17, 'a'));
        payload.Insert(payload.End(), TRope(TString(2 * BlockSize - 17, 'b')));
        write->AddPayload(std::move(payload));
        auto future =
            f.Channel->Request(std::move(write), TDuration::Seconds(1));
        auto incoming = std::make_unique<TTestIncomingRequest>(
            f.Channel,
            f.Channel->Take(0));
        auto& received = incoming->GetEvent();
        f.Target->HandleRequest(std::move(incoming));
        f.Executor->Run();
        UNIT_ASSERT(!received.HasEvent());
        UNIT_ASSERT(!received.HasBuffer());
        TString snapshot(2 * BlockSize, '?');
        {
            auto guard = f.DelayedWrite->Sglist.Acquire();
            UNIT_ASSERT(guard);
            UNIT_ASSERT_VALUES_EQUAL(2, guard.Get().size());
            SgListCopy(guard.Get(), {snapshot.Detach(), snapshot.size()});
        }
        UNIT_ASSERT_VALUES_EQUAL(
            TString(17, 'a') + TString(snapshot.size() - 17, 'b'),
            snapshot);
        f.WriteCompletion.SetValue({});
        f.Executor->Run();
        UNIT_ASSERT(!HasError(Wait(future).GetError()));
        UNIT_ASSERT(!f.DelayedWrite->Sglist.Acquire());
    }

    Y_UNIT_TEST(RejectsMalformedWritePayloadBeforeCallingStorage)
    {
        for (size_t variant = 0; variant < 5; ++variant) {
            TFixture f;
            auto write = std::make_unique<TEvService::TEvWriteBlocksRequest>();
            write->Record.CopyFrom(
                *MakeRequest<NCompatProto::TWriteBlocksRequest>());
            write->Record.SetBlockSize(BlockSize);
            switch (variant) {
                case 0:   // Missing payload.
                    break;
                case 1:   // Empty payload.
                    write->AddPayload(TRope());
                    break;
                case 2:   // Unaligned payload.
                    write->AddPayload(TRope(TString(17, 'x')));
                    break;
                case 3:   // Multiple payloads.
                    write->AddPayload(TRope(TString(BlockSize, 'x')));
                    write->AddPayload(TRope(TString(BlockSize, 'y')));
                    break;
                case 4:   // Mixed protobuf blocks and payload.
                    write->Record.MutableBlocks()->AddBuffers(
                        TString(BlockSize, 'x'));
                    write->AddPayload(TRope(TString(BlockSize, 'y')));
                    break;
            }
            auto future =
                f.Channel->Request(std::move(write), TDuration::Seconds(1));
            f.Run(0);
            auto result = Wait(future);
            UNIT_ASSERT(!HasError(result.GetError()));
            UNIT_ASSERT_VALUES_EQUAL(
                E_ARGUMENT,
                result.GetResult()
                    ->Get<TEvService::TEvWriteBlocksResponse>()
                    ->Record.GetError()
                    .GetCode());
            UNIT_ASSERT_VALUES_EQUAL(0, f.Writes);
        }
    }

    Y_UNIT_TEST(RejectsZeroBlockSizeAndUnsupportedControlRequests)
    {
        TFixture f;
        TString buffer(2 * BlockSize, '?');
        auto request = MakeRead(buffer);
        request->SetBlockSize(0);
        auto future =
            f.Endpoint->ReadBlocksLocal(MakeIntrusive<TCallContext>(), request);
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, Wait(future).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_NOT_IMPLEMENTED,
            Wait(f.Endpoint->MountVolume(
                     MakeIntrusive<TCallContext>(),
                     std::make_shared<NCompatProto::TMountVolumeRequest>()))
                .GetError()
                .GetCode());
        UNIT_ASSERT(f.Channel->Requests.empty());
    }

    Y_UNIT_TEST(PreservesChannelResultsWhenCompletionIsDelayed)
    {
        TFixture f;
        f.DelayRead();
        f.DelayWrite();
        TString buffer(2 * BlockSize, '?');
        TString data(2 * BlockSize, 'w');
        auto readRequest = MakeRead(buffer);
        auto writeRequest = MakeWrite(data);
        readRequest->MutableHeaders()->SetRequestTimeout(1);
        writeRequest->MutableHeaders()->SetRequestTimeout(1);
        auto read = f.Endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            readRequest);
        auto write = f.Endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            writeRequest);
        f.Run(0);
        f.Run(1);
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::MilliSeconds(1),
            f.Channel->Requests[0].Timeout);
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::MilliSeconds(1),
            f.Channel->Requests[1].Timeout);

        // The channel owns timeout handling. Once it delivers a result, the
        // endpoint must preserve that result even after the original timeout.
        std::this_thread::sleep_for(2ms);
        f.ReadCompletion.SetValue({});
        f.WriteCompletion.SetValue({});
        f.Executor->Run();
        UNIT_ASSERT(!HasError(Wait(read)));
        UNIT_ASSERT(!HasError(Wait(write)));
        UNIT_ASSERT_VALUES_EQUAL(TString(buffer.size(), 'r'), buffer);
    }

    Y_UNIT_TEST(TargetLimitsReadSizeBeforeCallingStorage)
    {
        TFixture f;
        f.Data.resize(MaxSubRequestSize + BlockSize, 'x');
        for (ui32 blocksCount: {
                 MaxSubRequestSize / BlockSize,
                 (MaxSubRequestSize / BlockSize) + 1,
             })
        {
            auto read = std::make_unique<TEvService::TEvReadBlocksRequest>();
            read->Record.SetDiskId("disk");
            read->Record.SetBlockSize(BlockSize);
            read->Record.SetBlocksCount(blocksCount);
            auto result =
                f.Channel->Request(std::move(read), TDuration::Seconds(1));
            f.Run(f.Channel->Requests.size() - 1);
            auto response = Wait(result);
            UNIT_ASSERT(!HasError(response.GetError()));
            auto* event =
                response.GetResult()->Get<TEvService::TEvReadBlocksResponse>();
            if (blocksCount == MaxSubRequestSize / BlockSize) {
                UNIT_ASSERT(!HasError(event->Record));
                UNIT_ASSERT_VALUES_EQUAL(1, event->GetPayloadCount());
                UNIT_ASSERT_VALUES_EQUAL(
                    MaxSubRequestSize,
                    event->GetPayload(0).GetSize());
            } else {
                UNIT_ASSERT_VALUES_EQUAL(
                    E_REJECTED,
                    event->Record.GetError().GetCode());
                UNIT_ASSERT_VALUES_EQUAL(0, event->GetPayloadCount());
            }
            UNIT_ASSERT_VALUES_EQUAL(1, f.Reads);
        }
    }

    Y_UNIT_TEST(TargetRejectsInvalidReadAndWriteBeforeCallingStorage)
    {
        TDataConfig config;
        config.MaxInflightRequests = 1;
        TFixture f({}, config);
        auto read = std::make_unique<TEvService::TEvReadBlocksRequest>();
        read->Record.SetDiskId("disk");
        read->Record.SetBlocksCount(Max<ui32>());
        read->Record.SetBlockSize(0);
        auto readResult =
            f.Channel->Request(std::move(read), TDuration::Seconds(1));
        NThreading::TFuture<NCompatProto::TZeroBlocksResponse> zero;
        readResult.Subscribe(
            [&](const auto& response)
            {
                Y_UNUSED(response);

                zero = f.Endpoint->ZeroBlocks(
                    MakeIntrusive<TCallContext>(),
                    MakeZero());
                f.Target->HandleRequest(std::make_unique<TTestIncomingRequest>(
                    f.Channel,
                    f.Channel->Take(1)));
            });
        f.Run(0);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, Wait(zero).GetError().GetCode());
        auto readResponse = Wait(readResult);
        UNIT_ASSERT(!HasError(readResponse.GetError()));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            readResponse.GetResult()
                ->Get<TEvService::TEvReadBlocksResponse>()
                ->Record.GetError()
                .GetCode());
        auto write = std::make_unique<TEvService::TEvWriteBlocksRequest>();
        write->Record.SetDiskId("disk");
        write->Record.SetBlockSize(BlockSize);
        write->Record.MutableBlocks()->AddBuffers("unaligned");
        auto writeResult =
            f.Channel->Request(std::move(write), TDuration::Seconds(1));
        f.Run(2);
        auto writeResponse = Wait(writeResult);
        UNIT_ASSERT(!HasError(writeResponse.GetError()));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            writeResponse.GetResult()
                ->Get<TEvService::TEvWriteBlocksResponse>()
                ->Record.GetError()
                .GetCode());
        UNIT_ASSERT_VALUES_EQUAL(0, f.Reads);
        UNIT_ASSERT_VALUES_EQUAL(0, f.Writes);
        UNIT_ASSERT_VALUES_EQUAL(0, f.Zeroes);
    }

    Y_UNIT_TEST(
        EndpointStopWaitsForResultContinuationAndRequestStopIsCallbackSafe)
    {
        TFixture f;
        auto future =
            f.Endpoint->ZeroBlocks(MakeIntrusive<TCallContext>(), MakeZero());
        auto entered = NThreading::NewPromise<void>();
        auto release = NThreading::NewPromise<void>();
        bool closedDuringCallback = false;
        std::future<void> delivery;
        std::future<void> stopping;
        Y_DEFER
        {
            release.TrySetValue();
            if (delivery.valid()) {
                delivery.wait();
            }
            if (stopping.valid()) {
                stopping.wait();
            }
        };
        future.Subscribe(
            [&](const auto& response)
            {
                Y_UNUSED(response);

                f.Endpoint->RequestStop();
                closedDuringCallback = f.Channel->WhenClosed().HasValue();
                entered.SetValue();
                release.GetFuture().GetValueSync();
            });
        delivery = std::async(std::launch::async, [&] { f.Run(0); });
        const bool started = entered.GetFuture().Wait(TDuration::Seconds(10));
        stopping = std::async(std::launch::async, [&] { f.Endpoint->Stop(); });
        const bool waits =
            stopping.wait_for(30ms) == std::future_status::timeout;
        release.SetValue();
        delivery.get();
        stopping.get();
        UNIT_ASSERT(started);
        UNIT_ASSERT(!closedDuringCallback);
        UNIT_ASSERT(waits);
    }

    Y_UNIT_TEST(DestroyedTargetRejectsQueuedRequest)
    {
        TFixture f;
        auto result =
            f.Endpoint->ZeroBlocks(MakeIntrusive<TCallContext>(), MakeZero());
        f.Target->HandleRequest(std::make_unique<TTestIncomingRequest>(
            f.Channel,
            f.Channel->Take(0)));
        std::weak_ptr<IDataTarget> weak = f.Target;
        f.Target.reset();
        UNIT_ASSERT(weak.expired());
        f.Executor->Run();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, Wait(result).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(0, f.Zeroes);
        UNIT_ASSERT(!f.Channel->Closing);
    }

    Y_UNIT_TEST(StartedWriteOutlivesTargetAndKeepsServiceAlive)
    {
        TFixture f;
        f.DelayWrite();
        TString data(2 * BlockSize, 'w');
        auto result = f.Endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeWrite(data));
        f.Run(0);
        std::weak_ptr<IDataTarget> weakTarget = f.Target;
        std::weak_ptr<IBlockStore> weakService = f.Service;
        f.Target.reset();
        f.Service.reset();
        UNIT_ASSERT(weakTarget.expired());
        UNIT_ASSERT(!weakService.expired());
        UNIT_ASSERT(f.DelayedWrite->Sglist.Acquire());
        f.WriteCompletion.SetValue({});
        f.Executor->Run();
        UNIT_ASSERT(!HasError(Wait(result)));
        UNIT_ASSERT(!f.DelayedWrite->Sglist.Acquire());
        UNIT_ASSERT(weakService.expired());
        UNIT_ASSERT(!f.Channel->Closing);
    }

    Y_UNIT_TEST(ReplyRejectionDoesNotCloseChannel)
    {
        for (bool admissionError: {false, true}) {
            TDataConfig config;
            config.MaxInflightRequests = 1;
            TFixture f({}, config);
            TString buffer(2 * BlockSize, '?');
            NThreading::TFuture<NCompatProto::TReadBlocksLocalResponse> read;
            if (admissionError) {
                f.DelayRead();
                read = f.Endpoint->ReadBlocksLocal(
                    MakeIntrusive<TCallContext>(),
                    MakeRead(buffer));
                f.Run(0);
            }
            const size_t index = admissionError ? 1 : 0;
            auto rejected = f.Endpoint->ZeroBlocks(
                MakeIntrusive<TCallContext>(),
                MakeZero());
            f.Target->HandleRequest(std::make_unique<TTestIncomingRequest>(
                f.Channel,
                f.Channel->Take(index),
                true));
            f.Executor->Run();
            UNIT_ASSERT(!f.Channel->Closing);
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                f.IncomingCounters.Read->ReplyErrors->Val());
            if (admissionError) {
                f.ReadCompletion.SetValue({});
                f.Executor->Run();
                UNIT_ASSERT(!HasError(Wait(read)));
            }
            auto next = f.Endpoint->ZeroBlocks(
                MakeIntrusive<TCallContext>(),
                MakeZero());
            f.Run(index + 1);
            UNIT_ASSERT(!HasError(Wait(next)));
            f.Channel->Fail(index, E_TIMEOUT);
            UNIT_ASSERT_VALUES_EQUAL(
                E_TIMEOUT,
                Wait(rejected).GetError().GetCode());
        }
    }

    Y_UNIT_TEST(TargetRequestStopFromStorageCallbackRejectsFurtherRequests)
    {
        TFixture f;
        f.Service->ZeroBlocksHandler = [&](const auto& request)
        {
            Y_UNUSED(request);

            ++f.Zeroes;
            f.Target->RequestStop();
            return NThreading::MakeFuture<NCompatProto::TZeroBlocksResponse>();
        };
        auto first =
            f.Endpoint->ZeroBlocks(MakeIntrusive<TCallContext>(), MakeZero());
        f.Run(0);
        UNIT_ASSERT(!HasError(Wait(first)));
        auto second =
            f.Endpoint->ZeroBlocks(MakeIntrusive<TCallContext>(), MakeZero());
        f.Run(1);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, Wait(second).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, f.Zeroes);
    }

    Y_UNIT_TEST(RealTcpHelloAndIcV2ExchangeBlockDataInBothDirections)
    {
        if (!NActors::TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        for (const auto [checksums, xdc]: std::array<std::pair<bool, bool>, 4>{
                 {{false, false}, {false, true}, {true, false}, {true, true}}})
        {
            TNetworkFixture f(checksums, xdc);
            constexpr size_t Count = 16;
            constexpr size_t PayloadBytes = 256_KB;
            std::array<TString, Count> payloads;
            std::array<
                std::array<
                    NThreading::TFuture<NCompatProto::TWriteBlocksResponse>,
                    Count>,
                2>
                writes;
            for (size_t i = 0; i < Count; ++i) {
                payloads[i] = TString(PayloadBytes, 'a' + i);
                payloads[i][0] = '\0';
                for (size_t peer = 0; peer < writes.size(); ++peer) {
                    auto request = MakeWrite(payloads[i]);
                    request->SetStartIndex(1 + i * PayloadBytes / BlockSize);
                    writes[peer][i] = f.Endpoints[peer]->WriteBlocksLocal(
                        MakeIntrusive<TCallContext>(),
                        request);
                }
            }
            for (auto& peer: writes) {
                for (const auto& future: peer) {
                    UNIT_ASSERT(!HasError(f.Pump(future)));
                }
            }
            std::array<std::array<TString, Count>, 2> buffers;
            std::array<
                std::array<
                    NThreading::TFuture<NCompatProto::TReadBlocksLocalResponse>,
                    Count>,
                2>
                reads;
            for (size_t i = 0; i < Count; ++i) {
                for (size_t peer = 0; peer < reads.size(); ++peer) {
                    buffers[peer][i] = TString(PayloadBytes, '?');
                    auto request = MakeRead(buffers[peer][i]);
                    request->SetStartIndex(1 + i * PayloadBytes / BlockSize);
                    reads[peer][i] = f.Endpoints[peer]->ReadBlocksLocal(
                        MakeIntrusive<TCallContext>(),
                        request);
                }
            }
            for (size_t peer = 0; peer < reads.size(); ++peer) {
                for (size_t i = 0; i < Count; ++i) {
                    UNIT_ASSERT(!HasError(f.Pump(reads[peer][i])));
                    UNIT_ASSERT_VALUES_EQUAL(payloads[i], buffers[peer][i]);
                }
                auto request = MakeZero();
                request->SetBlocksCount(PayloadBytes / BlockSize);
                UNIT_ASSERT(!HasError(f.Pump(f.Endpoints[peer]->ZeroBlocks(
                    MakeIntrusive<TCallContext>(),
                    request))));
                TString buffer(PayloadBytes, '?');
                UNIT_ASSERT(!HasError(f.Pump(f.Endpoints[peer]->ReadBlocksLocal(
                    MakeIntrusive<TCallContext>(),
                    MakeRead(buffer)))));
                UNIT_ASSERT_VALUES_EQUAL(TString(PayloadBytes, '\0'), buffer);
            }
        }
    }
}

}   // namespace NYdb::NBS::NBlockStore::NIcV2
