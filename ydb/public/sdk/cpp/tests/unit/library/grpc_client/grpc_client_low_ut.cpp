#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_client_low.h>

#include <grpcpp/generic/async_generic_service.h>
#include <grpcpp/generic/generic_stub.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/scope.h>
#include <util/system/event.h>

using namespace NYdbGrpc;

class TTestStub {
public:
    std::shared_ptr<grpc::ChannelInterface> ChannelInterface;
    TTestStub(std::shared_ptr<grpc::ChannelInterface> channelInterface)
        : ChannelInterface(channelInterface)
    {}

    std::unique_ptr<grpc::GenericClientAsyncReaderWriter> Open(grpc::ClientContext* context, grpc::CompletionQueue* queue, void* tag) {
        UNIT_ASSERT_C(ChannelInterface, "A closed channel submitted an RPC");
        auto stream = grpc::GenericStub(ChannelInterface).PrepareCall(context, "/test.Stream/Idle", queue);
        stream->StartCall(tag);
        return stream;
    }

    std::unique_ptr<grpc::ClientAsyncReader<grpc::ByteBuffer>> OpenRead(grpc::ClientContext* context,
        const grpc::ByteBuffer& request, grpc::CompletionQueue* queue, void* tag) {
        const grpc::internal::RpcMethod method("/test.Stream/Idle", grpc::internal::RpcMethod::SERVER_STREAMING);
        return std::unique_ptr<grpc::ClientAsyncReader<grpc::ByteBuffer>>(
            grpc::internal::ClientAsyncReaderFactory<grpc::ByteBuffer>::Create(ChannelInterface.get(), queue, method, context, request, true, tag));
    }
};

namespace NYdbGrpc::inline Dev {

struct TStreamRequestReadWriteProcessorTestAccess {
    template<typename TProcessor>
    static void SetStream(TProcessor& processor, typename TProcessor::TAsyncReaderWriterPtr stream) {
        processor.Stream = std::move(stream);
        processor.Started = true;
        processor.ConnectedCallback = nullptr;
    }
};

// The processor already grants TServiceConnection access to its queue and completion handler.
template <>
class TServiceConnection<TTestStub> {
public:
    static void CheckDroppedWriteLifetime(bool finishOk) {
        using TProcessor = TStreamRequestReadWriteProcessor<TTestStub, grpc::ByteBuffer, grpc::ByteBuffer>;
        size_t destroyed = 0;
        size_t callbacks = 0;
        char data = 0;
        auto processor = MakeIntrusive<TProcessor>([](TGrpcStatus&&, TProcessor::TBase::TPtr) {});
        for (size_t i = 0; i != 3; ++i) {
            grpc::Slice slice(&data, sizeof(data), [](void* counter) {
                ++*static_cast<size_t*>(counter);
            }, &destroyed);
            grpc::ByteBuffer request(&slice, 1);
            auto& item = processor->WriteQueue.emplace_back();
            item.Request.Swap(&request);
            item.Callback = [&, expected = i + 1](TGrpcStatus&& status) {
                UNIT_ASSERT(!status.Ok());
                UNIT_ASSERT_VALUES_EQUAL(destroyed, expected);
                UNIT_ASSERT_VALUES_EQUAL(++callbacks, expected);
            };
        }
        UNIT_ASSERT_VALUES_EQUAL(destroyed, 0);
        processor->OnFinished(finishOk);
        UNIT_ASSERT_VALUES_EQUAL(destroyed, 3);
        UNIT_ASSERT_VALUES_EQUAL(callbacks, 3);
    }
};

} // namespace NYdbGrpc::inline Dev

namespace {

struct TTestMessage {
    int Value = 0;

    void Swap(TTestMessage* other) {
        std::swap(Value, other->Value);
    }
};

class TTestAsyncReaderWriter final
    : public grpc::ClientAsyncReaderWriterInterface<TTestMessage, TTestMessage>
{
public:
    void StartCall(void*) override {
    }

    void ReadInitialMetadata(void*) override {
    }

    void Finish(grpc::Status* status, void* tag) override {
        FinishStatus = status;
        FinishTag = tag;
    }

    void Write(const TTestMessage& message, void* tag) override {
        WrittenValues.push_back(message.Value);
        WriteTag = tag;
    }

    void Write(const TTestMessage&, grpc::WriteOptions, void*) override {
        Y_ABORT("Unexpected Write with options");
    }

    void Read(TTestMessage*, void*) override {
        Y_ABORT("Unexpected Read");
    }

    void WritesDone(void* tag) override {
        WritesDoneTag = tag;
        ++WritesDoneCalls;
    }

    void CompleteWrite(bool ok) {
        Complete(WriteTag, ok);
    }

    void CompleteWritesDone(bool ok) {
        Complete(WritesDoneTag, ok);
    }

    void CompleteFinish(const grpc::Status& status, bool ok = true) {
        UNIT_ASSERT(FinishStatus);
        *FinishStatus = status;
        Complete(FinishTag, ok);
    }

    std::vector<int> WrittenValues;
    size_t WritesDoneCalls = 0;

private:
    static void Complete(void*& tag, bool ok) {
        UNIT_ASSERT(tag);
        auto* event = static_cast<IQueueClientEvent*>(std::exchange(tag, nullptr));
        event->Execute(ok);
        event->Destroy();
    }

private:
    grpc::Status* FinishStatus = nullptr;
    void* WriteTag = nullptr;
    void* WritesDoneTag = nullptr;
    void* FinishTag = nullptr;
};

using TTestProcessor = TStreamRequestReadWriteProcessor<TTestStub, TTestMessage, TTestMessage>;

struct TProcessorFixture {
    TProcessorFixture()
        : Processor(MakeIntrusive<TTestProcessor>([](TGrpcStatus&&, auto) {}))
    {
        auto stream = std::make_unique<TTestAsyncReaderWriter>();
        Stream = stream.get();
        TStreamRequestReadWriteProcessorTestAccess::SetStream(*Processor, std::move(stream));
    }

    TIntrusivePtr<TTestProcessor> Processor;
    TTestAsyncReaderWriter* Stream = nullptr;
};

} // anonymous namespace

Y_UNIT_TEST_SUITE(StreamWriteTests) {
    Y_UNIT_TEST(DroppedRequestsAreReleasedBeforeCallbacks) {
        TServiceConnection<TTestStub>::CheckDroppedWriteLifetime(false);
        TServiceConnection<TTestStub>::CheckDroppedWriteLifetime(true);
    }
}

Y_UNIT_TEST_SUITE(ChannelPoolTests) {
    Y_UNIT_TEST(UnusedStubsHoldersDeletion) {
        TGRpcClientConfig clientConfig("invalid_host:invalid_port");
        TTcpKeepAliveSettings tcpKeepAliveSettings =
        {
            true,
            30, // NYdb::TCP_KEEPALIVE_IDLE, unused in UT, but is necessary in constructor
            5, // NYdb::TCP_KEEPALIVE_COUNT, unused in UT, but is necessary in constructor
            10 // NYdb::TCP_KEEPALIVE_INTERVAL, unused in UT, but is necessary in constructor
        };
        auto channelPool = TChannelPool(tcpKeepAliveSettings, TDuration::MilliSeconds(250), true);
        std::vector<std::weak_ptr<grpc::ChannelInterface>> ChannelInterfacesWeak;

        {
            std::vector<std::shared_ptr<TTestStub>> stubsHoldersShared;
            auto storeStubsHolders = [&](TStubsHolder& stubsHolder) {
                stubsHoldersShared.emplace_back(stubsHolder.GetOrCreateStub<TTestStub>());
                ChannelInterfacesWeak.emplace_back((*stubsHoldersShared.rbegin())->ChannelInterface);
                return;
            };
            for (int i = 0; i < 10; ++i) {
                channelPool.GetStubsHolderLocked(
                    ToString(i),
                    clientConfig,
                    storeStubsHolders
                );
            }
        }

        auto now = Now();
        while (Now() < now + TDuration::MilliSeconds(500)){
            Sleep(TDuration::MilliSeconds(100));
        }

        channelPool.DeleteExpiredStubsHolders();

        bool allDeleted = true;
        for (auto i = ChannelInterfacesWeak.begin(); i != ChannelInterfacesWeak.end(); ++i) {
            allDeleted = allDeleted && i->expired();
        }

        // assertion is made for channel interfaces instead of stubs, because after stub deletion
        // TStubsHolder has the only shared_ptr for channel interface.
        UNIT_ASSERT_C(allDeleted, "expired stubsHolders were not deleted after timeout");

    }
} // ChannelPoolTests ut suite

Y_UNIT_TEST_SUITE(ChannelRetirementTests) {
    struct TService {
        using Stub = TTestStub;

        static std::unique_ptr<Stub> NewStub(std::shared_ptr<grpc::ChannelInterface> channel) {
            return std::make_unique<Stub>(std::move(channel));
        }
    };

    Y_UNIT_TEST(RetainedServiceRejectsNewCallAfterChannelClose) {
        TGRpcClientLow client(1);
        auto lifetime = std::make_shared<TChannelLifetime>(false);
        auto connection = [&] {
            TStubsHolder holder(nullptr);
            return client.CreateEndpointServiceConnection<TService>(holder, lifetime);
        }();

        UNIT_ASSERT(!lifetime->Calls.stop_possible());
        lifetime->Retired = true;
        UNIT_ASSERT(!client.CreateEndpointServiceConnection<TService>(TGRpcClientConfig("localhost:0"), lifetime));
        TGrpcStatus result;
        connection->DoStreamRequest<grpc::ByteBuffer, grpc::ByteBuffer>([&](TGrpcStatus&& status, auto stream) {
            result = std::move(status);
            UNIT_ASSERT(!stream);
        }, &TTestStub::Open);
        UNIT_ASSERT(result.IsUnavailableBeforeSend());
        UNIT_ASSERT_STRING_CONTAINS(result.Msg, "before the request was sent");
        result = grpc::Status(grpc::StatusCode::UNAVAILABLE, result.Msg);
        UNIT_ASSERT(!result.IsUnavailableBeforeSend());
    }

    Y_UNIT_TEST(RetirementDuringContextCreationRejectsTheCall) {
        struct TRetiringProvider : IQueueClientContextProvider {
            TGRpcClientLow Client{1};
            std::shared_ptr<TChannelLifetime> Lifetime = std::make_shared<TChannelLifetime>(false);

            IQueueClientContextPtr CreateContext() override {
                auto context = Client.CreateContext();
                Lifetime->Retired = true;
                return context;
            }
        } provider;
        TStubsHolder holder(nullptr);
        auto connection = provider.Client.CreateEndpointServiceConnection<TService>(holder, provider.Lifetime);
        TGrpcStatus result;
        connection->DoStreamRequest<grpc::ByteBuffer, grpc::ByteBuffer>([&](TGrpcStatus&& status, auto stream) {
            result = std::move(status);
            UNIT_ASSERT(!stream);
        }, &TTestStub::Open, {}, &provider);
        UNIT_ASSERT(provider.Lifetime->Retired.load());
        UNIT_ASSERT(result.IsUnavailableBeforeSend());
    }

    Y_UNIT_TEST(CallerCancellationWinsOverEndpointRetirement) {
        TGRpcClientLow client(1);
        auto lifetime = std::make_shared<TChannelLifetime>(false);
        TStubsHolder holder(nullptr);
        auto connection = client.CreateEndpointServiceConnection<TService>(holder, lifetime);
        lifetime->Retired = true;

        auto checkCancelled = [&](IQueueClientContextProvider* provider) {
            TGrpcStatus result;
            connection->DoStreamRequest<grpc::ByteBuffer, grpc::ByteBuffer>([&](TGrpcStatus&& status, auto stream) {
                result = std::move(status);
                UNIT_ASSERT(!stream);
            }, &TTestStub::Open, {}, provider);
            UNIT_ASSERT_VALUES_EQUAL(result.GRpcStatusCode, static_cast<int>(grpc::StatusCode::CANCELLED));
        };
        auto parent = client.CreateContext();
        parent->Cancel();
        checkCancelled(parent.get());
        parent.reset();
        client.Stop();
        checkCancelled(&client);
    }

    Y_UNIT_TEST(RetiredCacheEntryCannotBeReacquired) {
        const TGRpcClientConfig config("localhost:0");
        TChannelPool pool(TTcpKeepAliveSettings{});
        TChannelLifetime removed(false), other(false);
        std::weak_ptr<grpc::ChannelInterface> oldChannel, otherChannel;
        pool.GetStubsHolderLocked(removed.CacheKey, config, [&](TStubsHolder& holder) {
            oldChannel = holder.GetOrCreateStub<TTestStub>()->ChannelInterface;
        }, &removed);
        pool.GetStubsHolderLocked(other.CacheKey, config, [&](TStubsHolder& holder) {
            otherChannel = holder.GetOrCreateStub<TTestStub>()->ChannelInterface;
        }, &other);
        removed.Retired = true;
        auto unexpected = [](TStubsHolder&) { UNIT_FAIL("Retired cache entry acquired"); };
        pool.GetStubsHolderLocked(removed.CacheKey, config, unexpected, &removed);
        pool.DeleteChannel(removed.CacheKey);
        pool.GetStubsHolderLocked(removed.CacheKey, config, unexpected, &removed);
        UNIT_ASSERT(oldChannel.expired());
        UNIT_ASSERT(!otherChannel.expired());
    }

    class TIdleService final : public grpc::CallbackGenericService {
        grpc::ServerGenericBidiReactor* CreateReactor(grpc::GenericCallbackServerContext*) override {
            class TIdleStream final : public grpc::ServerGenericBidiReactor {
            public:
                TIdleStream() { StartRead(&Request_); }

            private:
                void OnCancel() override { Finish(grpc::Status::CANCELLED); }
                void OnDone() override { delete this; }

                grpc::ByteBuffer Request_;
            };
            return new TIdleStream;
        }
    };

    Y_UNIT_TEST(ClosingChannelFinishesAnIdleStream) {
        TIdleService idleService;
        auto server = grpc::ServerBuilder().RegisterCallbackGenericService(&idleService).BuildAndStart();
        UNIT_ASSERT(server);
        TManualEvent opened, finished;
        IStreamRequestReadWriteProcessor<grpc::ByteBuffer, grpc::ByteBuffer>::TPtr stream;
        TGrpcStatus result;
        TGRpcClientLow client(1);
        Y_DEFER { client.Stop(true); };
        auto lifetime = std::make_shared<TChannelLifetime>(true);
        TStubsHolder holder(server->InProcessChannel({}));
        auto connection = client.CreateEndpointServiceConnection<TService>(holder, lifetime);
        connection->DoStreamRequest<grpc::ByteBuffer, grpc::ByteBuffer>([&](TGrpcStatus&&, auto value) {
            stream = std::move(value);
            opened.Signal();
        }, &TTestStub::Open);
        UNIT_ASSERT(opened.WaitT(TDuration::Seconds(10)));
        UNIT_ASSERT(stream);
        stream->AddFinishedCallback([&](TGrpcStatus&& status) {
            result = std::move(status);
            finished.Signal();
        });
        lifetime->Retired = true;
        UNIT_ASSERT(!finished.WaitT(TDuration::Zero()));
        lifetime->Calls.request_stop();
        UNIT_ASSERT(finished.WaitT(TDuration::Seconds(10)));
        UNIT_ASSERT_VALUES_EQUAL(result.GRpcStatusCode, static_cast<int>(grpc::StatusCode::CANCELLED));
    }

    Y_UNIT_TEST(FinishWhileChannelCloseIsFinishingAnIdleReader) {
        TIdleService idleService;
        auto server = grpc::ServerBuilder().RegisterCallbackGenericService(&idleService).BuildAndStart();
        UNIT_ASSERT(server);
        auto lifetime = std::make_shared<TChannelLifetime>(true);
        TManualEvent finished;
        TGrpcStatus result;
        bool connected = false;
        TGRpcClientLow client(1);
        Y_DEFER { client.Stop(true); };
        TStubsHolder holder(server->InProcessChannel({}));
        auto connection = client.CreateEndpointServiceConnection<TService>(holder, lifetime);
        grpc::Slice slice("open", 4);
        grpc::ByteBuffer request(&slice, 1);
        connection->DoStreamRequest<grpc::ByteBuffer, grpc::ByteBuffer>(request, [&](TGrpcStatus&& status, auto stream) {
            if (!stream) {
                result = std::move(status);
                finished.Signal();
                return;
            }
            connected = true;
            lifetime->Retired = true;
            lifetime->Calls.request_stop();
            // The sole completion worker cannot deliver cancellation's Finish until this callback returns.
            stream->Finish([&](TGrpcStatus&& status) {
                result = std::move(status);
                finished.Signal();
            });
        }, &TTestStub::OpenRead);
        UNIT_ASSERT(finished.WaitT(TDuration::Seconds(10)));
        UNIT_ASSERT_C(connected, result.Msg);
        UNIT_ASSERT_VALUES_EQUAL(result.GRpcStatusCode, static_cast<int>(grpc::StatusCode::CANCELLED));
    }
}

Y_UNIT_TEST_SUITE(StreamRequestReadWriteProcessorTests) {
    Y_UNIT_TEST(RejectsOperationsQueuedAfterWritesDone) {
        TProcessorFixture fixture;
        std::vector<TGrpcStatus> firstWriteStatuses;
        std::vector<TGrpcStatus> writesDoneStatuses;
        std::vector<TGrpcStatus> lateWriteStatuses;
        std::vector<TGrpcStatus> repeatedWritesDoneStatuses;

        fixture.Processor->Write(TTestMessage{1}, [&](TGrpcStatus&& status) {
            firstWriteStatuses.push_back(std::move(status));
        });
        fixture.Processor->WritesDone([&](TGrpcStatus&& status) {
            writesDoneStatuses.push_back(std::move(status));
        });
        fixture.Processor->Write(TTestMessage{2}, [&](TGrpcStatus&& status) {
            lateWriteStatuses.push_back(std::move(status));
        });
        fixture.Processor->WritesDone([&](TGrpcStatus&& status) {
            repeatedWritesDoneStatuses.push_back(std::move(status));
        });

        UNIT_ASSERT_VALUES_EQUAL(fixture.Stream->WrittenValues.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Stream->WrittenValues.front(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Stream->WritesDoneCalls, 0);
        UNIT_ASSERT_VALUES_EQUAL(lateWriteStatuses.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(lateWriteStatuses.front().GRpcStatusCode, static_cast<int>(grpc::StatusCode::FAILED_PRECONDITION));
        UNIT_ASSERT_VALUES_EQUAL(repeatedWritesDoneStatuses.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(repeatedWritesDoneStatuses.front().GRpcStatusCode, static_cast<int>(grpc::StatusCode::FAILED_PRECONDITION));

        fixture.Stream->CompleteWrite(true);
        UNIT_ASSERT_VALUES_EQUAL(firstWriteStatuses.size(), 1);
        UNIT_ASSERT(firstWriteStatuses.front().Ok());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Stream->WritesDoneCalls, 1);

        fixture.Stream->CompleteWritesDone(true);
        UNIT_ASSERT_VALUES_EQUAL(writesDoneStatuses.size(), 1);
        UNIT_ASSERT(writesDoneStatuses.front().Ok());
    }

    Y_UNIT_TEST(DeliversWritesDoneFailureAfterFinish) {
        TProcessorFixture fixture;
        std::vector<TGrpcStatus> writesDoneStatuses;
        std::vector<TGrpcStatus> finishStatuses;

        fixture.Processor->WritesDone([&](TGrpcStatus&& status) {
            writesDoneStatuses.push_back(std::move(status));
        });
        fixture.Stream->CompleteWritesDone(false);
        UNIT_ASSERT(writesDoneStatuses.empty());

        fixture.Processor->Finish([&](TGrpcStatus&& status) {
            finishStatuses.push_back(std::move(status));
        });
        fixture.Stream->CompleteFinish(grpc::Status(grpc::StatusCode::INTERNAL, "half-close failed"));

        UNIT_ASSERT_VALUES_EQUAL(writesDoneStatuses.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(writesDoneStatuses.front().GRpcStatusCode, static_cast<int>(grpc::StatusCode::INTERNAL));
        UNIT_ASSERT_VALUES_EQUAL(finishStatuses.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(finishStatuses.front().GRpcStatusCode, static_cast<int>(grpc::StatusCode::INTERNAL));
    }

    Y_UNIT_TEST(CancelWhileWritesDoneIsInFlight) {
        TProcessorFixture fixture;
        std::vector<TGrpcStatus> writesDoneStatuses;

        fixture.Processor->WritesDone([&](TGrpcStatus&& status) {
            writesDoneStatuses.push_back(std::move(status));
        });
        fixture.Processor->Cancel();
        fixture.Stream->CompleteWritesDone(false);
        fixture.Stream->CompleteFinish(grpc::Status(grpc::StatusCode::CANCELLED, "cancelled"));

        UNIT_ASSERT_VALUES_EQUAL(writesDoneStatuses.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(writesDoneStatuses.front().GRpcStatusCode, static_cast<int>(grpc::StatusCode::CANCELLED));
    }
} // StreamRequestReadWriteProcessorTests suite
