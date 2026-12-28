#include "test_service.h"

#include <gtest/gtest.h>

#include <yt/yt/core/rpc/authenticator.h>
#include <yt/yt/core/rpc/service_detail.h>
#include <yt/yt/core/rpc/stream.h>

#include <yt/yt/core/rpc/grpc/proto/grpc.pb.h>

#include <yt/yt/core/misc/error.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <yt/yt/core/tracing/trace_context.h>

#include <yt/yt/library/profiling/testing.h>

#include <library/cpp/yt/memory/blob.h>

#include <random>

namespace NYT::NRpc {

using namespace NConcurrency;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

static YT_DEFINE_LEAKY_GLOBAL(std::unique_ptr<TEvent>, Latch);
static YT_DEFINE_LEAKY_GLOBAL(std::atomic<int>, ConcurrentCalls);

////////////////////////////////////////////////////////////////////////////////

class TFakeAutenticator
    : public IAuthenticator
{
public:
    bool CanAuthenticate(const TAuthenticationContext& /*context*/) override
    {
        return true;
    }

    TFuture<TAuthenticationResult> AsyncAuthenticate(const TAuthenticationContext& /*context*/) override
    {
        return MakeFuture(TAuthenticationResult{
            .User = "authenticated-user",
        });
    }
};

////////////////////////////////////////////////////////////////////////////////

class TTestService
    : public ITestService
    , public TServiceBase
{
public:
    TTestService(
        IInvokerPtr invoker,
        bool secure,
        TTestCreateChannelCallback createChannel,
        IMemoryUsageTrackerPtr memoryUsageTracker,
        bool useAuthenticator)
        : TServiceBase(
            invoker,
            TTestProxy::GetDescriptor(),
            NLogging::TLogger("Main"),
            TServiceOptions{
                .MemoryUsageTracker = std::move(memoryUsageTracker),
                .Authenticator = useAuthenticator ? New<TFakeAutenticator>() : nullptr,
            })
        , Secure_(secure)
        , CreateChannel_(createChannel)
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(SomeCall));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(PassCall));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(AllocationCall));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(RegularAttachments));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(DirectPlacementAttachments)
            .SetRequestAttachmentsDptEnabled(true)
            .SetResponseAttachmentsDptEnabled(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(NullAndEmptyAttachments));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Compression));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(DoNothing));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(CustomMessageError));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(SlowCall)
            .SetCancelable(true)
            .SetConcurrencyLimit(10)
            .SetQueueSizeLimit(20)
            .SetConcurrencyByteLimit(10_MB)
            .SetQueueByteSizeLimit(20_MB));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(LatchedCall)
            .SetCancelable(true)
            .SetConcurrencyLimit(10)
            .SetQueueSizeLimit(20));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(SlowCanceledCall)
            .SetCancelable(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(RequestBytesThrottledCall));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(NoReply));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(FlakyCall));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(DelayedCall));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(RequireCoolFeature));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(StreamingEcho)
            .SetStreamingEnabled(true)
            .SetCancelable(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ServerStreamsAborted)
            .SetStreamingEnabled(true)
            .SetCancelable(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ServerNotReading)
            .SetStreamingEnabled(true)
            .SetCancelable(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ServerNotWriting)
            .SetStreamingEnabled(true)
            .SetCancelable(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(StreamingStatistics)
            .SetStreamingEnabled(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetTraceBaggage));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(CustomMetadata));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetChannelFailureError));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ManuallyCanceledByServer));
        // NB: NotRegisteredCall is not registered intentionally

        DeclareServerFeature(ETestFeature::Great);
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, SomeCall)
    {
        int a = request->a();
        context->AnnotateRequest()
            .With("A", a);
        response->set_b(a + 100);
        context->AnnotateResponse()
            .With("B", response->b());
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, PassCall)
    {
        context->AnnotateRequest();
        WriteAuthenticationIdentityToProto(response, context->GetAuthenticationIdentity());
        ToProto(response->mutable_mutation_id(), context->GetMutationId());
        response->set_retry(context->IsRetry());
        if (const auto& header = context->GetRequestHeader(); header.has_start_time()) {
            response->set_start_time(header.start_time());
        }
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, AllocationCall)
    {
        context->AnnotateRequest()
            .With("Size", request->size())
            .WithIf(request->wait_on_latch(), "WaitOnLatch", true);
        if (request->wait_on_latch()) {
            Latch()->Wait();
        }
        response->set_allocated_string(std::string("r", request->size()));
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, RegularAttachments)
    {
        for (const auto& attachment : request->Attachments()) {
            auto data = TBlob();
            data.Append(attachment);
            data.Append("_", 1);
            response->Attachments().push_back(TSharedRef::FromBlob(std::move(data)));
        }
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, DirectPlacementAttachments)
    {
        // Over a non-DPT-capable transport (e.g. TCP) the attachments are delivered
        // inline even though the method supports direct placement transfer, so no
        // transfer is handed to the service.
        EXPECT_FALSE(context->TryGetRequestAttachmentsTransfer());
        for (const auto& attachment : request->Attachments()) {
            auto data = TBlob();
            data.Append(attachment);
            data.Append("_", 1);
            response->Attachments().push_back(TSharedRef::FromBlob(std::move(data)));
        }
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, NullAndEmptyAttachments)
    {
        const auto& attachments = request->Attachments();
        EXPECT_EQ(2u, attachments.size());
        EXPECT_FALSE(attachments[0]);
        EXPECT_TRUE(attachments[1]);
        EXPECT_TRUE(attachments[1].Empty());
        response->Attachments() = attachments;
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, Compression)
    {
        auto requestCodecId = FromProto<NCompression::ECodec>(request->request_codec());
        auto serializedRequestBody = SerializeProtoToRefWithCompression(*request, requestCodecId);
        const auto& compressedRequestBody = context->GetRequestBody();
        EXPECT_TRUE(TRef::AreBitwiseEqual(serializedRequestBody, compressedRequestBody));

        const auto& attachments = request->Attachments();
        const auto& compressedAttachments = context->RequestAttachments();
        EXPECT_TRUE(attachments.size() == compressedAttachments.size());
        auto* requestCodec = NCompression::GetCodec(requestCodecId);
        for (int i = 0; i < std::ssize(attachments); ++i) {
            auto compressedAttachment = requestCodec->Compress(attachments[i]);
            EXPECT_TRUE(TRef::AreBitwiseEqual(compressedAttachments[i], compressedAttachment));
        }

        response->set_message(request->message());
        response->Attachments() = attachments;
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, DoNothing)
    {
        context->AnnotateRequest();
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, CustomMessageError)
    {
        context->AnnotateRequest();
        context->Reply(TError(NYT::EErrorCode(42), "Some Error"));
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, SlowCall)
    {
        context->AnnotateRequest();
        TDelayedExecutor::WaitForDuration(TDuration::Seconds(1));
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, LatchedCall)
    {
        context->AnnotateRequest()
            .WithFormat("WaitOnLatch", "%v", request->wait_on_latch());
        if (request->wait_on_latch()) {
            Latch()->Wait();
        }
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, SlowCanceledCall)
    {
        try {
            context->AnnotateRequest();
            TDelayedExecutor::WaitForDuration(TDuration::Max());
            context->Reply();
        } catch (const TFiberCanceledException&) {
            SlowCallCanceled_.Set();
            throw;
        }
    }

    void HandleRequest(
        std::unique_ptr<NProto::TRequestHeader> header,
        TSharedRefArray message,
        NBus::IBusPtr replyBus,
        NBus::IDirectPlacementTransferPtr requestAttachmentsTransfer) override
    {
        if (RequestTimeoutDisabled_.load()) {
            header->clear_timeout();
        }
        TServiceBase::HandleRequest(
            std::move(header),
            std::move(message),
            std::move(replyBus),
            std::move(requestAttachmentsTransfer));
    }

    void DisableRequestTimeout() override
    {
        RequestTimeoutDisabled_.store(true);
    }

    i64 GetErrorCodeCount(TStringBuf method, TErrorCode code) override
    {
        auto* methodInfo = GetMethodInfoOrThrow(method);
        const auto* counter = methodInfo->BasePerformanceCounters->ErrorCodeCounters.GetCounter(code);
        return NProfiling::TTesting::ReadCounter(*counter);
    }

    TFuture<void> GetSlowCallCanceled() const override
    {
        return SlowCallCanceled_.ToFuture();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, RequestBytesThrottledCall)
    {
        THROW_ERROR_EXCEPTION_UNLESS(ConcurrentCalls().fetch_add(1) == 0, "Too many concurrent calls on entry!");
        Sleep(TDuration::MilliSeconds(100));
        THROW_ERROR_EXCEPTION_UNLESS(ConcurrentCalls().fetch_sub(1) == 1, "Too many concurrent calls on exit!");

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, NoReply)
    { }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, StreamingEcho)
    {
        context->AnnotateRequest()
            .With("Delayed", request->delayed());

        bool delayed = request->delayed();
        std::vector<TSharedRef> receivedData;

        ssize_t totalSize = 0;
        while (true) {
            auto data = WaitFor(request->GetAttachmentsStream()->Read())
                .ValueOrThrow();
            if (!data) {
                break;
            }
            totalSize += data.size();

            if (delayed) {
                receivedData.push_back(data);
            } else {
                WaitFor(response->GetAttachmentsStream()->Write(data))
                    .ThrowOnError();
            }
        }

        if (delayed) {
            for (const auto& data : receivedData) {
                WaitFor(response->GetAttachmentsStream()->Write(data))
                    .ThrowOnError();
            }
        }

        WaitFor(response->GetAttachmentsStream()->Close())
            .ThrowOnError();

        response->set_total_size(totalSize);
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, ServerStreamsAborted)
    {
        context->AnnotateRequest();

        auto promise = NewPromise<void>();
        context->SubscribeCanceled(BIND([=] (const TError&) mutable {
            promise.Set();
        }));

        promise
            .ToFuture()
            .BlockingGet()
            .ThrowOnError();

        EXPECT_THROW({
            response->GetAttachmentsStream()->Write(TSharedMutableRef::Allocate(100))
                .BlockingGet()
                .ThrowOnError();
        }, TErrorException);

        EXPECT_THROW({
            request->GetAttachmentsStream()->Read()
                .BlockingGet()
                .ThrowOnError();
        }, TErrorException);

        ServerStreamsAborted_.Set();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, ServerNotReading)
    {
        context->AnnotateRequest();

        WaitFor(context->GetRequestAttachmentsStream()->Read())
            .ThrowOnError();

        try {
            auto sleep = request->sleep();
            if (sleep) {
                TDelayedExecutor::WaitForDuration(TDuration::Seconds(1));
            }

            WaitFor(context->GetRequestAttachmentsStream()->Read())
                .ThrowOnError();
            context->Reply();
        } catch (const TFiberCanceledException&) {
            SlowCallCanceled_.Set();
            throw;
        }
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, ServerNotWriting)
    {
        context->AnnotateRequest();

        auto data = TSharedRef::FromString(std::string("abacaba"));
        WaitFor(context->GetResponseAttachmentsStream()->Write(data))
            .ThrowOnError();

        try {
            auto sleep = request->sleep();
            if (sleep) {
                TDelayedExecutor::WaitForDuration(TDuration::Seconds(1));
            }

            WaitFor(context->GetResponseAttachmentsStream()->Close())
                .ThrowOnError();
            context->Reply();
        } catch (const TFiberCanceledException&) {
            SlowCallCanceled_.Set();
            throw;
        }
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, StreamingStatistics)
    {
        int remainingBlockCount = request->block_count();
        HandleInputStreamingRequest(
            context,
            [&] {
                if (remainingBlockCount == 0) {
                    return TSharedRef();
                }
                --remainingBlockCount;
                return TSharedRef::FromString(std::string("abacaba"));
            },
            [&] {
                StreamingStatistics_.Set(*context->GetResponseAttachmentsStreamStatistics());
            });
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, FlakyCall)
    {
        static std::atomic<int> callCount;

        context->AnnotateRequest();

        if (callCount.fetch_add(1) % 2) {
            context->Reply();
        } else {
            context->Reply(TError(NRpc::EErrorCode::TransportError, "Flaky call iteration"));
        }
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, DelayedCall)
    {
        context->AnnotateRequest();
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, RequireCoolFeature)
    {
        context->AnnotateRequest();
        context->ValidateClientFeature(ETestFeature::Cool);
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, GetTraceBaggage)
    {
        context->AnnotateRequest();
        auto* traceContext = NTracing::TryGetCurrentTraceContext();
        response->set_baggage(ToProto(NYson::ConvertToYsonString(traceContext->UnpackBaggage())));
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, CustomMetadata)
    {
        auto customMetadataExt = context->GetRequestHeader().GetExtension(NRpc::NProto::TCustomMetadataExt::custom_metadata_ext);
        for (const auto& [key, value] : customMetadataExt.entries()) {
            (*response->mutable_parsed_custom_metadata())[key] = value;
        }
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, GetChannelFailureError)
    {
        context->AnnotateRequest();

        if (request->has_redirection_address()) {
            YT_VERIFY(CreateChannel_);
            TTestProxy proxy(CreateChannel_(request->redirection_address()));
            auto req = proxy.GetChannelFailureError();
            context->ReplyFrom(req->Invoke().AsVoid());
        } else {
            TError channelFailureError(NRpc::EErrorCode::Unavailable, "Test channel failure error");
            YT_VERIFY(IsChannelFailureError(channelFailureError));
            context->Reply(channelFailureError);
        }
    }

    DECLARE_RPC_SERVICE_METHOD(NTestRpc, ManuallyCanceledByServer)
    {
        context->AnnotateRequest();
        context->Cancel();
    }

    TFuture<void> GetServerStreamsAborted() const override
    {
        return ServerStreamsAborted_.ToFuture();
    }

    TFuture<TAttachmentsOutputStreamStatistics> GetStreamingStatistics() const override
    {
        return StreamingStatistics_.ToFuture();
    }

private:
    const bool Secure_;
    const TTestCreateChannelCallback CreateChannel_;

    std::atomic<bool> RequestTimeoutDisabled_ = false;

    TPromise<void> SlowCallCanceled_ = NewPromise<void>();
    TPromise<void> ServerStreamsAborted_ = NewPromise<void>();
    TPromise<TAttachmentsOutputStreamStatistics> StreamingStatistics_ = NewPromise<TAttachmentsOutputStreamStatistics>();


    void BeforeInvoke(IServiceContext* context) override
    {
        TServiceBase::BeforeInvoke(context);
        if (Secure_) {
            const auto& ext = context->GetRequestHeader().GetExtension(NGrpc::NProto::TSslCredentialsExt::ssl_credentials_ext);
            EXPECT_EQ("localhost", ext.peer_identity());
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

ITestServicePtr CreateTestService(
    IInvokerPtr invoker,
    bool secure,
    TTestCreateChannelCallback createChannel,
    IMemoryUsageTrackerPtr memoryUsageTracker,
    bool useAuthenticator)
{
    return New<TTestService>(
        invoker,
        secure,
        createChannel,
        std::move(memoryUsageTracker),
        useAuthenticator);
}

////////////////////////////////////////////////////////////////////////////////

void ReleaseLatchedCalls()
{
    if (!Latch()) {
        return;
    }

    Latch()->NotifyAll();
}

void MaybeInitLatch()
{
    if (!Latch()) {
        Latch() = std::make_unique<TEvent>();
    }
}

void ResetLatch()
{
    if (Latch()) {
        Latch().reset();
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NRpc
