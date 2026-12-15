#include <library/cpp/unified_agent_client/backend.h>
#include <library/cpp/unified_agent_client/client_impl.h>
#include <library/cpp/unified_agent_client/grpc_io.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <contrib/libs/grpc/include/grpcpp/grpcpp.h>
#include <contrib/libs/grpc/include/grpc/grpc.h>

using namespace NUnifiedAgent;

namespace {
    struct TDummyCallback : public IIOCallback {
        std::atomic<bool> Completed{false};
        std::atomic<int> Refs{0};

        IIOCallback* Ref() override {
            Refs++;
            return this;
        }

        void OnIOCompleted(EIOStatus) override {
            Completed = true;
        }
    };
}

TEST(TGrpcBatch, CustomConvertersReceiveOnlyRegularRecords) {
    struct TPrefixConverter final : IRecordConverter {
        TClientMessage Convert(const TLogRecord& record) const override {
            return {TString("prefix:") + TString(record.Data, record.Len)};
        }
    };
    auto backend = MakeLogBackend(TClientParameters("unix:///dev/null"), {}, MakeHolder<TPrefixConverter>());
    EXPECT_EQ(dynamic_cast<IDeferredLogBackend*>(backend.Get()), nullptr);
}

TEST(TGrpcBatch, DeferFormattingUntilTheReceiverLimitIsKnown) {
    using TSession = NUnifiedAgent::NPrivate::TClientSession;
    TSession::TPendingMessage pending{};
    auto& message = pending.Message;
    message.Timestamp = TInstant::MicroSeconds(123);
    message.Meta = THashMap<TString, TString>{{"key", "value"}};
    const size_t overhead = SizeOf(message);
    message.DeferredPayload = std::make_shared<TDeferredPayload>(TDeferredPayload{
        .Size = 200, .Format = [](size_t limit) { return TString(limit, 'a'); },
    });
    pending.Size = SizeOf(message);
    ASSERT_EQ(pending.Size, overhead + 200);

    NUnifiedAgentProto::Request batch;
    TSession::TRequestBuilder large(batch, 1024, 300);
    ASSERT_FALSE(large.TryAddMessage(pending, 1).LimitExceeded);
    EXPECT_EQ(batch.GetDataBatch().GetPayload(0).size(), 200u);
    EXPECT_TRUE(large.TryAddMessage(pending, 2).LimitExceeded);
    EXPECT_EQ(batch.GetDataBatch().PayloadSize(), 1);

    // Check both sides of the protobuf length boundaries and sequence numbers
    // using different varint widths. The next payload byte must not fit.
    for (const size_t limit : {100, 127, 128, 129, 150, 200}) {
        for (const ui64 seqNo : {2ull, 128ull, 123456789012345ull}) {
            NUnifiedAgentProto::Request single;
            TSession::TRequestBuilder small(single, 1024, limit);
            ASSERT_FALSE(small.TryAddMessage(pending, seqNo).LimitExceeded);
            const auto& data = single.GetDataBatch();
            EXPECT_EQ(data.GetSeqNo(0), seqNo);
            EXPECT_EQ(data.GetTimestamp(0), 123u);
            EXPECT_EQ(data.GetMeta(0).GetValue(0), "value");
            EXPECT_EQ(small.GetSerializedRequestSize(), single.ByteSizeLong());
            EXPECT_EQ(small.GetRequestPayloadSize(), pending.Size);
            EXPECT_LE(single.ByteSizeLong(), limit);
            single.MutableDataBatch()->MutablePayload(0)->push_back('a');
            EXPECT_GT(single.ByteSizeLong(), limit);
        }
    }

    // Retry after reconnect with a larger receive limit.
    NUnifiedAgentProto::Request retry;
    TSession::TRequestBuilder reconnected(retry, 1024, 300);
    ASSERT_FALSE(reconnected.TryAddMessage(pending, 2).LimitExceeded);
    EXPECT_EQ(retry.GetDataBatch().GetPayload(0).size(), 200u);

    message.DeferredPayload.reset();
    message.Payload = TString(200, 'a');
    EXPECT_EQ(SizeOf(message), pending.Size);
    NUnifiedAgentProto::Request plainRequest;
    TSession::TRequestBuilder plain(plainRequest, 1024, 128);
    EXPECT_TRUE(plain.TryAddMessage(pending, 3).LimitExceeded);
    EXPECT_EQ(plainRequest.GetDataBatch().PayloadSize(), 0);
}

TEST(TGrpcBatch, FormattingFailureKeepsTheNextRecord) {
    using TSession = NUnifiedAgent::NPrivate::TClientSession;
    TSession::TPendingMessage pending{};
    pending.Message.Timestamp = TInstant::MicroSeconds(123);
    pending.Message.DeferredPayload = std::make_shared<TDeferredPayload>(TDeferredPayload{
        .Size = 10, .Format = [](size_t) -> TString { throw std::runtime_error("encoder failed"); },
    });
    pending.Size = SizeOf(pending.Message);
    NUnifiedAgentProto::Request batch;
    TSession::TRequestBuilder builder(batch, 1024, 1024);
    const auto result = builder.TryAddMessage(pending, 1);
    EXPECT_EQ(result.FormatError, "encoder failed");
    EXPECT_EQ(batch.GetDataBatch().PayloadSize(), 0);
    builder.ResetCounters();
    pending.Message.DeferredPayload.reset();
    pending.Message.Payload = "next";
    pending.Size = SizeOf(pending.Message);
    ASSERT_FALSE(builder.TryAddMessage(pending, 2).LimitExceeded);
    EXPECT_EQ(batch.GetDataBatch().GetPayload(0), "next");
    EXPECT_EQ(builder.GetSerializedRequestSize(), batch.ByteSizeLong());
}

class TGrpcTimerTest : public ::testing::Test {
protected:
    void SetUp() override {
        EnsureGrpcConfigured();
        grpc_init();
    }

    void TearDown() override {
        grpc_shutdown();
    }
};

TEST_F(TGrpcTimerTest, TestSetCancelFromExternalThread) {
    grpc::CompletionQueue cq;
    TAsyncJoiner joiner;
    auto cb = MakeHolder<TDummyCallback>();
    auto* cbPtr = cb.Get();
    cbPtr->Refs = 1; // Base ref

    TGrpcTimer timer(cq, std::move(cb), joiner);

    timer.Set(TInstant::Now() + TDuration::Seconds(10));

    void* tag;
    bool ok;

    switch (cq.AsyncNext(&tag, &ok, gpr_time_add(gpr_now(GPR_CLOCK_REALTIME), gpr_time_from_seconds(1, GPR_TIMESPAN)))) {
        case grpc::CompletionQueue::GOT_EVENT: {
            EXPECT_TRUE(ok);
            auto* iocb = static_cast<IIOCallback*>(tag);
            iocb->OnIOCompleted(EIOStatus::Ok);
            break;
        }
        case grpc::CompletionQueue::TIMEOUT:
            FAIL() << "Timeout waiting for CQ event";
        case grpc::CompletionQueue::SHUTDOWN:
            FAIL() << "CQ is shutdown";
    }

    EXPECT_FALSE(cbPtr->Completed.load());

    // Now the alarm is set, and the lambda is destroyed. The joiner should have its ref decremented.

    // Cancel the alarm via external thread
    timer.Cancel();

    // Pull the Cancel posted message
    switch (cq.AsyncNext(&tag, &ok, gpr_time_add(gpr_now(GPR_CLOCK_REALTIME), gpr_time_from_seconds(1, GPR_TIMESPAN)))) {
        case grpc::CompletionQueue::GOT_EVENT: {
            EXPECT_TRUE(ok);
            auto* iocb = static_cast<IIOCallback*>(tag);
            iocb->OnIOCompleted(EIOStatus::Ok); // Executes ApplyCancel + UnRef
            break;
        }
        default:
            FAIL() << "Expected event in CQ";
    }

    // Pull the actual grpc::Alarm completion since we canceled it
    switch (cq.AsyncNext(&tag, &ok, gpr_time_add(gpr_now(GPR_CLOCK_REALTIME), gpr_time_from_seconds(1, GPR_TIMESPAN)))) {
        case grpc::CompletionQueue::GOT_EVENT: {
            // ok might be false because the alarm was canceled
            auto* iocb = static_cast<IIOCallback*>(tag);
            iocb->OnIOCompleted(ok ? EIOStatus::Ok : EIOStatus::Error);
            break;
        }
        default:
            FAIL() << "Expected alarm completion event in CQ";
    }

    EXPECT_TRUE(cbPtr->Completed.load());

    joiner.Join().Wait();
}
