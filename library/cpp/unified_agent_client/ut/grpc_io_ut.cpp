#include <library/cpp/unified_agent_client/backend.h>
#include <library/cpp/unified_agent_client/client_impl.h>
#include <library/cpp/unified_agent_client/grpc_io.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <contrib/libs/grpc/include/grpcpp/grpcpp.h>
#include <contrib/libs/grpc/include/grpc/grpc.h>

using namespace NUnifiedAgent;

namespace {
    TDeferredPayload Deferred(size_t size, std::function<TString(size_t)> format) {
        return {size, std::make_shared<const TDeferredPayload::TFormatter>(
            [format = std::move(format)](TStringBuf, size_t, size_t limit) { return format(limit); })};
    }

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
    message.DeferredPayload = Deferred(200, [](size_t limit) { return TString(limit, 'a'); });
    pending.Size = SizeOf(message);
    ASSERT_EQ(pending.Size, overhead + 200);

    NUnifiedAgentProto::Request batch;
    TSession::TReceiveLimit receiver;
    receiver.Update(300, 1);
    TSession::TRequestBuilder large(batch, 1024, receiver);
    ASSERT_FALSE(large.TryAddMessage(pending, 1).LimitExceeded);
    EXPECT_EQ(batch.GetDataBatch().GetPayload(0).size(), 200u);
    EXPECT_TRUE(large.TryAddMessage(pending, 2).LimitExceeded);
    EXPECT_EQ(batch.GetDataBatch().PayloadSize(), 1);

    // Check both sides of the protobuf length boundaries and sequence numbers
    // using different varint widths. The next payload byte must not fit.
    for (const size_t limit : {100, 127, 128, 129, 150, 200}) {
        for (const ui64 seqNo : {2ull, 128ull, 123456789012345ull}) {
            NUnifiedAgentProto::Request single;
            receiver.Update(limit, seqNo);
            TSession::TRequestBuilder small(single, 1024, receiver);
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
    receiver.Update(300, 2);
    TSession::TRequestBuilder reconnected(retry, 1024, receiver);
    ASSERT_FALSE(reconnected.TryAddMessage(pending, 2).LimitExceeded);
    EXPECT_EQ(retry.GetDataBatch().GetPayload(0).size(), 200u);

    message.DeferredPayload = {};
    message.Payload = TString(200, 'a');
    EXPECT_EQ(SizeOf(message), pending.Size);
    NUnifiedAgentProto::Request plainRequest;
    receiver.Update(128, 3);
    TSession::TRequestBuilder plain(plainRequest, 1024, receiver);
    EXPECT_TRUE(plain.TryAddMessage(pending, 3).LimitExceeded);
    EXPECT_EQ(plainRequest.GetDataBatch().PayloadSize(), 0);
}

TEST(TGrpcBatch, KeepTheLastKnownReceiveLimitSeparateFromTheRawBudget) {
    using TSession = NUnifiedAgent::NPrivate::TClientSession;
    constexpr size_t limit = 256;
    auto makeMessage = [](size_t bytes, bool deferred) {
        TSession::TPendingMessage pending{};
        auto& message = pending.Message;
        message.Timestamp = TInstant::Now();
        const auto size = bytes - SizeOf(message);
        if (deferred) {
            message.DeferredPayload = Deferred(size, [](size_t available) { return TString(available, 'a'); });
        } else {
            message.Payload = TString(size, 'b');
        }
        pending.Size = SizeOf(message);
        return pending;
    };

    TSession::TReceiveLimit receiver;
    auto wireSize = [&](TFMaybe<size_t> advertised, ui64 seqNo = 1, bool deferred = true) {
        receiver.Update(advertised, seqNo);
        NUnifiedAgentProto::Request single;
        TSession::TRequestBuilder builder(single, limit, receiver);
        EXPECT_FALSE(builder.TryAddMessage(makeMessage(limit, deferred), seqNo).LimitExceeded);
        return single.ByteSizeLong();
    };
    const auto full = wireSize(Nothing());
    EXPECT_GT(full, limit);
    EXPECT_EQ(wireSize(128), 128u);
    EXPECT_EQ(wireSize(Nothing()), full);
    // Keep the previous advertisement as a batching hint only. A receiver
    // omitting it may accept a complete record that the old one could not.
    NUnifiedAgentProto::Request pair;
    TSession::TRequestBuilder split(pair, limit, receiver);
    ASSERT_FALSE(split.TryAddMessage(makeMessage(80, true), 1).LimitExceeded);
    EXPECT_TRUE(split.TryAddMessage(makeMessage(80, true), 2).LimitExceeded);
    EXPECT_EQ(wireSize(512), full);
    EXPECT_EQ(wireSize(Nothing()), full);

    // Both orderings of a mixed batch must keep the same wire bound.
    const grpc::Status rejected(grpc::StatusCode::RESOURCE_EXHAUSTED,
        "SERVER: Received message larger than max (271 vs. 256)");
    receiver.ObserveRejection(rejected, 1);
    EXPECT_EQ(wireSize(Nothing()), full);
    for (bool deferredFirst : {true, false}) {
        NUnifiedAgentProto::Request batch;
        TSession::TRequestBuilder mixed(batch, limit, receiver);
        ASSERT_FALSE(mixed.TryAddMessage(makeMessage(limit / 2, deferredFirst), 1).LimitExceeded);
        EXPECT_TRUE(mixed.TryAddMessage(makeMessage(limit / 2, !deferredFirst), 2).LimitExceeded);
        EXPECT_LE(batch.ByteSizeLong(), limit);
    }

    // Keep the cap while the rejected head is pending. Revalidate it when
    // starting another stream with new records or sending a plain payload.
    receiver.ObserveRejection(rejected, 1);
    EXPECT_EQ(wireSize(Nothing()), limit);
    EXPECT_EQ(wireSize(Nothing(), 1, false), full);
    receiver.ObserveRejection(grpc::Status(grpc::StatusCode::RESOURCE_EXHAUSTED,
        "SERVER: Received message larger than max (256 vs. 225)"), 1);
    EXPECT_EQ(wireSize(Nothing()), 225u);
    EXPECT_EQ(wireSize(Nothing(), 2), full);
    EXPECT_EQ(wireSize(512), full);
}

TEST(TGrpcBatch, OnlyAReceiveSizeErrorTightensTheWireLimit) {
    NUnifiedAgent::NPrivate::TClientSession::TReceiveLimit limit;
    limit.Update(512, 1);
    limit.ObserveRejection(grpc::Status(grpc::StatusCode::UNAVAILABLE,
        "SERVER: Received message larger than max (313 vs. 294)"), 1);
    for (const auto* error : {"quota exhausted", "CLIENT: Received message larger than max (313 vs. 294)",
             "SERVER: Received message larger than max (313 vs. unknown)",
             "SERVER: Received message larger than max (294 vs. 313)"}) {
        limit.ObserveRejection(grpc::Status(grpc::StatusCode::RESOURCE_EXHAUSTED, error), 1);
    }
    EXPECT_EQ(limit.RetryBytes, Max<size_t>());
    limit.ObserveRejection(grpc::Status(grpc::StatusCode::RESOURCE_EXHAUSTED,
        "SERVER: Received message larger than max (313 vs. 294)"), 1);
    limit.Update(512, 1);
    EXPECT_EQ(limit.RetryBytes, 294u);
    limit.Update(1024, 2);
    EXPECT_EQ(limit.Bytes, 1024u);
    EXPECT_EQ(limit.RetryBytes, Max<size_t>());
}

class TGrpcSessionTest : public ::testing::Test {
protected:
    struct TReceiver final : NUnifiedAgentProto::UnifiedAgentService::Service {
        struct TLimits {
            size_t Advertised = 0;
            size_t Enforced = 0;
            TString SessionId = "test";
            bool DisconnectBeforeAck = false;
        };
        // Each entry describes one connection. The last receiver stays in service.
        TVector<TLimits> Streams{{}};
        bool DeferFirstAck = false;
        std::atomic<size_t> NextStream{0};
        std::atomic<size_t> PayloadBytes{0};
        std::atomic<ui64> SeqNo{0};

        grpc::Status Session(grpc::ServerContext* ctx,
                grpc::ServerReaderWriter<NUnifiedAgentProto::Response, NUnifiedAgentProto::Request>* stream) override {
            NUnifiedAgentProto::Request request;
            if (!stream->Read(&request) || !request.HasInitialize()) {
                return grpc::Status::CANCELLED;
            }
            const auto limits = Streams[Min(NextStream.fetch_add(1), Streams.size() - 1)];
            if (limits.Advertised) {
                ctx->AddInitialMetadata("ua-max-receive-message-size", std::to_string(limits.Advertised));
            }
            NUnifiedAgentProto::Response response;
            response.MutableInitialized()->SetSessionId(limits.SessionId);
            if (!stream->Write(response)) {
                return grpc::Status::CANCELLED;
            }
            while (stream->Read(&request)) {
                const auto& batch = request.GetDataBatch();
                if (!batch.SeqNoSize()) {
                    return grpc::Status::CANCELLED;
                }
                if (limits.Enforced && request.ByteSizeLong() > limits.Enforced) {
                    return {grpc::StatusCode::RESOURCE_EXHAUSTED,
                        "SERVER: Received message larger than max (" + std::to_string(request.ByteSizeLong())
                            + " vs. " + std::to_string(limits.Enforced) + ")"};
                }
                if (limits.DisconnectBeforeAck) {
                    return {grpc::StatusCode::UNAVAILABLE, "connection lost before ACK"};
                }
                PayloadBytes = batch.GetPayload(0).size();
                SeqNo = batch.GetSeqNo(0);
                if (DeferFirstAck && batch.GetSeqNo(batch.SeqNoSize() - 1) == 1) {
                    continue;
                }
                response.MutableAck()->SetSeqNo(batch.GetSeqNo(batch.SeqNoSize() - 1));
                if (!stream->Write(response)) {
                    break;
                }
            }
            return grpc::Status::OK;
        }
    } Receiver;
    std::unique_ptr<grpc::Server> Server;
    TIntrusivePtr<TClientSessionCounters> Counters = MakeIntrusive<TClientSessionCounters>();
    TClientPtr Client;
    TClientSessionPtr Session;

    void Start(size_t maxInflightBytes, int receiveLimit = 0,
            size_t rawLimit = TClientParameters::DefaultGrpcMaxMessageSize) {
        int port = 0;
        grpc::ServerBuilder builder;
        if (receiveLimit) {
            builder.SetMaxReceiveMessageSize(receiveLimit);
        }
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(&Receiver);
        Server = builder.BuildAndStart();
        ASSERT_TRUE(Server && port > 0);
        Client = MakeClient(TClientParameters("127.0.0.1:" + ToString(port))
            .SetMaxInflightBytes(maxInflightBytes).SetGrpcMaxMessageSize(rawLimit));
        Session = Client->CreateSession(TSessionParameters().SetCounters(Counters));
    }

    void WaitUntilDrained() {
        const auto deadline = Now() + TDuration::Seconds(10);
        while ((Counters->InflightBytes.Val() || Counters->GrpcInflightBytes.Val()) && Now() < deadline) {
            Sleep(TDuration::MilliSeconds(5));
        }
        EXPECT_EQ(Counters->InflightBytes.Val(), 0);
        EXPECT_EQ(Counters->InflightMessages.Val(), 0);
        EXPECT_EQ(Counters->GrpcInflightBytes.Val(), 0);
    }

    void CheckConsecutiveOversizedRecords() {
        constexpr size_t limit = 256 * 1024;
        ASSERT_NO_FATAL_FAILURE(Start(1024 * 1024, limit));
        size_t calls = 0;
        for (size_t i = 1; i <= 2; ++i) {
            TClientMessage record{};
            record.DeferredPayload = Deferred(300 * 1024, [](size_t available) { return TString(available, 'a'); });
            Session->Send(std::move(record));
            WaitUntilDrained();
            ASSERT_EQ(Counters->AcknowledgedMessages.Val(), i);
            EXPECT_EQ(Receiver.SeqNo.load(), i);
            EXPECT_GT(Receiver.PayloadBytes.load(), limit - 128);
            EXPECT_LT(Receiver.PayloadBytes.load(), limit);
            if (i == 1) {
                calls = Counters->GrpcCalls.Val();
            }
        }
        EXPECT_EQ(Counters->GrpcCalls.Val(), calls);
        EXPECT_LE(calls, 4u);
        EXPECT_EQ(Counters->DroppedMessages.Val(), 0);
    }

    static TClientMessage MakeFixedEnvelope() {
        TClientMessage record{};
        record.DeferredPayload = Deferred(512, [](size_t available) { return available >= 350 ? TString(available, 'a') : TString{}; });
        return record;
    }

    void SendWithFixedEnvelope() {
        Session->Send(MakeFixedEnvelope());
        WaitUntilDrained();
    }

    void CheckPendingAck(TClientMessage first, size_t maxCalls) {
        Receiver.DeferFirstAck = true;
        Receiver.Streams.assign(9, {1024, 256});
        Receiver.Streams.push_back({1024, 1024});
        ASSERT_NO_FATAL_FAILURE(Start(4096));
        // The second record cannot fit after compaction. The third lets
        // the server acknowledge the first without a separate ACK.
        Session->Send(std::move(first));
        Session->Send(MakeFixedEnvelope());
        Session->Send(TClientMessage{"next"});
        WaitUntilDrained();
        EXPECT_EQ(Counters->AcknowledgedMessages.Val(), 2);
        EXPECT_EQ(Counters->DroppedMessages.Val(), 1);
        EXPECT_LE(Counters->GrpcCalls.Val(), maxCalls);
    }

    void TearDown() override {
        if (Session) {
            Session->Close(TDuration::Seconds(10));
        }
        if (Server) {
            Server->Shutdown();
        }
    }
};

TEST_F(TGrpcSessionTest, RetainedBytesOnlyCountAgainstTheQueueBudget) {
    Receiver.DeferFirstAck = true;
    ASSERT_NO_FATAL_FAILURE(Start(1024, 0, 128));
    const auto makeRecord = [] {
        TClientMessage record{TString(700, 'x')};
        record.DeferredPayload = Deferred(64, [](size_t available) { return TString(available, 'a'); });
        return record;
    };
    auto record = makeRecord();
    const auto queued = record.Payload.capacity() + sizeof(TInstant);
    const auto raw = SizeOf(record);
    Session->Send(std::move(record));
    EXPECT_EQ(Counters->InflightBytes.Val(), queued);
    Session->Send(makeRecord());
    EXPECT_EQ(Counters->DroppedMessages.Val(), 1);
    const TClientMessage next{"next"};
    Session->Send(TClientMessage(next));
    WaitUntilDrained();
    EXPECT_EQ(Counters->AcknowledgedBytes.Val(), raw + SizeOf(next));
    Session->Send(makeRecord());
    WaitUntilDrained();
    EXPECT_EQ(Counters->AcknowledgedMessages.Val(), 3);
    EXPECT_EQ(Receiver.PayloadBytes.load(), 64u);
}

TEST_F(TGrpcSessionTest, GrpcInflightBytesTrackTheFormattedPayloadUntilAck) {
    Receiver.Streams = {{256, 256}};
    Receiver.DeferFirstAck = true;
    ASSERT_NO_FATAL_FAILURE(Start(4096));
    auto record = MakeDefaultRecordConverter()->Convert(TLogRecord(TLOG_INFO, "", 0));
    const auto overhead = SizeOf(record);
    record.DeferredPayload = Deferred(400, [](size_t available) { return TString(available, 'a'); });
    const auto raw = SizeOf(record);
    Session->Send(std::move(record));
    const auto deadline = Now() + TDuration::Seconds(10);
    while (!Receiver.SeqNo.load() && Now() < deadline) {
        Sleep(TDuration::MilliSeconds(5));
    }
    ASSERT_EQ(Receiver.SeqNo.load(), 1u);
    EXPECT_LT(Receiver.PayloadBytes.load(), 256u);
    EXPECT_EQ(Counters->InflightBytes.Val(), raw);
    EXPECT_EQ(Counters->GrpcInflightBytes.Val(), overhead + Receiver.PayloadBytes.load());

    Session->Send(TClientMessage{"next"});
    WaitUntilDrained();
    EXPECT_EQ(Counters->AcknowledgedBytes.Val(), raw + SizeOf(TClientMessage{"next"}));
}

TEST_F(TGrpcSessionTest, SkippedMessageReleasesItsBudgetWithoutAck) {
    Receiver.Streams = {{.Advertised = 217}};
    ASSERT_NO_FATAL_FAILURE(Start(512));
    auto first = MakeDefaultRecordConverter()->Convert(TLogRecord(TLOG_INFO, "", 0));
    first.DeferredPayload = Deferred(512 - SizeOf(first), [](size_t available) { return available >= 180 ? TString(180, 'x') : TString{}; });
    Session->Send(std::move(first));
    // With no earlier batch, the server has nothing to acknowledge.
    WaitUntilDrained();
    Session->Send(TClientMessage{"next"});
    WaitUntilDrained();
    EXPECT_EQ(Receiver.SeqNo.load(), 2u);
    EXPECT_EQ(Counters->AcknowledgedMessages.Val(), 1);
    EXPECT_EQ(Counters->DroppedMessages.Val(), 1);
}

TEST_F(TGrpcSessionTest, RetryUnmodifiedRecordOnReplacementReceiver) {
    // Neither stream advertises a limit. Only the first rejects the record.
    Receiver.Streams = {{.Enforced = 256 * 1024}, {}};
    ASSERT_NO_FATAL_FAILURE(Start(1024 * 1024));
    Session->Send(TClientMessage{TString(400 * 1024, 'x')});
    WaitUntilDrained();
    EXPECT_EQ(Receiver.PayloadBytes.load(), 400u * 1024);
    EXPECT_EQ(Receiver.SeqNo.load(), 1u);
    EXPECT_EQ(Counters->AcknowledgedMessages.Val(), 1);
    EXPECT_EQ(Counters->DroppedMessages.Val(), 0);
    EXPECT_GE(Counters->GrpcCalls.Val(), 2);
}

TEST_F(TGrpcSessionTest, RepeatedAdvertisementDoesNotOverrideTheReceiveFilter) {
    Receiver.Streams = {{.Advertised = 512 * 1024}};
    CheckConsecutiveOversizedRecords();
}

TEST_F(TGrpcSessionTest, AlternatingAdvertisementsCannotBlockTheQueue) {
    Receiver.Streams = {{512 * 1024}, {1024 * 1024}, {512 * 1024}, {1024 * 1024}, {512 * 1024}};
    CheckConsecutiveOversizedRecords();
}

TEST_F(TGrpcSessionTest, NewSessionRevalidatesBeforeShorteningTheRecord) {
    Receiver.Streams = {{0, 256}, {0, 256}, {0, 1024, "replacement"}};
    ASSERT_NO_FATAL_FAILURE(Start(4096));
    TClientMessage record{};
    record.DeferredPayload = Deferred(512, [](size_t available) { return TString(available, 'a'); });
    Session->Send(std::move(record));
    WaitUntilDrained();
    EXPECT_EQ(Receiver.PayloadBytes.load(), 512u);
    EXPECT_EQ(Counters->AcknowledgedMessages.Val(), 1);
    EXPECT_EQ(Counters->GrpcCalls.Val(), 3);
}

TEST_F(TGrpcSessionTest, ResumedSessionCanAcceptTheCompleteRecord) {
    Receiver.Streams = {{512, 256}, {512, 256}, {512, 512}};
    ASSERT_NO_FATAL_FAILURE(Start(4096));
    for (size_t i = 1; i <= 2; ++i) {
        TClientMessage record{};
        record.DeferredPayload = Deferred(400, [](size_t available) { return TString(available, 'a'); });
        Session->Send(std::move(record));
        WaitUntilDrained();
        EXPECT_EQ(Receiver.PayloadBytes.load(), 400u);
        EXPECT_EQ(Counters->AcknowledgedMessages.Val(), i);
    }
    EXPECT_EQ(Counters->GrpcCalls.Val(), 3);
}

TEST_F(TGrpcSessionTest, UnacknowledgedRetryDoesNotShortenNewRecordsOnReplacementStream) {
    Receiver.Streams = {{1024, 256}, {1024, 256}, {1024, 256},
        {.Advertised = 1024, .Enforced = 256, .DisconnectBeforeAck = true}, {1024, 1024}};
    ASSERT_NO_FATAL_FAILURE(Start(4096));
    for (size_t i = 1; i <= 2; ++i) {
        TClientMessage record{};
        record.DeferredPayload = Deferred(400, [](size_t available) { return TString(available, 'a'); });
        Session->Send(std::move(record));
        WaitUntilDrained();
        ASSERT_EQ(Counters->AcknowledgedMessages.Val(), i);
        EXPECT_EQ(Counters->GrpcCalls.Val(), 5);
    }
    EXPECT_EQ(Receiver.PayloadBytes.load(), 400u);
}

TEST_F(TGrpcSessionTest, NewSessionsCannotRenewTheProbeBudget) {
    Receiver.Streams = {{0, 0, "a"}, {0, 0, "b"}, {0, 0, "c"}, {0, 0, "d"}, {0, 0, "e"}};
    CheckConsecutiveOversizedRecords();
}

TEST_F(TGrpcSessionTest, RevalidateBeforeDroppingOnAReplacementReceiver) {
    Receiver.Streams = {{1024, 256}, {1024, 256}, {1024, 1024}};
    ASSERT_NO_FATAL_FAILURE(Start(4096));
    for (size_t i = 1; i <= 2; ++i) {
        SendWithFixedEnvelope();
        EXPECT_EQ(Receiver.PayloadBytes.load(), 512u);
        EXPECT_EQ(Counters->AcknowledgedMessages.Val(), i);
    }
    EXPECT_EQ(Counters->DroppedMessages.Val(), 0);
    EXPECT_EQ(Counters->GrpcCalls.Val(), 3);
}

TEST_F(TGrpcSessionTest, ChangedAdvertisementRevalidatesThePendingRecord) {
    Receiver.Streams = {{1024, 256}, {1024, 256}, {2048, 2048}};
    ASSERT_NO_FATAL_FAILURE(Start(4096));
    SendWithFixedEnvelope();
    EXPECT_EQ(Receiver.PayloadBytes.load(), 512u);
    EXPECT_EQ(Counters->AcknowledgedMessages.Val(), 1);
    EXPECT_EQ(Counters->DroppedMessages.Val(), 0);
    EXPECT_EQ(Counters->GrpcCalls.Val(), 3);
}

TEST_F(TGrpcSessionTest, LargerReceiverCanAcceptTheLastRejectedRecord) {
    Receiver.Streams = {{1024, 256}, {1024, 256}, {1024, 256}, {2048, 2048, "replacement"}};
    ASSERT_NO_FATAL_FAILURE(Start(4096));
    SendWithFixedEnvelope();
    EXPECT_EQ(Receiver.PayloadBytes.load(), 512u);
    EXPECT_EQ(Counters->AcknowledgedMessages.Val(), 1);
    EXPECT_EQ(Counters->DroppedMessages.Val(), 0);
    EXPECT_EQ(Counters->GrpcCalls.Val(), 4);
}

TEST_F(TGrpcSessionTest, IncreasingAdvertisementsCannotKeepTheQueueBlocked) {
    Receiver.Streams = {{1024, 256}, {2048, 256}, {4096, 256}, {8192, 256}, {16384, 256}, {32768, 32768}};
    ASSERT_NO_FATAL_FAILURE(Start(4096));
    SendWithFixedEnvelope();
    Session->Send(TClientMessage{"next"});
    WaitUntilDrained();
    EXPECT_EQ(Receiver.SeqNo.load(), 2u);
    EXPECT_EQ(Counters->AcknowledgedMessages.Val(), 1);
    EXPECT_EQ(Counters->DroppedMessages.Val(), 1);
    EXPECT_LE(Counters->GrpcCalls.Val(), 5);
}

TEST_F(TGrpcSessionTest, ReplacementWithoutAdvertisementGetsTheCompleteRecord) {
    Receiver.Streams = {{500, 256}, {0, 1024}};
    ASSERT_NO_FATAL_FAILURE(Start(4096));
    SendWithFixedEnvelope();
    EXPECT_EQ(Receiver.PayloadBytes.load(), 512u);
    EXPECT_EQ(Counters->AcknowledgedMessages.Val(), 1);
    EXPECT_EQ(Counters->GrpcCalls.Val(), 2);
}

TEST_F(TGrpcSessionTest, PendingAckDoesNotRenewTheNextRecordsProbeBudget) {
    CheckPendingAck(TClientMessage{"first"}, 5);
}

TEST_F(TGrpcSessionTest, LaterProbeDoesNotResetAnUnacknowledgedRecordsBudget) {
    TClientMessage first{};
    first.DeferredPayload = Deferred(512, [](size_t available) { return TString(available, 'a'); });
    CheckPendingAck(std::move(first), 7);
}

TEST_F(TGrpcSessionTest, StopRetryingWhenEvenTheEnvelopeDoesNotFit) {
    Receiver.Streams = {{.Advertised = 1024}};
    ASSERT_NO_FATAL_FAILURE(Start(4096, 256));
    SendWithFixedEnvelope();
    EXPECT_EQ(Counters->DroppedMessages.Val(), 1);
    Session->Send(TClientMessage{"next"});
    WaitUntilDrained();
    EXPECT_EQ(Receiver.SeqNo.load(), 2u);
    EXPECT_EQ(Counters->AcknowledgedMessages.Val(), 1);
    EXPECT_LE(Counters->GrpcCalls.Val(), 4);
}

TEST_F(TGrpcSessionTest, ReuseMeasuredLimitOnTheSameStream) {
    CheckConsecutiveOversizedRecords();
}

TEST(TGrpcBatch, FormattingFailureKeepsTheNextRecord) {
    using TSession = NUnifiedAgent::NPrivate::TClientSession;
    TSession::TPendingMessage pending{};
    pending.Message.Timestamp = TInstant::MicroSeconds(123);
    pending.Message.DeferredPayload = Deferred(10, [](size_t) -> TString { throw std::runtime_error("encoder failed"); });
    pending.Size = SizeOf(pending.Message);
    NUnifiedAgentProto::Request batch;
    TSession::TRequestBuilder builder(batch, 1024, {});
    const auto result = builder.TryAddMessage(pending, 1);
    EXPECT_EQ(result.FormatError, "encoder failed");
    EXPECT_EQ(batch.GetDataBatch().PayloadSize(), 0);
    builder.ResetCounters();
    pending.Message.DeferredPayload = {};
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
