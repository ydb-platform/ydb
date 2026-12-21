#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/adapters/executor/executor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <ydb/public/sdk/cpp/tests/integration/topic/utils/managed_executor.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/thread/pool.h>

namespace NYdb::inline Dev::NTopic::NTests {
namespace {

TContinuationToken WaitForWriteToken(IWriteSession& session) {
    while (true) {
        UNIT_ASSERT_C(session.WaitEvent().Wait(TDuration::Seconds(30)), "timeout waiting for write token");
        for (auto& event : session.GetEvents()) {
            if (auto* ready = std::get_if<TWriteSessionEvent::TReadyToAcceptEvent>(&event)) {
                return std::move(ready->ContinuationToken);
            }
            if (auto* closed = std::get_if<TSessionClosedEvent>(&event)) {
                UNIT_FAIL("write session closed unexpectedly: " << closed->GetIssues().ToString());
            }
        }
    }
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(WriteSessionFlush) {
    Y_UNIT_TEST(RawWritesWithExternalInlineExecutor) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto client = setup.MakeClient();
        auto pool = ::CreateThreadPool(1, 0);
        auto executor = NAdapters::CreateExternalThreadPoolExecutorAdapter(
            std::shared_ptr<IThreadPool>(pool.Release()));

        auto session = client.CreateSimpleBlockingWriteSession(
            TWriteSessionSettings()
                .Path(setup.GetTopicPath())
                .MessageGroupId(TEST_MESSAGE_GROUP_ID)
                .Codec(ECodec::RAW)
                .CompressionExecutor(executor));
        UNIT_ASSERT(session->Write("message", std::nullopt, std::nullopt, TDuration::Seconds(30)));
        UNIT_ASSERT(session->Close(TDuration::Seconds(30)));
    }

    Y_UNIT_TEST(RawWritesUseCompressionExecutor) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto client = setup.MakeClient();
        for (const bool runExecutor : {false, true}) {
            auto executor = CreateThreadPoolManagedExecutor(1);
            auto session = client.CreateSimpleBlockingWriteSession(
                TWriteSessionSettings()
                    .Path(setup.GetTopicPath())
                    .MessageGroupId(runExecutor ? "running-executor" : "held-executor")
                    .Codec(ECodec::RAW)
                    .CompressionExecutor(executor));

            for (const uint64_t seqNo : {2, 2, 1, 3}) {
                UNIT_ASSERT(session->Write("message", seqNo, std::nullopt, TDuration::Seconds(30)));
            }
            UNIT_ASSERT_VALUES_EQUAL(executor->GetPlannedCount(), 1);
            if (runExecutor) {
                executor->RunAllTasks();
            }
            UNIT_ASSERT(session->Close(TDuration::Seconds(30)));
            session.reset();
            executor->RunAllTasks();
            executor->Stop();
        }
    }

    Y_UNIT_TEST(CloseImmediatelyAfterFlush) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto client = setup.MakeClient();
        auto session = client.CreateWriteSession(
            TWriteSessionSettings()
                .Path(setup.GetTopicPath())
                .MessageGroupId(TEST_MESSAGE_GROUP_ID)
                .Codec(ECodec::KAFKA_BATCH)
                .BatchFlushMessageCount(10)
                .BatchFlushInterval(TDuration::Hours(1)));

        session->Write(WaitForWriteToken(*session), "message");

        auto firstFlush = session->Flush();
        auto secondFlush = session->Flush();
        auto reentrantFlushPromise = NThreading::NewPromise<bool>();
        auto reentrantFlush = reentrantFlushPromise.GetFuture();
        firstFlush.Subscribe([session, reentrantFlushPromise](const NThreading::TFuture<bool>& result) mutable {
            reentrantFlushPromise.TrySetValue(result.GetValue() && session->Flush().GetValueSync());
        });

        UNIT_ASSERT_C(firstFlush.Wait(TDuration::Seconds(30)), "first flush timed out");
        UNIT_ASSERT_C(secondFlush.Wait(TDuration::Seconds(30)), "second flush timed out");
        UNIT_ASSERT_C(reentrantFlush.Wait(TDuration::Seconds(30)), "reentrant flush timed out");
        UNIT_ASSERT(firstFlush.GetValue());
        UNIT_ASSERT(secondFlush.GetValue());
        UNIT_ASSERT(reentrantFlush.GetValue());
        UNIT_ASSERT(session->Close(TDuration::Zero()));
    }

    Y_UNIT_TEST(SingleMessageUsesBatchInnerCodec) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto client = setup.MakeClient();
        const std::string payload(1024, 'x');
        const std::vector<ECodec> codecs = {ECodec::RAW, ECodec::GZIP, ECodec::ZSTD};

        for (const auto codec : codecs) {
            TWriteSessionSettings settings;
            settings.Path(setup.GetTopicPath())
                .MessageGroupId(TEST_MESSAGE_GROUP_ID)
                .Codec(ECodec::KAFKA_BATCH)
                .BatchFlushMessageCount(10)
                .BatchFlushInterval(TDuration::Hours(1));
            if (codec != ECodec::RAW) {
                settings.BatchInnerCodec(codec);
            }
            auto session = client.CreateWriteSession(settings);

            session->Write(WaitForWriteToken(*session), payload);
            auto flush = session->Flush();
            UNIT_ASSERT(flush.Wait(TDuration::Seconds(30)));
            UNIT_ASSERT(flush.GetValue());
            UNIT_ASSERT(session->Close(TDuration::Seconds(30)));
        }

        auto reader = client.CreateReadSession(
            TReadSessionSettings()
                .ConsumerName(setup.GetConsumerName())
                .AppendTopics(TTopicReadSettings().Path(setup.GetTopicPath()))
                .Decompress(false));
        size_t received = 0;
        while (received < codecs.size()) {
            UNIT_ASSERT(reader->WaitEvent().Wait(TDuration::Seconds(30)));
            for (auto& event : reader->GetEvents()) {
                if (auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&event)) {
                    start->Confirm();
                } else if (auto* data = std::get_if<TReadSessionEvent::TDataReceivedEvent>(&event)) {
                    UNIT_ASSERT(data->HasCompressedMessages());
                    for (const auto& message : data->GetCompressedMessages()) {
                        UNIT_ASSERT(received < codecs.size());
                        UNIT_ASSERT_VALUES_EQUAL(message.GetCodec(), codecs[received]);
                        UNIT_ASSERT_VALUES_EQUAL(message.GetLogicalMessageCount(), 1u);
                        if (message.GetCodec() == ECodec::RAW) {
                            UNIT_ASSERT_VALUES_EQUAL(message.GetData(), payload);
                        } else {
                            const auto* codec = TCodecMap::GetTheCodecMap().GetOrThrow(static_cast<ui32>(message.GetCodec()));
                            UNIT_ASSERT_VALUES_EQUAL(codec->Decompress(message.GetData()), payload);
                        }
                        ++received;
                    }
                } else if (auto* closed = std::get_if<TSessionClosedEvent>(&event)) {
                    UNIT_FAIL(closed->DebugString());
                }
            }
        }
        UNIT_ASSERT(reader->Close(TDuration::Seconds(30)));
    }

    Y_UNIT_TEST(BatchFlushMessageCountRequiresBatchCodec) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto client = setup.MakeClient();
        for (const auto codec : {ECodec::RAW, ECodec::GZIP, ECodec::ZSTD,
                                 static_cast<ECodec>(MinBatchCodecId - 1), static_cast<ECodec>(MaxBatchCodecId + 1)}) {
            TProducerSettings settings;
            settings.Path(setup.GetTopicPath()).Codec(codec).BatchFlushMessageCount(2);
            settings.ProducerIdPrefix(TEST_MESSAGE_GROUP_ID);
            UNIT_ASSERT_EXCEPTION(client.CreateWriteSession(settings), yexception);
            UNIT_ASSERT_EXCEPTION(client.CreateSimpleBlockingWriteSession(settings), yexception);
            UNIT_ASSERT_EXCEPTION(client.CreateProducer(settings), yexception);
        }
    }

    Y_UNIT_TEST(BatchCodecRange) {
        UNIT_ASSERT(!IsBatchCodec(static_cast<ECodec>(19999)));
        UNIT_ASSERT(IsBatchCodec(static_cast<ECodec>(20000)));
        UNIT_ASSERT(IsBatchCodec(static_cast<ECodec>(20001)));
        UNIT_ASSERT(IsBatchCodec(static_cast<ECodec>(29999)));
        UNIT_ASSERT(!IsBatchCodec(static_cast<ECodec>(30000)));
    }

    Y_UNIT_TEST(RejectPreEncodedBatch) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto client = setup.MakeClient();
        auto session = client.CreateWriteSession(
            TWriteSessionSettings()
                .Path(setup.GetTopicPath())
                .MessageGroupId(TEST_MESSAGE_GROUP_ID));

        session->Write(WaitForWriteToken(*session), TWriteMessage::CompressedMessage("encoded-batch", ECodec::KAFKA_BATCH, 16));
        UNIT_ASSERT(session->WaitEvent().Wait(TDuration::Seconds(30)));
        const auto event = session->GetEvent();
        UNIT_ASSERT(event);
        const auto* closed = std::get_if<TSessionClosedEvent>(&*event);
        UNIT_ASSERT(closed);
        UNIT_ASSERT_VALUES_EQUAL(closed->GetStatus(), EStatus::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(closed->GetIssues().ToString(), "Writing pre-encoded batches through TWriteMessage is not supported");
    }
}

} // namespace NYdb::NTopic::NTests
