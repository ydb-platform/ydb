#include "ut_utils/topic_sdk_test_setup.h"
#include "ut_utils/writer_metrics_registry.h"

#include <ydb/public/sdk/cpp/src/client/topic/impl/deferred_publication_ack_tracker.h>

#include <library/cpp/testing/unittest/registar.h>

#include <memory>
#include <utility>

namespace NYdb::inline Dev::NTopic::NTests::NWriterMetricsTests {

Y_UNIT_TEST_SUITE(WriterMetricsIntegration) {
    Y_UNIT_TEST(ProducerTerminalChildCloseCountsOnce) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto registry = std::make_shared<TWriterRegistry>();
        TDeferredPublication publication(42u);
        const auto& ackState = TDeferredPublication::TAccess::AckState(publication);
        UNIT_ASSERT(ackState->TryOnWrite());
        ackState->OnAck();
        UNIT_ASSERT(ackState->WaitAllAcks().GetValue().IsSuccess());
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        TProducerSettings settings;
        settings.Path(setup.GetTopicPath()).WriterName("deferred").Codec(ECodec::RAW);
        settings.ProducerIdPrefix("deferred");
        auto writer = client.CreateProducer(settings);

        auto message = TWriteMessage("queued").DeferredPublication(publication);
        UNIT_ASSERT(writer->Write(std::move(message)).IsQueued());
        const auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout));
        const auto& result = flushed.GetValue();
        UNIT_ASSERT(result.IsClosed() && result.ClosedDescription);
        UNIT_ASSERT_VALUES_EQUAL(result.ClosedDescription->GetStatus(), EStatus::BAD_REQUEST);
        UNIT_ASSERT(writer->Close(Timeout).IsAlreadyClosed());
        writer.reset();
        driver.Stop(true);

        const auto labels = WriterLabels(setup.GetTopicPath(), "deferred");
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingMessages, labels), 1);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingBytes, labels), 6);
        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(WrittenMessages), 0u);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SessionErrors,
            ErrorLabels(setup.GetTopicPath(), "deferred", "stop", "BAD_REQUEST", "ydb_error")), 1);
        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(SessionErrors), 1u);
    }
}

} // namespace NYdb::NTopic::NTests::NWriterMetricsTests
