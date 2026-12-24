#include "ut_utils/reader_buffer_metrics_registry.h"
#include "ut_utils/reader_metrics_fixtures.h"
#include "ut_utils/topic_sdk_test_setup.h"

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/threading/future/future.h>

#include <cstdlib>
#include <memory>
#include <string>
#include <variant>

namespace NYdb::inline Dev::NTopic::NTests::NReaderBufferMetricsTests {

Y_UNIT_TEST_SUITE(ReaderBufferMetricsIntegration) {
    Y_UNIT_TEST(WirePublishesCreditAndLiveBufferBeforeDelivery) {
        const auto* direct = std::getenv("PQ_EXPERIMENTAL_DIRECT_READ");
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        const auto registry = std::make_shared<TSetLogRegistry>();
        const NMetrics::TLabels labels{
            {"endpoint", setup.GetEndpoint()},
            {"database", setup.GetDatabase()},
            {"consumer", setup.GetConsumerName()},
            {"reader.name", "wire-reader"},
        };
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        const auto reader = TTopicClient(driver).CreateReadSession(TReadSessionSettings()
            .ConsumerName(setup.GetConsumerName())
            .ReaderName("wire-reader")
            .AppendTopics(setup.GetTopicPath())
            .DirectRead(direct && *direct));
        UNIT_ASSERT(reader->WaitEvent().Wait(Wait));
        auto assignment = reader->GetEvent(false);
        UNIT_ASSERT(assignment);
        auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&*assignment);
        UNIT_ASSERT(start);
        start->Confirm();

        const auto beforeWrite = TClock::now();
        setup.Write("message");
        // Nothing takes the data before GetEvent, so the export pass sees it in the buffer. The read request
        // granted credit before the data arrived; one message cannot use all of it.
        UNIT_ASSERT(registry->WaitUntil([&] {
            return Published(*registry, CountName, labels) == 1 && Published(*registry, CreditName, labels) > 0
                && registry->HasGauge(AgeName, labels);
        }));
        CheckAge(registry, labels, beforeWrite, TClock::now());
        reader->Close(TDuration::Zero());
    }

    Y_UNIT_TEST(BufferGaugeSetCanCloseReaderWithInlineHandlers) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message");

        auto session = NThreading::NewPromise<std::weak_ptr<IReadSession>>();
        auto buffered = NThreading::NewPromise();
        auto closed = NThreading::NewPromise();
        const auto registry = std::make_shared<TSetLogRegistry>();
        registry->OnSet = [readerFuture = session.GetFuture(), buffered, closed](const std::string& name, double value) mutable {
            if (name != CountName) {
                return;
            }
            if (value > 0) {
                buffered.TrySetValue();
                return;
            }
            if (!buffered.HasValue()) {
                return; // the zero point before any data
            }
            // Before the export pass, this Set ran inside the inline handler action, under the partition lock
            // that Close needs.
            if (const auto reader = readerFuture.GetValueSync().lock()) {
                reader->Close(TDuration::Zero());
            }
            closed.TrySetValue();
        };

        const auto decompression = std::make_shared<TStoringExecutor>();
        auto handled = NThreading::NewPromise<ui64>();
        TReadSessionSettings::TEventHandlers handlers;
        handlers.HandlersExecutor(CreateSyncExecutor()).DataReceivedHandler(
            [handled](TReadSessionEvent::TDataReceivedEvent& data) mutable {
                handled.TrySetValue(data.GetMessages().size());
            });
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        const auto reader = TTopicClient(driver).CreateReadSession(TReadSessionSettings()
            .ConsumerName(setup.GetConsumerName())
            .ReaderName("inline-reader")
            .AppendTopics(setup.GetTopicPath())
            .DecompressionExecutor(decompression)
            .EventHandlers(handlers));
        session.SetValue(std::weak_ptr<IReadSession>(reader));
        UNIT_ASSERT(reader->WaitEvent().Wait(Wait));
        auto assignment = reader->GetEvent(false);
        UNIT_ASSERT(assignment);
        auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&*assignment);
        UNIT_ASSERT(start);
        start->Confirm();

        // The received message waits for decompression until the export pass has published it.
        UNIT_ASSERT(decompression->Posted.GetFuture().Wait(Wait));
        UNIT_ASSERT(buffered.GetFuture().Wait(Wait));
        decompression->RunAllTasks();
        UNIT_ASSERT(handled.GetFuture().Wait(Wait));
        UNIT_ASSERT_VALUES_EQUAL(handled.GetFuture().GetValue(), 1u);
        UNIT_ASSERT(closed.GetFuture().Wait(Wait));
    }
}

} // namespace NYdb::NTopic::NTests::NReaderBufferMetricsTests
