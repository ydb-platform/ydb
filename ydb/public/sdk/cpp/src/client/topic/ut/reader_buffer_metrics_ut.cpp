#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_buffer_metrics.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_metrics.h>
#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>

#include <library/cpp/testing/unittest/registar.h>

#include <chrono>
#include <map>
#include <mutex>
#include <optional>
#include <utility>

namespace NYdb::inline Dev::NTopic::NTests {

namespace {

constexpr auto CountName = "ydb.topic.reader.local_buffer.messages";
constexpr auto AgeName = "ydb.topic.reader.local_buffer.message_age.max";
constexpr auto CreditName = "ydb.topic.reader.credit_balance_bytes";

class TBufferGaugeRegistry final : public NYdb::NTests::TFakeMetricRegistry {
public:
    struct TEntry {
        TObservableGaugeCallback Callback;
        std::string Unit;
    };

    std::shared_ptr<NMetrics::IObservableGauge> ObservableGauge(
        const std::string& name, TObservableGaugeCallback callback, const NMetrics::TLabels& labels,
        const std::string&, const std::string& unit) override
    {
        std::lock_guard guard(Lock);
        Entries.emplace(std::pair{name, labels}, TEntry{std::move(callback), unit});
        return std::make_shared<NMetrics::IObservableGauge>();
    }

    std::optional<TEntry> Find(const std::string& name, const NMetrics::TLabels& labels) {
        std::lock_guard guard(Lock);
        const auto it = Entries.find({name, labels});
        return it == Entries.end() ? std::nullopt : std::optional{it->second};
    }

    std::optional<double> Observe(const std::string& name, const NMetrics::TLabels& labels) {
        const auto entry = Find(name, labels);
        return entry ? std::optional{entry->Callback()} : std::nullopt;
    }

private:
    std::mutex Lock;
    std::map<std::pair<std::string, NMetrics::TLabels>, TEntry> Entries;
};

void CheckBuffer(const std::shared_ptr<TBufferGaugeRegistry>& registry, const NMetrics::TLabels& labels,
                 double count, double age)
{
    UNIT_ASSERT(registry->Observe(CountName, labels) == count);
    UNIT_ASSERT(registry->Observe(AgeName, labels) == age);
}

} // namespace

Y_UNIT_TEST_SUITE(ReaderBufferMetrics) {
    Y_UNIT_TEST(CollectsCurrentAgeAndDropsExactSources) {
        using TClock = std::chrono::steady_clock;
        const auto registry = std::make_shared<TBufferGaugeRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderBufferMetrics metrics(registry, labels);
        const auto count = registry->Find(CountName, labels);
        const auto age = registry->Find(AgeName, labels);
        UNIT_ASSERT(count);
        UNIT_ASSERT(age);
        UNIT_ASSERT_VALUES_EQUAL(count->Unit, "{message}");
        UNIT_ASSERT_VALUES_EQUAL(age->Unit, "s");

        const auto ledger = metrics.GetLocalBufferLedger();
        UNIT_ASSERT(ledger);
        const auto now = TClock::now();
        const auto oldestAt = now - std::chrono::seconds(10);
        auto oldest = ledger->Acquire(4, oldestAt);
        auto newest = ledger->Acquire(2, now);
        UNIT_ASSERT(oldest);
        UNIT_ASSERT(newest);
        UNIT_ASSERT_VALUES_EQUAL(count->Callback(), 6);

        TLocalBufferDelivery delivered;
        delivered.Add(std::move(newest));
        delivered.Deliver();
        UNIT_ASSERT_VALUES_EQUAL(count->Callback(), 4);
        const auto before = TClock::now();
        const double observed = age->Callback();
        const auto after = TClock::now();
        UNIT_ASSERT(observed >= std::chrono::duration<double>(before - oldestAt).count());
        UNIT_ASSERT(observed <= std::chrono::duration<double>(after - oldestAt).count());

        {
            TLocalBufferDelivery dropped;
            dropped.Add(std::move(oldest));
        }
        CheckBuffer(registry, labels, 0, 0);
    }

    Y_UNIT_TEST(ReconnectAndCloseInvalidateOnlyTheOldBufferLeases) {
        const auto registry = std::make_shared<TBufferGaugeRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderBufferMetrics metrics(registry, labels);
        const auto ledger = metrics.GetLocalBufferLedger();
        UNIT_ASSERT(ledger);
        const auto now = TLocalBufferLedger::Now();
        auto old = ledger->Acquire(4, now);
        UNIT_ASSERT(old);
        UNIT_ASSERT(registry->Observe(CountName, labels) == 4.0);

        metrics.ResetLocalBufferMetrics();
        CheckBuffer(registry, labels, 0, 0);
        auto current = ledger->Acquire(2, now);
        UNIT_ASSERT(current);
        old.Reconcile(1);
        old.Deliver();
        UNIT_ASSERT(registry->Observe(CountName, labels) == 2.0);

        metrics.MarkLocalBufferMetricsTerminal();
        CheckBuffer(registry, labels, 0, 0);
        current.Discard();
        UNIT_ASSERT(!ledger->Acquire(1, now));
        CheckBuffer(registry, labels, 0, 0);
    }

    Y_UNIT_TEST(CreditIsSignedReaderLevelAndBoundToTheControlGeneration) {
        const auto registry = std::make_shared<TBufferGaugeRegistry>();
        const auto settings = TReadSessionSettings()
            .ConsumerName("consumer")
            .ReaderName("reader")
            .AppendTopics(TTopicReadSettings("orders"))
            .AppendTopics(TTopicReadSettings("returns"));
        const auto metrics = TReaderMetrics::Create(registry, "endpoint:2135", "/Root", settings);
        UNIT_ASSERT(metrics);
        auto& buffer = metrics->GetBufferMetrics();
        UNIT_ASSERT(buffer.HasCreditBalanceBytes());
        const NMetrics::TLabels labels{
            {"endpoint", "endpoint:2135"},
            {"database", "/Root"},
            {"consumer", "consumer"},
            {"reader.name", "reader"},
        };
        const auto credit = registry->Find(CreditName, labels);
        UNIT_ASSERT(credit);
        UNIT_ASSERT_VALUES_EQUAL(credit->Unit, "By");
        metrics->GetTopic("orders");
        metrics->GetTopic("returns");
        metrics->Flush();
        for (const auto* topic : {"orders", "returns"}) {
            auto topicLabels = labels;
            topicLabels.emplace("topic", topic);
            UNIT_ASSERT(!registry->Find(CreditName, topicLabels));
        }

        UNIT_ASSERT_VALUES_EQUAL(credit->Callback(), 0);
        buffer.StartCreditStream(1);
        buffer.RecordCreditSent(1, 120);
        UNIT_ASSERT_VALUES_EQUAL(credit->Callback(), 120);
        buffer.RecordCreditReceived(1, 150);
        UNIT_ASSERT_VALUES_EQUAL(credit->Callback(), -30);
        buffer.StartCreditStream(2);
        UNIT_ASSERT_VALUES_EQUAL(credit->Callback(), 0);
        buffer.RecordCreditSent(2, 8);
        buffer.RecordCreditReceived(1, 3);
        buffer.FinishCreditStream(1);
        UNIT_ASSERT_VALUES_EQUAL(credit->Callback(), 8);
        buffer.FinishCreditStream(2);
        UNIT_ASSERT_VALUES_EQUAL(credit->Callback(), 0);
        buffer.StartCreditStream(3);
        buffer.RecordCreditSent(3, 5);
        buffer.MarkCreditBalanceBytesTerminal();
        buffer.StartCreditStream(4);
        buffer.RecordCreditSent(4, 9);
        UNIT_ASSERT_VALUES_EQUAL(credit->Callback(), 0);
    }

    Y_UNIT_TEST(WireDeliveryReleasesBufferBeforePullReturnsOrCallbackRuns) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message");

        for (const bool directRead : {false, true}) {
            const auto registry = std::make_shared<TBufferGaugeRegistry>();
            const NMetrics::TLabels labels{
                {"endpoint", setup.GetEndpoint()},
                {"database", setup.GetDatabase()},
                {"consumer", setup.GetConsumerName()},
                {"reader.name", "wire-reader"},
            };
            auto collectedInHandler = NThreading::NewPromise<std::optional<double>>();
            auto settings = TReadSessionSettings()
                .ConsumerName(setup.GetConsumerName())
                .ReaderName("wire-reader")
                .AppendTopics(setup.GetTopicPath())
                .DirectRead(directRead);
            if (directRead) {
                settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor()).DataReceivedHandler(
                    [registry, labels, collectedInHandler](auto&) mutable {
                        collectedInHandler.TrySetValue(registry->Observe(CountName, labels));
                    });
            }

            TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
            const auto reader = TTopicClient(driver).CreateReadSession(settings);
            UNIT_ASSERT(reader->WaitEvent().Wait(TDuration::Seconds(10)));
            auto assignment = reader->GetEvent(false);
            UNIT_ASSERT(assignment);
            auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&*assignment);
            UNIT_ASSERT(start);
            start->Confirm();

            if (directRead) {
                UNIT_ASSERT(collectedInHandler.GetFuture().Wait(TDuration::Seconds(10)));
                UNIT_ASSERT(collectedInHandler.GetFuture().GetValueSync() == 0.0);
            } else {
                UNIT_ASSERT(reader->WaitEvent().Wait(TDuration::Seconds(10)));
                UNIT_ASSERT(registry->Observe(CountName, labels) == 1.0);
                const auto data = reader->GetEvent(false);
                UNIT_ASSERT(data);
                UNIT_ASSERT(std::holds_alternative<TReadSessionEvent::TDataReceivedEvent>(*data));
                CheckBuffer(registry, labels, 0, 0);
            }
            reader->Close(TDuration::Zero());
            CheckBuffer(registry, labels, 0, 0);
            UNIT_ASSERT(registry->Observe(CreditName, labels) == 0.0);
        }
    }
}

} // namespace NYdb::NTopic::NTests
