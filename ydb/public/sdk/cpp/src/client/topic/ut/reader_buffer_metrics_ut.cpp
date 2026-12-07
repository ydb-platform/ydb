#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_metrics.h>
#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>
#include <ydb/public/sdk/cpp/tests/integration/topic/utils/managed_executor.h>

#include <library/cpp/testing/unittest/registar.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <map>
#include <mutex>

namespace NYdb::inline Dev::NTopic::NTests {
namespace {

constexpr auto CountName = "ydb.topic.reader.local_buffer.messages";
constexpr auto AgeName = "ydb.topic.reader.local_buffer.message_age.max";
constexpr auto CreditName = "ydb.topic.reader.credit_balance_bytes";
constexpr auto Wait = TDuration::Seconds(10);
using TClock = std::chrono::steady_clock;
using NYdb::NTests::TMetricKey;

class TBufferGaugeRegistry final : public NYdb::NTests::TFakeMetricRegistry,
                                   public NMetrics::IObservableGaugeRegistry {
    struct TState {
        std::mutex Lock;
        std::map<TMetricKey, TObservableGaugeCallback> Observables;
    };

    struct TRegistration : NMetrics::IObservableGauge {
        TRegistration(std::shared_ptr<TState> state, TMetricKey key)
            : State(std::move(state))
            , Key(std::move(key))
        {}

        ~TRegistration() override {
            std::lock_guard guard(State->Lock);
            State->Observables.erase(Key);
        }

        std::shared_ptr<TState> State;
        TMetricKey Key;
    };

    // The SDK publishes up-down counters by Add only; the test hook runs before the fake gauge changes.
    class TUpDownCounter : public NMetrics::IGauge {
    public:
        TUpDownCounter(std::shared_ptr<NMetrics::IGauge> target, std::function<void(double)> onAdd)
            : Target(std::move(target))
            , OnAdd(std::move(onAdd))
        {}

        void Set(double) override {
            UNIT_FAIL("Expected a signed Add");
        }

        void Add(double delta) override {
            if (OnAdd) {
                OnAdd(delta);
            }
            Target->Add(delta);
        }

    private:
        std::shared_ptr<NMetrics::IGauge> Target;
        std::function<void(double)> OnAdd;
    };

public:
    std::shared_ptr<NMetrics::IGauge> Gauge(
        const std::string& name, const NMetrics::TLabels& labels,
        const std::string& description, const std::string& unit) override
    {
        std::function<void(double)> onAdd;
        if (OnAdd) {
            onAdd = [onAddByName = OnAdd, name](double delta) { onAddByName(name, delta); };
        }
        return std::make_shared<TUpDownCounter>(
            TFakeMetricRegistry::Gauge(name, labels, description, unit), std::move(onAdd));
    }

    std::shared_ptr<NMetrics::IObservableGauge> ObservableGauge(
        const std::string& name, TObservableGaugeCallback callback, const NMetrics::TLabels& labels,
        const std::string&, const std::string&) override
    {
        const TMetricKey key{name, labels};
        std::lock_guard guard(State->Lock);
        const auto [it, inserted] = State->Observables.emplace(key, std::move(callback));
        if (!inserted) {
            ++DuplicateRegistrations;
            return {};
        }
        return std::make_shared<TRegistration>(State, it->first);
    }

    std::optional<double> Observe(const std::string& name, const NMetrics::TLabels& labels) {
        TObservableGaugeCallback callback;
        {
            std::lock_guard guard(State->Lock);
            const auto it = State->Observables.find({name, labels});
            if (it == State->Observables.end()) {
                return std::nullopt;
            }
            callback = it->second;
        }
        return callback();
    }

    // Set before the registry is shared with a driver.
    std::function<void(const std::string&, double)> OnAdd;
    std::atomic<unsigned> DuplicateRegistrations{0};

private:
    const std::shared_ptr<TState> State = std::make_shared<TState>();
};

// Holds decompression tasks until the test runs them and signals the first one.
class TGatedExecutor : public TManagedExecutor {
public:
    TGatedExecutor()
        : TManagedExecutor(CreateSyncExecutor())
    {}

    void Post(TFunction&& f) override {
        TManagedExecutor::Post(std::move(f));
        Posted.TrySetValue();
    }

    NThreading::TPromise<void> Posted = NThreading::NewPromise<void>();
};

double GaugeValue(const TBufferGaugeRegistry& registry, const std::string& name, const NMetrics::TLabels& labels) {
    const auto gauge = registry.GetGauge(name, labels);
    return gauge ? gauge->Get() : 0;
}

void CheckAge(const std::shared_ptr<TBufferGaugeRegistry>& registry, const NMetrics::TLabels& labels,
    TClock::time_point earliest, TClock::time_point latest)
{
    const auto before = TClock::now();
    const auto age = registry->Observe(AgeName, labels);
    const auto after = TClock::now();
    UNIT_ASSERT(age);
    UNIT_ASSERT(*age >= std::chrono::duration<double>(before - latest).count());
    UNIT_ASSERT(*age <= std::chrono::duration<double>(after - earliest).count());
}

} // namespace

Y_UNIT_TEST_SUITE(ReaderBufferMetrics) {
    Y_UNIT_TEST(ReadyBufferSurvivesCreditStreamRolloverUntilReleased) {
        const auto registry = std::make_shared<TBufferGaugeRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderMetrics metrics(registry, labels);
        auto& buffer = metrics.GetBufferMetrics();
        const int first = 0;
        const int second = 0;
        const auto now = TClock::now();
        const auto oldestAt = now - std::chrono::seconds(10);
        buffer.Receive(&first, 4, oldestAt);
        buffer.StartCreditStream(1);
        buffer.AdjustCredit(1, 120);
        UNIT_ASSERT(!registry->Observe(AgeName, labels));
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, labels), 0);
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, labels), 4);
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CreditName, labels), 120);

        buffer.StartCreditStream(2);
        buffer.Receive(&second, 2, now);
        buffer.AdjustCredit(1, -100);
        buffer.AdjustCredit(2, -30);
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, labels), 6);
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CreditName, labels), -30);
        CheckAge(registry, labels, oldestAt, oldestAt);

        buffer.Take(&first, 3);
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, labels), 3);
        CheckAge(registry, labels, oldestAt, oldestAt);
        buffer.Take(&first, 1);
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, labels), 2);
        CheckAge(registry, labels, now, now);
        buffer.Take(&second, 2);
        buffer.FinishCreditStream(2);
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, labels), 0);
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CreditName, labels), 0);
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
    }

    Y_UNIT_TEST(AgeAndPendingCountsBelongToEachReader) {
        const auto registry = std::make_shared<TBufferGaugeRegistry>();
        const NMetrics::TLabels a{{"endpoint", "endpoint"}, {"reader.name", "first"}};
        const NMetrics::TLabels b{{"endpoint", "endpoint"}, {"reader.name", "second"}};
        const int firstResponse = 0;
        const int secondResponse = 0;
        const auto now = TClock::now();
        const auto oldest = now - std::chrono::seconds(10);
        TReaderMetrics second(registry, b);
        second.GetBufferMetrics().Receive(&secondResponse, 4, now);
        second.Export();
        {
            TReaderMetrics first(registry, a);
            first.GetBufferMetrics().Receive(&firstResponse, 2, oldest);
            UNIT_ASSERT(!registry->Observe(AgeName, a));
            first.Export();
            CheckAge(registry, a, oldest, oldest);
            CheckAge(registry, b, now, now);
            UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, a), 2);
            first.GetBufferMetrics().Unregister(); // the final export pass of a released reader
        }
        UNIT_ASSERT(!registry->Observe(AgeName, a));
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, a), 0);
        CheckAge(registry, b, now, now);
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, b), 4);
        TReaderMetrics reopened(registry, a);
        reopened.Export();
        UNIT_ASSERT(registry->Observe(AgeName, a) == 0.0);
        UNIT_ASSERT_VALUES_EQUAL(registry->DuplicateRegistrations.load(), 0);
    }

    Y_UNIT_TEST(TakeReleasesResponseInOneCall) {
        const auto registry = std::make_shared<TBufferGaugeRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderMetrics metrics(registry, labels);
        auto& buffer = metrics.GetBufferMetrics();
        const int response = 0;
        buffer.Receive(&response, 1000);
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, labels), 1000);
        buffer.Take(&response, 1000);
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, labels), 0);
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
    }

    Y_UNIT_TEST(FullyTakenResponsesAreReleasedOutOfOrder) {
        const auto registry = std::make_shared<TBufferGaugeRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderMetrics metrics(registry, labels);
        auto& buffer = metrics.GetBufferMetrics();
        const int a = 0;
        const int b = 0;
        const int c = 0;
        const auto t2 = TClock::now();
        const auto t1 = t2 - std::chrono::seconds(10);
        const auto t0 = t2 - std::chrono::seconds(20);
        buffer.Receive(&a, 1, t0);
        buffer.Receive(&b, 1, t1);
        buffer.Receive(&c, 1, t2);
        buffer.Take(&c, 1);
        buffer.Take(&b, 1);
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, labels), 1);
        CheckAge(registry, labels, t0, t0);
        buffer.Take(&a, 1);
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, labels), 0);
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
    }

    Y_UNIT_TEST(TakeConsumesOnlyItsOwnResponse) {
        const auto registry = std::make_shared<TBufferGaugeRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderMetrics metrics(registry, labels);
        auto& buffer = metrics.GetBufferMetrics();
        const int old = 0;
        const int service = 0;
        const auto t1 = TClock::now();
        const auto t0 = t1 - std::chrono::seconds(10);
        buffer.Receive(&old, 2, t0);
        buffer.Receive(&service, 1, t1);
        buffer.Take(&service, 1); // a service message with offset 0, taken before older data
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, labels), 2);
        CheckAge(registry, labels, t0, t0);
        buffer.Take(&old, 2);
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, labels), 0);
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
    }

    Y_UNIT_TEST(BufferReleasesUndecodedAndSkippedKafkaRecords) {
        const auto registry = std::make_shared<TBufferGaugeRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderMetrics metrics(registry, labels);
        const auto topic = metrics.GetTopic("orders");
        auto& buffer = metrics.GetBufferMetrics();
        const int corrupt = 0;
        const int replayed = 0;
        buffer.Receive(&corrupt, 10); // Kafka header record counts
        buffer.Receive(&replayed, 10);
        topic->OnMessagesTaken(&corrupt, {}, 1); // one message carries the decompression error
        topic->OnMessagesTaken(&replayed, {}, 10); // 5 delivered and 5 skipped as already committed
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, labels), 9);
        buffer.Release(&corrupt); // its last event was taken, so the response object is destroyed
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(GaugeValue(*registry, CountName, labels), 0);
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
    }

    Y_UNIT_TEST(AgeFollowsOldestResponseWithoutExport) {
        const auto registry = std::make_shared<TBufferGaugeRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderMetrics metrics(registry, labels);
        auto& buffer = metrics.GetBufferMetrics();
        metrics.Export();
        const int a = 0;
        const int b = 0;
        const int c = 0;
        const auto t2 = TClock::now();
        const auto t1 = t2 - std::chrono::seconds(10);
        const auto t0 = t2 - std::chrono::seconds(20);
        buffer.Receive(&a, 1, t0);
        buffer.Receive(&b, 1, t1);
        buffer.Receive(&c, 1, t2);
        CheckAge(registry, labels, t0, t0);
        buffer.Take(&a, 1);
        CheckAge(registry, labels, t1, t1);
        buffer.Release(&b);
        CheckAge(registry, labels, t2, t2);
        buffer.Clear();
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
    }

    Y_UNIT_TEST(WirePublishesCreditAndLiveBufferBeforeDelivery) {
        const auto* direct = std::getenv("PQ_EXPERIMENTAL_DIRECT_READ");
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        const auto registry = std::make_shared<TBufferGaugeRegistry>();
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
        // Nothing takes the data before GetEvent, so the export pass sees it in the buffer.
        UNIT_ASSERT(registry->WaitGauge(CountName, labels, 1));
        // The read request granted credit before the data arrived; one message cannot use all of it.
        UNIT_ASSERT(GaugeValue(*registry, CreditName, labels) > 0);
        CheckAge(registry, labels, beforeWrite, TClock::now());

        UNIT_ASSERT(reader->WaitEvent().Wait(Wait));
        const auto data = reader->GetEvent(false);
        UNIT_ASSERT(data);
        UNIT_ASSERT(std::holds_alternative<TReadSessionEvent::TDataReceivedEvent>(*data));
        UNIT_ASSERT(registry->WaitGauge(CountName, labels, 0));
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
        reader->Close(TDuration::Zero());
    }

    Y_UNIT_TEST(BufferGaugeAddCanCloseReaderWithInlineHandlers) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message");

        auto session = NThreading::NewPromise<std::weak_ptr<IReadSession>>();
        auto buffered = NThreading::NewPromise();
        auto closed = NThreading::NewPromise();
        const auto registry = std::make_shared<TBufferGaugeRegistry>();
        registry->OnAdd = [readerFuture = session.GetFuture(), buffered, closed](const std::string& name, double delta) mutable {
            if (name != CountName) {
                return;
            }
            if (delta > 0) {
                buffered.TrySetValue();
                return;
            }
            // Before the export pass, this Add ran inside the inline handler action, under the partition lock
            // that Close needs.
            if (const auto reader = readerFuture.GetValueSync().lock()) {
                reader->Close(TDuration::Zero());
            }
            closed.TrySetValue();
        };

        const auto decompression = std::make_shared<TGatedExecutor>();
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

} // namespace NYdb::NTopic::NTests
