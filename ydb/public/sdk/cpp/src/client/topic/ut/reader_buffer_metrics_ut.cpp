#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_metrics.h>
#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>

#include <library/cpp/testing/unittest/registar.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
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

    struct TGauge : NMetrics::IGauge {
        void Set(double) override { UNIT_FAIL("Expected a signed Add"); }
        void Add(double delta) override {
            const auto value = Value.fetch_add(delta) + delta;
            if (value > 0) {
                Positive.TrySetValue(value);
            }
        }

        std::atomic<double> Value{0};
        NThreading::TPromise<double> Positive = NThreading::NewPromise<double>();
    };

public:
    std::shared_ptr<NMetrics::IGauge> Gauge(
        const std::string& name, const NMetrics::TLabels& labels,
        const std::string&, const std::string&) override
    {
        return FindGauge({name, labels});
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

    std::shared_ptr<TGauge> FindGauge(const TMetricKey& key) {
        std::lock_guard guard(State->Lock);
        auto& gauge = Gauges[key];
        if (!gauge) {
            gauge = std::make_shared<TGauge>();
        }
        return gauge;
    }

    std::atomic<unsigned> DuplicateRegistrations{0};

private:
    std::shared_ptr<TState> State = std::make_shared<TState>();
    std::map<TMetricKey, std::shared_ptr<TGauge>> Gauges;
};

void CheckAge(const std::shared_ptr<TBufferGaugeRegistry>& registry, const NMetrics::TLabels& labels,
    TReadReceipt earliest, TReadReceipt latest)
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
        const auto count = registry->FindGauge({CountName, labels});
        const auto credit = registry->FindGauge({CreditName, labels});
        const auto now = TClock::now();
        const auto oldestAt = now - std::chrono::seconds(10);
        auto old = buffer.GetLocalBufferLedger()->Acquire(4, oldestAt);
        buffer.StartCreditStream(1);
        buffer.AdjustCredit(1, 120);
        UNIT_ASSERT(!registry->Observe(AgeName, labels));
        UNIT_ASSERT_VALUES_EQUAL(count->Value.load(), 0);
        metrics.Flush(true);
        UNIT_ASSERT_VALUES_EQUAL(count->Value.load(), 4);
        UNIT_ASSERT_VALUES_EQUAL(credit->Value.load(), 120);

        buffer.StartCreditStream(2);
        auto next = buffer.GetLocalBufferLedger()->Acquire(2, now);
        buffer.AdjustCredit(1, -100);
        buffer.AdjustCredit(2, -30);
        metrics.Flush();
        UNIT_ASSERT_VALUES_EQUAL(count->Value.load(), 6);
        UNIT_ASSERT_VALUES_EQUAL(credit->Value.load(), -30);
        CheckAge(registry, labels, oldestAt, oldestAt);

        auto delivered = old.Split(3);
        delivered.Resize(0);
        metrics.Flush();
        UNIT_ASSERT_VALUES_EQUAL(count->Value.load(), 3);
        CheckAge(registry, labels, oldestAt, oldestAt);
        old.Resize(0);
        metrics.Flush();
        UNIT_ASSERT_VALUES_EQUAL(count->Value.load(), 2);
        CheckAge(registry, labels, now, now);
        next.Resize(0);
        buffer.FinishCreditStream(2);
        metrics.Flush();
        UNIT_ASSERT_VALUES_EQUAL(count->Value.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(credit->Value.load(), 0);
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
    }

    Y_UNIT_TEST(AgeRegistrationLivesUntilTheLastReader) {
        const auto registry = std::make_shared<TBufferGaugeRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        auto first = std::make_unique<TReaderMetrics>(registry, labels);
        auto second = std::make_unique<TReaderMetrics>(registry, labels);
        const auto now = TClock::now();
        auto held = first->GetBufferMetrics().GetLocalBufferLedger()->Acquire(1, now);
        first->Flush(true);
        second->Flush(true);
        CheckAge(registry, labels, now, now);
        held.Resize(0);
        first->Flush();
        first.reset();
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
        second.reset();
        UNIT_ASSERT(!registry->Observe(AgeName, labels));

        TReaderMetrics reopened(registry, labels);
        reopened.Flush(true);
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
        UNIT_ASSERT_VALUES_EQUAL(registry->DuplicateRegistrations.load(), 0);
    }

    Y_UNIT_TEST(MetricsRequireBothNameAndRegistry) {
        const auto registry = std::make_shared<TBufferGaugeRegistry>();
        TReadSessionSettings settings;
        UNIT_ASSERT(!TReaderMetrics::Create(registry, "endpoint:2135", "/Root", settings));
        settings.ReaderName("reader");
        UNIT_ASSERT(!TReaderMetrics::Create({}, "endpoint:2135", "/Root", settings));
    }

    Y_UNIT_TEST(WirePublishesCreditAndLiveBufferBeforeDelivery) {
        const auto* direct = std::getenv("PQ_EXPERIMENTAL_DIRECT_READ");
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        const auto registry = std::make_shared<TBufferGaugeRegistry>();
        const NMetrics::TLabels labels{
            {"database", setup.GetDatabase()},
            {"consumer", setup.GetConsumerName()},
            {"reader.name", "wire-reader"},
        };
        const auto count = registry->FindGauge({CountName, labels});
        const auto credit = registry->FindGauge({CreditName, labels});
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

        const auto grant = credit->Positive.GetFuture();
        UNIT_ASSERT(grant.Wait(Wait));
        const auto beforeWrite = TClock::now();
        setup.Write("message");
        UNIT_ASSERT(count->Positive.GetFuture().Wait(Wait));
        UNIT_ASSERT(reader->WaitEvent().Wait(Wait));
        UNIT_ASSERT_VALUES_EQUAL(count->Value.load(), 1);
        UNIT_ASSERT(credit->Value.load() <= grant.GetValueSync());
        CheckAge(registry, labels, beforeWrite, TClock::now());

        const auto data = reader->GetEvent(false);
        UNIT_ASSERT(data);
        UNIT_ASSERT(std::holds_alternative<TReadSessionEvent::TDataReceivedEvent>(*data));
        reader->Close(TDuration::Zero());
    }
}

} // namespace NYdb::NTopic::NTests
