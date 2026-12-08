#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_metrics.h>
#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>
#include <ydb/public/sdk/cpp/tests/integration/topic/utils/managed_executor.h>

#include <library/cpp/testing/unittest/registar.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <functional>
#include <iterator>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

namespace NYdb::inline Dev::NTopic::NTests {
namespace {

constexpr auto CountName = "ydb.topic.reader.local_buffer.messages";
constexpr auto AgeName = "ydb.topic.reader.local_buffer.message_age.max";
constexpr auto CreditName = "ydb.topic.reader.credit_balance_bytes";
constexpr auto Wait = TDuration::Seconds(10);
using TClock = std::chrono::steady_clock;

// Logs every Set of an up-down gauge with the registration it went through, fails the next Sets of a series
// on request, and fails the test on Add: the buffer publishes absolute values only.
class TSetLogRegistry final : public NYdb::NTests::TFakeObservableGaugeRegistry {
public:
    struct TSet {
        std::string Name;
        NMetrics::TLabels Labels;
        size_t Registration; // one per Gauge() call
        double Value;
        bool Failed;
    };

private:
    struct TLog {
        std::mutex Lock;
        std::vector<TSet> Sets;
        std::map<std::string, int> FailNext;
        std::map<std::string, int> Requests;
        std::set<std::string> Refused;
        size_t Registrations = 0;
    };

    class TLoggedGauge final : public NMetrics::IGauge {
    public:
        TLoggedGauge(TSet key, std::shared_ptr<TLog> log, std::shared_ptr<NYdb::NTests::TFakeMetricUpdates> updates,
            std::function<void(const std::string&, double)> onSet)
            : Key(std::move(key))
            , Log(std::move(log))
            , Updates(std::move(updates))
            , OnSet(std::move(onSet))
        {}

        void Set(double value) override {
            if (OnSet) {
                OnSet(Key.Name, value);
            }
            auto set = Key;
            set.Value = value;
            {
                std::lock_guard guard(Log->Lock);
                auto& failNext = Log->FailNext[Key.Name];
                set.Failed = failNext > 0;
                if (set.Failed) {
                    --failNext;
                }
                Log->Sets.push_back(set);
            }
            Updates->Notify();
            if (set.Failed) {
                throw std::runtime_error("Set failed");
            }
        }

        void Add(double) override {
            UNIT_FAIL("Expected an absolute Set");
        }

    private:
        const TSet Key;
        const std::shared_ptr<TLog> Log;
        const std::shared_ptr<NYdb::NTests::TFakeMetricUpdates> Updates;
        const std::function<void(const std::string&, double)> OnSet;
    };

public:
    std::shared_ptr<NMetrics::IGauge> Gauge(
        const std::string& name, const NMetrics::TLabels& labels, const std::string&, const std::string&) override
    {
        std::lock_guard guard(Log_->Lock);
        ++Log_->Requests[name];
        if (Log_->Refused.contains(name)) {
            return nullptr;
        }
        return std::make_shared<TLoggedGauge>(TSet{name, labels, ++Log_->Registrations, 0, false}, Log_, Updates_, OnSet);
    }

    std::vector<TSet> Sets(const std::string& name) const {
        std::lock_guard guard(Log_->Lock);
        std::vector<TSet> sets;
        std::copy_if(Log_->Sets.begin(), Log_->Sets.end(), std::back_inserter(sets),
            [&](const TSet& set) { return set.Name == name; });
        return sets;
    }

    int Requests(const std::string& name) const {
        std::lock_guard guard(Log_->Lock);
        const auto it = Log_->Requests.find(name);
        return it == Log_->Requests.end() ? 0 : it->second;
    }

    void FailNextSets(const std::string& name, int count) {
        std::lock_guard guard(Log_->Lock);
        Log_->FailNext[name] = count;
    }

    // Set before the registry is shared.
    void Refuse(const std::string& name) {
        Log_->Refused.insert(name);
    }

    // Set before the registry is shared with a driver.
    std::function<void(const std::string&, double)> OnSet;

private:
    const std::shared_ptr<TLog> Log_ = std::make_shared<TLog>();
};

// What the read session's accumulator holds after an event: the messages it took per response.
class TDelivered {
public:
    struct TCounter {
        std::size_t MessagesCount = 0;
    };

    TDelivered& Add(const int& response, std::size_t count) {
        Counters[std::shared_ptr<const int>(std::shared_ptr<const int>(), &response)].MessagesCount += count;
        return *this;
    }

    const auto& GetCounters() const {
        return Counters;
    }

private:
    std::map<std::shared_ptr<const int>, TCounter> Counters;
};

// A reader state on an exporter of its own, without a driver. The test starts the exporter.
struct TReaderState {
    TReaderState(std::shared_ptr<TSetLogRegistry> registry, NMetrics::TLabels labels)
        : Metrics(TReaderMetrics::Create(Exporter, std::move(registry), std::move(labels)))
    {}

    ~TReaderState() {
        Exporter->Stop();
    }

    const std::shared_ptr<NObservability::TMetricExporter> Exporter = std::make_shared<NObservability::TMetricExporter>(
        NObservability::TMetricExporter::TScope{}, std::chrono::milliseconds(1));
    std::shared_ptr<TReaderMetrics> Metrics;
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

// The value the registry got last for a series; nullopt while it got none.
std::optional<double> Published(const TSetLogRegistry& registry, const std::string& name, const NMetrics::TLabels& labels) {
    std::optional<double> value;
    for (const auto& set : registry.Sets(name)) {
        if (set.Labels == labels && !set.Failed) {
            value = set.Value;
        }
    }
    return value;
}

// Waits until the export thread has published `count` and registered the age gauge.
bool WaitCount(TSetLogRegistry& registry, const NMetrics::TLabels& labels, double count) {
    return registry.WaitUntil([&] {
        return Published(registry, CountName, labels) == count && registry.HasGauge(AgeName, labels);
    });
}

void CheckAge(const std::shared_ptr<TSetLogRegistry>& registry, const NMetrics::TLabels& labels,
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
        const auto registry = std::make_shared<TSetLogRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        auto& buffer = state.Metrics->GetBufferMetrics();
        const int first = 0;
        const int second = 0;
        const auto now = TClock::now();
        const auto oldestAt = now - std::chrono::seconds(10);
        buffer.Receive(&first, 4, oldestAt);
        buffer.StartCreditStream(1);
        buffer.AdjustCredit(1, 120);
        UNIT_ASSERT(!registry->Observe(AgeName, labels));
        UNIT_ASSERT(!Published(*registry, CountName, labels));
        state.Exporter->Start();
        UNIT_ASSERT(WaitCount(*registry, labels, 4));
        UNIT_ASSERT(registry->WaitUntil([&] { return Published(*registry, CreditName, labels) == 120; }));

        buffer.StartCreditStream(2);
        buffer.Receive(&second, 2, now);
        buffer.AdjustCredit(1, -100);
        buffer.AdjustCredit(2, -30);
        UNIT_ASSERT(WaitCount(*registry, labels, 6));
        UNIT_ASSERT(registry->WaitUntil([&] { return Published(*registry, CreditName, labels) == -30; }));
        CheckAge(registry, labels, oldestAt, oldestAt);

        buffer.ReleaseDelivered(TDelivered().Add(first, 3));
        UNIT_ASSERT(WaitCount(*registry, labels, 3));
        CheckAge(registry, labels, oldestAt, oldestAt);
        buffer.ReleaseDelivered(TDelivered().Add(first, 1));
        UNIT_ASSERT(WaitCount(*registry, labels, 2));
        CheckAge(registry, labels, now, now);
        buffer.ReleaseDelivered(TDelivered().Add(second, 2));
        buffer.FinishCreditStream(2);
        UNIT_ASSERT(WaitCount(*registry, labels, 0));
        UNIT_ASSERT(registry->WaitUntil([&] { return Published(*registry, CreditName, labels) == 0; }));
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
    }

    Y_UNIT_TEST(AgeAndPendingCountsBelongToEachReader) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        const NMetrics::TLabels a{{"endpoint", "endpoint"}, {"reader.name", "first"}};
        const NMetrics::TLabels b{{"endpoint", "endpoint"}, {"reader.name", "second"}};
        const int firstResponse = 0;
        const int secondResponse = 0;
        const auto now = TClock::now();
        const auto oldest = now - std::chrono::seconds(10);
        TReaderState second(registry, b);
        second.Metrics->GetBufferMetrics().Receive(&secondResponse, 4, now);
        second.Exporter->Start();
        UNIT_ASSERT(WaitCount(*registry, b, 4));
        {
            TReaderState first(registry, a);
            first.Metrics->GetBufferMetrics().Receive(&firstResponse, 2, oldest);
            UNIT_ASSERT(!registry->Observe(AgeName, a));
            first.Exporter->Start();
            UNIT_ASSERT(WaitCount(*registry, a, 2));
            CheckAge(registry, a, oldest, oldest);
            CheckAge(registry, b, now, now);
            // The session's abort clears the buffer before the reader state is released.
            first.Metrics->GetBufferMetrics().Clear();
            first.Metrics.reset();
            UNIT_ASSERT(registry->WaitUntil([&] {
                return Published(*registry, CountName, a) == 0 && !registry->HasGauge(AgeName, a);
            }));
        }
        UNIT_ASSERT(!registry->Observe(AgeName, a));
        CheckAge(registry, b, now, now);
        UNIT_ASSERT(Published(*registry, CountName, b) == 4);
        TReaderState reopened(registry, a);
        reopened.Exporter->Start();
        UNIT_ASSERT(WaitCount(*registry, a, 0));
        UNIT_ASSERT(registry->Observe(AgeName, a) == 0.0);
    }

    Y_UNIT_TEST(TakeReleasesResponseInOneCall) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        auto& buffer = state.Metrics->GetBufferMetrics();
        const int response = 0;
        buffer.Receive(&response, 1000, TClock::now());
        state.Exporter->Start();
        UNIT_ASSERT(WaitCount(*registry, labels, 1000));
        buffer.ReleaseDelivered(TDelivered().Add(response, 1000));
        UNIT_ASSERT(WaitCount(*registry, labels, 0));
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
    }

    Y_UNIT_TEST(FullyTakenResponsesAreReleasedOutOfOrder) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        auto& buffer = state.Metrics->GetBufferMetrics();
        const int a = 0;
        const int b = 0;
        const int c = 0;
        const auto t2 = TClock::now();
        const auto t1 = t2 - std::chrono::seconds(10);
        const auto t0 = t2 - std::chrono::seconds(20);
        buffer.Receive(&a, 1, t0);
        buffer.Receive(&b, 1, t1);
        buffer.Receive(&c, 1, t2);
        buffer.ReleaseDelivered(TDelivered().Add(c, 1));
        buffer.ReleaseDelivered(TDelivered().Add(b, 1));
        state.Exporter->Start();
        UNIT_ASSERT(WaitCount(*registry, labels, 1));
        CheckAge(registry, labels, t0, t0);
        buffer.ReleaseDelivered(TDelivered().Add(a, 1));
        UNIT_ASSERT(WaitCount(*registry, labels, 0));
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
    }

    Y_UNIT_TEST(TakeConsumesOnlyItsOwnResponse) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        auto& buffer = state.Metrics->GetBufferMetrics();
        const int old = 0;
        const int service = 0;
        const auto t1 = TClock::now();
        const auto t0 = t1 - std::chrono::seconds(10);
        buffer.Receive(&old, 2, t0);
        buffer.Receive(&service, 1, t1);
        buffer.ReleaseDelivered(TDelivered().Add(service, 1)); // a service message with offset 0, taken before older data
        state.Exporter->Start();
        UNIT_ASSERT(WaitCount(*registry, labels, 2));
        CheckAge(registry, labels, t0, t0);
        buffer.ReleaseDelivered(TDelivered().Add(old, 2));
        UNIT_ASSERT(WaitCount(*registry, labels, 0));
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
    }

    Y_UNIT_TEST(FullyTakenResponseKeyCanBeReceivedAgain) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        auto& buffer = state.Metrics->GetBufferMetrics();
        const int a = 0;
        const int b = 0;
        const auto t2 = TClock::now();
        const auto t1 = t2 - std::chrono::seconds(10);
        const auto t0 = t2 - std::chrono::seconds(20);
        buffer.Receive(&a, 2, t0);
        buffer.Receive(&b, 3, t1);
        buffer.ReleaseDelivered(TDelivered().Add(b, 3));
        buffer.Receive(&b, 4, t2); // a new response object at the address of the one fully taken
        state.Exporter->Start();
        UNIT_ASSERT(WaitCount(*registry, labels, 6));
        CheckAge(registry, labels, t0, t0);
        buffer.ReleaseDelivered(TDelivered().Add(a, 2));
        UNIT_ASSERT(WaitCount(*registry, labels, 4));
        CheckAge(registry, labels, t2, t2);
    }

    Y_UNIT_TEST(ResponseHandedOverOutOfOrderSetsTheAge) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        auto& buffer = state.Metrics->GetBufferMetrics();
        const int newer = 0;
        const int older = 0;
        const auto t1 = TClock::now();
        const auto t0 = t1 - std::chrono::seconds(10);
        buffer.Receive(&newer, 1, t1);
        buffer.Receive(&older, 1, t0); // a Direct Read response stamped earlier and handed over later
        state.Exporter->Start();
        UNIT_ASSERT(WaitCount(*registry, labels, 2));
        CheckAge(registry, labels, t0, t0);
        buffer.ReleaseDelivered(TDelivered().Add(older, 1));
        CheckAge(registry, labels, t1, t1);
    }

    Y_UNIT_TEST(AgeFollowsOldestResponseWithoutExport) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        auto& buffer = state.Metrics->GetBufferMetrics();
        const int a = 0;
        const int b = 0;
        const int c = 0;
        const auto t2 = TClock::now();
        const auto t1 = t2 - std::chrono::seconds(10);
        const auto t0 = t2 - std::chrono::seconds(20);
        buffer.Receive(&a, 1, t0);
        buffer.Receive(&b, 1, t1);
        buffer.Receive(&c, 1, t2);
        state.Exporter->Start();
        UNIT_ASSERT(WaitCount(*registry, labels, 3));
        CheckAge(registry, labels, t0, t0);
        buffer.ReleaseDelivered(TDelivered().Add(a, 1));
        CheckAge(registry, labels, t1, t1);
        buffer.Release(&b);
        CheckAge(registry, labels, t2, t2);
        buffer.Clear();
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
    }

    Y_UNIT_TEST(BufferSeriesGetAZeroPointBeforeAnyData) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        state.Exporter->Start();
        UNIT_ASSERT(registry->WaitUntil([&] {
            return Published(*registry, CountName, labels) == 0 && Published(*registry, CreditName, labels) == 0
                && registry->HasGauge(AgeName, labels);
        }));
        const auto points = registry->Sets(CountName).size() + registry->Sets(CreditName).size();
        state.Exporter->Stop();
        UNIT_ASSERT_VALUES_EQUAL(registry->Sets(CountName).size() + registry->Sets(CreditName).size(), points);
    }

    Y_UNIT_TEST(FailedFinalZeroIsRetriedBeforeTheHandleIsReleased) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        const int first = 0;
        const int second = 0;
        state.Metrics->GetBufferMetrics().Receive(&first, 3, TClock::now());
        state.Exporter->Start();
        UNIT_ASSERT(WaitCount(*registry, labels, 3));
        registry->FailNextSets(CountName, 1);
        // The session's abort clears the buffer before the reader state is released.
        state.Metrics->GetBufferMetrics().Clear();
        state.Metrics.reset();
        UNIT_ASSERT(registry->WaitUntil([&] {
            const auto sets = registry->Sets(CountName);
            return std::any_of(sets.begin(), sets.end(), [](const auto& set) { return set.Failed; })
                && Published(*registry, CountName, labels) == 0;
        }));

        const auto successor = TReaderMetrics::Create(state.Exporter, registry, labels);
        successor->GetBufferMetrics().Receive(&second, 5, TClock::now());
        UNIT_ASSERT(registry->WaitUntil([&] { return Published(*registry, CountName, labels) == 5; }));
        state.Exporter->Stop();

        const auto sets = registry->Sets(CountName);
        const auto failed = std::find_if(sets.begin(), sets.end(), [](const auto& set) { return set.Failed; });
        UNIT_ASSERT(failed != sets.end() && failed->Value == 0);
        const auto retried = std::next(failed);
        UNIT_ASSERT(retried != sets.end() && !retried->Failed && retried->Value == 0);
        UNIT_ASSERT(std::all_of(sets.begin(), std::next(retried),
            [&](const auto& set) { return set.Registration == failed->Registration; }));
    }

    Y_UNIT_TEST(RecreatedReaderStartsFromZeroAfterTheOldStateRetired) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        const int first = 0;
        const int second = 0;
        state.Metrics->GetBufferMetrics().Receive(&first, 3, TClock::now());
        state.Exporter->Start();
        UNIT_ASSERT(WaitCount(*registry, labels, 3));
        // The session's abort clears the buffer before the reader state is released.
        state.Metrics->GetBufferMetrics().Clear();
        state.Metrics.reset();
        const auto successor = TReaderMetrics::Create(state.Exporter, registry, labels);
        successor->GetBufferMetrics().Receive(&second, 5, TClock::now());
        UNIT_ASSERT(registry->WaitUntil([&] { return Published(*registry, CountName, labels) == 5; }));
        state.Exporter->Stop();

        const auto sets = registry->Sets(CountName);
        UNIT_ASSERT(!sets.empty());
        const auto old = sets.front().Registration;
        const auto firstOfSuccessor = std::find_if(sets.begin(), sets.end(),
            [&](const auto& set) { return set.Registration != old; });
        UNIT_ASSERT(std::none_of(firstOfSuccessor, sets.end(), [&](const auto& set) { return set.Registration == old; }));
        const auto values = [](auto begin, auto end) {
            std::vector<double> result;
            std::transform(begin, end, std::back_inserter(result), [](const auto& set) { return set.Value; });
            return result;
        };
        UNIT_ASSERT(values(sets.begin(), firstOfSuccessor) == std::vector<double>({3, 0}));
        const auto successorValues = values(firstOfSuccessor, sets.end());
        // The successor's first pass may still see its buffer empty and publish its zero point.
        UNIT_ASSERT(successorValues == std::vector<double>({5, 0}) || successorValues == std::vector<double>({0, 5, 0}));
    }

    Y_UNIT_TEST(RefusedBufferGaugeIsNotRequestedAgain) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        registry->Refuse(CountName);
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        auto& buffer = state.Metrics->GetBufferMetrics();
        const int first = 0;
        const int second = 0;
        state.Exporter->Start();
        buffer.StartCreditStream(1);
        // The credit is published by the same pass as the count, so it tells when that pass has run.
        buffer.Receive(&first, 1, TClock::now());
        buffer.AdjustCredit(1, 10);
        UNIT_ASSERT(registry->WaitUntil([&] { return Published(*registry, CreditName, labels) == 10; }));
        buffer.Receive(&second, 1, TClock::now());
        buffer.AdjustCredit(1, 10);
        UNIT_ASSERT(registry->WaitUntil([&] { return Published(*registry, CreditName, labels) == 20; }));
        state.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(registry->Requests(CountName), 1);
        UNIT_ASSERT(registry->Sets(CountName).empty());
    }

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

        UNIT_ASSERT(reader->WaitEvent().Wait(Wait));
        const auto data = reader->GetEvent(false);
        UNIT_ASSERT(data);
        UNIT_ASSERT(std::holds_alternative<TReadSessionEvent::TDataReceivedEvent>(*data));
        UNIT_ASSERT(WaitCount(*registry, labels, 0));
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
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
