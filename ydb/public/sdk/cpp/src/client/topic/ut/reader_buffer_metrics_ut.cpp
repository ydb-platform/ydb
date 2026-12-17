#include "ut_utils/reader_metrics_fixtures.h"
#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_metrics.h>
#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>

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

// Logs every Set of an up-down gauge with the registration it went through, fails the next Sets of a value to a
// series on request, and fails the test on Add: the buffer publishes absolute values only.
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
        std::map<std::pair<std::string, double>, int> FailNext;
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
            auto set = Key;
            set.Value = value;
            {
                std::lock_guard guard(Log->Lock);
                auto& failNext = Log->FailNext[{Key.Name, value}];
                set.Failed = failNext > 0;
                if (set.Failed) {
                    --failNext;
                }
                Log->Sets.push_back(set);
            }
            Updates->Notify();
            if (OnSet) {
                OnSet(Key.Name, value);
            }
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

    // Not an IDeltaCounter: the exporter charges its Add one unit of the turn per message.
    class TPerMessageCounter final : public NMetrics::ICounter {
    public:
        void Inc() override {}
    };

public:
    // Counters are not logged; a test spends a turn of the exporter with one.
    std::shared_ptr<NMetrics::ICounter> Counter(
        const std::string&, const NMetrics::TLabels&, const std::string&, const std::string&) override
    {
        return std::make_shared<TPerMessageCounter>();
    }

    std::shared_ptr<NMetrics::IGauge> Gauge(
        const std::string& name, const NMetrics::TLabels& labels, const std::string&, const std::string&) override
    {
        if (OnGaugeRequest) {
            OnGaugeRequest(name);
        }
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

    void FailNextSets(const std::string& name, double value, int count) {
        std::lock_guard guard(Log_->Lock);
        Log_->FailNext[{name, value}] = count;
    }

    // Set before the registry is shared.
    void Refuse(const std::string& name) {
        Log_->Refused.insert(name);
    }

    // Runs after each Set is logged. Set before the registry is shared.
    std::function<void(const std::string&, double)> OnSet;
    // Runs first in each Gauge() call: a throw registers nothing. Set before the registry is shared.
    std::function<void(const std::string&)> OnGaugeRequest;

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

// The data events of a delivery that took no compressed Kafka batch: the release does not look at them.
constexpr auto NoEvents = [](const auto&) {};

// Holds the export thread in the Set of 3 to the count series, after it is logged, until `release` is set. What the
// test does meanwhile is first seen by the next pass. With `thenThrow` that Set throws although it was applied.
std::function<void(const std::string&, double)> HoldCountSet(NThreading::TPromise<void> entered, NThreading::TFuture<void> release,
    bool thenThrow = false)
{
    return [entered, release, thenThrow](const std::string& name, double value) mutable {
        if (name == CountName && value == 3) {
            entered.SetValue();
            release.Wait(Wait);
            if (thenThrow) {
                throw std::runtime_error("Set failed after it was applied");
            }
        }
    };
}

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

        buffer.ReleaseDelivered(TDelivered().Add(first, 3), NoEvents);
        UNIT_ASSERT(WaitCount(*registry, labels, 3));
        CheckAge(registry, labels, oldestAt, oldestAt);
        buffer.ReleaseDelivered(TDelivered().Add(first, 1), NoEvents);
        UNIT_ASSERT(WaitCount(*registry, labels, 2));
        CheckAge(registry, labels, now, now);
        buffer.ReleaseDelivered(TDelivered().Add(second, 2), NoEvents);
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
        buffer.ReleaseDelivered(TDelivered().Add(response, 1000), NoEvents);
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
        buffer.ReleaseDelivered(TDelivered().Add(c, 1), NoEvents);
        buffer.ReleaseDelivered(TDelivered().Add(b, 1), NoEvents);
        state.Exporter->Start();
        UNIT_ASSERT(WaitCount(*registry, labels, 1));
        CheckAge(registry, labels, t0, t0);
        buffer.ReleaseDelivered(TDelivered().Add(a, 1), NoEvents);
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
        buffer.ReleaseDelivered(TDelivered().Add(service, 1), NoEvents); // a service message with offset 0, taken before older data
        state.Exporter->Start();
        UNIT_ASSERT(WaitCount(*registry, labels, 2));
        CheckAge(registry, labels, t0, t0);
        buffer.ReleaseDelivered(TDelivered().Add(old, 2), NoEvents);
        UNIT_ASSERT(WaitCount(*registry, labels, 0));
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
    }

    Y_UNIT_TEST(ReleasedResponseKeyCanBeReceivedAgain) {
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
        buffer.ReleaseDelivered(TDelivered().Add(b, 3), NoEvents);
        buffer.Release(&b);
        buffer.Receive(&b, 4, t2); // a new response object at the address of the one destroyed
        state.Exporter->Start();
        UNIT_ASSERT(WaitCount(*registry, labels, 6));
        CheckAge(registry, labels, t0, t0);
        buffer.ReleaseDelivered(TDelivered().Add(a, 2), NoEvents);
        UNIT_ASSERT(WaitCount(*registry, labels, 4));
        CheckAge(registry, labels, t2, t2);
    }

    Y_UNIT_TEST(DelayedResponsesHandedOverOutOfOrderSetTheAge) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        auto& buffer = state.Metrics->GetBufferMetrics();
        const int newer[3] = {};
        const int delayed[3] = {};
        const auto now = TClock::now();
        const auto t20 = now - std::chrono::seconds(20);
        const auto t30 = now - std::chrono::seconds(30);
        const auto t40 = now - std::chrono::seconds(40);
        for (int i = 0; i < 3; ++i) {
            buffer.Receive(&newer[i], 1, now - std::chrono::seconds(2 - i));
        }
        // Direct Read responses of another subsession, stamped before all of them, handed over later and out of order.
        buffer.Receive(&delayed[0], 1, t20);
        buffer.Receive(&delayed[1], 1, t40);
        buffer.Receive(&delayed[2], 1, t30);
        state.Exporter->Start();
        UNIT_ASSERT(WaitCount(*registry, labels, 6));
        CheckAge(registry, labels, t40, t40);
        buffer.ReleaseDelivered(TDelivered().Add(delayed[1], 1), NoEvents);
        CheckAge(registry, labels, t30, t30);
        buffer.ReleaseDelivered(TDelivered().Add(delayed[2], 1), NoEvents);
        CheckAge(registry, labels, t20, t20);
        buffer.ReleaseDelivered(TDelivered().Add(delayed[0], 1), NoEvents);
        CheckAge(registry, labels, now - std::chrono::seconds(2), now - std::chrono::seconds(2));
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
        buffer.ReleaseDelivered(TDelivered().Add(a, 1), NoEvents);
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
        auto entered = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        registry->OnSet = HoldCountSet(entered, release.GetFuture());
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        const int response = 0;
        state.Metrics->GetBufferMetrics().Receive(&response, 3, TClock::now());
        state.Exporter->Start();
        UNIT_ASSERT(entered.GetFuture().Wait(Wait));
        // The session's abort clears the buffer before the reader state is released, so the next pass is final.
        registry->FailNextSets(CountName, 0, 1);
        state.Metrics->GetBufferMetrics().Clear();
        state.Metrics.reset();
        release.SetValue();
        UNIT_ASSERT(registry->WaitUntil([&] { return Published(*registry, CountName, labels) == 0; }));
        state.Exporter->Stop();

        const auto sets = registry->Sets(CountName);
        UNIT_ASSERT_VALUES_EQUAL(sets.size(), 3u);
        UNIT_ASSERT(sets[0].Value == 3 && !sets[0].Failed);
        UNIT_ASSERT(sets[1].Value == 0 && sets[1].Failed);
        UNIT_ASSERT(sets[2].Value == 0 && !sets[2].Failed);
        UNIT_ASSERT(sets[1].Registration == sets[0].Registration && sets[2].Registration == sets[0].Registration);
    }

    Y_UNIT_TEST(SuccessorKeepsItsSeriesAgainstAFailedZeroOfTheOldState) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        auto entered = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        registry->OnSet = HoldCountSet(entered, release.GetFuture());
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        const NMetrics::TLabels other{{"reader.name", "other"}};
        TReaderState state(registry, labels);
        const int first = 0;
        const int second = 0;
        const int third = 0;
        state.Metrics->GetBufferMetrics().Receive(&first, 3, TClock::now());
        state.Exporter->Start();
        UNIT_ASSERT(entered.GetFuture().Wait(Wait));
        // The old state retires with a zero that the registry fails, and its successor on the same exporter receives
        // within the same pass: the next cycle serves the old state first, then the successor.
        registry->FailNextSets(CountName, 0, 1);
        state.Metrics->GetBufferMetrics().Clear();
        state.Metrics.reset();
        const auto successor = TReaderMetrics::Create(state.Exporter, registry, labels);
        successor->GetBufferMetrics().Receive(&second, 5, TClock::now());
        release.SetValue();
        UNIT_ASSERT(registry->WaitUntil([&] { return Published(*registry, CountName, labels) == 5; }));
        // A reader that receives now is served after whatever the old state carries into the next cycle.
        const auto later = TReaderMetrics::Create(state.Exporter, registry, other);
        later->GetBufferMetrics().Receive(&third, 1, TClock::now());
        UNIT_ASSERT(registry->WaitUntil([&] { return Published(*registry, CountName, other) == 1; }));

        UNIT_ASSERT(Published(*registry, CountName, labels) == 5);
        const auto sets = registry->Sets(CountName);
        UNIT_ASSERT_VALUES_EQUAL(sets.size(), 4u);
        UNIT_ASSERT(sets[0].Value == 3 && sets[1].Value == 0 && sets[1].Failed && sets[2].Value == 5);
        UNIT_ASSERT(sets[0].Registration != sets[2].Registration);
        state.Exporter->Stop();
    }

    Y_UNIT_TEST(OldStateZeroLandsWhenItsSuccessorNeverPublished) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        auto entered = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        registry->OnSet = HoldCountSet(entered, release.GetFuture());
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        const int response = 0;
        state.Metrics->GetBufferMetrics().Receive(&response, 3, TClock::now());
        state.Exporter->Start();
        UNIT_ASSERT(entered.GetFuture().Wait(Wait));
        // The old state retires with a zero that the registry fails, and a successor with the same labels is created
        // and retired before its first pass, so it never publishes.
        registry->FailNextSets(CountName, 0, 1);
        state.Metrics->GetBufferMetrics().Clear();
        state.Metrics.reset();
        TReaderMetrics::Create(state.Exporter, registry, labels);
        release.SetValue();
        UNIT_ASSERT(registry->WaitUntil([&] { return Published(*registry, CountName, labels) == 0; }));
    }

    Y_UNIT_TEST(SuccessorThatWroteOnlyTheCreditLeavesTheCountToTheOldZero) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        auto entered = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        registry->OnSet = HoldCountSet(entered, release.GetFuture());
        auto requested = NThreading::NewPromise();
        auto retired = NThreading::NewPromise();
        // The second registration of the count is the successor's, in the cycle in which the old state's zero failed.
        // It fails once the successor is retired, so the successor never sends its count.
        registry->OnGaugeRequest = [requested, successorRetired = retired.GetFuture(), requests = 0](const std::string& name) mutable {
            if (name == CountName && ++requests == 2) {
                requested.SetValue();
                successorRetired.Wait(Wait);
                throw std::runtime_error("Gauge failed");
            }
        };
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        const int response = 0;
        state.Metrics->GetBufferMetrics().Receive(&response, 3, TClock::now());
        state.Exporter->Start();
        UNIT_ASSERT(entered.GetFuture().Wait(Wait));
        registry->FailNextSets(CountName, 0, 1);
        state.Metrics->GetBufferMetrics().Clear();
        state.Metrics.reset();
        auto successor = TReaderMetrics::Create(state.Exporter, registry, labels);
        release.SetValue();
        UNIT_ASSERT(requested.GetFuture().Wait(Wait));
        successor.reset();
        retired.SetValue();
        // The successor still sends its credit in that pass. The old state sends its zero of the count again next cycle.
        UNIT_ASSERT(registry->WaitUntil([&] { return Published(*registry, CountName, labels) == 0; }));
        state.Exporter->Stop();

        const auto credits = registry->Sets(CreditName);
        UNIT_ASSERT_VALUES_EQUAL(credits.size(), 2u);
        UNIT_ASSERT(credits[1].Registration != credits[0].Registration && !credits[1].Failed);
    }

    Y_UNIT_TEST(OldReaderPublishingLateDoesNotOverwriteItsSuccessor) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        // The first two registrations are the old reader's count and credit: its first pass sends neither.
        registry->OnGaugeRequest = [requests = 0](const std::string&) mutable {
            if (++requests <= 2) {
                throw std::runtime_error("Gauge failed");
            }
        };
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        const NMetrics::TLabels other{{"reader.name", "other"}};
        // The old reader's session is gone, but an event that the application keeps holds its state.
        TReaderState state(registry, labels);
        const auto successor = TReaderMetrics::Create(state.Exporter, registry, labels);
        auto& buffer = successor->GetBufferMetrics();
        const int response = 0;
        buffer.Receive(&response, 5, TClock::now());
        buffer.StartCreditStream(1);
        buffer.AdjustCredit(1, 10);
        state.Exporter->Start();
        UNIT_ASSERT(registry->WaitUntil([&] {
            return Published(*registry, CountName, labels) == 5 && Published(*registry, CreditName, labels) == 10;
        }));
        // The old reader's next turn comes before that of a reader that receives now: once the latter has published,
        // the old reader has had its chance to write.
        const auto later = TReaderMetrics::Create(state.Exporter, registry, other);
        const int laterResponse = 0;
        later->GetBufferMetrics().Receive(&laterResponse, 1, TClock::now());
        UNIT_ASSERT(registry->WaitUntil([&] { return Published(*registry, CountName, other) == 1; }));

        UNIT_ASSERT(Published(*registry, CountName, labels) == 5);
        UNIT_ASSERT(Published(*registry, CreditName, labels) == 10);
        state.Exporter->Stop();
    }

    Y_UNIT_TEST(OldReaderOnAnotherDriverDoesNotOverwriteItsSuccessor) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        auto entered = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        // The old reader's export thread waits in the registration of its credit, after its count is published.
        registry->OnGaugeRequest = [entered, resume = release.GetFuture()](const std::string& name) mutable {
            if (name == CreditName && !entered.HasValue()) {
                entered.SetValue();
                resume.Wait(Wait);
            }
        };
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        const int first = 0;
        const int second = 0;
        state.Metrics->GetBufferMetrics().Receive(&first, 3, TClock::now());
        state.Exporter->Start();
        UNIT_ASSERT(entered.GetFuture().Wait(Wait));
        UNIT_ASSERT(Published(*registry, CountName, labels) == 3);
        // The old session closes: its final zero is left to its driver's next passes, and the first attempt fails.
        registry->FailNextSets(CountName, 0, 1);
        state.Metrics->GetBufferMetrics().Clear();
        state.Metrics.reset();
        // A reader with the same name starts on another driver with the same registry.
        const auto otherDriver = std::make_shared<NObservability::TMetricExporter>(
            NObservability::TMetricExporter::TScope{}, std::chrono::milliseconds(1));
        const auto successor = TReaderMetrics::Create(otherDriver, registry, labels);
        successor->GetBufferMetrics().Receive(&second, 5, TClock::now());
        otherDriver->Start();
        UNIT_ASSERT(registry->WaitUntil([&] { return Published(*registry, CountName, labels) == 5; }));
        release.SetValue();
        // The old state lets go of the registry once it has nothing left to publish.
        state.WaitRegistryReleased();

        UNIT_ASSERT(Published(*registry, CountName, labels) == 5);
        otherDriver->Stop();
    }

    Y_UNIT_TEST(GaugeRegistrationAndItsSetAreChargedSeparately) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        const NMetrics::TLabels first{{"reader.name", "first"}};
        const NMetrics::TLabels second{{"reader.name", "second"}};
        TReaderState state(registry, first);
        // The topic of the first reader takes its counter registration and all but one unit of the turn. That unit
        // registers the count gauge, whose Set waits for the reader's next turn, after the second reader's turn.
        state.Metrics->GetTopic("topic")->ReceivedMessages.Add(NObservability::TMetricExporter::WorkPerTurn - 2);
        const auto other = TReaderMetrics::Create(state.Exporter, registry, second);
        state.Exporter->Start();
        UNIT_ASSERT(registry->WaitUntil([&] {
            return Published(*registry, CountName, first) == 0 && Published(*registry, CountName, second) == 0;
        }));

        const auto sets = registry->Sets(CountName);
        UNIT_ASSERT_VALUES_EQUAL(sets.size(), 2u);
        UNIT_ASSERT(sets[0].Labels == second && sets[1].Labels == first);
        UNIT_ASSERT(sets[1].Registration < sets[0].Registration);
    }

    Y_UNIT_TEST(ErrorOfABatchThatAnnouncesNoRecordsIsBufferedAfterItsResponseWasTaken) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        auto& buffer = state.Metrics->GetBufferMetrics();
        // A Kafka batch header that announces no records: magic 2 and a BatchLength of 49 that ends with RecordsCount.
        std::string batch(61, '\0');
        batch[11] = 49;
        batch[16] = 2;
        const int taken = 0;
        const int empty = 0;
        const auto t1 = TClock::now();
        const auto t0 = t1 - std::chrono::seconds(10);
        buffer.Receive(&taken, 1, t0);
        buffer.Receive(&empty, 0, t1); // a response whose only message is such a batch
        buffer.ReleaseDelivered(TDelivered().Add(taken, 1), NoEvents);
        state.Exporter->Start();
        // Each batch fails to decompress and is delivered as one message that carries the error.
        buffer.DropUndecoded(&taken, Ydb::Topic::CODEC_KAFKA_BATCH, batch);
        UNIT_ASSERT(WaitCount(*registry, labels, 1));
        CheckAge(registry, labels, t0, t0);
        buffer.DropUndecoded(&empty, Ydb::Topic::CODEC_KAFKA_BATCH, batch);
        UNIT_ASSERT(WaitCount(*registry, labels, 2));
        buffer.ReleaseDelivered(TDelivered().Add(taken, 1).Add(empty, 1), NoEvents);
        UNIT_ASSERT(WaitCount(*registry, labels, 0));
        UNIT_ASSERT(registry->Observe(AgeName, labels) == 0.0);
    }

    Y_UNIT_TEST(SetThatWroteAndThrewIsSentAgainWithTheCurrentValue) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        auto entered = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        registry->OnSet = HoldCountSet(entered, release.GetFuture(), true);
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        auto& buffer = state.Metrics->GetBufferMetrics();
        const int response = 0;
        state.Exporter->Start();
        UNIT_ASSERT(WaitCount(*registry, labels, 0));
        buffer.Receive(&response, 3, TClock::now());
        UNIT_ASSERT(entered.GetFuture().Wait(Wait));
        // The registry holds 3, and the buffer drains back to the last value known to be published.
        buffer.ReleaseDelivered(TDelivered().Add(response, 3), NoEvents);
        release.SetValue();
        UNIT_ASSERT(WaitCount(*registry, labels, 0));
    }

    Y_UNIT_TEST(FinalZeroFollowsAFirstSetThatWroteAndThrew) {
        const auto registry = std::make_shared<TSetLogRegistry>();
        auto entered = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        registry->OnSet = HoldCountSet(entered, release.GetFuture(), true);
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderState state(registry, labels);
        const int response = 0;
        state.Metrics->GetBufferMetrics().Receive(&response, 3, TClock::now());
        state.Exporter->Start();
        UNIT_ASSERT(entered.GetFuture().Wait(Wait));
        state.Metrics->GetBufferMetrics().Clear();
        state.Metrics.reset();
        release.SetValue();
        UNIT_ASSERT(registry->WaitUntil([&] { return Published(*registry, CountName, labels) == 0; }));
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

} // namespace NYdb::NTopic::NTests
