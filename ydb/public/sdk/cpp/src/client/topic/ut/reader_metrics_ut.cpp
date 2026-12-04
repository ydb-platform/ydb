#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>

#include <library/cpp/testing/unittest/registar.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <mutex>
#include <set>

namespace NYdb::inline Dev::NTopic::NTests {

namespace {

using NYdb::NTests::TFakeMetricRegistry;
using NYdb::NTests::TMetricKey;

constexpr std::string_view ReaderName = "test-reader";
constexpr std::string_view SecondTopic = "second-topic";

// Reader counters reach the registry from a background thread, so tests wait for expected values.
// Counters implement only Inc, like the simplest backend: the SDK must not depend on Add.
class TTestMetricRegistry : public TFakeMetricRegistry {
    class TIncOnlyCounter : public NMetrics::ICounter {
    public:
        TIncOnlyCounter(TTestMetricRegistry& registry, TMetricKey key)
            : Registry(registry)
            , Key(std::move(key))
        {}

        void Inc() override {
            Registry.Inc(Key);
        }

    private:
        TTestMetricRegistry& Registry;
        TMetricKey Key;
    };

public:
    std::shared_ptr<NMetrics::ICounter> Counter(const std::string& name, const NMetrics::TLabels& labels,
        const std::string& description, const std::string& unit) override
    {
        if (!name.starts_with("ydb.topic.reader.")) {
            return TFakeMetricRegistry::Counter(name, labels, description, unit);
        }
        TMetricKey key{name, labels};
        {
            std::lock_guard guard(Lock);
            Values.emplace(key, 0);
        }
        Changed.notify_all();
        return std::make_shared<TIncOnlyCounter>(*this, std::move(key));
    }

    bool WaitFor(const std::string& name, const NMetrics::TLabels& labels, std::uint64_t expected) {
        std::unique_lock guard(Lock);
        return Changed.wait_for(guard, std::chrono::seconds(60), [&] {
            const auto it = Values.find(TMetricKey{name, labels});
            return it != Values.end() && it->second == expected;
        });
    }

    bool HasReaderCounters() {
        std::lock_guard guard(Lock);
        return !Values.empty();
    }

    std::function<void(const std::string& name)> OnInc;

private:
    void Inc(const TMetricKey& key) {
        {
            std::lock_guard guard(Lock);
            ++Values[key];
        }
        Changed.notify_all();
        if (OnInc) {
            OnInc(key.Name);
        }
    }

    std::mutex Lock;
    std::condition_variable Changed;
    std::map<TMetricKey, std::uint64_t> Values;
};

TReadSessionSettings MakeReadSettings(TTopicSdkTestSetup& setup, const std::string& readerName) {
    return TReadSessionSettings()
        .ConsumerName(setup.GetConsumerName())
        .AppendTopics(setup.GetTopicPath())
        .AppendTopics(setup.GetTopicPath(std::string(SecondTopic)))
        .ReaderName(readerName);
}

void WriteToTwoTopics(TTopicSdkTestSetup& setup, int messagesPerTopic) {
    setup.CreateTopic(std::string(SecondTopic));
    for (int i = 0; i < messagesPerTopic; ++i) {
        setup.Write(setup.GetTopicPath(), "message");
        setup.Write(setup.GetTopicPath(std::string(SecondTopic)), "message");
    }
}

std::set<std::string> ReadAndCommit(IReadSession& reader, std::uint64_t messagesPerTopic) {
    std::map<std::string, std::uint64_t> committed;
    for (;;) {
        reader.WaitEvent().Wait();
        auto event = reader.GetEvent(false);
        if (!event) {
            continue;
        }
        if (auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
            committed.emplace(start->GetPartitionSession()->GetTopicPath(), 0);
            start->Confirm();
        } else if (auto* data = std::get_if<TReadSessionEvent::TDataReceivedEvent>(&*event)) {
            data->Commit();
        } else if (auto* ack = std::get_if<TReadSessionEvent::TCommitOffsetAcknowledgementEvent>(&*event)) {
            committed[ack->GetPartitionSession()->GetTopicPath()] = ack->GetCommittedOffset();
            if (committed.size() == 2 && std::all_of(committed.begin(), committed.end(),
                    [&](const auto& topic) { return topic.second == messagesPerTopic; })) {
                std::set<std::string> topics;
                for (const auto& [topic, _] : committed) {
                    topics.insert(topic);
                }
                return topics;
            }
        } else {
            UNIT_FAIL("Unexpected event: " << DebugString(*event));
        }
    }
}

} // namespace

Y_UNIT_TEST_SUITE(ReaderMetrics) {
    Y_UNIT_TEST(CountsReadAndCommittedMessagesPerTopic) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        WriteToTwoTopics(setup, 3);

        auto registry = std::make_shared<TTestMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName)));
        const auto topics = ReadAndCommit(*reader, 3);

        for (const auto& topic : topics) {
            const NMetrics::TLabels labels{
                {"endpoint", setup.GetEndpoint()},
                {"database", setup.GetDatabase()},
                {"consumer", setup.GetConsumerName()},
                {"reader.name", std::string(ReaderName)},
                {"topic", topic},
            };
            for (const auto* name : {
                "ydb.topic.reader.received.messages",
                "ydb.topic.reader.delivered.messages",
                "ydb.topic.reader.commit.queued",
                "ydb.topic.reader.commit.acknowledged",
            }) {
                UNIT_ASSERT_C(registry->WaitFor(name, labels, 3), name << " " << topic);
            }
        }
        reader->Close(TDuration::Zero());
    }

    Y_UNIT_TEST(NoMetricsWithoutReaderName) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        WriteToTwoTopics(setup, 1);

        auto registry = std::make_shared<TTestMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, ""));
        ReadAndCommit(*reader, 1);

        UNIT_ASSERT(!registry->HasReaderCounters());
        reader->Close(TDuration::Zero());
    }

    Y_UNIT_TEST(CounterCanCloseAndReleaseReader) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write(setup.GetTopicPath(), "message");

        std::shared_ptr<IReadSession> reader;
        std::atomic<bool> closing = false;
        auto closed = NThreading::NewPromise();
        auto registry = std::make_shared<TTestMetricRegistry>();
        registry->OnInc = [&](const std::string& name) {
            if (name == "ydb.topic.reader.received.messages" && !closing.exchange(true)) {
                reader->Close(TDuration::Zero());
                reader.reset();
                closed.SetValue();
            }
        };

        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        reader = TTopicClient(driver).CreateReadSession(TReadSessionSettings()
            .ConsumerName(setup.GetConsumerName())
            .AppendTopics(setup.GetTopicPath())
            .ReaderName(std::string(ReaderName)));
        auto event = reader->GetEvent(true);
        UNIT_ASSERT(event);
        auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&*event);
        UNIT_ASSERT_C(start, DebugString(*event));
        start->Confirm();

        UNIT_ASSERT(closed.GetFuture().Wait(TDuration::Seconds(60)));
    }
}

} // namespace NYdb::NTopic::NTests
