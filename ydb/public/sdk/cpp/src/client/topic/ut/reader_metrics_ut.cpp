#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>

#include <library/cpp/testing/unittest/registar.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <mutex>

namespace NYdb::inline Dev::NTopic::NTests {

namespace {

using NYdb::NTests::TFakeMetricRegistry;
using NYdb::NTests::TMetricKey;

constexpr std::string_view ReaderName = "test-reader";

// Reader counters reach the registry from driver threads, so tests wait for expected values.
class TTestMetricRegistry : public TFakeMetricRegistry {
    class TCounter : public NMetrics::ICounter {
    public:
        TCounter(TTestMetricRegistry& registry, TMetricKey key)
            : Registry(registry)
            , Key(std::move(key))
        {}

        void Inc() override {
            Add(1);
        }

        void Add(std::uint64_t delta) override {
            Registry.Add(Key, delta);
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
        return std::make_shared<TCounter>(*this, std::move(key));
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

    std::function<void(const std::string& name)> OnAdd;

private:
    void Add(const TMetricKey& key, std::uint64_t delta) {
        {
            std::lock_guard guard(Lock);
            Values[key] += delta;
        }
        Changed.notify_all();
        if (OnAdd) {
            OnAdd(key.Name);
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
        .ReaderName(readerName);
}

std::string ReadAndCommit(IReadSession& reader, std::uint64_t messageCount) {
    std::string topicPath;
    for (;;) {
        reader.WaitEvent().Wait();
        auto event = reader.GetEvent(false);
        if (!event) {
            continue;
        }
        if (auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
            topicPath = start->GetPartitionSession()->GetTopicPath();
            start->Confirm();
        } else if (auto* data = std::get_if<TReadSessionEvent::TDataReceivedEvent>(&*event)) {
            data->Commit();
        } else if (auto* ack = std::get_if<TReadSessionEvent::TCommitOffsetAcknowledgementEvent>(&*event)) {
            if (ack->GetCommittedOffset() == messageCount) {
                return topicPath;
            }
        } else {
            UNIT_FAIL("Unexpected event: " << DebugString(*event));
        }
    }
}

} // namespace

Y_UNIT_TEST_SUITE(ReaderMetrics) {
    Y_UNIT_TEST(CountsReadAndCommittedMessages) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        for (int i = 0; i < 3; ++i) {
            setup.Write("message");
        }

        auto registry = std::make_shared<TTestMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName)));
        const auto topicPath = ReadAndCommit(*reader, 3);

        const NMetrics::TLabels labels{
            {"endpoint", setup.GetEndpoint()},
            {"database", setup.GetDatabase()},
            {"consumer", setup.GetConsumerName()},
            {"reader.name", std::string(ReaderName)},
            {"topic", topicPath},
        };
        for (const auto* name : {
            "ydb.topic.reader.received.messages",
            "ydb.topic.reader.delivered.messages",
            "ydb.topic.reader.commit.queued",
            "ydb.topic.reader.commit.acknowledged",
        }) {
            UNIT_ASSERT_C(registry->WaitFor(name, labels, 3), name);
        }
        reader->Close(TDuration::Zero());
    }

    Y_UNIT_TEST(NoMetricsWithoutReaderName) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message");

        auto registry = std::make_shared<TTestMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, ""));
        ReadAndCommit(*reader, 1);

        UNIT_ASSERT(!registry->HasReaderCounters());
        reader->Close(TDuration::Zero());
    }

    Y_UNIT_TEST(CounterCanCloseReaderFromReadCallback) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message");

        std::shared_ptr<IReadSession> reader;
        std::atomic<bool> closing = false;
        auto closed = NThreading::NewPromise();
        auto registry = std::make_shared<TTestMetricRegistry>();
        registry->OnAdd = [&](const std::string& name) {
            if (name == "ydb.topic.reader.received.messages" && !closing.exchange(true)) {
                reader->Close(TDuration::Zero());
                closed.SetValue();
            }
        };

        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName)));
        auto event = reader->GetEvent(true);
        UNIT_ASSERT(event);
        auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&*event);
        UNIT_ASSERT_C(start, DebugString(*event));
        start->Confirm();

        UNIT_ASSERT(closed.GetFuture().Wait(TDuration::Seconds(60)));
        reader.reset();
    }
}

} // namespace NYdb::NTopic::NTests
