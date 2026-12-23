#include <ydb/public/sdk/cpp/src/client/impl/endpoints/endpoints.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <library/cpp/threading/future/core/future.h>

#include <util/system/event.h>
#include <util/system/thread.h>
#include <util/random/random.h>
#include <util/string/builder.h>

#include <chrono>
#include <limits>
#include <unordered_set>

using namespace NYdb;

class TTestObj : public NYdb::TEndpointObj {
public:
    TTestObj(int& counter)
        : Counter_(&counter)
    { }

    TTestObj()
        : Counter_(nullptr)
    { }

    ~TTestObj() {
        if (ObjectRegistred() && Counter_) {
            (*Counter_)++;
        }
        Unlink();
    }

    virtual void OnEndpointRemoved() {
        HostRemoved_ = true;
    }

    bool HostRemoved() const {
        return HostRemoved_;
    }

    bool HostRemoved_ = false;

    int* Counter_;
};

class TDiscoveryEmulator : public TThread {
public:
    TDiscoveryEmulator(TEndpointElectorSafe& elector, ui64 maxEvents)
        : TThread(&ThreadProc, this)
        , Elector_(elector)
        , MaxEvents_(maxEvents)
    {
        Finished_.store(false);
    }

    static void* ThreadProc(void* _this) {
        SetCurrentThreadName("TDiscoveryEmulator");
        static_cast<TDiscoveryEmulator*>(_this)->Exec();
        return nullptr;
    }

    void Exec() {
        for (ui64 i = 0; i < MaxEvents_; i++) {
            ui8 mask = RandomNumber<ui8>(16);
            std::vector<TEndpointRecord> endpoints;

            for (size_t i = 0; i < Pool_.size(); i++) {
                if (mask & (1 << i))
                    endpoints.emplace_back(Pool_[i]);
            }

            Elector_.SetNewState(std::move(endpoints));

            if (i % 256 == 0) {
                Sleep(TDuration::MilliSeconds(10));
            }
        }
        Finished_.store(true);
    }

    const std::vector<TEndpointRecord>& GetPool() const {
        return Pool_;
    }

    bool Finished() const {
        return Finished_.load();
    }

private:
    TEndpointElectorSafe& Elector_;
    ui64 MaxEvents_;
    std::atomic_bool Finished_;

    static const std::vector<TEndpointRecord> Pool_;
};

const std::vector<TEndpointRecord> TDiscoveryEmulator::Pool_ = std::vector<TEndpointRecord>{{"One", 1}, {"Two", 2}, {"Three", 3}, {"Four", 4}};

Y_UNIT_TEST_SUITE(CheckUtils) {

    Y_UNIT_TEST(NewPromiseInitialized) {
        NThreading::TPromise<void> promise = NThreading::NewPromise<void>();
        UNIT_ASSERT(promise.Initialized());
    }

    Y_UNIT_TEST(PromiseDefaultCtorNotInitialized) {
        NThreading::TPromise<void> promise;
        UNIT_ASSERT(!promise.Initialized());
    }
}

Y_UNIT_TEST_SUITE(EndpointElector) {

    Y_UNIT_TEST(Empty) {
        TEndpointElectorSafe elector;
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey()).Endpoint, "");
    }

    Y_UNIT_TEST(GetEndpoint) {
        TEndpointElectorSafe elector;
        elector.SetNewState(std::vector<TEndpointRecord>{{"Two", 0, "", 2}, {"One", 0, "", 1}});
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey("One", 0), true).Endpoint, "One");
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey("Two", 0), true).Endpoint, "Two");
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey("", 1), true).NodeId, 1);
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey("", 2), true).NodeId, 2);
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey("Three", 0), true).Endpoint, "");
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey("", 3), true).NodeId, 0);
        UNIT_ASSERT_VALUES_EQUAL(TStringBuilder() << TEndpointKey("One", 1), "{ Endpoint: One, NodeId: 1}");
    }

    Y_UNIT_TEST(DiffOnRemove) {
        TEndpointElectorSafe elector;
        const auto grace = TDuration::Hours(1);
        UNIT_ASSERT(elector.SetNewState({{"Two", 2}, {"One", 1}}).empty());
        auto removed = elector.SetNewState({{"One", 1}});
        UNIT_ASSERT_VALUES_EQUAL(removed, std::vector<std::string>{"Two"});
        elector.SetNewState({{"Two", 2, "old", 1}}, grace);
        auto channel = elector.GetEndpoint(1, true).Cancellation;
        elector.SetNewState({{"Two", 2, "old", 2}}, grace);
        UNIT_ASSERT(!elector.GetEndpoint(1, true));
        UNIT_ASSERT(elector.GetEndpoint(2, true).Cancellation == channel);
        UNIT_ASSERT(elector.SetNewState({{"Two", 2, "new", 3}}, grace).empty());
        UNIT_ASSERT(!elector.GetEndpoint(1, true));
        UNIT_ASSERT(!elector.GetEndpoint(2, true));
        // The same address keeps its channel and still accepts failure feedback.
        elector.PessimizeEndpoint("Two", channel.get());
        UNIT_ASSERT_VALUES_EQUAL(elector.GetPessimizationRatio(), 100);
        UNIT_ASSERT(elector.GetEndpoint(3, true).Cancellation == channel);
        UNIT_ASSERT_VALUES_EQUAL(elector.SetNewState({}, grace), std::vector<std::string>{"Two"});
        std::weak_ptr alarm = channel->Alarm;
        UNIT_ASSERT(!alarm.expired());
        UNIT_ASSERT(!channel->Stop.stop_requested());
        elector.SetNewState({{"Two", 2, "", 2}}, grace);
        UNIT_ASSERT(elector.GetEndpoint(2, true).Cancellation != channel);
        elector.PessimizeEndpoint("Two", channel.get());
        UNIT_ASSERT_VALUES_EQUAL(elector.GetPessimizationRatio(), 0);
        elector.PessimizeEndpoint("Two", elector.GetEndpoint(2, true).Cancellation.get());
        UNIT_ASSERT_VALUES_EQUAL(elector.GetPessimizationRatio(), 100);
        channel.reset();
        UNIT_ASSERT(alarm.expired());
    }

    Y_UNIT_TEST(FiniteGraceDelaysRetirement) {
        using TClock = std::chrono::steady_clock;
        const auto grace = TDuration::MilliSeconds(100);
        TEndpointElectorSafe elector;
        elector.SetNewState({{"A", 0}}, grace);
        auto endpoint = elector.GetEndpoint({}).Cancellation;
        TManualEvent stopped;
        TClock::time_point stoppedAt;
        std::stop_callback observe(endpoint->Stop.get_token(), [&] {
            stoppedAt = TClock::now();
            stopped.Signal();
        });
        const auto removedAt = TClock::now();
        elector.SetNewState({}, grace);
        UNIT_ASSERT(stopped.WaitT(TDuration::Seconds(5)));
        UNIT_ASSERT(stoppedAt - removedAt >= std::chrono::microseconds(grace.MicroSeconds()));
    }

    Y_UNIT_TEST(RepeatedWithdrawalOnlyStopsCallsFromTheRemovedEndpoint) {
        TEndpointElectorSafe changing, stable;
        const auto grace = TDuration::Zero();
        changing.SetNewState({{"A", 0}}, grace);
        stable.SetNewState({{"A", 0}}, grace);
        auto first = changing.GetEndpoint({}).Cancellation;
        auto sibling = stable.GetEndpoint({}).Cancellation;

        changing.SetNewState({}, grace);
        UNIT_ASSERT(first->Stop.stop_requested());
        UNIT_ASSERT(!sibling->Stop.stop_requested());

        changing.SetNewState({{"A", 0}}, grace);
        auto returned = changing.GetEndpoint({}).Cancellation;
        UNIT_ASSERT(!returned->Stop.stop_requested());
        changing.SetNewState({}, grace);
        changing.SetNewState({}, grace);
        changing.SetNewState({{"A", 0}}, grace);
        UNIT_ASSERT(returned->Stop.stop_requested());
        UNIT_ASSERT(!changing.GetEndpoint({}).Cancellation->Stop.stop_requested());
        UNIT_ASSERT(!sibling->Stop.stop_requested());
    }

    Y_UNIT_TEST(SharedAddressKeepsCallsButDropsOldNode) {
        TEndpointElectorSafe elector;
        const auto grace = TDuration::Zero();
        elector.SetNewState({{"A", 0, "server", 1}}, grace);
        auto channel = elector.GetEndpoint(1, true).Cancellation;

        UNIT_ASSERT(elector.SetNewState({{"A", 0, "server", 2}}, grace).empty());
        UNIT_ASSERT(!elector.GetEndpoint(1, true));
        UNIT_ASSERT(elector.GetEndpoint(2, true).Cancellation == channel);
        UNIT_ASSERT(!channel->Stop.stop_requested());
    }

    Y_UNIT_TEST(RemovingAliasDropsReassignedNode) {
        TEndpointElectorSafe elector;
        elector.SetNewState({{"A", 2, "", 1}, {"B", 1, "", 1}});
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(1, true).Endpoint, "A");
        elector.SetNewState({{"A", 2, "", 2}});
        UNIT_ASSERT(!elector.GetEndpoint(1, true));
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(2, true).Endpoint, "A");
    }

    Y_UNIT_TEST(Pessimization) {
        TEndpointElectorSafe elector;
        ::NMonitoring::TIntGauge count, ratio, active;
        elector.SetStatCollector({&count, &ratio, &active});
        for (const ui64 endpointCount : {0, 1, 2, 3, 99, 100, 101, 200, 3, 0}) {
            std::vector<TEndpointRecord> endpoints;
            for (ui64 nodeId = 1; nodeId <= endpointCount; ++nodeId) {
                endpoints.emplace_back("node-" + std::to_string(nodeId), 0, "", nodeId);
                endpoints.push_back(endpoints.back());
            }
            for (const bool byNode : {false, true}) {
                elector.SetNewState(std::vector<TEndpointRecord>(endpoints));
                elector.PessimizeNode(0);
                elector.PessimizeNode(endpointCount + 1);
                elector.PessimizeEndpoint("unknown");
                UNIT_ASSERT(!elector.HasPessimizedEndpoints());
                UNIT_ASSERT_VALUES_EQUAL(elector.GetPessimizationRatio(), 0);
                UNIT_ASSERT_VALUES_EQUAL(count.Get(), endpointCount);
                UNIT_ASSERT_VALUES_EQUAL(ratio.Get(), 0);
                UNIT_ASSERT_VALUES_EQUAL(active.Get(), endpointCount);
                UNIT_ASSERT_VALUES_EQUAL(bool(elector.GetEndpoint(TEndpointKey())), endpointCount != 0);
                for (ui64 nodeId = 1; nodeId <= endpointCount; ++nodeId) {
                    const auto& endpoint = endpoints[2 * (nodeId - 1)].Endpoint;
                    for (const bool pessimizeByNode : {byNode, !byNode}) {
                        if (pessimizeByNode) {
                            elector.PessimizeNode(nodeId);
                        } else {
                            elector.PessimizeEndpoint(endpoint);
                        }
                        elector.PessimizeEndpoint("unknown");
                        elector.PessimizeNode(endpointCount + 1);
                        UNIT_ASSERT(elector.HasPessimizedEndpoints());
                        UNIT_ASSERT_VALUES_EQUAL(elector.GetPessimizationRatio(), nodeId * 100 / endpointCount);
                        UNIT_ASSERT_VALUES_EQUAL(count.Get(), endpointCount);
                        UNIT_ASSERT_VALUES_EQUAL(ratio.Get(), elector.GetPessimizationRatio());
                        UNIT_ASSERT_VALUES_EQUAL(active.Get(), endpointCount - nodeId);
                        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey(nodeId), true).Priority,
                                                 std::numeric_limits<std::int32_t>::max());
                        ui64 healthy = 0;
                        elector.ForEachEndpoint([&](ui64, const IObjRegistryHandle&) { ++healthy; }, 0, 0, nullptr);
                        UNIT_ASSERT_VALUES_EQUAL(healthy, endpointCount - nodeId);
                        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey()).Priority,
                                                 nodeId == endpointCount ? std::numeric_limits<std::int32_t>::max() : 0);
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(PessimizeNode) {
        TEndpointElectorSafe elector;
        elector.SetNewState(std::vector<TEndpointRecord>{
            {"host:2136", 1, "", 42},
            {"ipv4:10.0.0.1:2136", 1, "", 42},
            {"other:2136", 1, "", 99},
        });
        UNIT_ASSERT_VALUES_EQUAL(elector.GetPessimizationRatio(), 0);

        elector.PessimizeNode(42);
        UNIT_ASSERT_VALUES_EQUAL(elector.GetPessimizationRatio(), 66);

        const auto maxPriority = std::numeric_limits<std::int32_t>::max();
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey("host:2136", 0), true).Priority, maxPriority);
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey("ipv4:10.0.0.1:2136", 0), true).Priority, maxPriority);
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey("", 42), true).Priority, maxPriority);
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey("other:2136", 0), true).Priority, 1);
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey("", 99), true).Priority, 1);

        elector.PessimizeNode(42);
        UNIT_ASSERT_VALUES_EQUAL(elector.GetPessimizationRatio(), 66);
    }

    Y_UNIT_TEST(Election) {
        TEndpointElectorSafe elector;
        elector.SetNewState(std::vector<TEndpointRecord>{{"Two", 2}, {"One_A", 1}, {"Three", 3}, {"One_B", 1}});
        std::unordered_set<std::string> endpoints;
        // Just to make sure no possible to get more than expected
        size_t extra_attempts = 1000;
        while (endpoints.size() != 2 || --extra_attempts) {
            endpoints.insert(elector.GetEndpoint(TEndpointKey()).Endpoint);
            UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey("Three", 0)).Endpoint, "Three");
        }
        UNIT_ASSERT_VALUES_EQUAL(endpoints.size(), 2);
        UNIT_ASSERT(endpoints.find("One_A") != endpoints.end());
        UNIT_ASSERT(endpoints.find("One_B") != endpoints.end());

        elector.SetNewState(std::vector<TEndpointRecord>{{"One", 1}});
        // no preferred endpoint, expect avaliable
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey("Three", 0)).Endpoint, "One");
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint(TEndpointKey()).Endpoint, "One");
    }

    Y_UNIT_TEST(EndpointAssociationTwoThreadsNoRace) {
        TEndpointElectorSafe elector;

        TDiscoveryEmulator emulator(elector, 10000);

        emulator.Start();

        int counter1 = 0;
        int counter2 = 0;

        std::vector<std::unique_ptr<TTestObj>> storage;
        while (!emulator.Finished()) {
            auto obj = std::make_unique<TTestObj>(counter2);
            if (elector.LinkObjToEndpoint(TEndpointKey("Two", 2), obj.get(), nullptr)) {
                counter1++;
            }
            storage.emplace_back(std::move(obj));
            // collect some objects
            if (counter1 % 10 == 0)
                storage.clear();
        }

        emulator.Join();

        storage.clear();
        UNIT_ASSERT_VALUES_EQUAL(counter1, counter2);
    }

    Y_UNIT_TEST(EndpointAssiciationSingleThread) {
        TEndpointElectorSafe elector;
        const auto objectCounts = [&](const void* tag) {
            std::map<ui64, size_t> sizes;
            elector.ForEachEndpoint([&](ui64 nodeId, const IObjRegistryHandle& handle) {
                UNIT_ASSERT(sizes.emplace(nodeId, handle.Size()).second);
            }, 0, Max<i32>(), tag);
            return sizes;
        };
        elector.SetNewState(std::vector<TEndpointRecord>{{"Two", 2, "", 2}, {"One_A", 10, "", 10}, {"Three", 3, "", 3}, {"One_B", 4, "", 4}});

        auto obj1 = std::make_unique<TTestObj>();
        auto obj2 = std::make_unique<TTestObj>();
        auto obj3 = std::make_unique<TTestObj>();
        auto obj4 = std::make_unique<TTestObj>();
        auto obj5 = std::make_unique<TTestObj>();

        UNIT_ASSERT_VALUES_EQUAL(obj1->ObjectRegistred(), false);

        UNIT_ASSERT(elector.LinkObjToEndpoint(TEndpointKey("Two", 2), obj1.get(), nullptr));
        // Registred of same object twice is not allowed
        UNIT_ASSERT_VALUES_EQUAL(elector.LinkObjToEndpoint(TEndpointKey("Two", 2), obj1.get(), nullptr), false);

        UNIT_ASSERT(elector.LinkObjToEndpoint(TEndpointKey("Three", 3), obj2.get(), nullptr));
        UNIT_ASSERT(elector.LinkObjToEndpoint(TEndpointKey("Three", 3), obj3.get(), nullptr));
        UNIT_ASSERT(elector.LinkObjToEndpoint(TEndpointKey("One_B", 4), obj4.get(), nullptr));
        UNIT_ASSERT(elector.LinkObjToEndpoint(TEndpointKey("One_B", 4), obj5.get(), (void*)1));

        UNIT_ASSERT_VALUES_EQUAL(obj1->ObjectRegistred(), true);

        UNIT_ASSERT_VALUES_EQUAL(obj1->ObjectCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(obj2->ObjectCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(obj3->ObjectCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(obj4->ObjectCount(), 1);

        {
            const auto sizes = objectCounts(nullptr);
            UNIT_ASSERT_VALUES_EQUAL(sizes.size(), 4);
            UNIT_ASSERT_VALUES_EQUAL(sizes.at(2), 1);
            UNIT_ASSERT_VALUES_EQUAL(sizes.at(10), 0);
            UNIT_ASSERT_VALUES_EQUAL(sizes.at(4), 1);
            UNIT_ASSERT_VALUES_EQUAL(sizes.at(3), 2);
        }

        {
            const auto sizes = objectCounts((void*)1);
            UNIT_ASSERT_VALUES_EQUAL(sizes.size(), 4);
            UNIT_ASSERT_VALUES_EQUAL(sizes.at(2), 0);
            UNIT_ASSERT_VALUES_EQUAL(sizes.at(10), 0);
            UNIT_ASSERT_VALUES_EQUAL(sizes.at(4), 1);
            UNIT_ASSERT_VALUES_EQUAL(sizes.at(3), 0);
        }

        UNIT_ASSERT_VALUES_EQUAL(obj1->HostRemoved(), false);
        UNIT_ASSERT_VALUES_EQUAL(obj2->HostRemoved(), false);
        UNIT_ASSERT_VALUES_EQUAL(obj3->HostRemoved(), false);
        UNIT_ASSERT_VALUES_EQUAL(obj4->HostRemoved(), false);
        UNIT_ASSERT_VALUES_EQUAL(obj5->HostRemoved(), false);

        obj1.reset();

        UNIT_ASSERT_VALUES_EQUAL(obj2->HostRemoved(), false);
        UNIT_ASSERT_VALUES_EQUAL(obj3->HostRemoved(), false);
        UNIT_ASSERT_VALUES_EQUAL(obj4->HostRemoved(), false);

        {
            const auto sizes = objectCounts(nullptr);
            UNIT_ASSERT_VALUES_EQUAL(sizes.size(), 4);
            UNIT_ASSERT_VALUES_EQUAL(sizes.at(2), 0);
            UNIT_ASSERT_VALUES_EQUAL(sizes.at(10), 0);
            UNIT_ASSERT_VALUES_EQUAL(sizes.at(4), 1);
            UNIT_ASSERT_VALUES_EQUAL(sizes.at(3), 2);
        }

        obj1.reset(new TTestObj());
        UNIT_ASSERT(elector.LinkObjToEndpoint(TEndpointKey("Three", 3), obj1.get(), nullptr));
        UNIT_ASSERT(elector.LinkObjToEndpoint(TEndpointKey("Two", 2), obj1.get(), nullptr));

        elector.SetNewState(std::vector<TEndpointRecord>{{"Two", 2, "", 2}, {"One_A", 10, "", 10}, {"One_C", 1, "", 1}});

        UNIT_ASSERT_VALUES_EQUAL(obj1->HostRemoved(), false);
        UNIT_ASSERT_VALUES_EQUAL(obj2->HostRemoved(), true);
        UNIT_ASSERT_VALUES_EQUAL(obj3->HostRemoved(), true);
        UNIT_ASSERT_VALUES_EQUAL(obj4->HostRemoved(), true);
        UNIT_ASSERT_VALUES_EQUAL(obj5->HostRemoved(), true);

        {
            const auto sizes = objectCounts(nullptr);
            UNIT_ASSERT_VALUES_EQUAL(sizes.size(), 3);
            UNIT_ASSERT_VALUES_EQUAL(sizes.at(2), 1);
            UNIT_ASSERT_VALUES_EQUAL(sizes.at(1), 0);
            UNIT_ASSERT_VALUES_EQUAL(sizes.at(10), 0);
        }

        UNIT_ASSERT_VALUES_EQUAL(obj1->ObjectCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(obj2->ObjectCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(obj3->ObjectCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(obj4->ObjectCount(), 1);

        obj2.reset();

        UNIT_ASSERT_VALUES_EQUAL(obj3->ObjectCount(), 1);
    }
}
