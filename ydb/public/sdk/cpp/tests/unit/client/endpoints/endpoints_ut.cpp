#include <ydb/public/sdk/cpp/src/client/impl/endpoints/endpoints.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <library/cpp/threading/future/core/future.h>

#include <util/system/thread.h>
#include <util/random/random.h>
#include <util/string/builder.h>

#include <barrier>
#include <future>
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

    Y_UNIT_TEST(DuplicateAddressesKeepFirstOwnerWhileReorderingPriorities) {
        TEndpointElectorSafe elector;
        const std::string longAddress = "node.example.test:2135";
        elector.SetNewState({{"a", 9, "", 1}, {"a", 0, "", 9}, {longAddress, 3, "", 2},
                             {longAddress, 0, "", 9}, {"b", 1, "", 1}});
        UNIT_ASSERT(!elector.GetEndpoint(9, true));
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint({"a", 0}, true).NodeId, 1);
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint({}).Endpoint, "b");
        elector.PessimizeNode(1);
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint({}).Endpoint, longAddress);
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint({"a", 0}, true).Priority, Max<i32>());
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint({"b", 0}, true).Priority, Max<i32>());
        UNIT_ASSERT_VALUES_EQUAL(elector.GetEndpoint({longAddress, 0}, true).Priority, 3);
    }

    Y_UNIT_TEST(DiffOnRemove) {
        TEndpointElectorSafe elector;
        TTestObj linked;
        size_t callbacks = 0;
        const auto onRemoved = [&](const std::vector<std::string>& addresses) {
            ++callbacks;
            UNIT_ASSERT_VALUES_EQUAL(addresses.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(addresses.front(), "Two");
            UNIT_ASSERT(!elector.GetEndpoint({"Two", 2}, true));
            UNIT_ASSERT(!linked.HostRemoved());
        };
        auto removed = elector.SetNewState({{"Two", 2, "", 2}, {"One", 1, "", 1}}, onRemoved);
        UNIT_ASSERT_VALUES_EQUAL(removed.size(), 0);
        UNIT_ASSERT(elector.LinkObjToEndpoint(2, &linked, nullptr));
        removed = elector.SetNewState({{"One", 1, "", 1}}, onRemoved);
        UNIT_ASSERT_VALUES_EQUAL(removed.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(removed[0], std::string("Two"));
        UNIT_ASSERT_VALUES_EQUAL(callbacks, 1);
        UNIT_ASSERT(linked.HostRemoved());
    }

    Y_UNIT_TEST(SessionOwnerSurvivesAddressChanges) {
        TEndpointElectorSafe elector;
        elector.SetNewState({{"first", 0, "", 42}, {"second", 0, "", 42}, {"proxy", 0, "", 7}});
        TSessionNodeSnapshot before;
        elector.GetEndpoint({}, false, &before);
        auto owner = elector.FindSessionOwner(before, {"proxy", 42});
        UNIT_ASSERT(owner);
        auto unlisted = elector.FindSessionOwner(before, {"proxy", 99});
        UNIT_ASSERT(unlisted);
        UNIT_ASSERT_VALUES_EQUAL(unlisted->Id, 99);
        TTestObj linked;
        UNIT_ASSERT(elector.LinkObjToEndpoint(TEndpointKey(42), &linked, nullptr));
        elector.SetNewState({{"second", 0, "", 42}, {"proxy", 0, "", 7}});
        UNIT_ASSERT(!owner->Removed.load());
        UNIT_ASSERT(!linked.HostRemoved());
        elector.SetNewState({{"second", 0, "", 8}, {"proxy", 0, "", 7}});
        UNIT_ASSERT(owner->Removed.load());
        UNIT_ASSERT(linked.HostRemoved());
        elector.SetNewState({{"second", 0, "", 42}, {"joined", 0, "", 99}});
        TSessionNodeSnapshot after;
        elector.GetEndpoint({}, false, &after);
        UNIT_ASSERT(elector.FindSessionOwner(after, {"second", 42}) != owner);
        UNIT_ASSERT(!elector.FindSessionOwner(after, {"second", 42})->Removed.load());
        UNIT_ASSERT(elector.FindSessionOwner(after, {"joined", 99}) == unlisted);
        elector.SetNewState({{"second", 0, "", 42}});
        UNIT_ASSERT(unlisted->Removed.load());
    }

    Y_UNIT_TEST(ProxyReplyAfterUnlistedOwnerWasRemoved) {
        TEndpointElectorSafe elector;
        elector.SetNewState({{"proxy", 0, "", 7}});
        TSessionNodeSnapshot before, after;
        elector.GetEndpoint({}, false, &before);
        elector.SetNewState({{"proxy", 0, "", 7}, {"node", 0, "", 99}});
        elector.SetNewState({{"proxy", 0, "", 7}});
        elector.GetEndpoint({}, false, &after);
        UNIT_ASSERT(elector.FindSessionOwner(before, {"proxy", 99})->Removed.load());
        const auto owner = elector.FindSessionOwner(after, {"proxy", 99});
        UNIT_ASSERT(!owner->Removed.load());
        elector.SetNewState({{"proxy", 0, "", 7}, {"node", 0, "", 99}});
        elector.SetNewState({{"node", 0, "", 99}, {"proxy", 9, "", 7}});
        UNIT_ASSERT(elector.FindSessionOwner(before, {"proxy", 99})->Removed.load());
        UNIT_ASSERT(elector.FindSessionOwner(after, {"proxy", 99}) == owner);
        elector.SetNewState({{"node", 0, "", 101}, {"proxy", 9, "", 7}});
        UNIT_ASSERT(owner->Removed.load());
    }

    Y_UNIT_TEST(ConcurrentSessionReplyUsesOwnerAtSelection) {
        TEndpointElectorSafe elector;
        const std::vector<TEndpointRecord> listed{{"proxy", 0, "", 1}, {"owner", 0, "", 2}};
        elector.SetNewState(listed);
        std::barrier phase(2);
        constexpr size_t iterations = 100;
        auto replies = std::async(std::launch::async, [&] {
            bool allRetired = true;
            for (size_t i = 0; i < iterations; ++i) {
                TSessionNodeSnapshot nodes;
                elector.GetEndpoint(1, true, &nodes);
                phase.arrive_and_wait();
                auto owner = elector.FindSessionOwner(nodes, {"proxy", 2});
                phase.arrive_and_wait();
                allRetired &= owner && owner->Removed.load();
            }
            return allRetired;
        });
        for (size_t i = 0; i < iterations; ++i) {
            phase.arrive_and_wait();
            elector.SetNewState({{"proxy", 0, "", 1}});
            elector.SetNewState(listed);
            phase.arrive_and_wait();
        }
        UNIT_ASSERT(replies.get());
    }

    Y_UNIT_TEST(LegacySessionOwnerFollowsItsAddress) {
        TEndpointElectorSafe elector;
        elector.SetNewState({{"legacy", 0}, {"other", 0}});
        TSessionNodeSnapshot before, after;
        elector.GetEndpoint({}, false, &before);
        const auto legacy = elector.FindSessionOwner(before, {"legacy", 42});
        const auto other = elector.FindSessionOwner(before, {"other", 0});
        UNIT_ASSERT(legacy && other && legacy != other);
        elector.SetNewState({{"legacy", 1, "", 42}, {"other", 0}});
        elector.GetEndpoint({}, false, &after);
        UNIT_ASSERT(legacy->Removed.load());
        UNIT_ASSERT(!other->Removed.load());
        UNIT_ASSERT_VALUES_EQUAL(elector.FindSessionOwner(after, {"legacy", 42})->Id, 42);
        elector.SetNewState({{"legacy", 1, "", 42}});
        UNIT_ASSERT(other->Removed.load());
    }

    Y_UNIT_TEST(OverlappingCreatesResolveTheirOriginalOwners) {
        TEndpointElectorSafe elector;
        const auto capture = [&] {
            TSessionNodeSnapshot snapshot;
            elector.GetEndpoint({"proxy", 7}, true, &snapshot);
            return snapshot;
        };
        std::weak_ptr<const TSessionNode> firstOwner;
        {
            elector.SetNewState({{"proxy", 0, "", 7}, {"legacy", 0}});
            const auto before = capture();
            elector.SetNewState({{"proxy", 0, "", 7}, {"legacy", 0}, {"node", 0, "", 99}});
            const auto listed = capture();
            const auto first = elector.FindSessionOwner(listed, {"proxy", 99});
            UNIT_ASSERT(first);
            firstOwner = first;
            elector.SetNewState({{"proxy", 0, "", 7}, {"legacy", 0, "", 42}, {"node", 0, "", 100}});
            const auto absent = capture();
            elector.SetNewState({{"proxy", 0, "", 7}, {"legacy", 0, "", 7}, {"node", 0, "", 99}});
            const auto current = capture();
            UNIT_ASSERT(first->Removed.load());
            UNIT_ASSERT(elector.FindSessionOwner(before, {"proxy", 99}) == first);
            UNIT_ASSERT_VALUES_EQUAL(elector.FindSessionOwner(before, {"legacy", 99})->Id, 0);
            UNIT_ASSERT(elector.FindSessionOwner(listed, {"legacy", 99}) == first);
            UNIT_ASSERT(elector.FindSessionOwner(absent, {"legacy", 99}) == elector.FindSessionOwner(current, {"node", 99}));
            UNIT_ASSERT(elector.FindSessionOwner(absent, {"legacy", 99}) != first);
            UNIT_ASSERT_VALUES_EQUAL(elector.FindSessionOwner(absent, {"legacy", 0})->Id, 42);
            UNIT_ASSERT(elector.FindSessionOwner(listed, {"proxy", 100})->Removed.load());
        }
        elector.SetNewState({{"proxy", 0, "", 7}, {"legacy", 0, "", 7}, {"node", 0, "", 99}});
        UNIT_ASSERT(firstOwner.expired());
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
