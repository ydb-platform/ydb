#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/data_accessor/cache_policy/policy.h>
#include <ydb/core/tx/general_cache/source/events.h>

#include <ydb/library/actors/testlib/test_runtime.h>

#include <library/cpp/testing/unittest/registar.h>

#include <functional>

namespace NKikimr::NOlap::NGeneralCache {
namespace {

using TPolicy = TPortionsMetadataCachePolicy;
using TAddress = TPolicy::TAddress;
using TRequests = THashMap<TPolicy::EConsumer, THashSet<TAddress>>;
using TEvRequest = NColumnShard::TEvPrivate::TEvAskTabletDataAccessors;
using TEvResponse = NKikimr::NGeneralCache::NSource::TEvents<TPolicy>::TEvObjectsInfo;
using TProcessor = NKikimr::NGeneralCache::NSource::IObjectsProcessor<TPolicy>;

struct TResponse {
    NActors::TActorId Owner;
    THashMap<TAddress, std::shared_ptr<TPortionDataAccessor>> Values;
    THashSet<TAddress> Removed;
    THashMap<TAddress, TString> Errors;
};

class TCacheSink: public NActors::TActor<TCacheSink> {
private:
    using TBase = NActors::TActor<TCacheSink>;
    const std::shared_ptr<std::vector<TResponse>> Responses;

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvResponse, Handle);
            hFunc(NActors::TEvents::TEvPing, Handle);
        }
    }

    void Handle(TEvResponse::TPtr& ev) {
        THashMap<TAddress, std::shared_ptr<TPortionDataAccessor>> values;
        for (const auto& [address, object] : ev->Get()->ExtractObjects()) {
            values.emplace(address, object.GetPortionAccessorVerified());
        }
        Responses->push_back({ ev->Get()->GetSourceId(), std::move(values), ev->Get()->ExtractRemoved(), ev->Get()->ExtractErrors() });
    }

    void Handle(NActors::TEvents::TEvPing::TPtr& ev) {
        Send(ev->Sender, new NActors::TEvents::TEvPong());
    }

public:
    explicit TCacheSink(std::shared_ptr<std::vector<TResponse>> responses)
        : TBase(&TCacheSink::StateWork)
        , Responses(std::move(responses))
    {
    }
};

class TActionActor: public NActors::TActorBootstrapped<TActionActor> {
private:
    std::function<void()> Action;
    const NActors::TActorId Cache;
    const NActors::TActorId Edge;

public:
    TActionActor(std::function<void()> action, const NActors::TActorId cache, const NActors::TActorId edge)
        : Action(std::move(action))
        , Cache(cache)
        , Edge(edge)
    {
    }

    void Bootstrap() {
        Action();
        Action = {};
        NActors::TActivationContext::Send(new NActors::IEventHandle(Cache, Edge, new NActors::TEvents::TEvPing()));
        PassAway();
    }
};

struct THarness {
    NActors::TTestActorRuntimeBase Runtime;
    const std::shared_ptr<std::vector<TResponse>> Responses = std::make_shared<std::vector<TResponse>>();
    NActors::TActorId Edge;
    NActors::TActorId Cache;
    std::shared_ptr<TProcessor> Processor;

    THarness() {
        Runtime.Initialize();
        Edge = Runtime.AllocateEdgeActor();
        Cache = Runtime.Register(new TCacheSink(Responses));
        Processor = TPolicy::BuildObjectsProcessor(Cache);
    }

    void Run(std::function<void()> action) {
        Runtime.Register(new TActionActor(std::move(action), Cache, Edge));
        UNIT_ASSERT(Runtime.GrabEdgeEventRethrow<NActors::TEvents::TEvPong>(Edge));
    }

    void Ask(TRequests requests, const ui64 cookie) {
        Run([processor = Processor, requests = std::move(requests), cookie] {
            processor->AskData(requests, processor, cookie);
        });
    }

    TEvRequest::TPtr TakeRequest(const NActors::TActorId owner) {
        return Runtime.GrabEdgeEventRethrow<TEvRequest>(owner);
    }

    void ReplyAndDestroy(TEvRequest::TPtr request, THashMap<TPortionAddress, TString> errors = {}) {
        auto callback = request->Get()->GetCallback();
        request.Reset();
        Run([callback = std::move(callback), errors = std::move(errors)]() mutable {
            callback->OnAccessorsFetched({}, std::move(errors));
            callback.reset();
        });
    }
};

TAddress MakeAddress(const NActors::TActorId owner, const ui64 portionId) {
    return TAddress(owner, TPortionAddress(TInternalPathId::FromRawValue(10), portionId));
}

}   // namespace

Y_UNIT_TEST_SUITE(TAccessorCacheProtocol) {
    Y_UNIT_TEST(RequestsAreGroupedByOwnerAndConsumer) {
        THarness harness;
        const auto firstOwner = harness.Runtime.AllocateEdgeActor();
        const auto secondOwner = harness.Runtime.AllocateEdgeActor();
        const auto first = MakeAddress(firstOwner, 1);
        const auto second = MakeAddress(firstOwner, 2);
        const auto third = MakeAddress(secondOwner, 1);
        harness.Ask({ { TPolicy::EConsumer::SCAN, { first, third } }, { TPolicy::EConsumer::GENERAL_COMPACTION, { second } } }, 314159);
        auto firstRequest = harness.TakeRequest(firstOwner);
        UNIT_ASSERT_VALUES_EQUAL(firstRequest->Cookie, 314159);
        const auto& consumers = firstRequest->Get()->GetPortions().at(first.GetPathId()).GetConsumers();
        UNIT_ASSERT(consumers.at(TPolicy::EConsumer::SCAN).GetPortionIds() == std::vector<ui64>({ 1 }));
        UNIT_ASSERT(consumers.at(TPolicy::EConsumer::GENERAL_COMPACTION).GetPortionIds() == std::vector<ui64>({ 2 }));
        auto secondRequest = harness.TakeRequest(secondOwner);
        UNIT_ASSERT_VALUES_EQUAL(secondRequest->Cookie, 314159);
        UNIT_ASSERT_VALUES_EQUAL(secondRequest->Get()->GetPortions().at(third.GetPathId()).GetPortionsCount(), 1);
        harness.ReplyAndDestroy(std::move(firstRequest));
        harness.ReplyAndDestroy(std::move(secondRequest));
        UNIT_ASSERT_VALUES_EQUAL(harness.Responses->size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(harness.Responses->at(0).Removed.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(harness.Responses->at(1).Removed.size(), 1);
    }

    Y_UNIT_TEST(DictionaryErrorsRemainDistinctFromRemovedPortions) {
        THarness harness;
        const auto owner = harness.Runtime.AllocateEdgeActor();
        const auto failed = MakeAddress(owner, 1);
        const auto removed = MakeAddress(owner, 2);
        harness.Ask({ { TPolicy::EConsumer::SCAN, { failed, removed } } }, 42);
        harness.ReplyAndDestroy(harness.TakeRequest(owner), { { failed.GetInternalPortionAddress(), "missing dictionary value" } });
        UNIT_ASSERT_VALUES_EQUAL(harness.Responses->size(), 1);
        const auto& response = harness.Responses->front();
        UNIT_ASSERT(response.Owner == owner);
        UNIT_ASSERT(response.Values.empty());
        UNIT_ASSERT_VALUES_EQUAL(response.Errors.at(failed), "missing dictionary value");
        UNIT_ASSERT_VALUES_EQUAL(response.Errors.size(), 1);
        UNIT_ASSERT(response.Removed.contains(removed));
        UNIT_ASSERT_VALUES_EQUAL(response.Removed.size(), 1);
    }

    Y_UNIT_TEST(CallbackDestructionFailsUnprocessedPortions) {
        THarness harness;
        const auto owner = harness.Runtime.AllocateEdgeActor();
        const auto address = MakeAddress(owner, 1);
        harness.Ask({ { TPolicy::EConsumer::SCAN, { address } } }, 7);
        auto request = harness.TakeRequest(owner);
        auto callback = request->Get()->GetCallback();
        request.Reset();
        harness.Run([callback = std::move(callback)]() mutable {
            callback.reset();
        });
        UNIT_ASSERT_VALUES_EQUAL(harness.Responses->size(), 1);
        const auto& response = harness.Responses->front();
        UNIT_ASSERT(response.Removed.empty());
        UNIT_ASSERT(response.Values.empty());
        UNIT_ASSERT_VALUES_EQUAL(response.Errors.size(), 1);
        UNIT_ASSERT(!response.Errors.at(address).empty());
    }

    Y_UNIT_TEST(EmptyRequestDoesNotProduceResponses) {
        THarness harness;
        harness.Ask({}, 5);
        UNIT_ASSERT(harness.Responses->empty());
    }
}

}   // namespace NKikimr::NOlap::NGeneralCache
