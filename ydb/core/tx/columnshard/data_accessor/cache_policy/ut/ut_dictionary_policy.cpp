#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/data_accessor/cache_policy/dictionary.h>
#include <ydb/core/tx/columnshard/data_accessor/cache_policy/dictionary_events.h>
#include <ydb/core/tx/general_cache/source/events.h>

#include <ydb/library/actors/testlib/test_runtime.h>

#include <library/cpp/testing/unittest/registar.h>

#include <functional>

namespace NKikimr::NOlap::NGeneralCache {
namespace {

using TPolicy = TDictionaryEntriesCachePolicy;
using TAddress = TPolicy::TAddress;
using TValues = THashMap<TAddress, TString>;
using TRequests = THashMap<TPolicy::EConsumer, THashSet<TAddress>>;
using TEvRequest = NColumnShard::TEvPrivate::TEvAskTabletDictionaryEntries;
using TEvResponse = TDictionaryCacheEvents::TEvEntriesFetched;
using TProcessor = NKikimr::NGeneralCache::NSource::IObjectsProcessor<TPolicy>;

class TRequestCallback: public NKikimr::NGeneralCache::NPublic::ICallback<TPolicy> {
    using TAddress = TPolicy::TAddress;

    void DoOnResultReady(
        THashMap<TAddress, TPolicy::TObject>&&, THashSet<TAddress>&&, NKikimr::NGeneralCache::NPublic::TErrorAddresses<TPolicy>&&) override {
    }

    bool DoIsAborted() const override {
        return false;
    }
};

struct TResponse {
    NActors::TActorId Owner;
    TValues Values;
    THashSet<TAddress> Removed;
    TValues Errors;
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
        Responses->push_back({ ev->Get()->GetSourceId(), ev->Get()->ExtractObjects(), ev->Get()->ExtractRemoved(), ev->Get()->ExtractErrors() });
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

    void ReplyAndDestroy(TEvRequest::TPtr request, TValues values, TValues errors = {}) {
        auto callback = request->Get()->GetCallback();
        request.Reset();
        Run([callback = std::move(callback), values = std::move(values), errors = std::move(errors)]() mutable {
            callback->OnFetched(std::move(values), std::move(errors));
            callback.reset();
        });
    }
};

TAddress MakeAddress(const NActors::TActorId owner, const ui64 entityId) {
    return TAddress(owner, NGlobalDictionary::TDictionaryAddress{ TInternalPathId::FromRawValue(10), 3, 7 }, entityId);
}

}   // namespace

Y_UNIT_TEST_SUITE(TDictionaryEntriesCacheProtocol) {
    Y_UNIT_TEST(LocalRequestUsesPortionsCacheServiceAndPreservesFields) {
        THarness harness;
        const auto serviceEdge = harness.Runtime.AllocateEdgeActor();
        harness.Runtime.RegisterService(NDataAccessorControl::TGeneralCache::MakeServiceId(harness.Runtime.GetNodeId()), serviceEdge);
        const auto first = MakeAddress(harness.Runtime.AllocateEdgeActor(), 1);
        const auto second = MakeAddress(first.GetTabletActorId(), 2);
        const auto callback = std::make_shared<TRequestCallback>();
        TMonotonic before;
        TMonotonic after;
        harness.Run([&] {
            std::shared_ptr<NKikimr::NGeneralCache::NPublic::ICallback<TPolicy>> forwarded = callback;
            before = TMonotonic::Now();
            NDataAccessorControl::TDictionaryCache::AskObjects(TPolicy::EConsumer::SCAN, { first, second }, std::move(forwarded));
            after = TMonotonic::Now();
        });
        auto request = harness.Runtime.GrabEdgeEventRethrow<TDictionaryCacheEvents::TEvAskEntries>(serviceEdge);
        UNIT_ASSERT(request->Get()->GetConsumer() == TPolicy::EConsumer::SCAN);
        const auto addresses = request->Get()->ExtractAddresses();
        UNIT_ASSERT_VALUES_EQUAL(addresses.size(), 2);
        UNIT_ASSERT(addresses.contains(first));
        UNIT_ASSERT(addresses.contains(second));
        UNIT_ASSERT(request->Get()->ExtractCallback() == callback);
        UNIT_ASSERT(request->Get()->GetStartRequestInstant() >= before);
        UNIT_ASSERT(request->Get()->GetStartRequestInstant() <= after);
        using TPortionRequests = NKikimr::NGeneralCache::NPublic::TEvents<TPortionsMetadataCachePolicy>;
        using TPortionResponses = NKikimr::NGeneralCache::NSource::TEvents<TPortionsMetadataCachePolicy>;
        for (const ui32 event : { ui32(TDictionaryCacheEvents::TEvAskEntries::EventType), ui32(TEvResponse::EventType) }) {
            UNIT_ASSERT(event != ui32(TPortionRequests::EvAskData));
            UNIT_ASSERT(event != ui32(TPortionRequests::EvKillSource));
            UNIT_ASSERT(event != ui32(TPortionResponses::EvObjectsInfo));
            UNIT_ASSERT(event != ui32(TPortionResponses::EvAdditionalObjectsInfo));
        }
        UNIT_ASSERT(ui32(TDictionaryCacheEvents::TEvAskEntries::EventType) != ui32(TEvResponse::EventType));
    }

    Y_UNIT_TEST(GenericProcessorResponsePreservesBytesRemovedAndErrors) {
        THarness harness;
        const auto owner = harness.Runtime.AllocateEdgeActor();
        const auto binary = MakeAddress(owner, 1);
        const auto empty = MakeAddress(owner, 2);
        const auto removed = MakeAddress(owner, 3);
        const auto failed = MakeAddress(owner, 4);
        const TString bytes("\0a\xff", 3);
        THashMap<TAddress, TPolicy::TObject> objects;
        objects.emplace(binary, std::make_shared<const TString>(bytes));
        objects.emplace(empty, std::make_shared<const TString>());
        harness.Run([&, objects = std::move(objects)]() mutable {
            harness.Processor->OnReceiveData(owner, std::move(objects), { removed }, { { failed, "source-error" } });
        });
        UNIT_ASSERT_VALUES_EQUAL(harness.Responses->size(), 1);
        const auto& response = harness.Responses->front();
        UNIT_ASSERT(response.Owner == owner);
        UNIT_ASSERT_VALUES_EQUAL(response.Values.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(response.Values.at(binary), bytes);
        UNIT_ASSERT(response.Values.at(empty).empty());
        UNIT_ASSERT_VALUES_EQUAL(response.Removed.size(), 1);
        UNIT_ASSERT(response.Removed.contains(removed));
        UNIT_ASSERT_VALUES_EQUAL(response.Errors.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response.Errors.at(failed), "source-error");
    }

    Y_UNIT_TEST(RequestsAreGroupedByOwnerAndDeduplicatedAcrossConsumers) {
        THarness harness;
        const auto firstOwner = harness.Runtime.AllocateEdgeActor();
        const auto secondOwner = harness.Runtime.AllocateEdgeActor();
        const auto first = MakeAddress(firstOwner, 1);
        const auto second = MakeAddress(firstOwner, 2);
        const auto third = MakeAddress(secondOwner, 1);
        const auto fourth = MakeAddress(secondOwner, 2);
        TRequests requests;
        requests[TPolicy::EConsumer::SCAN] = { first, second, third };
        requests[TPolicy::EConsumer::GENERAL_COMPACTION] = { first, third, fourth };
        harness.Ask(std::move(requests), 314159);

        auto firstRequest = harness.TakeRequest(firstOwner);
        UNIT_ASSERT_VALUES_EQUAL(firstRequest->Cookie, 314159);
        UNIT_ASSERT_VALUES_EQUAL(firstRequest->Get()->GetAddresses().size(), 2);
        UNIT_ASSERT(firstRequest->Get()->GetAddresses().contains(first));
        UNIT_ASSERT(firstRequest->Get()->GetAddresses().contains(second));
        auto secondRequest = harness.TakeRequest(secondOwner);
        UNIT_ASSERT_VALUES_EQUAL(secondRequest->Cookie, 314159);
        UNIT_ASSERT_VALUES_EQUAL(secondRequest->Get()->GetAddresses().size(), 2);
        UNIT_ASSERT(secondRequest->Get()->GetAddresses().contains(third));
        UNIT_ASSERT(secondRequest->Get()->GetAddresses().contains(fourth));

        harness.ReplyAndDestroy(std::move(firstRequest), { { first, "a" }, { second, "b" } });
        harness.ReplyAndDestroy(std::move(secondRequest), { { third, "a" }, { fourth, "b" } });
        UNIT_ASSERT_VALUES_EQUAL(harness.Responses->size(), 2);
        UNIT_ASSERT(harness.Responses->at(0).Owner == firstOwner);
        UNIT_ASSERT(harness.Responses->at(1).Owner == secondOwner);
    }

    Y_UNIT_TEST(RawBytesEmptyValuesAndErrorsSurviveFullCallback) {
        THarness harness;
        const auto owner = harness.Runtime.AllocateEdgeActor();
        const auto binary = MakeAddress(owner, 1);
        const auto empty = MakeAddress(owner, 2);
        const auto failed = MakeAddress(owner, 3);
        harness.Ask({ { TPolicy::EConsumer::SCAN, { binary, empty, failed } } }, 42);
        const TString bytes("\0a\xff", 3);
        harness.ReplyAndDestroy(harness.TakeRequest(owner), { { binary, bytes }, { empty, TString() } }, { { failed, "entry-not-found" } });

        UNIT_ASSERT_VALUES_EQUAL(harness.Responses->size(), 1);
        const auto& response = harness.Responses->front();
        UNIT_ASSERT(response.Owner == owner);
        UNIT_ASSERT_VALUES_EQUAL(response.Values.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(response.Values.at(binary), bytes);
        UNIT_ASSERT(response.Values.at(empty).empty());
        UNIT_ASSERT(response.Removed.empty());
        UNIT_ASSERT_VALUES_EQUAL(response.Errors.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response.Errors.at(failed), "entry-not-found");
    }

    Y_UNIT_TEST(PartialCallbackDestructionFailsOnlyUnresolvedAddresses) {
        THarness harness;
        const auto owner = harness.Runtime.AllocateEdgeActor();
        const auto loaded = MakeAddress(owner, 1);
        const auto failed = MakeAddress(owner, 2);
        const auto unresolved = MakeAddress(owner, 3);
        harness.Ask({ { TPolicy::EConsumer::SCAN, { loaded, failed, unresolved } } }, 7);
        harness.ReplyAndDestroy(harness.TakeRequest(owner), { { loaded, "value" } }, { { failed, "lookup-failed" } });

        UNIT_ASSERT_VALUES_EQUAL(harness.Responses->size(), 2);
        const auto& partial = harness.Responses->at(0);
        UNIT_ASSERT(partial.Owner == owner);
        UNIT_ASSERT_VALUES_EQUAL(partial.Values.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(partial.Values.at(loaded), "value");
        UNIT_ASSERT_VALUES_EQUAL(partial.Errors.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(partial.Errors.at(failed), "lookup-failed");
        UNIT_ASSERT(partial.Removed.empty());
        const auto& interrupted = harness.Responses->at(1);
        UNIT_ASSERT(interrupted.Owner == owner);
        UNIT_ASSERT(interrupted.Values.empty());
        UNIT_ASSERT(interrupted.Removed.empty());
        UNIT_ASSERT_VALUES_EQUAL(interrupted.Errors.size(), 1);
        UNIT_ASSERT(!interrupted.Errors.at(unresolved).empty());
        UNIT_ASSERT(!interrupted.Errors.contains(loaded));
        UNIT_ASSERT(!interrupted.Errors.contains(failed));
    }

    Y_UNIT_TEST(EmptyRequestDoesNotProduceResponses) {
        THarness harness;
        harness.Ask({}, 5);
        UNIT_ASSERT(harness.Responses->empty());
    }
}

}   // namespace NKikimr::NOlap::NGeneralCache
