#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/data_accessor/cache_policy/dictionary.h>
#include <ydb/core/tx/general_cache/source/events.h>
#include <ydb/core/tx/general_cache/usage/events.h>

#include <ydb/library/actors/testlib/test_runtime.h>

#include <library/cpp/testing/unittest/registar.h>

#include <functional>

namespace NKikimr::NOlap::NGeneralCache {
namespace {

using TPolicy = TDictionaryEntriesCachePolicy;
using TCachePolicy = TPortionsMetadataCachePolicy;
using TCacheAddress = TCachePolicy::TAddress;
using TCacheObject = TCachePolicy::TObject;
using TAddress = TPolicy::TAddress;
using TValues = THashMap<TAddress, TString>;
using TRequests = THashMap<TPolicy::EConsumer, THashSet<TAddress>>;
using TEvRequest = NColumnShard::TEvPrivate::TEvAskTabletDictionaryEntries;
using TEvResponse = NKikimr::NGeneralCache::NSource::TEvents<TCachePolicy>::TEvObjectsInfo;
using TProcessor = NKikimr::NGeneralCache::NSource::IObjectsProcessor<TCachePolicy>;

class TRequestCallback: public NKikimr::NGeneralCache::NPublic::ICallback<TPolicy> {
    using TAddress = TPolicy::TAddress;

    void DoOnResultReady(THashMap<TAddress, TPolicy::TObject>&& values, THashSet<TAddress>&& removed,
        NKikimr::NGeneralCache::NPublic::TErrorAddresses<TPolicy>&& errors) override {
        Values = std::move(values);
        Removed = std::move(removed);
        Errors = errors.GetErrors();
        ++Calls;
    }

    bool DoIsAborted() const override {
        return Aborted;
    }

public:
    bool Aborted = false;
    ui32 Calls = 0;
    THashMap<TAddress, TPolicy::TObject> Values;
    THashSet<TAddress> Removed;
    TValues Errors;
};

struct TResponse {
    NActors::TActorId Owner;
    THashMap<TCacheAddress, TPolicy::TObject> Values;
    THashSet<TCacheAddress> Removed;
    THashMap<TCacheAddress, TString> Errors;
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
        THashMap<TCacheAddress, TPolicy::TObject> values;
        for (const auto& [address, object] : ev->Get()->ExtractObjects()) {
            values.emplace(address, object.InternDictionaryValue());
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
        Processor = TCachePolicy::BuildObjectsProcessor(Cache);
    }

    void Run(std::function<void()> action) {
        Runtime.Register(new TActionActor(std::move(action), Cache, Edge));
        UNIT_ASSERT(Runtime.GrabEdgeEventRethrow<NActors::TEvents::TEvPong>(Edge));
    }

    void Ask(TRequests requests, const ui64 cookie) {
        THashMap<TCachePolicy::EConsumer, THashSet<TCacheAddress>> commonRequests;
        for (auto&& [consumer, addresses] : requests) {
            for (const auto& address : addresses) {
                commonRequests[consumer].emplace(address);
            }
        }
        Run([processor = Processor, requests = std::move(commonRequests), cookie] {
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
    Y_UNIT_TEST(RequestUsesPortionsCacheProtocolAndPreservesTypedCallback) {
        THarness harness;
        const auto serviceEdge = harness.Runtime.AllocateEdgeActor();
        harness.Runtime.RegisterService(NDataAccessorControl::TGeneralCache::MakeServiceId(harness.Runtime.GetNodeId()), serviceEdge);
        const auto binary = MakeAddress(harness.Runtime.AllocateEdgeActor(), 1);
        const auto empty = MakeAddress(binary.GetTabletActorId(), 2);
        const auto removed = MakeAddress(binary.GetTabletActorId(), 3);
        const auto failed = MakeAddress(binary.GetTabletActorId(), 4);
        const auto callback = std::make_shared<TRequestCallback>();
        TMonotonic before;
        TMonotonic after;
        harness.Run([&] {
            std::shared_ptr<NKikimr::NGeneralCache::NPublic::ICallback<TPolicy>> forwarded = callback;
            before = TMonotonic::Now();
            NDataAccessorControl::TDictionaryCache::AskObjects(
                TPolicy::EConsumer::SCAN, { binary, empty, removed, failed }, std::move(forwarded));
            after = TMonotonic::Now();
        });
        using TEvAskData = NKikimr::NGeneralCache::NPublic::TEvents<TCachePolicy>::TEvAskData;
        auto request = harness.Runtime.GrabEdgeEventRethrow<TEvAskData>(serviceEdge);
        UNIT_ASSERT(request->Get()->GetConsumer() == TPolicy::EConsumer::SCAN);
        const auto addresses = request->Get()->ExtractAddresses();
        UNIT_ASSERT_VALUES_EQUAL(addresses.size(), 4);
        for (const auto& address : { binary, empty, removed, failed }) {
            UNIT_ASSERT(addresses.contains(TCacheAddress(address)));
        }
        UNIT_ASSERT(request->Get()->GetStartRequestInstant() >= before);
        UNIT_ASSERT(request->Get()->GetStartRequestInstant() <= after);
        const auto forwarded = request->Get()->ExtractCallback();
        UNIT_ASSERT(!forwarded->IsAborted());
        callback->Aborted = true;
        UNIT_ASSERT(forwarded->IsAborted());
        callback->Aborted = false;
        UNIT_ASSERT(!forwarded->IsAborted());

        harness.Run([&] {
            const auto interner = std::make_shared<TDictionaryStringInterner>(NActors::TActivationContext::AsActorContext().SelfID);
            const TCacheObject binaryObject(TString("\0a\xff", 3), interner);
            THashMap<TCacheAddress, TCacheObject> objects;
            objects.emplace(TCacheAddress(binary), binaryObject);
            objects.emplace(TCacheAddress(empty), TCacheObject(TString(), interner));
            forwarded->OnResultReady(std::move(objects), { TCacheAddress(removed) }, { { { TCacheAddress(failed), "lookup-failed" } } });
            UNIT_ASSERT(callback->Values.at(binary) == binaryObject.InternDictionaryValue());
        });
        UNIT_ASSERT_VALUES_EQUAL(callback->Calls, 1);
        UNIT_ASSERT_VALUES_EQUAL(callback->Values.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(*callback->Values.at(binary), TString("\0a\xff", 3));
        UNIT_ASSERT(callback->Values.at(empty)->empty());
        UNIT_ASSERT_VALUES_EQUAL(callback->Removed.size(), 1);
        UNIT_ASSERT(callback->Removed.contains(removed));
        UNIT_ASSERT_VALUES_EQUAL(callback->Errors.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(callback->Errors.at(failed), "lookup-failed");
    }

    Y_UNIT_TEST(GenericProcessorResponsePreservesBytesRemovedAndErrors) {
        THarness harness;
        const auto owner = harness.Runtime.AllocateEdgeActor();
        const auto binary = MakeAddress(owner, 1);
        const auto empty = MakeAddress(owner, 2);
        const auto removed = MakeAddress(owner, 3);
        const auto failed = MakeAddress(owner, 4);
        const TString bytes("\0a\xff", 3);
        const auto interner = std::make_shared<TDictionaryStringInterner>(harness.Cache);
        THashMap<TCacheAddress, TCacheObject> objects;
        objects.emplace(TCacheAddress(binary), TCacheObject(bytes, interner));
        objects.emplace(TCacheAddress(empty), TCacheObject(TString(), interner));
        harness.Run([&, objects = std::move(objects)]() mutable {
            harness.Processor->OnReceiveData(
                owner, std::move(objects), { TCacheAddress(removed) }, { { TCacheAddress(failed), "source-error" } });
        });
        UNIT_ASSERT_VALUES_EQUAL(harness.Responses->size(), 1);
        const auto& response = harness.Responses->front();
        UNIT_ASSERT(response.Owner == owner);
        UNIT_ASSERT_VALUES_EQUAL(response.Values.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(*response.Values.at(TCacheAddress(binary)), bytes);
        UNIT_ASSERT(response.Values.at(TCacheAddress(empty))->empty());
        UNIT_ASSERT_VALUES_EQUAL(response.Removed.size(), 1);
        UNIT_ASSERT(response.Removed.contains(TCacheAddress(removed)));
        UNIT_ASSERT_VALUES_EQUAL(response.Errors.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response.Errors.at(TCacheAddress(failed)), "source-error");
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
        UNIT_ASSERT(harness.Responses->at(0).Values.at(TCacheAddress(first)) == harness.Responses->at(1).Values.at(TCacheAddress(third)));
        UNIT_ASSERT(harness.Responses->at(0).Values.at(TCacheAddress(second)) == harness.Responses->at(1).Values.at(TCacheAddress(fourth)));
    }

    Y_UNIT_TEST(MixedRequestsKeepTypedTabletCallbacksIndependent) {
        THarness harness;
        const auto owner = harness.Runtime.AllocateEdgeActor();
        const auto dictionary = MakeAddress(owner, 20);
        const TGlobalPortionAddress portion(owner, TPortionAddress(TInternalPathId::FromRawValue(10), 20));
        harness.Run([&] {
            harness.Processor->AskData(
                { { TPolicy::EConsumer::SCAN, { TCacheAddress(portion), TCacheAddress(dictionary) } } }, harness.Processor, 25);
        });
        using TEvPortionRequest = NColumnShard::TEvPrivate::TEvAskTabletDataAccessors;
        auto portionRequest = harness.Runtime.GrabEdgeEventRethrow<TEvPortionRequest>(owner);
        auto dictionaryRequest = harness.TakeRequest(owner);
        UNIT_ASSERT_VALUES_EQUAL(portionRequest->Cookie, 25);
        UNIT_ASSERT_VALUES_EQUAL(dictionaryRequest->Cookie, 25);
        UNIT_ASSERT_VALUES_EQUAL(portionRequest->Get()->GetPortions().size(), 1);
        const auto& consumers = portionRequest->Get()->GetPortions().at(portion.GetPathId()).GetConsumers();
        UNIT_ASSERT_VALUES_EQUAL(consumers.size(), 1);
        const auto& portionIds = consumers.at(TPolicy::EConsumer::SCAN).GetPortionIds();
        UNIT_ASSERT_VALUES_EQUAL(portionIds.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(portionIds.front(), portion.GetPortionId());
        UNIT_ASSERT_VALUES_EQUAL(dictionaryRequest->Get()->GetAddresses().size(), 1);
        UNIT_ASSERT(dictionaryRequest->Get()->GetAddresses().contains(dictionary));

        auto portionCallback = portionRequest->Get()->GetCallback();
        auto dictionaryCallback = dictionaryRequest->Get()->GetCallback();
        portionRequest.Reset();
        dictionaryRequest.Reset();
        harness.Run([portionCallback = std::move(portionCallback), dictionaryCallback = std::move(dictionaryCallback)]() mutable {
            portionCallback->OnAccessorsFetched({});
            portionCallback.reset();
            dictionaryCallback.reset();
        });
        UNIT_ASSERT_VALUES_EQUAL(harness.Responses->size(), 2);
        const auto& portionResponse = harness.Responses->at(0);
        UNIT_ASSERT(portionResponse.Owner == owner);
        UNIT_ASSERT(portionResponse.Values.empty());
        UNIT_ASSERT(portionResponse.Errors.empty());
        UNIT_ASSERT_VALUES_EQUAL(portionResponse.Removed.size(), 1);
        UNIT_ASSERT(portionResponse.Removed.contains(TCacheAddress(portion)));
        const auto& dictionaryResponse = harness.Responses->at(1);
        UNIT_ASSERT(dictionaryResponse.Owner == owner);
        UNIT_ASSERT(dictionaryResponse.Values.empty());
        UNIT_ASSERT(dictionaryResponse.Removed.empty());
        UNIT_ASSERT_VALUES_EQUAL(dictionaryResponse.Errors.size(), 1);
        UNIT_ASSERT(!dictionaryResponse.Errors.at(TCacheAddress(dictionary)).empty());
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
        UNIT_ASSERT_VALUES_EQUAL(*response.Values.at(TCacheAddress(binary)), bytes);
        UNIT_ASSERT(response.Values.at(TCacheAddress(empty))->empty());
        UNIT_ASSERT(response.Removed.empty());
        UNIT_ASSERT_VALUES_EQUAL(response.Errors.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response.Errors.at(TCacheAddress(failed)), "entry-not-found");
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
        UNIT_ASSERT_VALUES_EQUAL(*partial.Values.at(TCacheAddress(loaded)), "value");
        UNIT_ASSERT_VALUES_EQUAL(partial.Errors.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(partial.Errors.at(TCacheAddress(failed)), "lookup-failed");
        UNIT_ASSERT(partial.Removed.empty());
        const auto& interrupted = harness.Responses->at(1);
        UNIT_ASSERT(interrupted.Owner == owner);
        UNIT_ASSERT(interrupted.Values.empty());
        UNIT_ASSERT(interrupted.Removed.empty());
        UNIT_ASSERT_VALUES_EQUAL(interrupted.Errors.size(), 1);
        UNIT_ASSERT(!interrupted.Errors.at(TCacheAddress(unresolved)).empty());
        UNIT_ASSERT(!interrupted.Errors.contains(TCacheAddress(loaded)));
        UNIT_ASSERT(!interrupted.Errors.contains(TCacheAddress(failed)));
    }

    Y_UNIT_TEST(EmptyRequestDoesNotProduceResponses) {
        THarness harness;
        harness.Ask({}, 5);
        UNIT_ASSERT(harness.Responses->empty());
    }
}

}   // namespace NKikimr::NOlap::NGeneralCache
