#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/formats/arrow/special_keys.h>
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/common/blob.h>
#include <ydb/core/tx/columnshard/data_accessor/cache_policy/dictionary.h>
#include <ydb/core/tx/columnshard/data_accessor/cache_policy/policy.h>
#include <ydb/core/tx/columnshard/data_accessor/manager.h>
#include <ydb/core/tx/columnshard/data_accessor/request.h>
#include <ydb/core/tx/columnshard/engines/portions/constructor_portion.h>
#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>
#include <ydb/core/tx/columnshard/engines/protos/portion_info.pb.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/snapshot_scheme.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>
#include <ydb/core/tx/columnshard/test_helper/portion_test_helper.h>
#include <ydb/core/tx/general_cache/usage/events.h>
#include <ydb/core/tx/general_cache/usage/service.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>
#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr;
using namespace NKikimr::NOlap;
using namespace NKikimr::NOlap::NDataAccessorControl;
using namespace NKikimr::NOlap::NGeneralCache;
using namespace NKikimr::NTxUT;

namespace {

// Test subscriber to capture results
class TTestSubscriber: public IDataAccessorRequestsSubscriber {
private:
    std::shared_ptr<const TAtomicCounter> AbortionFlag;
    TDataAccessorsResult Result;
    bool Finished = false;

    const std::shared_ptr<const TAtomicCounter>& DoGetAbortionFlag() const override {
        return AbortionFlag;
    }

    void DoOnRequestsFinished(TDataAccessorsResult&& result) override {
        Result = std::move(result);
        Finished = true;
    }

public:
    TTestSubscriber()
        : AbortionFlag(std::make_shared<TAtomicCounter>(0))
    {
    }

    bool IsFinished() const {
        return Finished;
    }

    const TDataAccessorsResult& GetResult() const {
        return Result;
    }
};

class TTestDictionaryCallback: public TDictionaryCache::ICallback {
private:
    void DoOnResultReady(THashMap<TDictionaryCache::TAddress, TDictionaryCache::TObject>&& objects,
        THashSet<TDictionaryCache::TAddress>&& removed,
        NKikimr::NGeneralCache::NPublic::TErrorAddresses<TDictionaryCache::TPolicy>&& errors) override {
        Objects = std::move(objects);
        Removed = std::move(removed);
        Errors = errors.GetErrors();
        Finished = true;
    }

    bool DoIsAborted() const override {
        return false;
    }

public:
    THashMap<TDictionaryCache::TAddress, TDictionaryCache::TObject> Objects;
    THashSet<TDictionaryCache::TAddress> Removed;
    THashMap<TDictionaryCache::TAddress, TString> Errors;
    bool Finished = false;
};

// Mock cache service that intercepts TEvAskData and responds with test data
class TMockCacheService: public NActors::TActor<TMockCacheService> {
private:
    using TBase = NActors::TActor<TMockCacheService>;
    const bool WithRemovedAddresses;

public:
    TMockCacheService(bool withRemovedAddresses)
        : TBase(&TMockCacheService::StateWork)
        , WithRemovedAddresses(withRemovedAddresses)
    {
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NKikimr::NGeneralCache::NPublic::TEvents<TPortionsMetadataCachePolicy>::TEvAskData, Handle);
            default:
                break;
        }
    }

    void Handle(NKikimr::NGeneralCache::NPublic::TEvents<TPortionsMetadataCachePolicy>::TEvAskData::TPtr& ev, const NActors::TActorContext&) {
        auto callback = ev->Get()->ExtractCallback();
        auto addresses = ev->Get()->ExtractAddresses();

        THashMap<TPortionsMetadataCachePolicy::TAddress, TPortionsMetadataCachePolicy::TObject> objectAddresses;
        THashSet<TPortionsMetadataCachePolicy::TAddress> removedAddresses;

        if (WithRemovedAddresses) {
            // Move all requested addresses to removedAddresses to simulate removed portions
            for (auto&& addr : addresses) {
                removedAddresses.emplace(std::move(addr));
            }
        }

        THashMap<TPortionsMetadataCachePolicy::TAddress, TString> errors;
        ::NKikimr::NGeneralCache::NPublic::TErrorAddresses<TPortionsMetadataCachePolicy> errorAddresses(std::move(errors));

        // This calls TActorAccessorsManager::TAdapterCallback::DoOnResultReady
        callback->OnResultReady(std::move(objectAddresses), std::move(removedAddresses), std::move(errorAddresses));
    }
};

// Actor that calls TActorAccessorsManager::AskData within actor context
class TTestActor: public NActors::TActorBootstrapped<TTestActor> {
private:
    std::shared_ptr<TActorAccessorsManager> Manager;
    std::shared_ptr<TDataAccessorsRequest> Request;

public:
    TTestActor(std::shared_ptr<TActorAccessorsManager> manager, std::shared_ptr<TDataAccessorsRequest> request)
        : Manager(std::move(manager))
        , Request(std::move(request))
    {
    }

    void Bootstrap() {
        Manager->AskData(Request);
        PassAway();
    }
};

// Helper to create a test portion with minimal required fields
TPortionInfo::TConstPtr MakeTestPortion(TInternalPathId pathId, ui64 portionId) {
    return NTest::MakeTestCompactedPortion(pathId, portionId, 0, 0, 1, TSnapshot(0, 0), std::nullopt);
}

}   // namespace

Y_UNIT_TEST_SUITE(TActorAccessorsManagerTests) {
    Y_UNIT_TEST(RealCachePreservesPortionFlow) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        const auto tabletActorId = runtime.AllocateEdgeActor();
        auto manager = std::make_shared<TActorAccessorsManager>(tabletActorId);
        const auto portion = MakeTestPortion(TInternalPathId::FromRawValue(1), 1);
        const std::vector<TUnifiedBlobId> blobIds;
        const std::vector<TColumnRecord> records;
        const std::vector<TIndexChunk> indexes;
        const auto accessor = std::make_shared<TPortionDataAccessor>(portion, blobIds, records, indexes, false);

        const auto ask = [&] {
            auto subscriber = std::make_shared<TTestSubscriber>();
            auto request = std::make_shared<TDataAccessorsRequest>(TPortionsMetadataCachePolicy::DefaultConsumer());
            request->RegisterSubscriber(subscriber);
            request->AddPortion(portion);
            runtime.RunCall([&] {
                manager->AskData(request);
                return true;
            });
            return subscriber;
        };
        const auto wait = [&](const std::shared_ptr<TTestSubscriber>& subscriber) {
            runtime.WaitFor("accessor cache response", [&] {
                return subscriber->IsFinished();
            }, TDuration::Seconds(1));
            UNIT_ASSERT(!subscriber->GetResult().HasErrors());
        };
        const auto reply = [&](std::vector<std::shared_ptr<TPortionDataAccessor>> accessors) {
            auto event = runtime.GrabEdgeEvent<NColumnShard::TEvPrivate::TEvAskTabletDataAccessors>(tabletActorId, TDuration::Seconds(1));
            UNIT_ASSERT(event);
            const auto& portions = event->Get()->GetPortions();
            UNIT_ASSERT_VALUES_EQUAL(portions.size(), 1);
            const auto& requested = portions.at(portion->GetPathId()).GetConsumers().at(TPortionsMetadataCachePolicy::DefaultConsumer());
            UNIT_ASSERT_VALUES_EQUAL(requested.GetPortionsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(requested.GetPortionIds().front(), portion->GetPortionId());
            runtime.RunCall([&] {
                event->Get()->GetCallback()->OnAccessorsFetched(std::move(accessors));
                event.Reset();
                return true;
            });
        };

        runtime.RunCall([&] {
            manager->AddPortion(accessor);
            return true;
        });
        const auto cached = ask();
        wait(cached);
        UNIT_ASSERT_VALUES_EQUAL(cached->GetResult().GetPortions().size(), 1);
        UNIT_ASSERT(cached->GetResult().GetPortions().at(portion->GetPortionId()) == accessor);
        UNIT_ASSERT(!cached->GetResult().HasRemovedData());

        runtime.RunCall([&] {
            manager->RemovePortion(portion);
            return true;
        });
        const auto removed = ask();
        reply({});
        wait(removed);
        UNIT_ASSERT(removed->GetResult().GetPortions().empty());
        UNIT_ASSERT_VALUES_EQUAL(removed->GetResult().GetRemovedData().size(), 1);
        UNIT_ASSERT(removed->GetResult().GetRemovedData().contains(TGlobalPortionAddress(tabletActorId, portion->GetAddress())));

        const auto fetched = ask();
        reply({ accessor });
        wait(fetched);
        UNIT_ASSERT_VALUES_EQUAL(fetched->GetResult().GetPortions().size(), 1);
        UNIT_ASSERT(fetched->GetResult().GetPortions().at(portion->GetPortionId()) == accessor);
        UNIT_ASSERT(!fetched->GetResult().HasRemovedData());
    }

    Y_UNIT_TEST(RealCacheFetchesAndCachesDictionaryEntries) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        using TEvRequest = NColumnShard::TEvPrivate::TEvAskTabletDictionaryEntries;
        using TAddress = TDictionaryCache::TAddress;
        using TValues = THashMap<TAddress, TString>;
        const auto firstOwner = runtime.AllocateEdgeActor();
        const auto secondOwner = runtime.AllocateEdgeActor();
        const NGlobalDictionary::TDictionaryAddress dictionary{ TInternalPathId::FromRawValue(10), 3, 7 };
        const TAddress binary(firstOwner, dictionary, 1);
        const TAddress otherBinary(secondOwner, dictionary, 1);
        const TAddress empty(firstOwner, dictionary, 2);
        const TAddress otherEmpty(secondOwner, dictionary, 2);
        const TAddress failed(firstOwner, dictionary, 3);
        const TAddress late(secondOwner, dictionary, 3);
        const TString bytes("\0a\xff", 3);
        std::vector<TEvRequest::TPtr> tabletRequests;
        auto observer = runtime.AddObserver<TEvRequest>([&](auto& event) {
            tabletRequests.emplace_back(std::move(event));
        });
        const auto ask = [&](THashSet<TAddress> addresses) {
            auto callback = std::make_shared<TTestDictionaryCallback>();
            runtime.RunCall([&] {
                TDictionaryCache::AskObjects(TPortionsMetadataCachePolicy::DefaultConsumer(), std::move(addresses), callback);
                return true;
            });
            return callback;
        };
        const auto wait = [&](const std::shared_ptr<TTestDictionaryCallback>& callback) {
            runtime.WaitFor("dictionary cache response", [&] {
                return callback->Finished;
            }, TDuration::Seconds(1));
        };
        const auto takeRequest = [&](const NActors::TActorId owner, const THashSet<TAddress>& addresses) {
            TEvRequest::TPtr event;
            runtime.WaitFor("dictionary tablet request", [&] {
                if (event) {
                    return true;
                }
                for (auto& pending : tabletRequests) {
                    if (pending && pending->Recipient == owner) {
                        event = std::move(pending);
                        return true;
                    }
                }
                return false;
            }, TDuration::Seconds(1));
            UNIT_ASSERT(event);
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->GetAddresses().size(), addresses.size());
            for (const auto& address : addresses) {
                UNIT_ASSERT(event->Get()->GetAddresses().contains(address));
            }
            return event;
        };
        const auto reply = [&](const NActors::TActorId owner, const THashSet<TAddress>& addresses, TValues values, TValues errors) {
            auto event = takeRequest(owner, addresses);
            runtime.RunCall([&] {
                event->Get()->GetCallback()->OnFetched(std::move(values), std::move(errors));
                event.Reset();
                return true;
            });
        };

        const auto fetched = ask({ binary, otherBinary, empty, otherEmpty, failed });
        reply(firstOwner, { binary, empty, failed }, { { binary, bytes }, { empty, TString() } }, { { failed, "entry-not-found" } });
        reply(secondOwner, { otherBinary, otherEmpty }, { { otherBinary, bytes }, { otherEmpty, TString() } }, {});
        wait(fetched);
        UNIT_ASSERT_VALUES_EQUAL(tabletRequests.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(fetched->Objects.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(*fetched->Objects.at(binary), bytes);
        UNIT_ASSERT(fetched->Objects.at(binary) == fetched->Objects.at(otherBinary));
        UNIT_ASSERT(fetched->Objects.at(empty)->empty());
        UNIT_ASSERT(fetched->Objects.at(empty) == fetched->Objects.at(otherEmpty));
        UNIT_ASSERT(fetched->Removed.empty());
        UNIT_ASSERT_VALUES_EQUAL(fetched->Errors.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fetched->Errors.at(failed), "entry-not-found");

        const auto cached = ask({ binary, otherBinary, empty, otherEmpty });
        wait(cached);
        UNIT_ASSERT_VALUES_EQUAL(tabletRequests.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(cached->Objects.size(), 4);
        for (const auto& address : { binary, otherBinary, empty, otherEmpty }) {
            UNIT_ASSERT(cached->Objects.at(address) == fetched->Objects.at(address));
        }
        UNIT_ASSERT(cached->Removed.empty());
        UNIT_ASSERT(cached->Errors.empty());

        const auto retried = ask({ failed });
        reply(firstOwner, { failed }, { { failed, "registered" } }, {});
        wait(retried);
        UNIT_ASSERT_VALUES_EQUAL(tabletRequests.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(retried->Objects.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(*retried->Objects.at(failed), "registered");
        UNIT_ASSERT(retried->Removed.empty());
        UNIT_ASSERT(retried->Errors.empty());

        const auto interrupted = ask({ late });
        auto lateRequest = takeRequest(secondOwner, { late });
        runtime.RunCall([&] {
            TGeneralCache::KillSource(secondOwner);
            return true;
        });
        wait(interrupted);
        UNIT_ASSERT(interrupted->Objects.empty());
        UNIT_ASSERT(interrupted->Removed.empty());
        UNIT_ASSERT_VALUES_EQUAL(interrupted->Errors.size(), 1);
        UNIT_ASSERT(interrupted->Errors.contains(late));

        const auto lateHit = std::make_shared<TTestDictionaryCallback>();
        runtime.RunCall([&] {
            lateRequest->Get()->GetCallback()->OnFetched({ { late, bytes } }, {});
            lateRequest.Reset();
            TDictionaryCache::AskObjects(TPortionsMetadataCachePolicy::DefaultConsumer(), { late }, lateHit);
            return true;
        });
        wait(lateHit);
        UNIT_ASSERT_VALUES_EQUAL(tabletRequests.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(lateHit->Objects.size(), 1);
        UNIT_ASSERT(lateHit->Objects.at(late) == fetched->Objects.at(binary));
        UNIT_ASSERT(lateHit->Removed.empty());
        UNIT_ASSERT(lateHit->Errors.empty());
    }

    Y_UNIT_TEST(AskDataHandlesNonEmptyRemovedAddresses) {
        // Test that TActorAccessorsManager handles non-empty removedAddresses without crashing
        // This verifies the fix where YDB_LOG_VERIFY(removedAddresses.empty()) was removed

        TTestBasicRuntime runtime;
        TTester::Setup(runtime);

        // Register mock cache service that returns non-empty removedAddresses
        NActors::TActorId mockServiceId =
            NKikimr::NGeneralCache::TServiceOperator<TPortionsMetadataCachePolicy>::MakeServiceId(runtime.GetNodeId(0));
        runtime.RegisterService(mockServiceId, runtime.Register(new TMockCacheService(true)));

        NActors::TActorId tabletActorId = runtime.AllocateEdgeActor();

        auto manager = std::make_shared<TActorAccessorsManager>(tabletActorId);

        auto subscriber = std::make_shared<TTestSubscriber>();
        auto request = std::make_shared<TDataAccessorsRequest>(TPortionsMetadataCachePolicy::DefaultConsumer());
        request->RegisterSubscriber(subscriber);

        // Add a test portion so BuildAddresses returns non-empty
        auto testPortion = MakeTestPortion(TInternalPathId::FromRawValue(1), 1);
        request->AddPortion(testPortion);

        // Run test actor that calls AskData within actor context
        runtime.Register(new TTestActor(manager, request));

        // Wait for the response
        TDispatchOptions options;
        options.FinalEvents.emplace_back([&subscriber](IEventHandle&) {
            return subscriber->IsFinished();
        });
        runtime.DispatchEvents(options, TDuration::Seconds(1));

        UNIT_ASSERT(subscriber->IsFinished());
        UNIT_ASSERT(subscriber->GetResult().HasRemovedData());
    }

    Y_UNIT_TEST(AskDataHandlesEmptyRemovedAddresses) {
        // Test that TActorAccessorsManager handles empty removedAddresses correctly

        TTestBasicRuntime runtime;
        TTester::Setup(runtime);

        // Register mock cache service that returns empty removedAddresses
        NActors::TActorId mockServiceId =
            NKikimr::NGeneralCache::TServiceOperator<TPortionsMetadataCachePolicy>::MakeServiceId(runtime.GetNodeId(0));
        runtime.RegisterService(mockServiceId, runtime.Register(new TMockCacheService(false)));

        NActors::TActorId tabletActorId = runtime.AllocateEdgeActor();

        auto manager = std::make_shared<TActorAccessorsManager>(tabletActorId);

        auto subscriber = std::make_shared<TTestSubscriber>();
        auto request = std::make_shared<TDataAccessorsRequest>(TPortionsMetadataCachePolicy::DefaultConsumer());
        request->RegisterSubscriber(subscriber);

        // Add a test portion so BuildAddresses returns non-empty
        auto testPortion = MakeTestPortion(TInternalPathId::FromRawValue(1), 1);
        request->AddPortion(testPortion);

        runtime.Register(new TTestActor(manager, request));

        TDispatchOptions options;
        options.FinalEvents.emplace_back([&subscriber](IEventHandle&) {
            return subscriber->IsFinished();
        });
        runtime.DispatchEvents(options, TDuration::Seconds(1));

        UNIT_ASSERT(subscriber->IsFinished());
        UNIT_ASSERT(!subscriber->GetResult().HasRemovedData());
    }
}
