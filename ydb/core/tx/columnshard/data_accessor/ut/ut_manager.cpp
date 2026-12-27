#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/formats/arrow/special_keys.h>
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/common/blob.h>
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

class TSubColumnsAccessorsTest {
public:
    using TMetadata = NArrow::NAccessor::TSubColumnsAccessorData;

    TTestBasicRuntime Runtime;
    NActors::TActorId Owner;
    std::shared_ptr<TActorAccessorsManager> Manager;

    TSubColumnsAccessorsTest() {
        TTester::Setup(Runtime);
        Owner = Runtime.AllocateEdgeActor();
        Manager = std::make_shared<TActorAccessorsManager>(Owner);
    }

    static TColumnRecord MakeRecord(
        ui32 columnId, ui16 chunkId, ui64 dictionaryId, const std::vector<ui64>& keyIds, const std::vector<ui64>& otherIds = {}) {
        NKikimrArrowAccessorProto::TSubColumnsAccessorData proto;
        proto.SetDictionaryId(dictionaryId);
        for (const auto id : keyIds) {
            auto* key = proto.AddKeySubColumns();
            key->SetGlobalPathId(id);
            key->SetSize(100);
        }
        for (const auto id : otherIds) {
            proto.AddOtherSubColumns()->SetGlobalPathId(id);
        }
        auto record = TColumnRecord::TTestInstanceBuilder::Build(columnId, chunkId, 0, 100, 1, 100);
        record.MutableMeta().SetAdditionalAccessorData(std::make_shared<TMetadata>(std::move(proto)));
        return record;
    }

    static TColumnRecord MakeLoadedRecord(ui32 columnId, ui16 chunkId, const TString& key, const TString& other) {
        auto record = MakeRecord(columnId, chunkId, 7, { 1 }, { 2 });
        const auto data = std::dynamic_pointer_cast<TMetadata>(record.GetMeta().GetAdditionalAccessorData());
        TMetadata::TPathNames names;
        names.KeyPaths.emplace_back(std::make_shared<const TString>(key));
        names.OtherPaths.emplace_back(std::make_shared<const TString>(other));
        record.MutableMeta().SetAdditionalAccessorData(data->WithPathNames(std::move(names)));
        return record;
    }

    static std::shared_ptr<TPortionDataAccessor> MakeAccessor(ui64 pathId, ui64 portionId, const std::vector<TColumnRecord>& records) {
        const std::vector<TUnifiedBlobId> blobIds;
        const std::vector<TIndexChunk> indexes;
        return std::make_shared<TPortionDataAccessor>(
            MakeTestPortion(TInternalPathId::FromRawValue(pathId), portionId), blobIds, records, indexes, false);
    }

    static const TMetadata& GetMetadata(const TPortionDataAccessor& accessor, size_t recordIdx) {
        const auto* metadata =
            dynamic_cast<const TMetadata*>(accessor.GetRecordsVerified().at(recordIdx).GetMeta().GetAdditionalAccessorData().get());
        UNIT_ASSERT(metadata);
        return *metadata;
    }

    std::shared_ptr<TTestSubscriber> Ask(
        const std::vector<std::shared_ptr<TPortionDataAccessor>>& accessors, const std::shared_ptr<TActorAccessorsManager>& manager = {}) {
        auto subscriber = std::make_shared<TTestSubscriber>();
        auto request = std::make_shared<TDataAccessorsRequest>(TPortionsMetadataCachePolicy::DefaultConsumer());
        request->RegisterSubscriber(subscriber);
        for (const auto& accessor : accessors) {
            request->AddPortion(accessor->GetPortionInfoPtr());
        }
        Runtime.RunCall([&] {
            (manager ? manager : Manager)->AskData(request);
            return true;
        });
        return subscriber;
    }

    void ReplyPortions(std::vector<std::shared_ptr<TPortionDataAccessor>> accessors, THashMap<TPortionAddress, TString> errors = {},
        NActors::TActorId owner = {}) {
        auto event = Runtime.GrabEdgeEvent<NColumnShard::TEvPrivate::TEvAskTabletDataAccessors>(owner ? owner : Owner, TDuration::Seconds(1));
        UNIT_ASSERT(event);
        Runtime.RunCall([&] {
            event->Get()->GetCallback()->OnAccessorsFetched(std::move(accessors), std::move(errors));
            event.Reset();
            return true;
        });
    }

    void Wait(const std::shared_ptr<TTestSubscriber>& subscriber) {
        Runtime.WaitFor("resolved accessor response", [&] {
            return subscriber->IsFinished();
        }, TDuration::Seconds(1));
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TActorAccessorsManagerTests) {
    Y_UNIT_TEST(CachesFilledAccessorsAndInternsPathsAcrossShards) {
        TSubColumnsAccessorsTest test;
        const auto secondOwner = test.Runtime.AllocateEdgeActor();
        const auto secondManager = std::make_shared<TActorAccessorsManager>(secondOwner);
        const TString bytes("\0a\xff", 3);
        const auto first =
            test.MakeAccessor(10, 1, { test.MakeLoadedRecord(3, 0, bytes, TString()), test.MakeLoadedRecord(3, 1, bytes, TString()) });
        const auto second = test.MakeAccessor(11, 2, { test.MakeLoadedRecord(4, 0, bytes, TString()) });
        ui32 requests = 0;
        auto observer = test.Runtime.AddObserver<NColumnShard::TEvPrivate::TEvAskTabletDataAccessors>([&](auto&) {
            ++requests;
        });
        const auto firstResult = test.Ask({ first });
        const auto secondResult = test.Ask({ second }, secondManager);
        test.ReplyPortions({ first });
        test.ReplyPortions({ second }, {}, secondOwner);
        test.Wait(firstResult);
        test.Wait(secondResult);
        const auto& firstAccessor = firstResult->GetResult().GetPortions().at(1);
        const auto& secondAccessor = secondResult->GetResult().GetPortions().at(2);
        const auto& names = *test.GetMetadata(*firstAccessor, 0).GetPathNames();
        const auto& sameChunk = *test.GetMetadata(*firstAccessor, 1).GetPathNames();
        const auto& otherShard = *test.GetMetadata(*secondAccessor, 0).GetPathNames();
        UNIT_ASSERT_VALUES_EQUAL(*names.KeyPaths.front(), bytes);
        UNIT_ASSERT(names.OtherPaths.front()->empty());
        UNIT_ASSERT(names.KeyPaths == sameChunk.KeyPaths);
        UNIT_ASSERT(names.KeyPaths == otherShard.KeyPaths);
        UNIT_ASSERT(names.OtherPaths == otherShard.OtherPaths);
        UNIT_ASSERT(firstAccessor != first);
        UNIT_ASSERT(names.KeyPaths.front() != test.GetMetadata(*first, 0).GetPathNames()->KeyPaths.front());
        UNIT_ASSERT_VALUES_EQUAL(requests, 2);
        const auto cached = test.Ask({ first });
        test.Wait(cached);
        UNIT_ASSERT_VALUES_EQUAL(requests, 2);
        UNIT_ASSERT(cached->GetResult().GetPortions().at(1) == firstAccessor);
    }

    Y_UNIT_TEST(FreshV2AccessorLoadsDictionaryBeforeCaching) {
        TSubColumnsAccessorsTest test;
        const auto unresolved = test.MakeAccessor(10, 1, { test.MakeRecord(3, 0, 7, { 1 }, { 2 }) });
        const auto loaded = test.MakeAccessor(10, 1, { test.MakeLoadedRecord(3, 0, "key", "other") });
        test.Runtime.RunCall([&] {
            test.Manager->AddPortion(unresolved);
            return true;
        });
        const auto fetched = test.Ask({ unresolved });
        test.ReplyPortions({ loaded });
        test.Wait(fetched);
        const auto& data = test.GetMetadata(*fetched->GetResult().GetPortions().at(1), 0);
        UNIT_ASSERT_VALUES_EQUAL(*data.GetPathNames()->KeyPaths.front(), "key");
        UNIT_ASSERT_VALUES_EQUAL(*data.GetPathNames()->OtherPaths.front(), "other");
        UNIT_ASSERT(!test.GetMetadata(*unresolved, 0).GetPathNames());
    }

    Y_UNIT_TEST(ReportsAccessorErrorsAndRemovedPortions) {
        TSubColumnsAccessorsTest test;
        const auto good = test.MakeAccessor(10, 1, { test.MakeLoadedRecord(3, 0, "key", "other") });
        const auto failed = test.MakeAccessor(11, 2, { test.MakeRecord(3, 0, 7, { 1 }) });
        const auto removed = test.MakeAccessor(12, 3, {});
        const auto fetched = test.Ask({ good, failed, removed });
        test.ReplyPortions({ good }, { { failed->GetPortionInfo().GetAddress(), "Global dictionary has no entity 1" } });
        test.Wait(fetched);
        const auto& result = fetched->GetResult();
        UNIT_ASSERT_VALUES_EQUAL(result.GetPortions().size(), 1);
        UNIT_ASSERT(result.GetPortions().contains(1));
        UNIT_ASSERT_STRING_CONTAINS(result.GetErrorMessage(), "Global dictionary has no entity 1");
        UNIT_ASSERT(result.GetRemovedData().contains(TGlobalPortionAddress(test.Owner, removed->GetPortionInfo().GetAddress())));
    }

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
