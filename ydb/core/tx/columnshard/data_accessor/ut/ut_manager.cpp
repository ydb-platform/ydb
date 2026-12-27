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

class TSubColumnsAccessorsTest {
public:
    using TMetadata = NArrow::NAccessor::TSubColumnsAccessorData;
    using TAddress = TDictionaryCache::TAddress;
    using TValues = THashMap<TAddress, TString>;
    using TEvDictionaryRequest = NColumnShard::TEvPrivate::TEvAskTabletDictionaryEntries;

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

    TAddress Address(ui64 pathId, ui32 columnId, ui64 dictionaryId, ui64 entityId) const {
        return TAddress(Owner, { TInternalPathId::FromRawValue(pathId), columnId, dictionaryId }, entityId);
    }

    std::shared_ptr<TTestSubscriber> Ask(const std::vector<std::shared_ptr<TPortionDataAccessor>>& accessors) {
        auto subscriber = std::make_shared<TTestSubscriber>();
        auto request = std::make_shared<TDataAccessorsRequest>(TPortionsMetadataCachePolicy::DefaultConsumer());
        request->RegisterSubscriber(subscriber);
        for (const auto& accessor : accessors) {
            request->AddPortion(accessor->GetPortionInfoPtr());
        }
        Runtime.RunCall([&] {
            Manager->AskData(request);
            return true;
        });
        return subscriber;
    }

    void ReplyPortions(std::vector<std::shared_ptr<TPortionDataAccessor>> accessors) {
        auto event = Runtime.GrabEdgeEvent<NColumnShard::TEvPrivate::TEvAskTabletDataAccessors>(Owner, TDuration::Seconds(1));
        UNIT_ASSERT(event);
        Runtime.RunCall([&] {
            event->Get()->GetCallback()->OnAccessorsFetched(std::move(accessors));
            event.Reset();
            return true;
        });
    }

    void ReplyDictionary(const THashSet<TAddress>& addresses, TValues values, TValues errors = {}) {
        auto event = Runtime.GrabEdgeEvent<TEvDictionaryRequest>(Owner, TDuration::Seconds(1));
        UNIT_ASSERT(event);
        UNIT_ASSERT_VALUES_EQUAL(event->Get()->GetAddresses().size(), addresses.size());
        for (const auto& address : addresses) {
            UNIT_ASSERT(event->Get()->GetAddresses().contains(address));
        }
        Runtime.RunCall([&] {
            event->Get()->GetCallback()->OnFetched(std::move(values), std::move(errors));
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
    Y_UNIT_TEST(ResolvesSubColumnsPathsBeforeDelivery) {
        TSubColumnsAccessorsTest test;
        using TFixture = TSubColumnsAccessorsTest;
        const auto first = test.MakeAccessor(10, 1, { test.MakeRecord(3, 0, 7, { 2, 1 }, { 3 }), test.MakeRecord(3, 1, 7, { 1 }, { 3 }),
                                                        test.MakeRecord(3, 2, 8, { 1 }), test.MakeRecord(4, 0, 7, { 1 }) });
        const auto second = test.MakeAccessor(10, 2, { test.MakeRecord(3, 0, 7, { 1 }, { 2 }) });
        const auto third = test.MakeAccessor(11, 3, { test.MakeRecord(3, 0, 7, { 1 }) });
        const std::vector originals{ first, second, third };
        const auto fetched = test.Ask(originals);
        test.ReplyPortions(originals);
        UNIT_ASSERT(!fetched->IsFinished());
        const auto a = test.Address(10, 3, 7, 1);
        const auto z = test.Address(10, 3, 7, 2);
        const auto other = test.Address(10, 3, 7, 3);
        const auto otherDictionary = test.Address(10, 3, 8, 1);
        const auto otherColumn = test.Address(10, 4, 7, 1);
        const auto otherPath = test.Address(11, 3, 7, 1);
        test.ReplyDictionary({ a, z, other, otherDictionary, otherColumn, otherPath },
            { { a, "a" }, { z, "z" }, { other, "other" }, { otherDictionary, "dictionary" }, { otherColumn, "column" }, { otherPath, "path" } });
        test.Wait(fetched);
        UNIT_ASSERT(!fetched->GetResult().HasErrors());
        UNIT_ASSERT_VALUES_EQUAL(fetched->GetResult().GetPortions().size(), originals.size());
        const auto& portions = fetched->GetResult().GetPortions();
        for (const auto& [id, accessor] : portions) {
            for (size_t i = 0; i < accessor->GetRecordsVerified().size(); ++i) {
                UNIT_ASSERT(test.GetMetadata(*accessor, i).GetPathNames());
            }
        }
        const auto& paths = *test.GetMetadata(*portions.at(1), 0).GetPathNames();
        UNIT_ASSERT_VALUES_EQUAL(paths.KeyPaths.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(paths.OtherPaths.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(*paths.KeyPaths.at(0), "z");
        UNIT_ASSERT_VALUES_EQUAL(*paths.KeyPaths.at(1), "a");
        UNIT_ASSERT_VALUES_EQUAL(*paths.OtherPaths.at(0), "other");
        const auto& secondChunk = *test.GetMetadata(*portions.at(1), 1).GetPathNames();
        UNIT_ASSERT(secondChunk.KeyPaths.at(0) == paths.KeyPaths.at(1));
        UNIT_ASSERT(secondChunk.OtherPaths.at(0) == paths.OtherPaths.at(0));
        UNIT_ASSERT_VALUES_EQUAL(*test.GetMetadata(*portions.at(1), 2).GetPathNames()->KeyPaths.at(0), "dictionary");
        UNIT_ASSERT_VALUES_EQUAL(*test.GetMetadata(*portions.at(1), 3).GetPathNames()->KeyPaths.at(0), "column");
        UNIT_ASSERT(test.GetMetadata(*portions.at(2), 0).GetPathNames()->KeyPaths.at(0) == paths.KeyPaths.at(1));
        UNIT_ASSERT(test.GetMetadata(*portions.at(2), 0).GetPathNames()->OtherPaths.at(0) == paths.KeyPaths.at(0));
        UNIT_ASSERT_VALUES_EQUAL(*test.GetMetadata(*portions.at(3), 0).GetPathNames()->KeyPaths.at(0), "path");
        for (const auto& original : originals) {
            const auto& enriched = portions.at(original->GetPortionInfo().GetPortionId());
            UNIT_ASSERT(enriched != original);
            for (size_t i = 0; i < original->GetRecordsVerified().size(); ++i) {
                const auto& originalMeta = test.GetMetadata(*original, i);
                const auto& enrichedMeta = test.GetMetadata(*enriched, i);
                UNIT_ASSERT(!originalMeta.GetPathNames());
                UNIT_ASSERT_VALUES_EQUAL(originalMeta.GetProto().SerializeAsString(), enrichedMeta.GetProto().SerializeAsString());
            }
        }
        size_t dictionaryRequests = 0;
        auto observer = test.Runtime.AddObserver<TFixture::TEvDictionaryRequest>([&](auto&) {
            ++dictionaryRequests;
        });
        const auto cached = test.Ask(originals);
        test.Wait(cached);
        UNIT_ASSERT(!cached->GetResult().HasErrors());
        UNIT_ASSERT_VALUES_EQUAL(dictionaryRequests, 0);
        for (const auto& [id, accessor] : portions) {
            const auto& hit = cached->GetResult().GetPortions().at(id);
            for (size_t i = 0; i < accessor->GetRecordsVerified().size(); ++i) {
                const auto& originalPaths = *test.GetMetadata(*accessor, i).GetPathNames();
                UNIT_ASSERT(test.GetMetadata(*hit, i).GetPathNames());
                const auto& cachedPaths = *test.GetMetadata(*hit, i).GetPathNames();
                UNIT_ASSERT(originalPaths.KeyPaths == cachedPaths.KeyPaths);
                UNIT_ASSERT(originalPaths.OtherPaths == cachedPaths.OtherPaths);
            }
        }
    }

    Y_UNIT_TEST(MissingSubColumnsPathPreventsPartialDelivery) {
        TSubColumnsAccessorsTest test;
        const auto original = test.MakeAccessor(10, 1, { test.MakeRecord(3, 0, 7, { 1 }, { 2 }) });
        const auto fetched = test.Ask({ original });
        test.ReplyPortions({ original });
        UNIT_ASSERT(!fetched->IsFinished());
        const auto found = test.Address(10, 3, 7, 1);
        const auto missing = test.Address(10, 3, 7, 2);
        test.ReplyDictionary({ found, missing }, { { found, "a" } }, { { missing, "entry-not-found" } });
        test.Wait(fetched);
        UNIT_ASSERT(fetched->GetResult().HasErrors());
        UNIT_ASSERT(fetched->GetResult().GetErrorMessage().Contains("entry-not-found"));
        UNIT_ASSERT(fetched->GetResult().GetPortions().empty());
        UNIT_ASSERT(!fetched->GetResult().HasRemovedData());
        UNIT_ASSERT(!test.GetMetadata(*original, 0).GetPathNames());
    }

    Y_UNIT_TEST(EmptyAndInvalidSubColumnsReferencesCompleteWithoutDictionaryRequests) {
        TSubColumnsAccessorsTest test;
        size_t dictionaryRequests = 0;
        auto observer = test.Runtime.AddObserver<TSubColumnsAccessorsTest::TEvDictionaryRequest>([&](auto&) {
            ++dictionaryRequests;
        });
        const auto emptyWithoutDictionary = test.MakeAccessor(10, 1, { test.MakeRecord(3, 0, 0, {}) });
        const auto emptyWithDictionary = test.MakeAccessor(10, 2, { test.MakeRecord(3, 0, 7, {}) });
        const auto invalidDictionary = test.MakeAccessor(10, 3, { test.MakeRecord(3, 0, 0, { 1 }) });
        const auto invalidKey = test.MakeAccessor(10, 4, { test.MakeRecord(3, 0, 7, { 0 }) });
        const auto invalidOther = test.MakeAccessor(10, 5, { test.MakeRecord(3, 0, 7, {}, { 0 }) });
        const auto withoutAdditionalData = test.MakeAccessor(10, 6, { TColumnRecord::TTestInstanceBuilder::Build(3, 0, 0, 100, 1, 100) });
        const std::vector originals{ emptyWithoutDictionary, emptyWithDictionary, invalidDictionary, invalidKey, invalidOther,
            withoutAdditionalData };
        const auto fetched = test.Ask(originals);
        test.ReplyPortions(originals);
        test.Wait(fetched);
        UNIT_ASSERT_VALUES_EQUAL(dictionaryRequests, 0);
        UNIT_ASSERT(fetched->GetResult().HasErrors());
        UNIT_ASSERT(fetched->GetResult().GetErrorMessage().Contains("Invalid SubColumns V2 dictionary reference"));
        const auto& portions = fetched->GetResult().GetPortions();
        UNIT_ASSERT_VALUES_EQUAL(portions.size(), 3);
        UNIT_ASSERT(portions.at(6) == withoutAdditionalData);
        for (const auto& original : { emptyWithoutDictionary, emptyWithDictionary }) {
            const auto& enriched = portions.at(original->GetPortionInfo().GetPortionId());
            const auto& metadata = test.GetMetadata(*enriched, 0);
            UNIT_ASSERT(metadata.GetPathNames());
            UNIT_ASSERT(metadata.GetPathNames()->KeyPaths.empty());
            UNIT_ASSERT(metadata.GetPathNames()->OtherPaths.empty());
            UNIT_ASSERT(!test.GetMetadata(*original, 0).GetPathNames());
            UNIT_ASSERT_VALUES_EQUAL(metadata.GetProto().SerializeAsString(), test.GetMetadata(*original, 0).GetProto().SerializeAsString());
        }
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
