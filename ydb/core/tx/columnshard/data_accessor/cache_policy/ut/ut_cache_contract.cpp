#include <ydb/core/tx/columnshard/data_accessor/cache_policy/dictionary.h>

#include <ydb/library/actors/testlib/test_runtime.h>

#include <library/cpp/cache/cache.h>
#include <library/cpp/testing/unittest/registar.h>

#include <type_traits>
#include <vector>

namespace NKikimr::NOlap::NGeneralCache {
namespace {

using TAddress = TGlobalPortionAddress;
using TObject = TAccessorCacheObject;

static_assert(!std::is_default_constructible_v<TAddress>);
static_assert(!std::is_default_constructible_v<TObject>);
static_assert(!std::is_constructible_v<TAddress, ui64>);
static_assert(!std::is_constructible_v<TObject, TString>);
static_assert(!std::is_constructible_v<TObject, std::shared_ptr<ui64>>);

TAddress Portion(const NActors::TActorId owner, const ui64 path = 10, const ui64 portion = 20) {
    return TAddress(owner, TPortionAddress(TInternalPathId::FromRawValue(path), portion));
}

std::shared_ptr<TPortionDataAccessor> MakeAccessor(const std::optional<TString>& path = std::nullopt) {
    const std::vector<TUnifiedBlobId> blobs;
    const std::vector<TIndexChunk> indexes;
    std::vector<TColumnRecord> records;
    if (path) {
        NKikimrArrowAccessorProto::TSubColumnsAccessorData proto;
        proto.SetDictionaryId(1);
        proto.AddKeySubColumns()->SetGlobalPathId(1);
        NArrow::NAccessor::TSubColumnsAccessorData::TPathNames names;
        TString value = *path;
        value.reserve(path->capacity());
        names.KeyPaths.emplace_back(std::make_shared<const TString>(std::move(value)));
        auto record = TColumnRecord::TTestInstanceBuilder::Build(3, 0, 0, 100, 1, 100);
        record.MutableMeta().SetAdditionalAccessorData(
            std::make_shared<NArrow::NAccessor::TSubColumnsAccessorData>(std::move(proto), std::move(names)));
        records.emplace_back(std::move(record));
    }
    return std::make_shared<TPortionDataAccessor>(nullptr, blobs, records, indexes, false);
}

std::shared_ptr<const TString> Path(const TObject& object) {
    const auto& record = object.GetPortionAccessorVerified()->GetRecordsVerified().front();
    const auto data = std::dynamic_pointer_cast<NArrow::NAccessor::TSubColumnsAccessorData>(record.GetMeta().GetAdditionalAccessorData());
    UNIT_ASSERT(data && data->GetPathNames());
    return data->GetPathNames()->KeyPaths.front();
}

struct TConstantHash {
    size_t operator()(const TAddress&) const {
        return 0;
    }
};

struct TMemorySize {
    size_t operator()(const TObject& object) const {
        return object.GetMemorySize();
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TAccessorCacheContract) {
    Y_UNIT_TEST(IdentityRemainsDistinctEvenWhenHashesCollide) {
        const NActors::TActorId owner(1, 100);
        const NActors::TActorId otherOwner(1, 101);
        const std::vector<TAddress> addresses = { Portion(owner), Portion(otherOwner), Portion(owner, 11), Portion(owner, 10, 21) };
        THashMap<TAddress, size_t, TConstantHash> colliding;
        THashMap<TAddress, size_t> regular;
        for (size_t i = 0; i < addresses.size(); ++i) {
            UNIT_ASSERT(colliding.emplace(addresses[i], i).second);
            UNIT_ASSERT(regular.emplace(addresses[i], i).second);
        }
        UNIT_ASSERT_VALUES_EQUAL(colliding.size(), addresses.size());
        for (size_t i = 0; i < addresses.size(); ++i) {
            const TAddress copy = addresses[i];
            UNIT_ASSERT(copy == addresses[i]);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<size_t>(copy), static_cast<size_t>(addresses[i]));
            UNIT_ASSERT_VALUES_EQUAL(colliding.at(copy), i);
            UNIT_ASSERT_VALUES_EQUAL(regular.at(copy), i);
        }
    }

    Y_UNIT_TEST(AddressesPreserveOwnerAndLocalIdentity) {
        const NActors::TActorId owner(2, 300);
        const TAddress address(owner, TPortionAddress(TInternalPathId::FromRawValue(10), 20));
        UNIT_ASSERT(address.GetTabletActorId() == owner);
        UNIT_ASSERT(address.GetPathId() == TInternalPathId::FromRawValue(10));
        UNIT_ASSERT_VALUES_EQUAL(address.GetPortionId(), 20);
    }

    Y_UNIT_TEST(PayloadsPreserveTypedOwnershipAndBinaryValues) {
        const auto portion = MakeAccessor();
        const TObject accessor(portion);
        UNIT_ASSERT(accessor.GetPortionAccessorVerified() == portion);
        NActors::TTestActorRuntimeBase runtime;
        runtime.Initialize();
        runtime.RunCall([&] {
            const auto interner = std::make_shared<TDictionaryStringInterner>(NActors::TActivationContext::AsActorContext().SelfID);
            for (const TString& bytes : { TString(), TString("\0a\xff", 3) }) {
                const TObject original(MakeAccessor(bytes), interner);
                const TObject copy = original;
                const auto value = Path(copy);
                UNIT_ASSERT(Path(original) == value);
                UNIT_ASSERT_VALUES_EQUAL(*value, bytes);
            }
            return true;
        });
    }

    Y_UNIT_TEST(WeightedCacheEvictsEntriesAndResultsKeepPayloadAlive) {
        NActors::TTestActorRuntimeBase runtime;
        runtime.Initialize();
        std::weak_ptr<const TString> lifetime;
        runtime.RunCall([&] {
            const NActors::TActorId owner(3, 400);
            const auto interner = std::make_shared<TDictionaryStringInterner>(NActors::TActivationContext::AsActorContext().SelfID);
            const auto portion = MakeAccessor();
            const TString bytes(128, 'x');
            TString reserved = bytes;
            reserved.reserve(4096);
            TObject first(MakeAccessor(bytes), interner);
            TObject second(MakeAccessor(reserved), interner);
            const ui64 portionSize = TObject(portion).GetMemorySize();
            const ui64 firstSize = first.GetMemorySize();
            const ui64 secondSize = second.GetMemorySize();
            UNIT_ASSERT(portionSize > 0);
            UNIT_ASSERT(firstSize > bytes.size());
            UNIT_ASSERT(secondSize > firstSize);
            {
                TLRUCache<TAddress, TObject, TNoopDelete, TMemorySize> cache(portionSize + secondSize);
                UNIT_ASSERT(cache.Insert(Portion(owner), TObject(portion)));
                UNIT_ASSERT(cache.Insert(Portion(owner, 10, 21), std::move(first)));
                UNIT_ASSERT_VALUES_EQUAL(cache.TotalSize(), portionSize + firstSize);
                const auto heldResult = cache.Find(Portion(owner, 10, 21)).Value();
                lifetime = Path(heldResult);
                UNIT_ASSERT(Path(second) == Path(heldResult));
                UNIT_ASSERT_VALUES_EQUAL(heldResult.GetMemorySize(), firstSize);
                UNIT_ASSERT_VALUES_EQUAL(second.GetMemorySize(), secondSize);
                UNIT_ASSERT_VALUES_EQUAL(cache.TotalSize(), portionSize + firstSize);
                UNIT_ASSERT(cache.Find(Portion(owner)) != cache.End());
                UNIT_ASSERT(cache.Insert(Portion(owner, 10, 22), std::move(second)));
                UNIT_ASSERT(cache.Find(Portion(owner, 10, 21)) == cache.End());
                UNIT_ASSERT(cache.Find(Portion(owner)) != cache.End());
                UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 2);
                UNIT_ASSERT_VALUES_EQUAL(cache.TotalSize(), portionSize + secondSize);
                UNIT_ASSERT(!lifetime.expired());
                cache.Clear();
                UNIT_ASSERT_VALUES_EQUAL(cache.TotalSize(), 0);
                UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 0);
                UNIT_ASSERT(!lifetime.expired());
                UNIT_ASSERT_VALUES_EQUAL(*Path(heldResult), bytes);
            }
            UNIT_ASSERT(lifetime.expired());
            return true;
        });
        UNIT_ASSERT(lifetime.expired());
    }
}

}   // namespace NKikimr::NOlap::NGeneralCache
