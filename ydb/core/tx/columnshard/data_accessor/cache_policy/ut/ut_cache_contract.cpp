#include <ydb/core/tx/columnshard/data_accessor/cache_policy/dictionary.h>

#include <ydb/library/actors/testlib/test_runtime.h>

#include <library/cpp/cache/cache.h>
#include <library/cpp/testing/unittest/registar.h>

#include <type_traits>
#include <vector>

namespace NKikimr::NOlap::NGeneralCache {
namespace {

using TAddress = TAccessorCacheAddress;
using TObject = TAccessorCacheObject;

static_assert(!std::is_default_constructible_v<TAddress>);
static_assert(!std::is_default_constructible_v<TObject>);
static_assert(!std::is_convertible_v<TGlobalPortionAddress, TAddress>);
static_assert(!std::is_convertible_v<TGlobalDictionaryEntryAddress, TAddress>);
static_assert(!std::is_constructible_v<TAddress, ui64>);
static_assert(!std::is_constructible_v<TObject, TString>);
static_assert(!std::is_constructible_v<TObject, std::shared_ptr<ui64>>);

TAddress Portion(const NActors::TActorId owner, const ui64 path = 10, const ui64 portion = 20) {
    return TAddress(TGlobalPortionAddress(owner, TPortionAddress(TInternalPathId::FromRawValue(path), portion)));
}

TAddress Dictionary(
    const NActors::TActorId owner, const ui64 path = 10, const ui32 column = 3, const ui64 dictionary = 7, const ui64 entity = 20) {
    return TAddress(TGlobalDictionaryEntryAddress(owner, { TInternalPathId::FromRawValue(path), column, dictionary }, entity));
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
        const std::vector<TAddress> addresses = { Portion(owner), Portion(otherOwner), Portion(owner, 11), Portion(owner, 10, 21),
            Dictionary(owner), Dictionary(otherOwner), Dictionary(owner, 11), Dictionary(owner, 10, 4), Dictionary(owner, 10, 3, 8),
            Dictionary(owner, 10, 3, 7, 21) };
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

    Y_UNIT_TEST(TypedAddressesPreserveOwnerAndLocalIdentity) {
        const NActors::TActorId owner(2, 300);
        const TGlobalPortionAddress portion(owner, TPortionAddress(TInternalPathId::FromRawValue(10), 20));
        const TGlobalDictionaryEntryAddress dictionary(owner, { TInternalPathId::FromRawValue(10), 3, 7 }, 20);
        const TAddress portionAddress(portion);
        const TAddress dictionaryAddress(dictionary);
        UNIT_ASSERT(portionAddress.IsPortion() && !portionAddress.IsDictionaryEntry());
        UNIT_ASSERT(dictionaryAddress.IsDictionaryEntry() && !dictionaryAddress.IsPortion());
        UNIT_ASSERT(portionAddress.GetPortionAddressVerified() == portion);
        UNIT_ASSERT(dictionaryAddress.GetDictionaryEntryAddressVerified() == dictionary);
        UNIT_ASSERT(portionAddress.GetTabletActorId() == owner);
        UNIT_ASSERT(dictionaryAddress.GetTabletActorId() == owner);
    }

    Y_UNIT_TEST(PayloadsPreserveTypedOwnershipAndBinaryValues) {
        const auto portion = std::make_shared<TPortionDataAccessor>(TPortionDataAccessor::BuildEmpty());
        const TObject accessor(portion);
        UNIT_ASSERT(accessor.IsPortion() && !accessor.IsDictionaryEntry());
        UNIT_ASSERT(accessor.GetPortionAccessorVerified() == portion);
        NActors::TTestActorRuntimeBase runtime;
        runtime.Initialize();
        runtime.RunCall([&] {
            const auto interner = std::make_shared<TDictionaryStringInterner>(NActors::TActivationContext::AsActorContext().SelfID);
            for (const TString& bytes : { TString(), TString("\0a\xff", 3) }) {
                const TObject original(bytes, interner);
                const TObject copy = original;
                UNIT_ASSERT(copy.IsDictionaryEntry() && !copy.IsPortion());
                const auto value = copy.InternDictionaryValue();
                UNIT_ASSERT(original.InternDictionaryValue() == value);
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
            const auto portion = std::make_shared<TPortionDataAccessor>(TPortionDataAccessor::BuildEmpty());
            const TString bytes(128, 'x');
            TString reserved = bytes;
            reserved.reserve(4096);
            TObject first(bytes, interner);
            TObject second(std::move(reserved), interner);
            const ui64 portionSize = TObject(portion).GetMemorySize();
            const ui64 firstSize = first.GetMemorySize();
            const ui64 secondSize = second.GetMemorySize();
            UNIT_ASSERT(portionSize > 0);
            UNIT_ASSERT(firstSize > bytes.size());
            UNIT_ASSERT(secondSize > firstSize);
            {
                TLRUCache<TAddress, TObject, TNoopDelete, TMemorySize> cache(portionSize + secondSize);
                UNIT_ASSERT(cache.Insert(Portion(owner), TObject(portion)));
                UNIT_ASSERT(cache.Insert(Dictionary(owner), std::move(first)));
                UNIT_ASSERT_VALUES_EQUAL(cache.TotalSize(), portionSize + firstSize);
                const auto heldResult = cache.Find(Dictionary(owner)).Value();
                lifetime = heldResult.InternDictionaryValue();
                UNIT_ASSERT(second.InternDictionaryValue() == heldResult.InternDictionaryValue());
                UNIT_ASSERT_VALUES_EQUAL(heldResult.GetMemorySize(), firstSize);
                UNIT_ASSERT_VALUES_EQUAL(second.GetMemorySize(), secondSize);
                UNIT_ASSERT_VALUES_EQUAL(cache.TotalSize(), portionSize + firstSize);
                UNIT_ASSERT(cache.Find(Portion(owner)) != cache.End());
                UNIT_ASSERT(cache.Insert(Dictionary(owner, 10, 3, 7, 21), std::move(second)));
                UNIT_ASSERT(cache.Find(Dictionary(owner)) == cache.End());
                UNIT_ASSERT(cache.Find(Portion(owner)) != cache.End());
                UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 2);
                UNIT_ASSERT_VALUES_EQUAL(cache.TotalSize(), portionSize + secondSize);
                UNIT_ASSERT(!lifetime.expired());
                cache.Clear();
                UNIT_ASSERT_VALUES_EQUAL(cache.TotalSize(), 0);
                UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 0);
                UNIT_ASSERT(!lifetime.expired());
                UNIT_ASSERT_VALUES_EQUAL(*heldResult.InternDictionaryValue(), bytes);
            }
            UNIT_ASSERT(lifetime.expired());
            return true;
        });
        UNIT_ASSERT(lifetime.expired());
    }
}

}   // namespace NKikimr::NOlap::NGeneralCache
