#include <ydb/core/tx/columnshard/data_accessor/cache_policy/policy.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/hash_set.h>

#include <set>
#include <vector>

namespace NKikimr::NOlap::NGeneralCache {

Y_UNIT_TEST_SUITE(TDictionaryCacheAddressTests) {
    Y_UNIT_TEST(AddressesIncludeOwnerAndScope) {
        const NActors::TActorId firstOwner(1, 100);
        const NActors::TActorId secondOwner(1, 101);
        const NGlobalDictionary::TDictionaryAddress dictionary{ TInternalPathId::FromRawValue(10), 20, 1 };
        THashSet<TGlobalDictionaryEntryAddress> addresses;
        std::set<NGlobalDictionary::TDictionaryAddress> dictionaries;
        const auto addAddress = [&](const TGlobalDictionaryEntryAddress& address) {
            for (const auto& existing : addresses) {
                UNIT_ASSERT(!(address == existing));
            }
            UNIT_ASSERT(addresses.emplace(address).second);
            dictionaries.emplace(address.GetDictionaryAddress());
        };
        addAddress(TGlobalDictionaryEntryAddress(firstOwner, dictionary, 1));
        addAddress(TGlobalDictionaryEntryAddress(secondOwner, dictionary, 1));
        addAddress(TGlobalDictionaryEntryAddress(firstOwner, dictionary, 2));
        auto next = dictionary;
        next.ColumnId = 21;
        addAddress(TGlobalDictionaryEntryAddress(firstOwner, next, 1));
        next = dictionary;
        next.DictionaryId = 2;
        addAddress(TGlobalDictionaryEntryAddress(firstOwner, next, 1));
        next = dictionary;
        next.InternalPathId = TInternalPathId::FromRawValue(11);
        addAddress(TGlobalDictionaryEntryAddress(firstOwner, next, 1));
        UNIT_ASSERT_VALUES_EQUAL(addresses.size(), 6);
        UNIT_ASSERT(!addresses.emplace(firstOwner, dictionary, 1).second);
        const std::vector<NGlobalDictionary::TDictionaryAddress> expected{ dictionary, { dictionary.InternalPathId, dictionary.ColumnId, 2 },
            { dictionary.InternalPathId, 21, dictionary.DictionaryId },
            { TInternalPathId::FromRawValue(11), dictionary.ColumnId, dictionary.DictionaryId } };
        UNIT_ASSERT(std::vector<NGlobalDictionary::TDictionaryAddress>(dictionaries.begin(), dictionaries.end()) == expected);
    }
}

}   // namespace NKikimr::NOlap::NGeneralCache
