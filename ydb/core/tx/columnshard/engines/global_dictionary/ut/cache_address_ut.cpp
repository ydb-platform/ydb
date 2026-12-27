#include <ydb/core/tx/columnshard/common/dictionary_address.h>

#include <library/cpp/testing/unittest/registar.h>

#include <set>
#include <vector>

namespace NKikimr::NOlap::NGlobalDictionary {

Y_UNIT_TEST_SUITE(TDictionaryAddressTests) {
    Y_UNIT_TEST(IdentityIncludesPathColumnAndDictionary) {
        const TDictionaryAddress address{ TInternalPathId::FromRawValue(10), 20, 1 };
        const std::vector<TDictionaryAddress> expected{ address, { address.InternalPathId, address.ColumnId, 2 },
            { address.InternalPathId, 21, address.DictionaryId },
            { TInternalPathId::FromRawValue(11), address.ColumnId, address.DictionaryId } };
        std::set<TDictionaryAddress> addresses(expected.begin(), expected.end());
        UNIT_ASSERT_VALUES_EQUAL(addresses.size(), expected.size());
        UNIT_ASSERT(!addresses.emplace(address).second);
        UNIT_ASSERT(std::vector<TDictionaryAddress>(addresses.begin(), addresses.end()) == expected);
        for (const auto& item : expected) {
            UNIT_ASSERT(item.IsValid());
            const TDictionaryAddress copy = item;
            UNIT_ASSERT(copy == item);
            UNIT_ASSERT_VALUES_EQUAL(copy.Hash(), item.Hash());
        }
        UNIT_ASSERT(!TDictionaryAddress{}.IsValid());
    }
}

}   // namespace NKikimr::NOlap::NGlobalDictionary
