#include <ydb/core/tx/columnshard/data_accessor/cache_policy/interning/pool.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap::NGeneralCache {

Y_UNIT_TEST_SUITE(TDictionaryStringPoolTests) {
    Y_UNIT_TEST(PreservesBytesAndReleasesOwners) {
        TDictionaryStringPool pool;
        const TString embedded("dictionary\0path", 15);
        auto first = pool.Intern(embedded);
        auto same = pool.Intern(embedded);
        auto different = pool.Intern("dictionary");
        UNIT_ASSERT(first == same);
        UNIT_ASSERT(first != different);
        UNIT_ASSERT_VALUES_EQUAL(*first, embedded);
        std::weak_ptr<const TString> weak = first;
        first.reset();
        UNIT_ASSERT(!weak.expired());
        same.reset();
        UNIT_ASSERT(weak.expired());
        UNIT_ASSERT_VALUES_EQUAL(*pool.Intern(embedded), embedded);
    }

    Y_UNIT_TEST(ExpiredEntriesAreCleanedWithoutKeepingValuesAlive) {
        TDictionaryStringPool pool;
        auto live = pool.Intern("live");
        auto expired = pool.Intern("expired");
        std::weak_ptr<const TString> weak = expired;
        expired.reset();
        UNIT_ASSERT(weak.expired());
        pool.CleanExpired(pool.GetEntriesCount());
        UNIT_ASSERT_VALUES_EQUAL(pool.GetEntriesCount(), 1);
        UNIT_ASSERT(pool.Intern("live") == live);
        live.reset();
        pool.CleanExpired(pool.GetEntriesCount());
        UNIT_ASSERT_VALUES_EQUAL(pool.GetEntriesCount(), 0);
    }
}

}   // namespace NKikimr::NOlap::NGeneralCache
