#include <ydb/core/tx/columnshard/data_accessor/cache_policy/interning/pool.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/string/cast.h>

#include <thread>
#include <vector>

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

    Y_UNIT_TEST(CanonicalValueDoesNotRetainSourceCapacity) {
        TDictionaryStringPool pool;
        const TString bytes("dictionary\0path", 15);
        TString source(bytes);
        source.reserve(1024 * 1024);
        const size_t sourceCapacity = source.capacity();
        const auto first = pool.Intern(source);
        const auto same = pool.Intern(bytes);
        UNIT_ASSERT(first == same);
        UNIT_ASSERT_VALUES_EQUAL(*first, bytes);
        UNIT_ASSERT(first->capacity() < sourceCapacity);
        UNIT_ASSERT_VALUES_EQUAL(source, bytes);
        UNIT_ASSERT_VALUES_EQUAL(source.capacity(), sourceCapacity);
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

    Y_UNIT_TEST(ValuesOutlivePoolAndCanBeReleasedOnAnotherThread) {
        std::shared_ptr<const TString> value;
        std::weak_ptr<const TString> weak;
        {
            TDictionaryStringPool pool;
            value = pool.Intern("persistent-path");
            weak = value;
        }
        UNIT_ASSERT_VALUES_EQUAL(*value, "persistent-path");
        std::thread release([value = std::move(value)]() mutable {
            value.reset();
        });
        release.join();
        UNIT_ASSERT(weak.expired());
    }

    Y_UNIT_TEST(PoolsAreIndependent) {
        TDictionaryStringPool firstPool;
        TDictionaryStringPool secondPool;
        const auto first = firstPool.Intern("same-path");
        const auto second = secondPool.Intern("same-path");
        UNIT_ASSERT(first != second);
        UNIT_ASSERT_VALUES_EQUAL(*first, *second);
    }

    Y_UNIT_TEST(EmptyValuesShareAnchor) {
        TDictionaryStringPool pool;
        const auto first = pool.Intern(TString());
        const auto second = pool.Intern("");
        UNIT_ASSERT(first);
        UNIT_ASSERT(first->empty());
        UNIT_ASSERT(first == second);
    }

    Y_UNIT_TEST(BoundedSweepVisitsLiveAndExpiredEntries) {
        TDictionaryStringPool pool;
        const size_t count = 32;
        std::vector<std::shared_ptr<const TString>> owners;
        owners.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            owners.emplace_back(pool.Intern(ToString(i)));
        }
        for (size_t i = 1; i < count; i += 2) {
            owners[i].reset();
        }
        pool.CleanExpired(0);
        UNIT_ASSERT_VALUES_EQUAL(pool.GetEntriesCount(), count);

        size_t liveVisits = 0;
        size_t expiredVisits = 0;
        for (size_t i = 0; i < count; ++i) {
            const size_t before = pool.GetEntriesCount();
            pool.CleanExpired(1);
            const size_t after = pool.GetEntriesCount();
            UNIT_ASSERT(after == before || after + 1 == before);
            if (after == before) {
                ++liveVisits;
            } else {
                ++expiredVisits;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(liveVisits, count / 2);
        UNIT_ASSERT_VALUES_EQUAL(expiredVisits, count / 2);
        UNIT_ASSERT_VALUES_EQUAL(pool.GetEntriesCount(), count / 2);

        owners.clear();
        pool.CleanExpired(0);
        UNIT_ASSERT_VALUES_EQUAL(pool.GetEntriesCount(), count / 2);
        while (const size_t before = pool.GetEntriesCount()) {
            pool.CleanExpired(3);
            UNIT_ASSERT_VALUES_EQUAL(pool.GetEntriesCount(), before > 3 ? before - 3 : 0);
        }
        pool.CleanExpired(1);
        UNIT_ASSERT_VALUES_EQUAL(pool.GetEntriesCount(), 0);
    }
}

}   // namespace NKikimr::NOlap::NGeneralCache
