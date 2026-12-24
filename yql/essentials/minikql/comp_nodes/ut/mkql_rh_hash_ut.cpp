#include "../mkql_rh_hash.h"

#include <yql/essentials/minikql/comp_nodes/test_support/mkql_rh_hash_test_utils.h>

#include <library/cpp/testing/unittest/registar.h>

#include <unordered_map>
#include <unordered_set>

namespace NKikimr::NMiniKQL {

Y_UNIT_TEST_SUITE(TMiniKQLRobinHoodHashTest) {
Y_UNIT_TEST(Map) {
    TRobinHoodHashMap<i32> rh(sizeof(i64));
    std::unordered_map<i32, i64> h;
    for (ui64 i = 0; i < 10000; ++i) {
        auto k = i % 1000;
        auto [it, inserted] = h.emplace(k, 0);
        bool isNew;
        auto iter = rh.Insert(k, isNew);
        UNIT_ASSERT_VALUES_EQUAL(rh.GetKeyValue(iter), k);
        UNIT_ASSERT_VALUES_EQUAL(isNew, inserted);
        it->second += i;
        if (isNew) {
            WriteUnaligned<i64>(rh.GetMutablePayloadPtr(iter), i);
            rh.CheckGrow();
        } else {
            WriteUnaligned<i64>(rh.GetMutablePayloadPtr(iter), ReadUnaligned<i64>(rh.GetPayloadPtr(iter)) + i);
        }

        UNIT_ASSERT_VALUES_EQUAL(h.size(), rh.GetSize());
    }

    for (auto it = rh.Begin(); it != rh.End(); rh.Advance(it)) {
        if (!rh.IsValid(it)) {
            continue;
        }

        auto key = rh.GetKeyValue(it);
        auto hit = h.find(key);
        UNIT_ASSERT(hit != h.end());
        UNIT_ASSERT_VALUES_EQUAL(ReadUnaligned<i64>(rh.GetPayloadPtr(it)), hit->second);
        h.erase(key);
    }

    UNIT_ASSERT(h.empty());
}

Y_UNIT_TEST(FixedMap) {
    TRobinHoodHashFixedMap<i32, i64> rh;
    std::unordered_map<i32, i64> h;
    for (ui64 i = 0; i < 10000; ++i) {
        auto k = i % 1000;
        auto [it, inserted] = h.emplace(k, 0);
        bool isNew;
        auto iter = rh.Insert(k, isNew);
        UNIT_ASSERT_VALUES_EQUAL(rh.GetKeyValue(iter), k);
        UNIT_ASSERT_VALUES_EQUAL(isNew, inserted);
        it->second += i;
        if (isNew) {
            WriteUnaligned<i64>(rh.GetMutablePayloadPtr(iter), i);
            rh.CheckGrow();
        } else {
            WriteUnaligned<i64>(rh.GetMutablePayloadPtr(iter), ReadUnaligned<i64>(rh.GetPayloadPtr(iter)) + i);
        }

        UNIT_ASSERT_VALUES_EQUAL(h.size(), rh.GetSize());
    }

    for (auto it = rh.Begin(); it != rh.End(); rh.Advance(it)) {
        if (!rh.IsValid(it)) {
            continue;
        }

        auto key = rh.GetKeyValue(it);
        auto hit = h.find(key);
        UNIT_ASSERT(hit != h.end());
        UNIT_ASSERT_VALUES_EQUAL(ReadUnaligned<i64>(rh.GetPayloadPtr(it)), hit->second);
        h.erase(key);
    }

    UNIT_ASSERT(h.empty());
}

Y_UNIT_TEST(Set) {
    TRobinHoodHashSet<i32> rh;
    std::unordered_set<i32> h;
    for (ui64 i = 0; i < 10000; ++i) {
        auto k = i % 1000;
        auto [it, inserted] = h.emplace(k);
        bool isNew;
        auto iter = rh.Insert(k, isNew);
        UNIT_ASSERT_VALUES_EQUAL(rh.GetKeyValue(iter), k);
        UNIT_ASSERT_VALUES_EQUAL(isNew, inserted);
        if (isNew) {
            rh.CheckGrow();
        }

        UNIT_ASSERT_VALUES_EQUAL(h.size(), rh.GetSize());
    }

    for (auto it = rh.Begin(); it != rh.End(); rh.Advance(it)) {
        if (!rh.IsValid(it)) {
            continue;
        }

        auto key = rh.GetKeyValue(it);
        auto hit = h.find(key);
        UNIT_ASSERT(hit != h.end());
        h.erase(key);
    }

    UNIT_ASSERT(h.empty());
}

Y_UNIT_TEST(MapBatch) {
    using THashTable = TRobinHoodHashMap<i32>;
    THashTable rh(sizeof(i64));
    std::unordered_map<i32, i64> h;
    std::array<TRobinHoodBatchRequestItem<i32>, PrefetchBatchSize> batch;
    std::array<bool, PrefetchBatchSize> batchInserted;
    std::array<ui64, PrefetchBatchSize> batchI;
    ui32 batchLen = 0;

    auto processBatch = [&]() {
        rh.BatchInsert({batch.data(), batchLen}, [&](size_t i, THashTable::iterator iter, bool isNew) {
            UNIT_ASSERT_VALUES_EQUAL(isNew, batchInserted[i]);
            UNIT_ASSERT_VALUES_EQUAL(rh.GetKeyValue(iter), batch[i].GetKey());
            if (isNew) {
                WriteUnaligned<i64>(rh.GetMutablePayloadPtr(iter), batchI[i]);
            } else {
                WriteUnaligned<i64>(rh.GetMutablePayloadPtr(iter), ReadUnaligned<i64>(rh.GetPayloadPtr(iter)) + batchI[i]);
            }
        });

        UNIT_ASSERT_VALUES_EQUAL(h.size(), rh.GetSize());
    };

    for (ui64 i = 0; i < 10000; ++i) {
        if (batchLen == batch.size()) {
            processBatch();
            batchLen = 0;
        }

        auto k = i % 1000;
        auto [it, inserted] = h.emplace(k, 0);
        batchI[batchLen] = i;
        batchInserted[batchLen] = inserted;
        batch[batchLen].ConstructKey(k);
        ++batchLen;
        it->second += i;
    }

    processBatch();
    for (auto it = rh.Begin(); it != rh.End(); rh.Advance(it)) {
        if (!rh.IsValid(it)) {
            continue;
        }

        auto key = rh.GetKeyValue(it);
        auto hit = h.find(key);
        UNIT_ASSERT(hit != h.end());
        UNIT_ASSERT_VALUES_EQUAL(ReadUnaligned<i64>(rh.GetPayloadPtr(it)), hit->second);
        h.erase(key);
    }

    UNIT_ASSERT(h.empty());
}

Y_UNIT_TEST(FixedMapBatch) {
    using THashTable = TRobinHoodHashFixedMap<i32, i64>;
    THashTable rh(sizeof(i64));
    std::unordered_map<i32, i64> h;
    std::array<TRobinHoodBatchRequestItem<i32>, PrefetchBatchSize> batch;
    std::array<bool, PrefetchBatchSize> batchInserted;
    std::array<ui64, PrefetchBatchSize> batchI;
    ui32 batchLen = 0;

    auto processBatch = [&]() {
        rh.BatchInsert({batch.data(), batchLen}, [&](size_t i, THashTable::iterator iter, bool isNew) {
            UNIT_ASSERT_VALUES_EQUAL(isNew, batchInserted[i]);
            UNIT_ASSERT_VALUES_EQUAL(rh.GetKeyValue(iter), batch[i].GetKey());
            if (isNew) {
                WriteUnaligned<i64>(rh.GetMutablePayloadPtr(iter), batchI[i]);
            } else {
                WriteUnaligned<i64>(rh.GetMutablePayloadPtr(iter), ReadUnaligned<i64>(rh.GetPayloadPtr(iter)) + batchI[i]);
            }
        });

        UNIT_ASSERT_VALUES_EQUAL(h.size(), rh.GetSize());
    };

    for (ui64 i = 0; i < 10000; ++i) {
        if (batchLen == batch.size()) {
            processBatch();
            batchLen = 0;
        }

        auto k = i % 1000;
        auto [it, inserted] = h.emplace(k, 0);
        batchI[batchLen] = i;
        batchInserted[batchLen] = inserted;
        batch[batchLen].ConstructKey(k);
        ++batchLen;
        it->second += i;
    }

    processBatch();
    for (auto it = rh.Begin(); it != rh.End(); rh.Advance(it)) {
        if (!rh.IsValid(it)) {
            continue;
        }

        auto key = rh.GetKeyValue(it);
        auto hit = h.find(key);
        UNIT_ASSERT(hit != h.end());
        UNIT_ASSERT_VALUES_EQUAL(ReadUnaligned<i64>(rh.GetPayloadPtr(it)), hit->second);
        h.erase(key);
    }

    UNIT_ASSERT(h.empty());
}

Y_UNIT_TEST(SetBatch) {
    using THashTable = TRobinHoodHashSet<i32>;
    THashTable rh(sizeof(i64));
    std::unordered_set<i32> h;
    std::array<TRobinHoodBatchRequestItem<i32>, PrefetchBatchSize> batch;
    std::array<bool, PrefetchBatchSize> batchInserted;
    ui32 batchLen = 0;

    auto processBatch = [&]() {
        rh.BatchInsert({batch.data(), batchLen}, [&](size_t i, THashTable::iterator iter, bool isNew) {
            UNIT_ASSERT_VALUES_EQUAL(isNew, batchInserted[i]);
            UNIT_ASSERT_VALUES_EQUAL(rh.GetKeyValue(iter), batch[i].GetKey());
        });

        UNIT_ASSERT_VALUES_EQUAL(h.size(), rh.GetSize());
    };

    for (ui64 i = 0; i < 10000; ++i) {
        if (batchLen == batch.size()) {
            processBatch();
            batchLen = 0;
        }

        auto k = i % 1000;
        auto [it, inserted] = h.emplace(k);
        batchInserted[batchLen] = inserted;
        batch[batchLen].ConstructKey(k);
        ++batchLen;
    }

    processBatch();
    for (auto it = rh.Begin(); it != rh.End(); rh.Advance(it)) {
        if (!rh.IsValid(it)) {
            continue;
        }

        auto key = rh.GetKeyValue(it);
        auto hit = h.find(key);
        UNIT_ASSERT(hit != h.end());
        h.erase(key);
    }

    UNIT_ASSERT(h.empty());
}

void InsertUniqueKey(NTest::TCollisionSet& table, ui64 key) {
    const auto previousSize = table.GetSize();
    bool isNew;
    const auto iterator = table.Insert(key, isNew);
    UNIT_ASSERT(isNew);
    UNIT_ASSERT_VALUES_EQUAL(table.GetKeyValue(iterator), key);
    table.CheckGrow();
    UNIT_ASSERT_VALUES_EQUAL(table.GetSize(), previousSize + 1);
}

Y_UNIT_TEST(Power2Collisions) {
    NTest::TCollisionSet table;
    for (const auto key : NTest::MakePower2Keys()) {
        InsertUniqueKey(table, key);
    }
    UNIT_ASSERT_VALUES_EQUAL(table.GetSize(), NTest::Power2CollisionsKeyCount);
    UNIT_ASSERT_LT(NTest::FindMaxProbeDistance(table), NTest::Power2CollisionsProbeDistanceLimit);
}

Y_UNIT_TEST(RehashCollisions) {
    NTest::TCollisionSet source;
    for (const auto key : NTest::MakeRehashKeys()) {
        InsertUniqueKey(source, key);
    }
    UNIT_ASSERT_VALUES_EQUAL(source.GetSize(), NTest::RehashCollisionsKeyCount);
    UNIT_ASSERT_LT(NTest::FindMaxProbeDistance(source), NTest::RehashCollisionsProbeDistanceLimit);

    NTest::TCollisionSet destination;
    for (auto iterator = source.Begin(); iterator != source.End(); source.Advance(iterator)) {
        if (source.IsValid(iterator)) {
            InsertUniqueKey(destination, source.GetKeyValue(iterator));
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(destination.GetSize(), source.GetSize());
    UNIT_ASSERT_LT(NTest::FindMaxProbeDistance(destination), NTest::RehashCollisionsProbeDistanceLimit);
}

Y_UNIT_TEST(Lookup) {
    TRobinHoodHashMap<i32> rh(sizeof(i64));
    std::unordered_map<i32, i64> h;
    for (ui64 i = 0; i < 10000; ++i) {
        auto k = i % 1000;
        auto [it, inserted] = h.emplace(k, 0);
        bool isNew;
        auto iter = rh.Insert(k, isNew);
        UNIT_ASSERT_VALUES_EQUAL(rh.GetKeyValue(iter), k);
        UNIT_ASSERT_VALUES_EQUAL(isNew, inserted);
        it->second += i;
        if (isNew) {
            WriteUnaligned<i64>(rh.GetMutablePayloadPtr(iter), i);
            rh.CheckGrow();
        } else {
            WriteUnaligned<i64>(rh.GetMutablePayloadPtr(iter), ReadUnaligned<i64>(rh.GetPayloadPtr(iter)) + i);
        }

        UNIT_ASSERT_VALUES_EQUAL(h.size(), rh.GetSize());
    }

    for (ui64 i = 0; i < 1000; ++i) {
        auto iter = rh.Lookup(i);
        auto hit = h.find(i);
        UNIT_ASSERT_VALUES_EQUAL(ReadUnaligned<i64>(rh.GetPayloadPtr(iter)), hit->second);
        h.erase(hit);
    }

    UNIT_ASSERT(h.empty());
}

Y_UNIT_TEST(BatchLookup) {
    using THashTable = TRobinHoodHashMap<i32>;
    THashTable rh(sizeof(i64));
    std::unordered_map<i32, i64> h;
    for (ui64 i = 0; i < 10000; ++i) {
        auto k = i % 1000;
        auto [it, inserted] = h.emplace(k, 0);
        bool isNew;
        auto iter = rh.Insert(k, isNew);
        UNIT_ASSERT_VALUES_EQUAL(rh.GetKeyValue(iter), k);
        UNIT_ASSERT_VALUES_EQUAL(isNew, inserted);
        it->second += i;
        if (isNew) {
            WriteUnaligned<i64>(rh.GetMutablePayloadPtr(iter), i);
            rh.CheckGrow();
        } else {
            WriteUnaligned<i64>(rh.GetMutablePayloadPtr(iter), ReadUnaligned<i64>(rh.GetPayloadPtr(iter)) + i);
        }

        UNIT_ASSERT_VALUES_EQUAL(h.size(), rh.GetSize());
    }

    std::array<TRobinHoodBatchRequestItem<i32>, PrefetchBatchSize> batch;
    std::array<ui64, PrefetchBatchSize> batchI;
    ui32 batchLen = 0;

    auto processBatch = [&]() {
        rh.BatchLookup({batch.data(), batchLen}, [&](size_t i, THashTable::iterator iter) {
            auto key = batchI[i];
            auto hit = h.find(key);
            UNIT_ASSERT_VALUES_EQUAL(ReadUnaligned<i64>(rh.GetPayloadPtr(iter)), hit->second);
            h.erase(hit);
        });
    };

    for (ui64 i = 0; i < 1000; ++i) {
        if (batchLen == batch.size()) {
            processBatch();
            batchLen = 0;
        }

        batch[batchLen].ConstructKey(i);
        batchI[batchLen] = i;
        ++batchLen;
    }

    if (batchLen > 0) {
        processBatch();
    }

    UNIT_ASSERT(h.empty());
}
} // Y_UNIT_TEST_SUITE(TMiniKQLRobinHoodHashTest)

} // namespace NKikimr::NMiniKQL
