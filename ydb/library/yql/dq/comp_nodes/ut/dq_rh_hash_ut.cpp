#include <ydb/library/yql/dq/comp_nodes/dq_rh_hash.h>
#include <ydb/library/yql/dq/comp_nodes/type_utils.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>

#include <yql/essentials/minikql/mkql_alloc.h>
#include <yql/essentials/minikql/comp_nodes/ut/mkql_computation_node_ut.h>

#include <limits>
#include <memory>
#include <new>

using NYql::NUdf::TUnboxedValue;
using NYql::NUdf::TUnboxedValuePod;
using NYql::NUdf::EDataSlot;
using NKikimr::NMiniKQL::TDqRobinHoodHashSet;
using NKikimr::NMiniKQL::TWideUnboxedHasherFib;
using NKikimr::NMiniKQL::TWideUnboxedEqual;
using NKikimr::NMiniKQL::TKeyTypes;
using NKikimr::NMiniKQL::TScopedAlloc;

// Generate a bunch of distinct integral values for key in [0..2^16)
template<typename T>
TUnboxedValue EncodeUint(ui64 key, bool largeValues) {
    if (largeValues && sizeof(T) > 2) {
        key <<= (sizeof(T) * 8 / 2);
    }
    if (key > std::numeric_limits<T>::max()) {
        key = key % std::numeric_limits<T>::max();
    }
    return TUnboxedValuePod(static_cast<T>(key));
}

template<typename T>
TUnboxedValue EncodeInt(ui64 key, bool largeValues) {
    if (largeValues && sizeof(T) > 2) {
        key <<= (sizeof(T) * 8 / 2);
    }
    if constexpr (sizeof(T) < sizeof(ui64)) {
        if (key / 2 > static_cast<ui64>(std::numeric_limits<T>::max())) {
            key = key % (static_cast<ui64>(std::numeric_limits<T>::max()) * 2u + 2u);
        }
    }

    T signedKey;
    if (key == 0) {
        signedKey = 0;
    } else {
        signedKey = (key % 2 == 0) ? static_cast<T>((key) >> 1) : static_cast<T>(-((key + 1) >> 1));
    }

    return TUnboxedValuePod(signedKey);
}

void GenerateSamples(TKeyTypes& types, ui64 key, TArrayRef<TUnboxedValue> result, bool largeValues)
{
    TUnboxedValue* it = result.begin();

    for (auto type : types) {
        UNIT_ASSERT(it < result.end());
        TUnboxedValue& next = *it;

        key = (key + 1) % (1 << 16);

        switch (type.first) {
        case EDataSlot::Bool:
            next = TUnboxedValuePod(static_cast<bool>((key % 2) == 0));
            break;
        case EDataSlot::Uint16:
            next = EncodeUint<ui16>(key, largeValues);
            break;
        case EDataSlot::Uint32:
            next = EncodeUint<ui32>(key, largeValues);
            break;
        case EDataSlot::Uint64:
            next = EncodeUint<ui64>(key, largeValues);
            break;
        case EDataSlot::Int16:
            next = EncodeInt<i16>(key, largeValues);
            break;
        case EDataSlot::Int32:
            next = EncodeInt<i32>(key, largeValues);
            break;
        case EDataSlot::Int64:
            next = EncodeInt<i64>(key, largeValues);
            break;
        case EDataSlot::Float:
            next = TUnboxedValuePod(static_cast<float>(key));
            break;
        case EDataSlot::Double:
            next = TUnboxedValuePod(static_cast<double>(key));
            break;
        case EDataSlot::String:
            next = TUnboxedValuePod(NYql::NUdf::TStringValue(Sprintf("%08" PRIu64 ".%08" PRIu64, key, key)));
            break;
        default:
            UNIT_FAIL(TStringBuilder() << "can't generate values of type " << type.first);
        }

        ++it;
    }
}

using TRHMap = TDqRobinHoodHashSet<TUnboxedValue*, NKikimr::NMiniKQL::TWideUnboxedEqual, std::allocator<char>>;

// Number of buckets used to estimate how evenly the entries are spread across the table.
static constexpr ui32 NumBuckets = 256;

// Runs the generate/insert/measure loop for a single set of input types.
void TestDistributionScenario(TKeyTypes types, ui64 samples, bool largeValues) {
    size_t nullableCount = 0;
    for (const auto& type : types) {
        nullableCount += type.second ? 1 : 0;
    }

    // Also add all the combinations with null values (use key == 0 for non-null values).
    // The mask == 0 combination (all zeroes, no nulls) is skipped because it duplicates
    // the key == 0 sample, so we add (2^nullableCount - 1) extra entries, all containing at least one null.
    size_t nullCombos = nullableCount ? ((size_t(1) << nullableCount) - 1) : 0;

    size_t samplesWithNulls = samples + nullCombos;

    std::vector<TUnboxedValue> store;
    store.resize(types.size() * samplesWithNulls);

    TWideUnboxedHasherFib<true> hasher(types);

    TRHMap map(TWideUnboxedEqual(types), samples * 2);

    for (ui64 i = 0; i < samples; ++i) {
        TUnboxedValue* valuesPtr = store.data() + types.size() * i;
        GenerateSamples(types, i, TArrayRef<TUnboxedValue>(valuesPtr, types.size()), largeValues);
    }

    for (size_t mask = 1; mask <= nullCombos; ++mask) {
        size_t i = mask - 1 + samples;

        TUnboxedValue* valuesPtr = store.data() + (types.size() * i);
        GenerateSamples(types, 0, TArrayRef<TUnboxedValue>(valuesPtr, types.size()), largeValues);

        size_t nullableBit = 0;
        for (ui32 j = 0; j < types.size(); ++j) {
            if (types[j].second) {
                if (mask & (size_t(1) << nullableBit)) {
                    valuesPtr[j] = TUnboxedValuePod();
                }
                ++nullableBit;
            }
        }
    }

    for (size_t i = 0; i < store.size(); i += types.size()) {
        bool isNew = false;
        TUnboxedValue* valuesPtr = store.data() + i;
        // Hasher params & the bit shift follow the real-world usage pattern of this map
        // (not extracted into a function yet)
        map.Insert(valuesPtr, hasher(valuesPtr) >> 32, isNew);
        UNIT_ASSERT(isNew);
    }

    UNIT_ASSERT(map.GetSize() == samplesWithNulls);

    // Collect hash distribution stats into a set of buckets
    // Also collect the max PSL over the entire map
    std::vector<size_t> bucketSizes(NumBuckets, 0);
    char* iter = map.Begin();
    char* end = map.End();
    size_t capacity = map.GetCapacity();

    i32 maxPsl = 0;
    size_t idx = 0;
    while (iter != end) {
        if (map.IsValid(iter)) {
            size_t bucket = idx * NumBuckets / capacity;
            ++bucketSizes[bucket];

            TRHMap::TPSLStorage psl = ReadUnaligned<TRHMap::TPSLStorage>(iter);
            // collect the max of psl.Distance
            maxPsl = std::max(maxPsl, psl.Distance);
        }

        map.Advance(iter);
        idx++;
    }

    size_t maxBucket = 0;
    size_t minBucket = std::numeric_limits<size_t>::max();
    for (size_t b : bucketSizes) {
        maxBucket = std::max(maxBucket, b);
        minBucket = std::min(minBucket, b);
    }

    /*
    for (const auto& type : types) {
        Cerr << type.first << ", " << type.second << Endl;
    }

    Cerr << "bucket spread (max - min): " << (maxBucket - minBucket)
         << " (max=" << maxBucket << ", min=" << minBucket << ", buckets=" << NumBuckets << ")" << Endl;
    Cerr << maxPsl << Endl;
    */

    UNIT_ASSERT_C(maxBucket - minBucket < 150, "Hash distribution is unbalanced");
    UNIT_ASSERT_C(maxPsl < 15, "Hash table max PSL is too large");
}

namespace {

struct TSplitEntry {
    ui64 Key;
    ui32 Hash;
};

struct TSplitEqual {
    bool* Forbidden = nullptr;

    bool operator()(ui64 left, ui64 right) const {
        Y_ENSURE(!Forbidden || !*Forbidden, "Unexpected equality comparison during split");
        return left == right;
    }
};

using TSplitMap = TDqRobinHoodHashSet<ui64, TSplitEqual, std::allocator<char>>;
static_assert(TSplitMap::GetCellSize() == 16);

template<typename TMap>
void CheckSplitMap(TMap& map, const std::vector<TSplitEntry>& entries, ui32 prefix = 0) {
    const ui32 bits = map.GetHashBitsConsumed();
    const ui64 suffixRange = ui64(1) << (32 - bits);
    std::vector<bool> found(entries.size());
    size_t occupied = 0;
    size_t slot = 0;
    for (auto iter = map.Begin(); iter != map.End(); map.Advance(iter), ++slot) {
        if (!map.IsValid(iter)) {
            continue;
        }
        const auto psl = ReadUnaligned<typename TMap::TPSLStorage>(TMap::GetPslPtr(iter));
        const ui64 key = map.GetKeyValue(iter);
        UNIT_ASSERT(key < entries.size());
        UNIT_ASSERT(!found[key]);
        found[key] = true;
        UNIT_ASSERT_VALUES_EQUAL(psl.Hash, entries[key].Hash);
        UNIT_ASSERT_VALUES_EQUAL(ui64(psl.Hash) / suffixRange, prefix);
        const ui64 home = (ui64(psl.Hash) % suffixRange) * map.GetCapacity() / suffixRange;
        UNIT_ASSERT_VALUES_EQUAL(psl.Distance, (slot + map.GetCapacity() - home) % map.GetCapacity());
        ++occupied;
    }
    size_t expected = 0;
    for (const auto& entry : entries) {
        if (ui64(entry.Hash) / suffixRange != prefix) {
            UNIT_ASSERT(!found[entry.Key]);
            continue;
        }
        ++expected;
        UNIT_ASSERT(found[entry.Key]);
        bool isNew = true;
        auto iter = map.Insert(entry.Key, entry.Hash, isNew);
        UNIT_ASSERT(!isNew);
        UNIT_ASSERT_VALUES_EQUAL(map.GetKeyValue(iter), entry.Key);
    }
    UNIT_ASSERT_VALUES_EQUAL(occupied, expected);
    UNIT_ASSERT_VALUES_EQUAL(map.GetSize(), expected);
}

struct TSplitFailingAllocator {
    static inline i64 AllocationsBeforeFailure = -1;
    static inline size_t LiveBytes = 0;

    char* allocate(size_t size) {
        if (AllocationsBeforeFailure == 0) {
            throw std::bad_alloc();
        }
        if (AllocationsBeforeFailure > 0) {
            --AllocationsBeforeFailure;
        }
        char* result = std::allocator<char>{}.allocate(size);
        LiveBytes += size;
        return result;
    }

    void deallocate(char* data, size_t size) noexcept {
        LiveBytes -= size;
        std::allocator<char>{}.deallocate(data, size);
    }
};

}

Y_UNIT_TEST_SUITE(TDqRhHashTest) {
    Y_UNIT_TEST(TestSplit) {
        for (const size_t parts : {2, 4, 128}) {
            bool forbidEquality = false;
            TSplitMap source(TSplitEqual{&forbidEquality}, 2048);
            std::vector<TSplitEntry> entries;
            auto add = [&](ui32 hash) {
                const ui64 key = entries.size();
                entries.push_back({key, hash});
                bool isNew = false;
                source.Insert(key, hash, isNew);
                UNIT_ASSERT(isNew);
            };
            for (ui32 prefix = 0; prefix < 128; ++prefix) {
                add(prefix << 25);
                add((prefix << 25) + 1);
                add((prefix << 25) | ((1u << 25) - 1));
            }
            for (size_t i = 0; i < 256; ++i) {
                add(0xffffffffu);
            }
            std::vector<std::unique_ptr<TSplitMap>> maps;
            std::vector<TSplitMap*> destinations;
            for (size_t i = 0; i < parts; ++i) {
                maps.push_back(std::make_unique<TSplitMap>(TSplitEqual{&forbidEquality}, i ? 2 : 2048));
                destinations.push_back(maps.back().get());
            }
            const char* reusedBuffer = destinations[0]->Begin();
            forbidEquality = true;
            source.Split(destinations);
            forbidEquality = false;
            UNIT_ASSERT_VALUES_EQUAL(source.GetCapacity(), 2048);
            UNIT_ASSERT_VALUES_EQUAL(source.GetHashBitsConsumed(), 0);
            CheckSplitMap(source, entries);
            UNIT_ASSERT(destinations[0]->Begin() == reusedBuffer);
            for (ui32 i = 0; i < parts; ++i) {
                UNIT_ASSERT_VALUES_EQUAL(destinations[i]->GetHashBitsConsumed(), MostSignificantBit(parts));
                UNIT_ASSERT(destinations[i]->GetSize() * 2 < destinations[i]->GetCapacity());
                CheckSplitMap(*destinations[i], entries, i);
            }
        }
    }

    Y_UNIT_TEST(TestSplitEmpty) {
        TSplitMap source({}, 8);
        TSplitMap left({}, 8);
        TSplitMap right({}, 8);
        std::array destinations{&left, &right};
        source.Split(destinations);
        for (auto* map : destinations) {
            UNIT_ASSERT(map->Empty());
            UNIT_ASSERT_VALUES_EQUAL(map->GetCapacity(), 8);
            UNIT_ASSERT_VALUES_EQUAL(map->GetHashBitsConsumed(), 1);
        }
        bool isNew = false;
        left.Insert(0, 0x10000000u, isNew);
        UNIT_ASSERT(isNew);
        right.Insert(1, 0xffffffffu, isNew);
        UNIT_ASSERT(isNew);
        const std::vector<TSplitEntry> entries{{0, 0x10000000u}, {1, 0xffffffffu}};
        CheckSplitMap(left, entries, 0);
        CheckSplitMap(right, entries, 1);
        UNIT_ASSERT(source.Empty());
    }

    Y_UNIT_TEST(TestSplitThenGrow) {
        TSplitMap source({}, 512);
        TSplitMap left({}, 2);
        TSplitMap right({}, 2);
        std::array destinations{&left, &right};
        std::vector<TSplitEntry> entries;
        for (ui64 key = 0; key < 4096; ++key) {
            const ui32 hash = key * 0x9e3779b9u;
            entries.push_back({key, hash});
            if (key == 128) {
                source.Split(destinations);
            }
            auto& map = key < 128 ? source : *destinations[hash >> 31];
            map.Prefetch(hash);
            bool isNew = false;
            map.Insert(key, hash, isNew);
            UNIT_ASSERT(isNew);
            const auto capacity = map.GetCapacity();
            map.CheckGrow();
            if (key >= 128 && map.GetCapacity() != capacity) {
                UNIT_ASSERT_VALUES_EQUAL(map.GetCapacity(), capacity * 2);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(source.GetSize(), 128);
        for (ui32 i = 0; i < destinations.size(); ++i) {
            UNIT_ASSERT(destinations[i]->GetCapacity() > 2048);
            CheckSplitMap(*destinations[i], entries, i);
        }
        for (const auto& entry : entries) {
            bool isNew = true;
            auto& map = *destinations[entry.Hash >> 31];
            auto iter = map.InsertWithEqual(entry.Key + 10000, entry.Hash, isNew,
                [](ui64 stored, ui64 probe) { return stored == probe - 10000; });
            UNIT_ASSERT(!isNew);
            UNIT_ASSERT_VALUES_EQUAL(map.GetKeyValue(iter), entry.Key);
        }
    }

    Y_UNIT_TEST(TestSplitAgain) {
        TSplitMap source({}, 1024);
        TSplitMap left({}, 2);
        TSplitMap right({}, 2);
        std::array first{&left, &right};
        std::vector<TSplitEntry> entries;
        for (ui64 key = 0; key < 256; ++key) {
            const ui32 hash = key * 0x01010101u;
            entries.push_back({key, hash});
            bool isNew = false;
            source.Insert(key, hash, isNew);
            UNIT_ASSERT(isNew);
        }
        source.Split(first);
        TSplitMap secondLeft({}, 2);
        TSplitMap secondRight({}, 2);
        std::array second{&secondLeft, &secondRight};
        right.Split(second);
        UNIT_ASSERT_VALUES_EQUAL(secondLeft.GetHashBitsConsumed(), 2);
        UNIT_ASSERT_VALUES_EQUAL(secondRight.GetHashBitsConsumed(), 2);
        CheckSplitMap(source, entries);
        CheckSplitMap(left, entries, 0);
        CheckSplitMap(right, entries, 1);
        CheckSplitMap(secondLeft, entries, 2);
        CheckSplitMap(secondRight, entries, 3);
    }

    Y_UNIT_TEST(TestSplitAllocationFailure) {
        using TMap = TDqRobinHoodHashSet<ui64, TSplitEqual, TSplitFailingAllocator>;
        UNIT_ASSERT_VALUES_EQUAL(TSplitFailingAllocator::LiveBytes, 0);
        {
            TMap source({}, 2048);
            std::vector<TSplitEntry> entries;
            for (ui64 key = 0; key < 512; ++key) {
                const ui32 hash = key * 0x9e3779b9u;
                entries.push_back({key, hash});
                bool isNew = false;
                source.Insert(key, hash, isNew);
                UNIT_ASSERT(isNew);
            }
            std::array<TMap, 4> maps{{TMap({}, 2048), TMap({}, 2), TMap({}, 2), TMap({}, 2)}};
            std::array destinations{&maps[0], &maps[1], &maps[2], &maps[3]};
            const size_t allocated = TSplitFailingAllocator::LiveBytes;
            Y_DEFER { TSplitFailingAllocator::AllocationsBeforeFailure = -1; };
            for (i64 failAfter = 0; failAfter < 3; ++failAfter) {
                TSplitFailingAllocator::AllocationsBeforeFailure = failAfter;
                UNIT_ASSERT_EXCEPTION(source.Split(destinations), std::bad_alloc);
                TSplitFailingAllocator::AllocationsBeforeFailure = -1;
                UNIT_ASSERT_VALUES_EQUAL(TSplitFailingAllocator::LiveBytes, allocated);
                CheckSplitMap(source, entries);
                for (size_t i = 0; i < maps.size(); ++i) {
                    UNIT_ASSERT(maps[i].Empty());
                    UNIT_ASSERT_VALUES_EQUAL(maps[i].GetCapacity(), i ? 2 : 2048);
                    UNIT_ASSERT_VALUES_EQUAL(maps[i].GetHashBitsConsumed(), 0);
                }
            }
            source.Split(destinations);
            for (ui32 i = 0; i < maps.size(); ++i) {
                CheckSplitMap(maps[i], entries, i);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(TSplitFailingAllocator::LiveBytes, 0);
    }

    Y_UNIT_TEST(TestSplitInvalidDestinations) {
        TSplitMap source({}, 8);
        TSplitMap left({}, 8);
        TSplitMap right({}, 8);
        std::array<TSplitMap*, 3> nonPowerOfTwo{&left, &right, nullptr};
        UNIT_ASSERT_EXCEPTION(source.Split(nonPowerOfTwo), yexception);
        UNIT_ASSERT_EXCEPTION(source.Split(std::span<TSplitMap*>{}), yexception);
        std::array single{&left};
        UNIT_ASSERT_EXCEPTION(source.Split(single), yexception);
        std::array duplicate{&left, &left};
        UNIT_ASSERT_EXCEPTION(source.Split(duplicate), yexception);
        std::array self{&left, &source};
        UNIT_ASSERT_EXCEPTION(source.Split(self), yexception);
        std::array<TSplitMap*, 2> missing{&left, nullptr};
        UNIT_ASSERT_EXCEPTION(source.Split(missing), yexception);
        bool isNew = false;
        right.Insert(0, 0, isNew);
        std::array nonempty{&left, &right};
        UNIT_ASSERT_EXCEPTION(source.Split(nonempty), yexception);
        UNIT_ASSERT(left.Empty());
        UNIT_ASSERT_VALUES_EQUAL(left.GetHashBitsConsumed(), 0);
        UNIT_ASSERT_VALUES_EQUAL(right.GetSize(), 1);
    }

    Y_UNIT_TEST_TWIN(TestDistribution, LargeValues) {
        // The test should run the initialization/verification loop for every single-value case
        // (nullable and non-nullable types - 9 types each currently excluding bool which has too few values to compute any distributions)
        // and for every two-value case (with types.size() == 2) with either both types being non-nullable
        // and both types being nullable (99 type combinations for non-nullable types, 99 type combinations with nullable types - except <bool, bool>)
        // Should be fast enough for 64ki samples

        // String values are allocated via the MiniKQL allocator, so a scope must be bound.
        // It must outlive the per-scenario stores holding the TUnboxedValues.
        TScopedAlloc alloc(__LOCATION__);

        ui64 samples = 1 << 16;

        // Single-value types
        static const EDataSlot singleValueTypes[] = {
            EDataSlot::Uint16,
            EDataSlot::Uint32,
            EDataSlot::Uint64,
            EDataSlot::Int16,
            EDataSlot::Int32,
            EDataSlot::Int64,
            EDataSlot::Float,
            EDataSlot::Double,
            EDataSlot::String,
        };

        // Two-value types: bool is included
        static const EDataSlot tupleValueTypes[] = {
            EDataSlot::Bool,
            EDataSlot::Uint16,
            EDataSlot::Uint32,
            EDataSlot::Uint64,
            EDataSlot::Int16,
            EDataSlot::Int32,
            EDataSlot::Int64,
            EDataSlot::Float,
            EDataSlot::Double,
            EDataSlot::String,
        };

        // Skip {Bool} and {Bool, Bool} cases because we need at least 2^16 distinct values

        // Single-value cases: non-nullable and nullable variants of every type
        for (bool nullable : {false, true}) {
            for (EDataSlot slot : singleValueTypes) {
                TestDistributionScenario(TKeyTypes{{slot, nullable}}, samples, LargeValues);
            }
        }

        // Two-value cases: every ordered pair of types, both non-nullable or both nullable
        for (bool nullable : {false, true}) {
            for (EDataSlot first : tupleValueTypes) {
                for (EDataSlot second : tupleValueTypes) {
                    if (first == EDataSlot::Bool && second == EDataSlot::Bool) {
                        continue;
                    }
                    TestDistributionScenario(TKeyTypes{{first, nullable}, {second, nullable}}, samples, LargeValues);
                }
            }
        }
    }
}
