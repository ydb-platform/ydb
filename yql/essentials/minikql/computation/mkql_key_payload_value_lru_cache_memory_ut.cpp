#include "mkql_key_payload_value_lru_cache.h"
#include "mkql_computation_node_pack.h"

#include <yql/essentials/minikql/mkql_string_util.h>
#include <yql/essentials/minikql/mkql_type_builder.h>
#include <yql/essentials/minikql/runtime_settings/runtime_settings.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/hash.h>
#include <util/stream/output.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <vector>

namespace NKikimr::NMiniKQL {
namespace {

// Reproducer for YQ-5059. Exercise the real SLJ cache, but not the actor or a
// database: deserialize input, extract lookup keys, cache empty lookup results,
// then release the input. All input and cache allocations share one MKQL pool.
constexpr size_t BatchCount = 64;
constexpr size_t RowsPerBatch = 256;
constexpr size_t NewKeyPeriod = 64;
constexpr size_t PayloadColumns = 6;
constexpr size_t PayloadBytes = 256;
constexpr size_t PageBytes = TAlignedPagePool::POOL_PAGE_SIZE;
constexpr size_t DistinctKeys = BatchCount * RowsPerBatch / NewKeyPeriod + 1;

enum class EKeyShape {
    Struct,
    Scalar,
};

struct TOptions {
    EKeyShape KeyShape = EKeyShape::Struct;
    size_t KeyBytes = 96;
    size_t Capacity = DistinctKeys;
    bool CopyKeyOnInsert = false;
    bool SingleKey = false;
};

struct TMemorySnapshot {
    size_t Used;
    size_t Allocated;
    size_t DeallocatedInPages;
};

struct TMeasurements {
    TMemorySnapshot BeforeCache;
    TMemorySnapshot EmptyCache;
    TMemorySnapshot LiveCache;
    TMemorySnapshot AfterPrune;
    TMemorySnapshot AfterDestruction;
    size_t Entries = 0;
    size_t Hits = 0;
    size_t LookupKeys = 0;
};

struct TSetup {
    explicit TSetup(EKeyShape shape)
        : Alloc(__LOCATION__)
        , TypeEnv(Alloc)
        , TypeBuilder(TypeEnv)
        , MemUsage("LookupCacheMemoryTest")
        , HolderFactory(Alloc.Ref(), MemUsage)
    {
        auto* stringType = TypeBuilder.NewDataType(NUdf::EDataSlot::String);
        const auto keyFields = std::to_array<std::pair<std::string_view, TType*>>({{"key", stringType}});
        KeyType = shape == EKeyShape::Struct ? TypeBuilder.NewStructType(keyFields) : stringType;
        const auto rowFields = std::to_array<std::pair<std::string_view, TType*>>({
            {"key", stringType},
            {"payload0", stringType},
            {"payload1", stringType},
            {"payload2", stringType},
            {"payload3", stringType},
            {"payload4", stringType},
            {"payload5", stringType},
        });
        RowType = TypeBuilder.NewStructType(rowFields);
    }

    TMemorySnapshot Snapshot() {
        // Exclude completely free pages cached by the pool. These counters
        // describe MKQL allocations, not RSS or memory retained by malloc.
        Alloc.ReleaseFreePages();
        return {Alloc.GetUsed(), Alloc.GetAllocated(), Alloc.Ref().GetDeallocatedInPages()};
    }

    NUdf::TUnboxedValue MakeKey(const NUdf::TUnboxedValue& text, EKeyShape shape) {
        if (shape == EKeyShape::Scalar) {
            return text;
        }
        NUdf::TUnboxedValue* items = nullptr;
        NUdf::TUnboxedValue key = HolderFactory.CreateDirectArrayHolder(1, items);
        items[0] = text; // The SLJ actor also copies a reference to the input string.
        return key;
    }

    TScopedAlloc Alloc;
    TTypeEnvironment TypeEnv;
    TTypeBuilder TypeBuilder;
    TMemoryUsageHolder MemUsage;
    THolderFactory HolderFactory;
    TType* KeyType = nullptr;
    TType* RowType = nullptr;
};

TString KeyText(size_t id, size_t bytes) {
    TString text = ToString(id);
    UNIT_ASSERT(text.size() <= bytes);
    text.append(bytes - text.size(), 'x');
    return text;
}

// Serialize in another allocation scope, before constructing the measured
// allocator. Wire buffers use malloc and do not keep the producer's MKQL pages.
std::vector<NYql::TChunkedBuffer> MakeInput(const TOptions& options) {
    TSetup setup(options.KeyShape);
    std::vector<NYql::TChunkedBuffer> batches;
    batches.reserve(BatchCount);
    const TString payload(PayloadBytes, 'p');
    TValuePackerTransport<false> packer(setup.RowType, EValuePackerVersion::V0, NYql::DefaultDatumTestValidationMode);
    for (size_t batch = 0; batch < BatchCount; ++batch) {
        for (size_t row = 0; row < RowsPerBatch; ++row) {
            const size_t index = batch * RowsPerBatch + row;
            const size_t id = !options.SingleKey && index % NewKeyPeriod == 0 ? index / NewKeyPeriod + 1 : 0;
            NUdf::TUnboxedValue* items = nullptr;
            NUdf::TUnboxedValue input = setup.HolderFactory.CreateDirectArrayHolder(1 + PayloadColumns, items);
            items[0] = MakeString(KeyText(id, options.KeyBytes));
            for (size_t column = 1; column <= PayloadColumns; ++column) {
                items[column] = MakeString(payload);
            }
            packer.AddItem(input);
        }
        batches.emplace_back(packer.Finish());
    }
    return batches;
}

void PrintSnapshot(const char* scenario, const char* phase, const TMemorySnapshot& memory, size_t entries, size_t keyBytes) {
    Cerr << "LRU_MEMORY scenario=" << scenario << " phase=" << phase
         << " entries=" << entries << " logical_key_bytes=" << entries * keyBytes
         << " used=" << memory.Used << " allocated=" << memory.Allocated
         << " deallocated_in_pages=" << memory.DeallocatedInPages << Endl;
}

TMeasurements Measure(const char* scenario, const TOptions& options, bool compact) {
    UNIT_ASSERT_C(!IsDefaultAllocatorUsed(),
                  "Page-retention reproducer requires the paged MKQL allocator, not malloc mode");
    auto batches = compact ? std::vector<NYql::TChunkedBuffer>{} : MakeInput(options);
    TSetup setup(options.KeyShape);
    const auto now = std::chrono::steady_clock::time_point{};
    const auto expiration = now + std::chrono::hours(1);
    const size_t expectedEntries = options.SingleKey ? 1 : std::min(options.Capacity, DistinctKeys);
    TMeasurements result{};
    result.BeforeCache = setup.Snapshot();
    PrintSnapshot(scenario, "before_cache", result.BeforeCache, 0, options.KeyBytes);
    {
        TUnboxedKeyValueLruCacheWithTtl cache(options.Capacity, setup.KeyType);
        result.EmptyCache = setup.Snapshot();
        PrintSnapshot(scenario, "empty_cache", result.EmptyCache, 0, options.KeyBytes);

        // Keep the common key hot. Empty values represent negative lookups:
        // a cache hit is an engaged optional containing an empty value.
        auto hotKey = setup.MakeKey(MakeString(KeyText(0, options.KeyBytes)), options.KeyShape);
        cache.Update(std::move(hotKey), NUdf::TUnboxedValue{}, now + std::chrono::hours(1));
        if (compact) {
            for (size_t id = 1; id < expectedEntries; ++id) {
                auto key = setup.MakeKey(MakeString(KeyText(id, options.KeyBytes)), options.KeyShape);
                cache.Update(std::move(key), NUdf::TUnboxedValue{}, now + std::chrono::hours(1));
            }
        } else {
            // Same map type and allocator as IDqAsyncLookupSource::TUnboxedValueMap.
            // Batch misses are deduplicated and inserted into the cache only
            // when the simulated lookup response arrives, as in the SLJ actor.
            TKeyTypeContanerHelper<true, true, false> keyHelper(setup.KeyType);
            using TLookupMap = THashMap<NUdf::TUnboxedValue, NUdf::TUnboxedValue, TValueHasher, TValueEqual,
                                        TMKQLAllocator<std::pair<const NUdf::TUnboxedValue, NUdf::TUnboxedValue>>>;
            TLookupMap pending(0, keyHelper.GetValueHash(), keyHelper.GetValueEqual());
            for (size_t batch = 0; batch < batches.size(); ++batch) {
                {
                    TUnboxedValueBatch input(setup.RowType);
                    TValuePackerTransport<false> packer(setup.RowType, EValuePackerVersion::V0, NYql::DefaultDatumTestValidationMode);
                    packer.UnpackBatch(std::move(batches[batch]), setup.HolderFactory, input);
                    UNIT_ASSERT_VALUES_EQUAL(input.RowCount(), RowsPerBatch);
                    input.ForEachRow([&](const NUdf::TUnboxedValue& row) {
                        auto key = setup.MakeKey(row.GetElement(0), options.KeyShape);
                        if (auto value = cache.Get(key, now)) {
                            UNIT_ASSERT(!value->HasValue());
                            ++result.Hits;
                        } else {
                            pending.emplace(std::move(key), NUdf::TUnboxedValue{});
                        }
                    });
                    result.LookupKeys += pending.size();
                    for (const auto& [key, value] : pending) {
                        UNIT_ASSERT(!value.HasValue());
                        NUdf::TUnboxedValue storedKey = key;
                        if (options.CopyKeyOnInsert) {
                            NUdf::TUnboxedValue text = options.KeyShape == EKeyShape::Struct ? key.GetElement(0) : key;
                            // Copy the contents, not just another TUnboxedValue
                            // reference. The copy still uses the shared pool.
                            storedKey = setup.MakeKey(MakeString(text.AsStringRef()), options.KeyShape);
                        }
                        cache.Update(std::move(storedKey), NUdf::TUnboxedValue{}, now + std::chrono::hours(1));
                    }
                    pending.erase(pending.begin(), pending.end());
                } // Destroy decoded rows, packer caches and all temporary keys.
                UNIT_ASSERT(cache.Size() <= options.Capacity);
                if (batch + 1 == BatchCount / 2) {
                    PrintSnapshot(scenario, "half_input_drained", setup.Snapshot(), cache.Size(), options.KeyBytes);
                }
            }
            const size_t expectedLookups = options.SingleKey ? 0 : DistinctKeys - 1;
            UNIT_ASSERT_VALUES_EQUAL(result.LookupKeys, expectedLookups);
            UNIT_ASSERT_VALUES_EQUAL(result.Hits + result.LookupKeys, BatchCount * RowsPerBatch);
        } // Destroy the pending map as well before measuring retained memory.

        result.Entries = cache.Size();
        UNIT_ASSERT_VALUES_EQUAL(result.Entries, expectedEntries);
        result.LiveCache = setup.Snapshot();
        PrintSnapshot(scenario, "input_drained", result.LiveCache, result.Entries, options.KeyBytes);

        // Check real negative-cache hits and eviction, using freshly allocated
        // equal keys. No input or saved key references survive this scope.
        {
            const auto key = setup.MakeKey(MakeString(KeyText(0, options.KeyBytes)), options.KeyShape);
            const auto value = cache.Get(key, now);
            UNIT_ASSERT(value);
            UNIT_ASSERT(!value->HasValue());
        }
        if (!compact && !options.SingleKey) {
            const auto newest = setup.MakeKey(MakeString(KeyText(DistinctKeys - 1, options.KeyBytes)), options.KeyShape);
            const auto value = cache.Get(newest, now);
            UNIT_ASSERT(value);
            UNIT_ASSERT(!value->HasValue());
            if (options.Capacity < DistinctKeys) {
                const auto oldest = setup.MakeKey(MakeString(KeyText(1, options.KeyBytes)), options.KeyShape);
                UNIT_ASSERT(!cache.Get(oldest, now));
            }
        }
        cache.Prune(expiration + std::chrono::seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 0);
        result.AfterPrune = setup.Snapshot();
        PrintSnapshot(scenario, "after_ttl_prune", result.AfterPrune, 0, options.KeyBytes);
    }
    result.AfterDestruction = setup.Snapshot();
    PrintSnapshot(scenario, "after_cache_destruction", result.AfterDestruction, 0, options.KeyBytes);

    // Allow current-page/type-environment slack, but ensure the retained input
    // pages disappear when no cache entry refers to them any more.
    UNIT_ASSERT_C(result.AfterPrune.Used <= result.EmptyCache.Used + 2 * PageBytes,
                  "MKQL pages are still retained after all cache entries expired");
    UNIT_ASSERT_C(result.AfterDestruction.Used <= result.BeforeCache.Used + 2 * PageBytes,
                  "MKQL pages are still retained after cache destruction");
    UNIT_ASSERT_C(result.AfterDestruction.DeallocatedInPages <= result.BeforeCache.DeallocatedInPages + 2 * PageBytes,
                  "Freed bytes remain in live pages after cache destruction");
    return result;
}

void CompareWithCompact(const char* scenario, const TOptions& options) {
    const auto compact = Measure("compact", options, true);
    const auto interleaved = Measure(scenario, options, false);
    UNIT_ASSERT_VALUES_EQUAL(interleaved.Entries, compact.Entries);

    // A deliberately generous diagnostic budget, not an exact allocator-layout
    // expectation: the same count and size of keys with empty payloads should not cost many
    // MiB more simply because temporary input rows passed through the pool.
    // A failure together with high deallocated_in_pages reproduces retention;
    // do not invert this assertion to require the fragmentation to exist.
    const size_t budget = 4 * compact.LiveCache.Used + 1024 * 1024;
    UNIT_ASSERT_C(interleaved.LiveCache.Used <= budget,
                  TStringBuilder() << "YQ-5059: scenario=" << scenario
                                   << ", entries=" << interleaved.Entries
                                   << ", logical key bytes=" << interleaved.Entries * options.KeyBytes
                                   << ", compact used=" << compact.LiveCache.Used
                                   << ", interleaved used=" << interleaved.LiveCache.Used
                                   << ", deallocated in live pages=" << interleaved.LiveCache.DeallocatedInPages
                                   << ", budget=" << budget);
}

} // namespace

Y_UNIT_TEST_SUITE(TUnboxedKeyValueLruCacheMemoryTest) {

Y_UNIT_TEST(CompactNegativeCacheControl) {
    const auto result = Measure("compact_control", TOptions{}, true);
    UNIT_ASSERT_C(result.LiveCache.Used <= result.EmptyCache.Used + 16 * PageBytes,
                  "Compactly allocated 257 short keys unexpectedly require over 1 MiB");
}

Y_UNIT_TEST(SharedStringKeysAfterInputDrain) {
    CompareWithCompact("shared_struct_strings", TOptions{});
}

Y_UNIT_TEST(DeepCopiedStringKeysInSamePool) {
    TOptions options;
    options.CopyKeyOnInsert = true;
    CompareWithCompact("copied_struct_strings_same_pool", options);
}

Y_UNIT_TEST(InlineStringStructKeysAfterInputDrain) {
    TOptions options;
    options.KeyBytes = 8; // No external string buffer, but the struct holder remains.
    CompareWithCompact("inline_struct_strings", options);
}

Y_UNIT_TEST(InlineScalarKeysAfterInputDrain) {
    TOptions options;
    options.KeyShape = EKeyShape::Scalar;
    options.KeyBytes = 8; // Neither a string buffer nor a key holder: isolate map nodes.
    CompareWithCompact("inline_scalar_map_nodes", options);
}

Y_UNIT_TEST(RepeatedNegativeCacheHitControl) {
    TOptions options;
    options.SingleKey = true;
    CompareWithCompact("one_hot_negative_key", options);
}

Y_UNIT_TEST(EvictionWithBoundedNegativeCache) {
    TOptions options;
    options.Capacity = 64;
    CompareWithCompact("eviction_64_entries", options);
}

Y_UNIT_TEST(StandardAllocatorMapControl) {
    // Negative control for the inline-scalar reproducer: keep the same
    // hash/equality and batching, but put map nodes on the C++ heap.
    // This is a standalone map, not a proposed change to the LRU cache.
    TOptions options;
    options.KeyShape = EKeyShape::Scalar;
    options.KeyBytes = 8;
    auto batches = MakeInput(options);
    TSetup setup(options.KeyShape);
    const auto before = setup.Snapshot();
    {
        TKeyTypeContanerHelper<true, true, false> keyHelper(setup.KeyType);
        std::unordered_map<NUdf::TUnboxedValue, NUdf::TUnboxedValue, TValueHasher, TValueEqual> map(
            1000, keyHelper.GetValueHash(), keyHelper.GetValueEqual());
        map.emplace(MakeString(KeyText(0, options.KeyBytes)), NUdf::TUnboxedValue{});
        for (auto& serialized : batches) {
            TUnboxedValueBatch input(setup.RowType);
            TValuePackerTransport<false> packer(setup.RowType, EValuePackerVersion::V0, NYql::DefaultDatumTestValidationMode);
            packer.UnpackBatch(std::move(serialized), setup.HolderFactory, input);
            std::vector<NUdf::TUnboxedValue> missing;
            input.ForEachRow([&](const NUdf::TUnboxedValue& row) {
                NUdf::TUnboxedValue key = row.GetElement(0);
                if (auto it = map.find(key); it == map.end()) {
                    missing.push_back(std::move(key));
                } else {
                    UNIT_ASSERT(!it->second.HasValue());
                }
            });
            UNIT_ASSERT_VALUES_EQUAL(missing.size(), RowsPerBatch / NewKeyPeriod);
            for (auto& key : missing) {
                map.emplace(std::move(key), NUdf::TUnboxedValue{});
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(map.size(), DistinctKeys);
        const auto retained = setup.Snapshot();
        PrintSnapshot("standard_allocator_map_control", "input_drained", retained, map.size(), options.KeyBytes);
        UNIT_ASSERT_C(retained.Used <= before.Used + 2 * PageBytes,
                      "Input pages remain retained even without MKQL-allocated map nodes or external keys");
    }
    const auto released = setup.Snapshot();
    PrintSnapshot("standard_allocator_map_control", "after_map_destruction", released, 0, options.KeyBytes);
    UNIT_ASSERT_C(released.Used <= before.Used + 2 * PageBytes, "Input pages were not released");
}

Y_UNIT_TEST(UpdateKeepsOriginalStringKey) {
    // Updating an equal key replaces payload/TTL, but does not migrate
    // the stored key to the newly allocated copy. Record this contract
    // so that Update(copy(key)) is not mistaken for page compaction.
    TSetup setup(EKeyShape::Struct);
    const auto now = std::chrono::steady_clock::time_point{};
    TUnboxedKeyValueLruCacheWithTtl cache(8, setup.KeyType);
    auto original = setup.MakeKey(MakeString(KeyText(1, 96)), EKeyShape::Struct);
    auto replacement = setup.MakeKey(MakeString(KeyText(1, 96)), EKeyShape::Struct);
    const auto originalText = original.GetElement(0);
    const auto replacementText = replacement.GetElement(0);
    UNIT_ASSERT(originalText.AsStringRef().Data() != replacementText.AsStringRef().Data());
    cache.Update(NUdf::TUnboxedValue(original), NUdf::TUnboxedValue{}, now + std::chrono::seconds(10));
    UNIT_ASSERT_VALUES_EQUAL(original.RefCount(), 3); // local, LRU list, map
    cache.Update(NUdf::TUnboxedValue(replacement), NUdf::TUnboxedValuePod(ui64(42)), now + std::chrono::seconds(20));
    Cerr << "LRU_KEY_UPDATE old_key_refs=" << original.RefCount()
         << " new_key_refs=" << replacement.RefCount() << Endl;
    UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(original.RefCount(), 3);
    UNIT_ASSERT_VALUES_EQUAL(replacement.RefCount(), 1);
    {
        const auto value = cache.Get(replacement, now + std::chrono::seconds(11));
        UNIT_ASSERT(value);
        UNIT_ASSERT_VALUES_EQUAL(value->Get<ui64>(), 42);
    }
    cache.Prune(now + std::chrono::seconds(21));
    UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 0);
    UNIT_ASSERT_VALUES_EQUAL(original.RefCount(), 1);
}

Y_UNIT_TEST(LazyTtlRetainsExpiredPayloadBehindLiveEntry) {
    // TTL is checked in LRU order, not expiration order. An unexpired
    // front entry can postpone reclamation of an expired entry behind
    // it. This is documented lazy expiry, separate from page retention.
    TSetup setup(EKeyShape::Scalar);
    const auto now = std::chrono::steady_clock::time_point{};
    const auto second = std::chrono::seconds(1);
    const size_t payloadBytes = 1024 * 1024; // off-page block, no fragmentation ambiguity
    TUnboxedKeyValueLruCacheWithTtl cache(8, setup.TypeBuilder.NewDataType(NUdf::EDataSlot::Uint32));
    cache.Update(NUdf::TUnboxedValuePod(ui32(1)), MakeString(TString(payloadBytes, 'p')), now + 10 * second);
    cache.Update(NUdf::TUnboxedValuePod(ui32(2)), NUdf::TUnboxedValue{}, now + 15 * second);
    {
        const auto value = cache.Get(NUdf::TUnboxedValuePod(ui32(1)), now + 9 * second);
        UNIT_ASSERT(value);
        UNIT_ASSERT_VALUES_EQUAL(value->AsStringRef().Size(), payloadBytes);
    } // release the returned payload reference before all measurements
    const auto beforePrune = setup.Snapshot();
    cache.Prune(now + 11 * second);
    UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 2);
    const auto afterPrune = setup.Snapshot();
    PrintSnapshot("lazy_ttl", "expired_payload_after_prune", afterPrune, cache.Size(), sizeof(ui32));
    UNIT_ASSERT_VALUES_EQUAL(afterPrune.Used, beforePrune.Used);
    UNIT_ASSERT(!cache.Get(NUdf::TUnboxedValuePod(ui32(1)), now + 11 * second));
    UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 1);
    const auto afterAccess = setup.Snapshot();
    PrintSnapshot("lazy_ttl", "expired_payload_after_access", afterAccess, cache.Size(), sizeof(ui32));
    UNIT_ASSERT_C(afterPrune.Used >= afterAccess.Used + payloadBytes,
                  "Expired payload was not released after accessing the expired entry");
    cache.Prune(now + 16 * second);
    UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 0);
}

} // Y_UNIT_TEST_SUITE(TUnboxedKeyValueLruCacheMemoryTest)
} // namespace NKikimr::NMiniKQL
