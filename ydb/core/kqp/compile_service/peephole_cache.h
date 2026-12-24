#pragma once

#include <ydb/core/kqp/common/compile_cache/kqp_cache.h>
#include <ydb/core/kqp/common/compile_cache/types.h>
#include <ydb/core/kqp/counters/kqp_counters.h>

namespace NKikimr::NKqp {

struct TPeepholeCacheEntry {
    // Estimated storage for the index node, LRU links and shared_ptr control block.
    static constexpr size_t EstimatedOverhead = 96;

    TPeepholeResultPtr Result;
    size_t Bytes = 0;

    struct TSizeProvider {
        size_t operator()(const TPeepholeCacheEntry& entry) const { return entry.Bytes; }
    };
};

class TKqpPeepholeCache final
    : public IPeepholeLookup
    , private TKqpCache<TKqpPeepholeCache, TPeepholeKey, TPeepholeCacheEntry, TPeepholeCacheEntry::TSizeProvider>
{
    using TBase = TKqpCache<TKqpPeepholeCache, TPeepholeKey, TPeepholeCacheEntry, TPeepholeCacheEntry::TSizeProvider>;
    friend TBase;

public:
    TKqpPeepholeCache(size_t maxBytes, const TKqpCounters::TPeepholeCacheCounters& counters)
        : TBase(maxBytes, TDuration::Zero())
        , MaxBytes(maxBytes)
        , Counters(counters)
    {}

    using TBase::Clear;

    TPeepholeResultPtr Find(const TPeepholeKey& key) override {
        auto result = TBase::Find(key, true).Result;
        (result ? Counters.Hits : Counters.Misses)->Inc();
        return result;
    }

    void Publish(TPeepholeResults&& results) {
        if (results.empty()) {
            return;
        }
        for (auto& [key, result] : results) {
            if (!result) {
                continue;
            }
            constexpr size_t overhead = TPeepholeCacheEntry::EstimatedOverhead;
            const ui64 bodyBytes = result->ByteSize();
            if (MaxBytes < overhead || key.size() > MaxBytes - overhead
                || bodyBytes > MaxBytes - overhead - key.size()) {
                Counters.RejectedTooLarge->Inc();
                continue;
            }
            const size_t bytes = overhead + key.size() + static_cast<size_t>(bodyBytes);
            // TODO(anely-d): Measure whether one-off fragments evict frequently reused ones
            // before introducing a probationary LRU segment.
            Counters.Evictions->Add(Insert(key, {std::move(result), bytes}));
        }
        // Only the compile service publishes or clears; optimizer lookups only change LRU order.
        *Counters.Bytes = TotalWeight();
        *Counters.Entries = Size();
    }

private:
    // This cache has no TTL or access timestamps.
    static TInstant Now() { return TInstant::Zero(); }
    void OnDropped(const TEvicted&) {}
    void OnCleared() {
        *Counters.Bytes = 0;
        *Counters.Entries = 0;
    }

    const size_t MaxBytes;
    const TKqpCounters::TPeepholeCacheCounters Counters;
};

} // namespace NKikimr::NKqp
