#pragma once

#include "kqp_cache.h"
#include "types.h"

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <limits>

namespace NKikimr::NKqp {

struct TPeepholeCacheEntry {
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
    TKqpPeepholeCache(size_t maxBytes, const ::NMonitoring::TDynamicCounterPtr& counters)
        : TBase(maxBytes ? maxBytes : std::numeric_limits<size_t>::max(), TDuration::Zero())
        , MaxBytes(maxBytes)
        , Hits(counters->GetCounter("Hits", true))
        , Misses(counters->GetCounter("Misses", true))
        , Bytes(counters->GetCounter("Bytes"))
        , Entries(counters->GetCounter("Entries"))
        , Evictions(counters->GetCounter("Evictions", true))
        , RejectedTooLarge(counters->GetCounter("RejectedTooLarge", true))
    {}

    using TBase::Clear;

    TPeepholeResultPtr Find(const TPeepholeKey& key) override {
        auto result = TBase::Find(key, true).Result;
        (result ? Hits : Misses)->Inc();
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
            const size_t bytes = result->ByteSize();
            if (MaxBytes && bytes > MaxBytes) {
                RejectedTooLarge->Inc();
                continue;
            }
            Evictions->Add(Insert(key, {std::move(result), bytes}));
        }
        // Only the compile service publishes or clears; optimizer lookups only change LRU order.
        *Bytes = TotalWeight();
        *Entries = Size();
    }

private:
    // This cache has no TTL or access timestamps.
    static TInstant Now() { return TInstant::Zero(); }
    void OnDropped(const TEvicted&) {}
    void OnCleared() {
        *Bytes = 0;
        *Entries = 0;
    }

    const size_t MaxBytes;
    using TCounterPtr = ::NMonitoring::TDynamicCounters::TCounterPtr;
    const TCounterPtr Hits;
    const TCounterPtr Misses;
    const TCounterPtr Bytes;
    const TCounterPtr Entries;
    const TCounterPtr Evictions;
    const TCounterPtr RejectedTooLarge;
};

} // namespace NKikimr::NKqp
