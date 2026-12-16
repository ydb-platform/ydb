#pragma once

#include <ydb/core/kqp/common/simple/fdw_plan.h>

#include <library/cpp/threading/future/future.h>

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/system/spinlock.h>

#include <functional>
#include <list>

namespace NKikimr::NKqp {

// A generic plan under construction: the waiters of TFdwPlanCache::FindOrStartBuild get the plan, or
// nothing when the compilation ends without one.
class TFdwPlanBuild {
public:
    ~TFdwPlanBuild() {
        Finish({});
    }

    void Finish(TFdwPlanPtr plan) {
        if (auto notify = std::exchange(OnFinish, {})) {
            notify(std::move(plan));
        }
    }

    std::function<void(TFdwPlanPtr)> OnFinish;
};

// Generic plans of queries over bound tables, one per key, apart from the compiled query cache. The
// compile service owns it; compile actors look plans up and wait for builds of compatible plans.
// Thread-safe. Entries leave by LRU order, TTL and Clear(), as the compiled queries do.
class TFdwPlanCache: public TThrRefBase {
public:
    TFdwPlanCache(size_t maxEntries, TDuration ttl)
        : MaxEntries(maxEntries)
        , Ttl(ttl)
    {}

    // Stores the plan, replacing an older plan with the same key. Returns the number of evicted plans.
    size_t Insert(TFdwPlanPtr plan);

    // The stored plan when its sizes fit, or the future of a compatible build in progress. An empty
    // future makes the caller the owner of a new build, which `build` finishes for the waiters.
    TFdwPlanFuture FindOrStartBuild(const TFdwGenericPlanKey& key, const TVector<TFdwTableSize>& sizes, TFdwPlanBuild& build);

    // Removes the candidate unless another compilation has already replaced it.
    void EraseIfCurrent(const TFdwGenericPlan& candidate);

    size_t EraseExpired();
    void Clear();

    size_t Size() const;
    ui64 Bytes() const;

private:
    struct TEntry {
        TFdwPlanPtr Plan;
        TInstant ExpiredAt;
        std::list<TFdwGenericPlanKey>::iterator Position; // in Lru, most recent first
    };
    struct TPendingBuild {
        TVector<TFdwTableSize> Sizes;
        NThreading::TPromise<TFdwPlanPtr> Result;
    };

    void EraseLocked(THashMap<TFdwGenericPlanKey, TEntry>::iterator it);

    const size_t MaxEntries;
    const TDuration Ttl;
    mutable TAdaptiveLock Lock;
    THashMap<TFdwGenericPlanKey, TEntry> Entries;
    std::list<TFdwGenericPlanKey> Lru;
    ui64 ByteSize = 0;
    THashMap<TFdwGenericPlanKey, TVector<std::shared_ptr<TPendingBuild>>> PendingBuilds;
};

using TFdwPlanCachePtr = TIntrusivePtr<TFdwPlanCache>;

} // namespace NKikimr::NKqp
