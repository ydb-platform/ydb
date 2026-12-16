#include "kqp_fdw_plan_cache.h"

#include <ydb/core/base/appdata.h>

#include <util/generic/algorithm.h>

#include <algorithm>

namespace NKikimr::NKqp {

size_t TFdwPlanCache::Insert(TFdwPlanPtr plan) {
    const auto now = TAppData::TimeProvider->Now();
    TGuard<TAdaptiveLock> guard(Lock);
    if (const auto it = Entries.find(plan->Key); it != Entries.end()) {
        EraseLocked(it);
    }
    Lru.push_front(plan->Key);
    ByteSize += plan->ByteSize();
    Entries.emplace(plan->Key, TEntry{std::move(plan), now + Ttl, Lru.begin()});
    size_t evicted = 0;
    while (Entries.size() > MaxEntries) {
        EraseLocked(Entries.find(Lru.back()));
        ++evicted;
    }
    return evicted;
}

TFdwPlanFuture TFdwPlanCache::FindOrStartBuild(const TFdwGenericPlanKey& key, const TVector<TFdwTableSize>& sizes, TFdwPlanBuild& build) {
    // A restarted compilation can reach lookup again with different optimizer inputs.
    build.Finish({});
    const auto compatible = [&](const TVector<TFdwTableSize>& other) {
        return std::ranges::equal(sizes, other, &TFdwTableSize::Fits);
    };
    const auto now = TAppData::TimeProvider->Now();
    TGuard<TAdaptiveLock> guard(Lock);
    if (const auto it = Entries.find(key); it != Entries.end() && compatible(it->second.Plan->Sizes)) {
        it->second.ExpiredAt = now + Ttl;
        Lru.splice(Lru.begin(), Lru, it->second.Position);
        return NThreading::MakeFuture(it->second.Plan);
    }

    auto& builds = PendingBuilds[key];
    for (const auto& pending : builds) {
        if (compatible(pending->Sizes)) {
            return pending->Result.GetFuture();
        }
    }
    auto pending = std::make_shared<TPendingBuild>(TPendingBuild{sizes, NThreading::NewPromise<TFdwPlanPtr>()});
    build.OnFinish = [cache = TFdwPlanCachePtr(this), key, pending](TFdwPlanPtr plan) {
        {
            TGuard<TAdaptiveLock> guard(cache->Lock);
            auto it = cache->PendingBuilds.find(key);
            Erase(it->second, pending);
            if (it->second.empty()) {
                cache->PendingBuilds.erase(it);
            }
        }
        // Subscribers can enter the compiler again. Notify them outside the cache lock.
        pending->Result.SetValue(std::move(plan));
    };
    builds.push_back(std::move(pending));
    return {}; // This request owns the build.
}

void TFdwPlanCache::EraseIfCurrent(const TFdwGenericPlan& candidate) {
    TGuard<TAdaptiveLock> guard(Lock);
    if (const auto it = Entries.find(candidate.Key); it != Entries.end() && it->second.Plan.get() == &candidate) {
        EraseLocked(it);
    }
}

size_t TFdwPlanCache::EraseExpired() {
    const auto now = TAppData::TimeProvider->Now();
    TGuard<TAdaptiveLock> guard(Lock);
    size_t erased = 0;
    // A lookup refreshes the expiry and moves the entry to the front, so the back expires first.
    while (!Lru.empty()) {
        const auto it = Entries.find(Lru.back());
        if (it->second.ExpiredAt > now) {
            break;
        }
        EraseLocked(it);
        ++erased;
    }
    return erased;
}

void TFdwPlanCache::Clear() {
    TGuard<TAdaptiveLock> guard(Lock);
    Entries.clear();
    Lru.clear();
    ByteSize = 0;
}

size_t TFdwPlanCache::Size() const {
    TGuard<TAdaptiveLock> guard(Lock);
    return Entries.size();
}

ui64 TFdwPlanCache::Bytes() const {
    TGuard<TAdaptiveLock> guard(Lock);
    return ByteSize;
}

void TFdwPlanCache::EraseLocked(THashMap<TFdwGenericPlanKey, TEntry>::iterator it) {
    ByteSize -= it->second.Plan->ByteSize();
    Lru.erase(it->second.Position);
    Entries.erase(it);
}

} // namespace NKikimr::NKqp
