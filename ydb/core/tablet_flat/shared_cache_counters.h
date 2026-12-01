#pragma once

#include "defs.h"
#include <ydb/core/protos/shared_cache.pb.h>

namespace NKikimr::NSharedCache {

struct TPageCacheCounters {
    using TCounterPtr = ::NMonitoring::TDynamicCounters::TCounterPtr;

    const TIntrusivePtr<::NMonitoring::TDynamicCounters> Counters;

    // page counters:
    const TCounterPtr MemLimitBytes;
    const TCounterPtr ConfigLimitBytes;
    const TCounterPtr ActivePages;
    const TCounterPtr ActiveBytes;
    const TCounterPtr ActiveLimitBytes;
    const TCounterPtr PassivePages;
    const TCounterPtr PassiveBytes;
    const TCounterPtr RequestedPages;
    const TCounterPtr RequestedBytes;
    const TCounterPtr CacheHitPages;
    const TCounterPtr CacheHitBytes;
    const TCounterPtr CacheMissPages;
    const TCounterPtr CacheMissBytes;
    const TCounterPtr CacheMissInMemoryPages;
    const TCounterPtr CacheMissInMemoryBytes;
    const TCounterPtr LoadInFlyPages;
    const TCounterPtr LoadInFlyBytes;
    const TCounterPtr TargetInMemoryBytes;
    const TCounterPtr ActiveInMemoryBytes;
    const TCounterPtr EvictedPages;
    const TCounterPtr EvictedBytes;

protected:
    explicit TPageCacheCounters(const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters);
};

struct TSharedPageCacheCounters final : public TAtomicRefCount<TSharedPageCacheCounters>,
                                        public TPageCacheCounters {
    using TReplacementPolicy = NKikimrSharedCache::TReplacementPolicy;

    const TCounterPtr S3FIFOEvictOps;

    // page collection counters:
    const TCounterPtr PageCollections;
    const TCounterPtr Owners;
    const TCounterPtr PageCollectionOwners;

    // request counters:
    const TCounterPtr PendingRequests;
    const TCounterPtr SucceedRequests;
    const TCounterPtr FailedRequests;

    explicit TSharedPageCacheCounters(const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters);
};

} // namespace NKikimr::NSharedCache
