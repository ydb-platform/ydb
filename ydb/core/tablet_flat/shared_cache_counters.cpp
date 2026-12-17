#include "shared_cache_counters.h"

namespace NKikimr::NSharedCache {

TPageCacheCounters::TPageCacheCounters(
    const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters)
    : Counters(counters)
    // page counters:
    , MemLimitBytes(counters->GetCounter("MemLimitBytes"))
    , ConfigLimitBytes(counters->GetCounter("ConfigLimitBytes"))
    , ActivePages(counters->GetCounter("ActivePages"))
    , ActiveBytes(counters->GetCounter("ActiveBytes"))
    , ActiveLimitBytes(counters->GetCounter("ActiveLimitBytes"))
    , PassivePages(counters->GetCounter("PassivePages"))
    , PassiveBytes(counters->GetCounter("PassiveBytes"))
    , RequestedPages(counters->GetCounter("RequestedPages", true))
    , RequestedBytes(counters->GetCounter("RequestedBytes", true))
    , CacheHitPages(counters->GetCounter("CacheHitPages", true))
    , CacheHitBytes(counters->GetCounter("CacheHitBytes", true))
    , CacheMissPages(counters->GetCounter("CacheMissPages", true))
    , CacheMissBytes(counters->GetCounter("CacheMissBytes", true))
    , CacheMissInMemoryPages(counters->GetCounter("CacheMissInMemoryPages", true))
    , CacheMissInMemoryBytes(counters->GetCounter("CacheMissInMemoryBytes", true))
    , LoadInFlyPages(counters->GetCounter("LoadInFlyPages"))
    , LoadInFlyBytes(counters->GetCounter("LoadInFlyBytes"))
    , TargetInMemoryBytes(counters->GetCounter("TargetInMemoryBytes"))
    , ActiveInMemoryBytes(counters->GetCounter("ActiveInMemoryBytes"))
    , EvictedPages(counters->GetCounter("EvictedPages", true))
    , EvictedBytes(counters->GetCounter("EvictedBytes", true)) {}

TSharedPageCacheCounters::TSharedPageCacheCounters(
    const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters)
    : TPageCacheCounters(counters)
    , S3FIFOEvictOps(counters->GetCounter("S3FIFOEvictOps", true))
    // page collection counters:
    , PageCollections(counters->GetCounter("PageCollections"))
    , Owners(counters->GetCounter("Owners"))
    , PageCollectionOwners(counters->GetCounter("PageCollectionOwners"))
    , MetadataBytes(counters->GetCounter("MetadataBytes"))
    , UsedBytes(counters->GetCounter("UsedBytes"))
    , CollectionMetadataBytes(counters->GetCounter("CollectionMetadataBytes"))
    , DetachedCollectionMetadataBytes(counters->GetCounter("DetachedCollectionMetadataBytes"))
    , DetachedPageCollections(counters->GetCounter("DetachedPageCollections"))
    // request counters:
    , PendingRequests(counters->GetCounter("PendingRequests"))
    , SucceedRequests(counters->GetCounter("SucceedRequests", true))
    , FailedRequests(counters->GetCounter("FailedRequests", true)) {}

} // namespace NKikimr::NSharedCache
