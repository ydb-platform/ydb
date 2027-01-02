#include "cache_accounting.h"
#include "flat_bio_actor.h"
#include "flat_bio_events.h"
#include "flat_page_blobs.h"
#include "flat_sausage_packet.h"
#include "shared_cache_btree_walk.h"
#include "shared_cache_events.h"
#include "shared_sausagecache_state.h"
#include "shared_cache_pages.h"
#include "shared_cache_tiered.h"
#include "shared_cache_counters.h"
#include "shared_page.h"
#include "shared_sausagecache.h"
#include "util_fmt_abort.h"
#include <util/stream/format.h>
#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/cms/console/configs_dispatcher.h>
#include <ydb/core/protos/bootstrap.pb.h>
#include <ydb/core/util/page_map.h>
#include <ydb/core/base/blobstorage.h>
#include <ydb/library/actors/core/hfunc.h>
#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <util/generic/algorithm.h>
#include <util/generic/set.h>
#include <util/generic/scope.h>

#include <typeinfo>

namespace NKikimr::NSharedCache {

TRequest::~TRequest() {
    ReleaseCollection();
}

void TRequest::ReleaseCollection() {
    if (CollectionOwner) {
        CollectionOwner->RemoveRequest(*this);
    }
}

void TRequest::RetireQueuedWalk() {
    Y_ENSURE(DataCollectionId);
    ReleaseCollection();
    PageCollection.Reset();
    MarkResponded();
}

TCollection::~TCollection() {
    while (!Requests.Empty()) {
        Requests.Front()->ReleaseCollection();
    }
}

void TCollection::AddRequest(TRequest& request) {
    Y_ENSURE(!request.CollectionOwner && request.PageCollection);
    request.CollectionOwner = this;
    Requests.PushBack(&request);
}

void TCollection::RemoveRequest(TRequest& request) {
    Y_ENSURE(request.CollectionOwner == this);
    request.CollectionOwner = nullptr;
    request.TIntrusiveListItem<TRequest, TCollectionRequestTag>::Unlink();
}

TSharedCacheConfig ResolveSharedCacheConfig(const NKikimrConfig::TAppConfig& config, const TAppData* fallback) {
    TSharedCacheConfig result;
    if (config.HasBootstrapConfig() && config.GetBootstrapConfig().HasSharedCacheConfig()) {
        result.MergeFrom(config.GetBootstrapConfig().GetSharedCacheConfig());
    } else if (fallback && fallback->BootstrapConfig.HasSharedCacheConfig()) {
        result.MergeFrom(fallback->BootstrapConfig.GetSharedCacheConfig());
    }
    if (config.HasSharedCacheConfig()) {
        result.MergeFrom(config.GetSharedCacheConfig());
    } else if (fallback) {
        result.MergeFrom(fallback->SharedCacheConfig);
    }
    return result;
}

using namespace NTabletFlatExecutor;
using TPageLocation = NTable::NPage::TPageLocation;

::NFormatPrivate::THumanReadableSize HumanReadableBytes(ui64 bytes) {
    return HumanReadableSize(bytes, SF_BYTES);
}

struct TPageTraits {
    struct TPageKey {
        TLogoBlobID LogoBlobID;
        TPageOffset Offset;
    };

    static ui64 GetSize(const TPage* page) {
        return sizeof(TPage) + page->Size;
    }

    static TPageKey GetKey(const TPage* page) {
        return {page->Collection->Id, page->Offset};
    }

    static size_t GetHash(const TPageKey& key) {
        return MultiHash(key.LogoBlobID.Hash(), static_cast<size_t>(key.Offset));
    }

    static TString ToString(const TPageKey& key) {
        return TStringBuilder() << "LogoBlobID: " << key.LogoBlobID.ToString() << " Offset: " << key.Offset;
    }

    static TString GetKeyToString(const TPage* page) {
        return ToString(GetKey(page));
    }

    static ES3FIFOPageLocation GetLocation(const TPage* page) {
        return page->Location;
    }

    static void SetLocation(TPage* page, ES3FIFOPageLocation location) {
        page->Location = location;
    }

    static ui32 GetFrequency(const TPage* page) {
        return page->GetFrequency();
    }

    static void SetFrequency(TPage* page, ui32 frequency) {
        page->SetFrequency(frequency);
    }

    static ui32 GetTier(TPage* page) {
        return static_cast<ui32>(page->CacheMode);
    }
};

enum class EBlockIOFetchTypeCookie {
    NoQueue = 1,
    AsyncQueue = 2,
    ScanQueue = 3,
    TryKeepInMemoryPreload = 4,
};

struct TRequestQueue {
    explicit TRequestQueue(EBlockIOFetchTypeCookie cookie)
        : Cookie(cookie)
    {}

    EBlockIOFetchTypeCookie Cookie;

    TMap<TActorId, TDeque<TIntrusivePtr<TRequest>>> Requests;

    ui64 Limit = 0;
    ui64 InFly = 0;

    TActorId NextToRequest;
};

namespace {

static bool DoTraceLog() {
    if (NLog::TSettings *settings = TlsActivationContext->LoggerSettings())
        return settings->Satisfies(NLog::PRI_TRACE, NKikimrServices::TABLET_SAUSAGECACHE);
    else
        return false;
}

class TSharedPageCache : public TActorBootstrapped<TSharedPageCache>, private ICacheBTreeWalkHost {
    using ELnLev = NUtil::ELnLev;

    TActorId Owner;
    TIntrusivePtr<NMemory::IMemoryConsumer> MemoryConsumer;
    NSharedCache::TSharedCachePages* SharedCachePages;
    TSharedCacheConfig Config;
    TSharedPageCacheCounters Counters;

    THashMap<TLogoBlobID, TCollection> Collections;
    TCacheBTreeWalkController Walks{ *this };

    struct TFetchInfo {
        TLogoBlobID DataCollectionId; // Set for B-tree walk fetches
        TIntrusivePtr<TPage> GlobsPage;
    };

    // BIO owns its descriptor; this map tracks collection expiry and walk completion
    THashMap<TActorId, TFetchInfo> Fetches;
    TPendingInMemoryPages PendingInMemoryPages;
    THashMap<TActorId, THashMap<TCollection*, TIntrusiveList<TRequest>>> Owners;
    TRequestQueue AsyncRequests{EBlockIOFetchTypeCookie::AsyncQueue};
    TRequestQueue ScanRequests{EBlockIOFetchTypeCookie::ScanQueue};

    TTieredCache<TPage, TPageTraits> Cache;

    ui64 StatBioReqs = 0;
    ui64 StatActiveBytes = 0;
    ui64 StatPassiveBytes = 0;
    ui64 StatLoadInFlyBytes = 0;
    ui64 StatLoadInFlyPages = 0;
    ui64 StatMetadataBytes = 0;

    ui64 MemLimitBytes = 0;
    ui64 TargetInMemoryBytes = 0;
    ui64 AliveInMemoryBytes = 0; // Bytes of pages marked in-memory (Active + Passive + InFly)
    ui64 ActiveInMemoryBytes = 0;
    ui64 InFlyInMemoryBytes = 0;
    bool WalkContinuationScheduled = false;

    TCollection* FindWalkCollection(const TLogoBlobID& id) override {
        return Collections.FindPtr(id);
    }

    TPendingInMemoryPages& PendingWalkPages() override {
        return PendingInMemoryPages;
    }

    void ScheduleWalkContinuation() override {
        if (!std::exchange(WalkContinuationScheduled, true)) {
            Send(SelfId(), new TKikimrEvents::TEvWakeup(static_cast<ui64>(EWakeupTag::ContinueBTreeWalk)));
        }
    }

    TSharedCachePages* WalkCachePages() override {
        return SharedCachePages;
    }

    void FetchWalkIndexLevel(
        TCollection& collection, TVector<TPageLocation>&& locations, const TLogoBlobID& walkCollectionId) override {
        Y_DEBUG_ABORT_UNLESS(collection.GetCacheMode() == ECacheMode::Regular);
        FetchIndexLevelInQueue(collection, std::move(locations), walkCollectionId);
    }

    void SendWalkStickyPages(
        TCollection& collection, const TActorId& owner, const TVector<TPageLocation>& locations) override {
        SendStickyCollectionPages(collection, owner, locations);
    }

    void CancelQueuedWalkRequestsAndPump(const TLogoBlobID& walkCollectionId) override {
        CancelQueuedWalkRequests(walkCollectionId);
        RequestFromQueue(AsyncRequests);
        RequestFromQueue(ScanRequests);
    }

    // A large decrease of the total limit or either tier allocation continues after other events run.
    bool LimitDecreaseScheduled = false;
    // Regular-tier size requested by the latest allocation update, consumed by DoGC.
    ui64 PendingRegularBytesToKeep = Max<ui64>();

    ui64 GetLimitCeiling() const {
        return Config.HasMemoryLimit() ? Config.GetMemoryLimit() : std::numeric_limits<ui64>::max();
    }

    ui64 GetTargetCacheLimitBytes() const {
        return Min(MemLimitBytes, GetLimitCeiling());
    }

    ui64 GetInMemoryLimitBytes() {
        ui64 remainInFlyLimit = Config.GetInMemoryInFlyLimit() > InFlyInMemoryBytes ? Config.GetInMemoryInFlyLimit() - InFlyInMemoryBytes : 0;
        return Min(AliveInMemoryBytes + remainInFlyLimit, TargetInMemoryBytes);
    }

    static void SanitizeInMemoryRatio(TSharedCacheConfig& config, double fallbackRatio, const TActorContext& ctx) {
        const double ratio = config.GetTryKeepInMemoryMaxRatio();
        if (!(ratio >= 0.0 && ratio <= 1.0)) {
            LOG_ERROR_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE,
                "Invalid TryKeepInMemoryMaxRatio: " << ratio << ", using " << fallbackRatio);
            config.SetTryKeepInMemoryMaxRatio(fallbackRatio);
        }
    }

    ui64 GetMaxInMemoryBytes(ui64 cacheLimit) const {
        const double ratio = Config.GetTryKeepInMemoryMaxRatio();
        // Avoid converting the unlimited ui64 value through double when no cap is configured.
        return ratio == 1.0 ? cacheLimit : static_cast<ui64>(cacheLimit * ratio);
    }

    // Reloading into a full tier would evict another page, and the two would trade places forever.
    bool InMemoryTierHasRoomFor(ui64 pageSize) const {
        const ui32 tier = static_cast<ui32>(NTable::NPage::ECacheMode::TryKeepInMemory);
        return Cache.GetTierSize(tier) + pageSize <= Cache.GetTierLimit(tier);
    }

    ui64 InMemoryTierRoomBytes() const {
        const ui32 tier = static_cast<ui32>(ECacheMode::TryKeepInMemory);
        // Resident pages may be evicted in steps. Admit preloads against the final cap immediately.
        const ui64 limit = Min(Cache.GetTierLimit(tier), GetMaxInMemoryBytes(GetTargetCacheLimitBytes()));
        const ui64 size = Cache.GetTierSize(tier);
        return limit > size ? limit - size : 0;
    }

    ui64 GetInMemoryPreloadRoomBytes() const {
        // Reserve room for preloads already in flight, or their arrivals would evict each other.
        const ui64 room = Min(Config.GetInMemoryInFlyLimit(), InMemoryTierRoomBytes());
        return room - Min(room, InFlyInMemoryBytes);
    }

    // An evicted page may be reloaded only when its tier can take it, whatever the call site.
    bool CanReloadEvictedPage(const TPage* page) const {
        if (page->Type == EPage::Globs
            && page->Collection
            && GetGlobsMetadata(*page->Collection, page->Offset))
        {
            return false;
        }
        return page->CacheMode != ECacheMode::TryKeepInMemory
            || InMemoryTierHasRoomFor(TPageTraits::GetSize(page));
    }

    ui64 NextLimit(ui64 current, ui64 target) const {
        if (current <= target) {
            return target;
        }
        if (LimitDecreaseScheduled) {
            return current;
        }
        const ui64 step = Config.GetMaxLimitDecreaseStepBytes();
        return step && current - target > step ? current - step : target;
    }

    ui64 GrowInMemoryAllocation(ui64 cacheLimit, ui64 target, ui64 bytesMovingToInMemory) {
        const ui32 regularTier = static_cast<ui32>(ECacheMode::Regular);
        const ui64 regularSize = Cache.GetTierSize(regularTier);
        Y_DEBUG_ABORT_UNLESS(bytesMovingToInMemory <= regularSize);
        const ui64 remainingRegular = regularSize - bytesMovingToInMemory;
        const ui64 occupiedRegular = Min(remainingRegular, Cache.GetTierLimit(regularTier));

        // Free slots and resident pages being promoted are available immediately.
        // Displace at most one step of occupied regular capacity.
        const ui64 regularLimit = NextLimit(occupiedRegular, cacheLimit - target);

        // A simultaneous total-limit decrease is handled by GC's active-page reservation.
        const ui64 oldTotal = Cache.GetLimit();
        const ui64 totalDecrease = oldTotal > cacheLimit ? oldTotal - cacheLimit : 0;
        const ui64 regularBudget = regularLimit + totalDecrease;
        if (occupiedRegular > regularBudget) {
            const ui64 bytesTransferred = occupiedRegular - regularBudget;
            PendingRegularBytesToKeep = remainingRegular - bytesTransferred;
        }
        return cacheLimit - regularLimit;
    }

    void ActualizeCacheSizeLimit(ui64 regularBytesMovingToInMemory = 0) {
        Counters.ConfigLimitBytes->Set(Config.HasMemoryLimit() ? Config.GetMemoryLimit() : 0);

        const ui64 targetLimit = GetTargetCacheLimitBytes();
        const ui64 newLimit = NextLimit(Cache.GetLimit(), targetLimit);
        const ui64 demand = Min(newLimit, GetInMemoryLimitBytes());
        const ui64 ratioCap = GetMaxInMemoryBytes(newLimit);
        const ui64 currentAllocation = Cache.GetTierLimit(static_cast<ui32>(ECacheMode::TryKeepInMemory));

        PendingRegularBytesToKeep = Max<ui64>();
        ui64 allocation = Min(demand, NextLimit(currentAllocation, ratioCap));
        if (allocation > currentAllocation) {
            allocation = GrowInMemoryAllocation(newLimit, allocation, regularBytesMovingToInMemory);
        }
        Cache.UpdateLimit(newLimit, allocation);
        Counters.ActiveLimitBytes->Set(newLimit);

        if (!LimitDecreaseScheduled && (newLimit > targetLimit || allocation != Min(demand, ratioCap))) {
            LimitDecreaseScheduled = true;
            Send(SelfId(), new TKikimrEvents::TEvWakeup(static_cast<ui64>(EWakeupTag::DoLimitDecrease)));
        }
    }

    bool CanEvictRegularForPreload(ui64 usageLimit, ui64 configActiveReservedBytes) const {
        // Plan preload eviction with all live metadata charged. Ordinary collection expiry
        // may release descriptors and make a later preload possible.
        const ui64 retainedBytes =
            Max(configActiveReservedBytes, ActiveInMemoryBytes + StatMetadataBytes);
        if (!Cache.GetTierSize(static_cast<ui32>(ECacheMode::Regular))
            || usageLimit < retainedBytes)
        {
            return false;
        }
        const ui64 roomAboveReservation = usageLimit - retainedBytes;
        return StatPassiveBytes <= roomAboveReservation
            && StatLoadInFlyBytes <= roomAboveReservation - StatPassiveBytes;
    }

    void DoGC() {
        const ui64 cacheLimit = Cache.GetLimit();
        const ui64 inMemoryBytesBeforeEviction = ActiveInMemoryBytes;
        // Trim to the current step of the ratio cap. Total pressure uses the active reservation below.
        if (Config.GetTryKeepInMemoryMaxRatio() < 1.0
            && ActiveInMemoryBytes > GetMaxInMemoryBytes(cacheLimit))
        {
            Evict(Cache.EnsureTierLimit(static_cast<ui32>(ECacheMode::TryKeepInMemory)));
        }
        const ui64 evictedInMemoryBytes = inMemoryBytesBeforeEviction - ActiveInMemoryBytes;

        // maybe we already have enough useless pages
        // update StatActiveBytes + StatPassiveBytes
        ProcessGCList();
        EvictCachePages(0, evictedInMemoryBytes);
    }

    void EvictCachePages(ui64 preloadHeadroom, ui64 evictedInMemoryBytes = 0) {
        const ui64 cacheLimit = Cache.GetLimit();
        ui64 evictedBytes = evictedInMemoryBytes;
        // TODO: get rid of active pages reservation
        const ui64 configActiveReservedBytes = NMemory::GetActivePagesReservationBytes(
            cacheLimit, Config.GetActivePagesReservationPercent());

        THashSet<TCollection*> recheck;
        // EvictNext selects regular pages first. Metadata occupies part of the active reservation.
        const ui32 regularTier = static_cast<ui32>(ECacheMode::Regular);
        const ui64 regularBytesToKeep =
            preloadHeadroom ? Max<ui64>() : std::exchange(PendingRegularBytesToKeep, Max<ui64>());
        const ui64 preloadUsageLimit = cacheLimit - Min(cacheLimit, preloadHeadroom);
        while (true) {
            const ui64 usage = GetStatAllBytes();
            const bool overLimit = !preloadHeadroom
                && usage > cacheLimit
                && StatActiveBytes + StatMetadataBytes > configActiveReservedBytes;
            const bool preloadNeedsRoom = preloadHeadroom
                && usage > preloadUsageLimit
                && CanEvictRegularForPreload(preloadUsageLimit, configActiveReservedBytes);
            if (Cache.GetTierSize(regularTier) <= regularBytesToKeep
                && !overLimit
                && !preloadNeedsRoom)
            {
                break;
            }
            if (TPage* evictedPage = Cache.EvictNext()) {
                auto pageSize = TPageTraits::GetSize(evictedPage);
                evictedBytes += pageSize;
                if (evictedPage->CacheMode == ECacheMode::TryKeepInMemory) {
                    evictedInMemoryBytes += pageSize;
                }
                auto* collection = evictedPage->Collection;
                EvictNow(evictedPage, recheck);
                if (collection->Owners.empty() && recheck.erase(collection)) {
                    TryDropExpiredCollection(*collection);
                }
            } else {
                break;
            }
        }
        if (recheck) {
            CheckExpiredCollections(std::move(recheck));
        }

        Counters.S3FIFOEvictOps->Set(Cache.GetEvictOpsCounter());

        LOG_TRACE_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "GC has finished with"
            << " Limit: " << HumanReadableBytes(Cache.GetLimit())
            << " TargetLimit: " << HumanReadableBytes(GetTargetCacheLimitBytes())
            << " Active: " << HumanReadableBytes(StatActiveBytes)
            << " Passive: " << HumanReadableBytes(StatPassiveBytes)
            << " LoadInFly: " << HumanReadableBytes(StatLoadInFlyBytes)
            << " Metadata: " << HumanReadableBytes(StatMetadataBytes)
            << " EvictedBytes: " << HumanReadableBytes(evictedBytes)
            << " EvictedInMemoryBytes: " << HumanReadableBytes(evictedInMemoryBytes)
        );
    }

    void Handle(NMemory::TEvConsumerRegistered::TPtr &ev, const TActorContext& ctx) {
        LOG_NOTICE_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Register memory consumer");

        auto *msg = ev->Get();
        MemoryConsumer = std::move(msg->Consumer);
    }

    void Handle(NMemory::TEvConsumerLimit::TPtr &ev, const TActorContext& ctx) {
        auto *msg = ev->Get();

        LOG_INFO_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Limit memory consumer"
            << " with " << HumanReadableBytes(msg->LimitBytes));

        MemLimitBytes = msg->LimitBytes;
        Counters.MemLimitBytes->Set(MemLimitBytes);

        ActualizeCacheSizeLimit();
    }

    void Registered(TActorSystem* sys, const TActorId& owner) override {
        NActors::TActorBootstrapped<TSharedPageCache>::Registered(sys, owner);
        Owner = owner;

        SharedCachePages = sys->AppData<TAppData>()->SharedCachePages.Get();
    }

    void TakePoison(const TActorContext& ctx) {
        LOG_NOTICE_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Poison"
            << " cache serviced " << StatBioReqs << " reqs"
            << " hit {" << Counters.CacheHitPages->Val() << " " << Counters.CacheHitBytes->Val() << "b}"
            << " miss {" << Counters.CacheMissPages->Val() << " " << Counters.CacheMissBytes->Val() << "b}"
            << " in-memory miss {" << Counters.CacheMissInMemoryPages->Val() << " " << Counters.CacheMissInMemoryBytes->Val() << "b}");

        if (auto owner = std::exchange(Owner, { }))
            Send(owner, new TEvents::TEvGone);

        PassAway();
    }

    void UpdateCollectionStats(const TCollection& collection, bool add) {
        const i64 delta = add ? 1 : -1;
        const i64 bytes = collection.PageCollection ? collection.PageCollection->GetMetadataMemoryUsage() : 0;
        Counters.PageCollections->Add(delta);
        Counters.CollectionMetadataBytes->Add(delta * bytes);
        if (collection.Owners.empty()) {
            Counters.DetachedPageCollections->Add(delta);
            Counters.DetachedCollectionMetadataBytes->Add(delta * bytes);
        }
    }

    static const NTable::NPage::TExtBlobs* GetGlobsDescriptor(const TCollection& collection) {
        using TExtBlobs = NTable::NPage::TExtBlobs;
        const auto* blobs = dynamic_cast<const TExtBlobs*>(collection.PageCollection.Get());
        return blobs && blobs->Origin ? blobs : nullptr;
    }

    const NTable::NPage::TExtBlobs* FindGlobsMetadata(const TCollection& source) const {
        if (source.Id.Cookie() == TLogoBlobID::MaxCookie) {
            return nullptr;
        }
        const auto* extblob =
            Collections.FindPtr(NTable::NPage::TExtBlobs::CollectionLabel(source.Id));
        const auto* blobs = extblob ? GetGlobsDescriptor(*extblob) : nullptr;
        return blobs && blobs->Origin->CollectionId == source.Id ? blobs : nullptr;
    }

    const NTable::NPage::TExtBlobs* GetGlobsMetadata(
        const TCollection& source,
        TPageOffset offset) const
    {
        if (source.GlobsOffset && source.GlobsOffset == offset) {
            const auto* blobs = FindGlobsMetadata(source);
            if (blobs && blobs->Origin->Location.Offset == offset) {
                return blobs;
            }
        }
        return nullptr;
    }

    bool TryShareGlobsBody(TPage& page, const TSharedData& raw) {
        if (page.BodyAccountedAsMetadata) {
            return true;
        }
        const auto body = page.Pin();
        page.UnPin();
        if (body.data() != raw.data() && !page.TryMove(raw)) {
            return false;
        }
        SetGlobsBodyAccountedAsMetadata(page, true);
        return true;
    }

    TSharedPageRef GetGlobsPageRef(TCollection& source, const NTable::NPage::TExtBlobs& blobs) {
        auto* page = EnsurePage(source, blobs.Origin->Location, ECacheMode::Regular);
        if (!page->HasMissingBody()) {
            TryShareGlobsBody(*page, blobs.Raw);
            return MakePageRef(page);
        }

        page->ProvideBody(blobs.Raw);
        page->State = PageStateEvicted;
        Y_DEBUG_ABORT_UNLESS(!page->BodyAccountedAsMetadata);
        page->BodyAccountedAsMetadata = true;
        AddPassivePage(page);
        auto ref = MakePageRef(page);
        // The returned reference owns the use, so the passive page can leave when replies release it
        const bool needsGc = page->UnUse();
        Y_DEBUG_ABORT_UNLESS(!needsGc);
        return ref;
    }

    bool TryAddCachedGlobsPage(
        TCollection& collection,
        const TPageLocation& location,
        TVector<TEvResult::TLoaded>& readyPages,
        TVector<TPageOffset>* pagesFromCacheTraceLog)
    {
        const auto* blobs = GetGlobsMetadata(collection, location.Offset);
        if (!blobs) {
            return false;
        }

        const auto& origin = blobs->Origin->Location;
        Y_ENSURE(
            origin.Type == location.Type
            && origin.Size == location.Size
            && origin.Crc32 == location.Crc32);
        Counters.CacheHitPages->Inc();
        Counters.CacheHitBytes->Add(location.Size);
        if (pagesFromCacheTraceLog) {
            pagesFromCacheTraceLog->push_back(location.Offset);
        }
        readyPages.emplace_back(
            location.Offset, location.Size, GetGlobsPageRef(collection, *blobs));
        return true;
    }

    TSharedPageRef MakePageRef(TPage* page) const {
        return TSharedPageRef::MakeUsed(page, SharedCachePages->GCList, page->Type);
    }

    void PromoteGlobsMetadata(TCollection& collection) {
        auto* source = &collection;
        const auto* blobs = GetGlobsDescriptor(collection);
        if (blobs) {
            source = Collections.FindPtr(blobs->Origin->CollectionId);
        } else {
            blobs = FindGlobsMetadata(collection);
        }
        if (!source || !blobs) {
            return;
        }
        const auto& location = blobs->Origin->Location;
        Y_ENSURE(location.Type == EPage::Globs && blobs->Raw.size() == location.Size);
        source->GlobsOffset = location.Offset;
        if (auto* page = source->PageSet.FindPage(location.Offset)) {
            Y_ENSURE(
                page->Type == location.Type
                && page->Size == location.Size
                && page->Crc32 == location.Crc32);
            if (!page->HasMissingBody() && TryShareGlobsBody(*page, blobs->Raw)) {
                return;
            }
            if (page->State == PageStateLoaded) {
                THashSet<TCollection*> recheck;
                Cache.Erase(page);
                EvictNow(page, recheck);
                CheckExpiredCollections(std::move(recheck));
            } else if (page->HasMissingBody()) {
                CompletePageRequests(*source, location.Offset, [&] {
                    return GetGlobsPageRef(*source, *blobs);
                });
                if (page->HasMissingBody()) {
                    RemoveAlivePage(page);
                    Y_ENSURE(source->PageSet.ErasePage(location.Offset));
                    TryDropExpiredCollection(*source);
                }
            }
        }
    }

    void SetPageCollection(
        TCollection& collection,
        TIntrusiveConstPtr<NPageCollection::IPageCollection> descriptor)
    {
        if (collection.PageCollection) {
            if (const auto* blobs = GetGlobsDescriptor(collection)) {
                if (auto* source = Collections.FindPtr(blobs->Origin->CollectionId)) {
                    auto* page = source->PageSet.FindPage(blobs->Origin->Location.Offset);
                    if (page && page->BodyAccountedAsMetadata) {
                        SetGlobsBodyAccountedAsMetadata(*page, false);
                    }
                }
            }
            StatMetadataBytes -= TCacheAccounting::MetadataFootprint(*collection.PageCollection);
        }
        if (descriptor) {
            Y_ENSURE(descriptor->Label() == collection.Id);
            StatMetadataBytes += TCacheAccounting::MetadataFootprint(*descriptor);
        }
        collection.PageCollection = std::move(descriptor);
    }

    static bool HasKnownDescriptor(const NPageCollection::IPageCollection& descriptor) {
        return dynamic_cast<const NPageCollection::TPageCollection*>(&descriptor)
            || dynamic_cast<const NTable::NPage::TExtBlobs*>(&descriptor);
    }

    // Both descriptors refer to the same collection label
    static bool CanReuseDescriptor(
        const NPageCollection::IPageCollection& registered,
        const NPageCollection::IPageCollection& incoming)
    {
        if (&registered == &incoming) {
            return true;
        }
        if (typeid(registered) != typeid(incoming)) {
            return false;
        }
        if (const auto* existing =
                dynamic_cast<const NPageCollection::TPageCollection*>(&registered))
        {
            return existing->GetId()
                == static_cast<const NPageCollection::TPageCollection&>(incoming).GetId();
        }
        return dynamic_cast<const NTable::NPage::TExtBlobs*>(&registered) != nullptr;
    }

    TCollection& AttachCollection(
        const TLogoBlobID& pageCollectionId,
        TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection,
        const TActorId& owner)
    {
        TCollection& collection = EnsureCollection(pageCollectionId, *pageCollection, owner);
        const bool sameDescriptor = collection.PageCollection
            && CanReuseDescriptor(*collection.PageCollection, *pageCollection);
        const bool statsChanged = !sameDescriptor || collection.Owners.empty();
        if (statsChanged) {
            UpdateCollectionStats(collection, false);
        }
        if (!sameDescriptor) {
            SetPageCollection(collection, std::move(pageCollection));
        }

        if (collection.Owners.insert(owner).second) {
            LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE,
                "Add page collection " << pageCollectionId << " owner " << owner);
            auto ownerIt = Owners.find(owner);
            if (ownerIt == Owners.end()) {
                ownerIt = Owners.emplace(owner, THashMap<TCollection*, TIntrusiveList<TRequest>>()).first;
                Counters.Owners->Inc();
            }
            auto emplaced = ownerIt->second.emplace(&collection, TIntrusiveList<TRequest>()).second;
            Y_ENSURE(emplaced);
            Counters.PageCollectionOwners->Inc();
        }

        if (statsChanged) {
            UpdateCollectionStats(collection, true);
        }
        if (!sameDescriptor) {
            PromoteGlobsMetadata(collection);
        }
        return collection;
    }

    void CancelQueuedWalkRequests(const TLogoBlobID& walkCollectionId) {
        for (auto& [_, requests] : AsyncRequests.Requests) {
            for (auto& request : requests) {
                if (request->DataCollectionId != walkCollectionId || request->IsResponded()) {
                    continue;
                }

                if (auto* collection = Collections.FindPtr(request->Label)) {
                    for (TPageOffset offset : request->QueuePagesToRequest) {
                        if (auto* page = collection->PageSet.FindPage(offset);
                            page && page->State == PageStatePendingWalk)
                        {
                            // Walk requests register no waiter. A live waiter here belongs to another
                            // queued request; Fast/None requests have already promoted the page.
                            const auto* pendingRequests = collection->PendingRequests.FindPtr(offset);
                            const bool hasLiveRequest =
                                pendingRequests && AnyOf(*pendingRequests, [](const auto& item) {
                                    return !item.first->IsResponded();
                                });
                            if (hasLiveRequest) {
                                page->State = PageStatePending;
                            } else {
                                RemoveAlivePage(page);
                                const bool erased = collection->PageSet.ErasePage(offset);
                                Y_ENSURE(erased);
                            }
                        }
                    }
                }
                request->RetireQueuedWalk();
            }
        }
    }

    void Handle(NSharedCache::TEvAttach::TPtr &ev, const TActorContext& ctx) {
        NSharedCache::TEvAttach *msg = ev->Get();
        const TLogoBlobID pageCollectionId = msg->PageCollection->Label();

        LOG_DEBUG_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Attach page collection " << pageCollectionId
            << " owner " << ev->Sender
            << " cache mode " << msg->CacheMode);

        auto& collection =
            AttachCollection(pageCollectionId, std::move(msg->PageCollection), ev->Sender);
        switch (msg->CacheMode) {
        case ECacheMode::Regular:
            TryMoveToRegularCache(collection, ev->Sender);
            break;
        case ECacheMode::TryKeepInMemory:
            TryMoveToTryKeepInMemoryCache(collection, ev->Sender, msg->BtreeSeeds);
            break;
        }
        // Both collections receive the seeds, but the data collection owns the V2 walk
        EraseIf(msg->BtreeSeeds, [&](const auto& seed) {
            return seed.DataCollectionId != pageCollectionId
                || seed.Version != NPageCollection::TBtreeSeed::EVersion::V2;
        });
        const bool replayStickyWalk = msg->ReplayStickyWalk && !msg->BtreeSeeds.empty();
        Walks.UpdateSeeds(collection, ev->Sender, std::move(msg->BtreeSeeds), replayStickyWalk);
    }

    void Handle(NSharedCache::TEvSaveCompactedPages::TPtr &ev, const TActorContext& ctx) {
        NSharedCache::TEvSaveCompactedPages *msg = ev->Get();
        const auto &pageCollection = *msg->PageCollection;
        const TLogoBlobID pageCollectionId = pageCollection.Label();

        LOG_DEBUG_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Save page collection " << pageCollectionId
            << " owner " << ev->Sender
            << " compacted pages " << msg->Pages);

        Y_ENSURE(pageCollectionId);
        Y_ENSURE(!Collections.contains(pageCollectionId), "Only new collections can save compacted pages");
        auto& collection = EnsureCollection(pageCollectionId, pageCollection, ev->Sender);
        UpdateCollectionStats(collection, false);
        SetPageCollection(collection, std::move(msg->PageCollection));
        UpdateCollectionStats(collection, true);

        for (auto &page : msg->Pages) {
            auto emplaced = collection.PageSet.insert(page);
            Y_ENSURE(emplaced.second, "Pages should be unique");

            page->Collection = &collection;
            AddAlivePage(page.Get());
            BodyProvided(collection, page.Get());
        }

        Y_ENSURE(collection.PageSet.size() <= collection.TotalPages,
            "Saved more pages " << collection.PageSet.size() << " than collection " << pageCollectionId << " declares "
                                << collection.TotalPages);
        PromoteGlobsMetadata(collection);
        if (auto* current = Collections.FindPtr(pageCollectionId)) {
            TryDropExpiredCollection(*current);
        }
    }

    TIntrusiveConstPtr<NPageCollection::IPageCollection> LookupSharedMetadata(
        const TIntrusiveConstPtr<NPageCollection::IPageCollection>& candidate,
        const TActorId& owner)
    {
        Y_ENSURE(candidate && HasKnownDescriptor(*candidate));
        const TLogoBlobID pageCollectionId = candidate->Label();
        const auto* entry = Collections.FindPtr(pageCollectionId);
        const auto* registered = entry ? entry->PageCollection.Get() : nullptr;
        if (registered && !CanReuseDescriptor(*registered, *candidate)) {
            return candidate;
        }
        return AttachCollection(pageCollectionId, candidate, owner).PageCollection;
    }

    void HandleMetadataRequest(NSharedCache::TEvRequest::TPtr& ev) {
        auto* msg = ev->Get();
        Y_ENSURE(msg->Pages.empty());
        TVector<TIntrusiveConstPtr<NPageCollection::IPageCollection>> sharedCollections;
        sharedCollections.reserve(msg->MetadataCollections.size());
        for (const auto& candidate : msg->MetadataCollections) {
            sharedCollections.push_back(LookupSharedMetadata(candidate, ev->Sender));
        }
        auto result = MakeHolder<TEvResult>(
            std::move(msg->PageCollection), std::move(sharedCollections), msg->Cookie);
        Send(ev->Sender, result.Release(), 0, ev->Cookie);
    }

    void Handle(NSharedCache::TEvRequest::TPtr &ev, const TActorContext& ctx) {
        NSharedCache::TEvRequest *msg = ev->Get();
        if (!msg->MetadataCollections.empty()) {
            HandleMetadataRequest(ev);
            return;
        }

        const TLogoBlobID pageCollectionId = msg->PageCollection->Label();
        const bool doTraceLog = DoTraceLog();
        TCollection& collection =
            AttachCollection(pageCollectionId, std::move(msg->PageCollection), ev->Sender);
        ECacheMode cacheMode = collection.GetCacheMode();

        TStackVec<std::pair<TPageOffset, ui32>> pendingPages; // offset, reqIdx
        ui32 pagesToRequestCount = 0;

        TVector<TEvResult::TLoaded> readyPages(::Reserve(msg->Pages.size()));
        TVector<TPageOffset> pagesFromCacheTraceLog;

        TRequestQueue *queue = nullptr;
        switch (msg->Priority) {
            case NBlockIO::EPriority::None:
            case NBlockIO::EPriority::Fast:
                break;
            case NBlockIO::EPriority::Bkgr:
                queue = &AsyncRequests;
                break;
            case NBlockIO::EPriority::Bulk:
            case NBlockIO::EPriority::Low:
                queue = &ScanRequests;
                break;
        }

        for (const ui32 reqIdx : xrange(msg->Pages.size())) {
            const auto& location = msg->Pages[reqIdx];
            Counters.RequestedPages->Inc();
            Counters.RequestedBytes->Add(location.Size);
            if (TryAddCachedGlobsPage(
                    collection, location, readyPages,
                    doTraceLog ? &pagesFromCacheTraceLog : nullptr))
            {
                continue;
            }
            auto* page = EnsurePage(
                collection, location,
                location.Type == EPage::Globs ? ECacheMode::Regular : cacheMode);

            bool wasEvicted = page->State == PageStateEvicted;
            if (wasEvicted) {
                const bool used = page->Use(); // still in PageSet, guaranteed to be alive
                Y_ENSURE(used);
                page->State = PageStateLoaded;
                RemovePassivePage(page);
                AddActivePage(page);
            }

            switch (page->State) {
            case PageStateLoaded:
                Counters.CacheHitPages->Inc();
                Counters.CacheHitBytes->Add(page->Size);
                if (!wasEvicted) {
                    page->IncrementFrequency();
                }
                if (doTraceLog) {
                    pagesFromCacheTraceLog.push_back(page->Offset);
                }
                readyPages.emplace_back(page->Offset, page->Size, MakePageRef(page));
                break;
            case PageStateNo:
                ++pagesToRequestCount;
                [[fallthrough]];
            case PageStateRequested:
            case PageStateRequestedAsync:
            case PageStatePending:
            case PageStatePendingWalk:
                Counters.CacheMissPages->Inc();
                Counters.CacheMissBytes->Add(page->Size);
                if (page->CacheMode == NTable::NPage::ECacheMode::TryKeepInMemory) {
                    Counters.CacheMissInMemoryPages->Inc();
                    Counters.CacheMissInMemoryBytes->Add(page->Size);
                }
                readyPages.emplace_back(page->Offset, page->Size, TSharedPageRef());
                pendingPages.emplace_back(page->Offset, reqIdx);
                break;
            case PageStateEvicted:
                Y_TABLET_ERROR("must not happens");
            }

            if (wasEvicted) {
                // call insert here because reloaded evicted page may be evicted again
                Evict(Cache.Insert(page));
            }
        }

        auto request = MakeIntrusive<TRequest>();
        request->Label = pageCollectionId;
        request->PageCollection = collection.PageCollection;
        collection.AddRequest(*request);
        request->Sender = ev->Sender;
        request->Priority = msg->Priority;
        request->EventCookie = ev->Cookie;
        request->RequestCookie = msg->Cookie;
        request->ReadyPages = std::move(readyPages);
        request->WaitPad = std::move(msg->WaitPad);
        request->TraceId = std::move(msg->TraceId);
        Counters.PendingRequests->Inc();

        if (pendingPages) {
            TVector<TPageLocation> pagesToRequest(::Reserve(pagesToRequestCount));
            TVector<TPageOffset> pagesToWaitTraceLog;
            ui64 pagesToRequestBytes = 0;
            if (doTraceLog) {
                pagesToWaitTraceLog.reserve(pendingPages.size() - pagesToRequestCount);
            }

            if (queue) {
                // register for loading regardless of pending state, to simplify actor deregister logic
                // would be filtered on actual request
                queue->Requests[ev->Sender].push_back(request);
            }

            for (auto [offset, reqIdx] : pendingPages) {
                collection.PendingRequests[offset].emplace(request, reqIdx);
                ++request->PendingBlocks;
                auto* page = collection.PageSet.FindPage(offset);
                Y_ENSURE(page);

                if (queue) {
                    request->QueuePagesToRequest.push_back(offset);
                }

                switch (page->State) {
                case PageStateNo:
                    pagesToRequest.emplace_back(offset, page->Size, page->Type, page->Crc32);
                    pagesToRequestBytes += page->Size;

                    if (queue)
                        page->State = PageStatePending;
                    else
                        page->State = PageStateRequested;

                    break;
                case PageStateRequested:
                    if (doTraceLog) {
                        pagesToWaitTraceLog.emplace_back(offset);
                    }
                    break;
                case PageStateRequestedAsync:
                case PageStatePending:
                case PageStatePendingWalk:
                    if (!queue) {
                        pagesToRequest.emplace_back(offset, page->Size, page->Type, page->Crc32);
                        pagesToRequestBytes += page->Size;
                        page->State = PageStateRequested;
                    } else if (doTraceLog) {
                        pagesToWaitTraceLog.emplace_back(offset);
                    }
                    break;
                default:
                    Y_TABLET_ERROR("must not happens");
                }
            }

            LOG_TRACE_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Request page collection " << pageCollectionId
                << " owner " << ev->Sender
                << " cookie " << ev->Cookie
                << " class " << request->Priority
                << " from cache " << pagesFromCacheTraceLog
                << " already requested " << pagesToWaitTraceLog
                << " to request " << pagesToRequest);
            
            Owners[ev->Sender][&collection].PushBack(request.Get());

            if (queue) {
                RequestFromQueue(*queue);
            } else if (pagesToRequest) {
                SendRequest(
                    *request, std::move(pagesToRequest), pagesToRequestBytes,
                    EBlockIOFetchTypeCookie::NoQueue);
            }
        } else {
            LOG_TRACE_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Request page collection " << pageCollectionId
                << " owner " << ev->Sender
                << " cookie " << ev->Cookie
                << " class " << msg->Priority
                << " from cache " << msg->Pages);
            SendResult(*request);
        }
    }

    void RequestFromQueue(TRequestQueue &queue) {
        if (queue.Requests.empty()) {
            return;
        }

        auto it = queue.Requests.begin();
        if (queue.NextToRequest) {
            it = queue.Requests.find(queue.NextToRequest);
        }

        while (queue.Requests && queue.InFly <= queue.Limit) { // on limit == 0 would request pages one by one
            // request whole limit from one page collection for better locality (if possible)
            if (it == queue.Requests.end()) {
                it = queue.Requests.begin();
            }
            Y_ENSURE(!it->second.empty());

            ui32 nthToRequest = 0;
            ui32 nthToLoad = 0;
            ui64 sizeToLoad = 0;

            auto& request_ = it->second.front();
            auto& request = *request_;

            if (!request.IsResponded()) {
                auto *collection = Collections.FindPtr(request.Label);
                Y_ENSURE(collection);

                for (TPageOffset offset : request.QueuePagesToRequest) {
                    ++nthToRequest;

                    auto* page = collection->PageSet.FindPage(offset);
                    if (!page || !page->IsPending()) {
                        continue;
                    }

                    ++nthToLoad;
                    queue.InFly += page->Size;
                    sizeToLoad += page->Size;
                    if (queue.InFly > queue.Limit)
                        break;
                }

                if (nthToLoad != 0) {
                    TVector<TPageLocation> toLoad;
                    toLoad.reserve(nthToLoad);
                    for (TPageOffset offset : request.QueuePagesToRequest) {
                        auto* page = collection->PageSet.FindPage(offset);
                        if (!page || !page->IsPending()) {
                            continue;
                        }

                        toLoad.emplace_back(offset, page->Size, page->Type, page->Crc32);
                        page->State = PageStateRequestedAsync;
                        if (--nthToLoad == 0)
                            break;
                    }

                    LOG_TRACE_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Request page collection " << request.Label
                        << (&queue == &AsyncRequests ? " async" : " scan") << " queue"
                        << " pages " << toLoad);

                    SendRequest(request, std::move(toLoad), sizeToLoad, queue.Cookie);
                }
            }

            // cleanup
            if (request.IsResponded() || nthToRequest == request.QueuePagesToRequest.size()) {
                if (request.IsResponded()) {
                    DropPendingRequest(request_);
                }

                it->second.pop_front();

                if (it->second.empty()) {
                    it = queue.Requests.erase(it);
                }
                else {
                    // FIXME(kungasc): this is really strange, I think we should just handle requests in their original order one by one
                    ++it;
                }
            } else {
                request.QueuePagesToRequest.erase(request.QueuePagesToRequest.begin(), request.QueuePagesToRequest.begin() + nthToRequest);
                ++it;
            }
        }

        if (it == queue.Requests.end()) {
            queue.NextToRequest = TActorId();
        } else {
            queue.NextToRequest = it->first;
        }
    }

    EPage DropUnrequestedPendingPage(TCollection& collection, TPageOffset offset) {
        auto* page = collection.PageSet.FindPage(offset);
        if (!page || page->State != PageStatePending) {
            return EPage::Undef;
        }

        const EPage type = page->Type;
        if (page->CacheMode == ECacheMode::TryKeepInMemory
            && collection.InMemoryOwners
            && collection.CanPreload(type))
        {
            // Preload may have deferred to the ordinary request
            PendingInMemoryPages[collection.Id].emplace(
                TPageLocation(offset, page->Size, type, page->Crc32));
        }
        RemoveAlivePage(page);
        const bool erased = collection.PageSet.ErasePage(offset);
        Y_ENSURE(erased);
        return type;
    }

    void DropPendingRequest(TIntrusivePtr<TRequest>& request) {
        // Note: pending requests that were responded during Unregister and Detach
        // should be removed from PendingRequests manually
        Y_ASSERT(request->IsResponded());
        if (request.RefCount() == 1) {
            // already no PendingRequests
            return;
        }

        LOG_TRACE_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Drop pending page collection request " << request->Label
            << " class " << request->Priority
            << " cookie " << request->EventCookie);

        auto *collection = Collections.FindPtr(request->Label);
        Y_ENSURE(collection);

        bool indexPagesChanged = false;
        for (TPageOffset offset : request->QueuePagesToRequest) {
            auto pageRequestsIt = collection->PendingRequests.find(offset);
            if (pageRequestsIt != collection->PendingRequests.end()) {
                if (pageRequestsIt->second.erase(request) && pageRequestsIt->second.empty()) {
                    collection->PendingRequests.erase(pageRequestsIt);
                    indexPagesChanged |=
                        DropUnrequestedPendingPage(*collection, offset) == EPage::BTreeIndexV2;
                }
            }
        }

        if (indexPagesChanged) {
            Walks.IndexPagesChanged(collection->Id);
        }
        TryDropExpiredCollection(*collection);

        // Note: sent request pages will be kept in PendingRequests until their pages are loaded
    }

    void Handle(NSharedCache::TEvSync::TPtr &ev, const TActorContext& ctx) {
        NSharedCache::TEvSync *msg = ev->Get();
        THashMap<TLogoBlobID, THashSet<TPageOffset>> droppedPages;

        for (auto &[pageCollectionId, pages] : msg->Pages) {
            LOG_TRACE_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Sync page collection " << pageCollectionId
                << " owner " << ev->Sender
                << " pages " << pages);

            auto collection = Collections.FindPtr(pageCollectionId);
            if (!collection) {
                droppedPages[pageCollectionId].insert(pages.begin(), pages.end());
                continue;
            }

            for (auto offset : pages) {
                bool found = collection->PageSet.contains(offset);
                if (!found) {
                    droppedPages[pageCollectionId].insert(offset);
                }
            }
        }

        if (droppedPages) {
            SendDroppedPages(ev->Sender, std::move(droppedPages));
        }
    }

    void Handle(NSharedCache::TEvUnregister::TPtr &ev, const TActorContext& ctx) {
        LOG_DEBUG_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Unregister"
            << " owner " << ev->Sender);

        auto ownerIt = Owners.find(ev->Sender);
        if (ownerIt == Owners.end()) {
            return;
        }

        for (auto& [collection, requests] : ownerIt->second) {
            for (auto& request : requests) {
                SendError(request, NKikimrProto::RACE);
            }

            LOG_DEBUG_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Remove page collection " << collection->Id
                << " owner " << ev->Sender);
            const bool lastOwner = collection->Owners.size() == 1;
            if (lastOwner) {
                UpdateCollectionStats(*collection, false);
            }
            bool erased = collection->Owners.erase(ev->Sender);
            Y_ENSURE(erased);
            if (lastOwner) {
                // Restore totals with the collection now counted as detached
                UpdateCollectionStats(*collection, true);
            }
            Counters.PageCollectionOwners->Dec();

            const TLogoBlobID pageCollectionId = collection->Id;
            TryMoveToRegularCache(*collection, ev->Sender);
            if (auto* current = Collections.FindPtr(pageCollectionId)) {
                Walks.UpdateSeeds(*current, ev->Sender, {});
            }

            // Cancelling the last walk may already have expired the collection.
            // Its owner-map key is not dereferenced again before the owner entry is erased below.
            if (auto* current = Collections.FindPtr(pageCollectionId)) {
                TryDropExpiredCollection(*current);
            }
        }
        LOG_DEBUG_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Remove owner " << ev->Sender);
        Owners.erase(ownerIt);
        Counters.Owners->Dec();
    }

    void Handle(NSharedCache::TEvDetach::TPtr &ev, const TActorContext& ctx) {
        const TLogoBlobID pageCollectionId = ev->Get()->PageCollectionId;
        auto collection = Collections.FindPtr(pageCollectionId);

        LOG_DEBUG_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Detach page collection " << pageCollectionId
            << " owner " << ev->Sender);

        if (!collection || !collection->Owners.contains(ev->Sender)) {
            return;
        }
        const bool lastOwner = collection->Owners.size() == 1;
        if (lastOwner) {
            UpdateCollectionStats(*collection, false);
        }
        collection->Owners.erase(ev->Sender);
        if (lastOwner) {
            // Restore totals with the collection now counted as detached
            UpdateCollectionStats(*collection, true);
        }
        auto ownerIt = Owners.find(ev->Sender);
        Y_ENSURE(ownerIt != Owners.end());

        auto collectionIt = ownerIt->second.find(collection);
        Y_ENSURE(collectionIt != ownerIt->second.end());

        // Note: sent request will be kept in PendingRequests until their pages are loaded
        // while queued requests will be handled in RequestFromQueue
        for (auto& request : collectionIt->second) {
            SendError(request, NKikimrProto::RACE);
        }

        LOG_DEBUG_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Remove page collection " << collection->Id
            << " owner " << ev->Sender);
        ownerIt->second.erase(collectionIt);
        Counters.PageCollectionOwners->Dec();

        TryMoveToRegularCache(*collection, ev->Sender);
        if (auto* current = Collections.FindPtr(pageCollectionId)) {
            Walks.UpdateSeeds(*current, ev->Sender, {});
        }

        // Cancelling the last walk may already have expired the collection.
        if (auto* current = Collections.FindPtr(pageCollectionId)) {
            TryDropExpiredCollection(*current);
        }
    }

    void Handle(NBlockIO::TEvData::TPtr &ev, const TActorContext& ctx) {
        auto *msg = ev->Get();
        const TLogoBlobID collectionId = msg->PageCollection->Label();
        TFetchInfo fetchInfo;
        const auto it = Fetches.find(ev->Sender);
        const bool tracked = it != Fetches.end();
        if (tracked) {
            fetchInfo = std::move(it->second);
            Fetches.erase(it);
        }
        const auto walkCollectionId = fetchInfo.DataCollectionId;
        Y_DEFER {
            if (auto* collection = tracked ? Collections.FindPtr(collectionId) : nullptr) {
                Y_ENSURE(collection->InFlightFetches);
                --collection->InFlightFetches;
                TryDropExpiredCollection(*collection);
            }
        };

        LOG_TRACE_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Receive page collection " << collectionId
            << " status " << msg->Status
            << " pages " << msg->Pages);

        auto fetchType = static_cast<EBlockIOFetchTypeCookie>(ev->Cookie);

        RemoveInFlyPages(msg->Pages.size(), msg->Cookie);

        TRequestQueue *queue = nullptr;
        switch (fetchType) {
            case EBlockIOFetchTypeCookie::NoQueue:
                break;
            case EBlockIOFetchTypeCookie::AsyncQueue:
                queue = &AsyncRequests;
                break;
            case EBlockIOFetchTypeCookie::ScanQueue:
                queue = &ScanRequests;
                break;
            case EBlockIOFetchTypeCookie::TryKeepInMemoryPreload:
                ui64 totalBytes = msg->Cookie + sizeof(TPage) * msg->Pages.size();
                Y_ENSURE(InFlyInMemoryBytes >= totalBytes);
                InFlyInMemoryBytes -= totalBytes;
                break;
        }
        if (queue) {
            Y_ENSURE(queue->InFly >= msg->Cookie);
            queue->InFly -= msg->Cookie;
        }

        auto collection = Collections.FindPtr(collectionId);
        if (!collection) {
            if (queue) {
                RequestFromQueue(*queue);
            }
            Walks.FinishFetch(walkCollectionId);
            return;
        }

        const auto isSupersededGlobs = [&](const auto& paged) {
            return fetchInfo.GlobsPage
                && paged.Offset == fetchInfo.GlobsPage->Offset
                && (collection->PageSet.FindPage(paged.Offset) != fetchInfo.GlobsPage.Get()
                    || !fetchInfo.GlobsPage->HasMissingBody());
        };
        if (msg->Status != NKikimrProto::OK) {
            if (msg->Pages.empty() || !AllOf(msg->Pages, isSupersededGlobs)) {
                if (walkCollectionId) {
                    Walks.InvalidateRun(walkCollectionId);
                } else if (fetchType == EBlockIOFetchTypeCookie::TryKeepInMemoryPreload) {
                    // DropCollection also invalidates walks that use this collection for index pages.
                    Walks.InvalidateDataCollection(collection->Id);
                }
                DropCollection(*collection, msg->Status, fetchType);
            }
        } else {
            bool needNotifyOwners = fetchType == EBlockIOFetchTypeCookie::TryKeepInMemoryPreload && collection->InMemoryOwners;
            auto loadedPages = needNotifyOwners ? TVector<TPage*>(::Reserve(msg->Pages.size())) : TVector<TPage*>();
            for (auto &paged : msg->Pages) {
                if (isSupersededGlobs(paged)) {
                    continue;
                }
                auto* page = collection->PageSet.FindPage(paged.Offset);
                if (!page || !page->HasMissingBody()) {
                    continue;
                }

                page->ProvideBody(std::move(paged.Data));
                BodyProvided(*collection, page);
                if (needNotifyOwners) {
                    loadedPages.push_back(page);
                }
            }

            if (loadedPages) {
                for (const auto& owner : collection->InMemoryOwners) {
                    NotifyInMemOwner(collection->PageCollection, loadedPages, owner);
                }
                ActualizeCacheSizeLimit();
                Evict(Cache.EnsureLimits());
            }
        }

        if (queue) {
            RequestFromQueue(*queue);
        }
        Walks.FinishFetch(walkCollectionId);
    }

    TPage* EnsurePage(TCollection& collection,
        const TPageLocation& location, ECacheMode initialMode) {
        TPage* page = collection.PageSet.FindPage(location.Offset);

        if (!page) {
            Y_ENSURE(collection.PageSet.size() < collection.TotalPages);
            page = new TPage(location.Offset, location.Size, location.Type, location.Crc32, &collection);
            const bool inserted = collection.PageSet.emplace(page).second;
            Y_DEBUG_ABORT_UNLESS(inserted);
            page->CacheMode = initialMode;
            AddAlivePage(page);
        } else {
            Y_ENSURE(page->Size == location.Size && page->Crc32 == location.Crc32 && page->Type == location.Type);
        }

        return page;
    }

    void ReloadEvictedPage(TPage* page, bool touched = true) {
        Y_ASSERT(page->State == PageStateEvicted);
        const bool used = page->Use(); // still in PageSet, guaranteed to be alive
        Y_ENSURE(used);
        page->State = PageStateLoaded;
        RemovePassivePage(page);
        AddActivePage(page);
        if (touched) {
            Evict(Cache.Insert(page));
        } else {
            Evict(Cache.InsertUntouched(page));
        }
    }

    TCollection& EnsureCollection(const TLogoBlobID& pageCollectionId, const NPageCollection::IPageCollection& pageCollection, const TActorId& owner) {
        TCollection &collection = Collections[pageCollectionId];
        if (!collection.Id) {
            LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Add page collection " << pageCollectionId);
            Y_ENSURE(pageCollectionId);
            collection.Id = pageCollectionId;
            // Do not call reserve(): TotalPages counts all disk pages; PageSet grows with tracked pages.
            collection.TotalPages = pageCollection.Total();
            collection.TotalSize = sizeof(TPage) * collection.TotalPages + pageCollection.BackingSize();
            UpdateCollectionStats(collection, true);
        } else {
            Y_DEBUG_ABORT_UNLESS(collection.Id == pageCollectionId);
            Y_ENSURE(collection.TotalPages == pageCollection.Total(),
                "Page collection " << pageCollectionId
                << " changed number of pages from " << collection.TotalPages
                << " to " << pageCollection.Total() << " by " << owner);
        }
        return collection;
    }

    void TryDropExpiredCollection(TCollection& collection) override {
        // Drop unnecessary collections from memory
        if (collection.PageSet.empty()
            && !collection.Owners
            && !collection.PendingRequests
            && !collection.InFlightFetches
            && Walks.IsIdle(collection.Id))
        {
            Y_DEBUG_ABORT_UNLESS(collection.InMemoryOwners.empty());
            // No waiters or fetches remain, so remaining registrations belong to redundant queued walks.
            while (!collection.Requests.Empty()) {
                collection.Requests.Front()->RetireQueuedWalk();
            }
            auto pageCollectionId = collection.Id;
            LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Drop expired page collection " << pageCollectionId);
            Walks.EraseCollection(pageCollectionId);
            UpdateCollectionStats(collection, false);
            SetPageCollection(collection, {});
            Collections.erase(pageCollectionId);
        }
    }

    void Wakeup(TKikimrEvents::TEvWakeup::TPtr& ev, const TActorContext& ctx) {
        auto tag = static_cast<EWakeupTag>(ev->Get()->Tag);
        if (tag != EWakeupTag::ContinueBTreeWalk) {
            LOG_INFO_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Wakeup " << tag);
        }

        switch (tag) {
        case EWakeupTag::DoGCScheduled:
            ScheduleGC();
            break;
        case EWakeupTag::DoGCManual:
            break;
        case EWakeupTag::DoLimitDecrease:
            LimitDecreaseScheduled = false;
            ActualizeCacheSizeLimit();
            break;
        case EWakeupTag::ContinueBTreeWalk:
            WalkContinuationScheduled = false;
            break;
        }

        // DoGC will be called at the end of StateFunc
    }

    void ProcessGCList() {
        THashSet<TCollection*> recheck;

        while (auto rawPage = SharedCachePages->GCList->PopGC()) {
            auto* page = static_cast<TPage*>(rawPage.Get());
            if (page->State == PageStateEvicted) {
                if (page->GetFrequency() > 0) {
                    // page was accessed while being passive, load it back
                    if (CanReloadEvictedPage(page)) {
                        ReloadEvictedPage(page);
                    }
                } else if (page->CacheMode == ECacheMode::TryKeepInMemory
                    && ActiveInMemoryBytes + TPageTraits::GetSize(page) <= GetInMemoryLimitBytes()
                    && CanReloadEvictedPage(page))
                {
                    ReloadEvictedPage(page, false);
                }
            }
            // load evicted page may be evicted again
            TryDrop(page, recheck);
        }

        if (recheck) {
            CheckExpiredCollections(std::move(recheck));
        }
    }

    void TryDrop(TPage* page, THashSet<TCollection*>& recheck) {
        if (auto body = page->TryDrop()) {
            // We have successfully dropped the page
            // We are guaranteed no new uses for this page are possible
            Y_DEBUG_ABORT_UNLESS(page->State == PageStateEvicted);
            RemovePassivePage(page);

            Y_VERIFY_DEBUG_S(page->Collection, "Evicted pages are expected to have collection");
            if (auto* collection = page->Collection) {
                auto offset = page->Offset;
                Y_DEBUG_ABORT_UNLESS(collection->PageSet.FindPage(page->Offset) == page);
                if (page->CacheMode == NTable::NPage::ECacheMode::TryKeepInMemory) {
                    PendingInMemoryPages[collection->Id].emplace(
                        TPageLocation(page->Offset, page->Size, page->Type, page->Crc32));
                }
                RemoveAlivePage(page);
                const bool erased = collection->PageSet.ErasePage(offset);
                Y_ENSURE(erased);
                // Note: don't use page after erase as it may be deleted
                if (collection->Owners) {
                    collection->DroppedPages.push_back(offset);
                }
                recheck.insert(collection);
            }
        }
    }

    void ScheduleGC() {
        TActivationContext::AsActorContext().Schedule(TDuration::Seconds(15), new TKikimrEvents::TEvWakeup(static_cast<ui64>(EWakeupTag::DoGCScheduled)));
    }

    void CheckExpiredCollections(THashSet<TCollection*> recheck) {
        THashMap<TActorId, THashMap<TLogoBlobID, THashSet<TPageOffset>>> droppedPages;

        for (TCollection *collection : recheck) {
            if (collection->DroppedPages) {
                // N.B. usually there is a single owner
                for (TActorId owner : collection->Owners) {
                    droppedPages[owner][collection->Id].insert(collection->DroppedPages.begin(), collection->DroppedPages.end());
                }
                collection->DroppedPages.clear();
            }

            TryDropExpiredCollection(*collection);
        }

        for (auto& kv : droppedPages) {
            SendDroppedPages(kv.first, std::move(kv.second));
        }
    }

    void SendDroppedPages(TActorId owner, THashMap<TLogoBlobID, THashSet<TPageOffset>>&& droppedPages_) {
        auto msg = MakeHolder<NSharedCache::TEvUpdated>();
        msg->DroppedPages = std::move(droppedPages_);
        for (auto& [pageCollectionId, droppedPages] : msg->DroppedPages) {
            LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Drop page collection " << pageCollectionId
                << " pages " << droppedPages
                << " owner " << owner);
        }
        Send(owner, msg.Release());
    }

    void BodyProvided(TCollection &collection, TPage *page) {
        if (page->Type == NTable::NPage::EPage::BTreeIndexV2) {
            Walks.IndexPagesChanged(collection.Id);
        }
        AddActivePage(page);
        CompletePageRequests(collection, page->Offset, [&] {
            return MakePageRef(page);
        });
        Evict(Cache.Insert(page));
    }

    template <class TMakePageRef>
    void CompletePageRequests(
        TCollection& collection,
        TPageOffset offset,
        const TMakePageRef& makePageRef)
    {
        auto pendingRequestsIt = collection.PendingRequests.find(offset);
        if (pendingRequestsIt == collection.PendingRequests.end()) {
            return;
        }
        for (auto &[request, index] : pendingRequestsIt->second) {
            if (request->IsResponded()) {
                continue;
            }

            auto &readyPage = request->ReadyPages[index];
            Y_DEBUG_ABORT_UNLESS(readyPage.Offset == offset);
            readyPage.Page = makePageRef();

            if (--request->PendingBlocks == 0) {
                SendResult(*request);
            }
        }
        collection.PendingRequests.erase(pendingRequestsIt);
    }

    void SendResult(TRequest &request) {
        if (request.IsResponded()) {
            return;
        }

        request.ReleaseCollection();
        TAutoPtr<NSharedCache::TEvResult> result = new NSharedCache::TEvResult(std::move(request.PageCollection), NKikimrProto::OK, request.RequestCookie);
        result->Pages = std::move(request.ReadyPages);
        result->WaitPad = std::move(request.WaitPad);

        LOG_TRACE_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Send page collection result " << result->PageCollection->Label()
            << " owner " << request.Sender
            << " class " << request.Priority
            << " pages " << result->Pages
            << " cookie " << request.EventCookie);

        Send(request.Sender, result.Release(), 0, request.EventCookie);
        Counters.PendingRequests->Dec();
        Counters.SucceedRequests->Inc();
        StatBioReqs += 1;

        request.MarkResponded();
    }

    void SendError(TRequest &request, NKikimrProto::EReplyStatus error) {
        if (request.IsResponded()) {
            return;
        }

        request.ReleaseCollection();
        TAutoPtr<NSharedCache::TEvResult> result = new NSharedCache::TEvResult(std::move(request.PageCollection), error, request.RequestCookie);
        result->WaitPad = std::move(request.WaitPad);

        LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Send page collection error " << result->PageCollection->Label()
            << " owner " << request.Sender
            << " class " << request.Priority
            << " error " << error
            << " cookie " << request.EventCookie);

        Send(request.Sender, result.Release(), 0, request.EventCookie);
        Counters.PendingRequests->Dec();
        Counters.FailedRequests->Inc();
        StatBioReqs += 1;

        request.MarkResponded();
    }

    void NotifyInMemOwner(TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection, const TVector<TPage*>& readyPages, const TActorId& owner) {
        TVector<TEvResult::TLoaded> readyLoadedPages;

        for (auto* page : readyPages) {
            if (page->State == PageStateLoaded) { // page may be evicted before NotifyInMemOwner call
                readyLoadedPages.emplace_back(page->Offset, page->Size, MakePageRef(page));
            }
        }

        if (readyLoadedPages) {
            TAutoPtr<NSharedCache::TEvResult> result = new NSharedCache::TEvResult(std::move(pageCollection), NKikimrProto::OK, 0);
            result->Pages = std::move(readyLoadedPages);
            Send(owner, result.Release(), 0, static_cast<ui64>(ERequestTypeCookie::TryKeepInMemPages));
        }
    }

    void NotifyInMemOwnerAboutError(TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection, NKikimrProto::EReplyStatus error, const TActorId& owner) {
        TAutoPtr<NSharedCache::TEvResult> result = new NSharedCache::TEvResult(std::move(pageCollection), error, 0);

        LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Send page collection error " << result->PageCollection->Label()
            << " owner " << owner
            << " class " << NBlockIO::EPriority::Bulk
            << " error " << error
            << " cookie " << static_cast<ui64>(ERequestTypeCookie::TryKeepInMemPages)
            << " (in-memory preload)");

        Send(owner, result.Release(), 0, static_cast<ui64>(ERequestTypeCookie::TryKeepInMemPages));
    }

    void SendRequest(TRequest& request, TVector<TPageLocation>&& pages, ui64 bytes, EBlockIOFetchTypeCookie cookie) {
        Y_ENSURE(request.CollectionOwner);
        ++request.CollectionOwner->InFlightFetches;
        TFetchInfo fetchInfo{ request.DataCollectionId, {} };
        for (const auto& location : pages) {
            if (location.Type == EPage::Globs) {
                Y_ENSURE(!fetchInfo.GlobsPage);
                fetchInfo.GlobsPage.Reset(
                    request.CollectionOwner->PageSet.FindPage(location.Offset));
                Y_ENSURE(fetchInfo.GlobsPage);
            }
        }
        if (request.DataCollectionId) {
            Walks.FetchStarted(request.DataCollectionId);
        }
        AddInFlyPages(pages.size(), bytes);

        // fetch cookie -> requested size
        // event cookie -> queue type
        auto* fetch = new NBlockIO::TEvFetch(
            request.Priority, request.PageCollection, std::move(pages), bytes);
        if (cookie == EBlockIOFetchTypeCookie::AsyncQueue || cookie == EBlockIOFetchTypeCookie::ScanQueue) {
            // Note: queued requests can fetch multiple times, so copy trace id
            fetch->TraceId = NWilson::TTraceId(request.TraceId);
        } else {
            fetch->TraceId = std::move(request.TraceId);            
        }
        const TActorId bioActor = NBlockIO::Start(this, request.Sender, static_cast<ui64>(cookie), fetch);
        const bool inserted = Fetches.emplace(bioActor, std::move(fetchInfo)).second;
        Y_ENSURE(inserted);
    }

    void DropCollection(TCollection &collection, NKikimrProto::EReplyStatus blobStorageError, EBlockIOFetchTypeCookie fetchType) {
        LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Drop page collection " << collection.Id
            << " error " << blobStorageError);

        // decline all pending requests
        for (auto &[_, requests] : collection.PendingRequests) {
            for (auto &[request, _] : requests) {
                SendError(*request, blobStorageError);
            }
        }
        collection.PendingRequests.clear();

        bool haveValidPages = false;
        size_t droppedPagesCount = 0;
        for (const auto &kv : collection.PageSet) {
            auto* page = kv.Get();

            Cache.Erase(page);
            page->EnsureNoCacheFlags();

            if (page->State == PageStateLoaded) {
                page->State = PageStateEvicted;
                RemoveActivePage(page);
                AddPassivePage(page);
                if (page->UnUse()) {
                    SharedCachePages->GCList->PushGC(page);
                }
            }

            if (page->State == PageStateEvicted) {
                // Evicted pages are either still used or scheduled for gc
                haveValidPages = true;
                continue;
            }

            RemoveAlivePage(page);
            page->Collection = nullptr;
            ++droppedPagesCount;
        }

        if (haveValidPages) {
            TVector<TPageOffset> dropped(Reserve(droppedPagesCount));
            for (const auto &ptr : collection.PageSet) {
                auto* page = ptr.Get();
                if (!page->Collection) {
                    dropped.push_back(page->Offset);
                }
            }
            for (auto offset : dropped) {
                collection.PageSet.ErasePage(offset);
            }
        } else {
            collection.PageSet.clear();
        }

        ActualizeCacheSizeLimit();

        if (fetchType == EBlockIOFetchTypeCookie::TryKeepInMemoryPreload) {
            for (const auto& owner : collection.InMemoryOwners) {
                // InMemoryOwners and Owners will be cleared on TEvUnregister response from tablet
                NotifyInMemOwnerAboutError(collection.PageCollection, blobStorageError, owner);
            }
        }

        Walks.DropForIndexCollection(collection.Id);

        //TODO: delete ownership of dropping page collection

        TryDropExpiredCollection(collection);
    }

    void TryMoveToRegularCache(TCollection& collection, const TActorId& owner) {
        if (!collection.InMemoryOwners.erase(owner)) {
            return;
        }
        if (collection.InMemoryOwners) {
            return;
        }

        LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Change mode of page collection " << collection.Id
            << " to " << ECacheMode::Regular);
        Y_ENSURE(TargetInMemoryBytes >= collection.TotalSize);
        TargetInMemoryBytes -= collection.TotalSize;
        Counters.TargetInMemoryBytes->Set(TargetInMemoryBytes);

        ui64 bytesToMove = 0;
        for (const auto& ptr : collection.PageSet) {
            if (ptr->CacheMode == ECacheMode::TryKeepInMemory) {
                bytesToMove += TPageTraits::GetSize(ptr.Get());
            }
        }
        Y_ENSURE(AliveInMemoryBytes >= bytesToMove);
        AliveInMemoryBytes -= bytesToMove;
        ActualizeCacheSizeLimit();

        const TLogoBlobID pageCollectionId = collection.Id;
        PendingInMemoryPages.erase(pageCollectionId);
        // TODO: move pages async and batched
        for (const auto& ptr : collection.PageSet) {
            TryChangeCacheMode(ptr.Get(), ECacheMode::Regular);
        }

        Evict(Cache.EnsureLimits());
        // Walk cancellation can pump the request queues and expire this collection
        Walks.DropIndexOnlyWalks(pageCollectionId);
    }

    void TryMoveToTryKeepInMemoryCache(
        TCollection& collection,
        const TActorId& owner,
        TConstArrayRef<NPageCollection::TBtreeSeed> seeds)
    {
        const auto& pageCollection = collection.PageCollection;
        if (collection.InMemoryOwners) {
            if (collection.InMemoryOwners.insert(owner).second) {
                // new owner for already in-memory collection
                TVector<TPage*> loadedPages;
                for (const auto& ptr : collection.PageSet) {
                    auto* page = ptr.Get();
                    if (page->CacheMode != ECacheMode::TryKeepInMemory) {
                        continue;
                    }
                    switch (page->State) {
                    case PageStateLoaded:
                        loadedPages.push_back(page);
                        break;
                    case PageStateEvicted:
                        // also we need to notify about pages that can be reloaded
                        if (ActiveInMemoryBytes + TPageTraits::GetSize(page) <= GetInMemoryLimitBytes()
                            && CanReloadEvictedPage(page)) {
                            ReloadEvictedPage(page, false);
                            loadedPages.push_back(page);
                        }
                        break;
                    }
                }

                if (loadedPages) {
                    NotifyInMemOwner(pageCollection, loadedPages, owner);
                }
            }
            return;
        }

        const bool inserted = collection.InMemoryOwners.insert(owner).second;
        Y_ENSURE(inserted);

        bool hasV1 = false;
        bool hasV2 = false;
        for (const auto& seed : seeds) {
            if (seed.IndexCollectionId == collection.Id) {
                hasV1 |= seed.Version == NPageCollection::TBtreeSeed::EVersion::V1;
                hasV2 |= seed.Version == NPageCollection::TBtreeSeed::EVersion::V2;
            }
        }
        collection.SkipV1IndexPreload = hasV2 && !hasV1;

        Walks.RestartForIndexCollection(collection.Id);

        LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Change mode of page collection " << collection.Id
            << " to " << ECacheMode::TryKeepInMemory);
        TargetInMemoryBytes += collection.TotalSize;
        Counters.TargetInMemoryBytes->Set(TargetInMemoryBytes);

        // Reserve only the pages that will change tiers.
        ui64 regularBytesMovingToInMemory = 0;
        for (const auto& ptr : collection.PageSet) {
            if (ptr->CacheMode != ECacheMode::TryKeepInMemory && collection.CanPreload(ptr->Type)) {
                const ui64 pageSize = TPageTraits::GetSize(ptr.Get());
                AliveInMemoryBytes += pageSize;
                if (ptr->State == PageStateLoaded) {
                    regularBytesMovingToInMemory += pageSize;
                }
            }
        }
        ActualizeCacheSizeLimit(regularBytesMovingToInMemory);

        TVector<TPage*> loadedPages;
        auto& pagesToLoad = PendingInMemoryPages[collection.Id];
        auto processPage = [&](TPage* page) {
            TryChangeCacheMode(page, ECacheMode::TryKeepInMemory);

            switch (page->State) {
            case PageStateLoaded:
                loadedPages.push_back(page);
                break;
            case PageStateEvicted:
                if (CanReloadEvictedPage(page)) {
                    ReloadEvictedPage(page);
                    loadedPages.push_back(page);
                }
                break;
            }
        };

        bool hasSkippedPages = false;
        for (const auto& pageId : xrange(pageCollection->MetaPages())) {
            auto type = static_cast<NTable::NPage::EPage>(pageCollection->Page(pageId).Type);
            hasSkippedPages |= type == NTable::NPage::EPage::Skip;
            if (!collection.CanPreload(type)) {
                continue;
            }

            auto location = pageCollection->GetLocation(pageId);
            if (auto* page = collection.PageSet.FindPage(location.Offset)) {
                processPage(page);
            } else {
                pagesToLoad.emplace(location);
            }
        }

        // Hidden pages use Skip entries, including collections where Total() > MetaPages().
        if (hasSkippedPages) {
            // A Skip entry can hide even one page, when Total() still equals MetaPages().
            for (const auto& ptr : collection.PageSet) {
                auto* page = ptr.Get();
                if (page->CacheMode != ECacheMode::TryKeepInMemory
                    && collection.CanPreload(page->Type))
                {
                    processPage(page);
                }
            }
        }

        LOG_TRACE_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Try move collection " << collection.Id
                << " in memory, total pages: " << pageCollection->Total() << " (" << HumanReadableBytes(collection.TotalSize) << "), "
                << "pages already loaded: " << loadedPages.size());

        if (loadedPages) {
            NotifyInMemOwner(pageCollection, loadedPages, owner);
        }

        Evict(Cache.EnsureLimits());
    }

    // Ordinary background pages of a regular collection, sent through the async queue.
    void FetchIndexLevelInQueue(
        TCollection& collection, TVector<TPageLocation>&& locations, const TLogoBlobID& walkCollectionId) {
        auto request = MakeIntrusive<TRequest>();
        request->Label = collection.Id;
        request->PageCollection = collection.PageCollection;
        collection.AddRequest(*request);
        request->Priority = NBlockIO::EPriority::Bkgr;
        request->DataCollectionId = walkCollectionId;
        if (collection.InMemoryOwners) {
            request->Sender = *collection.InMemoryOwners.begin();
        } else if (collection.Owners) {
            request->Sender = *collection.Owners.begin();
        } else if (const auto* dataCollection = Collections.FindPtr(walkCollectionId);
                   dataCollection && dataCollection->Owners)
        {
            request->Sender = *dataCollection->Owners.begin();
        }

        // No result is expected: the queue only sends the pages and bounds what is in flight.
        for (const auto& location : locations) {
            auto* page = EnsurePage(collection, location, ECacheMode::Regular);
            page->State = PageStatePendingWalk;
            request->QueuePagesToRequest.push_back(location.Offset);
        }

        AsyncRequests.Requests[request->Sender].push_back(request);
        RequestFromQueue(AsyncRequests);
    }

    // The cache only enumerates the pages of a sticky collection, the owner fetches and keeps them.
    void SendStickyCollectionPages(
        TCollection& collection, const TActorId& owner, const TVector<TPageLocation>& locations) {
        if (!collection.Owners.contains(owner)) {
            return;
        }

        auto send = [&](auto first, auto last) {
            if (first == last) {
                return;
            }

            TVector<TPageLocation> batch(first, last);
            Send(owner, new NSharedCache::TEvStickyCollectionPages(collection.Id, batch));
        };

        for (auto it = locations.begin(); it != locations.end(); ) {
            auto last = it + Min<size_t>(TEvStickyCollectionPages::MaxBatchLocations, locations.end() - it);
            send(it, last);
            it = last;
        }
    }

    void TryLoadInMemoryCollections(bool allowPreloadEviction) {
        if (PendingInMemoryPages.empty()) {
            return;
        }

        const ui64 cacheLimit = Cache.GetLimit();
        const ui64 preloadRoom = GetInMemoryPreloadRoomBytes();
        ui64 room = Min(cacheLimit - Min(cacheLimit, GetStatAllBytes()), preloadRoom);

        while (PendingInMemoryPages) {
            auto it = PendingInMemoryPages.begin();

            const TLogoBlobID collectionId = it->first;
            auto& pagesToLoad = it->second;

            auto* collection = Collections.FindPtr(collectionId);
            if (!collection) {
                PendingInMemoryPages.erase(it);
                continue;
            }

            // any owner is suitable for reporting BIO stats
            auto ownersIt = collection->InMemoryOwners.begin();
            Y_ENSURE(ownersIt != collection->InMemoryOwners.end());
            const auto& owner = *ownersIt;

            TVector<TPageLocation> pagesToRequest;
            ui64 pagesToRequestBytes = 0;
            while (pagesToLoad) {
                auto locationIt = pagesToLoad.begin();
                const auto& location = *locationIt;

                auto* page = EnsurePage(*collection, location, ECacheMode::TryKeepInMemory);
                if (page->State == PageStateNo) {
                    const ui64 pageBytes = TPageTraits::GetSize(page);
                    if (allowPreloadEviction) {
                        // Only the first missing page can reserve space before any preload is batched
                        allowPreloadEviction = false;
                        if (pageBytes > room && pageBytes <= preloadRoom) {
                            EvictCachePages(pageBytes);
                            room =
                                Min(cacheLimit - Min(cacheLimit, GetStatAllBytes()), preloadRoom);
                        }
                    }
                    if (pageBytes > room) {
                        RemoveAlivePage(page);
                        collection->PageSet.ErasePage(page->Offset);
                        break;
                    }
                    room -= pageBytes;
                    page->State = PageStateRequestedAsync;
                    pagesToRequest.push_back(location);
                    pagesToRequestBytes += page->Size;
                    InFlyInMemoryBytes += pageBytes;
                }

                pagesToLoad.erase(locationIt);
            }

            LOG_TRACE_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE,
                "Try load in-memory collection " << collection->Id << ", "
                                                 << "total pages: " << collection->PageCollection->Total() << " ("
                                                 << HumanReadableBytes(collection->TotalSize) << "), "
                                                 << "pages to request: " << pagesToRequest.size() << " ("
                                                 << HumanReadableBytes(pagesToRequestBytes) << ", "
                                                 << "remain pages in queue: " << pagesToLoad.size());

            if (pagesToRequest) {
                TRequest request;
                request.PageCollection = collection->PageCollection;
                collection->AddRequest(request);
                request.Sender = owner;
                request.Priority = NBlockIO::EPriority::Bulk;
                LOG_TRACE_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Request page collection " << request.PageCollection->Label()
                    << " owner " << owner
                    << " class " << request.Priority
                    << " pages " << pagesToRequest);

                SendRequest(request, std::move(pagesToRequest), pagesToRequestBytes, EBlockIOFetchTypeCookie::TryKeepInMemoryPreload);
            }

            // some pages out of limit, try continue loading on next call
            if (pagesToLoad) {
                break;
            }

            PendingInMemoryPages.erase(it);
        }

        LOG_TRACE_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Remain in-memory collections to load: " << PendingInMemoryPages.size());
    }

    // Callers adjust AliveInMemoryBytes before moving pages to reserve capacity for the new tier.
    void TryChangeCacheMode(TPage* page, ECacheMode targetMode) {
        if (page->CacheMode != targetMode) {
            switch (page->State) {
            case PageStateLoaded:
                Cache.Erase(page);
                page->EnsureNoCacheFlags();
                RemoveActivePage(page);
                page->CacheMode = targetMode;
                AddActivePage(page);
                Evict(Cache.Insert(page));
                break;
            default:
                page->CacheMode = targetMode;
                break;
            }
        }
    }

    void Evict(TIntrusiveList<TPage>&& pages) {
        size_t evictedPages = 0;
        ui64 evictedBytes = 0;
        while (!pages.Empty()) {
            TPage* page = pages.PopFront();
            auto pageSize = TPageTraits::GetSize(page);

            page->EnsureNoCacheFlags();

            Y_DEBUG_ABORT_UNLESS(page->State == PageStateLoaded);
            page->State = PageStateEvicted;

            RemoveActivePage(page);
            AddPassivePage(page);
            if (page->UnUse()) {
                SharedCachePages->GCList->PushGC(page);
            }

            ++evictedPages;
            evictedBytes += pageSize;
        }

        if (evictedPages) {
            Counters.EvictedPages->Add(evictedPages);
            Counters.EvictedBytes->Add(evictedBytes);
        }
    }

    void EvictNow(TPage* page, THashSet<TCollection*>& recheck) {
        auto pageSize = TPageTraits::GetSize(page);
        page->EnsureNoCacheFlags();

        Y_DEBUG_ABORT_UNLESS(page->State == PageStateLoaded);
        page->State = PageStateEvicted;

        RemoveActivePage(page);
        AddPassivePage(page);
        if (page->UnUse()) {
            TryDrop(page, recheck);
        }

        Counters.EvictedPages->Inc();
        Counters.EvictedBytes->Add(pageSize);
    }

    void Handle(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr& ev, const TActorContext& ctx) {
        const auto& record = ev->Get()->Record;

        {
            auto config = ResolveSharedCacheConfig(record.GetConfig(), AppData(ctx));
            SanitizeInMemoryRatio(config, Config.GetTryKeepInMemoryMaxRatio(), ctx);
            LOG_NOTICE_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Update config " << config.ShortDebugString());
            Config.Swap(&config);
        }

        ActualizeCacheSizeLimit();

        AsyncRequests.Limit = Config.GetAsyncQueueInFlyLimit();
        ScanRequests.Limit = Config.GetScanQueueInFlyLimit();
    }

    ui64 GetLoadInFlyBodyBytes() const {
        return StatLoadInFlyBytes - sizeof(TPage) * StatLoadInFlyPages;
    }

    ui64 GetStatAllBytes() const {
        const ui64 pages = StatActiveBytes + StatPassiveBytes + StatLoadInFlyBytes;
        return pages + Min(StatMetadataBytes, Max<ui64>() - pages);
    }

    static ui64 GetPageCharge(const TPage* page) {
        return sizeof(TPage) + (page->BodyAccountedAsMetadata ? 0 : page->Size);
    }

    void SetGlobsBodyAccountedAsMetadata(TPage& page, bool accountedAsMetadata) {
        Y_DEBUG_ABORT_UNLESS(page.State == PageStateLoaded || page.State == PageStateEvicted);
        const bool active = page.State == PageStateLoaded;
        auto& bytes = active ? StatActiveBytes : StatPassiveBytes;
        const auto& counter = active ? Counters.ActiveBytes : Counters.PassiveBytes;
        if (accountedAsMetadata) {
            Y_DEBUG_ABORT_UNLESS(!page.BodyAccountedAsMetadata);
            Y_ENSURE(bytes >= page.Size);
            bytes -= page.Size;
            counter->Sub(page.Size);
        } else {
            Y_DEBUG_ABORT_UNLESS(page.BodyAccountedAsMetadata);
            bytes += page.Size;
            counter->Add(page.Size);
        }
        page.BodyAccountedAsMetadata = accountedAsMetadata;
    }

    inline void AddActivePage(const TPage* page) {
        const ui64 charge = GetPageCharge(page);
        StatActiveBytes += charge;
        Counters.ActivePages->Inc();
        Counters.ActiveBytes->Add(charge);
        if (page->CacheMode == ECacheMode::TryKeepInMemory) {
            const auto pageSize = TPageTraits::GetSize(page);
            ActiveInMemoryBytes += pageSize;
            Counters.ActiveInMemoryBytes->Add(pageSize);
        }
    }

    inline void RemoveActivePage(const TPage* page) {
        const ui64 charge = GetPageCharge(page);
        Y_ENSURE(StatActiveBytes >= charge);
        StatActiveBytes -= charge;
        Counters.ActivePages->Dec();
        Counters.ActiveBytes->Sub(charge);
        if (page->CacheMode == ECacheMode::TryKeepInMemory) {
            const auto pageSize = TPageTraits::GetSize(page);
            Y_ENSURE(ActiveInMemoryBytes >= pageSize);
            ActiveInMemoryBytes -= pageSize;
            Counters.ActiveInMemoryBytes->Sub(pageSize);
        }
    }

    inline void AddPassivePage(const TPage* page) {
        const ui64 pageSize = GetPageCharge(page);
        StatPassiveBytes += pageSize;
        Counters.PassivePages->Inc();
        Counters.PassiveBytes->Add(pageSize);
    }

    inline void RemovePassivePage(const TPage* page) {
        const ui64 pageSize = GetPageCharge(page);
        Y_ENSURE(StatPassiveBytes >= pageSize);
        StatPassiveBytes -= pageSize;
        Counters.PassivePages->Dec();
        Counters.PassiveBytes->Sub(pageSize);
    }

    inline void AddInFlyPages(ui64 count, ui64 size) {
        ui64 totalBytes = size + sizeof(TPage) * count;
        StatLoadInFlyBytes += totalBytes;
        StatLoadInFlyPages += count;
        Counters.LoadInFlyPages->Add(count);
        Counters.LoadInFlyBytes->Add(totalBytes);
    }

    inline void RemoveInFlyPages(ui64 count, ui64 size) {
        ui64 totalBytes = size + sizeof(TPage) * count;
        Y_ENSURE(StatLoadInFlyPages >= count);
        Y_ENSURE(GetLoadInFlyBodyBytes() >= size);
        StatLoadInFlyBytes -= totalBytes;
        StatLoadInFlyPages -= count;
        Counters.LoadInFlyPages->Sub(count);
        Counters.LoadInFlyBytes->Sub(totalBytes);
    }

    inline void AddAlivePage(const TPage* page) {
        auto pageSize = TPageTraits::GetSize(page);
        Y_ENSURE(page->Collection);
        page->Collection->AliveBytes += pageSize;
        if (page->CacheMode == NTable::NPage::ECacheMode::TryKeepInMemory) {
            AliveInMemoryBytes += pageSize;
        }
    }

    inline void RemoveAlivePage(const TPage* page) {
        auto pageSize = TPageTraits::GetSize(page);
        Y_ENSURE(page->Collection);
        Y_ENSURE(page->Collection->AliveBytes >= pageSize);
        page->Collection->AliveBytes -= pageSize;
        if (page->CacheMode == NTable::NPage::ECacheMode::TryKeepInMemory) {
            Y_ENSURE(AliveInMemoryBytes >= pageSize);
            AliveInMemoryBytes -= pageSize;
        }
    }

public:
    TSharedPageCache(const TSharedCacheConfig& config, const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters)
        : Config(config)
        , Counters(counters)
        , Cache(config.GetMemoryLimit())
    {
        AsyncRequests.Limit = Config.GetAsyncQueueInFlyLimit();
        ScanRequests.Limit = Config.GetScanQueueInFlyLimit();
    }

    void Bootstrap(const TActorContext& ctx) {
        SanitizeInMemoryRatio(Config, TSharedCacheConfig::default_instance().GetTryKeepInMemoryMaxRatio(), ctx);
        LOG_NOTICE_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Bootstrap with config " << Config.ShortDebugString());

        MemLimitBytes = Config.HasMemoryLimit()
            ? Config.GetMemoryLimit()
            : 128_MB; // soon will be updated by MemoryController
        ActualizeCacheSizeLimit();
        
        Send(NMemory::MakeMemoryControllerId(), new NMemory::TEvConsumerRegister(NMemory::EMemoryConsumerKind::SharedCache, Cache.GetLimit(), GetLimitCeiling()));

        Send(NConsole::MakeConfigsDispatcherID(SelfId().NodeId()),
            new NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest({
                NKikimrConsole::TConfigItem::BootstrapConfigItem, NKikimrConsole::TConfigItem::SharedCacheConfigItem}));

        Become(&TThis::StateFunc);

        ScheduleGC();
    }

    STFUNC(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NSharedCache::TEvAttach, Handle);
            HFunc(NSharedCache::TEvSaveCompactedPages, Handle);
            HFunc(NSharedCache::TEvRequest, Handle);
            HFunc(NSharedCache::TEvSync, Handle);
            HFunc(NSharedCache::TEvUnregister, Handle);
            HFunc(NSharedCache::TEvDetach, Handle);

            HFunc(NBlockIO::TEvData, Handle);
            HFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);
            HFunc(TKikimrEvents::TEvWakeup, Wakeup);
            CFunc(TEvents::TSystem::PoisonPill, TakePoison);

            HFunc(NMemory::TEvConsumerRegistered, Handle);
            HFunc(NMemory::TEvConsumerLimit, Handle);
        }

        // Advance is a no-op without new work; FinishReady only checks runs whose state changed.
        // This ordering is load-bearing: walks parse arrivals before GC and may become Draining
        // after queueing data pages; the loader must submit those pages before completion is checked.
        if (Walks.HasActiveWalks()) {
            Walks.Advance();
        }
        const bool incrementalRegularTrim =
            Config.GetMaxLimitDecreaseStepBytes() && PendingRegularBytesToKeep != Max<ui64>();
        const bool allowPreloadEviction = !LimitDecreaseScheduled && !incrementalRegularTrim;
        DoGC();
        TryLoadInMemoryCollections(allowPreloadEviction);
        if (Walks.HasActiveWalks()) {
            Walks.FinishReady();
        }

        Counters.MetadataBytes->Set(StatMetadataBytes);
        const ui64 usedBytes = GetStatAllBytes();
        Counters.UsedBytes->Set(usedBytes);
        if (MemoryConsumer) {
            MemoryConsumer->SetLimitCeiling(GetLimitCeiling());
            MemoryConsumer->SetReport(
                {
                    .Used = usedBytes,
                    .Demand = usedBytes,
                    .Reclaimable = StatActiveBytes,
                    .MetadataBytes = StatMetadataBytes,
                    .ActivePagesReservationPercent = Config.GetActivePagesReservationPercent(),
                    .LimitCap = Config.HasMemoryLimit() ? Config.GetMemoryLimit() : Max<ui64>(),
                    .IntentBytes = GetLoadInFlyBodyBytes(),
                });
        }
    }

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SAUSAGE_CACHE;
    }
};
}

IActor* CreateSharedPageCache(
    const TSharedCacheConfig& config,
    const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters
) {
    return new TSharedPageCache(config,
        GetServiceCounters(counters, "tablets")->GetSubgroup("type", "S_CACHE"));
}

}

template<> inline
void Out<TVector<ui32>>(IOutputStream& o, const TVector<ui32> &vec) {
    o << "[ ";
    for (const auto &x : vec)
        o << x << ' ';
    o << "]";
}

template<> inline
void Out<TVector<NKikimr::NSharedCache::TPageOffset>>(IOutputStream& o, const TVector<NKikimr::NSharedCache::TPageOffset> &vec) {
    o << "[ ";
    for (const auto &x : vec)
        o << x << ' ';
    o << "]";
}

template<> inline
void Out<TDeque<ui32>>(IOutputStream& o, const TDeque<ui32> &vec) {
    o << "[ ";
    for (const auto &x : vec)
        o << x << ' ';
    o << "]";
}

template<> inline
void Out<THashSet<ui32>>(IOutputStream& o, const THashSet<ui32> &vec) {
    o << "[ ";
    for (const auto &x : vec)
        o << x << ' ';
    o << "]";
}

template<> inline
void Out<TVector<NKikimr::NSharedCache::TEvResult::TLoaded>>(IOutputStream& o, const TVector<NKikimr::NSharedCache::TEvResult::TLoaded> &vec) {
    o << "[ ";
    for (const auto &x : vec)
        o << x.Offset << ' ';
    o << "]";
}

template<> inline
void Out<TVector<NKikimr::NPageCollection::TLoadedPage>>(IOutputStream& o, const TVector<NKikimr::NPageCollection::TLoadedPage> &vec) {
    o << "[ ";
    for (const auto &x : vec)
        o << x.Location << ' ';
    o << "]";
}

template<> inline
void Out<TVector<NKikimr::NPageCollection::TLoadedPageData>>(IOutputStream& o, const TVector<NKikimr::NPageCollection::TLoadedPageData> &vec) {
    o << "[ ";
    for (const auto &x : vec)
        o << x.Offset << ' ';
    o << "]";
}

template<> inline
void Out<TVector<TIntrusivePtr<NKikimr::NSharedCache::TPage>>>(IOutputStream& o, const TVector<TIntrusivePtr<NKikimr::NSharedCache::TPage>> &vec) {
    o << "[ ";
    for (const auto &x : vec)
        o << x->Offset << ' ';
    o << "]";
}
