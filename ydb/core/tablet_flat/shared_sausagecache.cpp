#include "flat_bio_actor.h"
#include "flat_bio_events.h"
#include "flat_page_blobs.h"
#include "flat_sausage_packet.h"
#include "shared_cache_events.h"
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
#include <util/generic/scope.h>
#include <util/generic/set.h>

#include <typeinfo>

namespace NKikimr::NSharedCache {

using namespace NTabletFlatExecutor;

::NFormatPrivate::THumanReadableSize HumanReadableBytes(ui64 bytes) {
    return HumanReadableSize(bytes, SF_BYTES);
}

struct TRequest : public TSimpleRefCount<TRequest>, public TIntrusiveListItem<TRequest> {
    bool IsResponded() const {
        return !Sender;
    }

    void MarkResponded() {
        Sender = {};
    }

    TLogoBlobID Label;
    TActorId Sender;
    NBlockIO::EPriority Priority;
    TIntrusiveConstPtr<NPageCollection::IPageCollection> PageCollection;
    ui64 EventCookie = 0;
    ui64 RequestCookie = 0;
    ui64 PendingBlocks = 0;
    TVector<TEvResult::TLoaded> ReadyPages;
    TDeque<TPageId> QueuePagesToRequest; // FIXME: store first pending page index
    TIntrusivePtr<NPageCollection::TPagesWaitPad> WaitPad;
    NWilson::TTraceId TraceId;
};

// pending request, index in ready blocks for page
using TPendingRequests = THashMap<TIntrusivePtr<TRequest>, ui32>;

struct TCollection {
    TLogoBlobID Id;
    TIntrusiveConstPtr<NPageCollection::IPageCollection> Descriptor;
    TPageId GlobsPageId = Max<TPageId>();
    size_t InFlightFetches = 0;
    TSet<TActorId> InMemoryOwners;
    TSet<TActorId> Owners;
    TPageMap<TIntrusivePtr<TPage>> PageMap;
    ui64 TotalSize;
    TMap<TPageId, TPendingRequests> PendingRequests;
    TDeque<TPageId> DroppedPages;

    ECacheMode GetCacheMode() {
        return InMemoryOwners ? ECacheMode::TryKeepInMemory : ECacheMode::Regular;
    }
};

struct TPageTraits {
    struct TPageKey {
        TLogoBlobID LogoBlobID;
        ui32 PageId;
    };
    
    static ui64 GetSize(const TPage* page) {
        return sizeof(TPage) + page->Size;
    }

    static TPageKey GetKey(const TPage* page) {
        return {page->Collection->Id, page->PageId};
    }

    static size_t GetHash(const TPageKey& key) {
        return MultiHash(key.LogoBlobID.Hash(), key.PageId);
    }

    static TString ToString(const TPageKey& key) {
        return TStringBuilder() << "LogoBlobID: " << key.LogoBlobID.ToString() << " PageId: " << key.PageId;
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

class TSharedPageCache : public TActorBootstrapped<TSharedPageCache> {
    using ELnLev = NUtil::ELnLev;

    TActorId Owner;
    TIntrusivePtr<NMemory::IMemoryConsumer> MemoryConsumer;
    NSharedCache::TSharedCachePages* SharedCachePages;
    TSharedCacheConfig Config;
    TSharedPageCacheCounters Counters;

    THashMap<TLogoBlobID, TCollection> Collections;
    struct TFetchInfo {
        TLogoBlobID CollectionId;
        TIntrusivePtr<TPage> GlobsPage;
    };

    THashMap<TActorId, TFetchInfo> Fetches;
    THashMap<TLogoBlobID, TSet<TPageId>> PendingInMemoryPages;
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
    ui64 AliveInMemoryBytes =
        0; // Active, passive and in-flight pages assigned to the in-memory tier
    ui64 ActiveInMemoryBytes = 0;
    ui64 InFlyInMemoryBytes = 0;

    // True if after a large drop in target cache limit, we couldn't decrease it right away
    // and yielded to process other events.
    bool LimitDecreaseScheduled = false;

    ui64 GetTargetCacheLimitBytes() const {
        if (Config.HasMemoryLimit()) {
            return Min(MemLimitBytes, Config.GetMemoryLimit());
        }
        return MemLimitBytes;
    }

    ui64 GetInMemoryLimitBytes() {
        ui64 remainInFlyLimit = Config.GetInMemoryInFlyLimit() > InFlyInMemoryBytes ? Config.GetInMemoryInFlyLimit() - InFlyInMemoryBytes : 0;
        return Min(AliveInMemoryBytes + remainInFlyLimit, TargetInMemoryBytes);
    }

    // Reloading into a full tier would evict another page, and the two would trade places forever.
    bool InMemoryTierHasRoomFor(ui64 pageSize) const {
        const ui32 tier = static_cast<ui32>(NTable::NPage::ECacheMode::TryKeepInMemory);
        return Cache.GetTierSize(tier) + pageSize <= Cache.GetTierLimit(tier);
    }

    ui64 InMemoryTierRoomBytes() const {
        const ui32 tier = static_cast<ui32>(ECacheMode::TryKeepInMemory);
        const ui64 limit = Cache.GetTierLimit(tier);
        const ui64 size = Cache.GetTierSize(tier);
        return limit > size ? limit - size : 0;
    }

    ui64 GetInMemoryPreloadRoomBytes() const {
        const ui64 room = Min(Config.GetInMemoryInFlyLimit(), InMemoryTierRoomBytes());
        return room - Min(room, InFlyInMemoryBytes);
    }

    // An evicted page may be reloaded only when its tier can take it, whatever the call site.
    bool CanReloadEvictedPage(const TPage* page) const {
        if (page->Collection && GetGlobsMetadata(*page->Collection, page->PageId)) {
            return false;
        }
        return page->CacheMode != ECacheMode::TryKeepInMemory || InMemoryTierHasRoomFor(TPageTraits::GetSize(page));
    }

    void ActualizeCacheSizeLimit() {
        Counters.ConfigLimitBytes->Set(Config.HasMemoryLimit() ? Config.GetMemoryLimit() : 0);

        const ui64 currentLimit = Cache.GetLimit();
        const ui64 targetLimit = GetTargetCacheLimitBytes();
        const ui64 decreaseStep = Config.GetMaxLimitDecreaseStepBytes();
        ui64 newLimit;
        if (targetLimit >= currentLimit) {
            // Limit increased, no problem, do it right away.
            newLimit = targetLimit;
        } else if (LimitDecreaseScheduled) {
            // Limit decreased, but we can't update it yet.
            newLimit = currentLimit;
        } else if (!decreaseStep || currentLimit - targetLimit <= decreaseStep) {
            // Apply the target immediately when stepwise decreases are disabled or unnecessary.
            newLimit = targetLimit;
        } else {
            // A large decrease in target limit, decrease the current limit for a bit
            // and schedule another decrease after we process the current event queue.
            newLimit = currentLimit - decreaseStep;
            LimitDecreaseScheduled = true;
            Send(SelfId(), new TKikimrEvents::TEvWakeup(static_cast<ui64>(EWakeupTag::DoLimitDecrease)));
        }

        // limit of cache depends only on config and mem because passive pages may go in and out arbitrary
        // we may have some passive bytes, so if we fully fill this Cache we may exceed the limit
        // because of that DoGC should be called to ensure limits
        Cache.UpdateLimit(newLimit, GetInMemoryLimitBytes());
        Counters.ActiveLimitBytes->Set(newLimit);
    }

    void DoGC() {
        // maybe we already have enough useless pages
        // update StatActiveBytes + StatPassiveBytes
        ProcessGCList();
        EvictCachePages(0);
    }

    bool CanEvictRegularForPreload(ui64 usageLimit, ui64 reservation) const {
        const ui64 retainedBytes = Max(reservation, ActiveInMemoryBytes + StatMetadataBytes);
        if (!Cache.GetTierSize(static_cast<ui32>(ECacheMode::Regular))
            || usageLimit < retainedBytes) {
            return false;
        }
        const ui64 room = usageLimit - retainedBytes;
        return StatPassiveBytes <= room && StatLoadInFlyBytes <= room - StatPassiveBytes;
    }

    void EvictCachePages(ui64 preloadHeadroom) {
        const ui64 cacheLimit = Cache.GetLimit();
        const ui64 configActiveReservedBytes = NMemory::GetActivePagesReservationBytes(
            cacheLimit, Config.GetActivePagesReservationPercent());
        const ui64 preloadUsageLimit = cacheLimit - Min(cacheLimit, preloadHeadroom);

        THashSet<TCollection*> recheck;
        ui64 evictedBytes = 0;
        ui64 evictedInMemoryBytes = 0;
        while (true) {
            const ui64 usage = GetStatAllBytes();
            const bool overLimit = !preloadHeadroom
                && usage > cacheLimit
                && StatActiveBytes + StatMetadataBytes > configActiveReservedBytes;
            const bool preloadNeedsRoom = preloadHeadroom
                && usage > preloadUsageLimit
                && CanEvictRegularForPreload(preloadUsageLimit, configActiveReservedBytes);
            if (!overLimit && !preloadNeedsRoom) {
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

    void Registered(TActorSystem *sys, const TActorId &owner) {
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

    TCollection& AttachCollection(
        TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection,
        const TActorId& owner)
    {
        const auto pageCollectionId = pageCollection->Label();
        TCollection& collection = EnsureCollection(pageCollection, owner);
        const bool sameDescriptor =
            collection.Descriptor && CanReuseDescriptor(*collection.Descriptor, *pageCollection);
        if (!sameDescriptor) {
            SetDescriptor(collection, std::move(pageCollection));
        }

        const bool wasDetached = collection.Owners.empty();
        if (collection.Owners.insert(owner).second) {
            if (wasDetached) {
                UpdateDetachedCollectionStats(collection, -1);
            }
            LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Add page collection " << pageCollectionId
                << " owner " << owner);
            auto ownerIt = Owners.find(owner);
            if (ownerIt == Owners.end()) {
                ownerIt = Owners.emplace(owner, THashMap<TCollection*, TIntrusiveList<TRequest>>()).first;
                Counters.Owners->Inc();
            }
            auto emplaced = ownerIt->second.emplace(&collection, TIntrusiveList<TRequest>()).second;
            Y_ENSURE(emplaced);
            Counters.PageCollectionOwners->Inc();
        }

        if (!sameDescriptor) {
            PromoteGlobsMetadata(collection);
        }
        return collection;
    }

    static const NTable::NPage::TExtBlobs* GetGlobsDescriptor(const TCollection& collection) {
        const auto* blobs =
            dynamic_cast<const NTable::NPage::TExtBlobs*>(collection.Descriptor.Get());
        return blobs && blobs->Origin ? blobs : nullptr;
    }

    const NTable::NPage::TExtBlobs* FindGlobsMetadata(const TCollection& source) const {
        if (source.Id.Cookie() == TLogoBlobID::MaxCookie) {
            return nullptr;
        }
        const auto label = NTable::NPage::TExtBlobs::CollectionLabel(source.Id);
        const auto* collection = Collections.FindPtr(label);
        const auto* blobs = collection ? GetGlobsDescriptor(*collection) : nullptr;
        return blobs && blobs->Origin->CollectionId == source.Id ? blobs : nullptr;
    }

    const NTable::NPage::TExtBlobs* GetGlobsMetadata(const TCollection& source, TPageId pageId)
        const {
        return source.GlobsPageId == pageId ? FindGlobsMetadata(source) : nullptr;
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

    TSharedPageRef GetGlobsPageRef(TPage& page, const NTable::NPage::TExtBlobs& blobs) {
        if (!page.HasMissingBody()) {
            TryShareGlobsBody(page, blobs.Raw);
            return TSharedPageRef::MakeUsed(&page, SharedCachePages->GCList);
        }

        page.ProvideBody(blobs.Raw);
        page.State = PageStateEvicted;
        page.BodyAccountedAsMetadata = true;
        AddPassivePage(&page);
        auto ref = TSharedPageRef::MakeUsed(&page, SharedCachePages->GCList);
        // The reply owns the use until the reader releases the passive page
        const bool needsGc = page.UnUse();
        Y_DEBUG_ABORT_UNLESS(!needsGc);
        return ref;
    }

    void PromoteGlobsMetadata(TCollection& collection) {
        auto* source = &collection;
        const auto* blobs = GetGlobsDescriptor(collection);
        if (blobs) {
            source = Collections.FindPtr(blobs->Origin->CollectionId);
        } else {
            blobs = FindGlobsMetadata(collection);
        }
        if (!source || !source->Descriptor || !blobs) {
            return;
        }

        const auto pageId = blobs->Origin->PageId;
        const auto info = source->Descriptor->Page(pageId);
        Y_ENSURE(info.Type == ui32(EPage::Globs) && info.Size == blobs->Raw.size());
        source->GlobsPageId = pageId;
        if (auto* page = source->PageMap[pageId].Get()) {
            if (page->HasMissingBody()) {
                CompletePageRequests(*source, pageId, [&] {
                    return GetGlobsPageRef(*page, *blobs);
                });
                if (page->HasMissingBody()) {
                    // When every waiter canceled, retire the page without materializing its body
                    RemoveAlivePage(page);
                    Y_ENSURE(source->PageMap.erase(pageId));
                    TryDropExpiredCollection(*source);
                }
            } else if (!TryShareGlobsBody(*page, blobs->Raw) && page->State == PageStateLoaded) {
                THashSet<TCollection*> recheck;
                Cache.Erase(page);
                EvictNow(page, recheck);
                CheckExpiredCollections(std::move(recheck));
            }
        }
    }

    void Handle(NSharedCache::TEvAttach::TPtr &ev, const TActorContext& ctx) {
        NSharedCache::TEvAttach *msg = ev->Get();
        const auto pageCollectionId = msg->PageCollection->Label();

        LOG_DEBUG_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Attach page collection " << pageCollectionId
            << " owner " << ev->Sender
            << " cache mode " << msg->CacheMode);

        TCollection& collection = AttachCollection(std::move(msg->PageCollection), ev->Sender);
        switch (msg->CacheMode) {
        case ECacheMode::Regular:
            TryMoveToRegularCache(collection, ev->Sender);
            break;
        case ECacheMode::TryKeepInMemory:
            TryMoveToTryKeepInMemoryCache(collection, ev->Sender);
            break;
        }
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
        auto& collection = EnsureCollection(msg->PageCollection, ev->Sender);
        SetDescriptor(collection, std::move(msg->PageCollection));

        for (auto &page : msg->Pages) {
            Y_ENSURE(page->PageId < collection.PageMap.size());

            auto emplaced = collection.PageMap.emplace(page->PageId, page);
            Y_ENSURE(emplaced, "Pages should be unique");

            page->Collection = &collection;
            AddAlivePage(page.Get());
            BodyProvided(collection, page.Get());
        }
        PromoteGlobsMetadata(collection);
        if (auto* current = Collections.FindPtr(pageCollectionId)) {
            TryDropExpiredCollection(*current);
        }
    }

    static bool CanReuseDescriptor(
        const NPageCollection::IPageCollection& registered,
        const NPageCollection::IPageCollection& candidate)
    {
        if (&registered == &candidate) {
            return true;
        }
        if (typeid(registered) != typeid(candidate)) {
            return false;
        }
        if (const auto* existing =
                dynamic_cast<const NPageCollection::TPageCollection*>(&registered)) {
            const auto& incoming = static_cast<const NPageCollection::TPageCollection&>(candidate);
            return existing->LargeGlobId == incoming.LargeGlobId;
        }
        return dynamic_cast<const NTable::NPage::TExtBlobs*>(&registered) != nullptr;
    }

    TIntrusiveConstPtr<NPageCollection::IPageCollection> LookupSharedMetadata(
        const TIntrusiveConstPtr<NPageCollection::IPageCollection>& candidate,
        const TActorId& owner)
    {
        Y_ENSURE(
            candidate
            && (dynamic_cast<const NPageCollection::TPageCollection*>(candidate.Get())
                || dynamic_cast<const NTable::NPage::TExtBlobs*>(candidate.Get())));
        if (const auto* collection = Collections.FindPtr(candidate->Label()); collection
            && collection->Descriptor
            && !CanReuseDescriptor(*collection->Descriptor, *candidate))
        {
            return candidate;
        }
        return AttachCollection(candidate, owner).Descriptor;
    }

    void HandleMetadataRequest(TEvRequest::TPtr& ev) {
        auto* msg = ev->Get();
        Y_ENSURE(msg->Pages.empty());
        TVector<TIntrusiveConstPtr<NPageCollection::IPageCollection>> sharedCollections;
        sharedCollections.reserve(msg->MetadataCollections.size());
        for (const auto& candidate : msg->MetadataCollections) {
            sharedCollections.push_back(LookupSharedMetadata(candidate, ev->Sender));
        }
        Send(
            ev->Sender,
            new TEvResult(
                std::move(msg->PageCollection), std::move(sharedCollections), msg->Cookie),
            0, ev->Cookie);
    }

    void Handle(NSharedCache::TEvRequest::TPtr &ev, const TActorContext& ctx) {
        NSharedCache::TEvRequest *msg = ev->Get();
        if (msg->MetadataCollections) {
            HandleMetadataRequest(ev);
            return;
        }
        const auto pageCollectionId = msg->PageCollection->Label();
        const bool doTraceLog = DoTraceLog();

        TCollection& collection = AttachCollection(std::move(msg->PageCollection), ev->Sender);
        const auto& pageCollection = *collection.Descriptor;
        ECacheMode cacheMode = collection.GetCacheMode();

        TStackVec<std::pair<TPageId, ui32>> pendingPages; // pageId, reqIdx
        ui32 pagesToRequestCount = 0;

        TVector<TEvResult::TLoaded> readyPages(::Reserve(msg->Pages.size()));
        TVector<TPageId> pagesFromCacheTraceLog;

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
            const TPageId pageId = msg->Pages[reqIdx];
            auto* page = EnsurePage(pageCollection, collection, pageId, cacheMode);

            Counters.RequestedPages->Inc();
            Counters.RequestedBytes->Add(page->Size);

            if (const auto* blobs = GetGlobsMetadata(collection, pageId)) {
                Counters.CacheHitPages->Inc();
                Counters.CacheHitBytes->Add(page->Size);
                if (doTraceLog) {
                    pagesFromCacheTraceLog.push_back(pageId);
                }
                readyPages.emplace_back(pageId, GetGlobsPageRef(*page, *blobs));
                continue;
            }

            bool wasEvicted = page->State == PageStateEvicted;
            if (wasEvicted) {
                Y_ENSURE(page->Use()); // still in PageMap, guaranteed to be alive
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
                    pagesFromCacheTraceLog.push_back(pageId);
                }
                readyPages.emplace_back(pageId, TSharedPageRef::MakeUsed(page, SharedCachePages->GCList));
                break;
            case PageStateNo:
                ++pagesToRequestCount;
                [[fallthrough]];
            case PageStateRequested:
            case PageStateRequestedAsync:
            case PageStatePending:
                Counters.CacheMissPages->Inc();
                Counters.CacheMissBytes->Add(page->Size);
                if (page->CacheMode == NTable::NPage::ECacheMode::TryKeepInMemory) {
                    Counters.CacheMissInMemoryPages->Inc();
                    Counters.CacheMissInMemoryBytes->Add(page->Size);
                }
                readyPages.emplace_back(pageId, TSharedPageRef());
                pendingPages.emplace_back(pageId, reqIdx);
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
        request->PageCollection = collection.Descriptor;
        request->Sender = ev->Sender;
        request->Priority = msg->Priority;
        request->EventCookie = ev->Cookie;
        request->RequestCookie = msg->Cookie;
        request->ReadyPages = std::move(readyPages);
        request->WaitPad = std::move(msg->WaitPad);
        request->TraceId = std::move(msg->TraceId);
        Counters.PendingRequests->Inc();

        if (pendingPages) {
            TVector<TPageId> pagesToRequest(::Reserve(pagesToRequestCount));
            TVector<TPageId> pagesToWaitTraceLog;
            ui64 pagesToRequestBytes = 0;
            if (doTraceLog) {
                pagesToWaitTraceLog.reserve(pendingPages.size() - pagesToRequestCount);
            }

            if (queue) {
                // register for loading regardless of pending state, to simplify actor deregister logic
                // would be filtered on actual request
                queue->Requests[ev->Sender].push_back(request);
            }

            for (auto [pageId, reqIdx] : pendingPages) {
                collection.PendingRequests[pageId].emplace(request, reqIdx);
                ++request->PendingBlocks;
                auto* page = collection.PageMap[pageId].Get();
                Y_ENSURE(page);

                if (queue) {
                    request->QueuePagesToRequest.push_back(pageId);
                }

                switch (page->State) {
                case PageStateNo:
                    pagesToRequest.push_back(pageId);
                    pagesToRequestBytes += page->Size;

                    if (queue)
                        page->State = PageStatePending;
                    else
                        page->State = PageStateRequested;

                    break;
                case PageStateRequested:
                    if (doTraceLog) {
                        pagesToWaitTraceLog.emplace_back(pageId);
                    }
                    break;
                case PageStateRequestedAsync:
                case PageStatePending:
                    if (!queue) {
                        pagesToRequest.push_back(pageId);
                        pagesToRequestBytes += page->Size;
                        page->State = PageStateRequested;
                    } else if (doTraceLog) {
                        pagesToWaitTraceLog.emplace_back(pageId);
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

                for (TPageId pageId : request.QueuePagesToRequest) {
                    ++nthToRequest;

                    auto* page = collection->PageMap[pageId].Get();
                    if (!page || page->State != PageStatePending)
                        continue;

                    ++nthToLoad;
                    queue.InFly += page->Size;
                    sizeToLoad += page->Size;
                    if (queue.InFly > queue.Limit)
                        break;
                }

                if (nthToLoad != 0) {
                    TVector<ui32> toLoad;
                    toLoad.reserve(nthToLoad);
                    for (TPageId pageId : request.QueuePagesToRequest) {
                        auto* page = collection->PageMap[pageId].Get();
                        if (!page || page->State != PageStatePending)
                            continue;

                        toLoad.push_back(pageId);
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

        for (TPageId pageId : request->QueuePagesToRequest) {
            auto it = collection->PendingRequests.find(pageId);
            if (it == collection->PendingRequests.end()
                || !it->second.erase(request)
                || !it->second.empty()) {
                continue;
            }
            collection->PendingRequests.erase(it);
            if (auto* page = collection->PageMap[pageId].Get();
                page && page->State == PageStatePending) {
                if (page->CacheMode == ECacheMode::TryKeepInMemory
                    && collection->InMemoryOwners
                    && pageId != collection->GlobsPageId) {
                    PendingInMemoryPages[collection->Id].insert(pageId);
                }
                RemoveAlivePage(page);
                collection->PageMap.erase(pageId);
            }
        }
        TryDropExpiredCollection(*collection);

        // Sent requests remain pending until their disk replies arrive
    }

    void Handle(NSharedCache::TEvSync::TPtr &ev, const TActorContext& ctx) {
        NSharedCache::TEvSync *msg = ev->Get();
        THashMap<TLogoBlobID, THashSet<TPageId>> droppedPages;

        for (auto &[pageCollectionId, pages] : msg->Pages) {
            LOG_TRACE_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Sync page collection " << pageCollectionId
                << " owner " << ev->Sender
                << " pages " << pages);

            auto collection = Collections.FindPtr(pageCollectionId);
            if (!collection) {
                droppedPages[pageCollectionId].insert(pages.begin(), pages.end());
                continue;
            }

            for (auto pageId : pages) {
                Y_ENSURE(pageId < collection->PageMap.size());
                auto* page = collection->PageMap[pageId].Get();
                if (!page) {
                    droppedPages[pageCollectionId].insert(pageId);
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
            bool erased = collection->Owners.erase(ev->Sender);
            Y_ENSURE(erased);
            if (collection->Owners.empty()) {
                UpdateDetachedCollectionStats(*collection, 1);
            }
            Counters.PageCollectionOwners->Dec();

            TryMoveToRegularCache(*collection, ev->Sender);

            TryDropExpiredCollection(*collection);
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

        if (!collection || !collection->Owners.erase(ev->Sender)) {
            return;
        }
        if (collection->Owners.empty()) {
            UpdateDetachedCollectionStats(*collection, 1);
        }

        auto ownerIt = Owners.find(ev->Sender);
        Y_ENSURE(ownerIt != Owners.end());

        auto collectionIt = ownerIt->second.find(collection);
        Y_ENSURE(collectionIt != ownerIt->second.end());

        for (auto& request : collectionIt->second) {
            SendError(request, NKikimrProto::RACE);
        }

        LOG_DEBUG_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Remove page collection " << collection->Id
            << " owner " << ev->Sender);
        ownerIt->second.erase(collectionIt);
        Counters.PageCollectionOwners->Dec();

        TryMoveToRegularCache(*collection, ev->Sender);

        TryDropExpiredCollection(*collection);
    }

    void Handle(NBlockIO::TEvData::TPtr &ev, const TActorContext& ctx) {
        auto *msg = ev->Get();
        const auto collectionId = msg->PageCollection->Label();
        TFetchInfo fetchInfo;
        if (const auto it = Fetches.find(ev->Sender); it != Fetches.end()) {
            fetchInfo = std::move(it->second);
            Fetches.erase(it);
            Y_ENSURE(fetchInfo.CollectionId == collectionId);
        }
        Y_DEFER {
            if (fetchInfo.CollectionId) {
                auto* collection = Collections.FindPtr(collectionId);
                Y_ENSURE(collection && collection->InFlightFetches);
                --collection->InFlightFetches;
                TryDropExpiredCollection(*collection);
            }
        };

        LOG_TRACE_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Receive page collection " << msg->PageCollection->Label()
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
            return;
        }

        const auto isSupersededGlobs = [&](const auto& paged) {
            return fetchInfo.GlobsPage
                && paged.PageId == fetchInfo.GlobsPage->PageId
                && (collection->PageMap[paged.PageId].Get() != fetchInfo.GlobsPage.Get()
                    || !fetchInfo.GlobsPage->HasMissingBody());
        };
        if (msg->Status != NKikimrProto::OK) {
            if (msg->Pages.empty() || !AllOf(msg->Pages, isSupersededGlobs)) {
                DropCollection(*collection, msg->Status, fetchType);
            }
        } else {
            bool needNotifyOwners = fetchType == EBlockIOFetchTypeCookie::TryKeepInMemoryPreload && collection->InMemoryOwners;
            auto loadedPages = needNotifyOwners ? TVector<TPage*>(::Reserve(msg->Pages.size())) : TVector<TPage*>();
            for (auto &paged : msg->Pages) {
                if (isSupersededGlobs(paged)) {
                    continue;
                }
                Y_ENSURE(paged.PageId < collection->PageMap.size());
                auto* page = collection->PageMap[paged.PageId].Get();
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
                    NotifyInMemOwner(collection->Descriptor, loadedPages, owner);
                }
                ActualizeCacheSizeLimit();
                Evict(Cache.EnsureLimits());
            }
        }

        if (queue) {
            RequestFromQueue(*queue);
        }
    }

    TPage* EnsurePage(const NPageCollection::IPageCollection& pageCollection, TCollection& collection, const TPageId pageId, ECacheMode initialMode) {
        Y_ENSURE(pageId < collection.PageMap.size(),
            "Page collection " << pageCollection.Label()
            << " requested page " << pageId
            << " out of " << collection.PageMap.size() << " pages");
        auto* page = collection.PageMap[pageId].Get();

        if (!page) {
            const auto info = pageCollection.Page(pageId);
            Y_ENSURE(collection.PageMap.emplace(
                pageId, (page = new TPage(pageId, info.Size, &collection))));
            page->CacheMode = info.Type == ui32(EPage::Globs) ? ECacheMode::Regular : initialMode;
            AddAlivePage(page);
        }

        return page;
    }

    void ReloadEvictedPage(TPage* page, bool touched = true) {
        Y_ASSERT(page->State == PageStateEvicted);
        Y_ENSURE(page->Use()); // still in PageMap, guaranteed to be alive
        page->State = PageStateLoaded;
        RemovePassivePage(page);
        AddActivePage(page);
        if (touched) {
            Evict(Cache.Insert(page));
        } else {
            Evict(Cache.InsertUntouched(page));
        }
    }

    TCollection& EnsureCollection(
        const TIntrusiveConstPtr<NPageCollection::IPageCollection>& pageCollection,
        const TActorId& owner)
    {
        const auto& pageCollectionId = pageCollection->Label();
        auto [it, created] = Collections.try_emplace(pageCollectionId);
        auto& collection = it->second;
        if (created) {
            LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Add page collection " << pageCollectionId);
            Y_ENSURE(pageCollectionId);
            collection.Id = pageCollectionId;
            collection.PageMap.resize(pageCollection->Total());
            collection.TotalSize =
                sizeof(TPage) * pageCollection->Total() + pageCollection->BackingSize();
            Counters.PageCollections->Inc();
            Counters.DetachedPageCollections->Inc();
        } else {
            Y_DEBUG_ABORT_UNLESS(collection.Id == pageCollectionId);
            Y_ENSURE(
                collection.PageMap.size() == pageCollection->Total(),
                "Page collection "
                    << pageCollectionId
                    << " changed number of pages from "
                    << collection.PageMap.size()
                    << " to "
                    << pageCollection->Total()
                    << " by "
                    << owner);
        }
        return collection;
    }

    void SetDescriptor(
        TCollection& collection,
        TIntrusiveConstPtr<NPageCollection::IPageCollection> descriptor) {
        Y_ENSURE(!descriptor || descriptor->Label() == collection.Id);
        const ui64 oldBytes =
            collection.Descriptor ? collection.Descriptor->GetMetadataMemoryUsage() : 0;
        const ui64 newBytes = descriptor ? descriptor->GetMetadataMemoryUsage() : 0;
        if (const auto* blobs = GetGlobsDescriptor(collection)) {
            if (auto* source = Collections.FindPtr(blobs->Origin->CollectionId)) {
                const auto pageId = blobs->Origin->PageId;
                if (auto* page = source->PageMap[pageId].Get();
                    page && page->BodyAccountedAsMetadata) {
                    SetGlobsBodyAccountedAsMetadata(*page, false);
                }
                source->GlobsPageId = Max<TPageId>();
            }
        }
        Y_ENSURE(StatMetadataBytes >= oldBytes);
        StatMetadataBytes = StatMetadataBytes - oldBytes + newBytes;
        const i64 delta = static_cast<i64>(newBytes) - static_cast<i64>(oldBytes);
        Counters.CollectionMetadataBytes->Add(delta);
        if (collection.Owners.empty()) {
            Counters.DetachedCollectionMetadataBytes->Add(delta);
        }
        collection.Descriptor = std::move(descriptor);
    }

    void UpdateDetachedCollectionStats(const TCollection& collection, i64 delta) {
        const i64 bytes =
            collection.Descriptor ? collection.Descriptor->GetMetadataMemoryUsage() : 0;
        Counters.DetachedCollectionMetadataBytes->Add(delta * bytes);
        Counters.DetachedPageCollections->Add(delta);
    }

    void TryDropExpiredCollection(TCollection& collection) {
        if (collection.Owners
            || collection.PendingRequests
            || collection.InFlightFetches
            || collection.PageMap.used()) {
            return;
        }
        Y_DEBUG_ABORT_UNLESS(collection.InMemoryOwners.empty());
        SetDescriptor(collection, {});
        UpdateDetachedCollectionStats(collection, -1);
        const auto pageCollectionId = collection.Id;
        LOG_DEBUG_S(
            *TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE,
            "Drop expired page collection " << pageCollectionId);
        Collections.erase(pageCollectionId);
        Counters.PageCollections->Dec();
    }

    void Wakeup(TKikimrEvents::TEvWakeup::TPtr& ev, const TActorContext& ctx) {
        auto tag = static_cast<EWakeupTag>(ev->Get()->Tag);
        LOG_INFO_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Wakeup " << tag);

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
                } else if (page->CacheMode == ECacheMode::TryKeepInMemory &&
                           ActiveInMemoryBytes + TPageTraits::GetSize(page) <= GetInMemoryLimitBytes() &&
                           CanReloadEvictedPage(page))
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
        if (page->TryDrop()) {
            // We have successfully dropped the page
            // We are guaranteed no new uses for this page are possible
            Y_ENSURE(page->State == PageStateEvicted);
            RemovePassivePage(page);

            Y_VERIFY_DEBUG_S(page->Collection, "Evicted pages are expected to have collection");
            if (auto* collection = page->Collection) {
                auto pageId = page->PageId;
                Y_DEBUG_ABORT_UNLESS(collection->PageMap[pageId].Get() == page);
                if (page->CacheMode == NTable::NPage::ECacheMode::TryKeepInMemory) {
                    PendingInMemoryPages[collection->Id].emplace(pageId);
                }
                RemoveAlivePage(page);
                Y_ENSURE(collection->PageMap.erase(pageId));
                // Note: don't use page after erase as it may be deleted
                if (collection->Owners) {
                    collection->DroppedPages.push_back(pageId);
                }
                recheck.insert(collection);
            }
        }
    }

    void ScheduleGC() {
        TActivationContext::AsActorContext().Schedule(TDuration::Seconds(15), new TKikimrEvents::TEvWakeup(static_cast<ui64>(EWakeupTag::DoGCScheduled)));
    }

    void CheckExpiredCollections(THashSet<TCollection*> recheck) {
        THashMap<TActorId, THashMap<TLogoBlobID, THashSet<TPageId>>> droppedPages;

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

    void SendDroppedPages(TActorId owner, THashMap<TLogoBlobID, THashSet<TPageId>>&& droppedPages_) {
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
        AddActivePage(page);
        CompletePageRequests(collection, page->PageId, [&] {
            return TSharedPageRef::MakeUsed(page, SharedCachePages->GCList);
        });
        Evict(Cache.Insert(page));
    }

    template <class TMakePageRef>
    void
    CompletePageRequests(TCollection& collection, TPageId pageId, const TMakePageRef& makePageRef) {
        auto pendingRequestsIt = collection.PendingRequests.find(pageId);
        if (pendingRequestsIt == collection.PendingRequests.end()) {
            return;
        }
        for (auto &[request, index] : pendingRequestsIt->second) {
            if (request->IsResponded()) {
                continue;
            }

            auto &readyPage = request->ReadyPages[index];
            Y_ENSURE(readyPage.PageId == pageId);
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
                readyLoadedPages.emplace_back(page->PageId, TSharedPageRef::MakeUsed(page, SharedCachePages->GCList));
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

    void SendRequest(TRequest& request, TVector<TPageId>&& pages, ui64 bytes, EBlockIOFetchTypeCookie cookie) {
        const auto& pageCollection = *request.PageCollection;
        auto* collection = Collections.FindPtr(pageCollection.Label());
        Y_ENSURE(collection);
        TFetchInfo fetchInfo{ .CollectionId = collection->Id };
        for (auto pageId : pages) {
            if (pageCollection.Page(pageId).Type == ui32(EPage::Globs)) {
                fetchInfo.GlobsPage = collection->PageMap[pageId];
                Y_ENSURE(fetchInfo.GlobsPage);
            }
        }
        ++collection->InFlightFetches;
        AddInFlyPages(pages.size(), bytes);

        // fetch cookie -> requested size
        // event cookie -> queue type
        auto *fetch = new NBlockIO::TEvFetch(request.Priority, request.PageCollection, std::move(pages), bytes);
        if (cookie == EBlockIOFetchTypeCookie::AsyncQueue || cookie == EBlockIOFetchTypeCookie::ScanQueue) {
            // Note: queued requests can fetch multiple times, so copy trace id
            fetch->TraceId = NWilson::TTraceId(request.TraceId);
        } else {
            fetch->TraceId = std::move(request.TraceId);            
        }
        const auto actor = NBlockIO::Start(this, request.Sender, static_cast<ui64>(cookie), fetch);
        Y_ENSURE(Fetches.emplace(actor, std::move(fetchInfo)).second);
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
        for (const auto &kv : collection.PageMap) {
            auto* page = kv.second.Get();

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
            TVector<ui32> dropped(Reserve(droppedPagesCount));
            for (const auto &kv : collection.PageMap) {
                auto* page = kv.second.Get();
                if (!page->Collection) {
                    dropped.push_back(page->PageId);
                }
            }
            for (ui32 pageId : dropped) {
                collection.PageMap.erase(pageId);
            }
        } else {
            collection.PageMap.clear();
        }

        if (fetchType == EBlockIOFetchTypeCookie::TryKeepInMemoryPreload) {
            for (const auto& owner : collection.InMemoryOwners) {
                // InMemoryOwners and Owners will be cleared on TEvUnregister response from tablet
                NotifyInMemOwnerAboutError(collection.Descriptor, blobStorageError, owner);
            }
        }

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

        for (const auto& entry : collection.PageMap) {
            const auto* page = entry.second.Get();
            if (page->CacheMode == ECacheMode::TryKeepInMemory) {
                const auto bytes = TPageTraits::GetSize(page);
                Y_ENSURE(AliveInMemoryBytes >= bytes);
                AliveInMemoryBytes -= bytes;
            }
        }
        ActualizeCacheSizeLimit();

        PendingInMemoryPages.erase(collection.Id);
        // TODO: move pages async and batched
        for (const auto& kv : collection.PageMap) {
            auto* page = kv.second.Get();
            TryChangeCacheMode(page, ECacheMode::Regular);
        }

        Evict(Cache.EnsureLimits());
    }

    void TryMoveToTryKeepInMemoryCache(TCollection& collection, const TActorId& owner) {
        const auto& pageCollection = collection.Descriptor;
        if (collection.InMemoryOwners) {
            if (collection.InMemoryOwners.insert(owner).second) {
                // new owner for already in-memory collection
                TVector<TPage*> loadedPages;
                for (const auto& kv : collection.PageMap) {
                    auto* page = kv.second.Get();
                    if (page->CacheMode != ECacheMode::TryKeepInMemory) {
                        continue;
                    }
                    switch (page->State) {
                    case PageStateLoaded:
                        loadedPages.push_back(page);
                        break;
                    case PageStateEvicted:
                        // also we need to notify about pages that can be reloaded
                        if (ActiveInMemoryBytes + TPageTraits::GetSize(page) <= GetInMemoryLimitBytes() &&
                            CanReloadEvictedPage(page)) {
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

        Y_ENSURE(collection.InMemoryOwners.insert(owner).second);

        LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Change mode of page collection " << collection.Id
            << " to " << ECacheMode::TryKeepInMemory);
        TargetInMemoryBytes += collection.TotalSize;
        Counters.TargetInMemoryBytes->Set(TargetInMemoryBytes);
        // Reserve capacity for pages that will move before inserting them into their new tier
        for (const auto& [pageId, page] : collection.PageMap) {
            if (pageCollection->Page(pageId).Type != ui32(EPage::Globs)) {
                AliveInMemoryBytes += TPageTraits::GetSize(page.Get());
            }
        }
        ActualizeCacheSizeLimit();

        TVector<TPage*> loadedPages;
        auto& pagesToLoad = PendingInMemoryPages[collection.Id];
        for (const auto& pageId : xrange(pageCollection->Total())) {
            if (pageCollection->Page(pageId).Type == ui32(EPage::Globs)) {
                continue;
            }
            auto* page = collection.PageMap[pageId].Get();
            if (!page) {
                pagesToLoad.emplace(pageId);
                continue;
            }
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
        }

        LOG_TRACE_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Try move collection " << collection.Id
                << " in memory, total pages: " << pageCollection->Total() << " (" << HumanReadableBytes(collection.TotalSize) << "), "
                << "pages already loaded: " << loadedPages.size());

        if (loadedPages) {
            NotifyInMemOwner(pageCollection, loadedPages, owner);
        }

        Evict(Cache.EnsureLimits());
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

            auto& [collectionId, pagesToLoad] = *it;

            auto* collection = Collections.FindPtr(collectionId);
            if (!collection) {
                PendingInMemoryPages.erase(it);
                continue;
            }

            // Any in-memory owner can receive BIO statistics
            Y_ENSURE(collection->InMemoryOwners);
            const auto& owner = *collection->InMemoryOwners.begin();
            const auto& pageCollection = collection->Descriptor;

            TVector<TPageId> pagesToRequest;
            ui64 pagesToRequestBytes = 0;
            while (pagesToLoad) {
                auto pageIdIt = pagesToLoad.begin();

                auto* page = EnsurePage(*pageCollection, *collection, *pageIdIt, ECacheMode::TryKeepInMemory);
                if (page->State == PageStateNo) {
                    const ui64 pageBytes = TPageTraits::GetSize(page);
                    if (allowPreloadEviction) {
                        // Only the first missing page can evict before a preload batch is assembled
                        allowPreloadEviction = false;
                        if (pageBytes > room && pageBytes <= preloadRoom) {
                            EvictCachePages(pageBytes);
                            room =
                                Min(cacheLimit - Min(cacheLimit, GetStatAllBytes()), preloadRoom);
                        }
                    }
                    if (pageBytes > room) {
                        RemoveAlivePage(page);
                        collection->PageMap.erase(page->PageId);
                        break;
                    }
                    room -= pageBytes;
                    page->State = PageStateRequestedAsync;
                    pagesToRequest.push_back(*pageIdIt);
                    pagesToRequestBytes += page->Size;
                    InFlyInMemoryBytes += pageBytes;
                }

                pagesToLoad.erase(pageIdIt);
            }

            LOG_TRACE_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Try load in-memory collection " << collection->Id << ", "
                << "total pages: " << pageCollection->Total() << " (" << HumanReadableBytes(collection->TotalSize) << "), "
                << "pages to request: " << pagesToRequest.size() << " (" << HumanReadableBytes(pagesToRequestBytes) << ", "
                << "remain pages in queue: " << pagesToLoad.size());

            if (pagesToRequest) {
                TRequest request;
                request.PageCollection = pageCollection;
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

            Y_ENSURE(page->State == PageStateLoaded, "unexpected " << page->State << " page state");
            page->State = PageStateEvicted;

            RemoveActivePage(page);
            AddPassivePage(page);
            if (page->UnUse()) {
                SharedCachePages->GCList->PushGC(page);
            }

            ++evictedPages;
            evictedBytes += pageSize;
        }

        Counters.EvictedPages->Add(evictedPages);
        Counters.EvictedBytes->Add(evictedBytes);
    }

    void EvictNow(TPage* page, THashSet<TCollection*>& recheck) {
        auto pageSize = TPageTraits::GetSize(page);
        page->EnsureNoCacheFlags();

        Y_ENSURE(page->State == PageStateLoaded, "unexpected " << page->State << " page state");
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
            auto* appData = AppData(ctx);
            NKikimrSharedCache::TSharedCacheConfig config;
            if (record.GetConfig().HasBootstrapConfig() && record.GetConfig().GetBootstrapConfig().HasSharedCacheConfig()) {
                config.MergeFrom(record.GetConfig().GetBootstrapConfig().GetSharedCacheConfig());
            } else if (appData->BootstrapConfig.HasSharedCacheConfig()) {
                config.MergeFrom(appData->BootstrapConfig.GetSharedCacheConfig());
            }
            if (record.GetConfig().HasSharedCacheConfig()) {
                config.MergeFrom(record.GetConfig().GetSharedCacheConfig());
            } else {
                config.MergeFrom(appData->SharedCacheConfig);
            }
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

    inline ui64 GetStatAllBytes() const {
        const ui64 pages = StatActiveBytes + StatPassiveBytes + StatLoadInFlyBytes;
        return pages + Min(StatMetadataBytes, Max<ui64>() - pages);
    }

    static ui64 GetPageCharge(const TPage* page) {
        return sizeof(TPage) + (page->BodyAccountedAsMetadata ? 0 : page->Size);
    }

    void SetGlobsBodyAccountedAsMetadata(TPage& page, bool accountedAsMetadata) {
        Y_DEBUG_ABORT_UNLESS(page.State == PageStateLoaded || page.State == PageStateEvicted);
        Y_DEBUG_ABORT_UNLESS(page.BodyAccountedAsMetadata != accountedAsMetadata);
        const bool active = page.State == PageStateLoaded;
        auto& bytes = active ? StatActiveBytes : StatPassiveBytes;
        const auto& counter = active ? Counters.ActiveBytes : Counters.PassiveBytes;
        if (accountedAsMetadata) {
            Y_ENSURE(bytes >= page.Size);
            bytes -= page.Size;
            counter->Sub(page.Size);
        } else {
            bytes += page.Size;
            counter->Add(page.Size);
        }
        page.BodyAccountedAsMetadata = accountedAsMetadata;
    }

    inline void AddActivePage(const TPage* page) {
        const auto bytes = GetPageCharge(page);
        StatActiveBytes += bytes;
        Counters.ActivePages->Inc();
        Counters.ActiveBytes->Add(bytes);
        if (page->CacheMode == ECacheMode::TryKeepInMemory) {
            const auto pageSize = TPageTraits::GetSize(page);
            ActiveInMemoryBytes += pageSize;
            Counters.ActiveInMemoryBytes->Add(pageSize);
        }
    }

    inline void RemoveActivePage(const TPage* page) {
        const auto bytes = GetPageCharge(page);
        Y_DEBUG_ABORT_UNLESS(StatActiveBytes >= bytes);
        StatActiveBytes -= bytes;
        Counters.ActivePages->Dec();
        Counters.ActiveBytes->Sub(bytes);
        if (page->CacheMode == ECacheMode::TryKeepInMemory) {
            const auto pageSize = TPageTraits::GetSize(page);
            Y_DEBUG_ABORT_UNLESS(ActiveInMemoryBytes >= pageSize);
            ActiveInMemoryBytes -= pageSize;
            Counters.ActiveInMemoryBytes->Sub(pageSize);
        }
    }

    inline void AddPassivePage(const TPage* page) {
        const auto pageSize = GetPageCharge(page);
        StatPassiveBytes += pageSize;
        Counters.PassivePages->Inc();
        Counters.PassiveBytes->Add(pageSize);
    }

    inline void RemovePassivePage(const TPage* page) {
        const auto pageSize = GetPageCharge(page);
        Y_DEBUG_ABORT_UNLESS(StatPassiveBytes >= pageSize);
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
        if (page->CacheMode == ECacheMode::TryKeepInMemory) {
            AliveInMemoryBytes += TPageTraits::GetSize(page);
        }
    }

    inline void RemoveAlivePage(const TPage* page) {
        if (page->CacheMode == ECacheMode::TryKeepInMemory) {
            const auto pageSize = TPageTraits::GetSize(page);
            Y_DEBUG_ABORT_UNLESS(AliveInMemoryBytes >= pageSize);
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
        LOG_NOTICE_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Bootstrap with config " << Config.ShortDebugString());

        MemLimitBytes = Config.HasMemoryLimit()
            ? Config.GetMemoryLimit()
            : 128_MB; // soon will be updated by MemoryController
        ActualizeCacheSizeLimit();
        
        Send(NMemory::MakeMemoryControllerId(), new NMemory::TEvConsumerRegister(NMemory::EMemoryConsumerKind::SharedCache));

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

        const bool allowPreloadEviction = !LimitDecreaseScheduled;
        DoGC();
        TryLoadInMemoryCollections(allowPreloadEviction);

        Counters.MetadataBytes->Set(StatMetadataBytes);
        const ui64 usedBytes = GetStatAllBytes();
        Counters.UsedBytes->Set(usedBytes);
        if (MemoryConsumer) {
            MemoryConsumer->SetReport(
                {
                    .Used = usedBytes,
                    .Demand = usedBytes,
                    .Reclaimable = StatActiveBytes,
                    .MetadataBytes = StatMetadataBytes,
                    .ActivePagesReservationPercent = Config.GetActivePagesReservationPercent(),
                    .LimitCap = Config.HasMemoryLimit() ? Config.GetMemoryLimit() : Max<ui64>(),
                    .InFlightReadBytes = GetLoadInFlyBodyBytes(),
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
        o << x.PageId << ' ';
    o << "]";
}

template<> inline
void Out<TVector<NKikimr::NPageCollection::TLoadedPage>>(IOutputStream& o, const TVector<NKikimr::NPageCollection::TLoadedPage> &vec) {
    o << "[ ";
    for (const auto &x : vec)
        o << x.PageId << ' ';
    o << "]";
}

template<> inline
void Out<TVector<TIntrusivePtr<NKikimr::NSharedCache::TPage>>>(IOutputStream& o, const TVector<TIntrusivePtr<NKikimr::NSharedCache::TPage>> &vec) {
    o << "[ ";
    for (const auto &x : vec)
        o << x->PageId << ' ';
    o << "]";
}
