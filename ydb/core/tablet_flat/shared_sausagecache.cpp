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
        TLogoBlobID CollectionId;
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
    ui64 StatMetadataBytes = 0;
    // Each entry is backed by at least one descriptor held by the cache
    THashMap<const void*, size_t> MetadataBuffers;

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

    ui64 GetActivePagesReservationBytes(ui64 cacheLimit) const {
        const auto bytes = static_cast<unsigned __int128>(cacheLimit)
            * Config.GetActivePagesReservationPercent()
            / 100;
        return static_cast<ui64>(Min<unsigned __int128>(bytes, Max<ui64>()));
    }

    void DoGC(bool checkDetachedMetadata) {
        const ui64 cacheLimit = Cache.GetLimit();
        const ui64 inMemoryBytesBeforeEviction = ActiveInMemoryBytes;
        // Trim to the current step of the ratio cap. Total pressure uses the active reservation below.
        if (Config.GetTryKeepInMemoryMaxRatio() < 1.0 && ActiveInMemoryBytes > GetMaxInMemoryBytes(cacheLimit)) {
            Evict(Cache.EnsureTierLimit(static_cast<ui32>(ECacheMode::TryKeepInMemory)));
        }
        ui64 evictedInMemoryBytes = inMemoryBytesBeforeEviction - ActiveInMemoryBytes;
        ui64 evictedBytes = evictedInMemoryBytes;

        // maybe we already have enough useless pages
        // update StatActiveBytes + StatPassiveBytes
        ProcessGCList();

        // TODO: get rid of active pages reservation
        const ui64 configActiveReservedBytes = GetActivePagesReservationBytes(cacheLimit);

        THashSet<TCollection*> recheck;
        // EvictNext selects regular pages first. Under total pressure, respect the active reservation.
        const ui32 regularTier = static_cast<ui32>(ECacheMode::Regular);
        const ui64 regularBytesToKeep = std::exchange(PendingRegularBytesToKeep, Max<ui64>());
        while (Cache.GetTierSize(regularTier) > regularBytesToKeep
               || (GetStatAllBytes() > cacheLimit && StatActiveBytes > configActiveReservedBytes))
        {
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
        if (checkDetachedMetadata) {
            evictedBytes += EvictDetachedMetadata(cacheLimit);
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

    void AddMetadataBuffer(const TSharedData& buffer) {
        if (buffer.data() && ++MetadataBuffers[buffer.data()] == 1) {
            StatMetadataBytes += buffer.GetAllocationSize();
        }
    }

    void RemoveMetadataBuffer(const TSharedData& buffer) {
        if (buffer.data()) {
            const auto it = MetadataBuffers.find(buffer.data());
            Y_ENSURE(it != MetadataBuffers.end() && it->second);
            if (--it->second == 0) {
                StatMetadataBytes -= buffer.GetAllocationSize();
                MetadataBuffers.erase(it);
            }
        }
    }

    static ui64 GetDescriptorBytes(const NPageCollection::IPageCollection& descriptor) {
        const ui64 footprint = descriptor.GetMetadataMemoryUsage();
        const ui64 rawBytes = descriptor.GetMetadataBuffer().GetAllocationSize();
        Y_ENSURE(footprint >= rawBytes, "Descriptor footprint omits its backing allocation");
        return footprint - rawBytes;
    }

    static const NTable::NPage::TExtBlobs* GetGlobsMetadata(
        const TCollection& source,
        TPageOffset offset)
    {
        if (source.GlobsMetadata) {
            const auto* blobs = dynamic_cast<const NTable::NPage::TExtBlobs*>(
                source.GlobsMetadata->PageCollection.Get());
            if (blobs && blobs->Origin && blobs->Origin->Location.Offset == offset) {
                return blobs;
            }
        }
        return nullptr;
    }

    static TSharedPageRef MakeGlobsPageRef(TSharedData body) {
        auto ref = TSharedPageRef::MakePrivate(std::move(body));
        ref.SetType(EPage::Globs);
        return ref;
    }

    TSharedPageRef MakePageRef(TPage* page) const {
        if (page->Type == EPage::Globs) {
            auto body = page->Pin();
            page->UnPin();
            return MakeGlobsPageRef(std::move(body));
        }
        return TSharedPageRef::MakeUsed(page, SharedCachePages->GCList, page->Type);
    }

    void LinkGlobsMetadata(TCollection& collection) {
        using TExtBlobs = NTable::NPage::TExtBlobs;
        auto* pseudo = &collection;
        const auto* blobs = dynamic_cast<const TExtBlobs*>(collection.PageCollection.Get());
        if (!blobs) {
            if (collection.Id.Cookie() == TLogoBlobID::MaxCookie) {
                return;
            }
            pseudo = Collections.FindPtr(TExtBlobs::CollectionLabel(collection.Id));
            blobs = pseudo ? dynamic_cast<const TExtBlobs*>(pseudo->PageCollection.Get()) : nullptr;
        }
        if (!blobs || !blobs->Origin) {
            return;
        }
        const auto& origin = *blobs->Origin;
        auto* source = Collections.FindPtr(origin.CollectionId);
        if (!source
            || source == pseudo
            || source->Id.Cookie() == TLogoBlobID::MaxCookie
            || pseudo->Id != TExtBlobs::CollectionLabel(source->Id)
            || (source->GlobsMetadata && source->GlobsMetadata != pseudo))
        {
            return;
        }
        source->GlobsMetadata = pseudo;
        const auto& location = origin.Location;
        Y_ENSURE(location.Type == EPage::Globs && blobs->Raw.size() == location.Size);
        if (auto* page = source->PageSet.FindPage(location.Offset)) {
            Y_ENSURE(
                page->Type == location.Type
                && page->Size == location.Size
                && page->Crc32 == location.Crc32);
            if (page->State == PageStateLoaded) {
                THashSet<TCollection*> recheck;
                Cache.Erase(page);
                EvictNow(page, recheck);
                CheckExpiredCollections(std::move(recheck));
            } else if (page->HasMissingBody()) {
                CompletePageRequests(*source, location.Offset, [&] {
                    return MakeGlobsPageRef(blobs->Raw);
                });
                RemoveAlivePage(page);
                Y_ENSURE(source->PageSet.ErasePage(location.Offset));
            }
        }
    }

    void SetPageCollection(
        TCollection& collection,
        TIntrusiveConstPtr<NPageCollection::IPageCollection> descriptor)
    {
        if (collection.PageCollection) {
            if (const auto* blobs =
                    dynamic_cast<const NTable::NPage::TExtBlobs*>(collection.PageCollection.Get());
                blobs && blobs->Origin)
            {
                if (auto* source = Collections.FindPtr(blobs->Origin->CollectionId);
                    source && source->GlobsMetadata == &collection)
                {
                    source->GlobsMetadata = nullptr;
                }
            }
            StatMetadataBytes -= GetDescriptorBytes(*collection.PageCollection);
            RemoveMetadataBuffer(collection.PageCollection->GetMetadataBuffer());
        }
        if (descriptor) {
            Y_ENSURE(descriptor->Label() == collection.Id);
            StatMetadataBytes += GetDescriptorBytes(*descriptor);
            AddMetadataBuffer(descriptor->GetMetadataBuffer());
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
            return existing->LargeGlobId
                == static_cast<const NPageCollection::TPageCollection&>(incoming).LargeGlobId;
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
            LinkGlobsMetadata(collection);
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
        LinkGlobsMetadata(collection);
        TryDropExpiredCollection(collection);
    }

    void Handle(NSharedCache::TEvRequest::TPtr &ev, const TActorContext& ctx) {
        NSharedCache::TEvRequest *msg = ev->Get();
        const TLogoBlobID pageCollectionId = msg->PageCollection->Label();
        const bool doTraceLog = DoTraceLog();
        if (msg->MetaOnly) {
            const auto& pageCollection = *msg->PageCollection;
            Y_ENSURE(msg->Pages.empty());
            Y_ENSURE(HasKnownDescriptor(pageCollection));
            const auto* entry = Collections.FindPtr(pageCollectionId);
            const auto* registered = entry ? entry->PageCollection.Get() : nullptr;
            const bool sameDescriptor =
                registered && CanReuseDescriptor(*registered, pageCollection);
            auto sharedCollection = msg->PageCollection;
            if (sameDescriptor || !registered) {
                // Publish the first candidate before replying, and retain it through the sender's ownership
                const auto& collection =
                    AttachCollection(pageCollectionId, msg->PageCollection, ev->Sender);
                sharedCollection = collection.PageCollection;
            }
            auto result = MakeHolder<TEvResult>(std::move(msg->PageCollection), NKikimrProto::OK, msg->Cookie);
            result->SharedCollection = std::move(sharedCollection);
            Send(ev->Sender, result.Release(), 0, ev->Cookie);
            return;
        }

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
            if (const auto* blobs = GetGlobsMetadata(collection, location.Offset)) {
                const auto& origin = blobs->Origin->Location;
                Y_ENSURE(
                    origin.Type == location.Type
                    && origin.Size == location.Size
                    && origin.Crc32 == location.Crc32);
                Counters.CacheHitPages->Inc();
                Counters.CacheHitBytes->Add(location.Size);
                if (doTraceLog) {
                    pagesFromCacheTraceLog.push_back(location.Offset);
                }
                readyPages.emplace_back(
                    location.Offset, location.Size, MakeGlobsPageRef(blobs->Raw));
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

            if (pagesToRequest) {
                if (queue) {
                    RequestFromQueue(*queue);
                } else {
                    SendRequest(*request, std::move(pagesToRequest), pagesToRequestBytes, EBlockIOFetchTypeCookie::NoQueue);
                }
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
        TFetchInfo fetchInfo;
        if (auto it = Fetches.find(ev->Sender); it != Fetches.end()) {
            fetchInfo = std::move(it->second);
            Fetches.erase(it);
        }
        const auto walkCollectionId = fetchInfo.DataCollectionId;
        Y_DEFER {
            if (auto* collection = Collections.FindPtr(fetchInfo.CollectionId)) {
                Y_ENSURE(collection->InFlightFetches);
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

        auto collection = Collections.FindPtr(msg->PageCollection->Label());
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
                && collection->PageSet.FindPage(paged.Offset) != fetchInfo.GlobsPage.Get();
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

    bool CanExpireCollection(const TCollection& collection) const {
        return !collection.Owners
            && !collection.PendingRequests
            && !collection.InFlightFetches
            && !collection.GlobsMetadata
            && Walks.IsIdle(collection.Id);
    }

    bool CanEvictForDetachedMetadata(const TCollection& collection) const {
        if (!collection.PageCollection || !CanExpireCollection(collection)) {
            return false;
        }
        if (const auto* blobs =
                dynamic_cast<const NTable::NPage::TExtBlobs*>(collection.PageCollection.Get());
            blobs && blobs->Origin)
        {
            const auto* source = Collections.FindPtr(blobs->Origin->CollectionId);
            if (source && source->GlobsMetadata == &collection) {
                return false;
            }
        }
        return AllOf(collection.PageSet, [](const auto& page) {
            return page->State == PageStateLoaded
                && page->CacheMode == ECacheMode::Regular
                && page->UseCount() == 1
                && page->PinCount() == 0;
        });
    }

    ui64 EvictDetachedMetadata(ui64 cacheLimit) {
        if (StatMetadataBytes <= cacheLimit
            || static_cast<ui64>(Counters.DetachedCollectionMetadataBytes->Val()) <= cacheLimit)
        {
            return 0;
        }

        TVector<TLogoBlobID> candidates;
        THashMap<const void*, size_t> candidateBufferRefs;
        ui64 reclaimableBytes = 0;
        for (const auto& [id, collection] : Collections) {
            if (!CanEvictForDetachedMetadata(collection)) {
                continue;
            }
            candidates.push_back(id);
            const auto& descriptor = *collection.PageCollection;
            reclaimableBytes += GetDescriptorBytes(descriptor);
            const auto& buffer = descriptor.GetMetadataBuffer();
            // Count the allocation only if no other collection keeps it in the ledger
            if (buffer.data()
                && ++candidateBufferRefs[buffer.data()] == MetadataBuffers.at(buffer.data()))
            {
                reclaimableBytes += buffer.GetAllocationSize();
            }
        }
        if (reclaimableBytes <= cacheLimit) {
            return 0;
        }

        // Detached metadata alone exceeds the limit, so its regular pages may be evicted below reservation
        ui64 evictedBytes = 0;
        THashSet<TCollection*> recheck;
        for (const auto& id : candidates) {
            if (StatMetadataBytes <= cacheLimit || reclaimableBytes <= cacheLimit) {
                break;
            }
            auto* collection = Collections.FindPtr(id);
            if (!collection || !CanEvictForDetachedMetadata(*collection)) {
                continue;
            }
            const ui64 metadataBefore = StatMetadataBytes;
            for (auto it = collection->PageSet.begin(); it != collection->PageSet.end();) {
                auto* page = (it++)->Get();
                evictedBytes += TPageTraits::GetSize(page);
                Cache.Erase(page);
                EvictNow(page, recheck);
            }
            recheck.erase(collection);
            TryDropExpiredCollection(*collection);
            reclaimableBytes -= Min(reclaimableBytes, metadataBefore - StatMetadataBytes);
        }
        Y_DEBUG_ABORT_UNLESS(recheck.empty());
        return evictedBytes;
    }

    void TryDropExpiredCollection(TCollection& collection) override {
        // Drop unnecessary collections from memory
        if (CanExpireCollection(collection) && collection.PageSet.empty()) {
            Y_DEBUG_ABORT_UNLESS(collection.InMemoryOwners.empty());
            // No waiters or fetches remain, so remaining registrations belong to redundant queued walks.
            while (!collection.Requests.Empty()) {
                collection.Requests.Front()->RetireQueuedWalk();
            }
            TCollection* source = nullptr;
            TSharedData globsBody;
            TPageLocation globsLocation;
            if (const auto* blobs =
                    dynamic_cast<const NTable::NPage::TExtBlobs*>(collection.PageCollection.Get());
                blobs && blobs->Origin)
            {
                source = Collections.FindPtr(blobs->Origin->CollectionId);
                if (source && source->GlobsMetadata == &collection) {
                    globsLocation = blobs->Origin->Location;
                    if (!source->PageSet.contains(globsLocation.Offset)
                        && !source->PendingRequests.contains(globsLocation.Offset))
                    {
                        globsBody = blobs->Raw;
                    }
                }
            }
            auto pageCollectionId = collection.Id;
            LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE, "Drop expired page collection " << pageCollectionId);
            Walks.EraseCollection(pageCollectionId);
            UpdateCollectionStats(collection, false);
            SetPageCollection(collection, {});
            Collections.erase(pageCollectionId);
            if (globsBody) {
                // Queue any insertion eviction for normal GC rather than expiring the source here
                auto* page = EnsurePage(*source, globsLocation, ECacheMode::Regular);
                page->ProvideBody(std::move(globsBody));
                AddActivePage(page);
                Evict(Cache.InsertUntouched(page));
            }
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
        TFetchInfo fetchInfo{ request.PageCollection->Label(), request.DataCollectionId, {} };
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

    void TryLoadInMemoryCollections() {
        if (PendingInMemoryPages.empty()) {
            return;
        }

        const ui64 usage = GetStatAllBytes();
        ui64 remainBytes = Min(Cache.GetLimit() > usage ? Cache.GetLimit() - usage : 0, // available in cache
            Config.GetInMemoryInFlyLimit() > InFlyInMemoryBytes ? Config.GetInMemoryInFlyLimit() - InFlyInMemoryBytes
                                                                : 0 // available in in-fly limit
        );
        // Reserve room for preloads already in flight, or their arrivals would evict each other.
        const ui64 tierRoomBytes = InMemoryTierRoomBytes();
        remainBytes = Min(remainBytes, tierRoomBytes > InFlyInMemoryBytes ? tierRoomBytes - InFlyInMemoryBytes : 0);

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
                    if (TPageTraits::GetSize(page) > remainBytes) {
                        RemoveAlivePage(page);
                        collection->PageSet.ErasePage(page->Offset);
                        break;
                    }
                    remainBytes -= TPageTraits::GetSize(page);
                    page->State = PageStateRequestedAsync;
                    pagesToRequest.push_back(location);
                    pagesToRequestBytes += page->Size;
                    InFlyInMemoryBytes += TPageTraits::GetSize(page);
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

    ui64 GetStatAllBytes() const {
        const ui64 pages = StatActiveBytes + StatPassiveBytes + StatLoadInFlyBytes;
        return pages + Min(StatMetadataBytes, Max<ui64>() - pages);
    }

    inline void AddActivePage(const TPage* page) {
        auto pageSize = TPageTraits::GetSize(page);
        StatActiveBytes += pageSize;
        Counters.ActivePages->Inc();
        Counters.ActiveBytes->Add(pageSize);
        if (page->CacheMode == ECacheMode::TryKeepInMemory) {
            ActiveInMemoryBytes += pageSize;
            Counters.ActiveInMemoryBytes->Add(pageSize);
        }
    }

    inline void RemoveActivePage(const TPage* page) {
        auto pageSize = TPageTraits::GetSize(page);
        Y_ENSURE(StatActiveBytes >= pageSize);
        StatActiveBytes -= pageSize;
        Counters.ActivePages->Dec();
        Counters.ActiveBytes->Sub(pageSize);
        if (page->CacheMode == ECacheMode::TryKeepInMemory) {
            Y_ENSURE(ActiveInMemoryBytes >= pageSize);
            ActiveInMemoryBytes -= pageSize;
            Counters.ActiveInMemoryBytes->Sub(pageSize);
        }
    }

    inline void AddPassivePage(const TPage* page) {
        auto pageSize = TPageTraits::GetSize(page);
        StatPassiveBytes += pageSize;
        Counters.PassivePages->Inc();
        Counters.PassiveBytes->Add(pageSize);
    }

    inline void RemovePassivePage(const TPage* page) {
        auto pageSize = TPageTraits::GetSize(page);
        Y_ENSURE(StatPassiveBytes >= pageSize);
        StatPassiveBytes -= pageSize;
        Counters.PassivePages->Dec();
        Counters.PassiveBytes->Sub(pageSize);
    }

    inline void AddInFlyPages(ui64 count, ui64 size) {
        ui64 totalBytes = size + sizeof(TPage) * count;
        StatLoadInFlyBytes += totalBytes;
        Counters.LoadInFlyPages->Add(count);
        Counters.LoadInFlyBytes->Add(totalBytes);
    }

    inline void RemoveInFlyPages(ui64 count, ui64 size) {
        ui64 totalBytes = size + sizeof(TPage) * count;
        Y_ENSURE(StatLoadInFlyBytes >= totalBytes);
        StatLoadInFlyBytes -= totalBytes;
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
        
        Send(NMemory::MakeMemoryControllerId(), new NMemory::TEvConsumerRegister(NMemory::EMemoryConsumerKind::SharedCache));

        Send(NConsole::MakeConfigsDispatcherID(SelfId().NodeId()),
            new NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest({
                NKikimrConsole::TConfigItem::BootstrapConfigItem, NKikimrConsole::TConfigItem::SharedCacheConfigItem}));

        Become(&TThis::StateFunc);

        ScheduleGC();
    }

    STFUNC(StateFunc) {
        const ui64 previousCacheLimit = Cache.GetLimit();
        const ui32 eventType = ev->GetTypeRewrite();
        bool gcWakeup = false;
        if (eventType == TKikimrEvents::TEvWakeup::EventType) {
            const auto tag = static_cast<EWakeupTag>(ev->Get<TKikimrEvents::TEvWakeup>()->Tag);
            gcWakeup = tag == EWakeupTag::DoGCScheduled || tag == EWakeupTag::DoGCManual;
        }

        switch (eventType) {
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
        DoGC(gcWakeup || Cache.GetLimit() < previousCacheLimit);
        TryLoadInMemoryCollections();
        if (Walks.HasActiveWalks()) {
            Walks.FinishReady();
        }

        Counters.MetadataBytes->Set(StatMetadataBytes);
        const ui64 usedBytes = GetStatAllBytes();
        Counters.UsedBytes->Set(usedBytes);
        if (MemoryConsumer) {
            MemoryConsumer->SetReport(
                {
                    .Used = usedBytes,
                    .Demand = usedBytes,
                    .Reclaimable = StatActiveBytes,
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
