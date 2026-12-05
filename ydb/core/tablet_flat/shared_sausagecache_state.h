#pragma once

#include "flat_bio_events.h"
#include "shared_cache_events.h"
#include "shared_page.h"

#include <util/generic/set.h>

namespace NKikimr::NSharedCache {

struct TCollection;

struct TCollectionRequestTag {};

struct TRequest : public TSimpleRefCount<TRequest>, public TIntrusiveListItem<TRequest>,
                  public TIntrusiveListItem<TRequest, TCollectionRequestTag> {
    ~TRequest();
    void ReleaseCollection();
    void RetireQueuedWalk();
    bool IsResponded() const {
        return !Sender;
    }

    void MarkResponded() {
        Sender = {};
    }

    TLogoBlobID Label;
    TActorId Sender;
    NTabletFlatExecutor::NBlockIO::EPriority Priority;
    TIntrusiveConstPtr<NPageCollection::IPageCollection> PageCollection;
    TCollection* CollectionOwner = nullptr;
    ui64 EventCookie = 0;
    ui64 RequestCookie = 0;
    ui64 PendingBlocks = 0;
    TVector<TEvResult::TLoaded> ReadyPages;
    TDeque<TPageOffset> QueuePagesToRequest; // FIXME: store first pending page
    TIntrusivePtr<NPageCollection::TPagesWaitPad> WaitPad;
    NWilson::TTraceId TraceId;
    TLogoBlobID DataCollectionId;
};

// pending request, index in ready blocks for page
using TPendingRequests = THashMap<TIntrusivePtr<TRequest>, ui32>;

struct TPageByOffsetHash {
    size_t operator()(const TIntrusivePtr<TPage>& ptr) const {
        return THash<TPageOffset>()(ptr->Offset);
    }

    size_t operator()(TPageOffset offset) const {
        return THash<TPageOffset>()(offset);
    }
};

struct TPageByOffsetEq {
    bool operator()(const TIntrusivePtr<TPage>& a, const TIntrusivePtr<TPage>& b) const {
        return a->Offset == b->Offset;
    }

    bool operator()(const TIntrusivePtr<TPage>& a, TPageOffset b) const {
        return a->Offset == b;
    }

    bool operator()(TPageOffset a, const TIntrusivePtr<TPage>& b) const {
        return a == b->Offset;
    }
};

using TPageSetBase = THashSet<TIntrusivePtr<TPage>, TPageByOffsetHash, TPageByOffsetEq>;

class TPageSet : public TPageSetBase {
public:
    using TPageSetBase::TPageSetBase;

    TPage* FindPage(TPageOffset offset) const {
        auto it = find(offset);
        return it != end() ? it->Get() : nullptr;
    }

    bool ErasePage(TPageOffset offset) {
        auto it = find(offset);
        if (it == end()) {
            return false;
        }
        erase(it);
        return true;
    }
};

struct TCollection {
    TCollection() = default;
    ~TCollection();
    TCollection(const TCollection&) = delete;
    TCollection& operator=(const TCollection&) = delete;
    TCollection(TCollection&&) = delete;
    TCollection& operator=(TCollection&&) = delete;

    TLogoBlobID Id;
    TIntrusiveConstPtr<NPageCollection::IPageCollection> PageCollection;
    // Keep the source registered while its Globs are represented by a metadata collection
    TCollection* GlobsMetadata = nullptr;
    size_t InFlightFetches = 0;
    // Allows queued walk retirement and safe request teardown when the cache actor stops
    TIntrusiveList<TRequest, TCollectionRequestTag> Requests;
    TSet<TActorId> InMemoryOwners;
    TSet<TActorId> Owners;
    TPageSet PageSet;
    ui64 TotalSize;
    ui64 AliveBytes; // Include sizes of all pages presented in the PageSet (Active + Passive + InFly)
    ui64 TotalPages = 0;
    bool SkipV1IndexPreload = false;
    THashMap<TPageOffset, TPendingRequests> PendingRequests;
    TDeque<TPageOffset> DroppedPages;

    void AddRequest(TRequest& request);
    void RemoveRequest(TRequest& request);

    Y_FORCE_INLINE bool CanPreload(EPage type) const {
        return type != EPage::Skip
            && type != EPage::Globs
            && (!SkipV1IndexPreload || type != EPage::BTreeIndex);
    }

    ECacheMode GetCacheMode() {
        return InMemoryOwners ? ECacheMode::TryKeepInMemory : ECacheMode::Regular;
    }
};

} // namespace NKikimr::NSharedCache
