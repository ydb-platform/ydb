#pragma once

#include "defs.h"
#include "flat_bio_events.h"
#include "shared_handle.h"
#include "shared_page.h"
#include <ydb/core/protos/shared_cache.pb.h>

#include <util/generic/map.h>
#include <util/generic/set.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

namespace NKikimr::NSharedCache {
    using EPriority = NTabletFlatExecutor::NBlockIO::EPriority;
    using TPageId = NTable::NPage::TPageId;

    enum class EWakeupTag {
        DoGCScheduled = 1,
        DoGCManual = 2,
        DoLimitDecrease = 3,
        ContinueBTreeWalk = 4,
    };

    enum EEv {
        EvBegin = EventSpaceBegin(TKikimrEvents::ES_FLAT_EXECUTOR),

        EvTouch = EvBegin + 512,
        EvUnregister,
        EvDetach,
        EvAttach,
        EvSaveCompactedPages,
        EvRequest,
        EvResult,
        EvUpdated,
        EvStickyCollectionPages,

        EvEnd

        /* +1024 range is reserved for scan events */
    };

    enum class ERequestTypeCookie : ui64 {
        Undefined = 0,
        Transaction = 1,
        StickyPages,
        PendingInit,
        BootLogic,
        TryKeepInMemPages,
    };

    static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_FLAT_EXECUTOR), "");

    struct TEvUnregister : public TEventLocal<TEvUnregister, EvUnregister> {
    };

    struct TEvDetach : public TEventLocal<TEvDetach, EvDetach> {
        const TLogoBlobID PageCollectionId;

        TEvDetach(const TLogoBlobID &pageCollectionId)
            : PageCollectionId(pageCollectionId)
        {}
    };

    // notifies Shared Cache about Private Cache owned shared bodies
    // so it can send back dropped pages
    struct TEvSync : public TEventLocal<TEvSync, EvTouch> {
        THashMap<TLogoBlobID, THashSet<TPageOffset>> Pages;

        TEvSync(THashMap<TLogoBlobID, THashSet<TPageOffset>> &&pages)
            : Pages(std::move(pages))
        {}
    };

    struct TEvAttach : public TEventLocal<TEvAttach, EvAttach> {
        struct TBtreeSeed {
            enum class EVersion : ui8 {
                V1,
                V2,
            };

            TLogoBlobID IndexCollectionId;
            TLogoBlobID DataCollectionId;
            NTable::NPage::TPageLocation Root;
            ui32 LevelCount = 0;
            bool QueueDataPages = true;
            bool Sticky = false;
            bool IndexCollectionSticky = false;

            EVersion Version = EVersion::V2;

            bool operator==(const TBtreeSeed&) const = default;
        };

        TIntrusiveConstPtr<NPageCollection::IPageCollection> PageCollection;
        ECacheMode CacheMode;
        // Both endpoints receive the seeds. Only V2 seeds on the data endpoint register walks.
        // An empty vector withdraws the sender's walks for this collection.
        TVector<TBtreeSeed> BtreeSeeds;
        // Revisit unchanged sticky seeds after the owner's private cache is recreated.
        bool ReplayStickyWalk = false;

        TEvAttach(TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection, ECacheMode cacheMode,
            TVector<TBtreeSeed> btreeSeeds = {}, bool replayStickyWalk = false)
            : PageCollection(std::move(pageCollection))
            , CacheMode(cacheMode)
            , BtreeSeeds(std::move(btreeSeeds))
            , ReplayStickyWalk(replayStickyWalk)
        {
        }
    };

    // Note: compacted pages do not have an owner yet
    // at first they should be accepted by an executor
    // and it will send TEvAttach itself when it have happened
    struct TEvSaveCompactedPages : public TEventLocal<TEvSaveCompactedPages, EvSaveCompactedPages> {
        TIntrusiveConstPtr<NPageCollection::IPageCollection> PageCollection;
        TVector<TIntrusivePtr<TPage>> Pages;

        TEvSaveCompactedPages(TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection)
            : PageCollection(std::move(pageCollection))
        {
        }
    };

    struct TEvRequest : public TEventLocal<TEvRequest, EvRequest> {
        TEvRequest(
            EPriority priority,
            TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection,
            TVector<TPageLocation> pages,
            ui64 cookie = 0)
            : Priority(priority)
            , PageCollection(std::move(pageCollection))
            , Pages(std::move(pages))
            , Cookie(cookie)
        { }

        TEvRequest(
            EPriority priority,
            TVector<TIntrusiveConstPtr<NPageCollection::IPageCollection>> metadataCollections,
            ui64 cookie = 0)
            : Priority(priority)
            , PageCollection(metadataCollections.empty() ? nullptr : metadataCollections.front())
            , Cookie(cookie)
            , MetadataCollections(std::move(metadataCollections)) {
            Y_ENSURE(!MetadataCollections.empty());
        }

        const EPriority Priority;
        // Metadata requests expose the first candidate here for observers
        TIntrusiveConstPtr<NPageCollection::IPageCollection> PageCollection;
        TVector<TPageLocation> Pages;
        TIntrusivePtr<NPageCollection::TPagesWaitPad> WaitPad;
        NWilson::TTraceId TraceId;
        const ui64 Cookie;
        // Find or register matching metadata and retain it until the sender detaches or unregisters
        TVector<TIntrusiveConstPtr<NPageCollection::IPageCollection>> MetadataCollections;
    };

    struct TEvResult : public TEventLocal<TEvResult, EvResult> {
        using EStatus = NKikimrProto::EReplyStatus;

        TEvResult(
            TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection,
            EStatus status,
            ui64 cookie,
            TIntrusivePtr<NPageCollection::TPagesWaitPad> waitPad = {})
            : Status(status)
            , PageCollection(std::move(pageCollection))
            , WaitPad(std::move(waitPad))
            , Cookie(cookie)
        { }

        TEvResult(
            TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection,
            TVector<TIntrusiveConstPtr<NPageCollection::IPageCollection>> sharedCollections,
            ui64 cookie)
            : Status(NKikimrProto::OK)
            , PageCollection(std::move(pageCollection))
            , SharedCollections(std::move(sharedCollections))
            , Cookie(cookie) {
            Y_ENSURE(!SharedCollections.empty());
        }

        void Describe(IOutputStream &out) const
        {
            out
                << "TEvResult{" << Pages.size() << " pages"
                << " " << PageCollection->Label()
                << " " << (Status == NKikimrProto::OK ? "ok" : "fail")
                << " " << NKikimrProto::EReplyStatus_Name(Status) << "}";
        }

        ui64 Bytes() const
        {
            return
                std::accumulate(Pages.begin(), Pages.end(), ui64(0),
                    [](ui64 bytes, const TLoaded& loaded)
                        { return bytes + loaded.Size; });
        }

        struct TLoaded {
            TLoaded(NTable::NPage::TPageOffset offset, size_t size, TSharedPageRef page)
                : Offset(offset)
                , Size(size)
                , Page(std::move(page))
            { }

            NTable::NPage::TPageOffset Offset;
            size_t Size;
            TSharedPageRef Page;
        };

        const EStatus Status;
        const TIntrusiveConstPtr<NPageCollection::IPageCollection> PageCollection;
        TVector<TLoaded> Pages;
        // Metadata results in request order. PageCollection echoes the first candidate
        TVector<TIntrusiveConstPtr<NPageCollection::IPageCollection>> SharedCollections;
        TIntrusivePtr<NPageCollection::TPagesWaitPad> WaitPad;
        const ui64 Cookie;
    };

    struct TEvUpdated : public TEventLocal<TEvUpdated, EvUpdated> {
        THashMap<TLogoBlobID, THashSet<TPageOffset>> DroppedPages;
    };

    // The pages of a sticky collection, for the owner to fetch and keep.
    struct TEvStickyCollectionPages : public TEventLocal<TEvStickyCollectionPages, EvStickyCollectionPages> {
        static constexpr size_t MaxBatchLocations = 1024;

        TEvStickyCollectionPages(TLogoBlobID collectionId, TVector<TPageLocation> locations)
            : CollectionId(std::move(collectionId))
            , Locations(std::move(locations))
        {}

        const TLogoBlobID CollectionId;
        TVector<TPageLocation> Locations;
    };
}

template<> inline
void Out<NKikimr::NTable::NPage::TPageLocation>(IOutputStream& o, const NKikimr::NTable::NPage::TPageLocation& val) {
    val.Describe(o);
}

template<> inline
void Out<NKikimr::NTable::NPage::TPageOffset>(IOutputStream& o, const NKikimr::NTable::NPage::TPageOffset& val) {
    val.Describe(o);
}

template<> inline
void Out<TVector<NKikimr::NTable::NPage::TPageLocation>>(IOutputStream& o, const TVector<NKikimr::NTable::NPage::TPageLocation>& vec) {
    o << "[ ";
    for (const auto& x : vec)
        o << x << ' ';
    o << "]";
}

template<> inline
void Out<THashSet<NKikimr::NTable::NPage::TPageOffset>>(IOutputStream& o, const THashSet<NKikimr::NTable::NPage::TPageOffset>& set) {
    o << "[ ";
    for (const auto& x : set)
        o << x << ' ';
    o << "]";
}

template<> inline
void Out<NKikimr::NTabletFlatExecutor::NBlockIO::EPriority>(
        IOutputStream& o,
        NKikimr::NTabletFlatExecutor::NBlockIO::EPriority value)
{
    switch (value) {
    case NKikimr::NTabletFlatExecutor::NBlockIO::EPriority::Fast:
        o << "Online";
        break;
    case NKikimr::NTabletFlatExecutor::NBlockIO::EPriority::Bkgr:
        o << "AsyncLoad";
        break;
    case NKikimr::NTabletFlatExecutor::NBlockIO::EPriority::Bulk:
        o << "Scan";
        break;
    default:
        o << static_cast<ui32>(value);
        break;
    }
}
