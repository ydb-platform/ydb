#pragma once
#include "flat_sausage_gut.h"
#include "flat_page_iface.h"
#include "shared_handle.h"
#include "shared_cache_events.h"
#include <ydb/core/util/page_map.h>

namespace NKikimr {
namespace NTabletFlatExecutor {

using namespace NSharedCache;

class TPrivatePageCache {
public:
    // TODO: provide a way to get TSharedData from used TSharedPageRef directly
    struct TPinnedPage {
        TSharedPageRef SharedBody;
        TSharedData PinnedBody;

        explicit TPinnedPage(TSharedPageRef sharedBody)
            : SharedBody(std::move(sharedBody))
            , PinnedBody(TPinnedPageRef(SharedBody).GetData())
        {}
    };

    struct TStats {
        ui64 PageCollections = 0;
        ui64 SharedBodyBytes = 0;
        ui64 StickyBytes = 0;
        ui64 TryKeepInMemoryBytes = 0;
    };

    struct TPage : TNonCopyable {
        const TPageOffset Offset;
        const size_t Size;
        const TSharedPageRef SharedBody;

        TPage(TPageOffset offset, size_t size, TSharedPageRef sharedBody);
    };

    struct TPageCollection : public TThrRefBase {
        const TPage* FindPage(TPageId pageId) const noexcept {
            return FindPage(PageCollection->GetLocation(pageId).Offset);
        }

        const TPage* FindPage(NTable::NPage::TPageOffset offset) const noexcept {
            auto it = PageMap.find(offset);
            return it != PageMap.end() ? &*it : nullptr;
        }

        EPage GetPageType(TPageId pageId) const noexcept {
            return EPage(PageCollection->Page(pageId).Type);
        }

        ui64 GetPageSize(TPageId pageId) const noexcept {
            return PageCollection->Page(pageId).Size;
        }

        const auto& GetPageMap() const noexcept {
            return PageMap;
        }

        bool IsStickyPage(TPageId pageId) const noexcept {
            return IsStickyPage(PageCollection->GetLocation(pageId).Offset);
        }

        bool IsStickyPage(TPageOffset offset) const noexcept {
            return StickyPages.contains(offset);
        }

        ECacheMode GetCacheMode() const noexcept {
            return CacheMode;
        }

        // Mutable methods can be only called on a construction stage or from a Private Cache
        // Otherwise stat counters would be out of sync

        bool AddPage(TPageOffset offset, size_t size, TSharedPageRef sharedBody) {
            TPageMap::insert_ctx ctx;
            if (PageMap.find(offset, ctx) != PageMap.end()) {
                Y_ENSURE(sharedBody);
                return false;
            }
            PageMap.emplace_direct(ctx, offset, size, std::move(sharedBody));
            return true;
        }

        bool AddStickyPage(TPageOffset offset, size_t size, TSharedPageRef sharedBody) {
            Y_ENSURE(sharedBody.IsUsed());
            AddPage(offset, size, sharedBody);
            return StickyPages.emplace(offset, std::move(sharedBody)).second;
        }

        bool DropPage(NTable::NPage::TPageOffset offset, ui64 *size = nullptr) {
            auto it = PageMap.find(offset);
            if (it == PageMap.end()) return false;
            if (size) {
                *size = it->Size;
            }
            PageMap.erase(it);
            return true;
        }

        void Clear() {
            PageMap.clear();
            StickyPages.clear();
        }

        void SetCacheMode(ECacheMode cacheMode) {
            CacheMode = cacheMode;
        }

        NTable::NPage::TPageLocation GetLocation(ui32 pageId) const {
            return PageCollection->GetLocation(pageId);
        }

        const TLogoBlobID Id;
        const TIntrusiveConstPtr<NPageCollection::IPageCollection> PageCollection;

        explicit TPageCollection(TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection);
        TPageCollection(const TPageCollection &pageCollection);

    private:
        struct TPageByOffsetHash {
            size_t operator()(const TPage& page) const noexcept {
                return (*this)(page.Offset);
            }

            size_t operator()(TPageOffset offset) const noexcept {
                return THash<TPageOffset>()(offset);
            }
        };

        struct TPageByOffsetEq {
            bool operator()(const TPage& a, const TPage& b) const noexcept {
                return (*this)(a, b.Offset);
            }

            bool operator()(const TPage& page, TPageOffset offset) const noexcept {
                return page.Offset == offset;
            }
        };

        using TPageMap = THashSet<TPage, TPageByOffsetHash, TPageByOffsetEq>;

        // all pages in PageMap have valid unused shared body
        TPageMap PageMap;

        // storing sticky pages used refs guarantees that they won't be offload from Shared Cache
        THashMap<TPageOffset, TSharedPageRef> StickyPages;
        ECacheMode CacheMode = ECacheMode::Regular;
    };

public:
    TPageCollection* FindPageCollection(const TLogoBlobID &id) const;
    TPageCollection* GetPageCollection(const TLogoBlobID &id) const;
    THashMap<TLogoBlobID, THashSet<TPageOffset>> AddPageCollection(TIntrusivePtr<TPageCollection> pageCollection);
    void DropPageCollection(TPageCollection *pageCollection);

    const TStats& GetStats() const { return Stats; }

    TSharedPageRef TryGetPage(TPageOffset offset, TPageCollection *pageCollection);

    void DropPage(TPageOffset offset, TPageCollection *pageCollection);
    void AddPage(TPageOffset offset, size_t size, const TSharedPageRef& sharedBody, TPageCollection *pageCollection);
    void AddStickyPage(TPageOffset offset, size_t size, TSharedPageRef sharedBody, TPageCollection *pageCollection);
    bool UpdateCacheMode(ECacheMode newCacheMode, TPageCollection *pageCollection);

    THashMap<TLogoBlobID, TIntrusivePtr<TPageCollection>> DetachPrivatePageCache();

private:
    THashMap<TLogoBlobID, TIntrusivePtr<TPageCollection>> PageCollections;

    TStats Stats;
};

}}
