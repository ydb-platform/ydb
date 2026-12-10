#pragma once
#include "flat_sausage_gut.h"
#include "flat_page_iface.h"
#include "shared_handle.h"
#include "shared_cache_events.h"
#include <ydb/core/util/page_map.h>
#include <util/system/compiler.h>

#include <variant>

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

    struct TPageCollection;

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
        const TPageCollection* const PageCollection;

        TPage(TPageOffset offset, size_t size, TSharedPageRef sharedBody, TPageCollection* pageCollection);

        bool IsSticky() const noexcept {
            // Note: because this method doesn't use TPage flags
            // it may be called from multiple threads later
            // also it doesn't affect offloading, only touched memory counting
            return PageCollection->IsStickyPage(Offset);
        }
    };

    struct TPageCollection : public TThrRefBase {
    private:
        struct TPageByOffsetHash {
            size_t operator()(const THolder<TPage>& page) const {
                return THash<TPageOffset>()(page->Offset);
            }

            size_t operator()(TPageOffset offset) const {
                return THash<TPageOffset>()(offset);
            }
        };

        struct TPageByOffsetEq {
            bool operator()(const THolder<TPage>& a, const THolder<TPage>& b) const {
                return a->Offset == b->Offset;
            }

            bool operator()(const THolder<TPage>& a, TPageOffset b) const {
                return a->Offset == b;
            }

            bool operator()(TPageOffset a, const THolder<TPage>& b) const {
                return a == b->Offset;
            }
        };

        using TOffsetPages = THashSet<THolder<TPage>, TPageByOffsetHash, TPageByOffsetEq>;
        using TIndexedPages = TPageMap<THolder<TPage>>;
        using EPageAddressing = NPageCollection::EPageAddressing;

        union TPageStorage {
            TPageStorage() noexcept {}

            ~TPageStorage() {}

            TOffsetPages ByOffset;
            TIndexedPages ByIndex;
        };

        struct TPageRange {
            struct TIterator {
                using value_type = THolder<TPage>;
                using difference_type = std::ptrdiff_t;
                using iterator_category = std::forward_iterator_tag;

                const THolder<TPage>& operator*() const noexcept {
                    if (const auto* indexed = std::get_if<TIndexedPages::TIterator>(&Position)) {
                        return (**indexed).second;
                    }
                    return *std::get<TOffsetPages::const_iterator>(Position);
                }

                TIterator& operator++() {
                    std::visit(
                        [](auto& iterator) {
                            ++iterator;
                        },
                        Position);
                    return *this;
                }

                TIterator operator++(int) {
                    auto copy = *this;
                    ++*this;
                    return copy;
                }

                bool operator==(const TIterator&) const = default;

                std::variant<TOffsetPages::const_iterator, TIndexedPages::TIterator> Position;
            };

            TIterator begin() const noexcept {
                return Collection.Addressing == EPageAddressing::PageIndex
                    ? TIterator{ Collection.PageMap.ByIndex.begin() }
                    : TIterator{ Collection.PageMap.ByOffset.begin() };
            }

            TIterator end() const noexcept {
                return Collection.Addressing == EPageAddressing::PageIndex
                    ? TIterator{ Collection.PageMap.ByIndex.end() }
                    : TIterator{ Collection.PageMap.ByOffset.end() };
            }

            const TPageCollection& Collection;
        };

    public:
        Y_FORCE_INLINE TPage* FindPage(NTable::NPage::TPageOffset offset) const noexcept {
            if (Addressing == EPageAddressing::PageIndex) {
                const auto pageId = offset.AsPageIndex();
                const auto& pages = PageMap.ByIndex;
                return pageId < pages.size() ? pages[pageId].Get() : nullptr;
            }
            return FindPageByOffset(offset);
        }

        EPage GetPageType(TPageId pageId) const noexcept {
            return EPage(PageCollection->Page(pageId).Type);
        }

        ui64 GetPageSize(TPageId pageId) const noexcept {
            return PageCollection->Page(pageId).Size;
        }

        auto GetPages() const noexcept {
            return TPageRange{ *this };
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
            auto page = MakeHolder<TPage>(offset, size, std::move(sharedBody), this);
            if (Addressing == EPageAddressing::PageIndex) {
                const auto pageId = offset.AsPageIndex();
                auto& pages = PageMap.ByIndex;
                Y_ENSURE(pageId < pages.size());
                return pages.emplace(pageId, std::move(page));
            }
            return PageMap.ByOffset.emplace(std::move(page)).second;
        }

        bool AddStickyPage(TPageOffset offset, size_t size, TSharedPageRef sharedBody) {
            Y_ENSURE(sharedBody.IsUsed());
            AddPage(offset, size, sharedBody);
            return StickyPages.emplace(offset, std::move(sharedBody)).second;
        }

        bool DropPage(NTable::NPage::TPageOffset offset, ui64* size = nullptr);

        void Clear() {
            if (Addressing == EPageAddressing::PageIndex) {
                PageMap.ByIndex.clear();
            } else {
                PageMap.ByOffset.clear();
            }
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
        ~TPageCollection() override;

    private:
        TPage* FindPageByOffset(TPageOffset offset) const noexcept;

        const EPageAddressing Addressing: 1;
        ECacheMode CacheMode: 2 = ECacheMode::Regular;

        // Addressing selects the active member, which owns pages with unused shared bodies.
        TPageStorage PageMap;

        // storing sticky pages used refs guarantees that they won't be offload from Shared Cache
        THashMap<TPageOffset, TSharedPageRef> StickyPages;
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
