#include "flat_sausagecache.h"
#include <util/generic/xrange.h>

#include <memory>

namespace NKikimr {
namespace NTabletFlatExecutor {

TSharedPageRef UnUse(TSharedPageRef sharedBody) {
    sharedBody.UnUse();
    return sharedBody;
}

TPrivatePageCache::TPage::TPage(TPageOffset offset, size_t size, TSharedPageRef sharedBody, TPageCollection* pageCollection)
    : Offset(offset)
    , Size(size)
    , SharedBody(UnUse(std::move(sharedBody)))
    , PageCollection(pageCollection)
{
    Y_ENSURE(SharedBody);
}

TPrivatePageCache::TPageCollection::TPageCollection(
        TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection)
    : Id(pageCollection->Label())
    , PageCollection(std::move(pageCollection))
    , Addressing(PageCollection->GetPageAddressing())
{
    if (Addressing == EPageAddressing::PageIndex) {
        TIndexedPages pages;
        pages.resize(PageCollection->MetaPages());
        std::construct_at(&PageMap.ByIndex, std::move(pages));
    } else {
        // Total() counts every disk page. Let the hash set grow as pages are cached.
        std::construct_at(&PageMap.ByOffset);
    }
}

TPrivatePageCache::TPageCollection::TPageCollection(const TPageCollection& pageCollection)
    : TPageCollection(pageCollection.PageCollection)
{
    StickyPages = pageCollection.StickyPages;
    CacheMode = pageCollection.CacheMode;
    if (Addressing == EPageAddressing::ByteOffset) {
        PageMap.ByOffset.reserve(pageCollection.PageMap.ByOffset.size());
    }
    for (const auto& page : pageCollection.GetPages()) {
        Y_ASSERT(page);
        AddPage(page->Offset, page->Size, page->SharedBody);
    }
}

TPrivatePageCache::TPageCollection::~TPageCollection() {
    if (Addressing == EPageAddressing::PageIndex) {
        std::destroy_at(&PageMap.ByIndex);
    } else {
        std::destroy_at(&PageMap.ByOffset);
    }
}

TPrivatePageCache::TPage* TPrivatePageCache::TPageCollection::FindPageByOffset(
    TPageOffset offset) const noexcept
{
    const auto& pages = PageMap.ByOffset;
    const auto it = pages.find(offset);
    return it != pages.end() ? it->Get() : nullptr;
}

bool TPrivatePageCache::TPageCollection::DropPage(TPageOffset offset, ui64* size) {
    if (Addressing == EPageAddressing::PageIndex) {
        const auto pageId = offset.AsPageIndex();
        auto& pages = PageMap.ByIndex;
        if (pageId >= pages.size()) {
            return false;
        }
        const auto& page = pages[pageId];
        if (!page) {
            return false;
        }
        if (size) {
            *size = page->Size;
        }
        return pages.erase(pageId);
    }
    auto& pages = PageMap.ByOffset;
    const auto it = pages.find(offset);
    if (it == pages.end()) {
        return false;
    }
    if (size) {
        *size = (*it)->Size;
    }
    pages.erase(it);
    return true;
}

TPrivatePageCache::TPageCollection* TPrivatePageCache::FindPageCollection(const TLogoBlobID &id) const {
    auto *pageCollection = PageCollections.FindPtr(id);
    return pageCollection ? pageCollection->Get() : nullptr;
}

TPrivatePageCache::TPageCollection* TPrivatePageCache::GetPageCollection(const TLogoBlobID &id) const {
    auto pageCollection = FindPageCollection(id);
    Y_ENSURE(pageCollection, "trying to get unknown page collection");
    return pageCollection;
}

THashMap<TLogoBlobID, THashSet<TPageOffset>> TPrivatePageCache::AddPageCollection(TIntrusivePtr<TPageCollection> pageCollection) {
    auto inserted = PageCollections.insert(decltype(PageCollections)::value_type(pageCollection->Id, pageCollection));
    Y_ENSURE(inserted.second, "double registration of page collection is forbidden");
    ++Stats.PageCollections;

    THashMap<TLogoBlobID, THashSet<TPageOffset>> sharedCacheTouches;
    for (const auto& page : pageCollection->GetPages()) {
        Y_ASSERT(page);

        Stats.SharedBodyBytes += page->Size;
        if (pageCollection->IsStickyPage(page->Offset)) {
            Stats.StickyBytes += page->Size;
        }

        // notify shared cache that we have a page handle
        sharedCacheTouches[page->PageCollection->Id].insert(page->Offset);
    }

    if (pageCollection->GetCacheMode() == ECacheMode::TryKeepInMemory) {
        Stats.TryKeepInMemoryBytes += pageCollection->PageCollection->BackingSize();
    }

    return sharedCacheTouches;
}

void TPrivatePageCache::DropPageCollection(TPageCollection *pageCollection) {
    for (const auto& page : pageCollection->GetPages()) {
        Y_ASSERT(page);

        Stats.SharedBodyBytes -= page->Size;
        if (pageCollection->IsStickyPage(page->Offset)) {
            Stats.StickyBytes -= page->Size;
        }
    }

    if (pageCollection->GetCacheMode() == ECacheMode::TryKeepInMemory) {
        Stats.TryKeepInMemoryBytes -= pageCollection->PageCollection->BackingSize();
    }

    pageCollection->Clear();

    PageCollections.erase(pageCollection->Id);
    --Stats.PageCollections;
}

TSharedPageRef TPrivatePageCache::TryGetPage(TPageOffset offset, TPageCollection *pageCollection) {
    auto page = pageCollection->FindPage(offset);
    if (!page) {
        return {};
    }

    auto sharedBody = page->SharedBody;
    if (!sharedBody.Use()) {
        DropPage(offset, pageCollection);
        return {};
    }

    return std::move(sharedBody);
}

void TPrivatePageCache::DropPage(TPageOffset offset, TPageCollection* pageCollection) {
    ui64 size;
    if (pageCollection->DropPage(offset, &size)) {
        Y_ENSURE(!pageCollection->IsStickyPage(offset),
            "Cannot drop sticky page " << offset << " from collection " << pageCollection->Id);
        Stats.SharedBodyBytes -= size;
    }
}

void TPrivatePageCache::AddPage(TPageOffset offset, size_t size, const TSharedPageRef& sharedBody, TPageCollection *pageCollection)
{
    if (pageCollection->AddPage(offset, size, sharedBody)) {
        Stats.SharedBodyBytes += size;
    }
}

void TPrivatePageCache::AddStickyPage(TPageOffset offset, size_t size, TSharedPageRef sharedBody, TPageCollection *pageCollection)
{
    AddPage(offset, size, sharedBody, pageCollection);
    if (pageCollection->AddStickyPage(offset, size, std::move(sharedBody))) {
        Stats.StickyBytes += size;
    }
}

bool TPrivatePageCache::UpdateCacheMode(ECacheMode newCacheMode, TPageCollection *pageCollection)
{
    auto oldCacheMode = pageCollection->GetCacheMode();
    if (oldCacheMode == newCacheMode) {
        return false;
    }

    auto tryKeepInMemoryBytesDelta = pageCollection->PageCollection->BackingSize();
    if (oldCacheMode == ECacheMode::TryKeepInMemory) {
        Stats.TryKeepInMemoryBytes -= tryKeepInMemoryBytesDelta;
    }

    pageCollection->SetCacheMode(newCacheMode);

    if (newCacheMode == ECacheMode::TryKeepInMemory) {
        Stats.TryKeepInMemoryBytes += tryKeepInMemoryBytesDelta;
    }

    return true;
};

THashMap<TLogoBlobID, TIntrusivePtr<TPrivatePageCache::TPageCollection>> TPrivatePageCache::DetachPrivatePageCache() {
    THashMap<TLogoBlobID, TIntrusivePtr<TPrivatePageCache::TPageCollection>> result;

    for (const auto &[pageCollectionId, pageCollection] : PageCollections) {
        result.insert(std::make_pair(pageCollectionId, MakeIntrusive<TPageCollection>(*pageCollection)));
    }

    return result;
}

}}
