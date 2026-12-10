#include "flat_sausage_align.h"
#include "flat_sausage_meta.h"
#include <library/cpp/digest/crc32c/crc32c.h>
#include <util/system/unaligned_mem.h>

namespace NKikimr {
namespace NPageCollection {

namespace {

ui32 ReadDataGroup(const TSharedData& raw, ui32 pageTableGroup) {
    Y_ENSURE(raw.size() >= sizeof(THeader));
    const auto header = ReadUnaligned<THeader>(raw.data());
    if (header.Magic == Magic) {
        return pageTableGroup;
    }
    Y_ENSURE(header.Magic == MagicWithDataGroup, "Unknown page collection metadata format");
    const ui64 entriesOffset = sizeof(THeader) + ui64(header.Blobs) * sizeof(TBlobId);
    const ui64 fixedBytes = entriesOffset + ui64(header.Pages) * (sizeof(TEntry) + sizeof(TExtra)) + 2 * sizeof(ui32);
    Y_ENSURE(raw.size() >= fixedBytes, "Truncated page collection metadata");
    const auto* entries = reinterpret_cast<const TEntry*>(raw.begin() + entriesOffset);
    const ui64 inplaceBytes = header.Pages ? entries[header.Pages - 1].Inplace : 0;
    Y_ENSURE(inplaceBytes == raw.size() - fixedBytes, "Invalid page collection metadata trailer");
    const ui32 group = ReadUnaligned<ui32>(raw.end() - 2 * sizeof(ui32));
    Y_ENSURE(group != TLargeGlobId::InvalidGroup, "Invalid page collection data group");
    return group;
}

}

TMeta::TMeta(TSharedData raw, ui32 pageTableGroup)
    : Raw(std::move(raw))
    , PageTableGroup(pageTableGroup)
    , Group(ReadDataGroup(Raw, PageTableGroup))
{
    Header = (const NPageCollection::THeader *)Raw.data();

    if (Header->Pages == 0)
        return;

    auto * const blobs = (const TLogoBlobID *)(Header + 1);

    Index = (const NPageCollection::TEntry*)(blobs + Header->Blobs);
    Extra = (const NPageCollection::TExtra*)(Index + Header->Pages);
    InboundData = (const char *)(Extra + Header->Pages);

    if (const auto blobs = Blobs()) {
        ui64 offset = 0;

        Steps.reserve(blobs.size());
        for (auto &one: blobs)
            Steps.push_back(offset += one.BlobSize());
    }

    /* Crc32 stores pages - 1 per skip entry (not the raw count, see TRecord::PushSkip);
       Total = MetaPages + SkippedPages gives the correct full page count. */
    SkippedPages_ = (Extra[0].Type == ui32(NTable::NPage::EPage::Skip) ? Extra[0].Crc32 : 0);
}

size_t TMeta::BackingSize() const noexcept
{
    return Steps ? Steps.back() : 0;
}

TBorder TMeta::Bounds(ui32 begin, ui32 end) const
{
    Y_ENSURE(begin <= end && Max(begin, end) < Header->Pages);

    const ui64 offset = (begin == 0) ? 0 : Index[begin - 1].Page;

    return TAlign(Steps).Lookup(offset, Index[end].Page - offset);
}

TInfo TMeta::Page(ui32 page) const
{
    Y_ENSURE(page < Header->Pages,
            "Requested page " << page << " out of " << Header->Pages << " total pages");

    return { GetPageSize(page), Extra[page].Type };
}

ui32 TMeta::GetPageType(ui32 pageId) const
{
    Y_DEBUG_ABORT_UNLESS(pageId < Header->Pages);
    return Extra[pageId].Type;
}

ui32 TMeta::GetPageChecksum(ui32 pageId) const
{
    Y_DEBUG_ABORT_UNLESS(pageId < Header->Pages);
    return Extra[pageId].Crc32;
}

ui64 TMeta::GetPageSize(ui32 pageId) const
{
    Y_DEBUG_ABORT_UNLESS(pageId < Header->Pages);

    const ui64 begin = (pageId == 0) ? 0 : Index[pageId - 1].Page;
    return Index[pageId].Page - begin;
}

NTable::NPage::TPageLocation TMeta::GetLocation(ui32 pageId) const
{
    Y_ENSURE(pageId < Header->Pages);
    Y_ENSURE(Extra[pageId].Type != ui32(NTable::NPage::EPage::Skip),
        "Cannot get location for skip page entry by pageId");

    const ui64 offset = (pageId == 0) ? 0 : Index[pageId - 1].Page;
    const ui64 size = Index[pageId].Page - offset;

    return NTable::NPage::TPageLocation::FromByteOffset(offset, size, static_cast<NTable::NPage::EPage>(Extra[pageId].Type), Extra[pageId].Crc32);
}

TPageLocation TMeta::GetPageIndexLocation(ui32 pageId) const {
    Y_ENSURE(
        pageId < Header->Pages,
        "Requested page " << pageId << " out of " << Header->Pages << " total pages");

    const auto& entry = Extra[pageId];
    return TPageLocation::FromPageIndex(
        pageId, GetPageSize(pageId), static_cast<NTable::NPage::EPage>(entry.Type), entry.Crc32);
}

TBorder TMeta::Bounds(const NTable::NPage::TPageLocation& location) const
{
    Y_ENSURE(!location.Offset.IsMax());
    if (!location.Offset.IsByteOffset()) {
        // Resolve the page index to a byte range and validate the size against metadata.
        const auto pageId = location.Offset.AsPageIndex();
        Y_ENSURE(pageId < Header->Pages,
            "Requested page " << pageId << " out of " << Header->Pages << " total pages");
        const ui64 offset = pageId ? Index[pageId - 1].Page : 0;
        const ui64 size = Index[pageId].Page - offset;
        Y_DEBUG_ABORT_UNLESS(location.Size == size,
            "Size mismatch at page %" PRIu32 ": location claims %" PRIu64 " but meta has %" PRIu64,
            pageId, location.Size, size);
        return TAlign(Steps).Lookup(offset, size);
    }
    return TAlign(Steps).Lookup(location.GetByteOffset(), location.Size);
}

TStringBuf TMeta::GetPageInplaceData(ui32 pageId) const
{
    Y_DEBUG_ABORT_UNLESS(pageId < Header->Pages);

    const ui64 end = Index[pageId].Inplace;
    const ui64 begin = (pageId == 0) ? 0 : Index[pageId - 1].Inplace;

    return TStringBuf(InboundData + begin, InboundData + end);
}

ui32 Checksum(TArrayRef<const char> body) noexcept
{
    return Crc32c(body.data(), body.size());
}

}
}
