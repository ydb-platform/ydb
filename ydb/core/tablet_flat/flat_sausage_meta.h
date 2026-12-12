#pragma once

#include "flat_sausage_misc.h"
#include "flat_sausage_layout.h"
#include "flat_sausage_solid.h"

#include <ydb/library/actors/util/shared_data.h>

#include <utility>

namespace NKikimr {
namespace NPageCollection {

    class TMeta {
    public:
        TMeta(TSharedData blob, ui32 group);
        ~TMeta();

        ui32 TotalPages() const noexcept { return Header->Pages; }

        inline TArrayRef<const TLogoBlobID> Blobs() const noexcept
        {
            auto *blobs = reinterpret_cast<const TLogoBlobID *>(Header + 1);

            return TArrayRef<const TLogoBlobID>(blobs,  Header->Blobs);
        }

        inline TBorder Bounds(ui32 page) const
        {
            return Bounds(page, page);
        }

        inline TGlobId Glob(ui32 blob) const
        {
            return { Blobs()[blob], Group };
        }

        size_t BackingSize() const noexcept;

        ui64 GetMemoryUsage() const noexcept {
            return sizeof(TMeta) + Steps.capacity() * sizeof(ui64) + Raw.GetAllocationSize();
        }
        TBorder Bounds(ui32 begin, ui32 end) const;
        TInfo Page(ui32 page) const;
        ui32 GetPageType(ui32 pageId) const;
        ui32 GetPageChecksum(ui32 pageId) const;
        ui64 GetPageSize(ui32 pageId) const;
        TStringBuf GetPageInplaceData(ui32 pageId) const;

        /* Number of data/btree pages absorbed into EPage::Skip entries.
           Recovered from the Crc32 field of each skip entry. */
        ui32 SkippedPages() const noexcept { return SkippedPages_; };

        TBorder Bounds(const NTable::NPage::TPageLocation& location) const;
        TPageLocation GetLocation(ui32 pageId) const;
        std::pair<NTable::NPage::TPageOffset, NTable::NPage::EPage> GetPageOffsetAndType(
            ui32 pageId) const;
        TPageLocation CompleteLocation(
            ui32 pageId,
            NTable::NPage::TPageOffset offset,
            NTable::NPage::EPage type) const;

    public:
        const TSharedData Raw;  /* Page collection serialized meta blob */
        const ui32 Group = TLargeGlobId::InvalidGroup;

    private:
        const THeader *Header = nullptr;
        const TEntry *Index = nullptr;
        const TExtra *Extra = nullptr;
        const char *InboundData = nullptr;
        TVector<ui64> Steps;    /* Pages boundaries vector  */
        ui32 SkippedPages_ = 0;
    };

}
}
