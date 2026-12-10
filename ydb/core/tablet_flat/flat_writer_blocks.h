#pragma once

#include "flat_sausage_packet.h"
#include "flat_sausage_writer.h"
#include "flat_sausage_solid.h"
#include "flat_part_loader.h"
#include "flat_writer_banks.h"

namespace NKikimr {
namespace NTabletFlatExecutor {
namespace NWriter {

    struct TWrittenPageCollection : TMoveOnly {
        TIntrusiveConstPtr<NPageCollection::IPageCollection> PageCollection;
        TVector<NPageCollection::TLoadedPage> RegularPages;
        TVector<NPageCollection::TLoadedPage> StickyPages;
    };

    class TBlocks {
    public:
        using ECache = NTable::NPage::ECache;
        using ECacheMode = NTable::NPage::ECacheMode;
        using EPage = NTable::NPage::EPage;
        using TPageId = NTable::NPage::TPageId;
        using TPageOffset = NTable::NPage::TPageOffset;
        using TPageLocation = NTable::NPage::TPageLocation;
        using EPageAddressing = NPageCollection::EPageAddressing;

        using TResult = TWrittenPageCollection;

        TBlocks(
                ICone* cone,
                ui8 channel,
                ui8 pageTableChannel,
                ECache cache,
                ECacheMode cacheMode,
                ui32 block,
                bool stickyFlatIndex,
                EPageAddressing addressing,
                bool v2Only = false)
            : Cone(cone)
            , PageTableChannel(pageTableChannel)
            , Cache(cache)
            , CacheMode(cacheMode)
            , StickyFlatIndex(stickyFlatIndex)
            , Addressing(addressing)
            , V2OnlyMode(v2Only)
            , Writer(Cone->CookieRange(ICone::RawCookieRange), channel, block, V2OnlyMode)
        {}

        explicit operator bool() const noexcept
        {
            return Writer || Result.RegularPages || Result.StickyPages;
        }

        TResult Finish()
        {
            Writer.PushSkipEntry();

            // Use Raw for redirected metadata so multiple tiers can share the descriptor channel without exhausting Pack.
            const ui32 cookieRange = PageTableChannel == Writer.Channel ? ICone::PackCookieRange : ICone::RawCookieRange;
            const ui32 pageTableGroup = Cone->CookieRange(cookieRange).GroupBy(PageTableChannel);
            if (auto meta = Writer.Finish(false /* omit empty page collection */, pageTableGroup)) {
                for (auto &glob : Writer.Grab()) {
                    Cone->Put(std::move(glob));
                }

                auto largeGlobId = Cone->Put(cookieRange, PageTableChannel, meta, Writer.MaxBlobSize);

                if (Addressing == EPageAddressing::PageIndex) {
                    Result.PageCollection =
                        MakeIntrusiveConst<NPageCollection::TPageIndexCollection>(
                            largeGlobId, std::move(meta));
                } else {
                    Result.PageCollection = MakeIntrusiveConst<NPageCollection::TPageCollection>(largeGlobId, std::move(meta));
                }
            }

            Y_ENSURE(!Writer, "Block writer is not empty after Finish");

            Offset = 0;
            LastPageId = Max<ui32>();
            return std::exchange(Result, {});
        }

        TPageLocation Write(TSharedData raw, EPage type)
        {
            ui32 crc32 = 0;

            // The skip entry spans everything written before this page
            if (!V2OnlyMode || !NTable::NPage::IsAbsorbedInV2Only(type))
                Writer.PushSkipEntry();

            auto pageId = Writer.AddPage(raw, (ui32)type, &crc32);

            for (auto &glob : Writer.Grab()) {
                Cone->Put(std::move(glob));
            }

            TPageLocation location;
            if (Addressing == EPageAddressing::PageIndex) {
                location = TPageLocation::FromPageIndex(pageId, raw.size(), type, crc32);
            } else {
                location = TPageLocation::FromByteOffset(Offset, raw.size(), type, crc32);
            }
            Offset += raw.size();
            LastPageId = pageId;

            if (NTable::TLoader::NeedIn(type) || Cache == ECache::Ever || StickyFlatIndex && type == EPage::FlatIndex) {
                Result.StickyPages.emplace_back(location, std::move(raw));
            } else if (bool(Cache) && type == EPage::DataPage || type == EPage::BTreeIndex ||
                       type == EPage::BTreeIndexV2 || CacheMode == ECacheMode::TryKeepInMemory) {
                // TODO: take into account memory limits for TryKeepInMemory mode
                // Note: save b-tree index pages to shared cache regardless of a cache mode
                Result.RegularPages.emplace_back(location, std::move(raw));
            }

            return location;
        }

        ui32 GetLastWrittenPageId(ui32 /*group*/) const noexcept
        {
            /* LastPageId captures the most recent AddPage() return value.
               In v2 mode, for structural pages, it returns the correct compacted index (1-based after skip entry).
               For DataPage/BTreeIndex it returns Max<ui32>() (no TEntry entry).
               */
            return LastPageId;
        }

        void WriteInplace(TPageId page, TArrayRef<const char> body)
        {
            Writer.AddInplace(page, body);
        }

    private:
        ICone * const Cone = nullptr;
        const ui8 PageTableChannel;
        const ECache Cache = ECache::None;
        const ECacheMode CacheMode = ECacheMode::Regular;
        const bool StickyFlatIndex;
        const EPageAddressing Addressing;
        const bool V2OnlyMode;

        NPageCollection::TWriter Writer;
        TResult Result;
        ui64 Offset = 0;
        ui32 LastPageId = Max<ui32>();
    };
}
}
}
