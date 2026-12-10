#pragma once

#include "defs.h"
#include "flat_sausage_packet.h"
#include "flat_sausage_fetch.h"

namespace NKikimr {
namespace NTable {

    struct TPageCollectionComponents {
<<<<<<< HEAD
=======
        NPageCollection::TMeta OpenMeta() const {
            Y_ENSURE(RawMeta, "Page collection " << LargeGlobId.Lead << " has no raw metadata");
            return NPageCollection::TMeta(RawMeta, LargeGlobId.Group);
        }

        TIntrusiveConstPtr<NPageCollection::IPageCollection> MakePageCollection(
            NPageCollection::EPageAddressing addressing) const
        {
            return MakePageCollection(OpenMeta(), addressing);
        }

        TIntrusiveConstPtr<NPageCollection::IPageCollection> MakePageCollection(
            NPageCollection::TMeta&& meta,
            NPageCollection::EPageAddressing addressing) const
        {
            if (addressing == NPageCollection::EPageAddressing::PageIndex) {
                return MakeIntrusiveConst<NPageCollection::TPageIndexCollection>(
                    LargeGlobId, std::move(meta));
            }
            return MakeIntrusiveConst<NPageCollection::TPageCollection>(
                LargeGlobId, std::move(meta));
        }

>>>>>>> 93e25076a7b (LocalDB: Use page IDs in the private cache for V1 (#62480))
        // fully identified by this LargeGlobId
        NPageCollection::TLargeGlobId LargeGlobId;
        // raw serialized meta blob (parsed by StageParseMeta)
        TSharedData RawMeta;
        // Optional pre-populated pages (compaction path only)
        TVector<NPageCollection::TLoadedPage> RegularPages;
        TVector<NPageCollection::TLoadedPage> StickyPages;
    };

    struct TPartComponents {
        explicit operator bool() const
        {
            return bool(PageCollectionComponents);
        }

        // All required data for part cooking
        TVector<TPageCollectionComponents> PageCollectionComponents;
        // Legacy overlay for TPart, use Opaque
        TString Legacy;
        // Opaque app. defined bundle overlay
        TString Opaque;
        // Optional deltas to apply after loading
        TVector<TString> Deltas;
        // Optional underlying part epoch
        TEpoch Epoch;

        TEpoch GetEpoch() const;
    };

}
}
