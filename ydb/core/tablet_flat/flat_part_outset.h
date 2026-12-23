#pragma once

#include "defs.h"
#include "flat_sausage_packet.h"
#include "flat_sausage_fetch.h"

namespace NKikimr {
namespace NTable {

    struct TPageCollectionComponents {
        TIntrusiveConstPtr<NPageCollection::IPageCollection> MakePageCollection(bool outer) const {
            if (SharedCollection) {
                return SharedCollection;
            }
            if (outer) {
                return MakeIntrusiveConst<NPageCollection::TOuterPageCollection>(
                    Id, TSharedData(RawMeta));
            }
            return MakeIntrusiveConst<NPageCollection::TPageCollection>(Id, TSharedData(RawMeta));
        }

        const TSharedData& GetRawMeta() const noexcept {
            return SharedCollection ? SharedCollection->GetMetadataBuffer() : RawMeta;
        }

        NPageCollection::TPageCollectionId Id;
        // raw serialized meta blob (parsed by StageParseMeta)
        TSharedData RawMeta;
        // Optional pre-populated pages (compaction path only)
        TVector<NPageCollection::TLoadedPage> RegularPages;
        TVector<NPageCollection::TLoadedPage> StickyPages;
        TIntrusiveConstPtr<NPageCollection::IPageCollection> SharedCollection;
    };

    struct TPartComponents {
        static TVector<TPageCollectionComponents> MakePageCollections(TConstArrayRef<NPageCollection::TPageCollectionId> ids)
        {
            TVector<TPageCollectionComponents> components(ids.size());
            for (size_t slot = 0; slot < ids.size(); ++slot) {
                components[slot].Id = ids[slot];
            }
            return components;
        }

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
