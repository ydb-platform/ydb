#pragma once

#include "defs.h"
#include "flat_sausage_packet.h"
#include "flat_sausage_fetch.h"

namespace NKikimr {
namespace NTable {

    struct TPageCollectionComponents {
        NPageCollection::TMeta OpenMeta() const {
            Y_ENSURE(RawMeta, "Page collection " << Id.Label() << " has no raw metadata");
            return NPageCollection::TMeta(RawMeta, Id.DataGroup);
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
                    Id, std::move(meta));
            }
            return MakeIntrusiveConst<NPageCollection::TPageCollection>(
                Id, std::move(meta));
        }

        NPageCollection::TPageCollectionId Id;
        // raw serialized meta blob (parsed by StageParseMeta)
        TSharedData RawMeta;
        // Optional pre-populated pages (compaction path only)
        TVector<NPageCollection::TLoadedPage> RegularPages;
        TVector<NPageCollection::TLoadedPage> StickyPages;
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
