#pragma once

#include "flat_fwd_sieve.h"
#include "flat_mem_snapshot.h"
#include "flat_mem_warm.h"
#include "flat_part_screen.h"
#include "flat_part_iface.h"
#include "flat_page_blobs.h"

#include <util/generic/bitmap.h>
#include <util/generic/hash_set.h>
#include <util/generic/xrange.h>

#include <memory>

namespace NKikimr {
namespace NTable {
namespace NFwd {

    class TMemTableHandler /* handler for TMemTable table */ {
    public:
        using TResult = IPages::TResult;
        using TRace = TVector<TMemTableSnapshot>;

        TMemTableHandler(TArrayRef<const ui32> tags, ui32 edge, const TRace *trace,
                std::shared_ptr<const THashSet<ui32>> forceMaterializeGroups = nullptr)
            : Tags(tags)
            , Edge(edge)
            , ForceMaterializeGroups(std::move(forceMaterializeGroups))
        {
            if (trace) {
                for (auto &one: *trace)
                    if (auto *blobs = one->GetBlobs())
                        Offset = Min(Offset, blobs->Head);

                Blobs = TMemTable::MakeBlobsPage(*trace);
                Touches.Reserve(Blobs->Total());
            }
        }

        TResult Locate(const TMemTable *memTable, ui64 ref, ui32 tag)
        {
            const auto &glob = memTable->GetBlobs()->Get(ref);

            Y_ENSURE(glob.Data, "External blob in TMemTable with no data");
            Y_ENSURE(!Blobs || ref >= Offset, "Unexpected ELargeObj reference");

            const bool omit = glob.Bytes() >= Edge && !TRowScheme::HasTag(Tags, tag)
                && !(ForceMaterializeGroups && ForceMaterializeGroups->contains(glob.GId.Group));

            if (omit && Blobs) Touches.Set(ref - Offset);

            return { !omit, omit ? nullptr : &glob.Data };
        }

        TSieve Traced()
        {
            /* Blobs in TMemTable catalog isn't sorted in order of appearance
                in rows cells. That is way bitmap is used instead of just
                trace cooker as it done for alredy compacted TPart.
            */

            TScreen::TCook trace;

            for (auto seq: xrange(Blobs->Total()))
                if (Touches[seq])
                    trace.Pass(seq);

            return { std::move(Blobs), nullptr, nullptr, trace.Unwrap() };
        }

    private:
        const TArrayRef<const ui32> Tags;
        const ui32 Edge = Max<ui32>();
        const std::shared_ptr<const THashSet<ui32>> ForceMaterializeGroups;
        ui64 Offset = Max<ui64>();
        TIntrusiveConstPtr<NPage::TExtBlobs> Blobs;
        TDynBitMap Touches;
    };
}
}
}
