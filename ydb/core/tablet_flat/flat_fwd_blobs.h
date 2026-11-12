#pragma once

#include "flat_fwd_iface.h"
#include "flat_fwd_page.h"
#include "flat_fwd_misc.h"
#include "flat_part_screen.h"
#include "flat_part_slice.h"
#include "flat_sausage_gut.h"
#include "util_fmt_abort.h"

#include <util/generic/hash_set.h>

namespace NKikimr {
namespace NTable {
namespace NFwd {

    using TPageOffset = NPage::TPageOffset;

    class TBlobs : public IPageLoadingLogic {
        using THoles = TScreen::TCook;

    public:
        using TEdges = TVector<ui32>;

        TBlobs(TIntrusiveConstPtr<NPage::TFrames> frames, TIntrusiveConstPtr<TSlices> slices, TEdges edge, bool trace,
                TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection,
                const THashSet<ui32>* forceMaterializeGroups = nullptr,
                const THashSet<TLogoBlobID>* previouslyRetainedBlobs = nullptr)
            : Edge(std::move(edge))
            , Frames(std::move(frames))
            , PageCollection(std::move(pageCollection))
            , Filter(std::move(slices))
            , ForceMaterializeGroups(forceMaterializeGroups)
            , PreviouslyRetainedBlobs(previouslyRetainedBlobs)
            , Trace(trace ? new THoles{ } : nullptr)
        {
            Tags.resize(Frames->Stats().Tags.size(), 0);

            Y_ENSURE(Edge.size() == Tags.size(), "Invalid edges vector");
        }

        ~TBlobs()
        {
        }

        TResult Get(IPageLoadingQueue *head, TPageOffset offset, EPage, ui64 lower) override
        {
            auto pageId = offset.AsPageIndex(); // blob pages are always page-index-addressed

            Y_ENSURE(pageId >= RowBegin, "Cannot handle backward blob reads across rows");

            auto again = (std::exchange(Tags.at(FrameTo(pageId)), 1) == 0);

            Rewind(RowBegin).Shrink(false); /* keep every frame of the current row */
            Propagate(Lower);

            auto &page = Lookup(pageId);
            const bool need = NeedMaterialize(page) || WasRetained(pageId);
            // An older frame may not have been loaded when entering this row at
            // a historical version. Already loaded shared blobs need no rewind.
            Grow = again || (page.Fetch == EFetch::None && need)
                ? Lower : Max(Lower, Grow);

            bool more = Grow < Max<TPageId>() && (OnHold + OnFetch < lower);

            Preload(head, 0);

            return { page.Touch(offset, Stat), more, need };
        }

        void Forward(IPageLoadingQueue *head, ui64 upper) override
        {
            Preload(head, upper);
        }

        void ReleaseRowHistory()
        {
            if (Row != Max<TRowId>()) {
                RowBegin = Frames->Lower(Row + 1, RowBegin, Frames->Stats().Items);
                Lower = Upper = RowBegin;
                Grow = Max(Grow, RowBegin);
                Rewind(RowBegin).Shrink(false);
                Row = Max<TRowId>();
            }
        }

        void Fill(NPageCollection::TLoadedPage& page, NSharedCache::TSharedPageRef sharedPageRef, EPage) override
        {
            if (!Pages || page.Location.Offset < Pages.front().Offset) {
                Y_TABLET_ERROR("Blobs fwd cache got page below queue");
            } else if (page.Location.Offset > Pages.back().Offset) {
                Y_TABLET_ERROR("Blobs fwd cache got page above queue");
            } else if (page.Data.size() > OnFetch) {
                Y_TABLET_ERROR("Blobs fwd cache ahead counters is out of sync");
            }

            Stat.Saved += page.Data.size();
            OnFetch -= page.Data.size();
            // blob pages are always page-index-addressed
            OnHold += Lookup(page.Location.Offset.AsPageIndex()).Settle(page, std::move(sharedPageRef));

            Shrink(false /* do not drop loading pages */);
        }

        TDeque<TScreen::THole> Traced()
        {
            Rewind(Max<TPageId>()).Shrink(true /* complete trace */);

            return Trace ? Trace->Unwrap() : TDeque<TScreen::THole>{ };
        }

        TIntrusiveConstPtr<NPage::TFrames> GetFrames() const
        {
            return Frames;
        }

        TIntrusiveConstPtr<TSlices> GetSlices() const
        {
            return Filter.GetSlices();
        }

        EBlobRelocation GetRelocation(TPageId ref) const
        {
            if (!IsInMoveGroup(ref) && !WasRetained(ref)) {
                return EBlobRelocation::None;
            }
            const auto& entry = Frames->Relation(ref);
            return entry.Size < Edge.at(entry.Tag) ? EBlobRelocation::Repack : EBlobRelocation::KeepExternal;
        }

    private:
        bool WasRetained(TPageId ref) const
        {
            return PreviouslyRetainedBlobs && !PreviouslyRetainedBlobs->empty()
                && PreviouslyRetainedBlobs->contains(PageCollection->Glob(ref).Logo);
        }

        bool IsInMoveGroup(TPageId ref) const
        {
            return ForceMaterializeGroups && ForceMaterializeGroups->contains(PageCollection->Glob(ref).Group);
        }

        bool NeedMaterialize(const TPage& page) const
        {
            return page.Size < Edge.at(page.Tag) || IsInMoveGroup(page.Offset.AsPageIndex());
        }

        TPage& Lookup(TPageId id)
        {
            const auto end = Pages.begin() + Position;
            auto offset = TPageOffset::FromPageIndex(id);

            if (Position < Pages.size() && offset >= end->Offset) {
                return Pages.at(Position + (id - end->Offset.AsPageIndex()));
            } else {
                auto it = std::lower_bound(Pages.begin(), end, offset);

                Y_ENSURE(it != end && it->Offset == offset);

                return *it;
            }
        }

        ui32 FrameTo(TPageId ref)
        {
            if (ref >= Lower && ref < Upper) {
                return Lookup(ref).Tag;
            }

            const auto &rel = Frames->Relation(ref);
            Y_ENSURE(rel, "Invalid blob reference");
            Lower = Min(ref, rel.AbsRef(ref));
            Upper = Frames->Relation(Lower).AbsRef(Lower);

            if (Row != rel.Row) {
                Row = rel.Row;
                RowBegin = Frames->Lower(Row, RowBegin, Lower);
            }

            return rel.Tag;
        }

        TBlobs& Preload(IPageLoadingQueue *head, ui64 upper)
        {
            auto until = [this, upper]() { return OnHold + OnFetch < upper; };

            while (Grow != Max<TPageId>() && (Grow < Upper || until())) {
                const auto next = Propagate(Grow);

                Y_ENSURE(Grow < next, "Unexpected frame upper boundary");

                Grow = (next < Max<TPageId>() ? Grow : next);

                for ( ; Grow < next; Grow++) {
                    auto &page = Lookup(Grow);
                    const auto rel = Frames->Relation(Grow);

                    if (!Tags.at(page.Tag) || (!NeedMaterialize(page) && !WasRetained(Grow)) || !Filter.Has(rel.Row)) {
                        /* Page doesn't fits to load criteria   */
                    } else if (page.Fetch == EFetch::None) {
                         auto size = head->AddToQueue(TPageOffset::FromPageIndex(Grow), EPage::Opaque, page.Size, page.Crc32);
                        Y_ENSURE(size == page.Size, "Inconsistent page sizes");

                        page.Fetch = EFetch::Wait;
                        Stat.Fetch += page.Size;
                        OnFetch += page.Size;
                    }
                }
            }

            return *this;
        }

        TPageId Propagate(const TPageId base)
        {
            if (Pages && TPageOffset::FromPageIndex(base) <= Pages.back().Offset) {
                return Lookup(base).Refer;
            } else {
                const auto end = Frames->Relation(base).AbsRef(base);
                // Keep a contiguous descriptor range for this row, but let
                // Preload fetch only the requested frame and read-ahead window.
                const auto begin = Pages
                    ? Max(RowBegin, Pages.back().Offset.AsPageIndex() + 1) : RowBegin;
                Y_ENSURE(begin <= base, "Invalid blob frame order");

                for (auto page = begin; page < end; page++) {
                    const auto rel = Frames->Relation(page);
                    const auto ref = rel.AbsRef(page);
                    const auto crc32 = PageCollection
                        ? PageCollection->GetLocation(page).Crc32
                        : ui32(0);

                    Pages.emplace_back(TPageOffset::FromPageIndex(page), rel.Size, rel.Tag, ref, crc32);
                }

                return end == base ? Max<TPageId>() : end;
            }
        }

        TBlobs& Rewind(TPageId until)
        {
            for (; Position < Pages.size(); Position++) {
                auto &page = Pages.at(Position);

                if (page.Offset >= TPageOffset::FromPageIndex(until)) {
                    break;
                } else if (page.Size == 0) {
                    Y_TABLET_ERROR("Dropping page that hasn't been propagated");
                } else if (auto size = page.Release().size()) {
                    OnHold -= size;

                    if (page.Usage == EUsage::None)
                        *(page.Ready() ? &Stat.After : &Stat.Before) += size;
                }
            }

            return *this;
        }

        TBlobs& Shrink(bool force = false)
        {
            for (; Position && (Pages[0].Ready() || force); Position--) {

                if (Trace && (Pages.front().Usage == EUsage::Seen || Pages.front().Usage == EUsage::SeenAndKeep)) {
                    // A newer version may still reference the original blob
                    // even if an older version materialized it for rollback compatibility.
                    Trace->Pass(Pages.front().Offset.AsPageIndex());
                }

                Y_ENSURE(Pages.front().Released(), "Forward cache page still holds data");
                Pages.pop_front();
            }

            return *this;
        }

    private:
        const TVector<ui32> Edge;       /* Desired bytes limit of blobs */
        const TIntrusiveConstPtr<NPage::TFrames> Frames;
        const TIntrusiveConstPtr<NPageCollection::IPageCollection> PageCollection;
        const TSlicesRowFilter Filter;
        const THashSet<ui32>* const ForceMaterializeGroups;
        const THashSet<TLogoBlobID>* const PreviouslyRetainedBlobs;
        TVector<ui8> Tags;              /* Ever used col tags on env    */
        TRowId Row = Max<TRowId>();     /* Logical row across MVCC frames */
        TPageId RowBegin = 0;           /* Retained row lower bound ref */
        TPageId Lower = 0;              /* Requested frame lower bound */
        TPageId Upper = 0;              /* Requested frame upper bound */
        TPageId Grow = Max<TPageId>();  /* Edge page of loading process */
        TAutoPtr<THoles> Trace;

        /*_ Forward cache line state */

        ui64 OnHold = 0;
        ui64 OnFetch = 0;
        ui32 Position = 0;
        TDeque<TPage> Pages;
    };

}
}
}
