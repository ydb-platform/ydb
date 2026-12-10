#pragma once

#include "defs.h"
#include "fresh_segment.h"
#include <library/cpp/threading/skip_list/skiplist.h>
#include <util/system/align.h>
#include <util/generic/set.h>


namespace NKikimr {

    /////////////////////////////////////////////////////////////////////////
    // TFreshData forward declaration
    /////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshData;

    /////////////////////////////////////////////////////////////////////////
    // FreshDataSnapshot
    /////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshDataSnapshot {
        using TFreshSegmentSnapshot = ::NKikimr::TFreshSegmentSnapshot<TKey, TMemRec>;
        friend class TFreshData<TKey, TMemRec>;

        TFreshDataSnapshot(
                TFreshSegmentSnapshot &&old,
                TFreshSegmentSnapshot &&dreg,
                TFreshSegmentSnapshot &&cur)
            : Old(std::move(old))
            , Dreg(std::move(dreg))
            , Cur(std::move(cur))
        {}

    public:
        TFreshDataSnapshot() = default;
        TFreshDataSnapshot(const TFreshDataSnapshot &snap) = default;
        TFreshDataSnapshot &operator=(const TFreshDataSnapshot &) = default;
        TFreshDataSnapshot(TFreshDataSnapshot &&) = default;
        TFreshDataSnapshot &operator=(TFreshDataSnapshot &&) = default;

        void Destroy() {
            Old.Destroy();
            Dreg.Destroy();
            Cur.Destroy();
        }

        // Call after constructing all iterators on this snapshot. They pin their
        // indexes and still borrow the appendices from this snapshot.
        void ReleaseIndexRegistrations() {
            Old.ReleaseIndexRegistration();
            Dreg.ReleaseIndexRegistration();
            Cur.ReleaseIndexRegistration();
        }

        TFreshSegmentSnapshot Old;
        TFreshSegmentSnapshot Dreg;
        TFreshSegmentSnapshot Cur;

        using TForwardIterator = typename TFreshSegmentSnapshot::TForwardIterator;
        using TBackwardIterator = typename TFreshSegmentSnapshot::TBackwardIterator;

        template <class THeap>
        void AddToHeap(const THullCtxPtr& hullCtx, THeap& heap) const {
            if constexpr (THeap::IsForward) {
                Old.AddToHeap(hullCtx, heap);
                Dreg.AddToHeap(hullCtx, heap);
                Cur.AddToHeap(hullCtx, heap);
            } else {
                Cur.AddToHeap(hullCtx, heap);
                Dreg.AddToHeap(hullCtx, heap);
                Old.AddToHeap(hullCtx, heap);
            }
        }
    };

    extern template class TFreshDataSnapshot<TKeyLogoBlob, TMemRecLogoBlob>;
    extern template class TFreshDataSnapshot<TKeyBarrier, TMemRecBarrier>;
    extern template class TFreshDataSnapshot<TKeyBlock, TMemRecBlock>;

} // NKikimr
