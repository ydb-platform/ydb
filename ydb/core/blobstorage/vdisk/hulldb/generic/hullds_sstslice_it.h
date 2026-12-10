#pragma once

#include "defs.h"
#include "hullds_sstvec_it.h"
#include "hullds_sstslice.h"
#include <ydb/core/blobstorage/vdisk/hulldb/fresh/fresh_data.h>

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////
    // TLevelSlice::TSortedLevelsIter
    ////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TLevelSlice<TKey, TMemRec>::TSortedLevelsIter {
        using TLevelsXIterator = typename TSortedLevels::const_iterator;

        const TSortedLevels *Levels = nullptr;
        TLevelsXIterator CurLevelIt; // iterates via levels starting from 1
        ui32 CurLevelNum = 0;

    public:
        struct TSortedLevelRef {
            const ui32 Level;
            const TSortedLevel &SortedLevel;
        };

        TSortedLevelsIter(const TLevelSlice *slice)
            : Levels(&slice->SortedLevels)
            , CurLevelIt()
            , CurLevelNum(0)
        {}

        void SeekToFirst() {
            CurLevelIt = Levels->begin();
            CurLevelNum = 1;
        }

        void SeekToLast() {
            if (Levels->empty()) {
                CurLevelIt = Levels->end();
                CurLevelNum = 0;
            } else {
                CurLevelIt = Levels->end() - 1;
                CurLevelNum = Levels->size();
            }
        }

        bool Valid() const {
            return Levels && CurLevelIt >= Levels->begin() && CurLevelIt < Levels->end();
        }

        void Next() {
            Y_DEBUG_ABORT_UNLESS(Valid());
            ++CurLevelIt;
            ++CurLevelNum;
        }

        void Prev() {
            Y_DEBUG_ABORT_UNLESS(Valid());
            --CurLevelIt;
            --CurLevelNum;
        }

        TSortedLevelRef Get() const {
            Y_DEBUG_ABORT_UNLESS(Valid());
            return { CurLevelNum, *CurLevelIt };
        }
    };


    ////////////////////////////////////////////////////////////////////////////
    // TLevelSlice::TSortedLevelsSSTIter
    ////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TLevelSlice<TKey, TMemRec>::TSortedLevelsSSTIter {
        typedef typename TSortedLevels::const_iterator TLevelsXIterator;
        typedef typename TOrderedLevelSegments::TSstIterator TOrderedLevelSegmentsSstIterator;

        const TSortedLevels *Levels;
        TLevelsXIterator CurLevelIt; // iterates via levels starting from 1
        ui32 CurLevelNum;
        TOrderedLevelSegmentsSstIterator IntraLevelIt; // iterates inside level

    public:
        TSortedLevelsSSTIter(const TSortedLevels *levels)
            : Levels(levels)
            , CurLevelIt()
            , CurLevelNum(0)
            , IntraLevelIt()
        {}

        void SeekToFirst() {
            CurLevelIt = Levels->begin();
            CurLevelNum = 1;
            PositionItraLevelIt();
        }

        bool Valid() const {
            return Levels && CurLevelIt >= Levels->begin() && CurLevelIt < Levels->end() && IntraLevelIt.Valid();
        }

        void Next() {
            Y_DEBUG_ABORT_UNLESS(Valid());
            IntraLevelIt.Next();
            if (!IntraLevelIt.Valid()) {
                ++CurLevelIt;
                ++CurLevelNum;
                PositionItraLevelIt();
            }
        }

        TLevelSstPtr Get() {
            Y_DEBUG_ABORT_UNLESS(Valid());
            return TLevelSstPtr(CurLevelNum, IntraLevelIt.Get());
        }

    private:
        void PositionItraLevelIt() {
            while (CurLevelIt != Levels->end()) {
                if (CurLevelIt->Empty()) {
                    ++CurLevelIt;
                    ++CurLevelNum;
                } else {
                    IntraLevelIt = TOrderedLevelSegmentsSstIterator(CurLevelIt->Segs.Get());
                    IntraLevelIt.SeekToFirst();
                    break;
                }
            }
        }
    };

    ////////////////////////////////////////////////////////////////////////////
    // TLevelSlice::TSstIterator
    ////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TLevelSlice<TKey, TMemRec>::TSstIterator {
        typedef ::NKikimr::TLevelSlice<TKey, TMemRec> TLevelSlice;

        typename ::NKikimr::TUnorderedLevelSegments<TKey, TMemRec>::TSstIterator Level0It;
        typename TLevelSlice::TSortedLevelsSSTIter SortedLevelsIt;

    public:
        TSstIterator(const TLevelSlice *slice, ui32 level0NumLimit)
            : Level0It(slice->Level0.Segs.Get(), level0NumLimit)
            , SortedLevelsIt(&(slice->SortedLevels))
        {}

        void SeekToFirst() {
            Level0It.SeekToFirst();
            SortedLevelsIt.SeekToFirst();
        }

        bool Valid() const {
            return Level0It.Valid() || SortedLevelsIt.Valid();
        }

        void Next() {
            Y_DEBUG_ABORT_UNLESS(Valid());
            if (Level0It.Valid())
                Level0It.Next();
            else
                SortedLevelsIt.Next();
        }

        TLevelSstPtr Get() {
            Y_DEBUG_ABORT_UNLESS(Valid());
            if (Level0It.Valid())
                return TLevelSstPtr(0, Level0It.Get());
            else
                return SortedLevelsIt.Get();
        }
    };


    ////////////////////////////////////////////////////////////////////////////
    // TLevelSliceSnapshot::TSortedLevelsIter
    ////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TLevelSliceSnapshot<TKey, TMemRec>::TSortedLevelsIter : public ::NKikimr::TLevelSlice<TKey, TMemRec>::TSortedLevelsIter {
        typedef ::NKikimr::TLevelSliceSnapshot<TKey, TMemRec> TLevelSliceSnapshot;
        typedef typename ::NKikimr::TLevelSlice<TKey, TMemRec>::TSortedLevelsIter TBase;

    public:
        TSortedLevelsIter(const TLevelSliceSnapshot *snap)
            : TBase(snap->Slice.Get())
        {}
    };


    ////////////////////////////////////////////////////////////////////////////
    // TLevelSliceSnapshot::TSstIterator
    ////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TLevelSliceSnapshot<TKey, TMemRec>::TSstIterator : public ::NKikimr::TLevelSlice<TKey, TMemRec>::TSstIterator {
        typedef ::NKikimr::TLevelSliceSnapshot<TKey, TMemRec> TLevelSliceSnapshot;
        typedef typename ::NKikimr::TLevelSlice<TKey, TMemRec>::TSstIterator TBase;

    public:
        TSstIterator(const TLevelSliceSnapshot *snap)
            : TBase(snap->Slice.Get(), snap->Level0SegsNum)
        {}
    };


    template <class TKey, class TMemRec>
    template <bool Forward>
    class TLevelSlice<TKey, TMemRec>::TIterator
        : public THeapIterator<TKey, Forward, typename NKikimr::TOrderedLevelSegments<TKey, TMemRec>::TReadIterator>
    {
    public:
        TIterator(const THullCtxPtr& hullCtx, const TVector<TIntrusivePtr<TOrderedLevelSegments>>& segments) {
            for (const auto& level : segments) {
                if (!level->Empty()) {
                    this->Add(typename TOrderedLevelSegments::TReadIterator(hullCtx, level));
                }
            }
        }
    };

    template <class TKey, class TMemRec>
    template <class THeap>
    void TLevelSliceSnapshot<TKey, TMemRec>::AddToHeap(const THullCtxPtr& hullCtx, THeap& heap) const {
        using TOrdered = TOrderedLevelSegments<TKey, TMemRec>;
        auto it = GetLevel0SstIterator();
        for (it.SeekToFirst(); it.Valid(); it.Next()) {
            heap.Add(TReadIterator(hullCtx, MakeIntrusive<TOrdered>(it.Get())));
        }
        for (ui32 i = 0; i < GetLevelXNumber(); ++i) {
            const auto& level = GetLevelXRef(i).Segs;
            if (!level->Empty()) {
                heap.Add(TReadIterator(hullCtx, level));
            }
        }
    }

} // NKikimr
