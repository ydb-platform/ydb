#pragma once

#include "defs.h"
#include "hullds_idxsnap.h"
#include <ydb/core/blobstorage/vdisk/hulldb/generic/blobstorage_hullrecmerger.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_heap_it.h>

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////
    // TLevelIndexSnapshot::TIndexBaseIterator
    ////////////////////////////////////////////////////////////////////////////
    template <typename TKey, typename TMemRec, bool IsForward>
    class TIndexBaseIterator {
    protected:
        using TIndexRecordMerger = ::NKikimr::TIndexRecordMerger<TKey, TMemRec>;

        using TIterator = std::conditional_t<IsForward,
                            typename TLevelIndexSnapshot<TKey, TMemRec>::TForwardIterator,
                            typename TLevelIndexSnapshot<TKey, TMemRec>::TBackwardIterator>;

        TIndexRecordMerger Merger;
        TIterator It;
        std::optional<TKey> CurrentKey;

    public:
        TIndexBaseIterator(const THullCtxPtr &hullCtx, const TLevelIndexSnapshot<TKey, TMemRec> *levelSnap)
            : Merger(hullCtx->VCtx->Top->GType)
            , It(hullCtx, levelSnap)
        {}

        bool Valid() const {
            return CurrentKey.has_value();
        }

        void SeekToFirst() {
            It.SeekToFirst();
            MergeAndAdvance();
        }

        void SeekToLast() {
            It.SeekToLast();
            MergeAndAdvance();
        }

        void Seek(const TKey& key) {
            It.Seek(key);
            MergeAndAdvance();
        }

        TKey GetCurKey() const {
            return *CurrentKey;
        }

        const TMemRec &GetMemRec() const {
            return Merger.GetMemRec();
        }

        void MergeAndAdvance() {
            Merger.Clear();
            if (It.Valid()) {
                CurrentKey.emplace(It.GetCurKey());
                It.PutToMergerAndAdvance(&Merger);
                Merger.Finish();
            } else {
                CurrentKey.reset();
            }
        }
    };
    ////////////////////////////////////////////////////////////////////////////
    // TLevelIndexSnapshot::TIndexForwardIterator
    ////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TLevelIndexSnapshot<TKey, TMemRec>::TIndexForwardIterator :
        public TIndexBaseIterator<TKey, TMemRec, true> {

    public:
        using TBase = TIndexBaseIterator<TKey, TMemRec, true>;

        TIndexForwardIterator(const THullCtxPtr &hullCtx, const TLevelIndexSnapshot *levelSnap)
            : TBase(hullCtx, levelSnap)
        {}

        using TBase::Valid;
        using TBase::SeekToFirst;
        using TBase::Seek;
        using TBase::GetCurKey;
        using TBase::GetMemRec;

        void Next() {
            MergeAndAdvance();
        }

    private:
        using TBase::MergeAndAdvance;
    };

    ////////////////////////////////////////////////////////////////////////////
    // TLevelIndexSnapshot::TIndexBackwardIterator
    ////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TLevelIndexSnapshot<TKey, TMemRec>::TIndexBackwardIterator :
        public TIndexBaseIterator<TKey, TMemRec, false> {

    public:
        using TBase = TIndexBaseIterator<TKey, TMemRec, false>;

        TIndexBackwardIterator(const THullCtxPtr &hullCtx, const TLevelIndexSnapshot *levelSnap)
            : TBase(hullCtx, levelSnap)
        {}

        using TBase::Valid;
        using TBase::Seek;
        using TBase::GetCurKey;
        using TBase::GetMemRec;

        void Prev() {
            MergeAndAdvance();
        }

    private:
        using TBase::MergeAndAdvance;
    };
} // NKikimr
