#pragma once

#include "defs.h"
#include "snap_vec.h"
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_logoblob.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_barrier.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_block.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_rec.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_heap_it.h>
// FIXME
#include <ydb/core/blobstorage/vdisk/hulldb/generic/blobstorage_hullrecmerger.h>

#include <library/cpp/monlib/service/pages/templates.h>
#include <ydb/core/blobstorage/base/ptr.h>

namespace NKikimr {

    /////////////////////////////////////////////////////////////////////////////////////////
    // TFreshAppendix -- immutable appendix to fresh segment
    /////////////////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshAppendix {
    public:
        using TRecord = TIndexRecord<TKey, TMemRec>;
        using TVec = TRecord::TVec;

        TFreshAppendix(const TMemoryConsumer &memConsumer)
            : MemConsumed(memConsumer)
        {}

        TFreshAppendix(TVec &&vec, const TMemoryConsumer &memConsumer, bool sorted = false)
            : MemConsumed(memConsumer)
        {
            if (!sorted) {
                std::sort(vec.begin(), vec.end());
            }
            SortedRecs.swap(vec);
            MemConsumed.Add(sizeof(TRecord) * SortedRecs.size());
        }

        TFreshAppendix(TFreshAppendix &&) = default;
        TFreshAppendix &operator=(TFreshAppendix &&) = default;

        void Add(const TKey &key, const TMemRec &memRec) {
            Y_DEBUG_ABORT_UNLESS(SortedRecs.empty() || SortedRecs.back().GetKey() < key);
            SortedRecs.push_back({key, memRec});
            MemConsumed.Add(sizeof(TRecord));
        }

        bool Empty() const {
            return SortedRecs.empty();
        }

        void Reserve(size_t n) {
            SortedRecs.reserve(n);
        }

        size_t GetSize() const {
            return SortedRecs.size();
        }

        ui64 SizeApproximation() const {
            return sizeof(TRecord) * SortedRecs.size();
        }

        TVec Extract() {
            return std::move(SortedRecs);
        }

        ::NMonitoring::TDynamicCounters::TCounterPtr GetCounter() const {
            return MemConsumed.GetCounter();
        }

        static std::shared_ptr<TFreshAppendix> Merge(
            const THullCtxPtr &hullCtx,
            const TVector<std::shared_ptr<TFreshAppendix>> &v);

        class TIterator;

    private:
        TVec SortedRecs;
        TMemoryConsumerWithDropOnDestroy MemConsumed;

        using TVecIterator = typename TVec::iterator;
    };

    extern template class TFreshAppendix<TKeyLogoBlob, TMemRecLogoBlob>;
    extern template class TFreshAppendix<TKeyBarrier, TMemRecBarrier>;
    extern template class TFreshAppendix<TKeyBlock, TMemRecBlock>;

    /////////////////////////////////////////////////////////////////////////////////////////
    // TFreshAppendix::TIterator
    /////////////////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshAppendix<TKey, TMemRec>::TIterator {
    public:
        using TFreshAppendix = ::NKikimr::TFreshAppendix<TKey, TMemRec>;
        using TContType = TFreshAppendix;

        TIterator(const THullCtxPtr &hullCtx, TContType *apndx)
            : Apndx(apndx)
            , It(Apndx ? Apndx->SortedRecs.end() : TFreshAppendix::TVecIterator())
        {
            Y_UNUSED(hullCtx);
        }

        bool Valid() const {
            return Apndx && It != Apndx->SortedRecs.end();
        }

        void Next() {
            Y_DEBUG_ABORT_UNLESS(Valid());
            ++It;
        }

        void Prev() {
            if (It == Apndx->SortedRecs.begin()) {
                It = Apndx->SortedRecs.end();
            } else {
                --It;
            }
        }

        TKey GetCurKey() const {
            Y_DEBUG_ABORT_UNLESS(Valid());
            return It->GetKey();
        }

        TMemRec GetMemRec() const {
            Y_DEBUG_ABORT_UNLESS(Valid());
            return It->GetMemRec();
        }

        void SeekToFirst() {
            Y_DEBUG_ABORT_UNLESS(Apndx);
            It = Apndx->SortedRecs.begin();
        }

        void SeekToLast() {
            Y_DEBUG_ABORT_UNLESS(Apndx);
            It = Apndx->SortedRecs.empty() ? Apndx->SortedRecs.end() : std::prev(Apndx->SortedRecs.end());
        }

        void Seek(const TKey &key) {
            Y_DEBUG_ABORT_UNLESS(Apndx);
            It = std::lower_bound(Apndx->SortedRecs.begin(), Apndx->SortedRecs.end(), key);
        }

        template <bool Forward = true, class TRecordMerger>
        void PutToMergerAndAdvance(TRecordMerger* merger) {
            // Appendices contain metadata only and carry no per-record LSN.
            merger->AddFromFresh(It->GetMemRec(), nullptr, It->GetKey(), 0);
            AdvanceHullIterator<Forward>(*this);
        }

        void DumpAll(IOutputStream& str) const {
            str << "=== Fresh appendix (" << Apndx->GetSize() << " records) ===\n";
        }

    private:
        TFreshAppendix *Apndx;
        TFreshAppendix::TVecIterator It;
    };

    /////////////////////////////////////////////////////////////////////////////////////////
    // TFreshAppendix -- merge segments
    /////////////////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    std::shared_ptr<TFreshAppendix<TKey, TMemRec>> TFreshAppendix<TKey, TMemRec>::Merge(
            const THullCtxPtr &hullCtx,
            const TVector<std::shared_ptr<TFreshAppendix<TKey, TMemRec>>> &v)
    {
        using TFreshAppendix = ::NKikimr::TFreshAppendix<TKey, TMemRec>;
        using TAppendixIterator = typename TFreshAppendix::TIterator;
        THeapIterator<TKey, true, TAppendixIterator> it;
        size_t reserve = 0;
        for (const auto& appendix : v) {
            reserve += appendix->GetSize();
            it.Add(TAppendixIterator(hullCtx, appendix.get()));
        }
        typename TFreshAppendix::TVec vec;
        vec.reserve(reserve);
        TIndexRecordMerger<TKey, TMemRec> merger(hullCtx->VCtx->Top->GType);
        it.SeekToFirst();
        it.Walk(std::nullopt, &merger, [&](const TKey& key, const auto* result) {
            vec.emplace_back(key, result->GetMemRec());
            return true;
        });
        if (vec.size() < reserve / 2) {
            // the same blobs come from every peer, so merging usually leaves a fraction of the records
            vec.shrink_to_fit();
        }

        return std::make_shared<TFreshAppendix>(std::move(vec), TMemoryConsumer(v.front()->GetCounter()), true);
    }


    /////////////////////////////////////////////////////////////////////////////////////////
    // TFreshAppendixTreeSnap -- a snapshot of TFreshAppendixTree
    /////////////////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshAppendixTree;

    template <class TKey, class TMemRec>
    class TFreshAppendixTreeSnap {
    private:
        using TAppendix = ::NKikimr::TFreshAppendix<TKey, TMemRec>;
        using TAppendixPtr = std::shared_ptr<TAppendix>;
        using TTree = TSTree<TAppendix, THullCtxPtr>;
        using TTreeSnap = TSTreeSnap<TAppendix, THullCtxPtr>;
        friend class TFreshAppendixTree<TKey, TMemRec>;

        TTreeSnap Snap;

        TFreshAppendixTreeSnap(const TTreeSnap &snap)
            : Snap(snap)
        {}


    public:
        TFreshAppendixTreeSnap() = default;
        TFreshAppendixTreeSnap(const TFreshAppendixTreeSnap &) = default;
        TFreshAppendixTreeSnap(TFreshAppendixTreeSnap &&) = default;
        TFreshAppendixTreeSnap &operator=(const TFreshAppendixTreeSnap &) = default;
        TFreshAppendixTreeSnap &operator=(TFreshAppendixTreeSnap &&) = default;

        void Destroy() {
            Snap.Destroy();
        }

        using TForwardIterator = THeapIterator<TKey, true, typename TAppendix::TIterator>;
        using TBackwardIterator = THeapIterator<TKey, false, typename TAppendix::TIterator>;

        template <class THeap>
        void AddToHeap(const THullCtxPtr& hullCtx, THeap& heap) const {
            typename TTreeSnap::TIterator it(&Snap);
            for (it.SeekToFirst(); it.Valid(); it.Next()) {
                auto* appendix = it.Get().get();
                if (!appendix->Empty()) {
                    heap.Add(typename TAppendix::TIterator(hullCtx, appendix));
                }
            }
        }
        // iterates via TAppendixPtr instead of <TKey, TMemRec>
        class TAppendixIterator : public TTreeSnap::TIterator {
        public:
            using TBase = typename TTreeSnap::TIterator;
            TAppendixIterator(const TFreshAppendixTreeSnap *snap)
                : TBase(&snap->Snap)
            {}
        };
    };

    extern template class TFreshAppendixTreeSnap<TKeyLogoBlob, TMemRecLogoBlob>;
    extern template class TFreshAppendixTreeSnap<TKeyBarrier, TMemRecBarrier>;
    extern template class TFreshAppendixTreeSnap<TKeyBlock, TMemRecBlock>;

    /////////////////////////////////////////////////////////////////////////////////////////
    // TFreshAppendixTree -- several TFreshAppendix
    /////////////////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshAppendixTree {
    private:
        using TAppendix = ::NKikimr::TFreshAppendix<TKey, TMemRec>;
        using TAppendixPtr = std::shared_ptr<TAppendix>;
        using TTree = TSTree<TAppendix, THullCtxPtr>;
        using TTreeSnap = TSTreeSnap<TAppendix, THullCtxPtr>;

        TTree Tree;
        ui64 FirstLsn = ui64(-1);
        ui64 LastLsn = 0;
        // Records totally inserted (can be more than stored because of compaction)
        ui64 Inserts = 0;

        void UpdateMetadataOnAdd(const TAppendix &a, ui64 firstLsn, ui64 lastLsn) {
            Y_DEBUG_ABORT_UNLESS(firstLsn != ui64(-1) && firstLsn <= lastLsn && LastLsn < lastLsn && !a.Empty());
            Inserts += a.GetSize();
            if (FirstLsn == ui64(-1)) {
                FirstLsn = firstLsn;
            }
            LastLsn = lastLsn;
        }

    public:
        TFreshAppendixTree(const THullCtxPtr &hullCtx, size_t stagingCapacity)
            : Tree(hullCtx, stagingCapacity)
        {}

        void AddAppendix(const TAppendixPtr &a, ui64 firstLsn, ui64 lastLsn) {
            UpdateMetadataOnAdd(*a, firstLsn, lastLsn);
            Tree.Add(a);
        }

        void AddAppendix(TAppendixPtr &&a, ui64 firstLsn, ui64 lastLsn) {
            UpdateMetadataOnAdd(*a, firstLsn, lastLsn);
            Tree.Add(std::move(a));
        }

        bool Empty() const { return FirstLsn == ui64(-1); }
        ui64 GetFirstLsn() const { return FirstLsn; }
        ui64 GetLastLsn() const { return LastLsn; }
        ui64 ElementsInserted() const { return Inserts; }
        ui64 SizeApproximation() const { return Tree.SizeApproximation(); }

        TFreshAppendixTreeSnap<TKey, TMemRec> GetSnapshot() const {
            return TFreshAppendixTreeSnap<TKey, TMemRec>(Tree.GetSnapshot());
        }

        std::shared_ptr<ISTreeCompaction> Compact() {
            return Tree.Compact();
        }

        std::shared_ptr<ISTreeCompaction> ApplyCompactionResult(std::shared_ptr<ISTreeCompaction> cjob) {
            return Tree.ApplyCompactionResult(cjob);
        }

        const TSTreeCompactionStat &GetCompactionStat() const {
            return Tree.GetCompactionStat();
        }

        void OutputHtml(IOutputStream &str) const {
            auto snap = GetSnapshot();
            typename TFreshAppendixTreeSnap<TKey, TMemRec>::TAppendixIterator it(&snap);
            it.SeekToFirst();
            ui64 number = 0;

            HTML(str) {
                TABLE_CLASS ("table table-condensed") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() {str << "AppendixNumber";}
                            TABLEH() {str << "Items";}
                            TABLEH() {str << "Bytes";}
                        }
                    }
                    TABLEBODY() {
                        while (it.Valid()) {
                            TABLER() {
                                TABLED() { str << number; }
                                TABLED() { str << it.Get()->GetSize(); }
                                TABLED() { str << it.Get()->SizeApproximation(); }
                            }
                            it.Next();
                            ++number;
                        }
                    }
                }
            }
        }
    };

    extern template class TFreshAppendixTree<TKeyLogoBlob, TMemRecLogoBlob>;
    extern template class TFreshAppendixTree<TKeyBarrier, TMemRecBarrier>;
    extern template class TFreshAppendixTree<TKeyBlock, TMemRecBlock>;

} // NKikimr
