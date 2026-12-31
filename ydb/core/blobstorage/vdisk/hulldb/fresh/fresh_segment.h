#pragma once

#include "defs.h"
#include "fresh_appendix.h"
#include "fresh_output_estimate.h"
#include <ydb/core/blobstorage/vdisk/protos/events.pb.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_glue.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_arena.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/blobstorage_hullsatisfactionrank.h>

#include <ydb/core/blobstorage/base/ptr.h>

namespace NKikimr {

    enum class EFreshSnapshot {
        Index,
        Data,
    };

    /////////////////////////////////////////////////////////////////////////
    // TFreshIndex forward declaration
    /////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshIndex;

    template <class TKey, class TMemRec>
    class TFreshIndexHandle;

    template <class TKey, class TMemRec>
    class TFreshIndexSnapshot;


    /////////////////////////////////////////////////////////////////////////
    // TFreshIndexAndData forward declaration
    /////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshIndexAndData;

    /////////////////////////////////////////////////////////////////////////
    // TFreshIndexAndDataSnapshot
    /////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshIndexAndDataSnapshot {
    public:
        using TFreshIndexAndData = ::NKikimr::TFreshIndexAndData<TKey, TMemRec>;
        TFreshIndexAndDataSnapshot(const TIntrusivePtr<TFreshIndexAndData> &indexAndData, EFreshSnapshot mode);
        // for non-existen fresh segment
        TFreshIndexAndDataSnapshot() = default;
        TFreshIndexAndDataSnapshot(const TFreshIndexAndDataSnapshot &) = default;
        TFreshIndexAndDataSnapshot(TFreshIndexAndDataSnapshot &&) = default;
        TFreshIndexAndDataSnapshot &operator=(const TFreshIndexAndDataSnapshot &) = default;
        TFreshIndexAndDataSnapshot &operator=(TFreshIndexAndDataSnapshot &&) = default;
        ~TFreshIndexAndDataSnapshot() = default;

        class TForwardIterator;
        class TBackwardIterator;

        void Destroy() {
            IndexSnapshot.reset();
            IndexAndData.Drop();
        }

        bool Empty() const {
            return !IndexAndData && !IndexSnapshot;
        }

        void ReleaseIndexRegistration() {
            if (!IndexAndData) {
                IndexSnapshot.reset();
            }
        }

    private:
        class TBaseIterator;
        TIntrusivePtr<TFreshIndexAndData> IndexAndData;
        std::shared_ptr<TFreshIndexSnapshot<TKey, TMemRec>> IndexSnapshot;
        ui64 SnapLsn = 0;
    };

    /////////////////////////////////////////////////////////////////////////
    // TFreshIndexAndData
    /////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshIndexAndData : public TAtomicRefCountWithDeleterInBatchPool<TFreshIndexAndData<TKey, TMemRec>> {
    public:
        using TBase = TAtomicRefCountWithDeleterInBatchPool<TFreshIndexAndData<TKey, TMemRec>>;
        using TFreshIndex = ::NKikimr::TFreshIndex<TKey, TMemRec>;

        TFreshIndexAndData(THullCtxPtr hullCtx, std::shared_ptr<TRopeArena> arena);
        ~TFreshIndexAndData();

        ui64 InPlaceSizeApproximation() const {
            ui64 index = (sizeof(TKey) + sizeof(TMemRec)) * Inserts + sizeof(TIdxDiskPlaceHolder);
            return index + MemDataSize;
        }

        ui64 HugeSizeApproximation() const {
            return HugeDataSize;
        }

        ui64 GetFirstLsn() const { return FirstLsn; }
        ui64 GetLastLsn() const { return LastLsn; }
        bool Empty() const { return Inserts == 0; }
        ui64 ElementsInserted() const { return Inserts; }
        ui64 GetMemDataSize() const { return MemDataSize; }
        ui64 GetHugeDataSize() const { return HugeDataSize; }
        const char* GetIndexBackendName() const { return Index->GetBackendName(); }
        const TFreshOutputEstimate& GetOutputEstimate() const { return OutputEstimate; }

        // put newly received item into fresh segment
        void PutLogoBlobWithData(ui64 lsn, const TKey &key, ui8 partId, const TIngress &ingress, TRope buffer,
            std::optional<ui64> checksum);
        const TRope& GetLogoBlobData(const TMemPart& memPart) const;
        void Put(ui64 lsn, const TKey &key, const TMemRec &memRec);
        template <class TCallback> void ForEachHugeBlob(TCallback&& callback) const;
        void GetOwnedChunks(TSet<TChunkIdx>& chunks) const;
        void GetHugeBlobs(TSet<TDiskPart> &hugeBlobs) const;

        // FIXME: implement:
        // 0. Implement TRawIterator
        // 1. AddAppendix                                           DONE
        // 2. Compactioin/ApplyCompactionResult for AppendixTree    DONE
        // 3. Handle compaction race condition                      DONE
        // 4. Iterators                                             DONE
        // 5. HtmlOutput                                            DONE
        // 6. Memory cosumption                                     DONE
        // 7. Count inserts correctly                               DONE
        // 8. FreshSegment compaction triggers
        // 9. Check performance test (stored data < inserted)

    private:
        friend class TFreshIndexAndDataSnapshot<TKey, TMemRec>;

        THullCtxPtr HullCtx;
        TIntrusivePtr<TFreshIndex> Index;
        std::shared_ptr<TFreshIndexHandle<TKey, TMemRec>> IndexHandle;

        struct TRopeData {
            static constexpr size_t ExtentSize = 4096;
            using TExtent = std::array<TRope, ExtentSize>;

            TRopeData(TVDiskContextPtr vctx, std::shared_ptr<TRopeArena> arena)
                : MemConsumer(vctx->FreshData)
                , Arena(std::move(arena))
            {}

            TMemoryConsumerWithDropOnDestroy MemConsumer;
            std::shared_ptr<TRopeArena> Arena;
            // Only the last extent accepts new ropes.
            TList<TExtent> Extents;
            size_t LastExtentSize = ExtentSize;
        };
        std::optional<TRopeData> RopeData;

        ui64 FirstLsn = ui64(-1);
        ui64 LastLsn = 0;
        ui64 MemDataSize = 0;
        ui64 HugeDataSize = 0;
        ui64 Inserts = 0;
        // What compacting these records writes, charged as each one arrives.
        TFreshOutputEstimate OutputEstimate;

        void PutPrepared(ui64 lsn, const TKey &key, const TMemRec &memRec);
    };

    /////////////////////////////////////////////////////////////////////////
    // TFreshSegment forward declaration
    /////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshSegment;

    /////////////////////////////////////////////////////////////////////////
    // TFreshSegmentSnapshot
    /////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshSegmentSnapshot {
    public:
        using TFreshIndexAndDataSnapshot = ::NKikimr::TFreshIndexAndDataSnapshot<TKey, TMemRec>;
        using TFreshAppendixTreeSnap = ::NKikimr::TFreshAppendixTreeSnap<TKey, TMemRec>;
        template <bool Forward>
        using TIndexIterator = std::conditional_t<Forward, typename TFreshIndexAndDataSnapshot::TForwardIterator,
            typename TFreshIndexAndDataSnapshot::TBackwardIterator>;
        using TAppendixIterator = typename TFreshAppendix<TKey, TMemRec>::TIterator;
        using TForwardIterator = THeapIterator<TKey, true, TIndexIterator<true>, TAppendixIterator>;
        using TBackwardIterator = THeapIterator<TKey, false, TIndexIterator<false>, TAppendixIterator>;

        template <class THeap>
        void AddToHeap(const THullCtxPtr& hullCtx, THeap& heap) const {
            if (!IndexAndDataSnap.Empty()) {
                heap.Add(TIndexIterator<THeap::IsForward>(hullCtx, &IndexAndDataSnap));
            }
            AppendixTreeSnap.AddToHeap(hullCtx, heap);
        }

        class TIteratorWOMerge;
        friend class TFreshSegment<TKey, TMemRec>;

        // empty snapshot for non-existing fresh segment
        TFreshSegmentSnapshot() = default;
        TFreshSegmentSnapshot(const TFreshSegmentSnapshot &) = default;
        TFreshSegmentSnapshot(TFreshSegmentSnapshot &&) = default;
        TFreshSegmentSnapshot &operator=(const TFreshSegmentSnapshot &) = default;
        TFreshSegmentSnapshot &operator=(TFreshSegmentSnapshot &&) = default;
        ~TFreshSegmentSnapshot() = default;

        void Destroy() {
            IndexAndDataSnap.Destroy();
            AppendixTreeSnap.Destroy();
        }

        void ReleaseIndexRegistration() {
            IndexAndDataSnap.ReleaseIndexRegistration();
        }

    private:
        TFreshSegmentSnapshot(
                TFreshIndexAndDataSnapshot &&indexAndDataSnap,
                TFreshAppendixTreeSnap &&appendixTreeSnap)
            : IndexAndDataSnap(std::move(indexAndDataSnap))
            , AppendixTreeSnap(std::move(appendixTreeSnap))
        {}

        TFreshIndexAndDataSnapshot IndexAndDataSnap;
        TFreshAppendixTreeSnap AppendixTreeSnap;
    };

    /////////////////////////////////////////////////////////////////////////
    // TFreshSegment
    /////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshSegment : public TThrRefBase {
    public:
        using TThis = ::NKikimr::TFreshSegment<TKey, TMemRec>;
        using TFreshIndexAndData = ::NKikimr::TFreshIndexAndData<TKey, TMemRec>;
        using TFreshIndexAndDataSnapshot = ::NKikimr::TFreshIndexAndDataSnapshot<TKey, TMemRec>;
        using TFreshSegmentSnapshot = ::NKikimr::TFreshSegmentSnapshot<TKey, TMemRec>;
        using TFreshAppendix = ::NKikimr::TFreshAppendix<TKey, TMemRec>;

        static constexpr size_t AppendixTreeStagingCapacity = 4;
        static constexpr size_t HugeBlobsCompactionThreshold = 8;

        // Compact fresh appendix job
        struct TCompactionJob {
            TIntrusivePtr<TThis> FreshSegment;
            std::shared_ptr<ISTreeCompaction> Job;

            TCompactionJob() = default;
            TCompactionJob(TIntrusivePtr<TThis> &&seg, std::shared_ptr<ISTreeCompaction> &&job)
                : FreshSegment(std::move(seg))
                , Job(std::move(job))
            {}

            bool Empty() const { return !FreshSegment; }
            void Work() { Job->Work(); }
            TCompactionJob ApplyCompactionResult() {
                TCompactionJob newJob = FreshSegment->ApplyCompactionResult(Job);
                FreshSegment.Drop();
                Job.reset();
                return newJob;
            }
        };

        TFreshSegment(THullCtxPtr hullCtx, ui64 compThreshold, TInstant startTime, std::shared_ptr<TRopeArena> arena)
            : CompThreshold(Max<ui64>(hullCtx->ChunkSize, compThreshold))
            , ChunkSize(hullCtx->ChunkSize)
            , OutputGeometry(MakeOutputGeometry(*hullCtx))
            , StartTime(startTime)
            , IndexAndData(MakeIntrusive<TFreshIndexAndData>(hullCtx, std::move(arena)))
            , AppendixTree(hullCtx, AppendixTreeStagingCapacity)
        {}

        ui64 GetFirstLsn() const { return Min(IndexAndData->GetFirstLsn(), AppendixTree.GetFirstLsn()); }
        ui64 GetLastLsn() const { return Max(IndexAndData->GetLastLsn(), AppendixTree.GetLastLsn()); }
        bool Empty() const { return IndexAndData->Empty() && AppendixTree.Empty(); }
        ui64 ElementsInserted() const { return IndexAndData->ElementsInserted() + AppendixTree.ElementsInserted(); }
        ui64 GetFirstLsnToKeep() const { return GetFirstLsn(); }
        bool NeedsCompactionByYard(ui64 yardFreeUpToLsn) const { return yardFreeUpToLsn > GetFirstLsn(); }
        ui64 InPlaceSizeApproximation() const {
            const ui64 inPlaceSizeApproximation = IndexAndData->InPlaceSizeApproximation()
                + AppendixTree.SizeApproximation();
            return inPlaceSizeApproximation;
        }
        TSatisfactionRank GetSatisfactionRank() const {
            const ui64 inPlaceSizeApproximation = IndexAndData->InPlaceSizeApproximation()
                + AppendixTree.SizeApproximation();
            return TSatisfactionRank::MkRatio(inPlaceSizeApproximation, CompThreshold);
        }
        // Upper bound on what compacting this segment writes. Appendix records are sync metadata, one
        // index entry each; the appendix tree's own compaction only ever merges them.
        TFreshOutputEstimate GetOutputEstimate() const {
            TFreshOutputEstimate estimate = IndexAndData->GetOutputEstimate();
            estimate.Merge(AppendixEstimate);
            return estimate;
        }
        const TFreshOutputGeometry& GetOutputGeometry() const { return OutputGeometry; }
        ui64 GetOutputChunks() const { return GetOutputEstimate().GetChunks(OutputGeometry); }

        // DATA_RESERVED chunks held for compacting this segment. They stay with the segment when it
        // rotates out of Cur, so its compaction writes into chunks that were taken before its records
        // were accepted.
        const TVector<TChunkIdx>& GetReservedChunks() const { return ReservedChunks; }
        void AddReservedChunks(const TVector<TChunkIdx>& chunks) {
            ReservedChunks.insert(ReservedChunks.end(), chunks.begin(), chunks.end());
        }
        // The chunks held beyond what this segment's own content needs.
        TVector<TChunkIdx> TakeSurplusReservedChunks() {
            const ui64 needed = GetOutputChunks();
            TVector<TChunkIdx> surplus;
            while (ReservedChunks.size() > needed) {
                surplus.push_back(ReservedChunks.back());
                ReservedChunks.pop_back();
            }
            return surplus;
        }
        TVector<TChunkIdx> TakeReservedChunks() {
            return std::exchange(ReservedChunks, {});
        }

        static TFreshOutputGeometry MakeOutputGeometry(const THullCtx& hullCtx) {
            return {
                .ChunkSize = hullCtx.ChunkSize,
                .AppendBlockSize = hullCtx.AppendBlockSize,
                .ChunksPerSst = hullCtx.HullSstSizeInChunksFresh,
                .TotalPartCount = hullCtx.VCtx->Top->GType.TotalPartCount(),
                .IndexRecordBytes = sizeof(TIndexRecord<TKey, TMemRec>),
            };
        }

        bool NeedsCompactionBySize() const {
            const ui64 inPlaceSizeApproximation = IndexAndData->InPlaceSizeApproximation()
                + AppendixTree.SizeApproximation();
            bool byInPlaceSize = inPlaceSizeApproximation > (CompThreshold / 32 * 31);
            bool byHugeSize = IndexAndData->HugeSizeApproximation() > HugeBlobsCompactionThreshold * ChunkSize;
            return !Empty() && (byInPlaceSize || byHugeSize);
        }

        // put newly received item into fresh segment
        void PutLogoBlobWithData(ui64 lsn, const TKey &key, ui8 partId, const TIngress &ingress, TRope buffer,
                std::optional<ui64> checksum) {
            IndexAndData->PutLogoBlobWithData(lsn, key, partId, ingress, std::move(buffer), checksum);
        }
        const TRope& GetLogoBlobData(const TMemPart& memPart) const { return IndexAndData->GetLogoBlobData(memPart); }
        void Put(ui64 lsn, const TKey &key, const TMemRec &memRec) { return IndexAndData->Put(lsn, key, memRec); }
        void PutAppendix(std::shared_ptr<TFreshAppendix> &&a, ui64 firstLsn, ui64 lastLsn) {
            AppendixEstimate.AddIndexOnly(a->GetSize());
            AppendixTree.AddAppendix(std::move(a), firstLsn, lastLsn);
        }
        void OutputHtml(const TString &which, IOutputStream &str) const;
        void OutputProto(NKikimrVDisk::FreshSegmentStat *stat) const;
        // AppendixTree is deliberately not walked: appendices only ever carry sync data from peer disks, which is
        // ingress metadata with no local disk address, so no huge blob can reach one.
        template <class TCallback>
        void ForEachHugeBlob(TCallback&& callback) const {
            return IndexAndData->ForEachHugeBlob(std::forward<TCallback>(callback));
        }
        void GetOwnedChunks(TSet<TChunkIdx>& chunks) const { return IndexAndData->GetOwnedChunks(chunks); }
        void GetHugeBlobs(TSet<TDiskPart> &hugeBlobs) const { return IndexAndData->GetHugeBlobs(hugeBlobs); }
        // Appendix Compact/ApplyCompactionResult
        TCompactionJob Compact() { return MkCompactJob(AppendixTree.Compact()); }
        TCompactionJob ApplyCompactionResult(std::shared_ptr<ISTreeCompaction> cjob) {
            return MkCompactJob(AppendixTree.ApplyCompactionResult(cjob));
        }
        const TSTreeCompactionStat &GetCompactionStat() const { return AppendixTree.GetCompactionStat(); }
        // Snapshot
        TFreshSegmentSnapshot GetSnapshot(EFreshSnapshot mode = EFreshSnapshot::Data) {
            return TFreshSegmentSnapshot(TFreshIndexAndDataSnapshot(IndexAndData, mode), AppendixTree.GetSnapshot());
        }

    private:
        const ui64 CompThreshold;
        const ui64 ChunkSize;
        const TFreshOutputGeometry OutputGeometry;
        TInstant StartTime;
        TIntrusivePtr<TFreshIndexAndData> IndexAndData;
        // FIXME: implement TIntrusivePtr with deletion in batch pool
        TFreshAppendixTree<TKey, TMemRec> AppendixTree;
        TFreshOutputEstimate AppendixEstimate;
        TVector<TChunkIdx> ReservedChunks;

        TCompactionJob MkCompactJob(std::shared_ptr<ISTreeCompaction> &&job) {
            if (job) {
                return TCompactionJob(TIntrusivePtr<TThis>(this), std::move(job));
            } else {
                return {};
            }
        }
        void OutputBasicStatHtml(IOutputStream &str) const;
    };

} // NKikimr

#include "fresh_segment_impl.h"

namespace NKikimr {

    extern template class TFreshIndexAndDataSnapshot<TKeyLogoBlob, TMemRecLogoBlob>;
    extern template class TFreshIndexAndDataSnapshot<TKeyBarrier, TMemRecBarrier>;
    extern template class TFreshIndexAndDataSnapshot<TKeyBlock, TMemRecBlock>;

    extern template class TFreshIndexAndData<TKeyLogoBlob, TMemRecLogoBlob>;
    extern template class TFreshIndexAndData<TKeyBarrier, TMemRecBarrier>;
    extern template class TFreshIndexAndData<TKeyBlock, TMemRecBlock>;

    extern template class TFreshSegmentSnapshot<TKeyLogoBlob, TMemRecLogoBlob>;
    extern template class TFreshSegmentSnapshot<TKeyBarrier, TMemRecBarrier>;
    extern template class TFreshSegmentSnapshot<TKeyBlock, TMemRecBlock>;

    extern template class TFreshSegment<TKeyLogoBlob, TMemRecLogoBlob>;
    extern template class TFreshSegment<TKeyBarrier, TMemRecBarrier>;
    extern template class TFreshSegment<TKeyBlock, TMemRecBlock>;

 } // NKikimr

