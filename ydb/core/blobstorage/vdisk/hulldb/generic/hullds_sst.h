#pragma once

#include "defs.h"
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_glue.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_logoblob_index.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_barrier.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_block.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_rec.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/blobstorage_hullstorageratio.h>
#include "hullds_sst_packed.h"
#include <ydb/core/blobstorage/vdisk/protos/events.pb.h>
#include <util/generic/set.h>

#include <variant>

namespace NKikimr {

    template <class TKey, class TMemRec>
    struct TRecIndex : public TThrRefBase {
        typedef TIndexRecord<TKey, TMemRec> TRec;

        TTrackableVector<TRec> LoadedIndex;

        TRecIndex(TVDiskContextPtr vctx)
            : LoadedIndex(TMemoryConsumer(vctx->SstIndex))
        {}

        bool IsLoaded() const {
            return !LoadedIndex.empty();
        }

        ui64 Elements() const {
            Y_DEBUG_ABORT_UNLESS(IsLoaded());
            return LoadedIndex.size();
        }

        TKey FirstKey() const {
            return LoadedIndex.front().GetKey();
        }

        TKey LastKey() const {
            return LoadedIndex.back().GetKey();
        }
    };

    // The LogoBlob SST index takes one of two forms, picked at load by TVDiskContext::SstIndexFormPolicy: the split
    // index (NLogoBlobIndex::TSplitIndex), or the packed form (TPackedLogoBlobSstIndex).
    template <>
    struct TRecIndex<TKeyLogoBlob, TMemRecLogoBlob> : public TThrRefBase {
        using TRec = TIndexRecord<TKeyLogoBlob, TMemRecLogoBlob>;
        using TSplitIndex = NLogoBlobIndex::TSplitIndex;
        using TLogoBlobIdHigh = NLogoBlobIndex::TLogoBlobIdHigh;
        using TLogoBlobIdLow = NLogoBlobIndex::TLogoBlobIdLow;
        using TForm = std::variant<TSplitIndex, TPackedLogoBlobSstIndex>;
        using TFormIterator = std::variant<TSplitIndex::TIterator, TPackedLogoBlobSstIndex::TIterator>;

        TRecIndex(TVDiskContextPtr vctx)
            : Consumer(vctx->SstIndex)
            , Policy(vctx->SstIndexFormPolicy)
            , Form(std::in_place_type<TSplitIndex>, Consumer)
        {}

        bool IsLoaded() const {
            return NumElements != 0;
        }

        // Elements, FirstKey and LastKey are cached at load: level seeks compare keys with the first and last keys
        // of SSTs that are mostly not in the cache, and getting them from the index takes dependent loads (and a
        // decode for the packed form).
        ui64 Elements() const {
            Y_DEBUG_ABORT_UNLESS(IsLoaded());
            return NumElements;
        }

        const TKeyLogoBlob& FirstKey() const {
            return First;
        }

        const TKeyLogoBlob& LastKey() const {
            return Last;
        }

        // the split index, or nullptr for the packed form
        const TSplitIndex* GetSplit() const {
            return std::get_if<TSplitIndex>(&Form);
        }

        // the packed form, or nullptr for the split index
        const TPackedLogoBlobSstIndex* GetPacked() const {
            return std::get_if<TPackedLogoBlobSstIndex>(&Form);
        }

        // an iterator over whichever form this index holds
        TFormIterator MakeIterator() const {
            static_assert(std::variant_size_v<TForm> == 2);
            if (const auto* split = std::get_if<0>(&Form)) {
                return TFormIterator(std::in_place_index<0>, split);
            }
            return TFormIterator(std::in_place_index<1>, std::get_if<1>(&Form));
        }

        void LoadLinearIndex(const TTrackableVector<TRec>& linearIndex) {
            if (linearIndex.empty()) {
                return;
            }

            NumElements = linearIndex.size();
            First = linearIndex.front().GetKey();
            Last = linearIndex.back().GetKey();

            if (Policy == ESstIndexFormPolicy::Packed) {
                Form.emplace<TPackedLogoBlobSstIndex>(Consumer, linearIndex);
                return;
            }

            auto& split = Form.emplace<TSplitIndex>(Consumer);
            split.IndexHigh.reserve(linearIndex.size());
            split.IndexLow.reserve(linearIndex.size());

            for (const auto& rec : linearIndex) {
                split.Append(rec.GetKey(), rec.GetMemRec());
            }

            split.IndexHigh.shrink_to_fit();
        }

        void SaveLinearIndex(TTrackableVector<TRec>* linearIndex) const {
            if (const auto* packed = GetPacked()) {
                packed->Save(linearIndex);
                return;
            }

            const TSplitIndex& split = *GetSplit();
            if (split.IndexLow.empty()) {
                return;
            }

            linearIndex->clear();
            linearIndex->reserve(split.IndexLow.size());

            TSplitIndex::TIterator it(&split);
            for (it.SeekToFirst(); it.Valid(); it.Next()) {
                linearIndex->emplace_back(it.GetKey(), it.GetMemRec());
            }
        }

    private:
        const TMemoryConsumer Consumer;
        const ESstIndexFormPolicy Policy;
        TForm Form;
        ui64 NumElements = 0;
        TKeyLogoBlob First;
        TKeyLogoBlob Last;
    };

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // TLevelSegment
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    struct TLevelSegment : public TRecIndex<TKey, TMemRec> {
        typedef TLevelSegment<TKey, TMemRec> TThis;
        using TKeyType = TKey;
        using TMemRecType = TMemRec;
        struct TLevelSstPtr {
            ui32 Level = 0;
            TIntrusivePtr<TThis> SstPtr;

            TLevelSstPtr() = default;
            TLevelSstPtr(ui32 level, const TIntrusivePtr<TThis> &sstPtr)
                : Level(level)
                , SstPtr(sstPtr)
            {}

            bool operator < (const TLevelSstPtr &x) const {
                return (Level < x.Level) || (Level == x.Level && LessAtSameLevel(x));
            }

            bool IsSameSst(const TLevelSstPtr &x) const {
                bool equal = SstPtr.Get() == x.SstPtr.Get();
                Y_ABORT_UNLESS(!equal || (equal && Level == x.Level));
                return equal;
            }

            TString ToString() const {
                return Sprintf("[%u %u (%s-%s)]", Level, SstPtr->GetFirstLsn(), SstPtr->FirstKey().ToString().data(), SstPtr->LastKey().ToString().data());
            }

        private:
            bool LessAtSameLevel(const TLevelSstPtr &x) const {
                if (Level == 0) {
                    Y_ABORT_UNLESS(SstPtr->VolatileOrderId != 0 && x.SstPtr->VolatileOrderId != 0);
                    // unordered level, compare by VolatileOrderId that grows sequentially
                    return SstPtr->VolatileOrderId < x.SstPtr->VolatileOrderId;
                } else {
                    // sorted level, compare by key
                    return SstPtr->FirstKey() < x.SstPtr->FirstKey();
                }
            }
        };

        TDiskPart LastPartAddr; // tail of reverted list of parts (on disk)
        TTrackableVector<TDiskPart> LoadedOutbound;
        TIdxDiskPlaceHolder::TInfo Info;
        TVector<ui32> AllChunks;    // all chunk ids that store index and data for this segment
        TDiskPart HeapStripe; // non-empty if this SST lives in the stripe heap
        std::vector<TDiskPart> IndexParts; // index part locations; the first one is 'placeholder', stored as LastPartAddr
        NHullComp::TSstRatioThreadSafeHolder StorageRatio;
        // Every Sst has unique id
        ui64 AssignedSstId = 0;
        // Every Sst at Level 0 has volatile growing id
        ui64 VolatileOrderId = 0;

        TLevelSegment(TVDiskContextPtr vctx)
            : TRecIndex<TKey, TMemRec>(vctx)
            , LastPartAddr()
            , LoadedOutbound(TMemoryConsumer(vctx->SstIndex))
            , Info()
            , AllChunks()
            , StorageRatio()
        {}

        TLevelSegment(TVDiskContextPtr vctx, const TDiskPart &addr)
            : TRecIndex<TKey, TMemRec>(vctx)
            , LastPartAddr(addr)
            , LoadedOutbound(TMemoryConsumer(vctx->SstIndex))
            , Info()
            , AllChunks()
            , StorageRatio()
        {
            Y_DEBUG_ABORT_UNLESS(!addr.Empty());
        }

        TLevelSegment(TVDiskContextPtr vctx, const NKikimrVDiskData::TDiskPart &pb)
            : TRecIndex<TKey, TMemRec>(vctx)
            , LastPartAddr(pb)
            , LoadedOutbound(TMemoryConsumer(vctx->SstIndex))
            , Info()
            , AllChunks()
            , StorageRatio()
        {
            // HeapStripe is not stored: it is derived from chunk ownership by ResolveHeapStripe() once the huge
            // keeper has been recovered
        }

        // A stripe-backed SST is written as a single index part filling its whole stripe, so the stripe extent is
        // just the SST address. Ownership of the chunk is what tells the two kinds of SST apart.
        void ResolveHeapStripe(const THashSet<TChunkIdx>& stripeChunks) {
            HeapStripe = stripeChunks.contains(LastPartAddr.ChunkIdx) ? LastPartAddr : TDiskPart();
        }

        const TDiskPart &GetEntryPoint() const {
            return LastPartAddr;
        }

        void SetAddr(const TDiskPart &addr) {
            LastPartAddr = addr;
        }

        const TDiskPart *GetOutbound() const {
            return LoadedOutbound.data();
        }

        // Count everything as live until the selector checks this SST against the current index.
        void ResetStorageRatio() {
            auto ratio = MakeIntrusive<NHullComp::TSstRatio>();
            ratio->IndexItemsTotal = ratio->IndexItemsKeep = Info.Items;
            ratio->IndexBytesTotal = ratio->IndexBytesKeep = Info.IdxTotalSize;
            ratio->InplacedDataTotal = ratio->InplacedDataKeep = Info.InplaceDataTotalSize;
            ratio->HugeDataTotal = ratio->HugeDataKeep = Info.HugeDataTotalSize;
            StorageRatio.Set(ratio, TInstant::Zero());
        }

        TString ChunksToString() const {
            TStringStream str;
            for (auto x : AllChunks) {
                str << x << " ";
            }
            return str.Str();
        }

        void SerializeToProto(NKikimrVDiskData::TDiskPart &pb) const {
            LastPartAddr.SerializeToProto(pb);
        }

        // Every huge blob this SST references. Chunk ownership and stripe extents are both derived from this one
        // traversal, so the set of chunks the hull claims can never disagree with the extents it keeps alive.
        template<typename TCallback>
        void ForEachHugeBlob(TCallback&& callback) const {
            TDiskDataExtractor extr;
            TMemIterator it(this);
            it.SeekToFirst();
            while (it.Valid()) {
                const TMemRec& memRec = it.GetMemRec();
                switch (memRec.GetType()) {
                    case TBlobType::HugeBlob:
                    case TBlobType::ManyHugeBlobs:
                        it.GetDiskData(&extr);
                        for (const TDiskPart *part = extr.Begin; part != extr.End; ++part) {
                            if (part->Size) {
                                Y_ABORT_UNLESS(part->ChunkIdx);
                                callback(*part);
                            }
                        }
                        extr.Clear();
                        break;

                    case TBlobType::MemBlob:
                    case TBlobType::DiskBlob:
                        break;
                }
                it.Next();
            }
        }

        void GetOwnedChunks(TSet<TChunkIdx>& chunks) const {
            // here we handle SST itself (index part) + any referenced data chunks
            for (TChunkIdx chunkIdx : AllChunks) {
                const bool inserted = chunks.insert(chunkIdx).second;
                // Heap-backed SSTs share the chunk with the stripe heap.
                Y_ABORT_UNLESS(inserted || !HeapStripe.Empty());
            }

            ForEachHugeBlob([&chunks](const TDiskPart& part) { chunks.insert(part.ChunkIdx); });
        }

        // Every extent of this SST that lives in the stripe heap: the huge blobs it points at, plus the stripe the
        // SST itself occupies. Must run after ResolveHeapStripe, which is what fills HeapStripe in.
        template<typename TCallback>
        void ForEachStripeExtent(const THashSet<TChunkIdx>& stripeChunks, TCallback&& callback) const {
            if (!HeapStripe.Empty()) {
                callback(HeapStripe);
            }
            ForEachHugeBlob([&](const TDiskPart& part) {
                if (stripeChunks.contains(part.ChunkIdx)) {
                    callback(part);
                }
            });
        }

        class TMemIterator;

        ui64 GetFirstLsn() const { return Info.FirstLsn; }
        ui64 GetLastLsn() const { return Info.LastLsn; }
        using TRecIndex<TKey, TMemRec>::FirstKey;
        using TRecIndex<TKey, TMemRec>::LastKey;

        // append cur seg chunk ids (index and data) to the vector
        void FillInChunkIds(TVector<ui32> &vec) const {
            if (!HeapStripe.Empty()) {
                return;
            }
            // copy chunks ids
            for (auto idx : AllChunks)
                vec.push_back(idx);
        }
        void OutputHtml(ui32 &index, ui32 level, IOutputStream &str, TIdxDiskPlaceHolder::TInfo &sum) const;

        void OutputProto(ui32 level, google::protobuf::RepeatedPtrField<NKikimrVDisk::LevelStat> *rows) const;
        // dump all accessible data
        void DumpAll(IOutputStream &str) const {
            str << "=== SST ===\n";
            // We can add dump of SST here to be more verbose
        }
        void Output(IOutputStream &str) const;

        class TBaseWriter;
        class TDataWriter;
        class TIndexBuilder;
        class TWriter;
    };

    extern template struct TLevelSegment<TKeyBarrier, TMemRecBarrier>;
    extern template struct TLevelSegment<TKeyBlock, TMemRecBlock>;

} // NKikimr
