#pragma once

#include "defs.h"
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_glue.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_logoblob.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_barrier.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_block.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_rec.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/blobstorage_hullstorageratio.h>
#include <ydb/core/blobstorage/vdisk/protos/events.pb.h>
#include "hullds_sst_twolevel.h"
#include "hullds_sst_packed.h"
#include <util/generic/set.h>
#include <variant>

namespace NKikimr {

    template <class TKey, class TMemRec>
    struct TFlatSstIndex {
        using TRec = TIndexRecord<TKey, TMemRec>;

        TTrackableVector<TRec> Recs;

        TFlatSstIndex(TVDiskContextPtr vctx)
            : Recs(TMemoryConsumer(vctx->SstIndex))
        {}

        bool IsLoaded() const {
            return !Recs.empty();
        }

        ui64 Elements() const {
            return Recs.size();
        }

        TKey FirstKey() const {
            return Recs.front().GetKey();
        }

        TKey LastKey() const {
            return Recs.back().GetKey();
        }

        void Load(TTrackableVector<TRec> linearIndex) {
            Recs = std::move(linearIndex);
            Recs.shrink_to_fit();
        }

        void Save(TTrackableVector<TRec>* linearIndex) const {
            linearIndex->assign(Recs.begin(), Recs.end());
        }

        class TIterator;
    };

    // The LogoBlob index in the form VCtx->SstIndexFormPolicy selected when the SST was created.
    class TLogoBlobSstIndex {
    public:
        using TRec = TIndexRecord<TKeyLogoBlob, TMemRecLogoBlob>;
        using TForms = std::variant<const TTwoLevelLogoBlobSstIndex, const TPackedLogoBlobSstIndex>;

        class TIterator;

        TLogoBlobSstIndex(TVDiskContextPtr vctx)
            : Consumer(vctx->SstIndex)
            , Policy(vctx->SstIndexFormPolicy)
            , Form(std::in_place_type<const TTwoLevelLogoBlobSstIndex>, Consumer, TTrackableVector<TRec>(TMemoryConsumer(Consumer)))
        {}

        bool IsLoaded() const {
            return Elements() != 0;
        }

        // cached at Load: level seeks compare keys with the SSTs' first and last keys, and decoding them from a
        // cold packed index costs several dependent cache misses
        ui64 Elements() const {
            return NumElements;
        }

        TKeyLogoBlob FirstKey() const {
            return First;
        }

        TKeyLogoBlob LastKey() const {
            return Last;
        }

        // Called once, before any iterator is created:
        // TIterator binds to the form, and a later Load would destroy that form under it.
        void Load(TTrackableVector<TRec> linearIndex) {
            Y_ABORT_UNLESS(!IsLoaded(), "SST index is loaded twice");

            // The packed form cannot be empty, so an empty index is two-level whatever the policy;
            // SST is not expected to have no records anyway.
            if (Policy == ESstIndexFormPolicy::Packed && !linearIndex.empty()) {
                Form.emplace<const TPackedLogoBlobSstIndex>(Consumer, linearIndex);
            } else {
                Form.emplace<const TTwoLevelLogoBlobSstIndex>(Consumer, linearIndex);
            }
            std::visit([&](const auto& form) {
                NumElements = form.Elements();
                if (NumElements) {
                    First = form.FirstKey();
                    Last = form.LastKey();
                }
            }, Form);
        }

        void Save(TTrackableVector<TRec>* linearIndex) const {
            std::visit([&](const auto& form) { form.Save(linearIndex); }, Form);
        }

    private:
        const TMemoryConsumer Consumer;
        const ESstIndexFormPolicy Policy;
        TForms Form;
        ui64 NumElements = 0;
        TKeyLogoBlob First;
        TKeyLogoBlob Last;
    };

    // Which index an SST of the given key type keeps in memory: the flat array for everything but LogoBlobs.
    template <class TKey, class TMemRec>
    struct TSstIndexTraits {
        using TIndex = TFlatSstIndex<TKey, TMemRec>;
    };

    template <>
    struct TSstIndexTraits<TKeyLogoBlob, TMemRecLogoBlob> {
        using TIndex = TLogoBlobSstIndex;
    };
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // TLevelSegment
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    struct TLevelSegment : public TThrRefBase {
        typedef TLevelSegment<TKey, TMemRec> TThis;
        using TKeyType = TKey;
        using TMemRecType = TMemRec;
        using TRec = TIndexRecord<TKey, TMemRec>;
        using TIndex = typename TSstIndexTraits<TKey, TMemRec>::TIndex;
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

        TIndex Index; // in-memory index
        TDiskPart LastPartAddr; // tail of reverted list of parts (on disk)
        TTrackableVector<TDiskPart> LoadedOutbound;
        TIdxDiskPlaceHolder::TInfo Info;
        TVector<ui32> AllChunks;    // all chunk ids that store index and data for this segment
        std::vector<TDiskPart> IndexParts; // index part locations; the first one is 'placeholder', stored as LastPartAddr
        NHullComp::TSstRatioThreadSafeHolder StorageRatio;
        // Every Sst has unique id
        ui64 AssignedSstId = 0;
        // Every Sst at Level 0 has volatile growing id
        ui64 VolatileOrderId = 0;

        TLevelSegment(TVDiskContextPtr vctx)
            : Index(vctx)
            , LastPartAddr()
            , LoadedOutbound(TMemoryConsumer(vctx->SstIndex))
            , Info()
            , AllChunks()
            , StorageRatio()
        {}

        TLevelSegment(TVDiskContextPtr vctx, const TDiskPart &addr)
            : Index(vctx)
            , LastPartAddr(addr)
            , LoadedOutbound(TMemoryConsumer(vctx->SstIndex))
            , Info()
            , AllChunks()
            , StorageRatio()
        {
            Y_DEBUG_ABORT_UNLESS(!addr.Empty());
        }

        TLevelSegment(TVDiskContextPtr vctx, const NKikimrVDiskData::TDiskPart &pb)
            : Index(vctx)
            , LastPartAddr(pb)
            , LoadedOutbound(TMemoryConsumer(vctx->SstIndex))
            , Info()
            , AllChunks()
            , StorageRatio()
        {}

        bool IsLoaded() const {
            return Index.IsLoaded();
        }

        ui64 Elements() const {
            Y_DEBUG_ABORT_UNLESS(IsLoaded());
            return Index.Elements();
        }

        void LoadLinearIndex(TTrackableVector<TRec> linearIndex) {
            Index.Load(std::move(linearIndex));
        }

        void SaveLinearIndex(TTrackableVector<TRec>* linearIndex) const {
            Index.Save(linearIndex);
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

        void GetOwnedChunks(TSet<TChunkIdx>& chunks) const {
            // here we handle SST itself (index part) + any referenced data chunks
            for (TChunkIdx chunkIdx : AllChunks) {
                const bool inserted = chunks.insert(chunkIdx).second;
                Y_ABORT_UNLESS(inserted);
            }

            // iterate through referenced huge blobs and add their chunks to map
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
                                chunks.insert(part->ChunkIdx);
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

        class TMemIterator;

        ui64 GetFirstLsn() const { return Info.FirstLsn; }
        ui64 GetLastLsn() const { return Info.LastLsn; }
        TKey FirstKey() const {
            Y_DEBUG_ABORT_UNLESS(IsLoaded());
            return Index.FirstKey();
        }

        TKey LastKey() const {
            Y_DEBUG_ABORT_UNLESS(IsLoaded());
            return Index.LastKey();
        }

        // append cur seg chunk ids (index and data) to the vector
        void FillInChunkIds(TVector<ui32> &vec) const {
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
