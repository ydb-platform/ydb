#pragma once

#include "defs.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_defrag.h>
#include <ydb/core/blobstorage/vdisk/huge/blobstorage_hullhugeheap.h>
#include <ydb/core/blobstorage/vdisk/hulldb/hull_ds_all_snap.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_heap_it.h>
#include <ydb/core/blobstorage/vdisk/query/query_statalgo.h>

namespace NKikimr {

    namespace NDefrag {
        static constexpr TDuration MaxSnapshotHoldDuration = TDuration::Seconds(30);
        static constexpr TDuration WorkQuantum = TDuration::MilliSeconds(10);

        template<typename TSnap, typename TCallback>
        void ForEachStripeSst(const TSnap& snap, TCallback&& callback) {
            typename std::decay_t<decltype(snap.SliceSnap)>::TSstIterator it(&snap.SliceSnap);
            for (it.SeekToFirst(); it.Valid(); it.Next()) {
                const auto& sst = *it.Get().SstPtr;
                if (!sst.HeapStripe.Empty()) {
                    callback(sst);
                }
            }
        }
    }

    struct TChunksToDefrag {
        TDefragChunks Chunks;
        ui32 FoundChunksToDefrag = 0;
        ui64 EstimatedSlotsCount = 0;
        bool IsShred = false;
        THashSet<TChunkIdx> ChunksToShred;

        static TChunksToDefrag Shred(THashSet<TChunkIdx> chunksToShred) {
            return {
                .IsShred = true,
                .ChunksToShred = std::move(chunksToShred),
            };
        }

        void Output(IOutputStream &str) const {
            str << "{Chunks# " << FormatList(Chunks);
            str << " EstimatedSlotsCount# " << EstimatedSlotsCount << "}";
        }

        TString ToString() const {
            TStringStream str;
            Output(str);
            return str.Str();
        }

        explicit operator bool() const {
            return !Chunks.empty();
        }
    };

    struct TDefragRecord {
        // Record key, PartId is not 0
        TLogoBlobID LogoBlobId;
        // old huge blob address to read and rewrite
        TDiskPart OldDiskPart;

        TDefragRecord() = default;
        TDefragRecord(const TLogoBlobID &id, const TDiskPart &part)
            : LogoBlobId(id)
            , OldDiskPart(part)
        {}
    };

    template<typename TDerived>
    class TDefragScanner {
    protected:
        using TLevelSegment = NKikimr::TLevelSegment<TKeyLogoBlob, TMemRecLogoBlob>;
        std::vector<TDiskPart> StripeSstExtents;

    private:
        THullDsSnap FullSnap;
        const TBlobStorageGroupType GType;
        const TIntrusivePtr<TBarriersSnapshot::TBarriersEssence> Barriers;
        const bool AllowKeepFlags;
        TLogoBlobsSnapshot::TForwardIterator Iter;

        TKeyLogoBlob Key;
        std::optional<TMemRecLogoBlob> MemRec;
        NMatrix::TVectorType SeenParts;
        std::array<std::tuple<ui64, TDiskPart, const TLevelSegment*>, TErasureType::MaxTotalParts> PartInfo;

    public:
        TDefragScanner(THullDsSnap&& fullSnap, std::optional<TKeyLogoBlob> seek = std::nullopt,
                bool collectStripeSsts = false)
            : FullSnap(std::move(fullSnap))
            , GType(FullSnap.HullCtx->VCtx->Top->GType)
            , Barriers(FullSnap.BarriersSnap.CreateEssence(FullSnap.HullCtx))
            , AllowKeepFlags(FullSnap.HullCtx->AllowKeepFlags)
            , Iter(FullSnap.HullCtx, &FullSnap.LogoBlobsSnap)
            , SeenParts(0, GType.TotalPartCount())
        {
            if (seek) {
                Iter.Seek(*seek);
            } else {
                Iter.SeekToFirst();
            }
            if (collectStripeSsts) {
                // Blocks/Barriers SSTs on the stripe heap occupy bytes that a LogoBlobs-only scan never sees.
                auto collect = [&](const auto& sst) { StripeSstExtents.push_back(sst.HeapStripe); };
                NDefrag::ForEachStripeSst(FullSnap.BlocksSnap, collect);
                NDefrag::ForEachStripeSst(FullSnap.BarriersSnap, collect);
            }
            FullSnap.BarriersSnap.Destroy();
            FullSnap.BlocksSnap.Destroy();
        }

        std::optional<TKeyLogoBlob> Scan(TDuration maxTime) {
            ui64 endTime = GetCycleCountFast() + DurationToCycles(maxTime);
            ui32 count = 0;
            auto callback = [&](TKeyLogoBlob /*key*/, auto* /*merger*/) {
                return ++count % 1024 != 0 || GetCycleCountFast() < endTime;
            };
            Iter.Walk(std::nullopt, this, callback);
            return Iter.Valid()
                ? std::make_optional(Iter.GetCurKey())
                : std::nullopt;
        }

        void AddFromFresh(const TMemRecLogoBlob& memRec, const TRope* /*data*/, const TKeyLogoBlob& key, ui64 lsn) {
            Update(memRec, nullptr, key, lsn, nullptr);
        }

        void AddFromSegment(const TMemRecLogoBlob& memRec, const TDiskPart *outbound, const TKeyLogoBlob& key, ui64 circaLsn,
                const TLevelSegment *sst) {
            Update(memRec, outbound, key, circaLsn, sst);
        }

        static constexpr bool HaveToMergeData() { return false; }

        void Clear() {
            Key = TKeyLogoBlob();
            MemRec.reset();
            SeenParts.Clear();
        }

        void Finish() {
            Y_DEBUG_ABORT_UNLESS(Key != TKeyLogoBlob());
            Y_DEBUG_ABORT_UNLESS(MemRec);
            const auto status = Barriers->Keep(Key, *MemRec, {}, AllowKeepFlags, true /*allowGarbageCollection*/);
            for (ui8 partIdx : SeenParts) {
                const auto& [lsn, part, sst] = PartInfo[partIdx];
                if (!part.Empty()) {
                    static_cast<TDerived&>(*this).Add(part, TLogoBlobID(Key.LogoBlobID(), partIdx + 1), status.KeepData,
                        sst);
                }
            }
        }

    private:
        void Update(const TMemRecLogoBlob& memRec, const TDiskPart *outbound, const TKeyLogoBlob& key, ui64 lsn,
                const TLevelSegment *sst) {
            Y_DEBUG_ABORT_UNLESS(Key == TKeyLogoBlob() || Key == key);
            Key = key;
            if (MemRec) {
                MemRec->Merge(memRec, key, false, GType);
            } else {
                MemRec.emplace(memRec).SetNoBlob();
            }

            if (memRec.GetType() != TBlobType::HugeBlob && memRec.GetType() != TBlobType::ManyHugeBlobs) {
                return;
            }

            TDiskDataExtractor extr;
            memRec.GetDiskData(&extr, outbound);

            const NMatrix::TVectorType local = memRec.GetLocalParts(GType);
            Y_DEBUG_ABORT_UNLESS(local.CountBits() == extr.End - extr.Begin);

            const TDiskPart *p = extr.Begin;
            for (ui8 partIdx : local) {
                const TDiskPart& part = *p++;
                auto& item = PartInfo[partIdx];
                std::optional<TDiskPart> obsolete;
                if (!SeenParts.Get(partIdx) || std::get<0>(item) < lsn) {
                    obsolete = SeenParts.Get(partIdx) ? std::make_optional(std::get<1>(item)) : std::nullopt;
                    item = {lsn, part, sst};
                    SeenParts.Set(partIdx);
                } else {
                    obsolete.emplace(part);
                }
                if (obsolete && !obsolete->Empty()) {
                    static_cast<TDerived&>(*this).Add(*obsolete, TLogoBlobID(key.LogoBlobID(), partIdx + 1), false, sst);
                }
            }
            Y_DEBUG_ABORT_UNLESS(p == extr.End);
        }
    };

    class TDefragQuantumChunkFinder {
    private:
        // Info gathered per chunk
        struct TChunkInfo {
            ui32 UsefulSlots = 0; // slots which are used by blobs within the barrier and not obselete
            ui32 OccupiedSlots = 0; // slots which are used by blobs within and behind the barrier or by obsolete blobs
            ui64 UsefulBytes = 0;
            ui64 OccupiedBytes = 0;
            const ui32 SlotSize;
            const ui32 NumberOfSlotsInChunk;
            const bool IsStripe;

            TChunkInfo(ui32 slotSize, ui32 numberOfSlotsInChunk, bool isStripe = false)
                : SlotSize(slotSize)
                , NumberOfSlotsInChunk(numberOfSlotsInChunk)
                , IsStripe(isStripe)
            {}

            TString ToString() const {
                TStringStream str;
                str << "UsefulSlots# " << UsefulSlots << " / OccupiedSlots# " << OccupiedSlots << " / " << NumberOfSlotsInChunk;
                return str.Str();
            }
        };

        // Aggregated info gathered per slotSize
        struct TAggrSlotInfo {
            ui32 UsefulSlots = 0;
            ui32 OccupiedSlots = 0;
            ui32 UsedChunks = 0;
            const ui32 NumberOfSlotsInChunk;

            TAggrSlotInfo(ui32 numberOfSlotsInChunk)
                : NumberOfSlotsInChunk(numberOfSlotsInChunk)
            {}
        };

        class TChunksMap {
        private:
            using TPerChunkMap = THashMap<ui32, TChunkInfo>; // chunkIdx -> TChunkInfo
            using TAggrBySlotSize = THashMap<ui32, TAggrSlotInfo>; // slotSize -> TAggrSlotInfo
            const std::shared_ptr<THugeBlobCtx> HugeBlobCtx;
            // immutable snapshot taken from the huge keeper before the scan; chunk ownership may change while the scan
            // is running, but a single pass must classify every chunk consistently
            const THashSet<TChunkIdx> StripeChunks;
            TPerChunkMap PerChunkMap;

        private:
            TAggrBySlotSize AggregatePerSlotSize() const {
                TAggrBySlotSize aggrSlots;
                for (const auto& [chunkIdx, chunk] : PerChunkMap) {
                    if (chunk.IsStripe) {
                        continue;
                    }
                    auto it = aggrSlots.try_emplace(chunk.SlotSize, chunk.NumberOfSlotsInChunk).first;
                    TAggrSlotInfo& aggr = it->second;
                    if (chunk.UsefulSlots > 0) { // we don't want to count chunks with no useful slots (they are already free and will be freed via compaction anyway)
                        aggr.UsefulSlots += chunk.UsefulSlots;
                        aggr.OccupiedSlots += chunk.OccupiedSlots;
                        ++aggr.UsedChunks;
                    }
                }
                return aggrSlots;
            }

        public:
            TChunksMap(const std::shared_ptr<THugeBlobCtx> &hugeBlobCtx, THashSet<TChunkIdx> stripeChunks)
                : HugeBlobCtx(hugeBlobCtx)
                , StripeChunks(std::move(stripeChunks))
            {}

            bool IsStripeChunk(TChunkIdx chunkIdx) const {
                return StripeChunks.contains(chunkIdx);
            }

            void Add(TDiskPart part, const TLogoBlobID& /*id*/, bool useful) {
                auto it = PerChunkMap.find(part.ChunkIdx);
                if (it == PerChunkMap.end()) {
                    const bool isStripe = IsStripeChunk(part.ChunkIdx);
                    if (isStripe) {
                        it = PerChunkMap.emplace(std::piecewise_construct, std::make_tuple(part.ChunkIdx),
                            std::make_tuple(0u, 0u, true)).first;
                    } else {
                        const THugeSlotsMap::TSlotInfo *slotInfo = HugeBlobCtx->HugeSlotsMap->GetSlotInfo(part.Size);
                        Y_VERIFY_S(slotInfo, HugeBlobCtx->VDiskLogPrefix << "size# " << part.Size);
                        it = PerChunkMap.emplace(std::piecewise_construct, std::make_tuple(part.ChunkIdx),
                            std::make_tuple(slotInfo->SlotSize, slotInfo->NumberOfSlotsInChunk, false)).first;
                    }
                }
                it->second.UsefulSlots += useful;
                it->second.OccupiedSlots++;
                it->second.UsefulBytes += useful ? part.Size : 0;
                it->second.OccupiedBytes += part.Size;
            }

            TChunksToDefrag GetChunksToDefrag(size_t maxChunksToDefrag) const {
                TAggrBySlotSize aggrSlots = AggregatePerSlotSize();

                std::vector<const TPerChunkMap::value_type*> chunks;
                chunks.reserve(PerChunkMap.size());
                for (const auto& kv : PerChunkMap) {
                    chunks.push_back(&kv);
                }
                auto cmpByMoveSize = [](const auto *left, const auto *right) {
                    if (left->second.IsStripe != right->second.IsStripe) {
                        return left->second.IsStripe < right->second.IsStripe; // slot chunks first
                    }
                    if (left->second.IsStripe) {
                        return left->second.UsefulBytes < right->second.UsefulBytes;
                    }
                    return left->second.UsefulSlots < right->second.UsefulSlots;
                };
                std::sort(chunks.begin(), chunks.end(), cmpByMoveSize);

                TChunksToDefrag result;
                result.Chunks.reserve(maxChunksToDefrag);

                ui64 stripeLiveBytes = 0;
                ui32 stripeUsedChunks = 0;
                for (const auto& [chunkIdx, chunk] : PerChunkMap) {
                    if (chunk.IsStripe && chunk.UsefulBytes) {
                        stripeLiveBytes += chunk.UsefulBytes;
                        ++stripeUsedChunks;
                    }
                }
                const ui32 chunkSize = HugeBlobCtx->ChunkSize ? HugeBlobCtx->ChunkSize : 1;
                ui32 stripeMinChunks = stripeLiveBytes
                    ? (stripeLiveBytes + chunkSize - 1) / chunkSize
                    : 0;

                for (const auto *kv : chunks) {
                    const auto& [chunkIdx, chunk] = *kv;
                    if (chunk.UsefulSlots == 0 && chunk.UsefulBytes == 0) {
                        continue; // we don't want to defrag chunks with no useful slots (they are already "free" and will be freed via next compaction anyway)
                    }
                    if (chunk.IsStripe) {
                        if (stripeUsedChunks > stripeMinChunks) {
                            --stripeUsedChunks;
                            ++result.FoundChunksToDefrag;
                            if (result.Chunks.size() < maxChunksToDefrag) {
                                result.Chunks.emplace_back(chunkIdx, 0);
                                result.EstimatedSlotsCount += chunk.UsefulSlots ? chunk.UsefulSlots : 1;
                            } else {
                                break;
                            }
                        }
                        continue;
                    }
                    auto it = aggrSlots.find(chunk.SlotSize);
                    Y_VERIFY_S(it != aggrSlots.end(), HugeBlobCtx->VDiskLogPrefix);
                    auto& a = it->second;

                    // if we can put all current used slots into UsedChunks - 1, then defragment this chunk
                    if (a.NumberOfSlotsInChunk * (a.UsedChunks - 1) >= a.OccupiedSlots) {
                        --a.UsedChunks;
                        a.OccupiedSlots -= (chunk.OccupiedSlots - chunk.UsefulSlots); // we won't copy "useless" slots to another chunk
                        ++result.FoundChunksToDefrag;
                        if (result.Chunks.size() < maxChunksToDefrag) {
                            result.Chunks.emplace_back(chunkIdx, chunk.SlotSize);
                            result.EstimatedSlotsCount += chunk.UsefulSlots;
                        } else {
                            break;
                        }
                    }
                }

                return result;
            }

            ui64 GetTotalSpaceCouldBeFreedViaCompaction() const {
                ui64 totalSpaceCouldBeFreed = 0;
                const ui64 stripeChunkSize = HugeBlobCtx->ChunkSize;
                for (const auto& [chunkIdx, chunk] : PerChunkMap) {
                    if (chunk.IsStripe) {
                        if (chunk.UsefulBytes == 0) {
                            totalSpaceCouldBeFreed += stripeChunkSize;
                        } else if (chunk.OccupiedBytes > chunk.UsefulBytes) {
                            totalSpaceCouldBeFreed += chunk.OccupiedBytes - chunk.UsefulBytes;
                        }
                        continue;
                    }
                    if (chunk.UsefulSlots == 0) {
                        // this chunk has no useful slots, so we can free all its slots
                        totalSpaceCouldBeFreed += chunk.NumberOfSlotsInChunk * chunk.SlotSize;
                    } else {
                        // this chunk has some obsolete or behind the barrier slots, so we can free them
                        ui32 uselessSlots = chunk.OccupiedSlots - chunk.UsefulSlots;
                        totalSpaceCouldBeFreed += uselessSlots * chunk.SlotSize;
                    }
                }
                return totalSpaceCouldBeFreed;
            }

            ui64 GetFreedChunks() const {
                ui64 res = 0;
                for (const auto& [_, chunk] : PerChunkMap) {
                    if (chunk.IsStripe) {
                        if (chunk.UsefulBytes == 0) {
                            ++res;
                        }
                        continue;
                    }
                    if (chunk.UsefulSlots == 0) {
                        ++res; // this chunk has no useful slots, so it can be freed
                    }
                }
                return res;
            }

            void Output(IOutputStream &str) const {
                str << "{ChunksMap# [";
                bool first = true;
                for (auto& [chunkId, info] : PerChunkMap) {
                    if (first) {
                        first = false;
                    } else {
                        str << " ";
                    }
                    str << "{chunkId# " << chunkId << " " << info.ToString() << "}";
                }
                str << "]}";
            }

            TString ToString() const {
                TStringStream str;
                Output(str);
                return str.Str();
            }
        };

        TChunksMap ChunksMap;

    public:
        TDefragQuantumChunkFinder(const std::shared_ptr<THugeBlobCtx> &hugeBlobCtx, THashSet<TChunkIdx> stripeChunks)
            : ChunksMap(hugeBlobCtx, std::move(stripeChunks))
        {}

        bool IsStripeChunk(TChunkIdx chunkIdx) const {
            return ChunksMap.IsStripeChunk(chunkIdx);
        }

        TChunksToDefrag GetChunksToDefrag(size_t maxChunksToDefrag) {
            return ChunksMap.GetChunksToDefrag(maxChunksToDefrag);
        }

        ui64 GetTotalSpaceCouldBeFreedViaCompaction() const {
            return ChunksMap.GetTotalSpaceCouldBeFreedViaCompaction();
        }

        ui64 GetFreedChunks() const {
            return ChunksMap.GetFreedChunks();
        }

        void Add(TDiskPart part, const TLogoBlobID& id, bool useful, const void* /*sst*/) {
            ChunksMap.Add(part, id, useful);
        }
    };

    class TDefragQuantumFindChunks
        : public TDefragQuantumChunkFinder
        , public TDefragScanner<TDefragQuantumFindChunks>
    {
    public:
        TDefragQuantumFindChunks(THullDsSnap&& snap, const std::shared_ptr<THugeBlobCtx>& hugeBlobCtx,
                THashSet<TChunkIdx> stripeChunks)
            : TDefragQuantumChunkFinder(hugeBlobCtx, std::move(stripeChunks))
            , TDefragScanner(std::move(snap), std::nullopt, true)
        {
            for (const TDiskPart& p : StripeSstExtents) {
                TDefragQuantumChunkFinder::Add(p, TLogoBlobID(), true, nullptr);
            }
        }

        using TDefragQuantumChunkFinder::Add;
    };

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    class TDefragQuantumFindRecords {
        THashSet<TChunkIdx> Chunks; // chunks to defrag (i.e. move all data from these chunks)
        THashSet<TChunkIdx> LockedChunks; // allow rewrites from
        std::vector<TDefragRecord> RecsToRewrite;
        std::optional<TKeyLogoBlob> NextId;
        THashSet<ui64> TablesToCompact;
        bool NeedsFreshCompaction = false;

        class TScanQuantum
            : public TDefragScanner<TScanQuantum>
        {
            TDefragQuantumFindRecords& Parent;

        public:
            TScanQuantum(THullDsSnap&& fullSnap, std::optional<TKeyLogoBlob> seek, TDefragQuantumFindRecords& parent)
                : TDefragScanner(std::move(fullSnap), seek)
                , Parent(parent)
            {}

            using TDefragScanner::Scan;

            void Add(TDiskPart part, const TLogoBlobID& id, bool useful, const TLevelSegment *sst) {
                if (Parent.Chunks.contains(part.ChunkIdx)) {
                    if (useful && Parent.LockedChunks.contains(part.ChunkIdx)) {
                        Parent.RecsToRewrite.emplace_back(id, part);
                    }
                    if (sst) {
                        Parent.TablesToCompact.insert(sst->AssignedSstId);
                    } else {
                        Parent.NeedsFreshCompaction = true;
                    }
                }
            }
        };

    public:
        TDefragQuantumFindRecords(
                const TString& logPrefix,
                TChunksToDefrag&& chunksToDefrag,
                const TDefragChunks& locked)
        {
            if (chunksToDefrag.IsShred) {
                LockedChunks = Chunks = std::move(chunksToDefrag.ChunksToShred);
            } else {
                for (const auto& chunk : chunksToDefrag.Chunks) {
                    Chunks.insert(chunk.ChunkId);
                }
                for (const auto& chunk : locked) {
                    LockedChunks.insert(chunk.ChunkId);
                }
                Y_VERIFY_S(Chunks.size() == chunksToDefrag.Chunks.size(), logPrefix); // ensure there are no duplicate numbers
            }
        }

        bool Scan(TDuration quota, THullDsSnap fullSnap) {
            NextId = TScanQuantum(std::move(fullSnap), NextId, *this).Scan(quota);
            return NextId.has_value();
        }

        void StartFindingTablesToCompact() {
            RecsToRewrite.clear();
            NextId.reset();
            TablesToCompact.clear();
            NeedsFreshCompaction = false;
        }

        void SetLockedChunks(THashSet<ui32> lockedChunks) {
            LockedChunks = std::move(lockedChunks);
        }

        auto GetStripeTablesToCompact(const THullDsSnap& snap) const {
            auto collect = [&](const auto& db) {
                THashSet<ui64> tables;
                NDefrag::ForEachStripeSst(db, [&](const auto& sst) {
                    if (LockedChunks.contains(sst.HeapStripe.ChunkIdx)) {
                        tables.insert(sst.AssignedSstId);
                    }
                });
                return tables;
            };
            return std::pair{collect(snap.BlocksSnap), collect(snap.BarriersSnap)};
        }

        std::vector<TDefragRecord> GetRecordsToRewrite() { return std::move(RecsToRewrite); }
        THashSet<ui64> GetTablesToCompact() { return std::move(TablesToCompact); }
        bool GetNeedsFreshCompaction() const { return NeedsFreshCompaction; }
    };

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    class TDefragCalcStat
        : public TDefragScanner<TDefragCalcStat>
        , public TDefragQuantumChunkFinder
    {
        struct TPerSlotSizeInfo {
            ui32 UsefulSlots = 0;
            const ui32 NumberOfSlotsInChunk;

            TPerSlotSizeInfo(ui32 numberOfSlotsInChunk)
                : NumberOfSlotsInChunk(numberOfSlotsInChunk)
            {}
        };

        std::shared_ptr<THugeBlobCtx> HugeBlobCtx;
        std::unordered_set<ui32> Chunks;
        std::unordered_map<ui32, ui32> Map; // numberOfSlotsInChunk -> usefulSlots
        ui64 StripeUsefulBytes = 0;

    public:
        TDefragCalcStat(THullDsSnap&& fullSnap, const std::shared_ptr<THugeBlobCtx>& hugeBlobCtx,
                THashSet<TChunkIdx> stripeChunks)
            : TDefragScanner(std::move(fullSnap), std::nullopt, true)
            , TDefragQuantumChunkFinder(hugeBlobCtx, std::move(stripeChunks))
            , HugeBlobCtx(hugeBlobCtx)
        {
            for (const TDiskPart& p : StripeSstExtents) {
                Add(p, TLogoBlobID(), true, nullptr);
            }
        }

        void Add(TDiskPart part, const TLogoBlobID& id, bool useful, const TLevelSegment *sst) {
            Chunks.insert(part.ChunkIdx);
            if (useful) {
                if (TDefragQuantumChunkFinder::IsStripeChunk(part.ChunkIdx)) {
                    StripeUsefulBytes += part.Size;
                } else {
                    const THugeSlotsMap::TSlotInfo *slotInfo = HugeBlobCtx->HugeSlotsMap->GetSlotInfo(part.Size);
                    Y_VERIFY_S(slotInfo, HugeBlobCtx->VDiskLogPrefix << "size# " << part.Size);
                    ++Map[slotInfo->NumberOfSlotsInChunk];
                }
            }
            TDefragQuantumChunkFinder::Add(part, id, useful, sst);
        }

        ui32 GetTotalChunks() {
            return Chunks.size();
        }

        ui32 GetUsefulChunks() {
            ui32 res = 0;
            for (const auto& [numberOfSlotsInChunk, usefulSlots] : Map) {
                res += (usefulSlots + numberOfSlotsInChunk - 1) / numberOfSlotsInChunk;
            }
            if (StripeUsefulBytes) {
                const ui32 chunkSize = HugeBlobCtx->ChunkSize ? HugeBlobCtx->ChunkSize : 1;
                res += (StripeUsefulBytes + chunkSize - 1) / chunkSize;
            }
            return res;
        }
    };

} // NKikimr
