#pragma once

#include "defs.h"
#include <ydb/core/blobstorage/vdisk/hulldb/base/blobstorage_hulldefs.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/blobstorage_blob.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_logoblob.h>
#include <ydb/core/blobstorage/vdisk/huge/blobstorage_hullhugedefs.h>
#include <util/generic/noncopyable.h>

namespace NKikimr {

    class TDataMerger : TNonCopyable {
    public:
        struct TCollectTask {
            TDiskBlobMerger BlobMerger; // base blob for compaction (obtained from in-memory records)
            std::vector<std::tuple<TDiskPart, ui8, bool>> Reads; // a set of extra reads _of distinct parts, not blobs_

            void Clear() {
                BlobMerger.Clear();
                Reads.clear();
            }
        };

        struct THugeBlobWrite {
            ui8 PartIdx;
            const TRope *From;
            TDiskPart To;
        };

        struct THugeBlobMove {
            ui8 PartIdx;
            TDiskPart From;
            TDiskPart To;
        };

    private:
        struct TPart {
            const TRope *InMemData = nullptr;
            TDiskPart SmallBlobPart; // a reference to part data, without any headers
            TDiskPart HugeBlob; // a reference to the whole huge blob, with headers added
            ui64 HugeBlobCircaLsn = 0;
            ui32 HugePartSize = 0;
            bool IsMetadataPart = false;

            bool NeedHugeSlot() const {
                return HugeBlob.Empty() && (InMemData || !SmallBlobPart.Empty());
            }
        };

        // immutable fields
        TBlobStorageGroupType GType;
        EBlobHeaderMode BlobHeaderMode;

        // clearable fields
        std::vector<TPart> Parts;
        std::vector<TDiskPart> DeletedHugeBlobs;
        NMatrix::TVectorType PartsMask; // mask of all present parts
        std::vector<TDiskPart> SavedHugeBlobs; // after Finish(), a location for each part of a huge output, none otherwise
        bool HasSstHugeBlobs = false;
        bool Finished = false;
        std::vector<ui32> SlotsToAllocate;
        TCollectTask CollectTask;
        std::vector<THugeBlobWrite> HugeBlobWrites;
        std::vector<THugeBlobMove> HugeBlobMoves;
        NMatrix::TVectorType PartsToDelete;

    public:
        TDataMerger(TBlobStorageGroupType gtype, EBlobHeaderMode blobHeaderMode)
            : GType(gtype)
            , BlobHeaderMode(blobHeaderMode)
            , Parts(GType.TotalPartCount())
            , PartsMask(0, GType.TotalPartCount())
            , PartsToDelete(0, GType.TotalPartCount())
        {}

        bool Empty() const {
            return PartsMask.Empty();
        }

        void Clear() {
            std::ranges::fill(Parts, TPart());
            DeletedHugeBlobs.clear();
            PartsMask.Clear();
            SavedHugeBlobs.clear();
            HasSstHugeBlobs = false;
            Finished = false;
            SlotsToAllocate.clear();
            CollectTask.Clear();
            HugeBlobWrites.clear();
            HugeBlobMoves.clear();
            PartsToDelete.Clear();
        }

        void Add(const TMemRecLogoBlob& memRec, std::variant<const TRope*, const TDiskPart*> dataOrOutbound,
                ui64 circaLsn, const TLogoBlobID& fullId) {
            const NMatrix::TVectorType parts = memRec.GetLocalParts(GType);

            if (memRec.GetType() == TBlobType::MemBlob) {
                auto data = std::visit<const TRope*>(TOverloaded{
                    [&](const TRope *x) { return x; },
                    [&](const TDiskPart*) { return nullptr; }
                }, dataOrOutbound);

                Y_ABORT_UNLESS(data);
                Y_DEBUG_ABORT_UNLESS(parts.CountBits() == 1); // only single part per record in memory
                for (ui8 partIdx : parts) {
                    Y_DEBUG_ABORT_UNLESS(partIdx < Parts.size());
                    Parts[partIdx].InMemData = data;
                    PartsMask.Set(partIdx);
                }
            } else {
                auto outbound = std::visit<const TDiskPart*>(TOverloaded{
                    [&](const TRope *x) { Y_DEBUG_ABORT_UNLESS(!x); return nullptr; },
                    [&](const TDiskPart *x) { return x; }
                }, dataOrOutbound);

                TDiskDataExtractor extr;
                memRec.GetDiskData(&extr, outbound);

                if (memRec.GetType() == TBlobType::DiskBlob) {
                    const TDiskPart& location = extr.SwearOne();

                    // calculate total data size of parts stored within this blob
                    ui32 totalSize = 0;
                    for (ui8 partIdx : parts) {
                        totalSize += GType.PartSize(TLogoBlobID(fullId, partIdx + 1));
                    }

                    // calculate initial offset of first stored part
                    ui32 offset = 0;
                    TDiskBlob::DeriveBlobHeaderMode(totalSize, location.Size, &offset);

                    for (ui8 partIdx : parts) {
                        const ui32 partSize = GType.PartSize(TLogoBlobID(fullId, partIdx + 1));
                        Y_DEBUG_ABORT_UNLESS(partIdx < Parts.size());
                        if (partSize) {
                            Parts[partIdx].SmallBlobPart = {location.ChunkIdx, location.Offset + offset, partSize};
                        }
                        offset += partSize;
                        PartsMask.Set(partIdx);
                    }
                } else {
                    HasSstHugeBlobs |= std::holds_alternative<const TDiskPart*>(dataOrOutbound);
                    AddHugeBlob(extr.Begin, extr.End, parts, circaLsn);
                }
            }
        }

        void Finish(bool targetingHugeBlob, const TLogoBlobID& fullId, bool keepData) {
            Y_DEBUG_ABORT_UNLESS(!Finished);

            if (!keepData) {
                Y_DEBUG_ABORT_UNLESS(SavedHugeBlobs.empty());
                for (ui8 partIdx : PartsMask) {
                    if (TPart& part = Parts[partIdx]; !part.HugeBlob.Empty()) {
                        DeletedHugeBlobs.push_back(part.HugeBlob);
                    }
                }
                PartsMask.Clear();
            }

            if (!Empty()) {
                // scan through all the parts, see what we got
                NMatrix::TVectorType inMemParts(0, GType.TotalPartCount());
                NMatrix::TVectorType smallDiskParts(0, GType.TotalPartCount());
                NMatrix::TVectorType hugeDiskParts(0, GType.TotalPartCount());
                for (ui8 partIdx : PartsMask) {
                    TPart& part = Parts[partIdx];
                    if (part.InMemData) {
                        inMemParts.Set(partIdx);
                    }
                    if (!part.SmallBlobPart.Empty()) {
                        smallDiskParts.Set(partIdx);
                    }
                    if (!part.HugeBlob.Empty()) {
                        hugeDiskParts.Set(partIdx);
                    }
                }

                bool producingHugeBlob = false;

                if (inMemParts.Empty() && smallDiskParts.Empty() && !hugeDiskParts.Empty()) { // we only have huge blobs, so keep it this way
                    producingHugeBlob = true;
                } else {
                    producingHugeBlob = targetingHugeBlob;
                }

                TDiskBlobMerger merger;

                for (ui8 partIdx : PartsMask) {
                    TPart& part = Parts[partIdx];
                    const ui32 partSize = GType.PartSize(TLogoBlobID(fullId, partIdx + 1));
                    part.IsMetadataPart = !partSize;
                    const NMatrix::TVectorType partMask = NMatrix::TVectorType::MakeOneHot(partIdx, GType.TotalPartCount());

                    if (producingHugeBlob) {
                        SavedHugeBlobs.push_back(part.HugeBlob);
                        if (!part.IsMetadataPart && part.NeedHugeSlot()) {
                            part.HugePartSize = TDiskBlob::CalculateBlobSize(GType, fullId, partMask, BlobHeaderMode);
                            SlotsToAllocate.push_back(part.HugePartSize);
                        }
                    } else {
                        if (part.InMemData) { // prefer in-memory data if we have options
                            merger.Add(TDiskBlob(part.InMemData, partMask, GType, fullId));
                        } else if (!part.SmallBlobPart.Empty()) {
                            CollectTask.Reads.emplace_back(part.SmallBlobPart, partIdx, false);
                        } else if (!part.HugeBlob.Empty()) {
                            ui32 offset = 0;
                            TDiskBlob::DeriveBlobHeaderMode(partSize, part.HugeBlob.Size, &offset);
                            const TDiskPart location(part.HugeBlob.ChunkIdx, part.HugeBlob.Offset + offset,
                                part.HugeBlob.Size - offset);
                            CollectTask.Reads.emplace_back(location, partIdx, true);
                        } else { // add metadata part to merger
                            merger.AddPart(TRope(), GType, TLogoBlobID(fullId, partIdx + 1));
                        }
                        if (!part.HugeBlob.Empty()) {
                            // the part is written inline, whichever copy it is read from, so its huge slot goes
                            // after compaction
                            DeletedHugeBlobs.push_back(part.HugeBlob);
                        }
                    }
                }

                Y_DEBUG_ABORT_UNLESS(!producingHugeBlob || merger.Empty());
                CollectTask.BlobMerger = merger;

                Y_DEBUG_ABORT_UNLESS(SavedHugeBlobs.size() == (producingHugeBlob ? PartsMask.CountBits() : 0));
            }

            Finished = true;
        }

        TBlobType::EType GetType() const {
            Y_DEBUG_ABORT_UNLESS(Finished);
            switch (SavedHugeBlobs.size()) {
                case 0:  return TBlobType::DiskBlob;
                case 1:  return TBlobType::HugeBlob;
                default: return TBlobType::ManyHugeBlobs;
            }
        }

        ui32 GetInplacedBlobSize(const TLogoBlobID& fullId) const {
            return Empty() || !SavedHugeBlobs.empty() ? 0 : TDiskBlob::CalculateBlobSize(GType, fullId, PartsMask, BlobHeaderMode);
        }

        void FinishFromBlob() {
            Y_DEBUG_ABORT_UNLESS(!Finished);
            Finished = true;
        }

        void AddHugeBlob(const TDiskPart *begin, const TDiskPart *end, NMatrix::TVectorType parts, ui64 circaLsn) {
            Y_DEBUG_ABORT_UNLESS(parts.CountBits() == end - begin);
            const TDiskPart *location = begin;
            for (ui8 partIdx : parts) {
                Y_DEBUG_ABORT_UNLESS(partIdx < Parts.size());
                auto& part = Parts[partIdx];
                if (location->ChunkIdx) { // consider only data parts
                    if (part.HugeBlob.Empty() || part.HugeBlobCircaLsn < circaLsn) {
                        if (!part.HugeBlob.Empty()) {
                            DeletedHugeBlobs.push_back(part.HugeBlob);
                        }
                        part.HugeBlob = *location;
                        part.HugeBlobCircaLsn = circaLsn;
                    } else {
                        DeletedHugeBlobs.push_back(*location);
                    }
                }
                ++location;
            }
            Y_DEBUG_ABORT_UNLESS(location == end);
            PartsMask |= parts;
        }

        template<typename T>
        T& CheckFinished(T& value) const {
            Y_DEBUG_ABORT_UNLESS(Finished);
            return value;
        }

        const NMatrix::TVectorType GetParts() const { return CheckFinished(PartsMask); }
        const std::vector<TDiskPart>& GetSavedHugeBlobs() const { return CheckFinished(SavedHugeBlobs); }
        const std::vector<TDiskPart>& GetDeletedHugeBlobs() const { return CheckFinished(DeletedHugeBlobs); }
        const TCollectTask& GetCollectTask() const { return CheckFinished(CollectTask); }
        const auto& GetHugeBlobWrites() const { return CheckFinished(HugeBlobWrites); }
        const auto& GetHugeBlobMoves() const { return CheckFinished(HugeBlobMoves); }

        bool Ready() const {
            Y_DEBUG_ABORT_UNLESS(Finished);
            return CollectTask.Reads.empty()
                && HugeBlobWrites.empty()
                && HugeBlobMoves.empty();
        }

        TRope CreateDiskBlob(TRopeArena& arena) {
            Y_DEBUG_ABORT_UNLESS(Finished);
            Y_DEBUG_ABORT_UNLESS(!CollectTask.BlobMerger.Empty());
            return CollectTask.BlobMerger.CreateDiskBlob(arena, BlobHeaderMode);
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Huge slots operation

        std::vector<ui32>& GetSlotsToAllocate() {
            Y_DEBUG_ABORT_UNLESS(Finished);
            return SlotsToAllocate;
        }

        void ApplyAllocatedSlots(std::vector<TDiskPart>& allocatedSlots) {
            size_t savedIndex = 0;
            size_t index = 0;
            for (ui8 partIdx : PartsMask) {
                if (const TPart& part = Parts[partIdx]; !part.HugeBlob.Empty()) {
                    Y_DEBUG_ABORT_UNLESS(part.HugeBlob == SavedHugeBlobs[savedIndex]);
                    ++savedIndex;
                } else if (!part.IsMetadataPart && part.NeedHugeSlot()) {
                    TDiskPart& location = SavedHugeBlobs[savedIndex++] = allocatedSlots[index++];
                    Y_ABORT_UNLESS(part.HugePartSize <= location.Size);
                    location.Size = part.HugePartSize;
                    if (part.InMemData) {
                        HugeBlobWrites.push_back({
                            .PartIdx = partIdx,
                            .From = part.InMemData,
                            .To = location,
                        });
                    } else if (!part.SmallBlobPart.Empty()) {
                        HugeBlobMoves.push_back({
                            .PartIdx = partIdx,
                            .From = part.SmallBlobPart,
                            .To = location,
                        });
                    } else {
                        Y_ABORT("impossible case");
                    }
                }
            }
            Y_DEBUG_ABORT_UNLESS(savedIndex == SavedHugeBlobs.size());
            Y_DEBUG_ABORT_UNLESS(index == allocatedSlots.size());
        }

        // Called before any slot is allocated for the record.
        void FilterLocalParts(NMatrix::TVectorType remainingLocalParts) {
            Y_DEBUG_ABORT_UNLESS(Finished);
            Y_DEBUG_ABORT_UNLESS(HugeBlobWrites.empty() && HugeBlobMoves.empty());
            const NMatrix::TVectorType partsToRemove = PartsMask & ~remainingLocalParts;
            if (!SavedHugeBlobs.empty()) { // a huge output
                // nothing is allocated yet, so rebuild the saved locations and the slots to allocate from the remaining
                // parts, as Finish() built them, and release the huge slots of the removed ones
                SavedHugeBlobs.clear();
                SlotsToAllocate.clear();
                for (ui8 partIdx : PartsMask) {
                    const TPart& part = Parts[partIdx];
                    if (partsToRemove.Get(partIdx)) {
                        if (!part.HugeBlob.Empty()) {
                            DeletedHugeBlobs.push_back(part.HugeBlob);
                        }
                        continue;
                    }
                    SavedHugeBlobs.push_back(part.HugeBlob);
                    if (!part.IsMetadataPart && part.NeedHugeSlot()) {
                        SlotsToAllocate.push_back(part.HugePartSize);
                    }
                }
            } else {
                // the record is written inline, so Finish() has released the parts' huge slots already; what is left of
                // a part is a pending read, or its data in the merger (in-memory data, or a metadata part)
                TDiskBlobMerger& merger = CollectTask.BlobMerger;
                for (ui8 partIdx : partsToRemove) {
                    if (!merger.Empty() && merger.GetDiskBlob().GetParts().Get(partIdx)) {
                        merger.ClearPart(partIdx);
                    }
                }
            }
            for (ui8 partIdx : partsToRemove) {
                Parts[partIdx] = {};
            }

            auto pred = [&](const std::tuple<TDiskPart, ui8, bool>& x) { return partsToRemove.Get(std::get<1>(x)); };
            CollectTask.Reads.erase(std::remove_if(CollectTask.Reads.begin(), CollectTask.Reads.end(), pred),
                CollectTask.Reads.end());

            PartsMask &= remainingLocalParts;
        }

        void CheckExternalData(const TMemRecLogoBlob& memRec, const TDiskPart *outbound, ui64 lsn) {
            // Only a level compaction can rely on another SST surviving the job. A Fresh flush
            // can run concurrently with a level compaction replacing that SST.
            const bool inplaced = memRec.GetType() == TBlobType::DiskBlob;
            if (memRec.GetType() == TBlobType::MemBlob || (inplaced && (!HasSstHugeBlobs || !memRec.DataSize()))) {
                return;
            }

            TDiskDataExtractor extr;
            memRec.GetDiskData(&extr, outbound);

            const NMatrix::TVectorType parts = memRec.GetLocalParts(GType);
            Y_DEBUG_ABORT_UNLESS((inplaced ? 1 : parts.CountBits()) == extr.End - extr.Begin);

            const TDiskPart *location = extr.Begin;
            for (ui8 partIdx : parts) {
                Y_DEBUG_ABORT_UNLESS(partIdx < Parts.size());
                const TDiskPart& extPart = inplaced ? extr.SwearOne() : *location++;
                if (!PartsMask.Get(partIdx)) {
                    continue; // we don't have such part in current slice
                } else if (extPart.Empty()) {
                    continue; // metadata part
                }
                TPart& part = Parts[partIdx];
                // The whole-index pass includes our inputs. If one supplies this part inline,
                // Finish must keep a copy in the output.
                if (inplaced && !part.SmallBlobPart.Empty()) {
                    continue;
                }
                if (!part.HugeBlob.Empty() && part.HugeBlobCircaLsn < lsn) {
                    DeletedHugeBlobs.push_back(part.HugeBlob);
                    part = {};
                    PartsMask.Clear(partIdx);
                }
            }
            Y_DEBUG_ABORT_UNLESS(inplaced || location == extr.End);
        }

    };

} // NKikimr
