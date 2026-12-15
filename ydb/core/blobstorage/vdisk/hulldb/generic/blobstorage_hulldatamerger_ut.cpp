#include "blobstorage_hulldatamerger.h"
#include <ydb/core/blobstorage/vdisk/ingress/blobstorage_ingress.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {

    // Overlapping inputs of a compaction may hold parts of one blob both inline and in huge slots: after the huge blob
    // size changes, a planned compaction (which never targets huge slots), and so on. Every huge slot the output does
    // not refer to has to be released, and only once.
    Y_UNIT_TEST_SUITE(TDataMergerHugeSlots) {

        const TBlobStorageGroupType GType(TBlobStorageGroupType::Erasure4Plus2Block);
        const EBlobHeaderMode HeaderMode = EBlobHeaderMode::OLD_HEADER;
        const TLogoBlobID FullId(1, 1, 1, 0, 32 << 10, 0);

        NMatrix::TVectorType Parts(std::initializer_list<ui8> parts) {
            NMatrix::TVectorType res(0, GType.TotalPartCount());
            for (ui8 partIdx : parts) {
                res.Set(partIdx);
            }
            return res;
        }

        ui32 BlobSize(NMatrix::TVectorType parts) {
            return TDiskBlob::CalculateBlobSize(GType, FullId, parts, HeaderMode);
        }

        TMemRecLogoBlob MemRec(NMatrix::TVectorType parts) {
            return TMemRecLogoBlob(TIngress().ReplaceLocal(GType, parts));
        }

        TMemRecLogoBlob InlineRecord(NMatrix::TVectorType parts) {
            TMemRecLogoBlob memRec = MemRec(parts);
            memRec.SetDiskBlob(TDiskPart(10, 0, BlobSize(parts)));
            return memRec;
        }

        void AddInline(TDataMerger& merger, NMatrix::TVectorType parts, ui64 circaLsn) {
            merger.Add(InlineRecord(parts), static_cast<const TDiskPart*>(nullptr), circaLsn, FullId);
        }

        // A record of one part in a huge slot.
        TDiskPart AddHuge(TDataMerger& merger, ui8 partIdx, ui32 chunkIdx, ui64 circaLsn) {
            const NMatrix::TVectorType parts = Parts({partIdx});
            const TDiskPart slot(chunkIdx, 0, BlobSize(parts));
            TMemRecLogoBlob memRec = MemRec(parts);
            memRec.SetHugeBlob(slot);
            merger.Add(memRec, static_cast<const TDiskPart*>(nullptr), circaLsn, FullId);
            return slot;
        }

        std::vector<ui8> ReadParts(const TDataMerger& merger) {
            std::vector<ui8> res;
            for (const auto& [location, partIdx, isHugeBlob] : merger.GetCollectTask().Reads) {
                res.push_back(partIdx);
            }
            return res;
        }

        Y_UNIT_TEST(NewerExternalInlineRecordReleasesOnlyMatchingHugeParts) {
            TDataMerger merger(GType, HeaderMode);
            const TDiskPart huge0 = AddHuge(merger, 0, 20, 1);
            const TDiskPart huge1 = AddHuge(merger, 1, 21, 1);
            const TDiskPart huge2 = AddHuge(merger, 2, 22, 1);
            merger.CheckExternalData(InlineRecord(Parts({0, 2})), nullptr, 2);
            merger.Finish(false, FullId, true);

            UNIT_ASSERT_EQUAL(merger.GetParts(), Parts({1}));
            UNIT_ASSERT_EQUAL(merger.GetSavedHugeBlobs(), std::vector<TDiskPart>{huge1});
            UNIT_ASSERT_EQUAL(merger.GetDeletedHugeBlobs(), (std::vector<TDiskPart>{huge0, huge2}));
        }

        Y_UNIT_TEST(ExternalInlineReplacementMustBeNewerAndOnDisk) {
            TDataMerger merger(GType, HeaderMode);
            const TDiskPart huge = AddHuge(merger, 0, 20, 2);
            const auto parts = Parts({0});
            merger.CheckExternalData(InlineRecord(parts), nullptr, 1);
            merger.CheckExternalData(InlineRecord(parts), nullptr, 2);
            merger.CheckExternalData(MemRec(parts), nullptr, 3);
            TMemRecLogoBlob fresh = MemRec(parts);
            fresh.SetMemBlob(0, BlobSize(parts));
            merger.CheckExternalData(fresh, nullptr, 4);
            merger.Finish(false, FullId, true);

            UNIT_ASSERT_EQUAL(merger.GetSavedHugeBlobs(), std::vector<TDiskPart>{huge});
            UNIT_ASSERT(merger.GetDeletedHugeBlobs().empty());
        }

        Y_UNIT_TEST(FreshFlushKeepsHugeSlotDuringLevelCompaction) {
            TDataMerger merger(GType, HeaderMode);
            const auto parts = Parts({0});
            TMemRecLogoBlob fresh = MemRec(parts);
            const TDiskPart slot(20, 0, BlobSize(parts));
            fresh.SetHugeBlob(slot);
            merger.Add(fresh, static_cast<const TRope*>(nullptr), 1, FullId);
            merger.CheckExternalData(InlineRecord(parts), nullptr, 2);
            merger.Finish(false, FullId, true);

            UNIT_ASSERT_EQUAL(merger.GetSavedHugeBlobs(), std::vector<TDiskPart>{slot});
            UNIT_ASSERT(merger.GetDeletedHugeBlobs().empty());
        }

        // The whole-index pass sees the inline input too. Its SST will disappear with the huge one.
        Y_UNIT_TEST(InlineInputCannotSupersedeItself) {
            TDataMerger merger(GType, HeaderMode);
            const TDiskPart huge = AddHuge(merger, 0, 20, 1);
            AddInline(merger, Parts({0}), 2);
            merger.CheckExternalData(InlineRecord(Parts({0})), nullptr, 2);
            merger.Finish(false, FullId, true);

            UNIT_ASSERT_EQUAL(merger.GetParts(), Parts({0}));
            UNIT_ASSERT_EQUAL(ReadParts(merger), std::vector<ui8>{0});
            UNIT_ASSERT_EQUAL(merger.GetDeletedHugeBlobs(), std::vector<TDiskPart>{huge});
        }

        // The output takes the inline copy of part 0; nothing refers to its huge copy any more.
        Y_UNIT_TEST(InlineOutputReleasesHugeCopyOfSamePart) {
            TDataMerger merger(GType, HeaderMode);
            AddInline(merger, Parts({0}), 1);
            const TDiskPart hugeCopy = AddHuge(merger, 0, 20, 2);
            merger.Finish(false, FullId, true);

            UNIT_ASSERT_EQUAL(merger.GetType(), TBlobType::DiskBlob);
            UNIT_ASSERT(merger.GetSavedHugeBlobs().empty());
            UNIT_ASSERT_EQUAL(merger.GetDeletedHugeBlobs(), std::vector<TDiskPart>{hugeCopy});
            const auto& reads = merger.GetCollectTask().Reads;
            UNIT_ASSERT_VALUES_EQUAL(reads.size(), 1u);
            const auto& [location, partIdx, isHugeBlob] = reads.front();
            UNIT_ASSERT_VALUES_EQUAL(ui32(partIdx), 0u);
            UNIT_ASSERT(!isHugeBlob);
            UNIT_ASSERT_VALUES_EQUAL(location.ChunkIdx, 10u);
        }

        // The output keeps the huge copy of part 0; the inline one goes with its SST.
        Y_UNIT_TEST(HugeOutputKeepsHugeCopyOfSamePart) {
            TDataMerger merger(GType, HeaderMode);
            AddInline(merger, Parts({0}), 1);
            const TDiskPart hugeCopy = AddHuge(merger, 0, 20, 2);
            merger.Finish(true, FullId, true);

            UNIT_ASSERT_EQUAL(merger.GetSavedHugeBlobs(), std::vector<TDiskPart>{hugeCopy});
            UNIT_ASSERT(merger.GetDeletedHugeBlobs().empty());
            UNIT_ASSERT(merger.GetSlotsToAllocate().empty());
            UNIT_ASSERT(ReadParts(merger).empty());
        }

        // Part 1 is read from its huge slot into the inline output; then handoff deletion drops part 1.
        Y_UNIT_TEST(HandoffDeletionOfInlinedHugePart) {
            TDataMerger merger(GType, HeaderMode);
            AddInline(merger, Parts({0}), 1);
            const TDiskPart huge1 = AddHuge(merger, 1, 20, 2);
            merger.Finish(false, FullId, true);
            UNIT_ASSERT_EQUAL(merger.GetDeletedHugeBlobs(), std::vector<TDiskPart>{huge1});

            merger.FilterLocalParts(Parts({0}));

            UNIT_ASSERT_EQUAL(merger.GetParts(), Parts({0}));
            UNIT_ASSERT_EQUAL(merger.GetType(), TBlobType::DiskBlob);
            UNIT_ASSERT_VALUES_EQUAL(merger.GetInplacedBlobSize(FullId), BlobSize(Parts({0})));
            UNIT_ASSERT(merger.GetSavedHugeBlobs().empty());
            UNIT_ASSERT_EQUAL(merger.GetDeletedHugeBlobs(), std::vector<TDiskPart>{huge1});
            UNIT_ASSERT_EQUAL(ReadParts(merger), std::vector<ui8>{0});
        }

        // The output goes to huge slots: part 0 waits for a new slot, part 1 keeps its own. Handoff deletion drops
        // the part that waits for a slot.
        Y_UNIT_TEST(HandoffDeletionOfPartWaitingForSlot) {
            TDataMerger merger(GType, HeaderMode);
            AddInline(merger, Parts({0}), 1);
            const TDiskPart huge1 = AddHuge(merger, 1, 20, 2);
            merger.Finish(true, FullId, true);
            UNIT_ASSERT_VALUES_EQUAL(merger.GetSavedHugeBlobs().size(), 2u);
            UNIT_ASSERT_EQUAL(merger.GetSlotsToAllocate(), std::vector<ui32>{BlobSize(Parts({0}))});

            merger.FilterLocalParts(Parts({1}));

            UNIT_ASSERT_EQUAL(merger.GetParts(), Parts({1}));
            UNIT_ASSERT_EQUAL(merger.GetType(), TBlobType::HugeBlob);
            UNIT_ASSERT_EQUAL(merger.GetSavedHugeBlobs(), std::vector<TDiskPart>{huge1});
            UNIT_ASSERT(merger.GetSlotsToAllocate().empty());
            UNIT_ASSERT(merger.GetDeletedHugeBlobs().empty());
        }

        // As above, but handoff deletion drops the part that has a huge slot: the slot is released, and the part
        // that waits for a slot gets the only one allocated.
        Y_UNIT_TEST(HandoffDeletionOfHugePartNextToPartWaitingForSlot) {
            TDataMerger merger(GType, HeaderMode);
            AddInline(merger, Parts({0}), 1);
            const TDiskPart huge1 = AddHuge(merger, 1, 20, 2);
            merger.Finish(true, FullId, true);

            merger.FilterLocalParts(Parts({0}));

            UNIT_ASSERT_EQUAL(merger.GetParts(), Parts({0}));
            UNIT_ASSERT_EQUAL(merger.GetType(), TBlobType::HugeBlob);
            UNIT_ASSERT_EQUAL(merger.GetDeletedHugeBlobs(), std::vector<TDiskPart>{huge1});
            UNIT_ASSERT_EQUAL(merger.GetSlotsToAllocate(), std::vector<ui32>{BlobSize(Parts({0}))});

            std::vector<TDiskPart> allocated{TDiskPart(30, 0, BlobSize(Parts({0})))};
            merger.ApplyAllocatedSlots(allocated);
            UNIT_ASSERT_EQUAL(merger.GetSavedHugeBlobs(), allocated);
            UNIT_ASSERT_VALUES_EQUAL(merger.GetHugeBlobMoves().size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(ui32(merger.GetHugeBlobMoves().front().PartIdx), 0u);
        }
    }

} // NKikimr
