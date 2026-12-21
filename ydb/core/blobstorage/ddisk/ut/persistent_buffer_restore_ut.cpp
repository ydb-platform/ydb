#include <ydb/core/blobstorage/ddisk/persistent_buffer_restore.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/join.h>

#include <algorithm>

namespace NKikimr::NDDisk {

namespace {

    constexpr ui32 ChunkIdx = 7;

    struct TLabeledCandidate {
        TString Label;
        TPersistentBufferRestoreCandidate Candidate;
    };

    TLabeledCandidate Candidate(TString label, ui64 lsn, ui64 sequence, ui32 headerSector,
            std::vector<ui32> dataSectors, bool valid, ui32 generation = 1)
    {
        TPersistentBufferRestoreCandidate candidate{
            .Id = {.TabletId = 1, .Generation = generation, .Lsn = lsn},
            .Sequence = sequence,
            .Valid = valid,
        };
        candidate.Record.Sectors.push_back({.ChunkIdx = ChunkIdx, .SectorIdx = headerSector});
        for (ui32 sector : dataSectors) {
            candidate.Record.Sectors.push_back({.ChunkIdx = ChunkIdx, .SectorIdx = sector});
        }
        return {std::move(label), std::move(candidate)};
    }

    std::vector<TString> Select(const std::vector<TLabeledCandidate>& labeled, const std::vector<size_t>& order) {
        TPersistentBufferRestoreCandidates candidates;
        for (size_t i : order) {
            candidates.push_back(labeled[i].Candidate);
        }
        const auto keep = SelectRestoredPersistentBufferRecords(candidates);
        UNIT_ASSERT_VALUES_EQUAL(keep.size(), candidates.size());
        std::vector<TString> labels;
        for (size_t i = 0; i < keep.size(); ++i) {
            if (keep[i]) {
                labels.push_back(labeled[order[i]].Label);
            }
        }
        std::sort(labels.begin(), labels.end());
        return labels;
    }

    ui32 HeaderSector(const TLabeledCandidate& labeled) {
        return labeled.Candidate.Record.Sectors[0].SectorIdx;
    }

    // Restore reads chunks in any order, so the choice must not depend on the scan order. The records of
    // one header are always read together.
    void CheckEveryScanOrder(const std::vector<TLabeledCandidate>& labeled, std::vector<TString> expected) {
        std::sort(expected.begin(), expected.end());
        std::vector<std::vector<size_t>> headers;
        for (size_t i = 0; i < labeled.size(); ++i) {
            if (!i || HeaderSector(labeled[i]) != HeaderSector(labeled[i - 1])) {
                headers.emplace_back();
            }
            headers.back().push_back(i);
        }
        do {
            std::vector<size_t> order;
            for (const auto& records : headers) {
                order.insert(order.end(), records.begin(), records.end());
            }
            const auto kept = Select(labeled, order);
            UNIT_ASSERT_VALUES_EQUAL_C(JoinSeq(" ", kept), JoinSeq(" ", expected), "scan order " << JoinSeq(" ", [&] {
                std::vector<TString> names;
                for (size_t i : order) {
                    names.push_back(labeled[i].Label);
                }
                return names;
            }()));
        } while (std::next_permutation(headers.begin(), headers.end()));
    }

} // anonymous

Y_UNIT_TEST_SUITE(TPersistentBufferRestoreTest) {
    // The header of a torn attempt must not hide the acknowledged retry.
    Y_UNIT_TEST(TornAttemptDoesNotHideRetry) {
        CheckEveryScanOrder({
            Candidate("torn", 1, 1, 10, {11}, false),
            Candidate("retry", 1, 2, 20, {21}, true),
        }, {"retry"});
    }

    // A failed attempt whose data reached the disk must not resurrect an erased retry.
    Y_UNIT_TEST(CompleteFailedAttemptDoesNotResurrectErasedRetry) {
        CheckEveryScanOrder({
            Candidate("failed", 1, 1, 10, {11}, true),
            Candidate("erased-retry", 1, 2, 20, {21}, false),
        }, {});
    }

    // A newer record reused a data sector of a failed attempt with identical bytes.
    Y_UNIT_TEST(ReusedDataSectorBelongsToNewerRecord) {
        CheckEveryScanOrder({
            Candidate("failed", 1, 1, 10, {11}, true),
            Candidate("reuser", 2, 2, 12, {11}, true),
            Candidate("retry", 1, 3, 20, {21}, true),
        }, {"reuser", "retry"});
    }

    // The same without a retry: the failed attempt stays dead.
    Y_UNIT_TEST(NeverRetriedAttemptLosesReusedSector) {
        CheckEveryScanOrder({
            Candidate("failed", 1, 1, 10, {11}, true),
            Candidate("reuser", 2, 2, 12, {11}, true),
        }, {"reuser"});
    }

    // A record erased from a shared batch header and written again.
    Y_UNIT_TEST(RewriteOfErasedBatchRecord) {
        CheckEveryScanOrder({
            Candidate("erased", 1, 1, 10, {11}, false),
            Candidate("sibling", 2, 1, 10, {12}, true),
            Candidate("rewrite", 1, 2, 20, {21}, true),
        }, {"rewrite", "sibling"});
    }

    // A record erased from a shared batch header validates again because a newer record wrote
    // identical bytes into its freed data sector.
    Y_UNIT_TEST(ErasedBatchRecordLosesReusedSector) {
        CheckEveryScanOrder({
            Candidate("live", 1, 1, 10, {11}, true),
            Candidate("erased", 2, 1, 10, {12}, false),
            Candidate("revalidated", 3, 1, 10, {13}, true),
            Candidate("reuser", 4, 2, 12, {13}, true),
        }, {"live", "reuser"});
    }

    // The same after the newer record was erased too: the old record stays dead.
    Y_UNIT_TEST(ErasedBatchRecordStaysDeadAfterReuserErase) {
        CheckEveryScanOrder({
            Candidate("live", 1, 1, 10, {11}, true),
            Candidate("revalidated", 3, 1, 10, {13}, true),
            Candidate("erased-reuser", 4, 2, 12, {13}, false),
        }, {"live"});
    }

    // A newer torn write took the header sector of an older record as a data sector, so the older
    // record was freed before that allocation.
    Y_UNIT_TEST(ReusedHeaderSectorSupersedesOlderRecord) {
        CheckEveryScanOrder({
            Candidate("freed", 1, 1, 10, {11}, true),
            Candidate("torn", 2, 2, 20, {10}, false),
        }, {});
    }

    // The newer batch left the older header in sector 10. Sector 11 could still contain the
    // older write's bytes even though they pass the checksum of the newer batch's second record.
    Y_UNIT_TEST(TornBatchDoesNotRestoreSiblingFromOlderWrite) {
        CheckEveryScanOrder({
            Candidate("older", 1, 1, 10, {11}, true),
            Candidate("torn", 2, 2, 20, {10}, false),
            Candidate("overlap", 3, 2, 20, {11}, true),
            Candidate("independent", 4, 2, 20, {21}, true),
        }, {"independent"});
    }

    Y_UNIT_TEST(BatchSiblingsAreKept) {
        CheckEveryScanOrder({
            Candidate("first", 1, 3, 10, {11, 12}, true),
            Candidate("second", 2, 3, 10, {13}, true),
        }, {"first", "second"});
    }

    // A client can reuse a sector with a smaller LSN. Only the header sequence orders writes.
    Y_UNIT_TEST(NewerWriteWinsWithSmallerClientLsn) {
        CheckEveryScanOrder({
            Candidate("old", 9, 1, 10, {11}, true),
            Candidate("reuser", 1, 2, 20, {21, 11}, true),
        }, {"reuser"});
    }

    Y_UNIT_TEST(NewestIntactCopyWinsByRecordId) {
        CheckEveryScanOrder({
            Candidate("old", 1, 1, 10, {11}, true),
            Candidate("rewrite", 1, 2, 20, {21}, true),
        }, {"rewrite"});
    }

    Y_UNIT_TEST(SameLsnInDifferentNamespacesIsIndependent) {
        auto otherTablet = Candidate("tablet", 1, 2, 20, {21}, true);
        otherTablet.Candidate.Id.TabletId = 2;
        auto otherGroup = Candidate("group", 1, 3, 30, {31}, true);
        otherGroup.Candidate.Id.DirectBlockGroupIndex = 1;
        CheckEveryScanOrder({
            Candidate("original", 1, 1, 10, {11}, true),
            otherTablet,
            otherGroup,
            Candidate("generation", 1, 4, 40, {41}, true, 2),
        }, {"original", "tablet", "group", "generation"});
    }

    // Even a superseded write proves that both its key and its sectors were free.
    Y_UNIT_TEST(SupersededWriteStillSuppressesOlderKeyAndSectors) {
        CheckEveryScanOrder({
            Candidate("old-key", 1, 1, 10, {11}, true),
            Candidate("old-sector", 2, 2, 20, {21}, true),
            Candidate("superseded", 1, 3, 30, {31, 21}, true),
            Candidate("newest", 3, 4, 40, {31}, true),
        }, {"newest"});
    }
}

} // NKikimr::NDDisk
