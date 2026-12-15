#include <ydb/core/blobstorage/ddisk/persistent_buffer_restore.h>

#include <library/cpp/testing/unittest/registar.h>

#include <algorithm>
#include <numeric>

namespace NKikimr::NDDisk {

namespace {

    constexpr ui32 ChunkIdx = 7;

    struct TLabeledCandidate {
        TString Label;
        TPersistentBufferRestoreCandidate Candidate;
    };

    TLabeledCandidate Candidate(TString label, ui64 lsn, ui64 sequence, ui32 headerSector,
            std::vector<ui32> dataSectors, bool valid)
    {
        TPersistentBufferRestoreCandidate candidate{
            .Id = {.TabletId = 1, .Generation = 1, .Lsn = lsn},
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
        std::vector<TPersistentBufferRestoreCandidate> candidates;
        for (size_t i : order) {
            candidates.push_back(labeled[i].Candidate);
        }
        const auto kept = SelectRestoredPersistentBufferRecords(candidates);
        UNIT_ASSERT_VALUES_EQUAL(kept.size(), candidates.size());
        std::vector<TString> labels;
        for (size_t i = 0; i < kept.size(); ++i) {
            if (kept[i]) {
                labels.push_back(labeled[order[i]].Label);
            }
        }
        std::sort(labels.begin(), labels.end());
        return labels;
    }

    TString Join(const std::vector<TString>& labels) {
        TStringBuilder result;
        for (const auto& label : labels) {
            result << label << ' ';
        }
        return result;
    }

    // Restore reads chunks in any order, so the choice must not depend on the scan order.
    void CheckEveryScanOrder(const std::vector<TLabeledCandidate>& labeled, std::vector<TString> expected) {
        std::sort(expected.begin(), expected.end());
        std::vector<size_t> order(labeled.size());
        std::iota(order.begin(), order.end(), 0);
        do {
            const auto kept = Select(labeled, order);
            UNIT_ASSERT_VALUES_EQUAL_C(Join(kept), Join(expected), "scan order " << Join([&] {
                std::vector<TString> names;
                for (size_t i : order) {
                    names.push_back(labeled[i].Label);
                }
                return names;
            }()));
        } while (std::next_permutation(order.begin(), order.end()));
    }

} // anonymous

Y_UNIT_TEST_SUITE(TPersistentBufferRestoreTest) {
    // S1: the header of a torn attempt must not hide the acknowledged retry.
    Y_UNIT_TEST(TornAttemptDoesNotHideRetry) {
        CheckEveryScanOrder({
            Candidate("torn", 1, 1, 10, {11}, false),
            Candidate("retry", 1, 2, 20, {21}, true),
        }, {"retry"});
    }

    // S2: a failed attempt whose data reached the disk must not resurrect an erased retry.
    Y_UNIT_TEST(CompleteFailedAttemptDoesNotResurrectErasedRetry) {
        CheckEveryScanOrder({
            Candidate("failed", 1, 1, 10, {11}, true),
            Candidate("erased-retry", 1, 2, 20, {21}, false),
        }, {});
    }

    // S3: a newer record reused a data sector of a failed attempt with identical bytes.
    Y_UNIT_TEST(ReusedDataSectorBelongsToNewerRecord) {
        CheckEveryScanOrder({
            Candidate("failed", 1, 1, 10, {11}, true),
            Candidate("reuser", 2, 2, 12, {11}, true),
            Candidate("retry", 1, 3, 20, {21}, true),
        }, {"reuser", "retry"});
    }

    // S5: the same without a retry: the failed attempt stays dead.
    Y_UNIT_TEST(NeverRetriedAttemptLosesReusedSector) {
        CheckEveryScanOrder({
            Candidate("failed", 1, 1, 10, {11}, true),
            Candidate("reuser", 2, 2, 12, {11}, true),
        }, {"reuser"});
    }

    // S4: a record erased from a shared batch header and written again.
    Y_UNIT_TEST(RewriteOfErasedBatchRecord) {
        CheckEveryScanOrder({
            Candidate("erased", 1, 1, 10, {11}, false),
            Candidate("sibling", 2, 1, 10, {12}, true),
            Candidate("rewrite", 1, 2, 20, {21}, true),
        }, {"rewrite", "sibling"});
    }

    // S6: a record erased from a shared batch header validates again because a newer record wrote
    // identical bytes into its freed data sector.
    Y_UNIT_TEST(ErasedBatchRecordLosesReusedSector) {
        CheckEveryScanOrder({
            Candidate("live", 1, 1, 10, {11}, true),
            Candidate("erased", 2, 1, 10, {12}, false),
            Candidate("revalidated", 3, 1, 10, {13}, true),
            Candidate("reuser", 4, 2, 12, {13}, true),
        }, {"live", "reuser"});
    }

    // S6 after the newer record was erased too: the old record stays dead.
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

    Y_UNIT_TEST(BatchSiblingsAreKept) {
        CheckEveryScanOrder({
            Candidate("first", 1, 3, 10, {11, 12}, true),
            Candidate("second", 2, 3, 10, {13}, true),
        }, {"first", "second"});
    }

    Y_UNIT_TEST(SequencedHeaderWinsOverLegacyHeader) {
        CheckEveryScanOrder({
            Candidate("legacy", 1, 0, 10, {11}, true),
            Candidate("sequenced", 1, 5, 20, {21}, true),
        }, {"sequenced"});
    }

    // A record written without a sequence after a rollback to an older binary reused the sectors of
    // erased records whose descriptors stay in a live batch header. Only intact newer records
    // supersede a legacy record.
    Y_UNIT_TEST(LegacyRecordKeepsSectorsOfErasedSequencedRecords) {
        CheckEveryScanOrder({
            Candidate("erased-first", 1, 5, 10, {11}, false),
            Candidate("erased-second", 2, 5, 10, {12}, false),
            Candidate("live", 3, 5, 10, {13}, true),
            Candidate("legacy", 4, 0, 11, {12}, true),
        }, {"legacy", "live"});
    }

    // The same key written again without a sequence after an erase of its sequenced record.
    Y_UNIT_TEST(LegacyRewriteSurvivesErasedSequencedRecord) {
        CheckEveryScanOrder({
            Candidate("erased", 1, 5, 10, {11}, false),
            Candidate("legacy-rewrite", 1, 0, 20, {21}, true),
        }, {"legacy-rewrite"});
    }

    // Two intact legacy copies of a key: one was dropped by an earlier restore, and a newer record wrote
    // identical bytes into its freed data sector. The dead copy must not hide the live one.
    Y_UNIT_TEST(DeadLegacyCopyDoesNotHideLiveLegacyCopy) {
        CheckEveryScanOrder({
            Candidate("dead-copy", 1, 0, 10, {11}, true),
            Candidate("live-copy", 1, 0, 20, {21}, true),
            Candidate("reuser", 2, 5, 12, {11}, true),
        }, {"live-copy", "reuser"});
    }

    // An intact but superseded sequenced copy is dead and does not hide a legacy record: neither by key...
    Y_UNIT_TEST(SupersededSequencedCopyDoesNotHideLegacyKey) {
        CheckEveryScanOrder({
            Candidate("failed", 1, 3, 10, {11}, true),
            Candidate("erased-retry", 1, 5, 20, {21}, false),
            Candidate("legacy", 1, 0, 30, {31}, true),
        }, {"legacy"});
    }

    // ...nor by a shared sector.
    Y_UNIT_TEST(SupersededSequencedCopyDoesNotHideLegacySector) {
        CheckEveryScanOrder({
            Candidate("failed", 1, 3, 10, {11}, true),
            Candidate("erased-retry", 1, 5, 20, {21}, false),
            Candidate("legacy", 2, 0, 30, {11}, true),
        }, {"legacy"});
    }

    // Headers written before the sequence existed keep the first valid candidate for a key.
    Y_UNIT_TEST(LegacyHeadersKeepFirstValidCandidate) {
        CheckEveryScanOrder({
            Candidate("torn", 1, 0, 10, {11}, false),
            Candidate("retry", 1, 0, 20, {21}, true),
        }, {"retry"});

        const std::vector<TLabeledCandidate> bothValid{
            Candidate("first", 1, 0, 10, {11}, true),
            Candidate("second", 1, 0, 20, {21}, true),
        };
        UNIT_ASSERT_VALUES_EQUAL(Join(Select(bothValid, {0, 1})), "first ");
        UNIT_ASSERT_VALUES_EQUAL(Join(Select(bothValid, {1, 0})), "second ");
    }
}

} // NKikimr::NDDisk
