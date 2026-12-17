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
        const auto verdicts = SelectRestoredPersistentBufferRecords(candidates);
        UNIT_ASSERT_VALUES_EQUAL(verdicts.size(), candidates.size());
        std::vector<TString> labels;
        for (size_t i = 0; i < verdicts.size(); ++i) {
            if (verdicts[i] == EPersistentBufferRestoreVerdict::Keep) {
                labels.push_back(labeled[order[i]].Label);
            } else if (verdicts[i] == EPersistentBufferRestoreVerdict::Conflict) {
                labels.push_back("conflict:" + labeled[order[i]].Label);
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
    // It is reported only if it is read first: otherwise its key is already restored.
    Y_UNIT_TEST(DeadLegacyCopyDoesNotHideLiveLegacyCopy) {
        const std::vector<TLabeledCandidate> copies{
            Candidate("dead-copy", 1, 0, 10, {11}, true),
            Candidate("live-copy", 1, 0, 20, {21}, true),
            Candidate("reuser", 2, 5, 12, {11}, true),
        };
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(" ", Select(copies, {0, 1, 2})), "conflict:dead-copy live-copy reuser");
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(" ", Select(copies, {1, 0, 2})), "live-copy reuser");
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

    // Headers without a sequence: a batch record was erased, and a later record took its sectors, so that
    // the header of the later record sits in a data sector of the batch. That proves which header is older,
    // although both records are intact because they have identical bytes. Neither the reused data sector
    // nor the record that reused it has to be the first one.
    Y_UNIT_TEST(LegacyReuserOwnsSectorOfErasedBatchRecord) {
        CheckEveryScanOrder({
            Candidate("overwritten", 1, 0, 10, {11, 12}, false),
            Candidate("revalidated", 2, 0, 10, {13}, true),
            Candidate("sibling", 3, 0, 10, {14}, true),
            Candidate("reuser-sibling", 4, 0, 12, {15}, true),
            Candidate("reuser", 5, 0, 12, {13}, true),
        }, {"reuser", "reuser-sibling", "sibling"});
    }

    // The same when the erased record was written again: the rewrite is kept, not the old copy.
    Y_UNIT_TEST(LegacyRewriteWinsOverRevalidatedCopy) {
        CheckEveryScanOrder({
            Candidate("overwritten", 1, 0, 10, {11}, false),
            Candidate("revalidated", 2, 0, 10, {12}, true),
            Candidate("sibling", 3, 0, 10, {13}, true),
            Candidate("reuser", 4, 0, 11, {12}, true),
            Candidate("rewrite", 2, 0, 14, {15}, true),
        }, {"reuser", "rewrite", "sibling"});
    }

    // The same after a rollback: the older header has a sequence, and the newer one does not.
    Y_UNIT_TEST(LegacyReuserOwnsSectorOfErasedSequencedRecord) {
        CheckEveryScanOrder({
            Candidate("overwritten", 1, 5, 10, {11}, false),
            Candidate("revalidated", 2, 5, 10, {12}, true),
            Candidate("sibling", 3, 5, 10, {13}, true),
            Candidate("reuser", 4, 0, 11, {12}, true),
        }, {"reuser", "sibling"});
    }

    // Nothing orders two intact headers without a sequence that share a data sector. Only one of the
    // records may own it: the one with the greater LSN is more likely live, and the other is reported.
    Y_UNIT_TEST(UnorderedLegacyRecordsNeverShareDataSector) {
        CheckEveryScanOrder({
            Candidate("smaller-lsn", 1, 0, 10, {11}, true),
            Candidate("greater-lsn", 2, 0, 20, {21, 11}, true),
        }, {"conflict:smaller-lsn", "greater-lsn"});
        // LSNs of different generations are not comparable.
        CheckEveryScanOrder({
            Candidate("older-generation", 2, 0, 10, {11}, true, 1),
            Candidate("newer-generation", 1, 0, 20, {11}, true, 2),
        }, {"conflict:older-generation", "newer-generation"});
    }

    // After a rollback the header without a sequence may be the newer one. Nothing tells, so it is reported.
    Y_UNIT_TEST(LegacyRecordLosesDataSectorWithConflict) {
        CheckEveryScanOrder({
            Candidate("sequenced", 1, 5, 10, {11}, true),
            Candidate("legacy", 2, 0, 20, {11}, true),
        }, {"conflict:legacy", "sequenced"});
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
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(" ", Select(bothValid, {0, 1})), "first");
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(" ", Select(bothValid, {1, 0})), "second");
    }
}

} // NKikimr::NDDisk
