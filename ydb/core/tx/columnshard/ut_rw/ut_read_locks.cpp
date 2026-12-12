#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/transactions/locks/read_start.h>

#include <ydb/library/formats/arrow/arrow_helpers.h>

namespace NKikimr::NColumnShard {

Y_UNIT_TEST_SUITE(TReadLocks) {
    class TReadRanges {
        const TUnifiedPathId Path = TUnifiedPathId::BuildValid(TInternalPathId::FromRawValue(1), TSchemeShardLocalPathId::FromRawValue(1));
        const std::vector<NOlap::TNameTypeInfo> Pk = { { "key", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64) } };
        const std::vector<NArrow::NTest::TTestColumn> Columns = NArrow::NTest::TTestColumn::BuildFromPairs(Pk);
        const std::shared_ptr<arrow::Schema> Schema = NArrow::MakeArrowSchema(Columns);
        NOlap::NTxInteractions::TInteractionsContext Context;

    public:
        NOlap::NTxInteractions::TTxEventContainer Read(
            ui64 lockId, std::pair<ui64, ui64> range, bool includeFrom = true, bool includeTo = true) {
            NOlap::TRangesBuilder ranges(Pk, Schema);
            ranges.AddRange(NTxUT::MakeTestRange(range, includeFrom, includeTo, Columns));
            auto filter = std::make_shared<NOlap::TPKRangesFilter>(ranges.Finish().DetachResult());
            NOlap::NTxInteractions::TTxEventContainer read(lockId, std::make_shared<NOlap::NTxInteractions::TEvReadStart>(Path, Schema, filter));
            read.AddToInteraction(Context);
            return read;
        }

        void Remove(const NOlap::NTxInteractions::TTxEventContainer& read) {
            read.RemoveFromInteraction(Context);
        }

        void CheckWrite(ui64 key, const THashSet<ui64>& expectedLocks) const {
            const auto batch = NTxUT::MakeTestKey(key, Columns).ToBatch();
            const auto locks = Context.GetAffectedLockIds(Path.GetInternalPathId(), batch);
            UNIT_ASSERT_VALUES_EQUAL_C(locks, expectedLocks, "Written key " << key);
        }

        void CheckWriteBatch(std::initializer_list<ui64> keys, const THashSet<ui64>& expectedLocks) const {
            std::vector<std::shared_ptr<arrow::RecordBatch>> rows;
            for (ui64 key : keys) {
                rows.push_back(NTxUT::MakeTestKey(key, Columns).ToBatch());
            }
            const auto locks = Context.GetAffectedLockIds(Path.GetInternalPathId(), NArrow::CombineBatches(rows));
            UNIT_ASSERT_VALUES_EQUAL(locks, expectedLocks);
        }
    };

    Y_UNIT_TEST(ClosedRangeIncludesBothEnds) {
        TReadRanges ranges;
        ranges.Read(42, { 1, 5 });
        ranges.CheckWrite(0, {});
        ranges.CheckWrite(1, { 42 });
        ranges.CheckWrite(3, { 42 });
        ranges.CheckWrite(5, { 42 });
        ranges.CheckWrite(6, {});
    }

    Y_UNIT_TEST(OpenRangeExcludesBothEnds) {
        TReadRanges ranges;
        ranges.Read(42, { 1, 5 }, false, false);
        ranges.CheckWrite(1, {});
        ranges.CheckWrite(3, { 42 });
        ranges.CheckWrite(5, {});
    }

    Y_UNIT_TEST(PointReadLocksOnlyThatKey) {
        TReadRanges ranges;
        ranges.Read(42, { 5, 5 });
        ranges.CheckWrite(4, {});
        ranges.CheckWrite(5, { 42 });
        ranges.CheckWrite(6, {});
    }

    Y_UNIT_TEST(WriteAtRangeEndAlsoConflictsWithOverlappingReader) {
        TReadRanges ranges;
        ranges.Read(42, { 1, 5 });
        ranges.Read(43, { 3, 7 });
        ranges.CheckWrite(5, { 42, 43 });
        ranges.CheckWrite(6, { 43 });
    }

    Y_UNIT_TEST(SharedBoundaryConflictsOnlyWithReadersThatIncludeIt) {
        TReadRanges ranges;
        ranges.Read(42, { 1, 5 });
        ranges.Read(43, { 3, 7 });
        ranges.Read(44, { 5, 9 });
        ranges.Read(45, { 5, 5 });
        ranges.Read(46, { 5, 9 }, false, true);
        ranges.Read(47, { 1, 5 }, true, false);

        ranges.CheckWrite(4, { 42, 43, 47 });
        ranges.CheckWrite(5, { 42, 43, 44, 45 });
        ranges.CheckWrite(6, { 43, 44, 46 });
    }

    Y_UNIT_TEST(WriteBatchConflictsOnlyAtWrittenKeys) {
        TReadRanges ranges;
        ranges.Read(42, { 1, 3 });
        ranges.Read(43, { 2, 8 });
        ranges.Read(44, { 4, 6 });
        ranges.Read(45, { 7, 9 });

        ranges.CheckWriteBatch({ 3, 7 }, { 42, 43, 45 });
    }

    Y_UNIT_TEST(RemovingOneReaderPreservesOverlappingLocks) {
        TReadRanges ranges;
        ranges.Read(42, { 1, 7 });
        const auto reader = ranges.Read(43, { 3, 5 });
        ranges.Read(44, { 5, 9 });

        ranges.CheckWrite(5, { 42, 43, 44 });
        ranges.Remove(reader);
        ranges.CheckWrite(5, { 42, 44 });
        ranges.CheckWrite(3, { 42 });
    }
}

}   // namespace NKikimr::NColumnShard
