#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/scheme/scheme_tabledefs.h>
#include <ydb/core/tx/columnshard/engines/predicate/filter.h>
#include <ydb/core/tx/columnshard/engines/storage/granule/loaded_key_ranges.h>
#include <ydb/core/tx/columnshard/transactions/locks/read_start.h>

#include <ydb/library/formats/arrow/arrow_helpers.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/random/fast.h>

namespace NKikimr {

namespace {

using TKey = std::pair<ui64, TString>;

std::vector<NOlap::TNameTypeInfo> MakePk() {
    return {
        { "id", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64) },
        { "name", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8) },
    };
}

std::shared_ptr<arrow::Schema> MakePkSchema() {
    return NArrow::MakeArrowSchema(MakePk()).ValueOrDie();
}

std::shared_ptr<arrow::RecordBatch> MakeKeys(const std::vector<TKey>& keys) {
    const auto schema = MakePkSchema();
    auto builders = NArrow::MakeBuilders(schema);
    for (auto&& [id, name] : keys) {
        UNIT_ASSERT(static_cast<arrow::UInt64Builder&>(*builders[0]).Append(id).ok());
        UNIT_ASSERT(static_cast<arrow::StringBuilder&>(*builders[1]).Append(name.data(), name.size()).ok());
    }
    return arrow::RecordBatch::Make(schema, keys.size(), NArrow::Finish(std::move(builders)));
}

std::shared_ptr<arrow::RecordBatch> MakeIdPrefix(const ui64 id) {
    auto schema = std::make_shared<arrow::Schema>(arrow::FieldVector{ MakePkSchema()->field(0) });
    auto builders = NArrow::MakeBuilders(schema);
    UNIT_ASSERT(static_cast<arrow::UInt64Builder&>(*builders[0]).Append(id).ok());
    return arrow::RecordBatch::Make(schema, 1, NArrow::Finish(std::move(builders)));
}

// The ranges filter the restore of a write built before points: one [key, key] range per key
std::shared_ptr<NOlap::TPKRangesFilter> MakeLegacyPoints(const std::vector<TKey>& keys) {
    NOlap::TRangesBuilder builder(MakePk(), MakePkSchema());
    for (auto&& [id, name] : keys) {
        const std::vector<TCell> cells = { TCell::Make<ui64>(id), TCell(name.data(), name.size()) };
        const TString buf = TSerializedCellVec::Serialize(cells);
        builder.AddRange(TSerializedTableRange(buf, buf, true, true));
    }
    auto result = builder.Finish();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
    return std::make_shared<NOlap::TPKRangesFilter>(result.DetachResult());
}

std::vector<TKey> MakeUniverse() {
    std::vector<TKey> result;
    for (ui64 id = 0; id < 40; ++id) {
        for (const TString name : { "a", "b", "c", "d", "e" }) {
            result.emplace_back(id, name);
        }
    }
    return result;
}

std::vector<TKey> TakeSorted(const std::vector<TKey>& universe, const double density, TReallyFastRng32& rng) {
    std::vector<TKey> result;
    for (auto&& key : universe) {
        if (rng.GenRandReal1() < density) {
            result.emplace_back(key);
        }
    }
    return result;
}

std::shared_ptr<NArrow::TGeneralContainer> MakeChunkedData(const std::shared_ptr<arrow::RecordBatch>& batch, TReallyFastRng32& rng) {
    std::vector<std::shared_ptr<arrow::RecordBatch>> chunks;
    i64 offset = 0;
    while (offset < batch->num_rows()) {
        const i64 length = std::min<i64>(1 + rng.Uniform(7), batch->num_rows() - offset);
        chunks.emplace_back(batch->Slice(offset, length));
        offset += length;
    }
    return std::make_shared<NArrow::TGeneralContainer>(arrow::Table::FromRecordBatches(batch->schema(), chunks).ValueOrDie());
}

void CheckSameFilter(const NOlap::TPKRangesFilter& legacy, const NOlap::TPKRangesFilter& points,
    const std::shared_ptr<NArrow::TGeneralContainer>& data, const TString& context) {
    const auto expected = legacy.BuildFilter(data);
    const auto actual = points.BuildFilter(data);
    UNIT_ASSERT_C(expected.IsSuccess(), expected.GetErrorMessage());
    UNIT_ASSERT_C(actual.IsSuccess(), actual.GetErrorMessage());
    UNIT_ASSERT_VALUES_EQUAL_C(expected->GetRecordsCountVerified(), actual->GetRecordsCountVerified(), context);
    UNIT_ASSERT_C(expected->BuildSimpleFilter() == actual->BuildSimpleFilter(), context);
}

void CheckSameInteractions(const std::shared_ptr<NOlap::TPKRangesFilter>& legacy, const std::shared_ptr<NOlap::TPKRangesFilter>& points,
    const std::vector<TKey>& universe) {
    using namespace NOlap::NTxInteractions;
    const auto path = NColumnShard::TUnifiedPathId::BuildValid(
        NColumnShard::TInternalPathId::FromRawValue(1), NColumnShard::TSchemeShardLocalPathId::FromRawValue(1));
    TInteractionsContext legacyContext;
    TInteractionsContext pointsContext;
    TTxEventContainer legacyRead(42, std::make_shared<TEvReadStart>(path, MakePkSchema(), legacy));
    TTxEventContainer pointsRead(42, std::make_shared<TEvReadStart>(path, MakePkSchema(), points));
    legacyRead.AddToInteraction(legacyContext);
    pointsRead.AddToInteraction(pointsContext);
    UNIT_ASSERT_VALUES_EQUAL(legacyContext.DebugJson().GetStringRobust(), pointsContext.DebugJson().GetStringRobust());
    for (auto&& key : universe) {
        const auto batch = MakeKeys({ key });
        UNIT_ASSERT_VALUES_EQUAL(legacyContext.GetAffectedLockIds(path.GetInternalPathId(), batch),
            pointsContext.GetAffectedLockIds(path.GetInternalPathId(), batch));
    }
    legacyRead.RemoveFromInteraction(legacyContext);
    pointsRead.RemoveFromInteraction(pointsContext);
    UNIT_ASSERT(!legacyContext.HasReadIntervals(path.GetInternalPathId()));
    UNIT_ASSERT(!pointsContext.HasReadIntervals(path.GetInternalPathId()));
}

void CheckEquivalence(const double pointsDensity, const double dataDensity, const ui32 seed) {
    TReallyFastRng32 rng(seed);
    const auto universe = MakeUniverse();
    auto keys = TakeSorted(universe, pointsDensity, rng);
    if (keys.empty()) {
        keys.emplace_back(universe[rng.Uniform(universe.size())]);
    }
    const auto legacy = MakeLegacyPoints(keys);
    const auto points = NOlap::TPKRangesFilter::BuildFromRecordBatchLines(MakeKeys(keys));
    UNIT_ASSERT(points->HasPoints());
    UNIT_ASSERT(!legacy->HasPoints());
    const TString context = TStringBuilder() << "points density " << pointsDensity << ", data density " << dataDensity << ", seed " << seed;

    UNIT_ASSERT_VALUES_EQUAL(legacy->IsEmpty(), points->IsEmpty());
    UNIT_ASSERT_VALUES_EQUAL(legacy->Size(), points->Size());
    UNIT_ASSERT(legacy->GetFilteredCountLimit(MakePkSchema()) == points->GetFilteredCountLimit(MakePkSchema()));
    UNIT_ASSERT(legacy->GetColumnNames() == points->GetColumnNames());
    UNIT_ASSERT_LT_C(points->GetMemorySize(), legacy->GetMemorySize(), context);

    for (ui32 i = 0; i < 5; ++i) {
        const auto data = MakeKeys(TakeSorted(universe, dataDensity, rng));
        if (!data->num_rows()) {
            continue;
        }
        CheckSameFilter(*legacy, *points, std::make_shared<NArrow::TGeneralContainer>(data), context);
        CheckSameFilter(*legacy, *points, MakeChunkedData(data, rng), context + " chunked");
    }

    for (ui32 i = 0; i < 200; ++i) {
        ui32 first = rng.Uniform(universe.size());
        ui32 last = rng.Uniform(universe.size());
        if (first > last) {
            std::swap(first, last);
        }
        if (i % 4 == 0) {
            last = first;
        }
        const auto start = NArrow::TSimpleRow(MakeKeys({ universe[first] }), 0).BuildSortablePosition();
        const auto end = NArrow::TSimpleRow(MakeKeys({ universe[last] }), 0).BuildSortablePosition();
        UNIT_ASSERT_VALUES_EQUAL_C(
            (int)legacy->GetUsageClass(start, end), (int)points->GetUsageClass(start, end), context << ", " << first << ".." << last);
        UNIT_ASSERT_VALUES_EQUAL_C(legacy->CheckPoint(start), points->CheckPoint(start), context << ", " << first);

        const auto prefixStart = NArrow::TSimpleRow(MakeIdPrefix(universe[first].first), 0).BuildSortablePosition();
        const auto prefixEnd = NArrow::TSimpleRow(MakeIdPrefix(universe[last].first), 0).BuildSortablePosition();
        UNIT_ASSERT_VALUES_EQUAL_C((int)legacy->GetUsageClass(prefixStart, prefixEnd), (int)points->GetUsageClass(prefixStart, prefixEnd),
            context << ", prefix " << first << ".." << last);
        UNIT_ASSERT_VALUES_EQUAL_C(legacy->CheckPoint(prefixStart), points->CheckPoint(prefixStart), context << ", prefix " << first);

        const auto loaded = NOlap::TLoadedKeyRanges::BuildFrom(NArrow::TSimpleRow(MakeKeys({ universe[first] }), 0));
        UNIT_ASSERT_VALUES_EQUAL_C(loaded.Covers(*legacy), loaded.Covers(*points), context << ", loaded from " << first);
    }

    CheckSameInteractions(legacy, points, universe);
}

}   // namespace

Y_UNIT_TEST_SUITE(TPKRangesFilterPoints) {
    Y_UNIT_TEST(SameAsPointRanges) {
        ui32 seed = 0;
        for (const double pointsDensity : { 0.005, 0.05, 0.3, 0.8, 1.0 }) {
            for (const double dataDensity : { 0.01, 0.2, 0.7, 1.0 }) {
                CheckEquivalence(pointsDensity, dataDensity, ++seed);
            }
        }
    }

    Y_UNIT_TEST(SelectsExactRows) {
        const std::vector<TKey> keys = { { 1, "a" }, { 1, "c" }, { 7, "b" } };
        const auto points = NOlap::TPKRangesFilter::BuildFromRecordBatchLines(MakeKeys(keys));
        const auto data =
            std::make_shared<NArrow::TGeneralContainer>(MakeKeys({ { 0, "a" }, { 1, "a" }, { 1, "b" }, { 1, "c" }, { 7, "b" }, { 8, "a" } }));
        CheckSameFilter(*MakeLegacyPoints(keys), *points, data, "exact rows");
        UNIT_ASSERT(points->BuildFilter(data)->BuildSimpleFilter() == std::vector<bool>({ false, true, false, true, true, false }));
    }

    Y_UNIT_TEST(DataColumnsInOtherOrder) {
        const std::vector<TKey> keys = { { 1, "a" }, { 1, "c" }, { 7, "b" } };
        const auto points = NOlap::TPKRangesFilter::BuildFromRecordBatchLines(MakeKeys(keys));
        const auto batch = MakeKeys({ { 0, "a" }, { 1, "a" }, { 1, "b" }, { 1, "c" }, { 7, "b" }, { 8, "a" } });
        const auto reordered =
            arrow::RecordBatch::Make(std::make_shared<arrow::Schema>(arrow::FieldVector{ batch->schema()->field(1), batch->schema()->field(0) }),
                batch->num_rows(), { batch->column(1), batch->column(0) });
        const auto data = std::make_shared<NArrow::TGeneralContainer>(reordered);
        CheckSameFilter(*MakeLegacyPoints(keys), *points, data, "reordered columns");
        UNIT_ASSERT(points->BuildFilter(data)->BuildSimpleFilter() == std::vector<bool>({ false, true, false, true, true, false }));
    }

    Y_UNIT_TEST(DebugStringIsShort) {
        std::vector<TKey> keys;
        for (ui64 i = 0; i < 100000; ++i) {
            keys.emplace_back(i, "name");
        }
        const auto points = NOlap::TPKRangesFilter::BuildFromRecordBatchLines(MakeKeys(keys));
        UNIT_ASSERT_LT(points->DebugString().size(), 512);
    }

    Y_UNIT_TEST(MemoryIsAccounted) {
        const ui64 before = NOlap::TPKRangesFilter::GetFiltersTotalMemorySize();
        {
            const auto legacy = MakeLegacyPoints({ { 1, "a" }, { 2, "b" } });
            UNIT_ASSERT_VALUES_EQUAL(NOlap::TPKRangesFilter::GetFiltersTotalMemorySize() - before, legacy->GetMemorySize());
        }
        UNIT_ASSERT_VALUES_EQUAL(NOlap::TPKRangesFilter::GetFiltersTotalMemorySize(), before);
        {
            const auto points = NOlap::TPKRangesFilter::BuildFromRecordBatchLines(MakeKeys({ { 1, "a" }, { 2, "b" } }));
            UNIT_ASSERT_VALUES_EQUAL(NOlap::TPKRangesFilter::GetFiltersTotalMemorySize() - before, points->GetMemorySize());
        }
        UNIT_ASSERT_VALUES_EQUAL(NOlap::TPKRangesFilter::GetFiltersTotalMemorySize(), before);
    }

    Y_UNIT_TEST(MoveKeepsAccountedMemory) {
        const ui64 before = NOlap::TPKRangesFilter::GetFiltersTotalMemorySize();
        const std::vector<TKey> keys = { { 1, "a" }, { 2, "b" } };
        for (auto source : { MakeLegacyPoints(keys), NOlap::TPKRangesFilter::BuildFromRecordBatchLines(MakeKeys(keys)) }) {
            const ui64 accounted = source->GetMemorySize();
            UNIT_ASSERT_GT(accounted, 0);
            const ui64 total = NOlap::TPKRangesFilter::GetFiltersTotalMemorySize();
            {
                const NOlap::TPKRangesFilter moved(std::move(*source));
                UNIT_ASSERT_VALUES_EQUAL(NOlap::TPKRangesFilter::GetFiltersTotalMemorySize(), total);
                UNIT_ASSERT_VALUES_EQUAL(moved.GetMemorySize(), accounted);
            }
            UNIT_ASSERT_VALUES_EQUAL(NOlap::TPKRangesFilter::GetFiltersTotalMemorySize(), total - accounted);
        }
        UNIT_ASSERT_VALUES_EQUAL(NOlap::TPKRangesFilter::GetFiltersTotalMemorySize(), before);
    }
}

}   // namespace NKikimr
