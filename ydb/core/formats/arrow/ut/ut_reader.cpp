#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/arrow_batch_builder.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/formats/arrow/reader/merger.h>
#include <ydb/core/formats/arrow/reader/position.h>
#include <ydb/core/formats/arrow/reader/result_builder.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NArrow {
namespace {

namespace NTypeIds = NScheme::NTypeIds;
using TTypeInfo = NScheme::TTypeInfo;

std::shared_ptr<arrow::RecordBatch> ExtractBatch(std::shared_ptr<arrow::Table> table) {
    std::shared_ptr<arrow::RecordBatch> batch;

    arrow::TableBatchReader reader(*table);
    auto result = reader.Next();
    Y_ABORT_UNLESS(result.ok());
    batch = *result;
    result = reader.Next();
    Y_ABORT_UNLESS(result.ok() && !(*result));
    return batch;
}

struct TDataRow {
    static const TTypeInfo* MakeTypeInfos() {
        static const TTypeInfo types[3] = {
            TTypeInfo(NTypeIds::Int32),
            TTypeInfo(NTypeIds::Int32),
            TTypeInfo(NTypeIds::Int32)};
        return types;
    }

    i32 id1;
    i32 value;
    i32 version;

    bool operator==(const TDataRow& r) const {
        return (id1 == r.id1) && (value == r.value) && (version == r.version);
    }

    static std::shared_ptr<arrow::Schema> MakeFullSchema() {
        std::vector<std::shared_ptr<arrow::Field>> fields = {
            arrow::field("id1", arrow::int32(), false),
            arrow::field("value", arrow::int32(), false),
            arrow::field("version", arrow::int32(), false)};

        return std::make_shared<arrow::Schema>(std::move(fields));
    }

    static std::shared_ptr<arrow::Schema> MakeDataSchema() {
        std::vector<std::shared_ptr<arrow::Field>> fields = {
            arrow::field("id1", arrow::int32(), false),
            arrow::field("value", arrow::int32(), false)};

        return std::make_shared<arrow::Schema>(std::move(fields));
    }

    static std::shared_ptr<arrow::Schema> MakeSortingSchema() {
        std::vector<std::shared_ptr<arrow::Field>> fields = {
            arrow::field("id1", arrow::int32(), false)};

        return std::make_shared<arrow::Schema>(std::move(fields));
    }

    static std::shared_ptr<arrow::Schema> MakeVersionSchema() {
        std::vector<std::shared_ptr<arrow::Field>> fields = {
            arrow::field("version", arrow::int32(), false)};

        return std::make_shared<arrow::Schema>(std::move(fields));
    }

    static std::vector<std::pair<TString, TTypeInfo>> MakeYdbSchema() {
        std::vector<std::pair<TString, TTypeInfo>> columns = {
            {"id1", TTypeInfo(NTypeIds::Int32)},
            {"value", TTypeInfo(NTypeIds::Int32)},
            {"version", TTypeInfo(NTypeIds::Int32)},
        };
        return columns;
    }

    NKikimr::TDbTupleRef ToDbTupleRef() const {
        static TCell Cells[3];
        Cells[0] = TCell::Make<i32>(id1);
        Cells[1] = TCell::Make<i32>(value);
        Cells[2] = TCell::Make<i32>(version);

        return NKikimr::TDbTupleRef(MakeTypeInfos(), Cells, 3);
    }

    TOwnedCellVec SerializedCells() const {
        NKikimr::TDbTupleRef value = ToDbTupleRef();
        std::vector<TCell> cells(value.Cells().data(), value.Cells().data() + value.Cells().size());

        return TOwnedCellVec(cells);
    }

    static std::vector<std::string> GetVersionColumns() {
        return {"version"};
    }

    static std::vector<std::string> GetSortingColumns() {
        return {"id1"};
    }
};

class TDataRowTableBuilder {
public:
    void AddRow(const TDataRow& row) {
        UNIT_ASSERT(Bid1.Append(row.id1).ok());
        UNIT_ASSERT(Bvalue.Append(row.value).ok());
        UNIT_ASSERT(Bversion.Append(row.version).ok());
    }

    std::shared_ptr<arrow::Table> Finish() {
        std::shared_ptr<arrow::Int32Array> arid1;
        std::shared_ptr<arrow::Int32Array> arvalue;
        std::shared_ptr<arrow::Int32Array> arversion;

        UNIT_ASSERT(Bid1.Finish(&arid1).ok());
        UNIT_ASSERT(Bvalue.Finish(&arvalue).ok());
        UNIT_ASSERT(Bversion.Finish(&arversion).ok());

        std::shared_ptr<arrow::Schema> schema = TDataRow::MakeFullSchema();
        return arrow::Table::Make(schema, {arid1, arvalue, arversion});
    }

    static std::shared_ptr<arrow::Table> Build(const std::vector<struct TDataRow>& rows) {
        TDataRowTableBuilder builder;
        for (const TDataRow& row : rows) {
            builder.AddRow(row);
        }
        return builder.Finish();
    }

    static std::shared_ptr<arrow::RecordBatch> buildBatch(const std::vector<std::pair<int, int>>& rows, int version) {
        TDataRowTableBuilder builder;
        for (auto [i, j] : rows) {
            builder.AddRow(TDataRow{i, j, version});
        }

        auto table = builder.Finish();
        auto schema = table->schema();
        auto tres = table->SelectColumns(std::vector<int>{
            schema->GetFieldIndex("id1"),
            schema->GetFieldIndex("value"),
            schema->GetFieldIndex("version")});
        UNIT_ASSERT(tres.ok());

        return ExtractBatch(*tres);
    };

private:
    arrow::Int32Builder Bid1;
    arrow::Int32Builder Bvalue;
    arrow::Int32Builder Bversion;
};

class TFailingPayloadAccessor: public NAccessor::TTrivialChunkedArray {
protected:
    TLocalDataAddress DoGetLocalData(const std::optional<TCommonChunkAddress>& current, const ui64 position) const override {
        if (position >= 2) {
            ythrow NConclusion::TVerifyFailedException() << "injected payload lookup failure";
        }
        return TTrivialChunkedArray::DoGetLocalData(current, position);
    }

public:
    using TTrivialChunkedArray::TTrivialChunkedArray;
};

std::shared_ptr<TGeneralContainer> MakeChunkedSeekData(const bool failingPayload = false) {
    const auto table = TDataRowTableBuilder::Build({{1, 10, 0}, {2, 20, 0}, {3, 30, 0}, {4, 40, 0}, {5, 50, 0}});
    const auto payload = table->column(1)->chunk(0);
    const auto chunks = std::make_shared<arrow::ChunkedArray>(arrow::ArrayVector{payload->Slice(0, 2), payload->Slice(2)});
    std::shared_ptr<NAccessor::IChunkedArray> payloadAccessor;
    if (failingPayload) {
        payloadAccessor = std::make_shared<TFailingPayloadAccessor>(chunks);
    } else {
        payloadAccessor = std::make_shared<NAccessor::TTrivialChunkedArray>(chunks);
    }
    return std::make_shared<TGeneralContainer>(table->schema()->fields(),
        std::vector<std::shared_ptr<NAccessor::IChunkedArray>>{
            std::make_shared<NAccessor::TTrivialChunkedArray>(table->column(0)), payloadAccessor,
            std::make_shared<NAccessor::TTrivialChunkedArray>(table->column(2))});
}

} // namespace

Y_UNIT_TEST_SUITE(SortableBatchPosition) {
    Y_UNIT_TEST(SplitPropagatesBorderIteratorFailure) {
        class TFailingBordersIterator: public NMerger::TRWSortableBatchPosition::TIntervalPointsIterator {
            using TBase = NMerger::TRWSortableBatchPosition::TIntervalPointsIterator;
            const bool FailOnSkip;

        public:
            TFailingBordersIterator(const NMerger::TIntervalPositions& borders, const bool failOnSkip)
                : TBase(borders)
                , FailOnSkip(failOnSkip)
            {
            }

            void SkipToUpper(const NMerger::TSortableBatchPosition& position) {
                if (FailOnSkip) {
                    ythrow NConclusion::TVerifyFailedException() << "injected border search failure";
                }
                TBase::SkipToUpper(position);
            }

            void Next() {
                ythrow NConclusion::TVerifyFailedException() << "injected border iteration failure";
            }
        };

        const auto batch = TDataRowTableBuilder::buildBatch({{1, 10}, {2, 20}, {3, 30}}, 0);
        NMerger::TIntervalPositions borders;
        borders.AddPosition(NMerger::TSortableBatchPosition(batch, 1, {"id1"}, {}, false), false);
        for (const bool failOnSkip : {true, false}) {
            TFailingBordersIterator it(borders, failOnSkip);
            const auto result = NMerger::TRWSortableBatchPosition::SplitByBorders(batch, {"id1"}, it);
            UNIT_ASSERT(result.IsFail());
            UNIT_ASSERT_STRING_CONTAINS(result.GetErrorMessage(),
                failOnSkip ? "injected border search failure" : "injected border iteration failure");
        }
    }

    Y_UNIT_TEST(SplitByIntervalBorders) {
        const auto batch = TDataRowTableBuilder::buildBatch({{1, 10}, {2, 20}, {3, 30}}, 0);
        NMerger::TIntervalPositions borders;
        borders.AddPosition(NMerger::TSortableBatchPosition(batch, 1, {"id1"}, {}, false), false);
        const auto result = NMerger::TRWSortableBatchPosition::SplitByBordersInIntervalPositions(batch, {"id1"}, borders);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(result->size(), 2);
        UNIT_ASSERT((*result)[0]->Equals(*batch->Slice(0, 1)));
        UNIT_ASSERT((*result)[1]->Equals(*batch->Slice(1)));
    }

    Y_UNIT_TEST(FindPositionSynchronizesPayload) {
        const auto data = MakeChunkedSeekData();
        for (const bool reverse : {false, true}) {
            for (const i32 key : {0, 2, 4, 6}) {
                NMerger::TRWSortableBatchPosition position(data, 0, {"id1"}, {"value"}, reverse);
                const auto search = TDataRowTableBuilder::buildBatch({{key, 0}}, 0);
                NMerger::TSortableBatchPosition bound(search, 0, {"id1"}, {}, reverse);
                const auto result = NMerger::TSortableBatchPosition::FindBound(
                    position, reverse ? 4 : 0, reverse ? 0 : 4, bound, false);
                UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
                const auto& address = position.GetData().GetPositionAddress(0);
                UNIT_ASSERT(address.GetAddress().Contains(position.GetPosition()));
                const auto values = std::static_pointer_cast<arrow::Int32Array>(address.GetArray());
                UNIT_ASSERT_VALUES_EQUAL(values->Value(address.GetAddress().GetLocalIndex(position.GetPosition())),
                    10 * (position.GetPosition() + 1));
            }
        }
    }

    Y_UNIT_TEST(SeekPropagatesPayloadFailure) {
        const auto data = MakeChunkedSeekData(true);
        const auto search = TDataRowTableBuilder::buildBatch({{4, 0}}, 0);
        NMerger::TSortableBatchPosition bound(search, 0, {"id1"}, {}, false);
        NMerger::TRWSortableBatchPosition position(data, 0, {"id1"}, {"value"}, false);
        const auto found = NMerger::TSortableBatchPosition::FindBound(position, 0, 4, bound, false);
        UNIT_ASSERT(found.IsFail());
        UNIT_ASSERT_STRING_CONTAINS(found.GetErrorMessage(), "injected payload lookup failure");

        NMerger::TMergePartialStream merger(TDataRow::MakeSortingSchema(), TDataRow::MakeDataSchema(), false,
            TDataRow::GetVersionColumns(), std::nullopt, std::nullopt);
        merger.AddSource(data, nullptr, NMerger::TIterationOrder::Forward(0));
        const auto skipped = merger.SkipToBound(bound, true);
        UNIT_ASSERT(skipped.IsFail());
        UNIT_ASSERT_STRING_CONTAINS(skipped.GetErrorMessage(), "injected payload lookup failure");
    }

    Y_UNIT_TEST(FindPosition) {
        std::shared_ptr<arrow::RecordBatch> data;
        std::shared_ptr<arrow::Schema> schema =
            std::make_shared<arrow::Schema>(arrow::Schema({ std::make_shared<arrow::Field>("class", std::make_shared<arrow::StringType>()),
                std::make_shared<arrow::Field>("name", std::make_shared<arrow::StringType>()) }));
        {
            std::unique_ptr<arrow::RecordBatchBuilder> batchBuilder;
            UNIT_ASSERT(arrow::RecordBatchBuilder::Make(schema, arrow::default_memory_pool(), &batchBuilder).ok());

            UNIT_ASSERT(batchBuilder->GetFieldAs<arrow::TypeTraits<arrow::StringType>::BuilderType>(0)->Append("a").ok());
            UNIT_ASSERT(batchBuilder->GetFieldAs<arrow::TypeTraits<arrow::StringType>::BuilderType>(0)->Append("a").ok());
            UNIT_ASSERT(batchBuilder->GetFieldAs<arrow::TypeTraits<arrow::StringType>::BuilderType>(0)->Append("a").ok());
            UNIT_ASSERT(batchBuilder->GetFieldAs<arrow::TypeTraits<arrow::StringType>::BuilderType>(0)->Append("a").ok());
            UNIT_ASSERT(batchBuilder->GetFieldAs<arrow::TypeTraits<arrow::StringType>::BuilderType>(0)->Append("c").ok());
            UNIT_ASSERT(batchBuilder->GetFieldAs<arrow::TypeTraits<arrow::StringType>::BuilderType>(0)->Append("c").ok());

            UNIT_ASSERT(batchBuilder->GetFieldAs<arrow::TypeTraits<arrow::StringType>::BuilderType>(1)->Append("a").ok());
            UNIT_ASSERT(batchBuilder->GetFieldAs<arrow::TypeTraits<arrow::StringType>::BuilderType>(1)->Append("a").ok());
            UNIT_ASSERT(batchBuilder->GetFieldAs<arrow::TypeTraits<arrow::StringType>::BuilderType>(1)->Append("c").ok());
            UNIT_ASSERT(batchBuilder->GetFieldAs<arrow::TypeTraits<arrow::StringType>::BuilderType>(1)->Append("c").ok());
            UNIT_ASSERT(batchBuilder->GetFieldAs<arrow::TypeTraits<arrow::StringType>::BuilderType>(1)->Append("a").ok());
            UNIT_ASSERT(batchBuilder->GetFieldAs<arrow::TypeTraits<arrow::StringType>::BuilderType>(1)->Append("c").ok());

            UNIT_ASSERT(batchBuilder->Flush(&data).ok());
        }

        std::shared_ptr<arrow::RecordBatch> search;
        {
            std::unique_ptr<arrow::RecordBatchBuilder> batchBuilder;
            UNIT_ASSERT(arrow::RecordBatchBuilder::Make(schema, arrow::default_memory_pool(), &batchBuilder).ok());
            UNIT_ASSERT(batchBuilder->GetFieldAs<arrow::TypeTraits<arrow::StringType>::BuilderType>(0)->Append("a").ok());
            UNIT_ASSERT(batchBuilder->GetFieldAs<arrow::TypeTraits<arrow::StringType>::BuilderType>(1)->Append("c").ok());
            UNIT_ASSERT(batchBuilder->Flush(&search).ok());
        }

        NMerger::TSortableBatchPosition searchPosition(search, 0, false);
        {
            auto findPosition = NMerger::TSortableBatchPosition::FindBound(data, searchPosition, false, std::nullopt);
            UNIT_ASSERT_C(findPosition.IsSuccess(), findPosition.GetErrorMessage());
            UNIT_ASSERT(*findPosition);
            UNIT_ASSERT_VALUES_EQUAL((*findPosition)->GetPosition(), 2);
        }

        {
            auto findPosition = NMerger::TSortableBatchPosition::FindBound(data, searchPosition, true, std::nullopt);
            UNIT_ASSERT_C(findPosition.IsSuccess(), findPosition.GetErrorMessage());
            UNIT_ASSERT(*findPosition);
            UNIT_ASSERT_VALUES_EQUAL((*findPosition)->GetPosition(), 4);
        }

        NMerger::TSortableBatchPosition searchPositionReverse(search, 0, true);
        {
            auto findPosition = NMerger::TSortableBatchPosition::FindBound(data, searchPositionReverse, false, std::nullopt);
            UNIT_ASSERT_C(findPosition.IsSuccess(), findPosition.GetErrorMessage());
            UNIT_ASSERT(*findPosition);
            UNIT_ASSERT_VALUES_EQUAL((*findPosition)->GetPosition(), 3);
        }
        {
            auto findPosition = NMerger::TSortableBatchPosition::FindBound(data, searchPositionReverse, true, std::nullopt);
            UNIT_ASSERT_C(findPosition.IsSuccess(), findPosition.GetErrorMessage());
            UNIT_ASSERT(*findPosition);
            UNIT_ASSERT_VALUES_EQUAL((*findPosition)->GetPosition(), 1);
        }
    }

    Y_UNIT_TEST(MergingSortedInputStreamReversedWithOneSearchPoint) {
        const bool isReverse = true;
        const bool deepCopy = false;
        const bool includeFinish = true;
        const bool includeStart = true;

        const int p1 = 1111;
        const int p2 = 2222;
        const int oldValue = 7777;
        const int newValue = 8888;
        const int oldVersion = 0;
        const int newVersion = 1;

        std::shared_ptr<arrow::RecordBatch> batch1 = TDataRowTableBuilder::buildBatch({{p1, oldValue}}, oldVersion);
        std::shared_ptr<arrow::RecordBatch> batch2 = TDataRowTableBuilder::buildBatch({{p2, oldValue}}, oldVersion);
        std::shared_ptr<arrow::RecordBatch> batch3 = TDataRowTableBuilder::buildBatch({{p1, newValue}, {p2, newValue}}, newVersion);

        auto vColumns = TDataRow::GetVersionColumns();
        auto sColumns = TDataRow::GetSortingColumns();

        auto merger =
            std::make_shared<NArrow::NMerger::TMergePartialStream>(TDataRow::MakeSortingSchema(),
                TDataRow::MakeDataSchema(), isReverse, vColumns, std::nullopt, std::nullopt);

        merger->AddSource(batch1, nullptr, NArrow::NMerger::TIterationOrder(isReverse, 0));
        merger->AddSource(batch2, nullptr, NArrow::NMerger::TIterationOrder(isReverse, 0));
        merger->AddSource(batch3, nullptr, NArrow::NMerger::TIterationOrder(isReverse, 0));
        // Range to include in result batch
        NArrow::NMerger::TSortableBatchPosition startingPoint(batch1, 0, sColumns, {}, isReverse);
        NArrow::NMerger::TSortableBatchPosition finishPoint(batch1, 0, sColumns, {}, isReverse);

        merger->PutControlPoint(finishPoint, deepCopy);
        const auto skipped = merger->SkipToBound(startingPoint, includeStart);
        UNIT_ASSERT_C(skipped.IsSuccess(), skipped.GetErrorMessage());

        NArrow::NMerger::TRecordBatchBuilder builder(TDataRow::MakeDataSchema()->fields());
        std::optional<NArrow::NMerger::TCursor> lastResultPosition;

        merger->DrainToControlPoint(builder, includeFinish, &lastResultPosition);

        UNIT_ASSERT(lastResultPosition);
        auto lrpVal = std::static_pointer_cast<arrow::Int32Array>(lastResultPosition->ExtractSortingPosition(TDataRow::MakeSortingSchema()->fields())->column(0))->Value(0);
        UNIT_ASSERT_EQUAL(p1, lrpVal);

        auto resultBatch = NArrow::TStatusValidator::GetValid(arrow::Table::FromRecordBatches({builder.Finalize()}));
        UNIT_ASSERT(resultBatch);

        UNIT_ASSERT_EQUAL(1, resultBatch->num_rows());

        auto id1Col = resultBatch->GetColumnByName("id1");
        auto valueCol = resultBatch->GetColumnByName("value");

        UNIT_ASSERT_EQUAL(1, id1Col->num_chunks());
        UNIT_ASSERT_EQUAL(1, valueCol->num_chunks());

        auto id1Val = std::static_pointer_cast<arrow::Int32Array>(id1Col->chunk(0))->Value(0);
        auto valueVal = std::static_pointer_cast<arrow::Int32Array>(valueCol->chunk(0))->Value(0);

        UNIT_ASSERT_EQUAL(p1, id1Val);
        UNIT_ASSERT_EQUAL(newValue, valueVal);
    }

    Y_UNIT_TEST(MergingSortedInputStreamReversedWithRangeSearch) {
        const bool isReverse = true;
        const bool deepCopy = false;
        const bool includeFinish = true;
        const bool includeStart = true;

        const int p1 = 1111;
        const int p2 = 2222;
        const int p3 = 3333;
        const int p4 = 4444;
        const int oldValue = 7777;
        const int newValue = 8888;
        const int v0 = 0;
        const int v1 = 1;
        const int v2 = 2;

        std::shared_ptr<arrow::RecordBatch> batch1 = TDataRowTableBuilder::buildBatch({{p1, oldValue}, {p4, oldValue}}, v0);
        std::shared_ptr<arrow::RecordBatch> batch2 = TDataRowTableBuilder::buildBatch({{p2, oldValue}, {p3, oldValue}}, v1);
        std::shared_ptr<arrow::RecordBatch> batch3 = TDataRowTableBuilder::buildBatch({{p1, newValue}, {p2, newValue}, {p3, newValue}, {p4, newValue}}, v2);

        auto vColumns = TDataRow::GetVersionColumns();
        auto sColumns = TDataRow::GetSortingColumns();

        auto merger =
            std::make_shared<NArrow::NMerger::TMergePartialStream>(TDataRow::MakeSortingSchema(),
                TDataRow::MakeDataSchema(), isReverse, vColumns, std::nullopt, std::nullopt);

        merger->AddSource(batch1, nullptr, NArrow::NMerger::TIterationOrder(isReverse, 0));
        merger->AddSource(batch2, nullptr, NArrow::NMerger::TIterationOrder(isReverse, 0));
        merger->AddSource(batch3, nullptr, NArrow::NMerger::TIterationOrder(isReverse, 0));
        // Range to include in result batch, only points p2 p3 matters here
        std::shared_ptr<arrow::RecordBatch> p2sp = TDataRowTableBuilder::buildBatch({{p2, oldValue}}, v0);
        std::shared_ptr<arrow::RecordBatch> p3sp = TDataRowTableBuilder::buildBatch({{p3, oldValue}}, v0);
        NArrow::NMerger::TSortableBatchPosition startingPoint(isReverse ? p3sp : p2sp, 0, sColumns, {}, isReverse);
        NArrow::NMerger::TSortableBatchPosition finishPoint(isReverse ? p2sp : p3sp, 0, sColumns, {}, isReverse);

        merger->PutControlPoint(finishPoint, deepCopy);
        const auto skipped = merger->SkipToBound(startingPoint, includeStart);
        UNIT_ASSERT_C(skipped.IsSuccess(), skipped.GetErrorMessage());

        NArrow::NMerger::TRecordBatchBuilder builder(TDataRow::MakeDataSchema()->fields());
        std::optional<NArrow::NMerger::TCursor> lastResultPosition;

        merger->DrainToControlPoint(builder, includeFinish, &lastResultPosition);

        UNIT_ASSERT(lastResultPosition);
        auto lrpVal = std::static_pointer_cast<arrow::Int32Array>(lastResultPosition->ExtractSortingPosition(TDataRow::MakeSortingSchema()->fields())->column(0))->Value(0);
        UNIT_ASSERT_EQUAL(p2, lrpVal);

        auto resultBatch = NArrow::TStatusValidator::GetValid(arrow::Table::FromRecordBatches({builder.Finalize()}));
        UNIT_ASSERT(resultBatch);
        UNIT_ASSERT_EQUAL(2, resultBatch->num_rows());

        auto id1Col = resultBatch->GetColumnByName("id1");
        auto valueCol = resultBatch->GetColumnByName("value");

        UNIT_ASSERT_EQUAL(1, id1Col->num_chunks());
        UNIT_ASSERT_EQUAL(1, valueCol->num_chunks());

        auto firstId1 = std::static_pointer_cast<arrow::Int32Array>(id1Col->chunk(0))->Value(0);
        auto secondId1 = std::static_pointer_cast<arrow::Int32Array>(id1Col->chunk(0))->Value(1);
        auto firstVal = std::static_pointer_cast<arrow::Int32Array>(valueCol->chunk(0))->Value(0);
        auto secondVal = std::static_pointer_cast<arrow::Int32Array>(valueCol->chunk(0))->Value(1);

        UNIT_ASSERT_EQUAL((isReverse ? p3 : p2), firstId1);
        UNIT_ASSERT_EQUAL((isReverse ? p2 : p3), secondId1);
        UNIT_ASSERT_EQUAL(newValue, firstVal);
        UNIT_ASSERT_EQUAL(newValue, secondVal);
    }
}

}   // namespace NKikimr::NArrow
