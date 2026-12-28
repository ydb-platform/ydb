#include <ydb/core/formats/arrow/accessor/composite/accessor.h>
#include <ydb/core/formats/arrow/accessor/dictionary/accessor.h>
#include <ydb/core/formats/arrow/accessor/dictionary/constructor.h>
#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/tx/columnshard/counters/indexation.h>
#include <ydb/core/tx/columnshard/engines/changes/compaction/abstract/merger.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/snapshot_scheme.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_binary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/scalar.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap::NCompaction {
namespace {

using namespace NArrow::NAccessor;
using TDictionaryConstructor = NArrow::NAccessor::NDictionary::TConstructor;

struct TColumnSpec {
    bool IsPrimaryKey = false;
    NScheme::TTypeInfo YqlType = NScheme::TTypeInfo(NScheme::NTypeIds::Utf8);
};

template <class TDictionaryBuilder = arrow::StringBuilder, class TValue = std::string, class TPositionBuilder = arrow::UInt32Builder>
std::shared_ptr<TDictionaryArray> BuildChunk(
    const std::vector<std::optional<TValue>>& dictionary, const std::vector<std::optional<typename TPositionBuilder::value_type>>& positions) {
    TDictionaryBuilder dictionaryBuilder;
    for (const auto& value : dictionary) {
        UNIT_ASSERT((value ? dictionaryBuilder.Append(*value) : dictionaryBuilder.AppendNull()).ok());
    }
    TPositionBuilder positionsBuilder;
    for (const auto& position : positions) {
        UNIT_ASSERT(!position || *position < dictionary.size());
        UNIT_ASSERT((position ? positionsBuilder.Append(*position) : positionsBuilder.AppendNull()).ok());
    }
    return std::make_shared<TDictionaryArray>(dictionaryBuilder.Finish().ValueOrDie(), positionsBuilder.Finish().ValueOrDie());
}

std::shared_ptr<TDictionaryArray> Utf8Chunk(
    const std::vector<std::optional<std::string>>& dictionary, const std::vector<std::optional<ui8>>& positions) {
    return BuildChunk<arrow::StringBuilder, std::string, arrow::UInt8Builder>(dictionary, positions);
}

std::shared_ptr<TDictionaryArray> Uint8Chunk(
    const std::vector<std::optional<ui8>>& dictionary, const std::vector<std::optional<ui8>>& positions) {
    return BuildChunk<arrow::UInt8Builder, ui8, arrow::UInt8Builder>(dictionary, positions);
}

std::shared_ptr<TDictionaryArray> Int32Chunk(
    const std::vector<std::optional<i32>>& dictionary, const std::vector<std::optional<ui8>>& positions) {
    return BuildChunk<arrow::Int32Builder, i32, arrow::UInt8Builder>(dictionary, positions);
}

std::shared_ptr<TDictionaryArray> Uint64Chunk(
    const std::vector<std::optional<ui64>>& dictionary, const std::vector<std::optional<ui8>>& positions) {
    return BuildChunk<arrow::UInt64Builder, ui64, arrow::UInt8Builder>(dictionary, positions);
}

std::shared_ptr<IChunkedArray> BuildInput(const std::vector<std::shared_ptr<IChunkedArray>>& chunks) {
    UNIT_ASSERT(!chunks.empty());
    TCompositeChunkedArray::TBuilder builder(chunks.front()->GetDataType());
    for (const auto& chunk : chunks) {
        builder.AddChunk(chunk);
    }
    return builder.Finish();
}

ISnapshotSchema::TPtr MakeSchema(const TColumnSpec& spec) {
    auto storages = TTestStoragesManager::GetInstance();
    auto cache = std::make_shared<TSchemaObjectsCache>();
    NKikimrSchemeOp::TColumnTableSchema proto;
    ui32 columnId = 1;
    if (!spec.IsPrimaryKey) {
        *proto.AddColumns() = NArrow::NTest::TTestColumn("pk", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)).CreateColumn(columnId++);
    }
    auto dataColumn = NArrow::NTest::TTestColumn("data", spec.YqlType).CreateColumn(columnId);
    dataColumn.MutableDataAccessorConstructor()->SetClassName(TDictionaryConstructor::GetClassNameStatic());
    dataColumn.MutableDataAccessorConstructor()->MutableDictionary();
    *proto.AddColumns() = dataColumn;
    proto.AddKeyColumnNames(spec.IsPrimaryKey ? "data" : "pk");
    proto.SetVersion(1);
    proto.MutableOptions()->MutableCompactionPlannerConstructor()->SetClassName("l-buckets");
    *proto.MutableOptions()->MutableCompactionPlannerConstructor()->MutableLBuckets() =
        NKikimrSchemeOp::TCompactionPlannerConstructorContainer::TLOptimizer();
    auto info = TIndexInfo::BuildFromProto(1, proto, storages, cache);
    UNIT_ASSERT(info);
    return std::make_shared<TSnapshotSchema>(cache->UpsertIndexInfo(std::move(*info)), TSnapshot(1, 1));
}

void CheckMerge(const std::vector<std::shared_ptr<IChunkedArray>>& inputs, const std::vector<std::pair<ui16, ui32>>& rows,
    const std::vector<std::optional<std::string>>& expected, const std::vector<ui32>& outputChunkSizes, const TColumnSpec& spec = {}) {
    UNIT_ASSERT_VALUES_EQUAL(rows.size(), expected.size());
    const ui32 columnId = spec.IsPrimaryKey ? 1 : 2;
    auto schema = MakeSchema(spec);
    TColumnMergeContext mergeContext(columnId, schema, 8u * 1024 * 1024, std::nullopt);
    auto merger = IColumnMerger::TFactory::MakeHolder(TDictionaryConstructor::GetClassNameStatic(), mergeContext);
    UNIT_ASSERT(merger);
    TMergingContext mergingContext({});
    merger->Start(inputs, mergingContext);

    arrow::UInt16Builder inputBuilder;
    arrow::UInt32Builder recordBuilder;
    for (const auto& [inputIdx, recordIdx] : rows) {
        UNIT_ASSERT(inputBuilder.Append(inputIdx).ok());
        UNIT_ASSERT(recordBuilder.Append(recordIdx).ok());
    }
    auto remapSchema = arrow::schema({ IColumnMerger::PortionIdField, IColumnMerger::PortionRecordIndexField });
    auto remapBatch =
        arrow::RecordBatch::Make(remapSchema, rows.size(), { inputBuilder.Finish().ValueOrDie(), recordBuilder.Finish().ValueOrDie() });
    TMergingChunkContext remapper(remapBatch);
    NColumnShard::TIndexationCounters counters("Compaction");
    auto loader = schema->GetColumnLoaderOptional(columnId);
    UNIT_ASSERT(loader);

    ui32 offset = 0;
    for (const ui32 size : outputChunkSizes) {
        TChunkMergeContext chunkContext(counters, remapper.Slice(offset, size));
        auto result = merger->Execute(chunkContext, mergingContext);
        UNIT_ASSERT_VALUES_EQUAL(result.GetChunks().size(), 1);
        const auto& chunk = result.GetChunks().front();
        auto decoded = loader->ApplyVerified(chunk->GetData(), size, std::nullopt, chunk->GetAdditionalAccessorDataOptional());
        auto values = decoded->GetChunkedArray();
        UNIT_ASSERT_VALUES_EQUAL(values->num_chunks(), 1);
        const auto& array = *values->chunk(0);
        UNIT_ASSERT_VALUES_EQUAL(array.length(), size);
        for (ui32 i = 0; i < size; ++i) {
            const auto& value = expected.at(offset + i);
            UNIT_ASSERT_VALUES_EQUAL_C(array.IsNull(i), !value.has_value(), "row " << offset + i);
            if (value) {
                UNIT_ASSERT_VALUES_EQUAL_C(array.GetScalar(i).ValueOrDie()->ToString(), *value, "row " << offset + i);
            }
        }
        offset += size;
    }
    UNIT_ASSERT_VALUES_EQUAL(offset, expected.size());
}

void CheckChunks(const std::vector<std::shared_ptr<IChunkedArray>>& chunks, const std::vector<std::optional<std::string>>& expected,
    const TColumnSpec& spec = {}) {
    auto input = BuildInput(chunks);
    const ui32 recordsCount = input->GetRecordsCount();
    std::vector<std::pair<ui16, ui32>> rows;
    for (ui32 i = 0; i < recordsCount; ++i) {
        rows.emplace_back(0, i);
    }
    CheckMerge({ input }, rows, expected, { recordsCount }, spec);
}

}   // namespace

Y_UNIT_TEST_SUITE(DictionaryCompaction) {
    Y_UNIT_TEST(MultiChunkDictionaries) {
        // Three rows per chunk but only two dictionary entries: dictionary offsets must not use row counts.
        auto input = BuildInput({ BuildChunk({ "b", "d" }, { 0, 0, 1 }), BuildChunk({ "f", "h" }, { 0, 0, 1 }) });
        auto otherInput = BuildChunk({ "a" }, { 0, 0 });
        CheckMerge({ input, otherInput }, { { 1, 0 }, { 1, 1 }, { 0, 0 }, { 0, 1 }, { 0, 2 }, { 0, 3 }, { 0, 4 }, { 0, 5 } },
            { "a", "a", "b", "b", "d", "f", "f", "h" }, { 3, 3, 2 });
    }

    Y_UNIT_TEST(SkippedChunks) {
        auto input = BuildInput({ BuildChunk({ "a", "b" }, { 0, 0, 1 }), BuildChunk({ "c" }, { 0, 0 }),
            BuildChunk({ "d", "e", "f" }, { 0, 1, 1, 2 }), BuildChunk({ "g", "h" }, { 0, 0, 1 }) });
        // Skip the first and third input chunks, including a jump across an output chunk boundary.
        CheckMerge({ input }, { { 0, 3 }, { 0, 4 }, { 0, 9 }, { 0, 11 } }, { "c", "c", "g", "h" }, { 2, 2 });
    }

    Y_UNIT_TEST(InterleavedInputs) {
        auto first = BuildInput({ BuildChunk({ "b", "d" }, { 0, 1 }), BuildChunk({ "f" }, { 0, 0 }) });
        auto second = BuildInput({ BuildChunk({ "a" }, { 0 }), BuildChunk({ "c", "e", "f" }, { 0, 1, 2 }) });
        CheckMerge({ first, second }, { { 1, 0 }, { 0, 0 }, { 1, 1 }, { 0, 1 }, { 1, 2 }, { 0, 2 }, { 1, 3 }, { 0, 3 } },
            { "a", "b", "c", "d", "e", "f", "f", "f" }, { 8 });
    }

    Y_UNIT_TEST(NullsAndMissingInput) {
        auto input = BuildInput(
            { BuildChunk({ "a", "b" }, { 0, std::nullopt, 1 }), BuildChunk({ std::nullopt }, { 0, 0 }), BuildChunk({ "z" }, { 0, 0 }) });
        CheckMerge({ input, nullptr }, { { 0, 0 }, { 0, 1 }, { 0, 2 }, { 0, 3 }, { 1, 0 }, { 0, 4 }, { 0, 5 }, { 0, 6 } },
            { "a", std::nullopt, "b", std::nullopt, std::nullopt, std::nullopt, "z", "z" }, { 4, 4 });
    }

    Y_UNIT_TEST(PayloadTwoChunks) {
        auto first = Utf8Chunk({ "trunk", "releases/a" }, { 0, 1 });
        auto second = Utf8Chunk({ "releases/b", "trunk" }, { 0, 1 });
        CheckChunks({ first, second }, { "trunk", "releases/a", "releases/b", "trunk" });
    }

    Y_UNIT_TEST(PrimaryKeyTwoChunks) {
        auto first = Utf8Chunk({ "trunk", "releases/a" }, { 0, 1 });
        auto second = Utf8Chunk({ "releases/b", "trunk" }, { 0, 1 });
        CheckChunks({ first, second }, { "trunk", "releases/a", "releases/b", "trunk" }, { .IsPrimaryKey = true });
    }

    Y_UNIT_TEST(PayloadThreeChunksIndexZero) {
        auto first = Utf8Chunk({ "a" }, { 0 });
        auto second = Utf8Chunk({ "b" }, { 0 });
        auto third = Utf8Chunk({ "c" }, { 0 });
        CheckChunks({ first, second, third }, { "a", "b", "c" });
    }

    Y_UNIT_TEST(PrimaryKeyThreeChunksIndexZero) {
        auto first = Utf8Chunk({ "a" }, { 0 });
        auto second = Utf8Chunk({ "b" }, { 0 });
        auto third = Utf8Chunk({ "c" }, { 0 });
        CheckChunks({ first, second, third }, { "a", "b", "c" }, { .IsPrimaryKey = true });
    }

    Y_UNIT_TEST(SingleChunkStaysIntact) {
        auto chunk = Utf8Chunk({ "linux-left", "linux-right" }, { 1, 0, 1 });
        CheckChunks({ chunk }, { "linux-right", "linux-left", "linux-right" });
    }

    Y_UNIT_TEST(RepeatedIndexInsideChunk) {
        auto first = Utf8Chunk({ "trunk", "releases/a" }, { 0, 0, 1 });
        auto second = Utf8Chunk({ "releases/b" }, { 0, 0 });
        CheckChunks({ first, second }, { "trunk", "trunk", "releases/a", "releases/b", "releases/b" });
    }

    Y_UNIT_TEST(SameTextDifferentLocalIndex) {
        // "a" has index 1 in the first chunk and index 0 in the second.
        auto first = Utf8Chunk({ "b", "a" }, { 1 });
        auto second = Utf8Chunk({ "a", "b" }, { 0 });
        CheckChunks({ first, second }, { "a", "a" }, { .IsPrimaryKey = true });
    }

    Y_UNIT_TEST(HighIndexInLaterChunk) {
        auto first = Utf8Chunk({ "only" }, { 0 });
        auto second = Utf8Chunk({ "x", "y", "z" }, { 2, 0 });
        CheckChunks({ first, second }, { "only", "z", "x" });
    }

    Y_UNIT_TEST(LaterChunkEmittedFirst) {
        auto first = Utf8Chunk({ "trunk" }, { 0, 0 });
        auto second = Utf8Chunk({ "releases/b" }, { 0 });
        // Advance past a row of the first chunk: record 2 belongs to the second dictionary.
        CheckMerge({ BuildInput({ first, second }) }, { { 0, 0 }, { 0, 2 } }, { "trunk", "releases/b" }, { 2 });
    }

    Y_UNIT_TEST(TwoPortionsOneChunkEach) {
        auto left = Utf8Chunk({ "trunk" }, { 0 });
        auto right = Utf8Chunk({ "releases/b" }, { 0 });
        CheckMerge(
            { BuildInput({ left }), BuildInput({ right }) }, { { 0, 0 }, { 1, 0 } }, { "trunk", "releases/b" }, { 2 }, { .IsPrimaryKey = true });
    }

    Y_UNIT_TEST(TwoPortionsEachWithTwoChunks) {
        auto left0 = Utf8Chunk({ "L0" }, { 0 });
        auto left1 = Utf8Chunk({ "L1" }, { 0 });
        auto right0 = Utf8Chunk({ "R0" }, { 0 });
        auto right1 = Utf8Chunk({ "R1" }, { 0 });
        CheckMerge({ BuildInput({ left0, left1 }), BuildInput({ right0, right1 }) }, { { 0, 0 }, { 1, 0 }, { 0, 1 }, { 1, 1 } },
            { "L0", "R0", "L1", "R1" }, { 4 });
    }

    Y_UNIT_TEST(Uint8PayloadTwoChunks) {
        TColumnSpec spec{ .YqlType = NScheme::TTypeInfo(NScheme::NTypeIds::Uint8) };
        auto first = Uint8Chunk({ 1, 2 }, { 0, 1 });
        auto second = Uint8Chunk({ 9, 1 }, { 0, 1 });
        CheckChunks({ first, second }, { "1", "2", "9", "1" }, spec);
    }

    Y_UNIT_TEST(Uint8PrimaryKeyTwoChunks) {
        TColumnSpec spec{ .IsPrimaryKey = true, .YqlType = NScheme::TTypeInfo(NScheme::NTypeIds::Uint8) };
        auto first = Uint8Chunk({ 1 }, { 0 });
        auto second = Uint8Chunk({ 7 }, { 0 });
        auto third = Uint8Chunk({ 3 }, { 0 });
        CheckChunks({ first, second, third }, { "1", "7", "3" }, spec);
    }

    Y_UNIT_TEST(Uint64PrimaryKeyTwoChunks) {
        TColumnSpec spec{ .IsPrimaryKey = true, .YqlType = NScheme::TTypeInfo(NScheme::NTypeIds::Uint64) };
        const ui64 aboveSigned = 9223372036854775809ull;
        const ui64 maxUint64 = 18446744073709551615ull;
        auto first = Uint64Chunk({ 100, aboveSigned }, { 0, 1 });
        auto second = Uint64Chunk({ maxUint64, 100 }, { 0, 1 });
        CheckChunks({ first, second }, { "100", "9223372036854775809", "18446744073709551615", "100" }, spec);
    }

    Y_UNIT_TEST(Int32PayloadTwoChunks) {
        TColumnSpec spec{ .YqlType = NScheme::TTypeInfo(NScheme::NTypeIds::Int32) };
        auto first = Int32Chunk({ 20, 0 }, { 0, 1 });
        auto second = Int32Chunk({ -5, 20 }, { 0, 1 });
        CheckChunks({ first, second }, { "20", "0", "-5", "20" }, spec);
    }

    Y_UNIT_TEST(NullInSecondChunk) {
        auto first = Utf8Chunk({ "trunk" }, { 0 });
        auto second = Utf8Chunk({ "releases/b" }, { 0, std::nullopt });
        CheckChunks({ first, second }, { "trunk", "releases/b", std::nullopt });
    }

    Y_UNIT_TEST(MultiChunkPlainUtf8ToDictionary) {
        auto first = std::make_shared<TTrivialArray>(std::make_shared<arrow::StringScalar>("alpha value from first chunk"));
        auto second = std::make_shared<TTrivialArray>(std::make_shared<arrow::StringScalar>("bravo value from second chunk"));
        auto third = std::make_shared<TTrivialArray>(std::make_shared<arrow::StringScalar>("charlie value from third chunk"));
        CheckChunks(
            { first, second, third }, { "alpha value from first chunk", "bravo value from second chunk", "charlie value from third chunk" });
    }
}

}   // namespace NKikimr::NOlap::NCompaction
