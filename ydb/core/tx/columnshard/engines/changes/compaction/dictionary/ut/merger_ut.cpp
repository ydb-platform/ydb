#include <ydb/core/formats/arrow/accessor/composite/accessor.h>
#include <ydb/core/formats/arrow/accessor/dictionary/accessor.h>
#include <ydb/core/formats/arrow/accessor/dictionary/constructor.h>
#include <ydb/core/tx/columnshard/counters/indexation.h>
#include <ydb/core/tx/columnshard/engines/changes/compaction/abstract/merger.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/snapshot_scheme.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/array_binary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_binary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap::NCompaction {
namespace {

using namespace NArrow::NAccessor;
using TDictionaryConstructor = NArrow::NAccessor::NDictionary::TConstructor;

std::shared_ptr<TDictionaryArray> BuildChunk(
    const std::vector<std::optional<std::string>>& dictionary, const std::vector<std::optional<ui32>>& positions) {
    arrow::StringBuilder dictionaryBuilder;
    for (const auto& value : dictionary) {
        UNIT_ASSERT((value ? dictionaryBuilder.Append(*value) : dictionaryBuilder.AppendNull()).ok());
    }
    arrow::UInt32Builder positionsBuilder;
    for (const auto& position : positions) {
        UNIT_ASSERT((position ? positionsBuilder.Append(*position) : positionsBuilder.AppendNull()).ok());
    }
    return std::make_shared<TDictionaryArray>(dictionaryBuilder.Finish().ValueOrDie(), positionsBuilder.Finish().ValueOrDie());
}

std::shared_ptr<IChunkedArray> BuildInput(const std::vector<std::shared_ptr<IChunkedArray>>& chunks) {
    TCompositeChunkedArray::TBuilder builder(arrow::utf8());
    for (const auto& chunk : chunks) {
        builder.AddChunk(chunk);
    }
    return builder.Finish();
}

ISnapshotSchema::TPtr MakeSchema() {
    auto storages = TTestStoragesManager::GetInstance();
    auto cache = std::make_shared<TSchemaObjectsCache>();
    NKikimrSchemeOp::TColumnTableSchema proto;
    *proto.AddColumns() = NArrow::NTest::TTestColumn("pk", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)).CreateColumn(1);
    auto dataColumn = NArrow::NTest::TTestColumn("data", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8)).CreateColumn(2);
    dataColumn.MutableDataAccessorConstructor()->SetClassName(TDictionaryConstructor::GetClassNameStatic());
    dataColumn.MutableDataAccessorConstructor()->MutableDictionary();
    *proto.AddColumns() = dataColumn;
    proto.AddKeyColumnNames("pk");
    proto.SetVersion(1);
    auto info = TIndexInfo::BuildFromProto(1, proto, storages, cache);
    UNIT_ASSERT(info);
    return std::make_shared<TSnapshotSchema>(cache->GetOrInsertIndexInfo(std::move(*info)), TSnapshot(1, 1));
}

void CheckMerge(const std::vector<std::shared_ptr<IChunkedArray>>& inputs, const std::vector<std::pair<ui16, ui32>>& rows,
    const std::vector<std::optional<std::string>>& expected, const std::vector<ui32>& outputChunkSizes) {
    UNIT_ASSERT_VALUES_EQUAL(rows.size(), expected.size());
    const ui32 columnId = 2;
    auto schema = MakeSchema();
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
        const auto& array = static_cast<const arrow::StringArray&>(*values->chunk(0));
        UNIT_ASSERT_VALUES_EQUAL(array.length(), size);
        for (ui32 i = 0; i < size; ++i) {
            const auto& value = expected.at(offset + i);
            UNIT_ASSERT_VALUES_EQUAL_C(array.IsNull(i), !value.has_value(), "row " << offset + i);
            if (value) {
                UNIT_ASSERT_VALUES_EQUAL_C(array.GetString(i), *value, "row " << offset + i);
            }
        }
        offset += size;
    }
    UNIT_ASSERT_VALUES_EQUAL(offset, expected.size());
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
        auto input = BuildInput({
            BuildInput({ BuildChunk({ "a", "b" }, { 0, 0, 1 }), BuildChunk({ "c" }, { 0, 0 }) }),
            BuildInput({ BuildChunk({ "d", "e", "f" }, { 0, 1, 1, 2 }), BuildChunk({ "g", "h" }, { 0, 0, 1 }) }),
        });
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
}

}   // namespace NKikimr::NOlap::NCompaction
