#include <ydb/core/formats/arrow/accessor/composite/accessor.h>
#include <ydb/core/formats/arrow/accessor/dictionary/accessor.h>
#include <ydb/core/formats/arrow/accessor/dictionary/constructor.h>
#include <ydb/core/tx/columnshard/counters/indexation.h>
#include <ydb/core/tx/columnshard/engines/changes/compaction/abstract/merger.h>
#include <ydb/core/tx/columnshard/engines/changes/compaction/common/context.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/snapshot_scheme.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_binary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/scalar.h>
#include <library/cpp/testing/unittest/registar.h>

#include <optional>

// Each dictionary chunk has its own dictionary. Compaction concatenates them into one remap.
// A stored index is local to its chunk, so chunk N must not be resolved through chunk 0.
Y_UNIT_TEST_SUITE(DictionaryCompaction) {
    using namespace NKikimr;
    using namespace NKikimr::NOlap;
    using namespace NKikimr::NOlap::NCompaction;
    using namespace NKikimr::NArrow::NAccessor;

    struct TColumnSpec {
        bool IsPrimaryKey = false;
        NScheme::TTypeInfo YqlType = NScheme::TTypeInfo(NScheme::NTypeIds::Utf8);
    };

    template <class TDictionaryBuilder, class TValue>
    std::shared_ptr<TDictionaryArray> MakeChunk(const std::vector<TValue>& dictionary, const std::vector<std::optional<ui8>>& indexes) {
        TDictionaryBuilder dictionaryBuilder;
        for (const auto& value : dictionary) {
            UNIT_ASSERT(dictionaryBuilder.Append(value).ok());
        }
        arrow::UInt8Builder indexBuilder;
        for (const auto& index : indexes) {
            if (!index) {
                UNIT_ASSERT(indexBuilder.AppendNull().ok());
                continue;
            }
            UNIT_ASSERT(*index < dictionary.size());
            UNIT_ASSERT(indexBuilder.Append(*index).ok());
        }
        return std::make_shared<TDictionaryArray>(dictionaryBuilder.Finish().ValueOrDie(), indexBuilder.Finish().ValueOrDie());
    }

    std::shared_ptr<TDictionaryArray> Utf8Chunk(const std::vector<std::string>& dictionary, const std::vector<std::optional<ui8>>& indexes) {
        return MakeChunk<arrow::StringBuilder, std::string>(dictionary, indexes);
    }

    std::shared_ptr<TDictionaryArray> Uint8Chunk(const std::vector<ui8>& dictionary, const std::vector<std::optional<ui8>>& indexes) {
        return MakeChunk<arrow::UInt8Builder, ui8>(dictionary, indexes);
    }

    std::shared_ptr<TDictionaryArray> Int32Chunk(const std::vector<i32>& dictionary, const std::vector<std::optional<ui8>>& indexes) {
        return MakeChunk<arrow::Int32Builder, i32>(dictionary, indexes);
    }

    std::shared_ptr<TDictionaryArray> Uint64Chunk(const std::vector<ui64>& dictionary, const std::vector<std::optional<ui8>>& indexes) {
        return MakeChunk<arrow::UInt64Builder, ui64>(dictionary, indexes);
    }

    ISnapshotSchema::TPtr MakeSchema(const TColumnSpec& spec) {
        auto storages = TTestStoragesManager::GetInstance();
        auto cache = std::make_shared<TSchemaObjectsCache>();

        NKikimrSchemeOp::TColumnTableSchema proto;
        ui32 columnId = 1;
        if (!spec.IsPrimaryKey) {
            *proto.MutableColumns()->Add() =
                NArrow::NTest::TTestColumn("pk", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)).CreateColumn(columnId++);
            proto.AddKeyColumnNames("pk");
        }

        auto valueColumn = NArrow::NTest::TTestColumn("value", spec.YqlType).CreateColumn(columnId);
        auto* accessor = valueColumn.MutableDataAccessorConstructor();
        accessor->SetClassName(NDictionary::TConstructor::GetClassNameStatic());
        accessor->MutableDictionary();
        *proto.MutableColumns()->Add() = valueColumn;
        if (spec.IsPrimaryKey) {
            proto.AddKeyColumnNames("value");
        }
        proto.SetVersion(1);

        auto info = TIndexInfo::BuildFromProto(1, proto, storages, cache);
        UNIT_ASSERT(info);
        return std::make_shared<TSnapshotSchema>(cache->GetOrInsertIndexInfo(std::move(*info)), TSnapshot(1, 1));
    }

    TString ScalarText(const std::shared_ptr<arrow::Scalar>& scalar) {
        if (!scalar || !scalar->is_valid) {
            return "null";
        }
        switch (scalar->type->id()) {
            case arrow::Type::STRING:
                return static_cast<const arrow::StringScalar&>(*scalar).value->ToString();
            case arrow::Type::UINT8:
                return ToString(static_cast<const arrow::UInt8Scalar&>(*scalar).value);
            case arrow::Type::INT32:
                return ToString(static_cast<const arrow::Int32Scalar&>(*scalar).value);
            case arrow::Type::UINT64:
                return ToString(static_cast<const arrow::UInt64Scalar&>(*scalar).value);
            default:
                return scalar->ToString();
        }
    }

    // portions[i] is one input. Its chunks are stored one after another, each with its own dictionary.
    // `order` picks (portion, record-inside-portion) for the output. Empty order keeps the stored order.
    TString MergePortions(const std::vector<std::vector<std::shared_ptr<TDictionaryArray>>>& portions, const TColumnSpec& spec,
        const std::vector<std::pair<ui16, ui32>>& order = {}) {
        std::vector<std::shared_ptr<IChunkedArray>> inputs;
        std::vector<ui32> portionRows;
        for (const auto& chunks : portions) {
            UNIT_ASSERT(!chunks.empty());
            NArrow::NAccessor::TCompositeChunkedArray::TBuilder builder(chunks.front()->GetDataType());
            ui32 rows = 0;
            for (const auto& chunk : chunks) {
                builder.AddChunk(chunk);
                rows += chunk->GetRecordsCount();
            }
            inputs.push_back(builder.Finish());
            portionRows.push_back(rows);
        }

        std::vector<std::pair<ui16, ui32>> sequence = order;
        if (sequence.empty()) {
            for (ui16 portion = 0; portion < portions.size(); ++portion) {
                for (ui32 record = 0; record < portionRows[portion]; ++record) {
                    sequence.emplace_back(portion, record);
                }
            }
        }

        auto schema = MakeSchema(spec);
        const ui32 columnId = spec.IsPrimaryKey ? 1 : 2;
        TColumnMergeContext mergeContext(columnId, schema, 8u * 1024 * 1024, std::nullopt);
        THolder<IColumnMerger> merger = IColumnMerger::TFactory::MakeHolder(NDictionary::TConstructor::GetClassNameStatic(), mergeContext);
        UNIT_ASSERT(merger);

        TMergingContext mergingContext({});
        merger->Start(inputs, mergingContext);

        arrow::UInt16Builder portionIds;
        arrow::UInt32Builder recordIndexes;
        for (const auto& [portion, record] : sequence) {
            UNIT_ASSERT(portion < portionRows.size());
            UNIT_ASSERT(record < portionRows[portion]);
            UNIT_ASSERT(portionIds.Append(portion).ok());
            UNIT_ASSERT(recordIndexes.Append(record).ok());
        }
        auto pkSchema = arrow::schema({ arrow::field(IColumnMerger::PortionIdFieldName, arrow::uint16()),
            arrow::field(IColumnMerger::PortionRecordIndexFieldName, arrow::uint32()) });
        auto pkBatch =
            arrow::RecordBatch::Make(pkSchema, sequence.size(), { portionIds.Finish().ValueOrDie(), recordIndexes.Finish().ValueOrDie() });

        TMergingChunkContext chunkContextOwner(pkBatch);
        NColumnShard::TIndexationCounters counters("Compaction");
        TChunkMergeContext chunkContext(counters, chunkContextOwner.Slice(0, sequence.size()));
        auto result = merger->Execute(chunkContext, mergingContext);
        UNIT_ASSERT_VALUES_EQUAL(result.GetChunks().size(), 1);

        auto restored = schema->GetIndexInfo().GetColumnLoaderVerified(columnId)->ApplyVerified(
            result.GetChunks()[0]->GetData(), sequence.size(), std::nullopt, result.GetChunks()[0]->GetAdditionalAccessorDataOptional());
        TStringBuilder values;
        for (ui32 i = 0; i < restored->GetRecordsCount(); ++i) {
            values << ScalarText(restored->GetScalar(i)) << ";";
        }
        return values;
    }

    TString MergeChunks(const std::vector<std::shared_ptr<TDictionaryArray>>& chunks, const TColumnSpec& spec) {
        return MergePortions({ chunks }, spec);
    }

    Y_UNIT_TEST(PayloadTwoChunks) {
        auto first = Utf8Chunk({ "trunk", "releases/a" }, { 0, 1 });
        auto second = Utf8Chunk({ "releases/b", "trunk" }, { 0, 1 });
        UNIT_ASSERT_VALUES_EQUAL(MergeChunks({ first, second }, {}), "trunk;releases/a;releases/b;trunk;");
    }

    Y_UNIT_TEST(PrimaryKeyTwoChunks) {
        auto first = Utf8Chunk({ "trunk", "releases/a" }, { 0, 1 });
        auto second = Utf8Chunk({ "releases/b", "trunk" }, { 0, 1 });
        UNIT_ASSERT_VALUES_EQUAL(MergeChunks({ first, second }, { .IsPrimaryKey = true }), "trunk;releases/a;releases/b;trunk;");
    }

    Y_UNIT_TEST(PayloadThreeChunksIndexZero) {
        auto first = Utf8Chunk({ "a" }, { 0 });
        auto second = Utf8Chunk({ "b" }, { 0 });
        auto third = Utf8Chunk({ "c" }, { 0 });
        UNIT_ASSERT_VALUES_EQUAL(MergeChunks({ first, second, third }, {}), "a;b;c;");
    }

    Y_UNIT_TEST(PrimaryKeyThreeChunksIndexZero) {
        auto first = Utf8Chunk({ "a" }, { 0 });
        auto second = Utf8Chunk({ "b" }, { 0 });
        auto third = Utf8Chunk({ "c" }, { 0 });
        UNIT_ASSERT_VALUES_EQUAL(MergeChunks({ first, second, third }, { .IsPrimaryKey = true }), "a;b;c;");
    }

    Y_UNIT_TEST(SingleChunkStaysIntact) {
        auto chunk = Utf8Chunk({ "linux-left", "linux-right" }, { 1, 0, 1 });
        UNIT_ASSERT_VALUES_EQUAL(MergeChunks({ chunk }, {}), "linux-right;linux-left;linux-right;");
    }

    Y_UNIT_TEST(RepeatedIndexInsideChunk) {
        auto first = Utf8Chunk({ "trunk", "releases/a" }, { 0, 0, 1 });
        auto second = Utf8Chunk({ "releases/b" }, { 0, 0 });
        UNIT_ASSERT_VALUES_EQUAL(MergeChunks({ first, second }, {}), "trunk;trunk;releases/a;releases/b;releases/b;");
    }

    Y_UNIT_TEST(SameTextDifferentLocalIndex) {
        // "a" is index 1 in the first chunk and index 0 in the second. Both rows must stay "a".
        auto first = Utf8Chunk({ "b", "a" }, { 1 });
        auto second = Utf8Chunk({ "a", "b" }, { 0 });
        UNIT_ASSERT_VALUES_EQUAL(MergeChunks({ first, second }, { .IsPrimaryKey = true }), "a;a;");
    }

    Y_UNIT_TEST(HighIndexInLaterChunk) {
        auto first = Utf8Chunk({ "only" }, { 0 });
        auto second = Utf8Chunk({ "x", "y", "z" }, { 2, 0 });
        UNIT_ASSERT_VALUES_EQUAL(MergeChunks({ first, second }, {}), "only;z;x;");
    }

    Y_UNIT_TEST(LaterChunkEmittedFirst) {
        auto first = Utf8Chunk({ "trunk" }, { 0, 0 });
        auto second = Utf8Chunk({ "releases/b" }, { 0 });
        // Record 2 is the only row of the second chunk. It must not be read as "trunk".
        // The column iterator can only move forward, so the later chunk is reached after record 0.
        UNIT_ASSERT_VALUES_EQUAL(MergePortions({ { first, second } }, {}, { { 0, 0 }, { 0, 2 } }), "trunk;releases/b;");
    }

    Y_UNIT_TEST(TwoPortionsOneChunkEach) {
        auto left = Utf8Chunk({ "trunk" }, { 0 });
        auto right = Utf8Chunk({ "releases/b" }, { 0 });
        UNIT_ASSERT_VALUES_EQUAL(MergePortions({ { left }, { right } }, { .IsPrimaryKey = true }), "trunk;releases/b;");
    }

    Y_UNIT_TEST(TwoPortionsEachWithTwoChunks) {
        auto left0 = Utf8Chunk({ "L0" }, { 0 });
        auto left1 = Utf8Chunk({ "L1" }, { 0 });
        auto right0 = Utf8Chunk({ "R0" }, { 0 });
        auto right1 = Utf8Chunk({ "R1" }, { 0 });
        // Each portion is read forward: its second chunk (local index 0) must stay L1 / R1.
        UNIT_ASSERT_VALUES_EQUAL(
            MergePortions({ { left0, left1 }, { right0, right1 } }, {}, { { 0, 0 }, { 1, 0 }, { 0, 1 }, { 1, 1 } }), "L0;R0;L1;R1;");
    }

    Y_UNIT_TEST(Uint8PayloadTwoChunks) {
        TColumnSpec spec{ .YqlType = NScheme::TTypeInfo(NScheme::NTypeIds::Uint8) };
        auto first = Uint8Chunk({ 1, 2 }, { 0, 1 });
        auto second = Uint8Chunk({ 9, 1 }, { 0, 1 });
        UNIT_ASSERT_VALUES_EQUAL(MergeChunks({ first, second }, spec), "1;2;9;1;");
    }

    Y_UNIT_TEST(Uint8PrimaryKeyTwoChunks) {
        TColumnSpec spec{ .IsPrimaryKey = true, .YqlType = NScheme::TTypeInfo(NScheme::NTypeIds::Uint8) };
        auto first = Uint8Chunk({ 1 }, { 0 });
        auto second = Uint8Chunk({ 7 }, { 0 });
        auto third = Uint8Chunk({ 3 }, { 0 });
        UNIT_ASSERT_VALUES_EQUAL(MergeChunks({ first, second, third }, spec), "1;7;3;");
    }

    Y_UNIT_TEST(Uint64PrimaryKeyTwoChunks) {
        // KIKIMR-27859: Uint64 primary key, several chunks. Index 0 is 100 in the first chunk and the max uint64 in the second.
        TColumnSpec spec{ .IsPrimaryKey = true, .YqlType = NScheme::TTypeInfo(NScheme::NTypeIds::Uint64) };
        const ui64 aboveSigned = 9223372036854775809ull;
        const ui64 maxUint64 = 18446744073709551615ull;
        auto first = Uint64Chunk({ 100, aboveSigned }, { 0, 1 });
        auto second = Uint64Chunk({ maxUint64, 100 }, { 0, 1 });
        UNIT_ASSERT_VALUES_EQUAL(MergeChunks({ first, second }, spec), "100;9223372036854775809;18446744073709551615;100;");
    }

    Y_UNIT_TEST(Int32PayloadTwoChunks) {
        TColumnSpec spec{ .YqlType = NScheme::TTypeInfo(NScheme::NTypeIds::Int32) };
        auto first = Int32Chunk({ 20, 0 }, { 0, 1 });
        auto second = Int32Chunk({ -5, 20 }, { 0, 1 });
        UNIT_ASSERT_VALUES_EQUAL(MergeChunks({ first, second }, spec), "20;0;-5;20;");
    }

    Y_UNIT_TEST(NullInSecondChunk) {
        auto first = Utf8Chunk({ "trunk" }, { 0 });
        auto second = Utf8Chunk({ "releases/b" }, { 0, std::nullopt });
        UNIT_ASSERT_VALUES_EQUAL(MergeChunks({ first, second }, {}), "trunk;releases/b;null;");
    }
}
