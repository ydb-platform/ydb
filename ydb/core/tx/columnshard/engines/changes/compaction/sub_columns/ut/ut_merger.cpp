#include <ydb/core/formats/arrow/accessor/composite/accessor.h>
#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/accessor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/constructor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/settings.h>
#include <ydb/core/tx/columnshard/counters/indexation.h>
#include <ydb/core/tx/columnshard/engines/changes/compaction/abstract/merger.h>
#include <ydb/core/tx/columnshard/engines/changes/compaction/common/context.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/snapshot_scheme.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/array_binary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/record_batch.h>
#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/types/binary_json/read.h>
#include <yql/essentials/types/binary_json/write.h>

// Reproduces the compaction crash where the sub-columns merger deduces a native scalar value type from
// only the first chunk of a multi-chunk source. When a key's scalar type differs between chunks of the
// same source, the merged column is stamped with the first chunk's type (e.g. String) yet the builder
// stores re-encoded BinaryJson bytes for the diverging chunk.
Y_UNIT_TEST_SUITE(SubColumnsCompaction) {
    using namespace NKikimr;
    using namespace NKikimr::NOlap;
    using namespace NKikimr::NOlap::NCompaction;
    using namespace NKikimr::NArrow::NAccessor;
    using namespace NKikimr::NArrow::NAccessor::NSubColumns;

    TSettings MakeSettings() {
        TSettings s(20, 1024, 50u * 1024 * 1024, 0.0, TDataAdapterContainer::GetDefault(), 0.0);
        s.SetEnableNativeColumns(true);
        return s;
    }

    std::shared_ptr<TSubColumnsArray> BuildChunk(const std::vector<TString>& jsons, const TSettings& settings) {
        TTrivialArray::TPlainBuilder<arrow::BinaryType> b;
        for (ui32 i = 0; i < jsons.size(); ++i) {
            auto v = NBinaryJson::SerializeToBinaryJson(jsons[i]);
            auto* bj = std::get_if<NBinaryJson::TBinaryJson>(&v);
            UNIT_ASSERT_C(bj, "cannot serialize " << jsons[i]);
            b.AddRecord(i, std::string_view(bj->data(), bj->size()));
        }
        auto arr = b.Finish(jsons.size());
        return TSubColumnsArray::Make(arr, settings, arr->GetDataType()).DetachResult();
    }

    ISnapshotSchema::TPtr MakeSchema(const TSettings& settings) {
        auto storages = TTestStoragesManager::GetInstance();
        auto cache = std::make_shared<TSchemaObjectsCache>();

        NKikimrSchemeOp::TColumnTableSchema proto;
        *proto.MutableColumns()->Add() = NArrow::NTest::TTestColumn("pk", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)).CreateColumn(1);

        auto dataCol = NArrow::NTest::TTestColumn("data", NScheme::TTypeInfo(NScheme::NTypeIds::JsonDocument)).CreateColumn(2);
        auto* dac = dataCol.MutableDataAccessorConstructor();
        dac->SetClassName(TConstructor::GetClassNameStatic());
        *dac->MutableSubColumns()->MutableSettings() = settings.SerializeToProto();
        *proto.MutableColumns()->Add() = dataCol;

        proto.AddKeyColumnNames("pk");
        proto.SetVersion(1);

        auto info = TIndexInfo::BuildFromProto(1, proto, storages, cache);
        UNIT_ASSERT(info);
        return std::make_shared<TSnapshotSchema>(cache->GetOrInsertIndexInfo(std::move(*info)), TSnapshot(1, 1));
    }

    // Render each stored BinaryJson document as text. For the corrupt portion this will trigger rendering
    // of incorrectly labeled binary data.
    TString RenderDocs(const std::shared_ptr<IChunkedArray>& arr) {
        auto ca = arr->GetChunkedArray();
        TStringBuilder out;
        for (int c = 0; c < ca->num_chunks(); ++c) {
            const auto& bin = static_cast<const arrow::BinaryArray&>(*ca->chunk(c));
            for (i64 i = 0; i < bin.length(); ++i) {
                if (bin.IsNull(i)) {
                    out << "null;";
                    continue;
                }
                const auto view = bin.GetView(i);
                out << NBinaryJson::SerializeToJson(TStringBuf(view.data(), view.size())) << ";";
            }
        }
        return out;
    }

    std::shared_ptr<TSubColumnsArray> MergeChunks(const std::vector<std::shared_ptr<TSubColumnsArray>>& chunks, const TSettings& settings) {
        NArrow::NAccessor::TCompositeChunkedArray::TBuilder cb(chunks.front()->GetDataType());
        ui32 total = 0;
        for (const auto& chunk : chunks) {
            cb.AddChunk(chunk);
            total += chunk->GetRecordsCount();
        }
        std::vector<std::shared_ptr<IChunkedArray>> inputs = { cb.Finish() };

        const ui32 columnId = 2;
        auto schema = MakeSchema(settings);
        TColumnMergeContext mergeCtx(columnId, schema, 8u * 1024 * 1024, std::nullopt);
        THolder<IColumnMerger> merger = IColumnMerger::TFactory::MakeHolder(TConstructor::GetClassNameStatic(), mergeCtx);
        UNIT_ASSERT(merger);

        TMergingContext mergingCtx({});
        merger->Start(inputs, mergingCtx);

        // Output row i is mapped to row i of the single (0-th) input.
        arrow::UInt16Builder idxB;
        arrow::UInt32Builder recB;
        for (ui32 i = 0; i < total; ++i) {
            UNIT_ASSERT(idxB.Append(0).ok());
            UNIT_ASSERT(recB.Append(i).ok());
        }
        auto pkSchema = arrow::schema({ arrow::field(IColumnMerger::PortionIdFieldName, arrow::uint16()),
            arrow::field(IColumnMerger::PortionRecordIndexFieldName, arrow::uint32()) });
        auto pkBatch = arrow::RecordBatch::Make(pkSchema, total, { idxB.Finish().ValueOrDie(), recB.Finish().ValueOrDie() });

        TMergingChunkContext chunkCtxOwner(pkBatch);
        NColumnShard::TIndexationCounters counters("Compaction");
        TChunkMergeContext chunkCtx(counters, chunkCtxOwner.Slice(0, total));
        auto result = merger->Execute(chunkCtx, mergingCtx);
        UNIT_ASSERT_VALUES_EQUAL(result.GetChunks().size(), 1);

        auto loader = schema->GetIndexInfo().GetColumnLoaderVerified(columnId);
        return std::static_pointer_cast<TSubColumnsArray>(loader->ApplyVerified(result.GetChunks()[0]->GetData(), total));
    }

    Y_UNIT_TEST(MultiChunkDivergentScalarType) {
        const auto settings = MakeSettings();

        const std::vector<TString> docs0 = { R"({"a":"xxxx"})", R"({"a":"yyyy"})", R"({"a":"zzzz"})", R"({"a":"wwww"})" };
        const std::vector<TString> docs1 = { R"({"a":1})", R"({"a":2})", R"({"a":3})", R"({"a":4})" };

        auto chunk0 = BuildChunk(docs0, settings);
        auto chunk1 = BuildChunk(docs1, settings);
        UNIT_ASSERT_VALUES_EQUAL(chunk0->GetColumnsData().GetStats().GetColumnsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL_C((ui32)chunk0->GetColumnsData().GetStats().GetValueType(0), (ui32)EValueType::String,
            "chunk0 key 'a' must be a native String column");
        UNIT_ASSERT_VALUES_EQUAL_C((ui32)chunk1->GetColumnsData().GetStats().GetValueType(0), (ui32)EValueType::Double,
            "chunk1 key 'a' must be a native Double column");

        auto merged = MergeChunks({ chunk0, chunk1 }, settings);

        // The merged portion must round-trip to the input documents.
        const TString expected =
            RenderDocs(BuildChunk({ docs0[0], docs0[1], docs0[2], docs0[3], docs1[0], docs1[1], docs1[2], docs1[3] }, settings));
        UNIT_ASSERT_VALUES_EQUAL(RenderDocs(merged), expected);
    }

    Y_UNIT_TEST(DictionaryNativeString) {
        auto settings = MakeSettings();
        settings.SetDictionaryUniqueFraction(1.0);
        const std::vector<TString> docs = { R"({"a":"xxxx"})", R"({"a":"xxxx"})", R"({"a":"yyyy"})", R"({"a":"yyyy"})" };
        auto chunk = BuildChunk(docs, settings);

        auto merged = MergeChunks({ chunk }, settings);
        const auto& stats = merged->GetColumnsData().GetStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.GetAccessorType(0), IChunkedArray::EType::Dictionary);
        UNIT_ASSERT_VALUES_EQUAL(RenderDocs(merged), RenderDocs(BuildChunk(docs, settings)));
    }

    Y_UNIT_TEST(DictionaryNativeStringWithNulls) {
        auto settings = MakeSettings();
        settings.SetDictionaryUniqueFraction(1.0);
        const std::vector<TString> docs = { R"({"a":"xxxx"})", "{}", R"({"a":"yyyy"})", "{}" };
        auto merged = MergeChunks({ BuildChunk(docs, settings) }, settings);
        const auto& stats = merged->GetColumnsData().GetStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.GetAccessorType(0), IChunkedArray::EType::Dictionary);

        auto path = merged->GetPathAccessor(ParseJsonPath("$.a").DetachResult(), docs.size()).DetachResult();
        TStringBuilder values;
        path->VisitValues([&](const std::optional<TStringBuf>& value) {
            values << (value ? *value : TStringBuf("<null>")) << ';';
        });
        UNIT_ASSERT_VALUES_EQUAL(values, "xxxx;<null>;yyyy;<null>;");
        UNIT_ASSERT_VALUES_EQUAL(RenderDocs(merged), RenderDocs(BuildChunk(docs, settings)));
    }

    // Bug-triggering scenario:
    // Source portions expose an ancestor and its child as separated columns.
    // The unselected path must move to Others in merged portion; it must never be remapped to the selected path.
    Y_UNIT_TEST(ChildAndAncestorPathMix) {
        auto settings = MakeSettings();
        settings.SetColumnsLimit(1);
        const std::vector<TString> ancestorDocs = {
            R"({"a":["xxxxxxxxxxxxxxxx"]})",
            R"({"a":["yyyyyyyyyyyyyyyy"]})",
        };
        const std::vector<TString> childDocs = {
            R"({"a":{"b":1}})",
            R"({"a":{"b":2}})",
        };

        {
            auto merged = MergeChunks({ BuildChunk(ancestorDocs, settings), BuildChunk(childDocs, settings) }, settings);
            const auto& stats = merged->GetColumnsData().GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetColumnsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetColumnNameString(0), R"("a")");
            UNIT_ASSERT_VALUES_EQUAL(
                RenderDocs(merged), R"({"a":["xxxxxxxxxxxxxxxx"]};{"a":["yyyyyyyyyyyyyyyy"]};{"a":{"b":1}};{"a":{"b":2}};)");
        }

        const std::vector<TString> scalarAncestorDocs = {
            R"({"a":1})",
            R"({"a":2})",
        };
        const std::vector<TString> largeChildDocs = {
            R"({"a":{"b":"xxxxxxxxxxxxxxxx"}})",
            R"({"a":{"b":"yyyyyyyyyyyyyyyy"}})",
        };

        {
            auto merged = MergeChunks({ BuildChunk(scalarAncestorDocs, settings), BuildChunk(largeChildDocs, settings) }, settings);
            const auto& stats = merged->GetColumnsData().GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetColumnsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetColumnNameString(0), R"("a"."b")");
            UNIT_ASSERT_VALUES_EQUAL(RenderDocs(merged), R"({"a":1};{"a":2};{"a":{"b":"xxxxxxxxxxxxxxxx"}};{"a":{"b":"yyyyyyyyyyyyyyyy"}};)");
        }
    }

    Y_UNIT_TEST(PromotesOthersKeyToSelectedColumn) {
        auto settings = MakeSettings();
        settings.SetColumnsLimit(1);
        // "b" is selected in the source, leaving "a" in Others; larger aggregate "a" is selected after merging.
        const TString largeA(128, 'a');
        const TString mediumB(64, 'b');
        const std::vector<TString> othersDocs = {
            TStringBuilder() << R"({"a":1,"b":")" << mediumB << R"("})",
            TStringBuilder() << R"({"a":2,"b":")" << mediumB << R"("})",
        };
        const std::vector<TString> columnDocs = {
            TStringBuilder() << R"({"a":")" << largeA << R"("})",
            TStringBuilder() << R"({"a":")" << largeA << R"("})",
        };

        auto othersChunk = BuildChunk(othersDocs, settings);
        UNIT_ASSERT_VALUES_EQUAL(othersChunk->GetColumnsData().GetStats().GetColumnNameString(0), R"("b")");
        UNIT_ASSERT_VALUES_EQUAL(othersChunk->GetOthersData().GetStats().GetColumnNameString(0), R"("a")");

        auto merged = MergeChunks({ othersChunk, BuildChunk(columnDocs, settings) }, settings);
        UNIT_ASSERT_VALUES_EQUAL(merged->GetColumnsData().GetStats().GetColumnNameString(0), R"("a")");
        UNIT_ASSERT_VALUES_EQUAL(
            RenderDocs(merged), RenderDocs(BuildChunk({ othersDocs[0], othersDocs[1], columnDocs[0], columnDocs[1] }, settings)));
    }

    Y_UNIT_TEST(KeepsQuotedAndNestedNamesDistinct) {
        auto settings = MakeSettings();
        settings.SetColumnsLimit(1);
        // "z" is selected in the source, leaving flat "a.b" in Others; larger nested "a"."b" is selected after merging.
        const TString largeB(128, 'b');
        const TString mediumZ(64, 'z');
        const std::vector<TString> flatDocs = {
            TStringBuilder() << R"({"a.b":1,"z":")" << mediumZ << R"("})",
            TStringBuilder() << R"({"a.b":2,"z":")" << mediumZ << R"("})",
        };
        const std::vector<TString> nestedDocs = {
            TStringBuilder() << R"({"a":{"b":")" << largeB << R"("}})",
            TStringBuilder() << R"({"a":{"b":")" << largeB << R"("}})",
        };

        auto flatChunk = BuildChunk(flatDocs, settings);
        UNIT_ASSERT_VALUES_EQUAL(flatChunk->GetColumnsData().GetStats().GetColumnNameString(0), R"("z")");
        UNIT_ASSERT_VALUES_EQUAL(flatChunk->GetOthersData().GetStats().GetColumnNameString(0), R"("a.b")");

        auto merged = MergeChunks({ flatChunk, BuildChunk(nestedDocs, settings) }, settings);
        UNIT_ASSERT_VALUES_EQUAL(merged->GetColumnsData().GetStats().GetColumnNameString(0), R"("a"."b")");
        UNIT_ASSERT_VALUES_EQUAL(
            RenderDocs(merged), RenderDocs(BuildChunk({ flatDocs[0], flatDocs[1], nestedDocs[0], nestedDocs[1] }, settings)));
    }

    bool StatsContain(const TDictStats& stats, const std::string_view name) {
        for (ui32 i = 0; i < stats.GetColumnsCount(); ++i) {
            if (stats.GetColumnName(i) == name) {
                return true;
            }
        }
        return false;
    }

    // "big" is large enough to fill a 5% others budget by itself. Each "tinyN" is present on every row but its
    // total is smaller than "rare", which occurs on a single row.
    std::vector<TString> BuildQuotaDocs() {
        const ui32 rows = 20;
        const ui32 tinyKeys = 30;
        const TString big(20000, 'x');
        const TString rare(2000, 'r');
        std::vector<TString> docs;
        docs.reserve(rows);
        for (ui32 row = 0; row < rows; ++row) {
            TStringBuilder json;
            json << "{\"big\":\"" << big << "\"";
            for (ui32 key = 0; key < tinyKeys; ++key) {
                json << ",\"tiny" << key << "\":\"t\"";
            }
            if (row == 0) {
                json << ",\"rare\":\"" << rare << "\"";
            }
            json << "}";
            docs.emplace_back(json);
        }
        return docs;
    }

    ui32 StatsSize(const TDictStats& stats, const std::string_view name) {
        for (ui32 i = 0; i < stats.GetColumnsCount(); ++i) {
            if (stats.GetColumnName(i) == name) {
                return stats.GetColumnSize(i);
            }
        }
        return Max<ui32>();
    }

    void AssertKeyPlace(const std::shared_ptr<TSubColumnsArray>& arr, const std::string_view name, const bool expectColumn) {
        const bool inColumns = StatsContain(arr->GetColumnsData().GetStats(), name);
        const bool inOthers = StatsContain(arr->GetOthersData().GetStats(), name);
        if (expectColumn) {
            UNIT_ASSERT_C(inColumns && !inOthers, TStringBuilder() << name << " columns=" << inColumns << " others=" << inOthers);
        } else {
            UNIT_ASSERT_C(!inColumns && inOthers, TStringBuilder() << name << " columns=" << inColumns << " others=" << inOthers);
        }
    }

    // Fraction 0 takes every positive-sized key until COLUMNS_LIMIT, so the longer rare key stays a column
    // even though each tiny key is present on every row.
    Y_UNIT_TEST(FractionZeroKeepsRareKeyDespiteSmallerFrequentKeys) {
        auto settings = MakeSettings();
        settings.SetOthersAllowedFraction(0.0);
        settings.SetSparsedDetectorKff(0);
        settings.SetColumnsLimit(8192);
        const auto docs = BuildQuotaDocs();

        auto built = BuildChunk(docs, settings);
        AssertKeyPlace(built, R"("big")", true);
        AssertKeyPlace(built, R"("tiny0")", true);
        AssertKeyPlace(built, R"("rare")", true);
        UNIT_ASSERT_VALUES_EQUAL(built->GetOthersData().GetStats().GetColumnsCount(), 0);

        auto merged = MergeChunks({ built }, settings);
        AssertKeyPlace(merged, R"("big")", true);
        AssertKeyPlace(merged, R"("tiny0")", true);
        AssertKeyPlace(merged, R"("rare")", true);
        UNIT_ASSERT_VALUES_EQUAL(merged->GetOthersData().GetStats().GetColumnsCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(RenderDocs(merged), RenderDocs(built));
    }

    // Once the byte quota is full, kff 0 rescues nobody: a key on every row still goes to others.
    // kff 20 rescues that frequent key and leaves the rarer, larger key in others.
    Y_UNIT_TEST(ByteQuotaSendsLargerRareKeyToOthersWhenFrequentKeysFit) {
        const auto docs = BuildQuotaDocs();

        auto dropped = MakeSettings();
        dropped.SetOthersAllowedFraction(0.05);
        dropped.SetSparsedDetectorKff(0);
        dropped.SetColumnsLimit(8192);
        auto droppedChunk = BuildChunk(docs, dropped);
        AssertKeyPlace(droppedChunk, R"("big")", true);
        AssertKeyPlace(droppedChunk, R"("tiny0")", false);
        AssertKeyPlace(droppedChunk, R"("rare")", false);
        auto droppedMerged = MergeChunks({ droppedChunk }, dropped);
        AssertKeyPlace(droppedMerged, R"("big")", true);
        AssertKeyPlace(droppedMerged, R"("tiny0")", false);
        AssertKeyPlace(droppedMerged, R"("rare")", false);

        auto rescued = MakeSettings();
        rescued.SetOthersAllowedFraction(0.05);
        rescued.SetSparsedDetectorKff(20);
        rescued.SetColumnsLimit(8192);
        auto rescuedChunk = BuildChunk(docs, rescued);
        AssertKeyPlace(rescuedChunk, R"("big")", true);
        AssertKeyPlace(rescuedChunk, R"("tiny0")", true);
        AssertKeyPlace(rescuedChunk, R"("rare")", false);
        UNIT_ASSERT_C(StatsSize(rescuedChunk->GetOthersData().GetStats(), R"("rare")") >
                          StatsSize(rescuedChunk->GetColumnsData().GetStats(), R"("tiny0")"),
            TStringBuilder() << "rare=" << StatsSize(rescuedChunk->GetOthersData().GetStats(), R"("rare")")
                             << " tiny0=" << StatsSize(rescuedChunk->GetColumnsData().GetStats(), R"("tiny0")"));
        auto rescuedMerged = MergeChunks({ rescuedChunk }, rescued);
        AssertKeyPlace(rescuedMerged, R"("big")", true);
        AssertKeyPlace(rescuedMerged, R"("tiny0")", true);
        AssertKeyPlace(rescuedMerged, R"("rare")", false);

        auto promoted = MakeSettings();
        promoted.SetOthersAllowedFraction(0.0);
        promoted.SetSparsedDetectorKff(0);
        promoted.SetColumnsLimit(8192);
        auto promotedMerged = MergeChunks({ rescuedChunk }, promoted);
        AssertKeyPlace(promotedMerged, R"("big")", true);
        AssertKeyPlace(promotedMerged, R"("tiny0")", true);
        AssertKeyPlace(promotedMerged, R"("rare")", true);
        UNIT_ASSERT_VALUES_EQUAL(promotedMerged->GetOthersData().GetStats().GetColumnsCount(), 0);
    }

    // Each input is built with fraction 0, so it has no others. Compaction classifies the union of keys once.
    // Keys past ColumnsLimit become others even though every source stored them as columns.
    Y_UNIT_TEST(CompactionIntroducesOthersPastColumnsLimit) {
        auto inputSettings = MakeSettings();
        inputSettings.SetOthersAllowedFraction(0.0);
        inputSettings.SetSparsedDetectorKff(0);
        inputSettings.SetColumnsLimit(8192);

        const std::vector<TString> docs = {
            TStringBuilder() << R"({"a":")" << TString(100, 'a') << R"(","b":")" << TString(40, 'b') << R"(","c":")" << TString(10, 'c')
                             << R"(","d":"d","e":"e"})",
            R"({"a":"a","b":"b","c":"c","e":"e"})",
            R"({"a":"a","b":"b","c":"c","e":"e"})",
            R"({"a":"a","b":"b","c":"c","e":"e"})",
        };
        auto first = BuildChunk(docs, inputSettings);
        auto second = BuildChunk(docs, inputSettings);
        UNIT_ASSERT_VALUES_EQUAL(first->GetOthersData().GetStats().GetColumnsCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(second->GetOthersData().GetStats().GetColumnsCount(), 0);

        auto kept = inputSettings;
        auto keptMerged = MergeChunks({ first, second }, kept);
        for (const char* name : { R"("a")", R"("b")", R"("c")", R"("d")", R"("e")" }) {
            AssertKeyPlace(keptMerged, name, true);
        }
        UNIT_ASSERT_VALUES_EQUAL(keptMerged->GetOthersData().GetStats().GetColumnsCount(), 0);

        auto limited = inputSettings;
        limited.SetColumnsLimit(3);
        auto limitedMerged = MergeChunks({ first, second }, limited);
        AssertKeyPlace(limitedMerged, R"("a")", true);
        AssertKeyPlace(limitedMerged, R"("b")", true);
        AssertKeyPlace(limitedMerged, R"("c")", true);
        AssertKeyPlace(limitedMerged, R"("d")", false);
        AssertKeyPlace(limitedMerged, R"("e")", false);
        UNIT_ASSERT_VALUES_EQUAL(limitedMerged->GetColumnsData().GetStats().GetColumnsCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(limitedMerged->GetOthersData().GetStats().GetColumnsCount(), 2);
    }

    // Several portions each fit into ColumnsLimit and therefore have no others. Their key union does not.
    // Compaction classifies that union once, so the smallest keys of the pile become others.
    Y_UNIT_TEST(ManyPortionsExceedColumnsLimit) {
        auto inputSettings = MakeSettings();
        inputSettings.SetOthersAllowedFraction(0.0);
        inputSettings.SetSparsedDetectorKff(0);
        inputSettings.SetColumnsLimit(8192);

        const ui32 portionCount = 4;
        const ui32 keysPerPortion = 3;
        std::vector<std::shared_ptr<TSubColumnsArray>> portions;
        for (ui32 portion = 0; portion < portionCount; ++portion) {
            const ui32 valueSize = (portionCount - portion) * 10;
            TStringBuilder json;
            json << "{";
            for (ui32 key = 0; key < keysPerPortion; ++key) {
                if (key) {
                    json << ",";
                }
                json << "\"p" << portion << "k" << key << "\":\"" << TString(valueSize, 'a' + portion) << "\"";
            }
            json << "}";
            auto chunk = BuildChunk({ TString(json), TString(json) }, inputSettings);
            UNIT_ASSERT_VALUES_EQUAL(chunk->GetColumnsData().GetStats().GetColumnsCount(), keysPerPortion);
            UNIT_ASSERT_VALUES_EQUAL(chunk->GetOthersData().GetStats().GetColumnsCount(), 0);
            portions.push_back(std::move(chunk));
        }

        auto mergedSettings = inputSettings;
        mergedSettings.SetColumnsLimit(keysPerPortion * 2);
        auto merged = MergeChunks(portions, mergedSettings);
        UNIT_ASSERT_VALUES_EQUAL(merged->GetColumnsData().GetStats().GetColumnsCount(), keysPerPortion * 2);
        UNIT_ASSERT_VALUES_EQUAL(merged->GetOthersData().GetStats().GetColumnsCount(), keysPerPortion * 2);
        AssertKeyPlace(merged, R"("p0k0")", true);
        AssertKeyPlace(merged, R"("p1k0")", true);
        AssertKeyPlace(merged, R"("p2k0")", false);
        AssertKeyPlace(merged, R"("p3k0")", false);
    }
}
