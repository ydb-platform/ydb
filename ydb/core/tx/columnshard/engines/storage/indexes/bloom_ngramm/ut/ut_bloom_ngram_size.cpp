#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/local_indexes/bloom/const.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/columnshard/engines/scheme/objects_cache.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/snapshot_scheme.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/column.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/data.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bits_storage/abstract.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bloom_ngramm/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/default.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_binary.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap::NTest {

namespace {

constexpr ui32 ValueColumnId = 2;
<<<<<<< HEAD:ydb/core/tx/columnshard/engines/ut/ut_bloom_ngram_size.cpp
=======
constexpr ui32 NgramIndexId = 1001;
constexpr double FalsePositiveProbability = 0.01;

std::shared_ptr<NIndexes::NBloomNGramm::TIndexMeta> MakeBloom(const ui32 indexId, const TString& name, const ui32 ngramSize,
    const bool caseSensitive, const double falsePositiveProbability = FalsePositiveProbability) {
    NLocalIndex::NBloom::TRequestSettings request;
    request.NGrammSize = ngramSize;
    request.CaseSensitive = caseSensitive;
    request.FalsePositiveProbability = falsePositiveProbability;
    return std::make_shared<NIndexes::NBloomNGramm::TIndexMeta>(indexId, name, IStoragesManager::DefaultStorageId, false, ValueColumnId,
        NIndexes::TReadDataExtractorContainer(std::make_shared<NIndexes::TDefaultDataExtractor>()),
        NIndexes::IBitsStorageConstructor::GetDefault(), request);
}
>>>>>>> 5101246e784 (YDBBUGS-1415: Rebuild incompatible bloom index chunks (#58401)):ydb/core/tx/columnshard/engines/storage/indexes/bloom_ngramm/ut/ut_bloom_ngram_size.cpp

ISnapshotSchema::TPtr MakeSchema() {
    NKikimrSchemeOp::TColumnTableSchema proto;
    const NArrow::NTest::TTestColumn pk("pk", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64));
    const NArrow::NTest::TTestColumn value("value", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8));
    *proto.MutableColumns()->Add() = pk.CreateColumn(1);
    *proto.MutableColumns()->Add() = value.CreateColumn(ValueColumnId);
    proto.AddKeyColumnNames("pk");
    proto.SetVersion(1);
    proto.MutableOptions()->MutableCompactionPlannerConstructor()->SetClassName("l-buckets");
    *proto.MutableOptions()->MutableCompactionPlannerConstructor()->MutableLBuckets() =
        NKikimrSchemeOp::TCompactionPlannerConstructorContainer::TLOptimizer();

    auto cache = std::make_shared<TSchemaObjectsCache>();
    auto indexInfo = TIndexInfo::BuildFromProto(1, proto, TTestStoragesManager::GetInstance(), cache);
    UNIT_ASSERT(indexInfo);
    return std::make_shared<TSnapshotSchema>(cache->UpsertIndexInfo(std::move(*indexInfo)), TSnapshot(1, 1));
}

std::shared_ptr<NChunks::TChunkPreparation> BuildColumnChunkFromArray(
    const ISnapshotSchema& schema, const ui32 columnId, const std::shared_ptr<arrow::Array>& column) {
    const auto& indexInfo = schema.GetIndexInfo();
    const auto loader = indexInfo.GetColumnLoaderVerified(columnId);
    const auto& accessorConstructor = loader->GetAccessorConstructor();
    const auto accessor = std::make_shared<NArrow::NAccessor::TTrivialArray>(column);
    const auto loadContext = loader->BuildAccessorContext(accessor->GetRecordsCount());
    const auto arrToWrite = accessorConstructor->Construct(accessor, loadContext);
    UNIT_ASSERT(arrToWrite.IsSuccess());
    const auto& columnFeatures = indexInfo.GetColumnFeaturesVerified(columnId);
    return std::make_shared<NChunks::TChunkPreparation>(
        accessorConstructor->SerializeToString(*arrToWrite, loadContext), *arrToWrite, TChunkAddress(columnId, 0), columnFeatures);
}

}   // namespace

Y_UNIT_TEST_SUITE(BloomNgramSize) {
    Y_UNIT_TEST(TerminalNGrammsMatchStringPrefixAndSuffix) {
        const auto schema = MakeSchema();
        arrow::StringBuilder builder;
        UNIT_ASSERT(builder.Append("aaabb").ok());
        const auto chunk = BuildColumnChunkFromArray(*schema, ValueColumnId, builder.Finish().ValueOrDie());
        const THashMap<ui32, std::vector<std::shared_ptr<IPortionDataChunk>>> data = { { ValueColumnId, { chunk } } };
        NLocalIndex::NBloom::TRequestSettings request;
        request.NGrammSize = 5;
        request.CaseSensitive = true;
        request.FalsePositiveProbability = 0.01;
        const NIndexes::NBloomNGramm::TIndexMeta index(1003, "ngram_cs_5", IStoragesManager::DefaultStorageId, false, ValueColumnId,
            NIndexes::TReadDataExtractorContainer(std::make_shared<NIndexes::TDefaultDataExtractor>()),
            NIndexes::IBitsStorageConstructor::GetDefault(), request);
        const auto result = index.BuildIndexOptional(data, 1, schema->GetIndexInfo());
        UNIT_ASSERT(result.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(result->size(), 1);

        const auto prefix = std::make_shared<arrow::StringScalar>("aaa");
        const NArrow::NSSA::TIndexCheckOperation startsWith(NArrow::NSSA::TIndexCheckOperation::EOperation::StartsWith, true);
        UNIT_ASSERT(index.CheckValue(result->front()->GetData(), std::nullopt, prefix, startsWith, schema->GetIndexInfo()));

        const auto suffix = std::make_shared<arrow::StringScalar>("abb");
        const NArrow::NSSA::TIndexCheckOperation endsWith(NArrow::NSSA::TIndexCheckOperation::EOperation::EndsWith, true);
        UNIT_ASSERT(index.CheckValue(result->front()->GetData(), std::nullopt, suffix, endsWith, schema->GetIndexInfo()));
    }
}

Y_UNIT_TEST_SUITE(BloomNgramReuseCompatibility) {
    Y_UNIT_TEST(HashSemantics) {
        const auto current = MakeBloom(NgramIndexId, "ngram", 3, true, 0.1);
        const auto sameSemantics = MakeBloom(NgramIndexId, "ngram", 3, true, 0.09);
        const auto differentCase = MakeBloom(NgramIndexId, "ngram", 3, false, 0.1);
        const auto differentSize = MakeBloom(NgramIndexId, "ngram", 4, true, 0.1);
        const auto differentHashes = MakeBloom(NgramIndexId, "ngram", 3, true, 0.01);
        UNIT_ASSERT(current->CheckModificationCompatibility(sameSemantics).Ok());
        UNIT_ASSERT(current->CheckModificationCompatibility(differentCase).Ok());
        UNIT_ASSERT(current->CheckModificationCompatibility(differentSize).Ok());
        UNIT_ASSERT(current->CheckModificationCompatibility(differentHashes).Ok());
        UNIT_ASSERT(current->CheckReuseCompatibility(sameSemantics).Ok());
        UNIT_ASSERT(current->CheckReuseCompatibility(differentCase).IsFail());
        UNIT_ASSERT(current->CheckReuseCompatibility(differentSize).IsFail());
        UNIT_ASSERT(current->CheckReuseCompatibility(differentHashes).IsFail());
    }
}

}   // namespace NKikimr::NOlap::NTest
