#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/local_indexes/bloom/const.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/columnshard/engines/scheme/objects_cache.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/snapshot_scheme.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/column.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bits_storage/abstract.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bloom_ngramm/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/default.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_binary.h>
#include <library/cpp/testing/unittest/registar.h>

#include <cmath>

namespace NKikimr::NOlap::NTest {

namespace {

constexpr ui32 ValueColumnId = 2;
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

ISnapshotSchema::TPtr MakeSchema() {
    NKikimrSchemeOp::TColumnTableSchema proto;
    const std::vector<NArrow::NTest::TTestColumn> columns = {
        NArrow::NTest::TTestColumn("pk", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)),
        NArrow::NTest::TTestColumn("value", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8)),
    };
    *proto.MutableColumns()->Add() = columns[0].CreateColumn(1);
    *proto.MutableColumns()->Add() = columns[1].CreateColumn(ValueColumnId);
    proto.AddKeyColumnNames("pk");
    proto.SetVersion(1);
    // Case-sensitive size 3 and case-insensitive size 5. A case-sensitive probe can use both.
    *proto.AddIndexes() = NIndexes::TIndexMetaContainer(MakeBloom(NgramIndexId, "ngram_cs", 3, true)).SerializeToProto();
    *proto.AddIndexes() = NIndexes::TIndexMetaContainer(MakeBloom(1002, "ngram_ci", 5, false)).SerializeToProto();

    auto cache = std::make_shared<TSchemaObjectsCache>();
    auto indexInfo = TIndexInfo::BuildFromProto(1, proto, TTestStoragesManager::GetInstance(), cache);
    UNIT_ASSERT(indexInfo);
    return std::make_shared<TSnapshotSchema>(cache->GetOrInsertIndexInfo(std::move(*indexInfo)), TSnapshot(1, 1));
}

}   // namespace

Y_UNIT_TEST_SUITE(BloomNgramSize) {
    Y_UNIT_TEST(SmallestCompatibleSize) {
        const auto schema = MakeSchema();
        const auto& indexInfo = schema->GetIndexInfo();
        const auto caseSensitive = indexInfo.GetBloomNgramSize(ValueColumnId, true);
        UNIT_ASSERT(caseSensitive);
        UNIT_ASSERT_VALUES_EQUAL(*caseSensitive, 3);
        // ILIKE is not served by the case-sensitive index, so only the size-5 index remains.
        const auto caseInsensitive = indexInfo.GetBloomNgramSize(ValueColumnId, false);
        UNIT_ASSERT(caseInsensitive);
        UNIT_ASSERT_VALUES_EQUAL(*caseInsensitive, 5);
        UNIT_ASSERT(!indexInfo.GetBloomNgramSize(1, true));
    }

    Y_UNIT_TEST(FoldedFilterOccupancyMeetsFalsePositiveTarget) {
        const auto schema = MakeSchema();
        arrow::StringBuilder builder;
        UNIT_ASSERT(builder.Append("dedzgrpopej").ok());
        const auto chunk = BuildColumnChunkFromArray(*schema, ValueColumnId, builder.Finish().ValueOrDie());
        const THashMap<ui32, std::vector<std::shared_ptr<IPortionDataChunk>>> data = { { ValueColumnId, { chunk } } };
        const auto result = schema->GetIndexInfo().GetIndexVerified(NgramIndexId)->BuildIndexOptional(data, 1, schema->GetIndexInfo());
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->size(), 1);

        const auto restored = NIndexes::IBitsStorageConstructor::GetDefault()->Restore(result->front()->GetData());
        UNIT_ASSERT(restored);
        const ui32 bitsCount = (*restored)->GetBitsCount();
        const auto index = MakeBloom(NgramIndexId, "ngram_cs", 3, true);
        const auto value = std::make_shared<arrow::StringScalar>("dedzgrpopej");
        const NArrow::NSSA::TIndexCheckOperation operation(NArrow::NSSA::TIndexCheckOperation::EOperation::Equals, true, std::nullopt);
        UNIT_ASSERT(index->CheckValue(result->front()->GetData(), std::nullopt, value, operation, schema->GetIndexInfo()));
        ui32 setBitsCount = 0;
        for (ui32 i = 0; i < bitsCount; ++i) {
            setBitsCount += (*restored)->Get(i);
        }
        const double setBitsRatio = static_cast<double>(setBitsCount) / bitsCount;
        const double estimatedFalsePositiveProbability =
            std::pow(setBitsRatio, NLocalIndex::NBloom::TConstants::CalcHashesCount(FalsePositiveProbability));
        UNIT_ASSERT_C(estimatedFalsePositiveProbability <= FalsePositiveProbability,
            "13 n-grams make the 128-bit filter too dense: " << estimatedFalsePositiveProbability);
        UNIT_ASSERT_VALUES_EQUAL_C(bitsCount, 256, "The next folded size is 256 bits");
    }

    Y_UNIT_TEST(TerminalNGrammsMatchStringPrefixAndSuffix) {
        const auto schema = MakeSchema();
        arrow::StringBuilder builder;
        UNIT_ASSERT(builder.Append("aaabb").ok());
        const auto chunk = BuildColumnChunkFromArray(*schema, ValueColumnId, builder.Finish().ValueOrDie());
        const THashMap<ui32, std::vector<std::shared_ptr<IPortionDataChunk>>> data = { { ValueColumnId, { chunk } } };
        const auto index = MakeBloom(1003, "ngram_cs_5", 5, true);
        const auto result = index->BuildIndexOptional(data, 1, schema->GetIndexInfo());
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->size(), 1);

        const auto prefix = std::make_shared<arrow::StringScalar>("aaa");
        const NArrow::NSSA::TIndexCheckOperation startsWith(NArrow::NSSA::TIndexCheckOperation::EOperation::StartsWith, true, std::nullopt);
        UNIT_ASSERT(index->CheckValue(result->front()->GetData(), std::nullopt, prefix, startsWith, schema->GetIndexInfo()));

        const auto suffix = std::make_shared<arrow::StringScalar>("abb");
        const NArrow::NSSA::TIndexCheckOperation endsWith(NArrow::NSSA::TIndexCheckOperation::EOperation::EndsWith, true, std::nullopt);
        UNIT_ASSERT(index->CheckValue(result->front()->GetData(), std::nullopt, suffix, endsWith, schema->GetIndexInfo()));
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
