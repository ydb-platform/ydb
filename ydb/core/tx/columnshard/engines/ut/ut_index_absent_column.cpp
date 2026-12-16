#include <ydb/core/formats/arrow/accessor/abstract/minmax_utils.h>
#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/snapshot_scheme.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/column.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bits_storage/abstract.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bloom/const.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bloom/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/default.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NArrow::NAccessor {

namespace {

constexpr ui32 PkColumnId = 1;
constexpr ui32 ValueColumnId = 2;
constexpr ui32 MinMaxIndexId = 1001;
constexpr ui32 BloomIndexId = 1002;
constexpr ui32 RecordsCount = 5;

// `pk` and an optional `value` column with inplace min_max and bloom indexes on `value`.
NOlap::ISnapshotSchema::TPtr MakeSchemaWithIndexesOnValue(bool hasValueColumn) {
    using namespace NOlap;
    auto storages = TTestStoragesManager::GetInstance();
    auto cache = std::make_shared<TSchemaObjectsCache>();

    NKikimrSchemeOp::TColumnTableSchema proto;
    const std::vector<NArrow::NTest::TTestColumn> columns = {
        NArrow::NTest::TTestColumn("pk", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)),
        NArrow::NTest::TTestColumn("value", NScheme::TTypeInfo(NScheme::NTypeIds::Int32)),
    };
    *proto.MutableColumns()->Add() = columns[0].CreateColumn(PkColumnId);
    if (hasValueColumn) {
        *proto.MutableColumns()->Add() = columns[1].CreateColumn(ValueColumnId);
    }
    proto.AddKeyColumnNames("pk");
    proto.SetVersion(1);

    *proto.AddIndexes() = NIndexes::TIndexMetaContainer(
        std::make_shared<NIndexes::NMinMax::TIndexMeta>(MinMaxIndexId, "minmax_value", IStoragesManager::LocalMetadataStorageId, false,
            ValueColumnId, NIndexes::TReadDataExtractorContainer(std::make_shared<NIndexes::TDefaultDataExtractor>())))
                              .SerializeToProto();
    NIndexes::TRequestSettings bloomRequest;
    bloomRequest.FalsePositiveProbability = NIndexes::NDefaults::FalsePositiveProbability;
    *proto.AddIndexes() = NIndexes::TIndexMetaContainer(
        std::make_shared<NIndexes::TBloomIndexMeta>(BloomIndexId, "bloom_value", IStoragesManager::LocalMetadataStorageId, false, ValueColumnId,
            bloomRequest, NIndexes::TReadDataExtractorContainer(std::make_shared<NIndexes::TDefaultDataExtractor>()),
            NIndexes::IBitsStorageConstructor::GetDefault()))
                              .SerializeToProto();

    auto indexInfoOpt = TIndexInfo::BuildFromProto(1, proto, storages, cache);
    UNIT_ASSERT(indexInfoOpt);
    return std::make_shared<TSnapshotSchema>(cache->GetOrInsertIndexInfo(std::move(*indexInfoOpt)), TSnapshot(1, 1));
}

// Portion data of rows written before `value` was added to the table: only `pk`.
THashMap<ui32, std::vector<std::shared_ptr<NOlap::IPortionDataChunk>>> MakePkOnlyChunks(const NOlap::ISnapshotSchema& schema) {
    arrow::UInt64Builder pkBuilder;
    UNIT_ASSERT(pkBuilder.AppendValues({ 1, 2, 3, 4, 5 }).ok());
    const auto pkArray = pkBuilder.Finish().ValueOrDie();

    auto loader = schema.GetIndexInfo().GetColumnLoaderVerified(PkColumnId);
    const auto& accessorConstructor = loader->GetAccessorConstructor();
    auto accessor = std::make_shared<TTrivialArray>(pkArray);
    const auto loadContext = loader->BuildAccessorContext(RecordsCount);
    auto arrToWrite = accessorConstructor->Construct(accessor, loadContext);
    UNIT_ASSERT(arrToWrite.IsSuccess());
    auto blobAndMeta = accessorConstructor->SerializeToBlobAndMeta(*arrToWrite, loadContext);
    auto chunk = std::make_shared<NOlap::NChunks::TChunkPreparation>(std::move(blobAndMeta.Blob), *arrToWrite,
        NOlap::TChunkAddress(PkColumnId, 0), schema.GetIndexInfo().GetColumnFeaturesVerified(PkColumnId), std::move(blobAndMeta.Meta));

    THashMap<ui32, std::vector<std::shared_ptr<NOlap::IPortionDataChunk>>> result;
    result.emplace(PkColumnId, std::vector<std::shared_ptr<NOlap::IPortionDataChunk>>{ chunk });
    return result;
}

TString BuildIndexOnAbsentColumn(const NOlap::ISnapshotSchema& schema, const ui32 indexId) {
    NOlap::TIndexInfo::TSecondaryData secondaryData;
    const auto chunks = MakePkOnlyChunks(schema);
    secondaryData.MutableExternalData() = chunks;
    schema.GetIndexInfo()
        .AppendIndex(
            chunks, indexId, NOlap::TTestStoragesManager::GetInstance(), RecordsCount, NOlap::IStoragesManager::DefaultStorageId, secondaryData)
        .Validate();
    const auto it = secondaryData.GetSecondaryInplaceData().find(indexId);
    UNIT_ASSERT(it != secondaryData.GetSecondaryInplaceData().end());
    UNIT_ASSERT_VALUES_EQUAL(it->second->GetRecordsCountVerified(), RecordsCount);
    return it->second->GetData();
}

}   // namespace

// Compaction of portions written before the indexed column was added to the table: the index is built with no data
// of that column at all.
Y_UNIT_TEST_SUITE(TIndexAbsentColumn) {
    // The payload must be a null TMinMax in the min_max binary format (ASCII '0'), not the generic one-byte placeholder:
    // TMinMax::FromBinaryString treats anything but '0' as a flag followed by lengths and values.
    Y_UNIT_TEST(MinMaxBuildsNull) {
        const auto schema = MakeSchemaWithIndexesOnValue(true);
        const TString data = BuildIndexOnAbsentColumn(*schema, MinMaxIndexId);
        UNIT_ASSERT_VALUES_EQUAL(data, TString("0"));
        UNIT_ASSERT_VALUES_EQUAL(data, TMinMax::MakeNull(arrow::int32()).ToBinaryString());
        UNIT_ASSERT(TMinMax::FromBinaryString(data, arrow::int32()).IsNull());

        const auto index = schema->GetIndexInfo().GetIndexOptional(MinMaxIndexId);
        UNIT_ASSERT(index);
        const auto json = index->SerializeDataToJson(data, schema->GetIndexInfo());
        UNIT_ASSERT_C(json["data"]["min"].IsNull() && json["data"]["max"].IsNull(), json.GetStringRobust());
    }

    // The bit-set index keeps its compact one-byte payload for an absent column (all bits zero: nothing matches).
    Y_UNIT_TEST(BloomKeepsOneBytePlaceholder) {
        const auto schema = MakeSchemaWithIndexesOnValue(true);
        UNIT_ASSERT_VALUES_EQUAL(BuildIndexOnAbsentColumn(*schema, BloomIndexId), TString(1, '\0'));
    }

    Y_UNIT_TEST(SkipsIndexesOnDroppedColumn) {
        const auto schema = MakeSchemaWithIndexesOnValue(false);
        const auto& indexInfo = schema->GetIndexInfo();
        const auto chunks = MakePkOnlyChunks(*schema);
        const auto result =
            indexInfo.AppendIndexes(chunks, NOlap::TTestStoragesManager::GetInstance(), RecordsCount, NOlap::IStoragesManager::DefaultStorageId);
        UNIT_ASSERT(result.IsSuccess());
        UNIT_ASSERT(result->GetSecondaryInplaceData().empty());
        UNIT_ASSERT(result->GetExternalData() == chunks);
        UNIT_ASSERT(indexInfo.HasIndexId(MinMaxIndexId));
        UNIT_ASSERT(indexInfo.HasIndexId(BloomIndexId));
    }

    Y_UNIT_TEST(SkipsStoredIndexOnDroppedColumn) {
        using namespace NOlap;
        const auto schema = MakeSchemaWithIndexesOnValue(false);
        const auto& indexInfo = schema->GetIndexInfo();
        const auto index = indexInfo.GetIndexVerified(MinMaxIndexId);
        const TString data = TMinMax::MakeNull(arrow::int32()).ToBinaryString();
        std::vector<std::shared_ptr<IPortionDataChunk>> chunks = {
            std::make_shared<NChunks::TPortionIndexChunk>(TChunkAddress(MinMaxIndexId, 0), RecordsCount, data.size(), data),
        };

        TIndexInfo::TSecondaryData secondaryData;
        indexInfo
            .ReuseIndexChunks(std::move(chunks), MinMaxIndexId, TTestStoragesManager::GetInstance(), RecordsCount,
                IStoragesManager::DefaultStorageId, secondaryData)
            .Validate();
        UNIT_ASSERT(secondaryData.GetSecondaryInplaceData().empty());
        UNIT_ASSERT(secondaryData.GetExternalData().empty());

        UNIT_ASSERT(!indexInfo.GetIndexMetaMinMax(ValueColumnId));
        const NIndexes::NRequest::TOriginalDataAddress addr(ValueColumnId);
        const NArrow::NSSA::TIndexCheckOperation op(NArrow::NSSA::TIndexCheckOperation::EOperation::Equals, true);
        UNIT_ASSERT(indexInfo.FindSkipIndexes(addr, op).empty());
        UNIT_ASSERT(!index->SerializeDataToJson(data, indexInfo).Has("data"));
    }
}

}   // namespace NKikimr::NArrow::NAccessor
