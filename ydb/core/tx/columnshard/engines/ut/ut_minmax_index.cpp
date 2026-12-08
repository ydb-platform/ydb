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
#include <contrib/libs/apache/arrow/cpp/src/arrow/scalar.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NArrow::NAccessor {

namespace {

void CheckRoundTrip(const TMinMax& original) {
    TString serialized = original.ToBinaryString();
    TMinMax restored = TMinMax::FromBinaryString(serialized, original.Min()->type);

    if (original.IsNull()) {
        UNIT_ASSERT(restored.IsNull());
    } else {
        UNIT_ASSERT(!restored.IsNull());
        UNIT_ASSERT(original.Min()->Equals(restored.Min()));
        UNIT_ASSERT(original.Max()->Equals(restored.Max()));
    }
}

}   // namespace

Y_UNIT_TEST_SUITE(TMinMaxSerializationTests) {
    Y_UNIT_TEST(NullRoundTrip) {
        auto type = arrow::int32();
        TMinMax minmax = TMinMax::MakeNull(type);
        CheckRoundTrip(minmax);
    }

    Y_UNIT_TEST(Int32RoundTrip) {
        auto type = arrow::int32();
        auto minScalar = std::make_shared<arrow::Int32Scalar>(-100);
        auto maxScalar = std::make_shared<arrow::Int32Scalar>(200);
        TMinMax minmax = *arrow::StructScalar::Make({ minScalar, maxScalar }, { "min", "max" }).ValueOrDie();
        CheckRoundTrip(minmax);
    }
}

namespace {

using EOp = NArrow::NSSA::TIndexCheckOperation::EOperation;

TMinMax MakeChunk(i32 min, i32 max) {
    return *arrow::StructScalar::Make({ std::make_shared<arrow::Int32Scalar>(min), std::make_shared<arrow::Int32Scalar>(max) }, { "min", "max" })
                .ValueOrDie();
}

bool Skip(TMinMax indexValues, i32 request, EOp op) {
    return NOlap::NIndexes::NMinMax::TIndexMeta::Skip(
        indexValues, std::make_shared<arrow::Int32Scalar>(request), NArrow::NSSA::TIndexCheckOperation(op, true));
}

}   // namespace

Y_UNIT_TEST_SUITE(TMinMaxIndexSkipCorrectness) {
    // indexValues = [10, 20]; request values: 9 (below min), 10 (at min), 15 (inside), 20 (at max), 21 (above max)

    Y_UNIT_TEST(Equals) {
        // skip iff request < min OR request > max
        auto indexValues = MakeChunk(10, 20);
        UNIT_ASSERT(Skip(indexValues, 9, EOp::Equals));
        UNIT_ASSERT(!Skip(indexValues, 10, EOp::Equals));
        UNIT_ASSERT(!Skip(indexValues, 15, EOp::Equals));
        UNIT_ASSERT(!Skip(indexValues, 20, EOp::Equals));
        UNIT_ASSERT(Skip(indexValues, 21, EOp::Equals));
    }

    Y_UNIT_TEST(Less) {
        // WHERE col < request → skip iff request <= min
        auto indexValues = MakeChunk(10, 20);
        UNIT_ASSERT(Skip(indexValues, 9, EOp::Less));
        UNIT_ASSERT(Skip(indexValues, 10, EOp::Less));
        UNIT_ASSERT(!Skip(indexValues, 15, EOp::Less));
        UNIT_ASSERT(!Skip(indexValues, 20, EOp::Less));
        UNIT_ASSERT(!Skip(indexValues, 21, EOp::Less));
    }

    Y_UNIT_TEST(Greater) {
        // WHERE col > request → skip iff request >= max
        auto indexValues = MakeChunk(10, 20);
        UNIT_ASSERT(!Skip(indexValues, 9, EOp::Greater));
        UNIT_ASSERT(!Skip(indexValues, 10, EOp::Greater));
        UNIT_ASSERT(!Skip(indexValues, 15, EOp::Greater));
        UNIT_ASSERT(Skip(indexValues, 20, EOp::Greater));
        UNIT_ASSERT(Skip(indexValues, 21, EOp::Greater));
    }

    Y_UNIT_TEST(LessOrEqual) {
        // WHERE col <= request → skip iff request < min
        auto indexValues = MakeChunk(10, 20);
        UNIT_ASSERT(Skip(indexValues, 9, EOp::LessOrEqual));
        UNIT_ASSERT(!Skip(indexValues, 10, EOp::LessOrEqual));
        UNIT_ASSERT(!Skip(indexValues, 15, EOp::LessOrEqual));
        UNIT_ASSERT(!Skip(indexValues, 20, EOp::LessOrEqual));
        UNIT_ASSERT(!Skip(indexValues, 21, EOp::LessOrEqual));
    }

    Y_UNIT_TEST(GreaterOrEqual) {
        // WHERE col >= request → skip iff request > max
        auto indexValues = MakeChunk(10, 20);
        UNIT_ASSERT(!Skip(indexValues, 9, EOp::GreaterOrEqual));
        UNIT_ASSERT(!Skip(indexValues, 10, EOp::GreaterOrEqual));
        UNIT_ASSERT(!Skip(indexValues, 15, EOp::GreaterOrEqual));
        UNIT_ASSERT(!Skip(indexValues, 20, EOp::GreaterOrEqual));
        UNIT_ASSERT(Skip(indexValues, 21, EOp::GreaterOrEqual));
    }

    Y_UNIT_TEST(NullChunk) {
        // all-NULL chunk is always skipped for any non-null predicate
        auto indexValues = TMinMax::MakeNull(arrow::int32());
        UNIT_ASSERT(Skip(indexValues, 15, EOp::Equals));
        UNIT_ASSERT(Skip(indexValues, 15, EOp::Less));
        UNIT_ASSERT(Skip(indexValues, 15, EOp::Greater));
        UNIT_ASSERT(Skip(indexValues, 15, EOp::LessOrEqual));
        UNIT_ASSERT(Skip(indexValues, 15, EOp::GreaterOrEqual));
    }

}   // Y_UNIT_TEST_SUITE

namespace {

constexpr ui32 PkColumnId = 1;
constexpr ui32 ValueColumnId = 2;
constexpr ui32 MinMaxIndexId = 1001;
constexpr ui32 BloomIndexId = 1002;
constexpr ui32 RecordsCount = 5;

// `pk` and a nullable `value` without a default; an inplace min_max index and an inplace bloom index on `value`.
NOlap::ISnapshotSchema::TPtr MakeSchemaWithIndexesOnValue() {
    using namespace NOlap;
    auto storages = TTestStoragesManager::GetInstance();
    auto cache = std::make_shared<TSchemaObjectsCache>();

    NKikimrSchemeOp::TColumnTableSchema proto;
    const std::vector<NArrow::NTest::TTestColumn> columns = {
        NArrow::NTest::TTestColumn("pk", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)),
        NArrow::NTest::TTestColumn("value", NScheme::TTypeInfo(NScheme::NTypeIds::Int32)),
    };
    *proto.MutableColumns()->Add() = columns[0].CreateColumn(PkColumnId);
    *proto.MutableColumns()->Add() = columns[1].CreateColumn(ValueColumnId);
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
Y_UNIT_TEST_SUITE(TMinMaxIndexAbsentColumn) {
    // The payload must be a null TMinMax in the min_max binary format (ASCII '0'), not the generic one-byte placeholder:
    // TMinMax::FromBinaryString treats anything but '0' as a flag followed by lengths and values.
    Y_UNIT_TEST(BuildsNullMinMax) {
        const auto schema = MakeSchemaWithIndexesOnValue();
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
        const auto schema = MakeSchemaWithIndexesOnValue();
        UNIT_ASSERT_VALUES_EQUAL(BuildIndexOnAbsentColumn(*schema, BloomIndexId), TString(1, '\0'));
    }
}

}   // namespace NKikimr::NArrow::NAccessor
