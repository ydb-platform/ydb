#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/columnshard/engines/scheme/objects_cache.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/snapshot_scheme.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/column.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bits_storage/abstract.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bloom/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/default.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/util.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap::NTest {

namespace {

constexpr ui32 PkColumnId = 1;
constexpr ui32 ValueColumnId = 2;
constexpr ui32 BloomIndexId = 1002;

ISnapshotSchema::TPtr MakeBloomSchema(const NScheme::TTypeInfo& valueType, const double falsePositiveProbability) {
    auto storages = TTestStoragesManager::GetInstance();
    auto cache = std::make_shared<TSchemaObjectsCache>();

    NKikimrSchemeOp::TColumnTableSchema proto;
    const std::vector<NArrow::NTest::TTestColumn> columns = {
        NArrow::NTest::TTestColumn("pk", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)),
        NArrow::NTest::TTestColumn("value", valueType),
    };
    *proto.MutableColumns()->Add() = columns[0].CreateColumn(PkColumnId);
    *proto.MutableColumns()->Add() = columns[1].CreateColumn(ValueColumnId);
    proto.AddKeyColumnNames("pk");
    proto.SetVersion(1);
    proto.MutableOptions()->MutableCompactionPlannerConstructor()->SetClassName("l-buckets");
    *proto.MutableOptions()->MutableCompactionPlannerConstructor()->MutableLBuckets() =
        NKikimrSchemeOp::TCompactionPlannerConstructorContainer::TLOptimizer();

    NIndexes::TRequestSettings request;
    request.FalsePositiveProbability = falsePositiveProbability;
    *proto.AddIndexes() = NIndexes::TIndexMetaContainer(
        std::make_shared<NIndexes::TBloomIndexMeta>(BloomIndexId, "bloom_value", IStoragesManager::DefaultStorageId, false, ValueColumnId,
            request, NIndexes::TReadDataExtractorContainer(std::make_shared<NIndexes::TDefaultDataExtractor>()),
            NIndexes::IBitsStorageConstructor::GetDefault()))
                              .SerializeToProto();

    auto indexInfo = TIndexInfo::BuildFromProto(1, proto, storages, cache);
    UNIT_ASSERT(indexInfo);
    return std::make_shared<TSnapshotSchema>(cache->UpsertIndexInfo(std::move(*indexInfo)), TSnapshot(1, 1));
}

std::shared_ptr<NChunks::TChunkPreparation> BuildColumnChunkFromArray(
    const ISnapshotSchema& schema, const ui32 columnId, const std::shared_ptr<arrow::Array>& column) {
    auto loader = schema.GetIndexInfo().GetColumnLoaderVerified(columnId);
    const auto& columnFeatures = schema.GetIndexInfo().GetColumnFeaturesVerified(columnId);
    const auto& accessorConstructor = loader->GetAccessorConstructor();
    auto accessor = std::make_shared<NArrow::NAccessor::TTrivialArray>(column);
    const auto loadContext = loader->BuildAccessorContext(accessor->GetRecordsCount());
    auto arrToWrite = accessorConstructor->Construct(accessor, loadContext);
    UNIT_ASSERT(arrToWrite.IsSuccess());
    auto blob = accessorConstructor->SerializeToString(*arrToWrite, loadContext);
    return std::make_shared<NChunks::TChunkPreparation>(std::move(blob), *arrToWrite, TChunkAddress(columnId, 0), columnFeatures);
}

std::shared_ptr<NIndexes::TBloomIndexMeta> MakeBloomMeta(const double falsePositiveProbability, const ui32 columnId = ValueColumnId) {
    NIndexes::TRequestSettings request;
    request.FalsePositiveProbability = falsePositiveProbability;
    return std::make_shared<NIndexes::TBloomIndexMeta>(BloomIndexId, "bloom", IStoragesManager::DefaultStorageId, false, columnId, request,
        NIndexes::TReadDataExtractorContainer(std::make_shared<NIndexes::TDefaultDataExtractor>()),
        NIndexes::IBitsStorageConstructor::GetDefault());
}

using TBloomCheck = std::pair<std::shared_ptr<arrow::Scalar>, bool>;

std::vector<TBloomCheck> MakeZeroChecks(const bool expected) {
    return {
        { std::make_shared<arrow::FloatScalar>(0.0f), expected },
        { std::make_shared<arrow::FloatScalar>(-0.0f), expected },
        { std::make_shared<arrow::DoubleScalar>(0.0), expected },
        { std::make_shared<arrow::DoubleScalar>(-0.0), expected },
        { std::make_shared<arrow::Int32Scalar>(0), expected },
        { std::make_shared<arrow::UInt64Scalar>(0), expected },
    };
}

void CheckBloomValues(
    const NScheme::TTypeInfo& columnType, const std::shared_ptr<arrow::Scalar>& storedValue, const std::vector<TBloomCheck>& checks) {
    const auto schema = MakeBloomSchema(columnType, NIndexes::NDefaults::FalsePositiveProbability);
    const auto array = arrow::MakeArrayFromScalar(*storedValue, 1).ValueOrDie();
    const auto chunk = BuildColumnChunkFromArray(*schema, ValueColumnId, array);
    const THashMap<ui32, std::vector<std::shared_ptr<IPortionDataChunk>>> data = { { ValueColumnId, { chunk } } };
    const auto index = schema->GetIndexInfo().GetIndexVerified(BloomIndexId).GetObjectPtrVerifiedAs<NIndexes::TBloomIndexMeta>();
    const auto result = index->BuildIndexOptional(data, 1, schema->GetIndexInfo());
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->size(), 1);
    const NArrow::NSSA::TIndexCheckOperation operation(NArrow::NSSA::TIndexCheckOperation::EOperation::Equals, true);
    for (const auto& [value, expected] : checks) {
        UNIT_ASSERT_VALUES_EQUAL_C(
            index->CheckValue(result->front()->GetData(), std::nullopt, value, operation, schema->GetIndexInfo()), expected, value->ToString());
    }
}

}   // namespace

Y_UNIT_TEST_SUITE(TBloomReuseCompatibility) {
    Y_UNIT_TEST(HashCount) {
        const auto current = MakeBloomMeta(0.1);
        const auto sameHashes = MakeBloomMeta(0.09);
        const auto differentHashes = MakeBloomMeta(0.01);
        UNIT_ASSERT(current->CheckModificationCompatibility(sameHashes).Ok());
        UNIT_ASSERT(current->CheckModificationCompatibility(differentHashes).Ok());
        UNIT_ASSERT(current->CheckReuseCompatibility(sameHashes).Ok());
        UNIT_ASSERT(current->CheckReuseCompatibility(differentHashes).IsFail());
    }

    Y_UNIT_TEST(ModificationFailure) {
        const auto current = MakeBloomMeta(0.1);
        const auto differentColumn = MakeBloomMeta(0.1, ValueColumnId + 1);
        UNIT_ASSERT(current->CheckModificationCompatibility(differentColumn).IsFail());
        UNIT_ASSERT(current->CheckReuseCompatibility(differentColumn).IsFail());
    }
}

Y_UNIT_TEST_SUITE(TBloomIndexCheck) {
    Y_UNIT_TEST(MismatchedIntegerScalars) {
        CheckBloomValues(NScheme::TTypeInfo(NScheme::NTypeIds::Int64), std::make_shared<arrow::Int64Scalar>(5),
            {
                { std::make_shared<arrow::Int32Scalar>(5), true },
                { std::make_shared<arrow::Int32Scalar>(6), false },
                { std::make_shared<arrow::DoubleScalar>(5.0), true },
                { std::make_shared<arrow::DoubleScalar>(6.0), false },
                { std::make_shared<arrow::DoubleScalar>(5.5), true },
            });
        CheckBloomValues(NScheme::TTypeInfo(NScheme::NTypeIds::Uint64), std::make_shared<arrow::UInt64Scalar>(5),
            {
                { std::make_shared<arrow::Int32Scalar>(5), true },
                { std::make_shared<arrow::Int32Scalar>(6), false },
                { std::make_shared<arrow::Int32Scalar>(-1), true },
            });
        CheckBloomValues(NScheme::TTypeInfo(NScheme::NTypeIds::Uint8), std::make_shared<arrow::UInt8Scalar>(5),
            {
                { std::make_shared<arrow::Int32Scalar>(5), true },
                { std::make_shared<arrow::Int32Scalar>(6), false },
                { std::make_shared<arrow::Int32Scalar>(256), true },
            });
    }

    Y_UNIT_TEST(MismatchedFloatingScalars) {
        CheckBloomValues(NScheme::TTypeInfo(NScheme::NTypeIds::Float), std::make_shared<arrow::FloatScalar>(1.5f),
            {
                { std::make_shared<arrow::DoubleScalar>(1.5), true },
                { std::make_shared<arrow::DoubleScalar>(2.0), false },
                { std::make_shared<arrow::DoubleScalar>(1.50000001), true },
            });
        CheckBloomValues(NScheme::TTypeInfo(NScheme::NTypeIds::Float), std::make_shared<arrow::FloatScalar>(-0.0f),
            {
                { std::make_shared<arrow::DoubleScalar>(0.0), true },
            });
    }

    Y_UNIT_TEST(LargeFloatingScalarDoesNotSkipInteger) {
        CheckBloomValues(NScheme::TTypeInfo(NScheme::NTypeIds::Int64), std::make_shared<arrow::Int64Scalar>(9007199254740993LL),
            {
                { std::make_shared<arrow::DoubleScalar>(9007199254740992.0), true },
            });
    }

    Y_UNIT_TEST(TimestampLiteralSkipsAbsentValue) {
        CheckBloomValues(NScheme::TTypeInfo(NScheme::NTypeIds::Timestamp),
            std::make_shared<arrow::TimestampScalar>(1000000, arrow::timestamp(arrow::TimeUnit::MICRO)),
            {
                { std::make_shared<arrow::UInt64Scalar>(1000000), true },
                { std::make_shared<arrow::UInt64Scalar>(2000000), false },
            });
    }

    Y_UNIT_TEST(IntervalLiteralSkipsAbsentValue) {
        CheckBloomValues(NScheme::TTypeInfo(NScheme::NTypeIds::Interval), std::make_shared<arrow::Int64Scalar>(-1000000),
            {
                { std::make_shared<arrow::Int64Scalar>(-1000000), true },
                { std::make_shared<arrow::Int64Scalar>(-2000000), false },
            });
    }

    Y_UNIT_TEST(FloatSignedZeroMatchesBothSigns) {
        CheckBloomValues(NScheme::TTypeInfo(NScheme::NTypeIds::Float), std::make_shared<arrow::FloatScalar>(0.0f), MakeZeroChecks(true));
        CheckBloomValues(NScheme::TTypeInfo(NScheme::NTypeIds::Float), std::make_shared<arrow::FloatScalar>(-0.0f), MakeZeroChecks(true));
    }

    Y_UNIT_TEST(DoubleSignedZeroMatchesBothSigns) {
        CheckBloomValues(NScheme::TTypeInfo(NScheme::NTypeIds::Double), std::make_shared<arrow::DoubleScalar>(0.0), MakeZeroChecks(true));
        CheckBloomValues(NScheme::TTypeInfo(NScheme::NTypeIds::Double), std::make_shared<arrow::DoubleScalar>(-0.0), MakeZeroChecks(true));
    }

    Y_UNIT_TEST(AbsentFloatingZeroIsSkipped) {
        CheckBloomValues(NScheme::TTypeInfo(NScheme::NTypeIds::Float), std::make_shared<arrow::FloatScalar>(1.5f), MakeZeroChecks(false));
        CheckBloomValues(NScheme::TTypeInfo(NScheme::NTypeIds::Double), std::make_shared<arrow::DoubleScalar>(1.5), MakeZeroChecks(false));
    }

    Y_UNIT_TEST(FloatingZeroAgainstIntegerColumn) {
        CheckBloomValues(NScheme::TTypeInfo(NScheme::NTypeIds::Int32), std::make_shared<arrow::Int32Scalar>(0), MakeZeroChecks(true));
        CheckBloomValues(NScheme::TTypeInfo(NScheme::NTypeIds::Int32), std::make_shared<arrow::Int32Scalar>(1), MakeZeroChecks(false));
    }
}

}   // namespace NKikimr::NOlap::NTest
