#include <ydb/core/formats/arrow/accessor/common/const.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/sub_column_name.h>
#include <ydb/core/formats/arrow/hash/calcer.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bits_storage/abstract.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bits_storage/array_power2.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bloom/const.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bloom/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/default.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/sub_column.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_binary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/util.h>
#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/types/binary_json/write.h>

#include <climits>
#include <cmath>
#include <numeric>

namespace NKikimr::NOlap::NTest {

namespace {

constexpr ui32 PkColumnId = 1;
constexpr ui32 ValueColumnId = 2;
constexpr ui32 BloomIndexId = 1002;

ISnapshotSchema::TPtr MakeBloomSchema(const NScheme::TTypeInfo& valueType, const double falsePositiveProbability,
    const std::optional<ui32> subColumnsLimit,
    const std::shared_ptr<NIndexes::IReadDataExtractor>& extractor = std::make_shared<NIndexes::TDefaultDataExtractor>()) {
    auto storages = TTestStoragesManager::GetInstance();
    auto cache = std::make_shared<TSchemaObjectsCache>();

    NKikimrSchemeOp::TColumnTableSchema proto;
    const std::vector<NArrow::NTest::TTestColumn> columns = {
        NArrow::NTest::TTestColumn("pk", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)),
        NArrow::NTest::TTestColumn("value", valueType),
    };
    *proto.MutableColumns()->Add() = columns[0].CreateColumn(PkColumnId);
    auto valueColumn = columns[1].CreateColumn(ValueColumnId);
    if (subColumnsLimit) {
        auto* accessor = valueColumn.MutableDataAccessorConstructor();
        accessor->SetClassName(NArrow::NAccessor::TGlobalConst::SubColumnsDataAccessorName);
        accessor->MutableSubColumns()->MutableSettings()->SetColumnsLimit(*subColumnsLimit);
    }
    *proto.MutableColumns()->Add() = std::move(valueColumn);
    proto.AddKeyColumnNames("pk");
    proto.SetVersion(1);

    NIndexes::TRequestSettings bloomRequest;
    bloomRequest.FalsePositiveProbability = falsePositiveProbability;
    *proto.AddIndexes() = NIndexes::TIndexMetaContainer(
        std::make_shared<NIndexes::TBloomIndexMeta>(BloomIndexId, "bloom_value", IStoragesManager::DefaultStorageId, false, ValueColumnId,
            bloomRequest, NIndexes::TReadDataExtractorContainer(extractor), NIndexes::IBitsStorageConstructor::GetDefault()))
                              .SerializeToProto();

    auto indexInfoOpt = TIndexInfo::BuildFromProto(1, proto, storages, cache);
    UNIT_ASSERT(indexInfoOpt);
    return std::make_shared<TSnapshotSchema>(cache->GetOrInsertIndexInfo(std::move(*indexInfoOpt)), TSnapshot(1, 1));
}

TString BuildBloomData(const ISnapshotSchema& schema, const std::vector<std::vector<i32>>& valueChunks) {
    std::vector<std::shared_ptr<IPortionDataChunk>> chunks;
    ui32 recordsCount = 0;
    for (const auto& values : valueChunks) {
        arrow::Int32Builder builder;
        UNIT_ASSERT(builder.AppendValues(values).ok());
        auto chunk = BuildColumnChunkFromArray(schema, ValueColumnId, builder.Finish().ValueOrDie());
        chunk->SetChunkIdx(chunks.size());
        chunks.emplace_back(std::move(chunk));
        recordsCount += values.size();
    }
    const THashMap<ui32, std::vector<std::shared_ptr<IPortionDataChunk>>> data = { { ValueColumnId, std::move(chunks) } };
    auto result = schema.GetIndexInfo().GetIndexVerified(BloomIndexId)->BuildIndexOptional(data, recordsCount, schema.GetIndexInfo());
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->size(), 1);
    return result->front()->GetData();
}

ui32 GetBloomHashesCount(const ISnapshotSchema& schema) {
    NKikimrSchemeOp::TOlapIndexDescription proto;
    schema.GetIndexInfo().GetIndexVerified(BloomIndexId)->SerializeToProto(proto);
    return NIndexes::TRequestSettings::FromProtoFilter(proto.GetBloomFilter()).ResolvedHashesCount();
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
    const auto schema = MakeBloomSchema(columnType, NIndexes::NDefaults::FalsePositiveProbability, std::nullopt);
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

Y_UNIT_TEST_SUITE(TBloomIndexSizing) {
    Y_UNIT_TEST(BloomShrinksRepeatedValuesAcrossChunks) {
        const auto schema =
            MakeBloomSchema(NScheme::TTypeInfo(NScheme::NTypeIds::Int32), NIndexes::NDefaults::FalsePositiveProbability, std::nullopt);
        const std::vector<i32> values(512, 42);
        const auto data = BuildBloomData(*schema, { values, values });
        UNIT_ASSERT_VALUES_EQUAL(data.size() * CHAR_BIT, NIndexes::TArrayPower2BitsStorage::MinBitSize);

        auto restored = NIndexes::IBitsStorageConstructor::GetDefault()->Restore(data);
        UNIT_ASSERT(restored);
        const auto value = std::make_shared<arrow::Int32Scalar>(42);
        const ui32 hashesCount = GetBloomHashesCount(*schema);
        for (ui64 seed = 0; seed < hashesCount; ++seed) {
            const ui64 hash = NArrow::NHash::TXX64::CalcForScalar(value, seed);
            UNIT_ASSERT((*restored)->Get(hash % (*restored)->GetBitsCount()));
        }
    }

    Y_UNIT_TEST(BloomKeepsOriginalSizeForDistinctValues) {
        const auto schema =
            MakeBloomSchema(NScheme::TTypeInfo(NScheme::NTypeIds::Int32), NIndexes::NDefaults::FalsePositiveProbability, std::nullopt);
        std::vector<i32> values(40);
        std::iota(values.begin(), values.end(), 0);
        const auto data = BuildBloomData(*schema, { values });
        auto restored = NIndexes::IBitsStorageConstructor::GetDefault()->Restore(data);
        UNIT_ASSERT(restored);
        const ui32 hashesCount = GetBloomHashesCount(*schema);
        for (const auto value : values) {
            const auto scalar = std::make_shared<arrow::Int32Scalar>(value);
            for (ui64 seed = 0; seed < hashesCount; ++seed) {
                const ui64 hash = NArrow::NHash::TXX64::CalcForScalar(scalar, seed);
                UNIT_ASSERT((*restored)->Get(hash % (*restored)->GetBitsCount()));
            }
        }
        UNIT_ASSERT_VALUES_EQUAL_C(data.size(), 3 * sizeof(ui64),
            "40 distinct values require more than the 128-bit folding candidate; the original filter occupies three words");
    }

    Y_UNIT_TEST(FoldedFilterOccupancyMeetsFalsePositiveTarget) {
        constexpr ui32 UniqueValues = 13;
        constexpr ui32 RowsCount = 1024;
        constexpr i32 FirstValue = 106;
        std::vector<i32> values(RowsCount);
        for (ui32 i = 0; i < RowsCount; ++i) {
            values[i] = FirstValue + i % UniqueValues;
        }

        const auto schema =
            MakeBloomSchema(NScheme::TTypeInfo(NScheme::NTypeIds::Int32), NIndexes::NDefaults::FalsePositiveProbability, std::nullopt);
        const auto data = BuildBloomData(*schema, { values });
        auto restored = NIndexes::IBitsStorageConstructor::GetDefault()->Restore(data);
        UNIT_ASSERT(restored);

        ui32 setBitsCount = 0;
        const ui32 bitsCount = (*restored)->GetBitsCount();
        UNIT_ASSERT_VALUES_EQUAL_C(bitsCount, 2 * NIndexes::TArrayPower2BitsStorage::MinBitSize,
            "64 bits exceed the configured false-positive probability; the next folded size is 128 bits");
        for (ui32 i = 0; i < UniqueValues; ++i) {
            const auto value = std::make_shared<arrow::Int32Scalar>(FirstValue + i);
            for (ui64 seed = 0; seed < GetBloomHashesCount(*schema); ++seed) {
                const ui64 hash = NArrow::NHash::TXX64::CalcForScalar(value, seed);
                UNIT_ASSERT((*restored)->Get(hash % bitsCount));
            }
        }
        for (ui32 i = 0; i < bitsCount; ++i) {
            setBitsCount += (*restored)->Get(i);
        }
        const double setBitsRatio = static_cast<double>(setBitsCount) / bitsCount;
        const double estimatedFalsePositiveProbability = std::pow(setBitsRatio, GetBloomHashesCount(*schema));
        UNIT_ASSERT_C(estimatedFalsePositiveProbability <= NIndexes::NDefaults::FalsePositiveProbability,
            "13 distinct values across 1024 rows exceed the false-positive target by occupancy estimate: " << estimatedFalsePositiveProbability);
    }

    Y_UNIT_TEST(JsonDocumentKeepsUnfoldedSizeForPathHashCollision) {
        constexpr ui32 RowsCount = 1024;
        constexpr ui32 PathsCount = 10;
        constexpr double FalsePositiveProbability = 0.001;
        const auto schema = MakeBloomSchema(NScheme::TTypeInfo(NScheme::NTypeIds::JsonDocument), FalsePositiveProbability, PathsCount);

        // "mode" and "result" are chosen because their mixed canonical-path hashes share the low eight bits.
        // In a 256-bit filter, the same value under either path probes identical positions.
        const auto binaryJson = NBinaryJson::SerializeToBinaryJson(
            R"({"result":"active","mode":"unknown","status":"unknown","phase":"unknown","state":"unknown","region":"unknown","level":"unknown","type":"unknown","category":"unknown","priority":"unknown"})");
        UNIT_ASSERT(std::holds_alternative<NBinaryJson::TBinaryJson>(binaryJson));
        const auto& value = std::get<NBinaryJson::TBinaryJson>(binaryJson);
        arrow::BinaryBuilder builder;
        for (ui32 i = 0; i < RowsCount; ++i) {
            UNIT_ASSERT(builder.Append(value.data(), value.size()).ok());
        }
        auto chunk = BuildColumnChunkFromArray(*schema, ValueColumnId, builder.Finish().ValueOrDie());
        const THashMap<ui32, std::vector<std::shared_ptr<IPortionDataChunk>>> data = { { ValueColumnId, { chunk } } };
        const auto result = schema->GetIndexInfo().GetIndexVerified(BloomIndexId)->BuildIndexOptional(data, RowsCount, schema->GetIndexInfo());
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->size(), 1);
        const auto index = schema->GetIndexInfo().GetIndexVerified(BloomIndexId).GetObjectPtrVerifiedAs<NIndexes::TBloomIndexMeta>();
        const auto valueToCheck = std::make_shared<arrow::StringScalar>("unknown");
        const NArrow::NSSA::TIndexCheckOperation operation(NArrow::NSSA::TIndexCheckOperation::EOperation::Equals, true);
        const auto modeCategory = index->CalcCategory(NArrow::NAccessor::NSubColumns::TCanonicalSubColumnName::Parse("$.mode"));
        const auto resultCategory = index->CalcCategory(NArrow::NAccessor::NSubColumns::TCanonicalSubColumnName::Parse("$.result"));
        UNIT_ASSERT(modeCategory);
        UNIT_ASSERT(resultCategory);
        UNIT_ASSERT(index->CheckValue(result->front()->GetData(), modeCategory, valueToCheck, operation, schema->GetIndexInfo()));
        UNIT_ASSERT(!index->CheckValue(result->front()->GetData(), resultCategory, valueToCheck, operation, schema->GetIndexInfo()));
        UNIT_ASSERT_VALUES_EQUAL_C(
            result->front()->GetData().size() * CHAR_BIT, 132992, "ten paths in each of 1024 rows require the original non-power-of-two bitmap");
    }
}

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
    // The probe has to use the same hashes as the builder: SUB_COLUMN stores raw value hashes, without a path prefix.
    Y_UNIT_TEST(SubColumnExtractorFindsStoredValues) {
        const auto extractor = std::make_shared<NIndexes::TSubColumnDataExtractor>();
        NJson::TJsonValue config(NJson::JSON_MAP);
        config.InsertValue("sub_column_name", R"("a"."b")");
        UNIT_ASSERT(extractor->DeserializeFromJson(config).IsSuccess());
        const auto schema = MakeBloomSchema(NScheme::TTypeInfo(NScheme::NTypeIds::JsonDocument), 0.01, 1024, extractor);

        constexpr ui32 ValuesCount = 12;
        arrow::BinaryBuilder builder;
        const auto append = [&](const TString& json) {
            const auto binaryJson = NBinaryJson::SerializeToBinaryJson(json);
            UNIT_ASSERT(std::holds_alternative<NBinaryJson::TBinaryJson>(binaryJson));
            const auto& value = std::get<NBinaryJson::TBinaryJson>(binaryJson);
            UNIT_ASSERT(builder.Append(value.data(), value.size()).ok());
        };
        for (ui32 i = 0; i < ValuesCount; ++i) {
            append(TStringBuilder() << R"({"a":{"b":")" << i << R"("}})");
        }
        for (ui32 i = 0; i < 4; ++i) {
            append(R"({"a":"scalar"})");
        }
        const ui32 recordsCount = builder.length();
        const auto chunk = BuildColumnChunkFromArray(*schema, ValueColumnId, builder.Finish().ValueOrDie());
        const THashMap<ui32, std::vector<std::shared_ptr<IPortionDataChunk>>> data = { { ValueColumnId, { chunk } } };
        const auto index = schema->GetIndexInfo().GetIndexVerified(BloomIndexId).GetObjectPtrVerifiedAs<NIndexes::TBloomIndexMeta>();
        const auto result = index->BuildIndexOptional(data, recordsCount, schema->GetIndexInfo());
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->size(), 1);

        const auto category = index->CalcCategory(NArrow::NAccessor::NSubColumns::TCanonicalSubColumnName::Parse("$.a.b"));
        const NArrow::NSSA::TIndexCheckOperation operation(NArrow::NSSA::TIndexCheckOperation::EOperation::Equals, true);
        const auto check = [&](const TString& value) {
            return index->CheckValue(result->front()->GetData(), category, std::make_shared<arrow::StringScalar>(std::string(value)), operation,
                schema->GetIndexInfo());
        };
        for (ui32 i = 0; i < ValuesCount; ++i) {
            UNIT_ASSERT_C(check(ToString(i)), i);
        }
        UNIT_ASSERT(!check("absent"));
    }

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
