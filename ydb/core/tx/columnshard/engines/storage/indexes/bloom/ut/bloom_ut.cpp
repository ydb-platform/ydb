#include <ydb/core/formats/arrow/hash/calcer.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bits_storage/abstract.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bits_storage/array_power2.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bloom/const.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bloom/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/default.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <library/cpp/testing/unittest/registar.h>

#include <climits>
#include <cmath>
#include <numeric>

namespace NKikimr::NOlap::NTest {

namespace {

constexpr ui32 PkColumnId = 1;
constexpr ui32 ValueColumnId = 2;
constexpr ui32 BloomIndexId = 1002;

ISnapshotSchema::TPtr MakeBloomSchema() {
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

    NIndexes::TRequestSettings bloomRequest;
    bloomRequest.FalsePositiveProbability = NIndexes::NDefaults::FalsePositiveProbability;
    *proto.AddIndexes() = NIndexes::TIndexMetaContainer(
        std::make_shared<NIndexes::TBloomIndexMeta>(BloomIndexId, "bloom_value", IStoragesManager::DefaultStorageId, false, ValueColumnId,
            bloomRequest, NIndexes::TReadDataExtractorContainer(std::make_shared<NIndexes::TDefaultDataExtractor>()),
            NIndexes::IBitsStorageConstructor::GetDefault()))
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

}   // namespace

Y_UNIT_TEST_SUITE(TBloomIndexSizing) {
    Y_UNIT_TEST(BloomShrinksRepeatedValuesAcrossChunks) {
        const auto schema = MakeBloomSchema();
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
        const auto schema = MakeBloomSchema();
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

        const auto schema = MakeBloomSchema();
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
}

}   // namespace NKikimr::NOlap::NTest
