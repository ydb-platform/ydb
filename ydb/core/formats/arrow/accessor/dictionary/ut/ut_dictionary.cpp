#include <ydb/core/formats/arrow/accessor/common/chunk_data.h>
#include <ydb/core/formats/arrow/accessor/dictionary/accessor.h>
#include <ydb/core/formats/arrow/accessor/common/additional_data.h>
#include <ydb/core/formats/arrow/accessor/dictionary/constructor.h>
#include <ydb/core/formats/arrow/accessor/sparsed/accessor.h>
#include <ydb/core/formats/arrow/filter/filter.h>
#include <ydb/core/formats/arrow/serializer/abstract.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/formats/arrow/helpers/array.h>
#include <ydb/library/formats/arrow/simple_arrays_cache.h>

#include <library/cpp/testing/unittest/registar.h>

#include <regex>

Y_UNIT_TEST_SUITE(DictionaryArrayAccessor) {
    using namespace NKikimr::NArrow::NAccessor;
    using namespace NKikimr::NArrow;

    std::string PrepareToCompare(const std::string& str) {
        return std::regex_replace(str, std::regex(" |\\n"), "");
    }

    Y_UNIT_TEST(NullsBuild) {
        TTrivialArray::TPlainBuilder builder;
        auto arr = builder.Finish(5);
        TChunkConstructionData info(
            arr->GetRecordsCount(), nullptr, arr->GetDataType(), NSerialization::TSerializerContainer::GetDefaultSerializer());
        auto dict = std::static_pointer_cast<TDictionaryArray>(NDictionary::TConstructor().Construct(arr, info).DetachResult());
        YDB_LOG_VERIFY(PrepareToCompare(dict->GetChunkedArray()->ToString()) == R"([[null,null,null,null,null]])");
    }

    Y_UNIT_TEST(SimpleBuild) {
        TTrivialArray::TPlainBuilder builder;
        builder.AddRecord(0, "abc");
        builder.AddRecord(1, "abcd");
        builder.AddRecord(2, "abcd");
        builder.AddRecord(4, "abc");
        builder.AddRecord(6, "ab");
        auto arr = builder.Finish(10);
        TChunkConstructionData info(
            arr->GetRecordsCount(), nullptr, arr->GetDataType(), NSerialization::TSerializerContainer::GetDefaultSerializer());
        auto dict = std::static_pointer_cast<TDictionaryArray>(NDictionary::TConstructor().Construct(arr, info).DetachResult());
        YDB_LOG_VERIFY(PrepareToCompare(dict->GetChunkedArray()->ToString()) == R"([["abc","abcd","abcd",null,"abc",null,"ab",null,null,null]])");
    }

    Y_UNIT_TEST(Slices) {
        TTrivialArray::TPlainBuilder builder;
        builder.AddRecord(0, "abc");
        builder.AddRecord(1, "abcd");
        builder.AddRecord(2, "abcd");
        builder.AddRecord(4, "abc");
        builder.AddRecord(6, "ab");
        auto arr = builder.Finish(10);
        TChunkConstructionData info(
            arr->GetRecordsCount(), nullptr, arr->GetDataType(), NSerialization::TSerializerContainer::GetDefaultSerializer());
        auto dict = std::static_pointer_cast<TDictionaryArray>(NDictionary::TConstructor().Construct(arr, info).DetachResult());
        {
            auto slice = std::static_pointer_cast<TDictionaryArray>(dict->ISlice(5, 3));
            YDB_LOG_VERIFY(slice->GetType() == IChunkedArray::EType::Dictionary);
            YDB_LOG_VERIFY(PrepareToCompare(slice->GetChunkedArray()->ToString()) == R"([[null,"ab",null]])");
            YDB_LOG_VERIFY(PrepareToCompare(slice->GetDictionary()->ToString()) == R"(["ab",null])");
            YDB_LOG_VERIFY(PrepareToCompare(slice->GetPositions()->ToString()) == R"([null,0,null])");
        }
        {
            auto slice = std::static_pointer_cast<TDictionaryArray>(dict->ISlice(7, 2));
            YDB_LOG_VERIFY(slice->GetType() == IChunkedArray::EType::Dictionary);
            YDB_LOG_VERIFY(PrepareToCompare(slice->GetChunkedArray()->ToString()) == R"([[null,null]])");
            YDB_LOG_VERIFY(PrepareToCompare(slice->GetDictionary()->ToString()) == R"([null])");
            YDB_LOG_VERIFY(PrepareToCompare(slice->GetPositions()->ToString()) == R"([null,null])");
        }
        {
            auto slice = std::static_pointer_cast<TDictionaryArray>(dict->ISlice(2, 0));
            YDB_LOG_VERIFY(slice->GetType() == IChunkedArray::EType::Dictionary);
            YDB_LOG_VERIFY(PrepareToCompare(slice->GetChunkedArray()->ToString()) == R"([])");
            YDB_LOG_VERIFY(PrepareToCompare(slice->GetDictionary()->ToString()) == R"([])");
            YDB_LOG_VERIFY(PrepareToCompare(slice->GetPositions()->ToString()) == R"([])");
        }
    }

    // Slice that uses a non-consecutive subset of the dictionary (e.g. indices 1 and 2 but not 0).
    // Without position remapping, positions would point into the original dictionary while the
    // slice holds only the filtered dictionary -> wrong values or OOB. Verifies DoISlice remaps
    // positions to indices into the filtered dictionary.
    Y_UNIT_TEST(SliceSubsetOfDictionaryRemapsPositions) {
        TTrivialArray::TPlainBuilder builder;
        builder.AddRecord(0, "A");
        builder.AddRecord(1, "B");
        builder.AddRecord(2, "C");
        builder.AddRecord(3, "A");
        auto arr = builder.Finish(4);
        TChunkConstructionData info(
            arr->GetRecordsCount(), nullptr, arr->GetDataType(), NSerialization::TSerializerContainer::GetDefaultSerializer());
        auto dict = std::static_pointer_cast<TDictionaryArray>(NDictionary::TConstructor().Construct(arr, info).DetachResult());
        // Full dict order (map iteration): A, B, C -> indices 0, 1, 2. Positions: [0, 1, 2, 0].
        // Slice(1, 2) -> positions [1, 2] -> we use dict indices 1 and 2 (B and C), not 0.
        // Filtered dict = [B, C]. Old 1->0, 2->1. Positions must be remapped to [0, 1].
        auto slice = std::static_pointer_cast<TDictionaryArray>(dict->ISlice(1, 2));
        YDB_LOG_VERIFY(slice->GetType() == IChunkedArray::EType::Dictionary);
        Cerr << PrepareToCompare(slice->GetChunkedArray()->ToString()) << Endl;
        Cerr << PrepareToCompare(slice->GetDictionary()->ToString()) << Endl;
        Cerr << PrepareToCompare(slice->GetPositions()->ToString()) << Endl;
        YDB_LOG_VERIFY(PrepareToCompare(slice->GetChunkedArray()->ToString()) == R"([["B","C"]])");
        YDB_LOG_VERIFY(PrepareToCompare(slice->GetDictionary()->ToString()) == R"(["B","C"])");
        YDB_LOG_VERIFY(PrepareToCompare(slice->GetPositions()->ToString()) == R"([0,1])");
    }

    Y_UNIT_TEST(SlicePreservesNullDictionaryEntry) {
        TTrivialArray::TPlainBuilder builder;
        builder.AddRecord(0, "Alpha");
        builder.AddRecord(2, "Alpha");
        auto arr = builder.Finish(3);
        TChunkConstructionData info(
            arr->GetRecordsCount(), nullptr, arr->GetDataType(), NSerialization::TSerializerContainer::GetDefaultSerializer());
        auto dictionary = std::static_pointer_cast<TDictionaryArray>(NDictionary::TConstructor().Construct(arr, info).DetachResult());
        UNIT_ASSERT_VALUES_EQUAL(dictionary->GetDictionary()->null_count(), 1);

        auto slice = std::static_pointer_cast<TDictionaryArray>(dictionary->ISlice(1, 2));
        UNIT_ASSERT_VALUES_EQUAL(slice->GetDictionary()->null_count(), 1);
        UNIT_ASSERT_VALUES_EQUAL(slice->GetPositions()->null_count(), 1);
        UNIT_ASSERT(slice->IsNull(0));
        UNIT_ASSERT(!slice->IsNull(1));
    }

    Y_UNIT_TEST(Serialization) {
        TTrivialArray::TPlainBuilder builder;
        builder.AddRecord(0, "abc");
        builder.AddRecord(1, "abcd");
        builder.AddRecord(2, "abcd");
        builder.AddRecord(4, "abc");
        builder.AddRecord(6, "ab");
        builder.AddRecord(8, "");
        auto arr = builder.Finish(10);
        TChunkConstructionData info(
            arr->GetRecordsCount(), nullptr, arr->GetDataType(), NSerialization::TSerializerContainer::GetDefaultSerializer());
        auto dict = std::static_pointer_cast<TDictionaryArray>(NDictionary::TConstructor().Construct(arr, info).DetachResult());
        auto blobAndMeta = NDictionary::TConstructor().SerializeToBlobAndMeta(dict, info);
        TChunkConstructionData infoWithMeta(
            arr->GetRecordsCount(), nullptr, arr->GetDataType(), NSerialization::TSerializerContainer::GetDefaultSerializer(),
            std::nullopt, blobAndMeta.Meta);
        auto dictParsed = std::static_pointer_cast<TDictionaryArray>(
            NDictionary::TConstructor().DeserializeFromString(blobAndMeta.Blob, infoWithMeta).DetachResult());
        Cerr << PrepareToCompare(dictParsed->GetChunkedArray()->ToString()) << Endl;
        Cerr << PrepareToCompare(dictParsed->GetPositions()->ToString()) << Endl;
        Cerr << PrepareToCompare(dictParsed->GetDictionary()->ToString()) << Endl;
        YDB_LOG_VERIFY(PrepareToCompare(dictParsed->GetChunkedArray()->ToString()) == R"([["abc","abcd","abcd",null,"abc",null,"ab",null,"",null]])");
        YDB_LOG_VERIFY(PrepareToCompare(dictParsed->GetPositions()->ToString()) == R"([2,3,3,null,2,null,1,null,0,null])");
        YDB_LOG_VERIFY(PrepareToCompare(dictParsed->GetDictionary()->ToString()) == R"(["","ab","abc","abcd",null])");
    }

    Y_UNIT_TEST(BuildDictionaryOnlyReader) {
        TTrivialArray::TPlainBuilder builder;
        builder.AddRecord(0, "abc");
        builder.AddRecord(1, "abcd");
        builder.AddRecord(2, "abcd");
        builder.AddRecord(4, "abc");
        builder.AddRecord(6, "ab");
        builder.AddRecord(8, "");
        auto arr = builder.Finish(10);
        TChunkConstructionData info(
            arr->GetRecordsCount(), nullptr, arr->GetDataType(), NSerialization::TSerializerContainer::GetDefaultSerializer());
        auto dict = std::static_pointer_cast<TDictionaryArray>(NDictionary::TConstructor().Construct(arr, info).DetachResult());
        auto blobAndMeta = NDictionary::TConstructor().SerializeToBlobAndMeta(dict, info);
        const auto* dictData = dynamic_cast<const TDictionaryAccessorData*>(blobAndMeta.Meta.get());
        YDB_LOG_VERIFY(dictData);
        TString dictionaryBlobOnly(blobAndMeta.Blob.data(), dictData->DictionaryBlobSize);
        TChunkConstructionData infoWithMeta(
            arr->GetRecordsCount(), nullptr, arr->GetDataType(), NSerialization::TSerializerContainer::GetDefaultSerializer(),
            std::nullopt, blobAndMeta.Meta);
        auto conclusion = NDictionary::TConstructor::BuildDictionaryOnlyReader(dictionaryBlobOnly, infoWithMeta);
        YDB_LOG_VERIFY(conclusion.IsSuccess(),
            {"error", conclusion.GetErrorMessage()});
        auto dictionaryArray = conclusion.DetachResult();
        YDB_LOG_VERIFY(PrepareToCompare(dictionaryArray->ToString()) == PrepareToCompare(dict->GetDictionary()->ToString()));
        YDB_LOG_VERIFY(dictionaryArray->length() == dict->GetDictionary()->length());
    }

    Y_UNIT_TEST(ManyDistinctValuesUint16Positions) {
        // Use > 255 distinct values so positions are serialized as uint16 (not uint8).
        constexpr ui32 NumDistinct = 300;
        constexpr ui32 NumRecords = 320;
        TTrivialArray::TPlainBuilder builder(NumRecords, NumRecords * 16);
        for (ui32 i = 0; i < NumRecords; ++i) {
            if (i == 50 || i == 150 || i == 250) {
                continue; // nulls
            }
            TString v = "v" + ToString(i % NumDistinct);
            builder.AddRecord(i, v);
        }
        auto arr = builder.Finish(NumRecords);
        TChunkConstructionData info(
            arr->GetRecordsCount(), nullptr, arr->GetDataType(), NSerialization::TSerializerContainer::GetDefaultSerializer());
        auto dict = std::static_pointer_cast<TDictionaryArray>(NDictionary::TConstructor().Construct(arr, info).DetachResult());
        // Dictionary has 300 distinct values + null slot = 301 variants -> uint16 positions
        YDB_LOG_VERIFY(dict->GetPositions()->type()->id() == arrow::Type::UINT16);

        auto blobAndMeta = NDictionary::TConstructor().SerializeToBlobAndMeta(dict, info);
        const auto* dictData = dynamic_cast<const TDictionaryAccessorData*>(blobAndMeta.Meta.get());
        YDB_LOG_VERIFY(dictData);
        YDB_LOG_VERIFY(dictData->PositionsBlobSize > 0);

        TChunkConstructionData infoWithMeta(
            arr->GetRecordsCount(), nullptr, arr->GetDataType(), NSerialization::TSerializerContainer::GetDefaultSerializer(),
            std::nullopt, blobAndMeta.Meta);
        auto dictParsed = std::static_pointer_cast<TDictionaryArray>(
            NDictionary::TConstructor().DeserializeFromString(blobAndMeta.Blob, infoWithMeta).DetachResult());

        YDB_LOG_VERIFY(dictParsed->GetPositions()->type()->id() == arrow::Type::UINT16);
        YDB_LOG_VERIFY(dictParsed->GetDictionary()->length() == dict->GetDictionary()->length());
        YDB_LOG_VERIFY(dictParsed->GetChunkedArray()->length() == NumRecords);
        YDB_LOG_VERIFY(PrepareToCompare(dictParsed->GetChunkedArray()->ToString()) == PrepareToCompare(dict->GetChunkedArray()->ToString()));
    }

    // Corner cases around 254/255/256 variants: with and without nulls. Ensures positions type (uint8 vs uint16) and null slot are correct.
    void RunCornerCaseVariants(ui32 numDistinct, bool withNulls, arrow::Type::type expectedPositionsType) {
        const ui32 numRecords = numDistinct + (withNulls ? 1 : 0);
        TTrivialArray::TPlainBuilder builder(numRecords, numRecords * 16);
        for (ui32 i = 0; i < numRecords; ++i) {
            if (withNulls && i == numDistinct) {
                continue;
            }
            TString v = "v" + ToString(i % numDistinct);
            builder.AddRecord(i, v);
        }
        auto arr = builder.Finish(numRecords);
        TChunkConstructionData info(
            arr->GetRecordsCount(), nullptr, arr->GetDataType(), NSerialization::TSerializerContainer::GetDefaultSerializer());
        auto dict = std::static_pointer_cast<TDictionaryArray>(NDictionary::TConstructor().Construct(arr, info).DetachResult());
        YDB_LOG_VERIFY(dict->GetPositions()->type()->id() == expectedPositionsType,
            {"numDistinct", numDistinct},
            {"withNulls", withNulls},
            {"expected", static_cast<int>(expectedPositionsType)},
            {"actual", static_cast<int>(dict->GetPositions()->type()->id())});
        YDB_LOG_VERIFY(dict->GetDictionary()->length() == numDistinct + (withNulls ? 1 : 0));

        auto blobAndMeta = NDictionary::TConstructor().SerializeToBlobAndMeta(dict, info);
        TChunkConstructionData infoWithMeta(
            arr->GetRecordsCount(), nullptr, arr->GetDataType(), NSerialization::TSerializerContainer::GetDefaultSerializer(),
            std::nullopt, blobAndMeta.Meta);
        auto dictParsed = std::static_pointer_cast<TDictionaryArray>(
            NDictionary::TConstructor().DeserializeFromString(blobAndMeta.Blob, infoWithMeta).DetachResult());
        YDB_LOG_VERIFY(dictParsed->GetPositions()->type()->id() == expectedPositionsType);
        YDB_LOG_VERIFY(dictParsed->GetDictionary()->length() == dict->GetDictionary()->length());
        YDB_LOG_VERIFY(PrepareToCompare(dictParsed->GetChunkedArray()->ToString()) == PrepareToCompare(dict->GetChunkedArray()->ToString()));
    }

    Y_UNIT_TEST(CornerCase254NoNulls) {
        RunCornerCaseVariants(254, false, arrow::Type::UINT8); // 254 variants <= 255 -> uint8
    }
    Y_UNIT_TEST(CornerCase254WithNulls) {
        RunCornerCaseVariants(254, true, arrow::Type::UINT8); // 255 variants (254 + null), 255 <= 255 -> uint8
    }
    Y_UNIT_TEST(CornerCase255NoNulls) {
        RunCornerCaseVariants(255, false, arrow::Type::UINT8); // 255 variants <= 255 -> uint8
    }
    Y_UNIT_TEST(CornerCase255WithNulls) {
        RunCornerCaseVariants(255, true, arrow::Type::UINT16); // 256 variants > 255 -> uint16
    }
    Y_UNIT_TEST(CornerCase256NoNulls) {
        RunCornerCaseVariants(256, false, arrow::Type::UINT16); // 256 variants > 255 -> uint16
    }
    Y_UNIT_TEST(CornerCase256WithNulls) {
        RunCornerCaseVariants(256, true, arrow::Type::UINT16); // 257 variants -> uint16
    }

    // Low-cardinality column with nulls: records "abc","abcd","abcd",null,"abc",null,"ab",null,null,null.
    // Distinct non-null values {ab, abc, abcd} => dictionary ["ab","abc","abcd", null-slot].
    std::shared_ptr<TDictionaryArray> BuildSimpleDict() {
        TTrivialArray::TPlainBuilder builder;
        builder.AddRecord(0, "abc");
        builder.AddRecord(1, "abcd");
        builder.AddRecord(2, "abcd");
        builder.AddRecord(4, "abc");
        builder.AddRecord(6, "ab");
        auto arr = builder.Finish(10);
        TChunkConstructionData info(
            arr->GetRecordsCount(), nullptr, arr->GetDataType(), NSerialization::TSerializerContainer::GetDefaultSerializer());
        return std::static_pointer_cast<TDictionaryArray>(NDictionary::TConstructor().Construct(arr, info).DetachResult());
    }

    // VisitValues is the per-record view: it must reconstruct the full-length array (one entry per
    // record, nulls in place, order preserved, duplicates present), NOT the deduplicated dictionary.
    // This is what record-indexed callers (e.g. sub-column JSON path evaluation) rely on.
    Y_UNIT_TEST(VisitValues) {
        auto dict = BuildSimpleDict();
        std::vector<std::shared_ptr<arrow::Array>> visited;
        dict->VisitValues([&](std::shared_ptr<arrow::Array> arr) {
            YDB_LOG_VERIFY(arr);
            visited.emplace_back(arr);
        });
        YDB_LOG_VERIFY(visited.size() == 1,
            {"size", visited.size()});
        YDB_LOG_VERIFY((ui32)visited[0]->length() == dict->GetRecordsCount(),
            {"len", visited[0]->length()});
        YDB_LOG_VERIFY(PrepareToCompare(visited[0]->ToString()) == R"(["abc","abcd","abcd",null,"abc",null,"ab",null,null,null])",
            {"actual", PrepareToCompare(visited[0]->ToString())});
        YDB_LOG_VERIFY(PrepareToCompare(visited[0]->ToString()) == PrepareToCompare(dict->GetChunkedArray()->chunk(0)->ToString()));
    }

    // VisitDistinctValues is the value-set view for set-membership indexing: it hands over the
    // deduplicated dictionary directly (no reconstruction). The visited array holds each distinct value
    // once (plus the trailing null slot) -- strictly shorter than the record count, and never a duplicate
    // ("abcd" appears twice per record but once here).
    Y_UNIT_TEST(VisitDistinctValues) {
        auto dict = BuildSimpleDict();
        std::vector<std::shared_ptr<arrow::Array>> visited;
        dict->VisitDistinctValues([&](std::shared_ptr<arrow::Array> arr) {
            YDB_LOG_VERIFY(arr);
            visited.emplace_back(arr);
        });
        YDB_LOG_VERIFY(visited.size() == 1,
            {"size", visited.size()});
        // Deduplicated: length == #distinct (+ null slot), strictly less than the record count.
        YDB_LOG_VERIFY((ui32)visited[0]->length() < dict->GetRecordsCount(),
            {"len", visited[0]->length()});
        YDB_LOG_VERIFY(PrepareToCompare(visited[0]->ToString()) == R"(["ab","abc","abcd",null])",
            {"actual", PrepareToCompare(visited[0]->ToString())});
    }

    void CheckVisitValuesWithoutNullsPreservesDataSize(const std::shared_ptr<IChunkedArray>& source) {
        TChunkConstructionData info(
            source->GetRecordsCount(), nullptr, source->GetDataType(), NSerialization::TSerializerContainer::GetDefaultSerializer());
        auto dict = std::static_pointer_cast<TDictionaryArray>(NDictionary::TConstructor().Construct(source, info).DetachResult());

        std::shared_ptr<arrow::Array> decoded;
        dict->VisitValues([&](std::shared_ptr<arrow::Array> array) {
            decoded = std::move(array);
        });

        YDB_LOG_VERIFY(!HasNulls(decoded));
        YDB_LOG_VERIFY(GetArrayDataSize(decoded) == GetArrayDataSize(source->GetChunkedArray()->chunk(0)));
    }

    Y_UNIT_TEST(VisitValuesWithoutNullsPreservesStringDataSize) {
        TTrivialArray::TPlainBuilder builder;
        builder.AddRecord(0, "abc");
        builder.AddRecord(1, "abcd");
        builder.AddRecord(2, "abc");
        CheckVisitValuesWithoutNullsPreservesDataSize(builder.Finish(3));
    }

    Y_UNIT_TEST(VisitValuesWithoutNullsPreservesBooleanDataSize) {
        TTrivialArray::TPlainBuilder<arrow::BooleanType> builder;
        builder.AddValue(0, true);
        builder.AddValue(1, false);
        builder.AddValue(2, true);
        CheckVisitValuesWithoutNullsPreservesDataSize(builder.Finish(3));
    }

    Y_UNIT_TEST(NullDefaultUsesNullPositions) {
        TChunkConstructionData info(3, nullptr, arrow::utf8(), NSerialization::TSerializerContainer::GetDefaultSerializer());
        auto dict = std::static_pointer_cast<TDictionaryArray>(NDictionary::TConstructor().ConstructDefault(info).DetachResult());

        UNIT_ASSERT_VALUES_EQUAL(dict->GetPositions()->null_count(), 3);
        UNIT_ASSERT_VALUES_EQUAL(dict->GetNullsCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(dict->GetDictionary()->length(), 1);
        UNIT_ASSERT_VALUES_EQUAL(dict->GetDictionary()->null_count(), 1);
        for (ui32 i = 0; i < 3; ++i) {
            UNIT_ASSERT(dict->IsNull(i));
        }
        UNIT_ASSERT_VALUES_EQUAL(PrepareToCompare(dict->GetChunkedArray()->ToString()), R"([[null,null,null]])");
    }

    Y_UNIT_TEST(LegacyNullDefaultUsesReferencedNull) {
        auto dictionary = TThreadSimpleArraysCache::GetNull(arrow::utf8(), 1);
        auto positions = TThreadSimpleArraysCache::GetConst(arrow::uint8(), std::make_shared<arrow::UInt8Scalar>(0), 3);

        const auto checkNulls = [](const std::shared_ptr<TDictionaryArray>& array) {
            UNIT_ASSERT_VALUES_EQUAL(array->GetPositions()->null_count(), 0);
            UNIT_ASSERT_VALUES_EQUAL(array->GetDictionary()->null_count(), 1);
            for (ui32 i = 0; i < 3; ++i) {
                UNIT_ASSERT(array->IsNull(i));
            }
            UNIT_ASSERT_VALUES_EQUAL(array->GetNullsCount(), 3);
        };

        auto legacy = std::make_shared<TDictionaryArray>(dictionary, positions);
        checkNulls(legacy);

        auto serializer = NSerialization::TSerializerContainer::GetDefaultSerializer();
        TChunkConstructionData info(3, nullptr, arrow::utf8(), serializer);
        auto blobAndMeta = NDictionary::TConstructor().SerializeToBlobAndMeta(legacy, info);
        TChunkConstructionData infoWithMeta(3, nullptr, arrow::utf8(), serializer, std::nullopt, blobAndMeta.Meta);
        auto restored = std::static_pointer_cast<TDictionaryArray>(
            NDictionary::TConstructor().DeserializeFromString(blobAndMeta.Blob, infoWithMeta).DetachResult());
        checkNulls(restored);
    }

    Y_UNIT_TEST(SlicedSingleValueWithNullPositionsIsNotOneValue) {
        TTrivialArray::TPlainBuilder<> dictionaryBuilder;
        dictionaryBuilder.AddRecord(0, "Alpha");
        dictionaryBuilder.AddNull(1);
        TTrivialArray::TPlainBuilder<arrow::UInt8Type> positionsBuilder;
        positionsBuilder.AddValue(0, 0);
        positionsBuilder.AddNull(1);
        positionsBuilder.AddValue(2, 0);

        auto dictionary = std::make_shared<TDictionaryArray>(dictionaryBuilder.Finish(2)->GetChunkedArray()->chunk(0),
                                                             positionsBuilder.Finish(3)->GetChunkedArray()->chunk(0));
        auto sliced = dictionary->ISlice(0, 3);
        UNIT_ASSERT(sliced->GetType() == IChunkedArray::EType::Dictionary);
        sliced->VisitDistinctValues([](const std::shared_ptr<arrow::Array>& values) {
            UNIT_ASSERT_VALUES_EQUAL(values->length(), 2);
        });
        UNIT_ASSERT_VALUES_EQUAL(sliced->GetNullsCount(), 1);

        std::shared_ptr<arrow::Scalar> value;
        const auto oneValue = sliced->CheckOneValueAccessor(value);
        UNIT_ASSERT(oneValue && !*oneValue);
    }

    Y_UNIT_TEST(AllNullPositionsAreOneNullValue) {
        TTrivialArray::TPlainBuilder<> dictionaryBuilder;
        dictionaryBuilder.AddRecord(0, "Alpha");
        TTrivialArray::TPlainBuilder<arrow::UInt8Type> positionsBuilder;
        auto dictionary = std::make_shared<TDictionaryArray>(dictionaryBuilder.Finish(1)->GetChunkedArray()->chunk(0),
                                                             positionsBuilder.Finish(2)->GetChunkedArray()->chunk(0));

        std::shared_ptr<arrow::Scalar> value;
        const auto oneValue = dictionary->CheckOneValueAccessor(value);
        UNIT_ASSERT(oneValue && *oneValue);
        UNIT_ASSERT(value && !value->is_valid);
        UNIT_ASSERT(value->type->Equals(arrow::utf8()));
    }

    Y_UNIT_TEST(HasNoNullsWithValidDictionaryAndPositions) {
        auto dictionary = TThreadSimpleArraysCache::GetConst(arrow::uint8(), std::make_shared<arrow::UInt8Scalar>(1), 1);
        auto positions = TThreadSimpleArraysCache::GetConst(arrow::uint8(), std::make_shared<arrow::UInt8Scalar>(0), 2);
        UNIT_ASSERT(std::make_shared<TDictionaryArray>(dictionary, positions)->HasNulls() == false);
    }

    Y_UNIT_TEST(HasNullsFromPositions) {
        auto dictionary = TThreadSimpleArraysCache::GetConst(arrow::uint8(), std::make_shared<arrow::UInt8Scalar>(1), 1);
        TTrivialArray::TPlainBuilder<arrow::UInt8Type> positionsBuilder;
        positionsBuilder.AddValue(0, 0);
        positionsBuilder.AddNull(1);
        auto positions = positionsBuilder.Finish(2)->GetChunkedArray()->chunk(0);
        UNIT_ASSERT(std::make_shared<TDictionaryArray>(dictionary, positions)->HasNulls() == true);
    }

    Y_UNIT_TEST(HasNullsFromLegacySingleNullDictionary) {
        auto dictionary = TThreadSimpleArraysCache::GetNull(arrow::uint8(), 1);
        auto positions = TThreadSimpleArraysCache::GetConst(arrow::uint8(), std::make_shared<arrow::UInt8Scalar>(0), 2);
        UNIT_ASSERT(std::make_shared<TDictionaryArray>(dictionary, positions)->HasNulls() == true);
    }

    Y_UNIT_TEST(UnusedNullDictionaryEntryDoesNotAddNulls) {
        TTrivialArray::TPlainBuilder<arrow::UInt8Type> dictionaryBuilder;
        dictionaryBuilder.AddValue(0, 1);
        dictionaryBuilder.AddNull(1);
        auto dictionary = dictionaryBuilder.Finish(2)->GetChunkedArray()->chunk(0);
        auto positions = TThreadSimpleArraysCache::GetConst(arrow::uint8(), std::make_shared<arrow::UInt8Scalar>(0), 2);
        UNIT_ASSERT(std::make_shared<TDictionaryArray>(dictionary, positions)->HasNulls() == false);
    }

    Y_UNIT_TEST(ReferencedNullDictionaryEntryHasNulls) {
        TTrivialArray::TPlainBuilder<arrow::UInt8Type> dictionaryBuilder;
        dictionaryBuilder.AddValue(0, 1);
        dictionaryBuilder.AddNull(1);
        auto dictionary = dictionaryBuilder.Finish(2)->GetChunkedArray()->chunk(0);
        TTrivialArray::TPlainBuilder<arrow::UInt8Type> positionsBuilder;
        positionsBuilder.AddValue(0, 0);
        positionsBuilder.AddValue(1, 1);
        auto positions = positionsBuilder.Finish(2)->GetChunkedArray()->chunk(0);
        UNIT_ASSERT(std::make_shared<TDictionaryArray>(dictionary, positions)->HasNulls() == true);
    }

    Y_UNIT_TEST(HasNullsWithWideAndSlicedPositions) {
        const auto check = []<class TPositionType>(const ui32 nullIndex) {
            arrow::UInt8Builder dictionaryBuilder;
            UNIT_ASSERT(dictionaryBuilder.AppendValues(std::vector<ui8>(nullIndex, 1)).ok());
            UNIT_ASSERT(dictionaryBuilder.AppendNull().ok());
            const auto dictionary = dictionaryBuilder.Finish().ValueOrDie();

            typename arrow::TypeTraits<TPositionType>::BuilderType positionsBuilder;
            UNIT_ASSERT(positionsBuilder.Append(0).ok());
            UNIT_ASSERT(positionsBuilder.Append(static_cast<typename TPositionType::c_type>(nullIndex)).ok());
            UNIT_ASSERT(positionsBuilder.Append(0).ok());
            const auto positions = positionsBuilder.Finish().ValueOrDie();

            UNIT_ASSERT(TDictionaryArray(dictionary, positions).HasNulls() == true);
            UNIT_ASSERT(TDictionaryArray(dictionary, positions->Slice(1, 1)).HasNulls() == true);
            UNIT_ASSERT(TDictionaryArray(dictionary, positions->Slice(2, 1)).HasNulls() == false);
            UNIT_ASSERT(TDictionaryArray(dictionary, positions->Slice(1, 0)).HasNulls() == false);
        };
        check.operator()<arrow::UInt8Type>(1);
        check.operator()<arrow::UInt16Type>(256);
        check.operator()<arrow::UInt32Type>(65536);
    }

    Y_UNIT_TEST(DistinctValuesChecksNullPositions) {
        auto dictionary = TThreadSimpleArraysCache::GetConst(arrow::uint8(), std::make_shared<arrow::UInt8Scalar>(1), 1);
        auto positions = NKikimr::NKernels::UInt8VecToArray({0, std::nullopt});

        ui32 nullVisits = 0;
        ui32 valueVisits = 0;
        TDictionaryArray(dictionary, positions).VisitDistinctValues([&](const std::shared_ptr<arrow::Array>& values) {
            UNIT_ASSERT_VALUES_EQUAL(values->length(), 1);
            UNIT_ASSERT(values->type()->Equals(dictionary->type()));
            if (values->IsNull(0)) {
                ++nullVisits;
            } else {
                ++valueVisits;
            }
        });
        UNIT_ASSERT_VALUES_EQUAL(nullVisits, 1);
        UNIT_ASSERT_VALUES_EQUAL(valueVisits, 1);
    }
};
