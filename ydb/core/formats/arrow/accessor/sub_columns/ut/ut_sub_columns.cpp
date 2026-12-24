#include <ydb/core/formats/arrow/accessor/common/chunk_data.h>
#include <ydb/core/formats/arrow/accessor/composite/accessor.h>
#include <ydb/core/formats/arrow/accessor/dictionary/accessor.h>
#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/accessor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/constructor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/data_extractor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/iterators.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/json_value_path.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/formats/arrow/serializer/abstract.h>

#include "ut_helpers.h"

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_binary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>

#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/types/binary_json/read.h>
#include <yql/essentials/types/binary_json/write.h>

#include <regex>

using NKikimr::NArrow::NAccessor::NSubColumns::NTesting::PrintBinaryJsons;

Y_UNIT_TEST_SUITE(SubColumnsArrayAccessor) {
    using namespace NKikimr::NArrow::NAccessor;
    using namespace NKikimr::NArrow;
    using namespace NKikimr;

    std::string PrepareToCompare(const std::string& str) {
        return std::regex_replace(str, std::regex(" |\\n"), "");
    }

    Y_UNIT_TEST(EmptyOthers){
        auto arrEmpty = NSubColumns::TOthersData::BuildEmpty();
        auto arrSliceEmpty = arrEmpty.Slice(0, 1000, NSubColumns::TSettings());
        AFL_VERIFY(arrSliceEmpty.GetRecords()->num_rows() == 0);
        AFL_VERIFY(arrSliceEmpty.GetRecords()->GetColumnsCount() == (ui32)NSubColumns::TOthersData::GetSchema()->num_fields());
    }

    Y_UNIT_TEST(SlicesDef) {
        for (ui32 colsCount = 0; colsCount < 5; ++colsCount) {
            NSubColumns::TSettings settings(4, colsCount, 0, 0, NKikimr::NArrow::NAccessor::NSubColumns::TDataAdapterContainer::GetDefault());

            const std::vector<TString> jsons = {
                R"({"a" : 1, "b" : 1, "c" : "1111"})",
                "null",
                R"({"a1" : 2, "b" : 2, "c" : "2222"})",
                R"({"a" : 3, "b" : 3, "c" : "3333"})",
                "null",
                R"({"a" : 5, "b1" : 5})",
            };

            TTrivialArray::TPlainBuilder<arrow::BinaryType> arrBuilder;
            ui32 idx = 0;
            for (auto&& i : jsons) {
                if (i != "null") {
                    auto v = NBinaryJson::SerializeToBinaryJson(i);
                    NBinaryJson::TBinaryJson* bJson = std::get_if<NBinaryJson::TBinaryJson>(&v);
                    arrBuilder.AddRecord(idx, std::string_view(bJson->data(), bJson->size()));
                }
                ++idx;
            }
            auto bJsonArr = arrBuilder.Finish(jsons.size());
            auto arrData = TSubColumnsArray::Make(bJsonArr, settings, bJsonArr->GetDataType()).DetachResult();
            Cerr << "Original data: " << arrData->DebugJson() << Endl;
            UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(arrData->GetChunkedArray()), R"([[{"a":1,"b":1,"c":"1111"},null,{"a1":2,"b":2,"c":"2222"},{"a":3,"b":3,"c":"3333"},null,{"a":5,"b1":5}]])");
            {
                auto arrSlice = arrData->ISlice(1, 1);
                UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(arrSlice->GetChunkedArray()), R"([[null]])");
            }
            {
                auto arrSlice = arrData->ISlice(5, 1);
                UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(arrSlice->GetChunkedArray()), R"([[{"a":5,"b1":5}]])");
            }
            {
                auto arrSlice = arrData->ISlice(0, 6);
                UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(arrSlice->GetChunkedArray()), R"([[{"a":1,"b":1,"c":"1111"},null,{"a1":2,"b":2,"c":"2222"},{"a":3,"b":3,"c":"3333"},null,{"a":5,"b1":5}]])");
            }
            {
                auto arrSlice = arrData->ISlice(0, 5);
                UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(arrSlice->GetChunkedArray()), R"([[{"a":1,"b":1,"c":"1111"},null,{"a1":2,"b":2,"c":"2222"},{"a":3,"b":3,"c":"3333"},null]])");
            }
            {
                auto arrSlice = arrData->ISlice(0, 0);
                UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(arrSlice->GetChunkedArray()), R"([])");
                UNIT_ASSERT_VALUES_EQUAL(arrSlice->DebugJson()["internal"]["columns_data"]["stats"].GetStringRobust(), R"({"accessor":[],"value_type":[],"size":[],"key_names":[],"records":[]})");
                UNIT_ASSERT_VALUES_EQUAL(arrSlice->DebugJson()["internal"]["others_data"]["stats"].GetStringRobust(), R"({"accessor":[],"value_type":[],"size":[],"key_names":[],"records":[]})");
            }
            {
                auto arrSlice = arrData->ISlice(0, 2);
                UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(arrSlice->GetChunkedArray()), R"([[{"a":1,"b":1,"c":"1111"},null]])");
                if (colsCount == 1) {
                    UNIT_ASSERT_VALUES_EQUAL(arrSlice->DebugJson()["internal"]["columns_data"]["stats"].GetStringRobust(), R"({"accessor":[1],"value_type":[0],"size":[34],"key_names":["\"c\""],"records":[1]})");
                    UNIT_ASSERT_VALUES_EQUAL(arrSlice->DebugJson()["internal"]["others_data"]["stats"].GetStringRobust(), R"({"accessor":[1,1],"value_type":[0,0],"size":[24,24],"key_names":["\"a\"","\"b\""],"records":[1,1]})");
                }
            }
            {
                auto arrSlice = arrData->ISlice(0, 3);
                UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(arrSlice->GetChunkedArray()), R"([[{"a":1,"b":1,"c":"1111"},null,{"a1":2,"b":2,"c":"2222"}]])");
                if (colsCount == 1) {
                    UNIT_ASSERT_VALUES_EQUAL(arrSlice->DebugJson()["internal"]["columns_data"]["stats"].GetStringRobust(), R"({"accessor":[1],"value_type":[0],"size":[63],"key_names":["\"c\""],"records":[2]})");
                    UNIT_ASSERT_VALUES_EQUAL(arrSlice->DebugJson()["internal"]["others_data"]["stats"].GetStringRobust(), R"({"accessor":[1,1,1],"value_type":[0,0,0],"size":[24,24,48],"key_names":["\"a\"","\"a1\"","\"b\""],"records":[1,1,2]})");
                }
            }
            {
                auto arrSlice = arrData->ISlice(3, 3);
                UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(arrSlice->GetChunkedArray()), R"([[{"a":3,"b":3,"c":"3333"},null,{"a":5,"b1":5}]])");
                if (colsCount == 1) {
                    UNIT_ASSERT_VALUES_EQUAL(arrSlice->DebugJson()["internal"]["columns_data"]["stats"].GetStringRobust(), R"({"accessor":[1],"value_type":[0],"size":[38],"key_names":["\"c\""],"records":[1]})");
                    UNIT_ASSERT_VALUES_EQUAL(arrSlice->DebugJson()["internal"]["others_data"]["stats"].GetStringRobust(), R"({"accessor":[1,1,1],"value_type":[0,0,0],"size":[48,24,24],"key_names":["\"a\"","\"b\"","\"b1\""],"records":[2,1,1]})");
                }
            }
        }
    }

    Y_UNIT_TEST(DictionaryColumns) {
        using namespace NKikimr::NArrow::NAccessor::NSubColumns;
        // dictionaryKff = 2: a separated column is dictionary-encoded when
        // distinct * 2 <= usageCount. othersFraction = 0 => everything separated.
        NSubColumns::TSettings settings(4, 1024, 0, 0, TDataAdapterContainer::GetDefault(), /*dictionaryKff*/ 2);

        std::vector<TString> jsons;
        for (ui32 i = 0; i < 40; ++i) {
            // "c" repeats over 2 distinct values -> dictionary; "a" is all distinct -> plain.
            jsons.push_back(TStringBuilder() << R"({"a":")" << i << R"(","c":")" << (i % 2 ? "xxxx" : "yyyy") << R"("})");
        }

        TTrivialArray::TPlainBuilder<arrow::BinaryType> arrBuilder;
        ui32 idx = 0;
        for (auto&& i : jsons) {
            auto v = NBinaryJson::SerializeToBinaryJson(i);
            NBinaryJson::TBinaryJson* bJson = std::get_if<NBinaryJson::TBinaryJson>(&v);
            UNIT_ASSERT(bJson);
            arrBuilder.AddRecord(idx++, std::string_view(bJson->data(), bJson->size()));
        }
        auto bJsonArr = arrBuilder.Finish(jsons.size());
        auto arrData = TSubColumnsArray::Make(bJsonArr, settings, bJsonArr->GetDataType()).DetachResult();

        // At least one separated column ("c") must be dictionary-encoded.
        const auto& cstats = arrData->GetColumnsData().GetStats();
        bool anyDict = false;
        for (ui32 i = 0; i < cstats.GetColumnsCount(); ++i) {
            anyDict |= (cstats.GetAccessorType(i) == IChunkedArray::EType::Dictionary);
        }
        UNIT_ASSERT_C(anyDict, "expected at least one dictionary column: " + arrData->DebugJson().GetStringRobust());

        const TString original = PrintBinaryJsons(arrData->GetChunkedArray());

        // Full serialize -> deserialize round-trip must reconstruct identical values.
        auto serializer = NSerialization::TSerializerContainer::GetDefaultSerializer();
        TChunkConstructionData cData(arrData->GetRecordsCount(), nullptr, arrow::binary(), serializer);
        const TString blob = arrData->SerializeToString(cData);
        NSubColumns::TConstructor constructor(settings);
        auto restored = constructor.DeserializeFromString(blob, cData).DetachResult();
        UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(restored->GetChunkedArray()), original);
    }

    void CheckCompositeValues(const std::shared_ptr<IChunkedArray>& first, const std::shared_ptr<IChunkedArray>& second,
                              const std::vector<std::pair<ui32, TStringBuf>>& expected) {
        using namespace NKikimr::NArrow::NAccessor::NSubColumns;

        TCompositeChunkedArray::TBuilder builder(arrow::binary());
        builder.AddChunk(first);
        builder.AddChunk(second);
        const ui32 recordsCount = first->GetRecordsCount() + second->GetRecordsCount();

        auto statsBuilder = TDictStats::MakeBuilder();
        statsBuilder.Add(TString(R"("a")"), expected.size(), 0, first->GetType(), EValueType::String);
        auto stats = statsBuilder.Finish();
        auto records = std::make_shared<TGeneralContainer>(recordsCount);
        records->AddField(stats.GetField(0), builder.Finish()).Validate();

        auto iterator = TColumnsData(stats, records).BuildIterator(0);
        for (const auto& [recordIndex, value] : expected) {
            UNIT_ASSERT(iterator.IsValid());
            UNIT_ASSERT_VALUES_EQUAL(iterator.GetCurrentRecordIndex(), recordIndex);
            const auto actual = iterator.GetValue().GetScalarOptional();
            UNIT_ASSERT(actual);
            UNIT_ASSERT_VALUES_EQUAL(*actual, value);
            iterator.Next();
        }
        UNIT_ASSERT(!iterator.IsValid());
    }

    Y_UNIT_TEST(DictionaryThenPlainCompositeUsesGlobalChunkAddress) {
        arrow::BinaryBuilder dictionaryBuilder;
        AFL_VERIFY(dictionaryBuilder.Append("dict-a").ok());
        AFL_VERIFY(dictionaryBuilder.Append("dict-b").ok());
        std::shared_ptr<arrow::Array> dictionary;
        AFL_VERIFY(dictionaryBuilder.Finish(&dictionary).ok());

        arrow::UInt8Builder positionsBuilder;
        AFL_VERIFY(positionsBuilder.Append(0).ok());
        AFL_VERIFY(positionsBuilder.Append(1).ok());
        std::shared_ptr<arrow::Array> positions;
        AFL_VERIFY(positionsBuilder.Finish(&positions).ok());

        TTrivialArray::TPlainBuilder<arrow::BinaryType> plainBuilder;
        plainBuilder.AddRecord(0, "plain-a");
        plainBuilder.AddRecord(1, "plain-b");
        CheckCompositeValues(std::make_shared<TDictionaryArray>(dictionary, positions), plainBuilder.Finish(2),
                             {{0, "dict-a"}, {1, "dict-b"}, {2, "plain-a"}, {3, "plain-b"}});
    }

    Y_UNIT_TEST(PlainThenSparseCompositeUsesGlobalChunkAddress) {
        TTrivialArray::TPlainBuilder<arrow::BinaryType> plainBuilder;
        plainBuilder.AddRecord(0, "plain-a");
        plainBuilder.AddRecord(1, "plain-b");

        TSparsedArray::TSparsedBuilder<arrow::BinaryType> sparseBuilder(nullptr, 1, 0);
        sparseBuilder.AddRecord(1, "sparse");
        CheckCompositeValues(plainBuilder.Finish(2), sparseBuilder.Finish(3),
                             {{0, "plain-a"}, {1, "plain-b"}, {3, "sparse"}});
    }

    Y_UNIT_TEST(OrderedIteratorSkipsNullValues) {
        auto statsBuilder = NSubColumns::TDictStats::MakeBuilder();
        statsBuilder.Add(TString(R"("a")"), 1, 0, IChunkedArray::EType::SparsedArray, NSubColumns::EValueType::String);
        auto stats = statsBuilder.Finish();

        TSparsedArray::TSparsedBuilder<arrow::BinaryType> values(
            std::make_shared<arrow::BinaryScalar>(arrow::Buffer::FromString("default")), 1, 0);
        values.AddNull(0);
        auto records = std::make_shared<TGeneralContainer>(1);
        records->AddField(stats.GetField(0), values.Finish(1)).Validate();

        NSubColumns::TReadIteratorOrderedKeys iterator(NSubColumns::TColumnsData(stats, records), NSubColumns::TOthersData::BuildEmpty());
        ui32 valuesCount = 0;
        iterator.ReadRecord(0, [](ui32) {}, [&](ui32, const NSubColumns::TGeneralIterator&, bool) { ++valuesCount; }, [] {});
        UNIT_ASSERT_VALUES_EQUAL(valuesCount, 0);
    }

    Y_UNIT_TEST(FiltersDef) {
        for (ui32 colsCount = 0; colsCount < 5; ++colsCount) {
            NSubColumns::TSettings settings(4, colsCount, 0, 0, NKikimr::NArrow::NAccessor::NSubColumns::TDataAdapterContainer::GetDefault());

            const std::vector<TString> jsons = {
                R"({"a" : 1, "b" : 1, "c" : "111"})",
                "null",
                R"({"a1" : 2, "b" : 2, "c" : "222"})",
                R"({"a" : 3, "b" : 3, "c" : "333"})",
                "null",
                R"({"a" : 5, "b1" : 5})",
            };

            TTrivialArray::TPlainBuilder<arrow::BinaryType> arrBuilder;
            ui32 idx = 0;
            for (auto&& i : jsons) {
                if (i != "null") {
                    auto v = NBinaryJson::SerializeToBinaryJson(i);
                    NBinaryJson::TBinaryJson* bJson = std::get_if<NBinaryJson::TBinaryJson>(&v);
                    arrBuilder.AddRecord(idx, std::string_view(bJson->data(), bJson->size()));
                }
                ++idx;
            }
            auto bJsonArr = arrBuilder.Finish(jsons.size());
            auto arrData = TSubColumnsArray::Make(bJsonArr, settings, bJsonArr->GetDataType()).DetachResult();
            Cerr << arrData->DebugJson() << Endl;
            AFL_VERIFY(PrintBinaryJsons(arrData->GetChunkedArray()) == R"([[{"a":1,"b":1,"c":"111"},null,{"a1":2,"b":2,"c":"222"},{"a":3,"b":3,"c":"333"},null,{"a":5,"b1":5}]])")(
                    "string", PrintBinaryJsons(arrData->GetChunkedArray()));
            {
                TColumnFilter filter = TColumnFilter::BuildAllowFilter();
                filter.Add(true, 1);
                filter.Add(false, 1);
                filter.Add(true, 1);
                filter.Add(false, 1);
                filter.Add(true, 1);
                filter.Add(false, 1);
                auto arrSlice = filter.Apply(arrData);
                AFL_VERIFY(PrintBinaryJsons(arrSlice->GetChunkedArray()) == R"([[{"a":1,"b":1,"c":"111"},{"a1":2,"b":2,"c":"222"},null]])")(
                        "string", PrintBinaryJsons(arrSlice->GetChunkedArray()));
            }
            {
                TColumnFilter filter = TColumnFilter::BuildAllowFilter();
                filter.Add(false, 1);
                filter.Add(true, 1);
                filter.Add(false, 1);
                filter.Add(true, 1);
                filter.Add(false, 1);
                filter.Add(true, 1);
                auto arrSlice = filter.Apply(arrData);
                AFL_VERIFY(PrintBinaryJsons(arrSlice->GetChunkedArray()) == R"([[null,{"a":3,"b":3,"c":"333"},{"a":5,"b1":5}]])")(
                    "string", PrintBinaryJsons(arrSlice->GetChunkedArray()));
            }
            {
                TColumnFilter filter = TColumnFilter::BuildAllowFilter();
                filter.Add(false, 1);
                filter.Add(true, 3);
                filter.Add(false, 2);
                auto arrSlice = filter.Apply(arrData);
                AFL_VERIFY(PrintBinaryJsons(arrSlice->GetChunkedArray()) == R"([[null,{"a1":2,"b":2,"c":"222"},{"a":3,"b":3,"c":"333"}]])")(
                        "string", PrintBinaryJsons(arrSlice->GetChunkedArray()));
            }
            {
                TColumnFilter filter = TColumnFilter::BuildAllowFilter();
                filter.Add(false, 1);
                filter.Add(true, 1);
                filter.Add(false, 4);
                auto arrSlice = filter.Apply(arrData);
                AFL_VERIFY(PrintBinaryJsons(arrSlice->GetChunkedArray()) == R"([[null]])")(
                    "string", PrintBinaryJsons(arrSlice->GetChunkedArray()));
            }
            {
                TColumnFilter filter = TColumnFilter::BuildAllowFilter();
                filter.Add(true, 1);
                filter.Add(false, 5);
                auto arrSlice = filter.Apply(arrData);
                AFL_VERIFY(PrintBinaryJsons(arrSlice->GetChunkedArray()) == R"([[{"a":1,"b":1,"c":"111"}]])")(
                    "string", PrintBinaryJsons(arrSlice->GetChunkedArray()));
            }
        }
    }

    Y_UNIT_TEST(JsonRestorer) {
        NKikimr::NArrow::NAccessor::TJsonRestorer restorer;
<<<<<<< HEAD
        restorer.SetValueByPath("a", "b");
        restorer.SetValueByPath(R"("b"."c")", "d");
        restorer.SetValueByPath("p.q", "r");
        restorer.SetValueByPath(R"("d'".e)", "f");
        restorer.SetValueByPath(R"("g.h.".i)", "j");
        restorer.SetValueByPath(R"(".".k)", "l");
        restorer.SetValueByPath(R"("\"")", "o");
        restorer.SetValueByPath(R"("\'")", "p");
=======
        const auto setValue = [&](const TStringBuf path, const NJson::TJsonValue& value) {
            auto parsedResult = NSubColumns::ParseJsonPathAsSubcolumn(NSubColumns::ToJsonPath(path.empty() ? "\"\"" : path));
            UNIT_ASSERT_C(parsedResult.IsSuccess(), parsedResult.GetErrorMessage());
            restorer.SetValueByPath(parsedResult.DetachResult().Items, value);
        };
        setValue("a", "b");
        setValue(R"("b"."c")", "d");
        setValue("p.q", "r");
        setValue(R"("d'".e)", "f");
        setValue(R"("g.h.".i)", "j");
        setValue(R"(".".k)", "l");
        setValue(R"("\"")", "o");
        setValue(R"("\'")", "p");
>>>>>>> 0d3ebf1e8ee ([YDBBUGS-1414] Handle JsonPaths that do not match with subcolumns. (#64531))

        NJson::TJsonValue expected;
        expected["a"] = "b";
        expected["b"]["c"] = "d";
        expected["p.q"] = "r";
        expected["d'"]["e"] = "f";
        expected["g.h."]["i"] = "j";
        expected["."]["k"] = "l";
        expected["\""] = "o";
        expected["'"] = "p";

        UNIT_ASSERT_VALUES_EQUAL(expected, restorer.GetResult());
    }

    Y_UNIT_TEST(ValidateSubcolumnPath) {
        UNIT_ASSERT(NSubColumns::IsValidSubcolumnPath(R"($."type")"));
        UNIT_ASSERT(NSubColumns::IsValidSubcolumnPath(R"($."deployment.environment")"));
        UNIT_ASSERT(!NSubColumns::IsValidSubcolumnPath(R"("deployment.environment")"));

        const auto invalidResult = NSubColumns::ValidateSubcolumnPath(R"("deployment.environment")");
        UNIT_ASSERT(invalidResult.IsFail());
        UNIT_ASSERT(invalidResult.GetErrorMessage().Contains("Unsupported path"));
    }

<<<<<<< HEAD
    Y_UNIT_TEST(SplitJsonPath) {
=======
    Y_UNIT_TEST(ParseJsonPathAsSubcolumn) {
>>>>>>> 0d3ebf1e8ee ([YDBBUGS-1414] Handle JsonPaths that do not match with subcolumns. (#64531))
        TString path = R"($.a."b".'c'.'d"'."'"."\"".""."."[0,2].b[0].c[3][4].d[2 to 5].e[last])";
        TVector<TString> expectedItems = {"a", "b", "c", "d\"", "'", "\"", "", ".", "[0,2]", "b", "[0]", "c", "[3]", "[4]", "d", "[2 to 5]", "e", "[last]"};
        using enum NYql::NJsonPath::EJsonPathItemType;
        TVector<NYql::NJsonPath::EJsonPathItemType> expectedTypes = {MemberAccess, MemberAccess, MemberAccess, MemberAccess, MemberAccess, MemberAccess, MemberAccess, MemberAccess, ArrayAccess,
            MemberAccess, ArrayAccess, MemberAccess, ArrayAccess, ArrayAccess, MemberAccess, ArrayAccess, MemberAccess, ArrayAccess};
        TVector<NKikimr::NArrow::NAccessor::NSubColumns::TJsonPathBuf::size_type> expectedStartPositions = {1, 3, 7, 11, 16, 20, 25, 28, 32, 37, 39, 42, 44, 47, 50, 52, 60, 62};

<<<<<<< HEAD
        auto result = NKikimr::NArrow::NAccessor::NSubColumns::SplitJsonPath(path, NSubColumns::TJsonPathSplitSettings{.FillTypes = true, .FillStartPositions = true});
=======
        auto result = NKikimr::NArrow::NAccessor::NSubColumns::ParseJsonPathAsSubcolumn(path);
>>>>>>> 0d3ebf1e8ee ([YDBBUGS-1414] Handle JsonPaths that do not match with subcolumns. (#64531))
        UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
        const auto [pathItems, pathTypes, startPositions] = result.DetachResult();

        UNIT_ASSERT_VALUES_EQUAL(expectedItems, pathItems);
        UNIT_ASSERT_EQUAL(expectedTypes, pathTypes);
        UNIT_ASSERT_VALUES_EQUAL(expectedStartPositions, startPositions);
    }

    Y_UNIT_TEST(JsonPathTrie) {
        TVector<TString> testPaths = {"$.a.b", "$.b", "$.c.d"};
        TVector<std::shared_ptr<IChunkedArray>> testAccessors;
        TVector<ui64> testCookies;
        NKikimr::NArrow::NAccessor::NSubColumns::TJsonPathAccessorTrie jsonPathAccessorTrie;

        {
            ui64 testCookie = 0;
            for (const auto& path : testPaths) {
                testAccessors.emplace_back(TTrivialArray::BuildEmpty(std::make_shared<arrow::BinaryType>()));
                testCookies.emplace_back(testCookie++);
                UNIT_ASSERT(jsonPathAccessorTrie.Insert(path, testAccessors.back(), NSubColumns::EValueType::BinaryJson, testCookies.back()).IsSuccess());
            }
        }

        {
            for (decltype(testPaths)::size_type i = 0; i < testPaths.size(); ++i) {
                auto jsonPathAccessorResult = jsonPathAccessorTrie.GetAccessor(testPaths[i]);
                UNIT_ASSERT_C(jsonPathAccessorResult.IsSuccess(), testPaths[i] + " error: " + jsonPathAccessorResult.GetErrorMessage());
                auto jsonPathAccessor = jsonPathAccessorResult.DetachResult();
                UNIT_ASSERT(jsonPathAccessor->IsValid());
                UNIT_ASSERT_VALUES_EQUAL(testAccessors[i].get(), jsonPathAccessor->GetChunkedArrayAccessor().get());
                UNIT_ASSERT_VALUES_EQUAL(testCookies[i], jsonPathAccessor->GetCookie());
                UNIT_ASSERT_VALUES_EQUAL(TString{}, jsonPathAccessor->GetRemainingPath());
            }
        }

        {
            TVector<TString> testShortPaths = {"$.a", "$.\"\"", "$.c"};
            for (const auto& path : testShortPaths) {
                auto jsonPathAccessorResult = jsonPathAccessorTrie.GetAccessor(path);
                UNIT_ASSERT_C(jsonPathAccessorResult.IsSuccess(), path + " error: " + jsonPathAccessorResult.GetErrorMessage());
                auto jsonPathAccessor = jsonPathAccessorResult.DetachResult();
                UNIT_ASSERT(!jsonPathAccessor->IsValid());
                UNIT_ASSERT_VALUES_EQUAL(nullptr, jsonPathAccessor->GetChunkedArrayAccessor().get());
                UNIT_ASSERT_VALUES_EQUAL(std::optional<ui64>{}, jsonPathAccessor->GetCookie());
                UNIT_ASSERT_VALUES_EQUAL(TString{}, jsonPathAccessor->GetRemainingPath());
            }
        }

        {
            TVector<TString> testLongPaths = {"$.a.b.e", "$.b.\"\".g[3].h", "$.c.d[54]"};
            TVector<TString> testLongRemainingPaths = {"strict $.e", "strict $.\"\".g[3].h", "strict $[54]"};
            for (decltype(testPaths)::size_type i = 0; i < testPaths.size(); ++i) {
                auto jsonPathAccessorResult = jsonPathAccessorTrie.GetAccessor(testLongPaths[i]);
                UNIT_ASSERT_C(jsonPathAccessorResult.IsSuccess(), testPaths[i] + " error: " + jsonPathAccessorResult.GetErrorMessage());
                auto jsonPathAccessor = jsonPathAccessorResult.DetachResult();
                UNIT_ASSERT(jsonPathAccessor->IsValid());
                UNIT_ASSERT_VALUES_EQUAL(testAccessors[i].get(), jsonPathAccessor->GetChunkedArrayAccessor().get());
                UNIT_ASSERT_VALUES_EQUAL(testCookies[i], jsonPathAccessor->GetCookie());
                UNIT_ASSERT_VALUES_EQUAL(testLongRemainingPaths[i], jsonPathAccessor->GetRemainingPath());
            }
        }

        {
            TVector<TString> testInvalidPaths = {"$.a.b.[2]", "$.b.", "$.c[]"};
            for (decltype(testPaths)::size_type i = 0; i < testPaths.size(); ++i) {
                auto jsonPathAccessorResult = jsonPathAccessorTrie.GetAccessor(testInvalidPaths[i]);
                UNIT_ASSERT(jsonPathAccessorResult.IsFail());
            }
        }
    }

    std::shared_ptr<TTrivialArray> CreateTrivialArrayAccessor(TStringBuf data) {
        auto binaryJsonResult = NBinaryJson::SerializeToBinaryJson(data);
        UNIT_ASSERT(std::holds_alternative<NBinaryJson::TBinaryJson>(binaryJsonResult));

        auto binaryJson = std::get<NBinaryJson::TBinaryJson>(binaryJsonResult);
        return std::make_shared<TTrivialArray>(NKikimr::NArrow::NAccessor::TTrivialArray::BuildArrayFromScalar(
            std::make_shared<arrow::BinaryScalar>(std::make_shared<arrow::Buffer>((const ui8*)binaryJson.data(), binaryJson.size()), arrow::binary())));
    }

<<<<<<< HEAD
    void CheckValueByPath(const NKikimr::NArrow::NAccessor::NSubColumns::TJsonPathAccessorTrie& jsonPathAccessorTrie, TStringBuf path, std::optional<TStringBuf> expected) {
        auto jsonPathAccessorResult = jsonPathAccessorTrie.GetAccessor(path);
        UNIT_ASSERT_C(jsonPathAccessorResult.IsSuccess(), TString(path) + " error: " + jsonPathAccessorResult.GetErrorMessage());
        auto jsonPathAccessor = jsonPathAccessorResult.DetachResult();
        UNIT_ASSERT(jsonPathAccessor->IsValid());
=======


    Y_UNIT_TEST(JsonPathResolutionMatchesExactPath) {
        auto stats = BuildStats({ { R"("a"."b")", NSubColumns::EValueType::String } });

        UNIT_ASSERT_VALUES_EQUAL(ResolvePathVerified(stats, "$.a.b"), (TResolvedPath{0, NSubColumns::EValueType::String, ""}));
    }

    Y_UNIT_TEST(JsonPathResolutionReturnsNoMatch) {
        auto stats = BuildStats({ { R"("a")", NSubColumns::EValueType::BinaryJson } });

        CheckPathHasNoMatch(stats, "$.b");
    }

    Y_UNIT_TEST(JsonPathResolutionMatchesQuotedMember) {
        auto stats = BuildStats({ { R"("a.b")", NSubColumns::EValueType::String } });

        UNIT_ASSERT_VALUES_EQUAL(ResolvePathVerified(stats, "$.\"a.b\".c"), (TResolvedPath{0, NSubColumns::EValueType::String, "strict $.c"}));
    }

    Y_UNIT_TEST(JsonPathResolutionRetainsArraySuffix) {
        auto stats = BuildStats({ { R"("a")", NSubColumns::EValueType::BinaryJson } });

        UNIT_ASSERT_VALUES_EQUAL(ResolvePathVerified(stats, "$.a[0].b"), (TResolvedPath{0, NSubColumns::EValueType::BinaryJson, "strict $[0].b"}));
    }

    Y_UNIT_TEST(JsonPathResolutionMatchesAncestorBeforeUnstoredDescendant) {
        auto stats = BuildStats({ { R"("d")", NSubColumns::EValueType::BinaryJson }, { R"("d"."e"."f")", NSubColumns::EValueType::BinaryJson } });

        // A descendant stored path does not prevent selecting the longest stored ancestor.
        UNIT_ASSERT_VALUES_EQUAL(ResolvePathVerified(stats, "$.d.e"), (TResolvedPath{0, NSubColumns::EValueType::BinaryJson, "strict $.e"}));
    }

    Y_UNIT_TEST(JsonPathResolutionRejectsInvalidPaths) {
        auto stats = NSubColumns::TDictStats::BuildEmpty();

        for (const auto& path : { "$.a.b.[2]", "$.b.", "$.c[]" }) {
            UNIT_ASSERT(stats.ResolvePath(path).IsFail());
        }
    }

    void CheckMostSpecificStoredPath(const std::initializer_list<std::pair<TStringBuf, TStringBuf>>& columns, const TStringBuf otherName,
        const TStringBuf otherValue, const TStringBuf path, const TStringBuf expected) {
        auto array = BuildArrayWithStoredPaths(columns, otherName, otherValue);
        auto accessorResult = array->GetPathAccessor(NSubColumns::ParseJsonPathAsSubcolumn(path).DetachResult(), 1);
        UNIT_ASSERT_C(accessorResult.IsSuccess(), accessorResult.GetErrorMessage());
        accessorResult.DetachResult()->VisitValues([expected](const std::optional<TStringBuf>& value) {
            UNIT_ASSERT_VALUES_EQUAL(value, expected);
        });
    }

    void CheckValueByPath(const std::shared_ptr<IChunkedArray>& accessor, TStringBuf path, std::optional<TStringBuf> expected) {
        static const auto stats = BuildStats({ { R"("a")", NSubColumns::EValueType::BinaryJson } });
        auto pathInfo = ResolvePathVerified(stats, path);
        NSubColumns::TJsonPathAccessor jsonPathAccessor(accessor, std::move(pathInfo.RemainingPath), pathInfo.ValueType);
>>>>>>> 0d3ebf1e8ee ([YDBBUGS-1414] Handle JsonPaths that do not match with subcolumns. (#64531))

        int callsCount = 0;
        jsonPathAccessor->VisitValues([&](const std::optional<TStringBuf>& value) {
            UNIT_ASSERT_VALUES_EQUAL_C(expected, value, TString(path));
            callsCount++;
            UNIT_ASSERT_VALUES_EQUAL(1, callsCount);
        });
    }

    Y_UNIT_TEST(JsonPathAccessorObject) {
        auto accessor = CreateTrivialArrayAccessor(
            R"({"root_integer": 1, "root_string": "a", "root_true": true, "root_false": false, "root_null": null, "root_object": {"a": "b"}, "root_array": ["a", 1, true, false, null, {}, [], [1, 2]]})");

        NKikimr::NArrow::NAccessor::NSubColumns::TJsonPathAccessorTrie jsonPathAccessorTrie;
        UNIT_ASSERT(jsonPathAccessorTrie.Insert("$.a", accessor, NSubColumns::EValueType::BinaryJson).IsSuccess());

        // Non-existing paths and root path must return std::nullopt and called only once for our binary JSON
        // Object, array, null must return std::nullopt
        {
            for (const auto& path : {"$.a", "$.a[0]", "$.a.h", "$.a.e.p", "$.a.f.z", "$.a.root_object", "$.a.root_array", "$.a.root_null", "$.a.root_array[4]", "$.a.root_array[5]",
                     "$.a.root_array[6]", "$.a.root_array[7]", "$.a.root_array[7][4]", "$.a.root_array[10]"}) {
                CheckValueByPath(jsonPathAccessorTrie, path, std::nullopt);
            }
        }

        // Root scalars
        {
            CheckValueByPath(jsonPathAccessorTrie, "$.a.root_string", "a");
            CheckValueByPath(jsonPathAccessorTrie, "$.a.root_integer", "1");
            CheckValueByPath(jsonPathAccessorTrie, "$.a.root_true", "true");
            CheckValueByPath(jsonPathAccessorTrie, "$.a.root_false", "false");
        }

        // Non-root scalars
        {
            CheckValueByPath(jsonPathAccessorTrie, "$.a.root_object.a", "b");
            CheckValueByPath(jsonPathAccessorTrie, "$.a.root_array[0]", "a");
            CheckValueByPath(jsonPathAccessorTrie, "$.a.root_array[1]", "1");
            CheckValueByPath(jsonPathAccessorTrie, "$.a.root_array[2]", "true");
            CheckValueByPath(jsonPathAccessorTrie, "$.a.root_array[3]", "false");
            CheckValueByPath(jsonPathAccessorTrie, "$.a.root_array[7][0]", "1");
            CheckValueByPath(jsonPathAccessorTrie, "$.a.root_array[7][1]", "2");
        }

        // Different quotes
        {
            for (const auto& path : {"$.a.root_integer", "$.a.\"root_integer\"", "$.a.'root_integer'", "$.\"a\".root_integer", "$.\"a\".\"root_integer\"", "$.\"a\".'root_integer'",
                     "$.'a'.root_integer", "$.'a'.\"root_integer\"", "$.'a'.'root_integer'"}) {
                CheckValueByPath(jsonPathAccessorTrie, path, "1");
            }
        }
    }

    Y_UNIT_TEST(JsonPathAccessorTopLevelNull) {
        auto accessor = CreateTrivialArrayAccessor("null");

        NKikimr::NArrow::NAccessor::NSubColumns::TJsonPathAccessorTrie jsonPathAccessorTrie;
        UNIT_ASSERT(jsonPathAccessorTrie.Insert("$.a", accessor, NSubColumns::EValueType::BinaryJson).IsSuccess());

        CheckValueByPath(jsonPathAccessorTrie, "$.a", std::nullopt);
        CheckValueByPath(jsonPathAccessorTrie, "$.a.b", std::nullopt);
        CheckValueByPath(jsonPathAccessorTrie, "$.a.b.c", std::nullopt);
    }

    Y_UNIT_TEST(JsonPathAccessorArray) {
        auto accessor = CreateTrivialArrayAccessor(R"(["a", 1, true, false, null, {"a": "b"}, {}, [1,2], []])");

        NKikimr::NArrow::NAccessor::NSubColumns::TJsonPathAccessorTrie jsonPathAccessorTrie;
        UNIT_ASSERT(jsonPathAccessorTrie.Insert("$.a", accessor, NSubColumns::EValueType::BinaryJson).IsSuccess());

        // Non-existing paths and root path must return std::nullopt and called only once for our binary JSON
        // Object, array, null must return std::nullopt
        {
            for (const auto& path : {"$.a", "$.a[100]", "$.a.h", "$.a.e.p", "$.a[4]", "$.a[5]", "$.a[6]", "$.a[7]", "$.a[7][10]", "$.a[8]", "$.a[8][0]"}) {
                CheckValueByPath(jsonPathAccessorTrie, path, std::nullopt);
            }
        }

        // Root scalars
        {
            CheckValueByPath(jsonPathAccessorTrie, "$.a[0]", "a");
            CheckValueByPath(jsonPathAccessorTrie, "$.a[1]", "1");
            CheckValueByPath(jsonPathAccessorTrie, "$.a[2]", "true");
            CheckValueByPath(jsonPathAccessorTrie, "$.a[3]", "false");
        }

        // Non-root scalars
        {
            CheckValueByPath(jsonPathAccessorTrie, "$.a[5].a", "b");
            CheckValueByPath(jsonPathAccessorTrie, "$.a[7][0]", "1");
            CheckValueByPath(jsonPathAccessorTrie, "$.a[7][1]", "2");
        }

        // Different quotes
        {
            for (const auto& path : {"$.a[1]", "$.\"a\"[1]", "$.'a'[1]"}) {
                CheckValueByPath(jsonPathAccessorTrie, path, "1");
            }
        }
    }

    Y_UNIT_TEST(JsonPathAccessorScalar) {
        TVector<TString> scalarJsons = {"\"a\"", "1", "true", "false", "null"};
        TVector<std::optional<TString>> expectedValues = {"a", "1", "true", "false", std::nullopt};

        for (TVector<TString>::size_type i = 0; i < scalarJsons.size(); ++i) {
            const auto& scalarJson = scalarJsons[i];
            const auto& expectedValue = expectedValues[i];
            auto accessor = CreateTrivialArrayAccessor(scalarJson);

            NKikimr::NArrow::NAccessor::NSubColumns::TJsonPathAccessorTrie jsonPathAccessorTrie;
            UNIT_ASSERT(jsonPathAccessorTrie.Insert("$.a", accessor, NSubColumns::EValueType::BinaryJson).IsSuccess());

            // Non-existing paths must return std::nullopt and called only once for our binary JSON
            {
                for (const auto& path : {"$.a.h", "$.a.e[3]", "$.a[4]"}) {
                    CheckValueByPath(jsonPathAccessorTrie, path, std::nullopt);
                }
            }

            // Existing path should return expected value
            {
                CheckValueByPath(jsonPathAccessorTrie, "$.a", expectedValue);
            }
        }
    }

    Y_UNIT_TEST(JsonPathAccessorDifferentWithIntersects) {
        auto accessorTopObject = CreateTrivialArrayAccessor(R"({"data": 1})");
        auto accessorTopScalar1 = CreateTrivialArrayAccessor("1");
        auto accessorTopScalar2 = CreateTrivialArrayAccessor("2");
        auto accessorTopScalar3 = CreateTrivialArrayAccessor("3");
        auto accessorTopArray = CreateTrivialArrayAccessor("[3,4]");

        NKikimr::NArrow::NAccessor::NSubColumns::TJsonPathAccessorTrie jsonPathAccessorTrie;
        UNIT_ASSERT(jsonPathAccessorTrie.Insert("$.a", accessorTopObject, NSubColumns::EValueType::BinaryJson).IsSuccess());
        UNIT_ASSERT(jsonPathAccessorTrie.Insert("$.a.b", accessorTopScalar2, NSubColumns::EValueType::BinaryJson).IsSuccess());
        UNIT_ASSERT(jsonPathAccessorTrie.Insert("$.b", accessorTopArray, NSubColumns::EValueType::BinaryJson).IsSuccess());
        UNIT_ASSERT(jsonPathAccessorTrie.Insert("$.d.e.f", accessorTopScalar1, NSubColumns::EValueType::BinaryJson).IsSuccess());
        UNIT_ASSERT(jsonPathAccessorTrie.Insert("$.d.e.g", accessorTopScalar2, NSubColumns::EValueType::BinaryJson).IsSuccess());
        UNIT_ASSERT(jsonPathAccessorTrie.Insert("$.d.e.h", accessorTopScalar3, NSubColumns::EValueType::BinaryJson).IsSuccess());
        UNIT_ASSERT(jsonPathAccessorTrie.Insert("$.d.i.j", accessorTopScalar1, NSubColumns::EValueType::BinaryJson).IsSuccess());
        UNIT_ASSERT(jsonPathAccessorTrie.Insert("$.d.i", accessorTopScalar2, NSubColumns::EValueType::BinaryJson).IsSuccess());
        UNIT_ASSERT(jsonPathAccessorTrie.Insert("$.d", accessorTopArray, NSubColumns::EValueType::BinaryJson).IsSuccess());
        UNIT_ASSERT(jsonPathAccessorTrie.Insert("$.k", accessorTopScalar1, NSubColumns::EValueType::BinaryJson).IsSuccess());
        UNIT_ASSERT(jsonPathAccessorTrie.Insert("$.k.l", accessorTopObject, NSubColumns::EValueType::BinaryJson).IsSuccess());
        UNIT_ASSERT(jsonPathAccessorTrie.Insert("$.k.m", accessorTopArray, NSubColumns::EValueType::BinaryJson).IsSuccess());

        CheckValueByPath(jsonPathAccessorTrie, "$.a", std::nullopt);
        CheckValueByPath(jsonPathAccessorTrie, "$.a.data", "1");
        CheckValueByPath(jsonPathAccessorTrie, "$.a.b", "2");
        CheckValueByPath(jsonPathAccessorTrie, "$.b", std::nullopt);
        CheckValueByPath(jsonPathAccessorTrie, "$.b[0]", "3");
        CheckValueByPath(jsonPathAccessorTrie, "$.b[1]", "4");
        CheckValueByPath(jsonPathAccessorTrie, "$.d.e.f", "1");
        CheckValueByPath(jsonPathAccessorTrie, "$.d.e.g", "2");
        CheckValueByPath(jsonPathAccessorTrie, "$.d.e.h", "3");
        CheckValueByPath(jsonPathAccessorTrie, "$.d.i.j", "1");
        CheckValueByPath(jsonPathAccessorTrie, "$.d.i", "2");
        CheckValueByPath(jsonPathAccessorTrie, "$.d", std::nullopt);
        CheckValueByPath(jsonPathAccessorTrie, "$.d[0]", "3");
        CheckValueByPath(jsonPathAccessorTrie, "$.d[1]", "4");
        CheckValueByPath(jsonPathAccessorTrie, "$.k", "1");
        CheckValueByPath(jsonPathAccessorTrie, "$.k.l", std::nullopt);
        CheckValueByPath(jsonPathAccessorTrie, "$.k.l.data", "1");
        CheckValueByPath(jsonPathAccessorTrie, "$.k.m", std::nullopt);
        CheckValueByPath(jsonPathAccessorTrie, "$.k.m[0]", "3");
        CheckValueByPath(jsonPathAccessorTrie, "$.k.m[1]", "4");
    }

    Y_UNIT_TEST(SubColumnNameFromDifferentPaths) {
        UNIT_ASSERT_VALUES_EQUAL(R"("a")", NSubColumns::ToSubcolumnName("a"));
        UNIT_ASSERT_VALUES_EQUAL(R"("a")", NSubColumns::ToSubcolumnName("$.a"));
        UNIT_ASSERT_VALUES_EQUAL(R"("a")", NSubColumns::ToSubcolumnName("strict $.a"));
        UNIT_ASSERT_VALUES_EQUAL(R"("a")", NSubColumns::ToSubcolumnName("lax $.a"));
        UNIT_ASSERT_VALUES_EQUAL(R"("a"."b")", NSubColumns::ToSubcolumnName("$.a.b"));
        UNIT_ASSERT_VALUES_EQUAL(R"("a"."b ! ?")", NSubColumns::ToSubcolumnName("$.a.\"b ! \?\""));
        UNIT_ASSERT_VALUES_EQUAL(R"("a"."b ! ?")", NSubColumns::ToSubcolumnName("$.a.\"b ! \\?\""));
        UNIT_ASSERT_VALUES_EQUAL(R"("a"."b ! ?")", NSubColumns::ToSubcolumnName("$.a.\"b ! \\\?\""));

        for (const auto& str : {"a", "'", "\"", "\?", "\\", "\a", "\b", "\f", "\n", "\r", "\t", "\v", R"(??()", "\\\"", "\\\\\"", "\\\\\\\""}) {
            NKikimr::NArrow::NAccessor::TJsonRestorer restorer;
            NJson::TJsonValue expected;

<<<<<<< HEAD
            restorer.SetValueByPath(NSubColumns::ToSubcolumnName(NSubColumns::QuoteJsonItem(str)), 1);
=======
            const auto path = NSubColumns::ToSubcolumnName(NSubColumns::QuoteJsonItem(str));
            auto parsedResult = NSubColumns::ParseJsonPathAsSubcolumn(NSubColumns::ToJsonPath(path));
            UNIT_ASSERT_C(parsedResult.IsSuccess(), parsedResult.GetErrorMessage());
            restorer.SetValueByPath(parsedResult.DetachResult().Items, 1);
>>>>>>> 0d3ebf1e8ee ([YDBBUGS-1414] Handle JsonPaths that do not match with subcolumns. (#64531))
            expected[str] = 1;
            UNIT_ASSERT_VALUES_EQUAL(expected, restorer.GetResult());
        }
    }
<<<<<<< HEAD
=======

    Y_UNIT_TEST(PartialJsonPathAccessorResolvesToAddedColumn) {
        auto header = NSubColumns::TSubColumnsHeader(
            BuildStats({ { R"("a")", NSubColumns::EValueType::BinaryJson }, { R"("a"."b")", NSubColumns::EValueType::BinaryJson } }),
            NSubColumns::TDictStats::BuildEmpty(), NKikimrArrowAccessorProto::TSubColumnsAccessor(), 0);
        TSubColumnsPartialArray partial(std::move(header), 1, arrow::binary(), NSubColumns::TSettings());
        partial.AddColumn(partial.GetHeader().GetColumnStats().GetExactKeyIndexVerified(R"("a")"), CreateTrivialArrayAccessor(R"({"b":{"c":"value"}})"));

        auto parsedPath = NSubColumns::ParseJsonPathAsSubcolumn("$.a.b.c");
        UNIT_ASSERT_C(parsedPath.IsSuccess(), parsedPath.GetErrorMessage());
        auto accessorResult = partial.GetPathAccessor(parsedPath.GetResult(), 1);
        UNIT_ASSERT_C(accessorResult.IsSuccess(), accessorResult.GetErrorMessage());
        accessorResult.DetachResult()->VisitValues([](const std::optional<TStringBuf>& value) {
            UNIT_ASSERT_VALUES_EQUAL(value, "value");
        });
    }

    Y_UNIT_TEST(PartialArrayNeedsFetchForMoreSpecificOthersPath) {
        auto header = NSubColumns::TSubColumnsHeader(
            BuildStats({ { R"("a")", NSubColumns::EValueType::BinaryJson }, { R"("a"."b"."c")", NSubColumns::EValueType::BinaryJson } }),
            BuildStats({ { R"("a"."b")", NSubColumns::EValueType::BinaryJson } }), NKikimrArrowAccessorProto::TSubColumnsAccessor(), 0);
        TSubColumnsPartialArray partial(std::move(header), 1, arrow::binary(), NSubColumns::TSettings());
        partial.AddColumn(partial.GetHeader().GetColumnStats().GetExactKeyIndexVerified(R"("a")"), CreateTrivialArrayAccessor(R"({"b":"columns"})"));

        UNIT_ASSERT(!partial.HasSubColumnData(R"("a"."b")"));
    }

    Y_UNIT_TEST(JsonPathAccessorReturnsNullForMissingPath) {
        auto array = BuildArrayWithStoredPaths({ { R"("a")", R"("columns")" } }, R"("b")", R"("others")");
        auto accessorResult = array->GetPathAccessor(NSubColumns::ParseJsonPathAsSubcolumn("$.missing").DetachResult(), 1);
        UNIT_ASSERT_C(accessorResult.IsSuccess(), accessorResult.GetErrorMessage());
        accessorResult.DetachResult()->VisitValues([](const std::optional<TStringBuf>& value) {
            UNIT_ASSERT(!value);
        });

        auto header = NSubColumns::TSubColumnsHeader(
            BuildStats({ { R"("a")", NSubColumns::EValueType::BinaryJson } }), NSubColumns::TDictStats::BuildEmpty(),
            NKikimrArrowAccessorProto::TSubColumnsAccessor(), 0);
        TSubColumnsPartialArray partial(std::move(header), 1, arrow::binary(), NSubColumns::TSettings());
        auto parsedPath = NSubColumns::ParseJsonPathAsSubcolumn("$.missing");
        UNIT_ASSERT_C(parsedPath.IsSuccess(), parsedPath.GetErrorMessage());
        accessorResult = partial.GetPathAccessor(parsedPath.GetResult(), 1);
        UNIT_ASSERT_C(accessorResult.IsSuccess(), accessorResult.GetErrorMessage());
        accessorResult.DetachResult()->VisitValues([](const std::optional<TStringBuf>& value) {
            UNIT_ASSERT(!value);
        });
    }

    Y_UNIT_TEST(JsonPathAccessorPreferBestMatchOthers) {
        // Others have an exact match while separated only a prefix
        CheckMostSpecificStoredPath({ { R"("a")", R"({"b":"columns"})" }, { R"("a"."b"."c")", R"("descendant")" } }, R"("a"."b")",
            R"("others")", "$.a.b", "others");
    }

    // Others have an exact match while separated only a prefix
    Y_UNIT_TEST(JsonPathAccessorPreferBestMatchSeparated) {
        CheckMostSpecificStoredPath({ { R"("a"."b")", R"("columns")" } }, R"("a")", R"({"c":"others"})", "$.a.b", "columns");
    }

>>>>>>> 0d3ebf1e8ee ([YDBBUGS-1414] Handle JsonPaths that do not match with subcolumns. (#64531))
};

Y_UNIT_TEST_SUITE(SubColumnsDictStats) {
    using namespace NKikimr;
    using namespace NKikimr::NArrow;
    using namespace NKikimr::NArrow::NAccessor;
    using namespace NKikimr::NArrow::NAccessor::NSubColumns;

    struct TStatsRow {
        TString Name;
        ui32 Records;
        ui32 Size;
        IChunkedArray::EType Accessor;
        EValueType ValueType;
    };

    void AssertStatsMatch(const TDictStats& stats, const std::vector<TStatsRow>& expected) {
        UNIT_ASSERT_VALUES_EQUAL(stats.GetColumnsCount(), expected.size());
        for (ui32 i = 0; i < expected.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(stats.GetColumnNameString(i), expected[i].Name);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetColumnRecordsCount(i), expected[i].Records);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetColumnSize(i), expected[i].Size);
            UNIT_ASSERT_VALUES_EQUAL((ui32)stats.GetAccessorType(i), (ui32)expected[i].Accessor);
            UNIT_ASSERT_VALUES_EQUAL((ui32)stats.GetValueType(i), (ui32)expected[i].ValueType);
        }
    }

    Y_UNIT_TEST(ValueTypeCodesArePersistent) {
        UNIT_ASSERT_VALUES_EQUAL((ui32)EValueType::BinaryJson, 0u);
        UNIT_ASSERT_VALUES_EQUAL((ui32)EValueType::Double, 1u);
        UNIT_ASSERT_VALUES_EQUAL((ui32)EValueType::Bool, 2u);
        UNIT_ASSERT_VALUES_EQUAL((ui32)EValueType::String, 3u);
    }

    // The current format (5-column, with value_type) round-trips through serialization, preserving every field.
    Y_UNIT_TEST(NewFormatRoundTrip) {
        const std::vector<TStatsRow> rows = {
            { "a", 3, 30, IChunkedArray::EType::Array, EValueType::String },
            { "b", 5, 40, IChunkedArray::EType::Dictionary, EValueType::BinaryJson },
            { "c", 2, 16, IChunkedArray::EType::SparsedArray, EValueType::Double },
            { "d", 1, 8, IChunkedArray::EType::Array, EValueType::Bool },
        };
        auto builder = TDictStats::MakeBuilder();
        for (const auto& r : rows) {
            builder.Add(r.Name, r.Records, r.Size, r.Accessor, r.ValueType);
        }
        auto stats = builder.Finish();
        auto restored = TDictStats::DeserializeFromBlob(stats.SerializeAsString(nullptr));
        AssertStatsMatch(restored, rows);
    }

    Y_UNIT_TEST(LegacyFourColumnFormatDeserializes) {
        const std::vector<TStatsRow> rows = {
            { "a", 3, 30, IChunkedArray::EType::Array, EValueType::BinaryJson },
            { "b", 5, 40, IChunkedArray::EType::Dictionary, EValueType::BinaryJson },
            { "c", 2, 16, IChunkedArray::EType::SparsedArray, EValueType::BinaryJson },
        };
        auto legacySchema = std::make_shared<arrow::Schema>(arrow::FieldVector{
            std::make_shared<arrow::Field>("name", arrow::binary()), std::make_shared<arrow::Field>("count", arrow::uint32()),
            std::make_shared<arrow::Field>("size", arrow::uint32()), std::make_shared<arrow::Field>("accessor_type", arrow::uint8()) });

        arrow::BinaryBuilder names;
        arrow::UInt32Builder count;
        arrow::UInt32Builder size;
        arrow::UInt8Builder acc;
        for (const auto& r : rows) {
            UNIT_ASSERT(names.Append(r.Name.data(), r.Name.size()).ok());
            UNIT_ASSERT(count.Append(r.Records).ok());
            UNIT_ASSERT(size.Append(r.Size).ok());
            UNIT_ASSERT(acc.Append((ui8)r.Accessor).ok());
        }
        std::shared_ptr<arrow::Array> namesArr, countArr, sizeArr, accArr;
        UNIT_ASSERT(names.Finish(&namesArr).ok());
        UNIT_ASSERT(count.Finish(&countArr).ok());
        UNIT_ASSERT(size.Finish(&sizeArr).ok());
        UNIT_ASSERT(acc.Finish(&accArr).ok());
        auto legacyBatch = arrow::RecordBatch::Make(legacySchema, rows.size(), { namesArr, countArr, sizeArr, accArr });

        auto restored = TDictStats::DeserializeFromBlob(NArrow::SerializeBatchNoCompression(legacyBatch));
        AssertStatsMatch(restored, rows);
    }
}
