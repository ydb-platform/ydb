#include <ydb/core/formats/arrow/accessor/plain/constructor.h>
#include <ydb/core/formats/arrow/accessor/sparsed/constructor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/constructor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/dense_encoding/constructors.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/direct_builder.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/ut_common/ut_helpers.h>
#include <ydb/core/formats/arrow/serializer/abstract.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_binary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/record_batch.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {
namespace {

using TValues = std::vector<std::pair<ui32, TString>>;
using TEncoding = IChunkedArray::EType;
using NTesting::PrintBinaryJsons;

template <class TProto>
TString AddHeader(const TProto& header, const TString& body) {
    const TString proto = header.SerializeAsString();
    TString result(4, '\0');
    for (ui32 i = 0; i < 4; ++i) {
        result[i] = static_cast<char>(proto.size() >> (i * 8));
    }
    result += proto;
    result += body;
    return result;
}

NBinaryJson::TBinaryJson BinaryJson(const TString& json) {
    auto encoded = NBinaryJson::SerializeToBinaryJson(json);
    UNIT_ASSERT(std::holds_alternative<NBinaryJson::TBinaryJson>(encoded));
    return std::get<NBinaryJson::TBinaryJson>(std::move(encoded));
}

struct TReaderFixture {
    struct TTriple {
        ui32 Row;
        ui32 Key;
        TString Json;
    };

    NKikimrArrowAccessorProto::TSubColumnsAccessorData Metadata;
    TSubColumnsAccessorData::TPathNames Names;
    TString Blob;
    const ui32 Rows = 3;

    TReaderFixture() {
        Metadata.SetDictionaryId(7);
    }

    TChunkConstructionData Context(std::shared_ptr<IAdditionalAccessorData> metadata = nullptr) const {
        return TChunkConstructionData(
            Rows, nullptr, arrow::binary(), NSerialization::TSerializerContainer::GetDefaultSerializer(), std::nullopt, std::move(metadata));
    }

    void AddKey(const TString& name, EValueType type, TEncoding encoding, ui32 dense, const TValues& values) {
        TColumnElements column(name);
        for (const auto& [row, json] : values) {
            column.AddData(BinaryJson(json), row);
        }
        std::shared_ptr<IConstructor> serializer;
        if (encoding == TEncoding::Array) {
            column.BuildPlainAccessor(Rows, type);
            if (dense) {
                serializer = std::make_shared<TBinaryDenseConstructor>();
            } else {
                serializer = std::make_shared<NPlain::TConstructor>();
            }
        } else if (encoding == TEncoding::SparsedArray) {
            column.BuildSparsedAccessor(Rows, type);
            serializer = std::make_shared<NSparsed::TConstructor>();
        } else {
            UNIT_ASSERT(encoding == TEncoding::Dictionary);
            column.BuildDictionaryAccessor(Rows, type);
            if (dense) {
                serializer = std::make_shared<TDictionaryDenseConstructor>();
            } else {
                serializer = std::make_shared<NDictionary::TConstructor>();
            }
        }
        const TChunkConstructionData context(Rows, nullptr, column.GetAccessorVerified()->GetDataType(), Context().GetDefaultSerializer());
        const auto body = serializer->SerializeToBlobAndMeta(column.GetAccessorVerified(), context);
        NKikimrArrowAccessorProto::TSubColumnPayloadHeader header;
        header.SetValueType(static_cast<ui32>(type));
        header.SetDenseEncodingVersion(dense);
        header.SetRecordsCount(values.size());
        header.SetRawBytes(column.GetDataSize());
        if (encoding == TEncoding::Array) {
            header.MutablePlain();
        } else if (encoding == TEncoding::SparsedArray) {
            header.MutableSparsed();
        } else {
            const auto dictionary = std::dynamic_pointer_cast<TDictionaryAccessorData>(body.Meta);
            UNIT_ASSERT(dictionary);
            header.MutableDictionary()->SetDictionaryBlobSize(dictionary->DictionaryBlobSize);
            header.MutableDictionary()->SetPositionsBlobSize(dictionary->PositionsBlobSize);
        }
        const auto payload = AddHeader(header, body.Blob);
        auto* key = Metadata.AddKeySubColumns();
        key->SetGlobalPathId(Names.KeyPaths.size() + 1);
        key->SetSize(payload.size());
        Names.KeyPaths.emplace_back(std::make_shared<const TString>(name));
        Blob += payload;
    }

    void AddOthers(const std::vector<TString>& names, const std::vector<TTriple>& triples) {
        arrow::UInt32Builder rows;
        arrow::UInt32Builder keys;
        arrow::BinaryBuilder values;
        NKikimrArrowAccessorProto::TOthersPayloadHeader header;
        header.SetRecordsCount(triples.size());
        for (const auto& name : names) {
            Metadata.AddOtherSubColumns()->SetGlobalPathId(100 + Names.OtherPaths.size());
            Names.OtherPaths.emplace_back(std::make_shared<const TString>(name));
            auto* stats = header.AddPathStats();
            stats->SetRecordsCount(0);
            stats->SetRawBytes(0);
        }
        for (const auto& triple : triples) {
            const auto json = BinaryJson(triple.Json);
            UNIT_ASSERT(rows.Append(triple.Row).ok());
            UNIT_ASSERT(keys.Append(triple.Key).ok());
            UNIT_ASSERT(values.Append(json.data(), json.size()).ok());
            auto* stats = header.MutablePathStats(triple.Key);
            stats->SetRecordsCount(stats->GetRecordsCount() + 1);
            stats->SetRawBytes(stats->GetRawBytes() + json.size());
        }
        const auto serialize = [&](arrow::ArrayBuilder& builder) {
            std::shared_ptr<arrow::Array> array;
            UNIT_ASSERT(builder.Finish(&array).ok());
            const auto schema = arrow::schema({ arrow::field("val", array->type()) });
            return Context().GetDefaultSerializer()->SerializePayload(arrow::RecordBatch::Make(schema, array->length(), { array }));
        };
        const auto indices = serialize(rows);
        const auto keyIndices = serialize(keys);
        const auto data = serialize(values);
        header.SetRecordIndicesSize(indices.size());
        header.SetKeysSize(keyIndices.size());
        header.SetValuesSize(data.size());
        Blob += AddHeader(header, indices + keyIndices + data);
    }

    std::shared_ptr<TSubColumnsAccessorData> ResolvedMetadata() const {
        return std::make_shared<TSubColumnsAccessorData>(Metadata)->WithPathNames(Names);
    }

    std::shared_ptr<TSubColumnsArray> Read(const TSettings& settings = TSettings()) const {
        auto result = TConstructor(settings).DeserializeFromString(Blob, Context(ResolvedMetadata()));
        UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
        auto array = std::dynamic_pointer_cast<TSubColumnsArray>(result.DetachResult());
        UNIT_ASSERT(array);
        return array;
    }
};

}

Y_UNIT_TEST_SUITE(TSubColumnsV2Reader) {
    Y_UNIT_TEST(PayloadChoosesEncodingIndependentlyOfSettings) {
        TReaderFixture fixture;
        fixture.AddKey(R"("z")", EValueType::String, TEncoding::Array, 1, { { 0, R"("a")" }, { 2, R"("")" } });
        fixture.AddKey(R"("b")", EValueType::Bool, TEncoding::SparsedArray, 0, { { 1, "false" } });
        fixture.AddKey(R"("n")", EValueType::Double, TEncoding::Array, 0, { { 0, "1.5" }, { 2, "-2" } });
        fixture.AddKey(R"("j")", EValueType::BinaryJson, TEncoding::Dictionary, 1, { { 0, "null" }, { 1, "[1,2]" }, { 2, "null" } });
        fixture.AddKey(R"("s")", EValueType::String, TEncoding::Dictionary, 0, { { 0, R"("x")" }, { 2, R"("x")" } });
        fixture.AddKey(R"("q")", EValueType::BinaryJson, TEncoding::Array, 0, { { 1, R"({"a":1})" } });
        fixture.AddKey(R"("unused")", EValueType::BinaryJson, TEncoding::Array, 0, {});
        for (const ui32 dense : { 0, 1 }) {
            TSettings settings;
            settings.SetDenseEncodingVersion(dense);
            const auto array = fixture.Read(settings);
            UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(array->GetChunkedArray()),
                R"([[{"j":null,"n":1.5,"s":"x","z":"a"},{"b":false,"j":[1,2],"q":{"a":1}},{"j":null,"n":-2,"s":"x","z":""}]])");
            const auto& stats = array->GetColumnsData().GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetColumnsCount(), 6);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetColumnName(0), R"("b")");
            UNIT_ASSERT_VALUES_EQUAL(stats.GetColumnName(5), R"("z")");
            UNIT_ASSERT(stats.GetAccessorType(0) == TEncoding::SparsedArray);
            UNIT_ASSERT(stats.GetAccessorType(1) == TEncoding::Dictionary);
            UNIT_ASSERT(stats.GetValueType(2) == EValueType::Double);
            const auto legacy = array->SerializeToString(fixture.Context());
            auto restored = TConstructor(settings).DeserializeFromString(legacy, fixture.Context());
            UNIT_ASSERT_C(restored.IsSuccess(), restored.GetErrorMessage());
            UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(restored.DetachResult()->GetChunkedArray()), PrintBinaryJsons(array->GetChunkedArray()));
        }
    }

    Y_UNIT_TEST(OthersRemapAndReorderForReadSliceFilterAndLegacySerialization) {
        TReaderFixture fixture;
        fixture.AddKey(R"("m")", EValueType::Double, TEncoding::Array, 0, { { 0, "7" }, { 1, "8" }, { 2, "9" } });
        fixture.AddOthers(
            { R"("z")", R"("a")", R"("unused")" }, { { 0, 0, "1" }, { 0, 1, "2" }, { 1, 1, "3" }, { 2, 0, "4" }, { 2, 1, "null" } });
        const auto array = fixture.Read();
        const TString expected = R"([[{"a":2,"m":7,"z":1},{"a":3,"m":8},{"a":null,"m":9,"z":4}]])";
        UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(array->GetChunkedArray()), expected);
        const auto& others = array->GetOthersData();
        UNIT_ASSERT_VALUES_EQUAL(others.GetStats().GetColumnsCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(others.GetStats().GetColumnName(0), R"("a")");
        UNIT_ASSERT_VALUES_EQUAL(others.GetStats().GetColumnName(1), R"("z")");
        auto iterator = others.BuildIterator();
        for (const auto& [row, key] : std::vector<std::pair<ui32, ui32>>{ { 0, 0 }, { 0, 1 }, { 1, 0 }, { 2, 0 }, { 2, 1 } }) {
            UNIT_ASSERT(iterator.IsValid());
            UNIT_ASSERT_VALUES_EQUAL(iterator.GetRecordIndex(), row);
            UNIT_ASSERT_VALUES_EQUAL(iterator.GetKeyIndex(), key);
            iterator.Next();
        }
        UNIT_ASSERT(!iterator.IsValid());
        UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(array->ISlice(1, 2)->GetChunkedArray()), R"([[{"a":3,"m":8},{"a":null,"m":9,"z":4}]])");
        auto filter = TColumnFilter::BuildAllowFilter();
        filter.Add(true, 1);
        filter.Add(false, 1);
        filter.Add(true, 1);
        UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(filter.Apply(array)->GetChunkedArray()), R"([[{"a":2,"m":7,"z":1},{"a":null,"m":9,"z":4}]])");
        const auto legacy = array->SerializeToString(fixture.Context());
        auto restored = TConstructor().DeserializeFromString(legacy, fixture.Context());
        UNIT_ASSERT_C(restored.IsSuccess(), restored.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(restored.DetachResult()->GetChunkedArray()), expected);
    }

    Y_UNIT_TEST(EmptyPayloadAndInvalidMetadata) {
        TReaderFixture fixture;
        UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(fixture.Read()->GetChunkedArray()), R"([[null,null,null]])");
        fixture.AddKey(R"("a")", EValueType::String, TEncoding::Array, 0, { { 0, R"("x")" } });
        const auto fails = [&](const TString& blob, const std::shared_ptr<IAdditionalAccessorData>& metadata) {
            UNIT_ASSERT(TConstructor().DeserializeFromString(blob, fixture.Context(metadata)).IsFail());
        };
        fails(fixture.Blob, std::make_shared<TSubColumnsAccessorData>(fixture.Metadata));
        auto metadata = fixture.Metadata;
        metadata.SetFormatVersion(2);
        fails(fixture.Blob, std::make_shared<TSubColumnsAccessorData>(metadata)->WithPathNames(fixture.Names));
        metadata = fixture.Metadata;
        metadata.MutableKeySubColumns(0)->SetSize(fixture.Blob.size() + 1);
        fails(fixture.Blob, std::make_shared<TSubColumnsAccessorData>(metadata)->WithPathNames(fixture.Names));
        fails(fixture.Blob + "x", fixture.ResolvedMetadata());
        metadata.MutableKeySubColumns(0)->SetSize(3);
        fails(fixture.Blob.substr(0, 3), std::make_shared<TSubColumnsAccessorData>(metadata)->WithPathNames(fixture.Names));
    }

    Y_UNIT_TEST(OthersAcceptEmptyTriplesAndSortedPaths) {
        TReaderFixture empty;
        empty.AddOthers({ R"("a")", R"("z")" }, {});
        const auto emptyArray = empty.Read();
        UNIT_ASSERT_VALUES_EQUAL(emptyArray->GetOthersData().GetStats().GetColumnsCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(emptyArray->GetOthersData().GetRecords()->GetRecordsCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(emptyArray->GetChunkedArray()), R"([[null,null,null]])");

        TReaderFixture sorted;
        sorted.AddOthers({ R"("a")", R"("z")" }, { { 0, 0, "1" }, { 0, 1, "2" }, { 2, 1, "3" } });
        const auto array = sorted.Read();
        UNIT_ASSERT_VALUES_EQUAL(array->GetOthersData().GetStats().GetColumnName(0), R"("a")");
        UNIT_ASSERT_VALUES_EQUAL(array->GetOthersData().GetStats().GetColumnName(1), R"("z")");
        UNIT_ASSERT_VALUES_EQUAL(PrintBinaryJsons(array->GetChunkedArray()), R"([[{"a":1,"z":2},null,{"z":3}]])");
    }

    Y_UNIT_TEST(OthersRejectInvalidRowsAndDuplicatePairs) {
        for (const auto& triples : std::vector<std::vector<TReaderFixture::TTriple>>{ { { 3, 0, "1" } }, { { 0, 0, "1" }, { 0, 0, "2" } } }) {
            TReaderFixture fixture;
            fixture.AddOthers({ R"("a")" }, triples);
            UNIT_ASSERT(TConstructor().DeserializeFromString(fixture.Blob, fixture.Context(fixture.ResolvedMetadata())).IsFail());
        }
    }
}

}
