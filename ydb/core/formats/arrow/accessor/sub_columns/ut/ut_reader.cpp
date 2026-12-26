#include <ydb/core/formats/arrow/accessor/dictionary/accessor.h>
#include <ydb/core/formats/arrow/accessor/plain/constructor.h>
#include <ydb/core/formats/arrow/accessor/sparsed/constructor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/constructor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/dense_encoding/constructors.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/direct_builder.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/partial.h>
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

    void AddKey(const TString& name, EValueType type, TEncoding encoding, ui32 dense, const TValues& values, bool omitDictionaryNull = false) {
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
        auto accessor = column.GetAccessorVerified();
        if (omitDictionaryNull) {
            const auto dictionary = std::dynamic_pointer_cast<TDictionaryArray>(accessor);
            UNIT_ASSERT(dictionary);
            const auto& variants = dictionary->GetDictionary();
            UNIT_ASSERT_VALUES_EQUAL(variants->null_count(), 1);
            UNIT_ASSERT(variants->IsNull(variants->length() - 1));
            accessor = std::make_shared<TDictionaryArray>(variants->Slice(0, variants->length() - 1), dictionary->GetPositions());
        }
        const TChunkConstructionData context(Rows, nullptr, accessor->GetDataType(), Context().GetDefaultSerializer());
        const auto body = serializer->SerializeToBlobAndMeta(accessor, context);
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

    std::shared_ptr<TSubColumnsPartialArray> BuildPartial() const {
        auto layout = NV2::TReadLayout::Build(ResolvedMetadata(), Blob.size());
        UNIT_ASSERT_C(layout.IsSuccess(), layout.GetErrorMessage());
        return std::make_shared<TSubColumnsPartialArray>(
            std::make_shared<const NV2::TReadLayout>(layout.DetachResult()), Rows, arrow::binary(), TSettings());
    }

    TString LoadColumnHeader(TSubColumnsPartialArray& partial, const ui32 index) const {
        const auto& range = partial.GetReadLayout().GetColumnReadRange(index);
        const TString payload = Blob.substr(range.Offset, range.Size);
        UNIT_ASSERT(partial.InitColumnHeader(index, payload).IsSuccess());
        const auto& body = partial.GetColumnPayloadHeader(index)->GetBodyRange();
        return payload.substr(body.Offset, body.Size);
    }

    TString LoadOthersHeader(TSubColumnsPartialArray& partial) const {
        const auto& range = *partial.GetReadLayout().GetOthersReadRange();
        const TString payload = Blob.substr(range.Offset, range.Size);
        UNIT_ASSERT(partial.InitOthersHeader(payload).IsSuccess());
        const auto& body = partial.GetOthersPayloadHeader()->GetBodyRange();
        return payload.substr(body.Offset, body.Size);
    }

    std::shared_ptr<TSubColumnsArray> Read(const TSettings& settings = TSettings()) const {
        auto result = TConstructor(settings).DeserializeFromString(Blob, Context(ResolvedMetadata()));
        UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
        auto array = std::dynamic_pointer_cast<TSubColumnsArray>(result.DetachResult());
        UNIT_ASSERT(array);
        return array;
    }
};

void CheckPartialValues(
    const TSubColumnsPartialArray& partial, const TStringBuf path, const std::initializer_list<std::optional<TString>>& expected) {
    auto parsed = ParseJsonPath(path);
    UNIT_ASSERT(parsed.IsSuccess());
    auto accessor = partial.GetPathAccessor(parsed.GetResult(), partial.GetRecordsCount());
    UNIT_ASSERT_C(accessor.IsSuccess(), accessor.GetErrorMessage());
    auto it = expected.begin();
    accessor.GetResult()->VisitValues([&](const std::optional<TStringBuf>& value) {
        UNIT_ASSERT(it != expected.end());
        UNIT_ASSERT_VALUES_EQUAL(value.has_value(), it->has_value());
        if (value) {
            UNIT_ASSERT_VALUES_EQUAL(*value, **it);
        }
        ++it;
    });
    UNIT_ASSERT(it == expected.end());
}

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

    Y_UNIT_TEST(PartialBodiesLoadSelectedCodecsAndOthersIndependently) {
        for (const auto& [encoding, dense] : std::vector<std::pair<TEncoding, ui32>>{ { TEncoding::Array, 0 }, { TEncoding::Array, 1 },
                 { TEncoding::SparsedArray, 0 }, { TEncoding::Dictionary, 0 }, { TEncoding::Dictionary, 1 } }) {
            TReaderFixture fixture;
            fixture.AddKey(R"("selected")", EValueType::String, encoding, dense, { { 0, R"("x")" }, { 2, R"("x")" } });
            fixture.AddKey(R"("pending")", EValueType::Double, TEncoding::Array, 0, { { 1, "4" } });
            fixture.AddOthers({ R"("z")", R"("a")" }, { { 0, 0, "1" }, { 2, 1, "2" } });
            auto partial = fixture.BuildPartial();
            const auto body = fixture.LoadColumnHeader(*partial, 0);
            UNIT_ASSERT(partial->InitColumnBody(0, body, fixture.Context()).IsSuccess());
            UNIT_ASSERT(!partial->NeedFetch(R"("selected")"));
            UNIT_ASSERT(partial->NeedFetch(R"("pending")"));
            UNIT_ASSERT(partial->NeedFetch(R"("z")"));
            CheckPartialValues(*partial, "$.selected", { "x", std::nullopt, "x" });
            const auto othersBody = fixture.LoadOthersHeader(*partial);
            UNIT_ASSERT(partial->InitOthersBody(othersBody, fixture.Context()).IsSuccess());
            UNIT_ASSERT(partial->HasOthers());
            UNIT_ASSERT(!partial->NeedFetch(R"("z")"));
            UNIT_ASSERT(partial->NeedFetch(R"("pending")"));
            CheckPartialValues(*partial, "$.z", { "1", std::nullopt, std::nullopt });
            CheckPartialValues(*partial, "$.a", { std::nullopt, std::nullopt, "2" });
        }
    }

    Y_UNIT_TEST(LateBodiesApplyOriginalFilterAndRemapOthers) {
        TReaderFixture fixture;
        fixture.AddKey(R"("s")", EValueType::String, TEncoding::Dictionary, 1, { { 0, R"("a")" }, { 1, R"("b")" }, { 2, R"("c")" } });
        fixture.AddOthers({ R"("z")", R"("a")" }, { { 0, 1, "7" }, { 1, 0, "8" }, { 2, 0, "9" } });
        const auto source = fixture.BuildPartial();
        auto filter = std::make_shared<TColumnFilter>(TColumnFilter::BuildAllowFilter());
        filter->Add(false, 1);
        filter->Add(true, 2);
        auto partial = std::dynamic_pointer_cast<TSubColumnsPartialArray>(filter->Apply(source));
        UNIT_ASSERT(partial);
        UNIT_ASSERT_VALUES_EQUAL(partial->GetRecordsCount(), 2);
        const auto body = fixture.LoadColumnHeader(*partial, 0);
        const auto othersBody = fixture.LoadOthersHeader(*partial);
        UNIT_ASSERT(partial->InitColumnBody(0, body, fixture.Context()).IsFail());
        UNIT_ASSERT(partial->NeedFetch(R"("s")"));
        UNIT_ASSERT(partial->InitOthersBody(othersBody, fixture.Context()).IsFail());
        UNIT_ASSERT(!partial->HasOthers());
        UNIT_ASSERT(partial->InitColumnBody(0, body, fixture.Context(), filter).IsSuccess());
        UNIT_ASSERT(partial->InitOthersBody(othersBody, fixture.Context(), filter).IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(partial->GetColumnPayloadHeader(0)->GetProto().GetRecordsCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(partial->GetOthersPayloadHeader()->GetProto().GetRecordsCount(), 3);
        UNIT_ASSERT(!partial->NeedFetch(R"("a")"));
        CheckPartialValues(*partial, "$.s", { "b", "c" });
        CheckPartialValues(*partial, "$.z", { "8", "9" });
        CheckPartialValues(*partial, "$.a", { std::nullopt, std::nullopt });
        UNIT_ASSERT(source->NeedFetch(R"("s")"));
        UNIT_ASSERT(!source->HasOthers());
    }

    Y_UNIT_TEST(InvalidBodiesAndContextLeaveStateUnchanged) {
        TReaderFixture fixture;
        fixture.AddKey(R"("s")", EValueType::String, TEncoding::Array, 0, { { 0, R"("a")" }, { 2, R"("b")" } });
        fixture.AddOthers({ R"("z")" }, { { 0, 0, "1" }, { 2, 0, "2" } });
        auto partial = fixture.BuildPartial();
        const auto body = fixture.LoadColumnHeader(*partial, 0);
        const auto othersBody = fixture.LoadOthersHeader(*partial);
        const auto wrongRows = fixture.Context().GetSubset(2);
        UNIT_ASSERT(partial->InitColumnBody(0, body.substr(0, body.size() - 1), fixture.Context()).IsFail());
        UNIT_ASSERT(partial->InitColumnBody(0, body, wrongRows).IsFail());
        UNIT_ASSERT(partial->NeedFetch(R"("s")"));
        UNIT_ASSERT(partial->InitOthersBody(othersBody.substr(0, othersBody.size() - 1), fixture.Context()).IsFail());
        UNIT_ASSERT(partial->InitOthersBody(othersBody, wrongRows).IsFail());
        UNIT_ASSERT(!partial->HasOthers());
        UNIT_ASSERT(partial->NeedFetch(R"("z")"));
        UNIT_ASSERT(partial->InitColumnBody(0, body, fixture.Context()).IsSuccess());
        UNIT_ASSERT(partial->InitColumnBody(0, body, fixture.Context()).IsFail());
        UNIT_ASSERT(!partial->NeedFetch(R"("s")"));
        CheckPartialValues(*partial, "$.s", { "a", std::nullopt, "b" });
        UNIT_ASSERT(partial->InitOthersBody(othersBody, fixture.Context()).IsSuccess());
        UNIT_ASSERT(partial->InitOthersBody(othersBody, fixture.Context()).IsFail());
        UNIT_ASSERT(partial->HasOthers());
        UNIT_ASSERT(!partial->NeedFetch(R"("z")"));
        CheckPartialValues(*partial, "$.z", { "1", std::nullopt, "2" });
    }

    Y_UNIT_TEST(DictionaryOnlyPreservesValuesAndOriginalContext) {
        struct TCase {
            EValueType Type;
            ui32 Dense;
            TString Json;
            TString Value;
        };

        for (const auto& test : { TCase{ EValueType::String, 0, R"("x")", "x" }, TCase{ EValueType::String, 1, R"("x")", "x" },
                 TCase{ EValueType::Double, 0, "1.5", "1.5" } }) {
            for (const ui32 nullMode : { 0, 1, 2 }) {
                TReaderFixture fixture;
                TValues values{ { 0, test.Json }, { 1, test.Json }, { 2, test.Json } };
                if (nullMode) {
                    values.erase(values.begin() + 1);
                }
                fixture.AddKey(R"("selected")", test.Type, TEncoding::Dictionary, test.Dense, values, nullMode == 2);
                fixture.AddKey(R"("other")", EValueType::String, TEncoding::Array, 0, { { 1, R"("y")" } });
                fixture.AddOthers({ R"("z")" }, { { 1, 0, "7" } });
                const auto source = fixture.BuildPartial();
                const auto body = fixture.LoadColumnHeader(*source, 0);
                UNIT_ASSERT(source->InitColumnBody(1, fixture.LoadColumnHeader(*source, 1), fixture.Context()).IsSuccess());
                UNIT_ASSERT(source->InitOthersBody(fixture.LoadOthersHeader(*source), fixture.Context()).IsSuccess());
                const auto* header = source->GetColumnPayloadHeader(0);
                const auto dictionaryBody = body.substr(0, header->GetProto().GetDictionary().GetDictionaryBlobSize());
                auto result = source->BuildDictionaryOnly(0, dictionaryBody, fixture.Context());
                UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
                const auto partial = result.DetachResult();
                UNIT_ASSERT_VALUES_EQUAL(partial->GetRecordsCount(), nullMode ? 2 : 1);
                UNIT_ASSERT(&partial->GetReadLayout() == &source->GetReadLayout());
                UNIT_ASSERT_VALUES_EQUAL(partial->GetColumnPayloadHeader(0)->GetProto().GetRecordsCount(), values.size());
                UNIT_ASSERT(partial->GetColumnPayloadHeader(1));
                UNIT_ASSERT(partial->GetOthersPayloadHeader());
                UNIT_ASSERT(!partial->NeedFetch(R"("selected")"));
                UNIT_ASSERT(partial->NeedFetch(R"("other")"));
                UNIT_ASSERT(partial->NeedFetch(R"("z")"));
                UNIT_ASSERT(!partial->HasOthers());
                if (nullMode) {
                    CheckPartialValues(*partial, "$.selected", { test.Value, std::nullopt });
                    CheckPartialValues(*partial, "$.selected.child", { std::nullopt, std::nullopt });
                } else {
                    CheckPartialValues(*partial, "$.selected", { test.Value });
                    CheckPartialValues(*partial, "$.selected.child", { std::nullopt });
                }
                const auto parsed = ParseJsonPath("$.selected");
                const auto path = partial->GetPathAccessor(parsed.GetResult(), partial->GetRecordsCount());
                UNIT_ASSERT(path.IsSuccess());
                UNIT_ASSERT(path.GetResult()->GetValueType() == test.Type);
                UNIT_ASSERT(path.GetResult()->GetChunkedArrayAccessor()->GetDataType()->Equals(GetArrowTypeForValueType(test.Type)));
                UNIT_ASSERT(partial->BuildDictionaryOnly(0, dictionaryBody, fixture.Context()).IsSuccess());
                UNIT_ASSERT(partial->BuildDictionaryOnly(0, dictionaryBody, fixture.Context().GetSubset(partial->GetRecordsCount())).IsFail());
                UNIT_ASSERT_VALUES_EQUAL(source->GetRecordsCount(), fixture.Rows);
                UNIT_ASSERT(source->NeedFetch(R"("selected")"));
                CheckPartialValues(*source, "$.other", { std::nullopt, "y", std::nullopt });
                CheckPartialValues(*source, "$.z", { std::nullopt, "7", std::nullopt });
            }
        }
    }

    Y_UNIT_TEST(DictionaryOnlyRejectsWrongPrefixContextAndEncoding) {
        for (const ui32 dense : { 0, 1 }) {
            TReaderFixture fixture;
            fixture.AddKey(R"("s")", EValueType::String, TEncoding::Dictionary, dense, { { 0, R"("x")" }, { 2, R"("x")" } });
            fixture.AddKey(R"("plain")", EValueType::String, TEncoding::Array, dense, { { 0, R"("x")" } });
            const auto partial = fixture.BuildPartial();
            UNIT_ASSERT(partial->BuildDictionaryOnly(0, {}, fixture.Context()).IsFail());
            const auto body = fixture.LoadColumnHeader(*partial, 0);
            const auto dictionaryBody = body.substr(0, partial->GetColumnPayloadHeader(0)->GetProto().GetDictionary().GetDictionaryBlobSize());
            UNIT_ASSERT(partial->BuildDictionaryOnly(0, dictionaryBody.substr(0, dictionaryBody.size() - 1), fixture.Context()).IsFail());
            UNIT_ASSERT(partial->BuildDictionaryOnly(0, body, fixture.Context()).IsFail());
            const auto range = partial->GetReadLayout().GetColumnReadRange(0);
            UNIT_ASSERT(partial->BuildDictionaryOnly(0, fixture.Blob.substr(range.Offset, range.Size), fixture.Context()).IsFail());
            UNIT_ASSERT(partial->BuildDictionaryOnly(0, dictionaryBody, fixture.Context().GetSubset(2)).IsFail());
            const auto plainBody = fixture.LoadColumnHeader(*partial, 1);
            UNIT_ASSERT(partial->BuildDictionaryOnly(1, plainBody, fixture.Context()).IsFail());
            UNIT_ASSERT(partial->NeedFetch(R"("s")"));
            UNIT_ASSERT(partial->NeedFetch(R"("plain")"));
            UNIT_ASSERT(partial->BuildDictionaryOnly(0, dictionaryBody, fixture.Context()).IsSuccess());
        }
    }
}

}
