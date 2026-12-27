#include <ydb/core/formats/arrow/accessor/dictionary/accessor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/accessor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/constructor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/direct_builder.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/header.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/read_layout.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/reader.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/ut_common/ut_helpers.h>
#include <ydb/core/formats/arrow/serializer/abstract.h>

#include <ydb/library/conclusion/verify/verify.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_binary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <library/cpp/testing/unittest/registar.h>

#include <array>

namespace NKikimr::NArrow::NAccessor::NSubColumns {
namespace {

using TEncoding = IChunkedArray::EType;
using TValues = std::vector<std::pair<ui32, TString>>;

constexpr ui32 Rows = 5;
const TString ColumnPath = "\"path_stored_only_in_the_global_dictionary\"";

TChunkConstructionData Context(const ui32 rows = Rows) {
    return TChunkConstructionData(rows, nullptr, arrow::binary(), NSerialization::TSerializerContainer::GetDefaultSerializer());
}

NBinaryJson::TBinaryJson BinaryJson(const TString& json) {
    auto encoded = NBinaryJson::SerializeToBinaryJson(json);
    UNIT_ASSERT(std::holds_alternative<NBinaryJson::TBinaryJson>(encoded));
    return std::get<NBinaryJson::TBinaryJson>(std::move(encoded));
}

TDictStats MakeEmptyColumnStats(const EValueType type, const TEncoding encoding) {
    auto builders = NArrow::MakeBuilders(TDictStats::GetStatsSchema());
    UNIT_ASSERT(static_cast<arrow::BinaryBuilder&>(*builders[0]).Append(ColumnPath.data(), ColumnPath.size()).ok());
    UNIT_ASSERT(static_cast<arrow::UInt32Builder&>(*builders[1]).Append(0).ok());
    UNIT_ASSERT(static_cast<arrow::UInt32Builder&>(*builders[2]).Append(0).ok());
    UNIT_ASSERT(static_cast<arrow::UInt8Builder&>(*builders[3]).Append(static_cast<ui8>(encoding)).ok());
    UNIT_ASSERT(static_cast<arrow::UInt8Builder&>(*builders[4]).Append(static_cast<ui8>(type)).ok());
    return TDictStats(arrow::RecordBatch::Make(TDictStats::GetStatsSchema(), 1, NArrow::Finish(std::move(builders))));
}

TColumnsData MakeColumn(const EValueType type, const TEncoding encoding, const TValues& values) {
    TColumnElements column(ColumnPath);
    for (const auto& [row, json] : values) {
        column.AddData(BinaryJson(json), row);
    }
    switch (encoding) {
        case TEncoding::Array:
            column.BuildPlainAccessor(Rows, type);
            break;
        case TEncoding::SparsedArray:
            column.BuildSparsedAccessor(Rows, type);
            break;
        case TEncoding::Dictionary:
            column.BuildDictionaryAccessor(Rows, type);
            break;
        default:
            UNIT_FAIL("Unexpected fixture encoding");
    }
    auto stats = [&]() {
        if (values.empty()) {
            return MakeEmptyColumnStats(type, encoding);
        }
        TDictStats::TBuilder builder;
        builder.Add(ColumnPath, values.size(), column.GetDataSize(), encoding, type);
        return builder.Finish();
    }();
    return TColumnsData(stats, std::make_shared<TGeneralContainer>(stats.BuildColumnsSchema(), std::vector{ column.GetAccessorVerified() }));
}

std::shared_ptr<TSubColumnsArray> MakeMixedArray(const TSettings& settings, const TEncoding encoding = TEncoding::Array) {
    auto columns = MakeColumn(EValueType::String, encoding, { { 0, R"("alpha")" }, { 2, R"("")" }, { 4, R"("beta")" } });
    const auto first = BinaryJson(R"("other")");
    const auto second = BinaryJson(R"({"nested":7})");
    TDictStats::TBuilder stats;
    stats.Add(TString(R"("a")"), 1, first.size(), TEncoding::Array, EValueType::BinaryJson);
    stats.Add(TString(R"("z")"), 1, second.size(), TEncoding::Array, EValueType::BinaryJson);
    TOthersData::TBuilderWithStats builder;
    builder.Add(0, 0, std::string_view(first.data(), first.size()));
    builder.Add(3, 1, std::string_view(second.data(), second.size()));
    return std::make_shared<TSubColumnsArray>(
        std::move(columns), builder.Finish(TOthersData::TFinishContext(stats.Finish())), arrow::binary(), Rows, settings);
}

template <class TProto>
void CheckFrame(const TString& payload, const TProto& header, const NV2::TPayloadRange& body) {
    UNIT_ASSERT(payload.size() >= sizeof(ui32));
    UNIT_ASSERT_VALUES_EQUAL(header.GetFormatVersion(), 1);
    ui32 headerSize = 0;
    for (ui32 i = 0; i < sizeof(ui32); ++i) {
        headerSize |= static_cast<ui32>(static_cast<ui8>(payload[i])) << (8 * i);
    }
    UNIT_ASSERT_VALUES_EQUAL(headerSize, header.ByteSizeLong());
    UNIT_ASSERT_VALUES_EQUAL(body.Offset, sizeof(ui32) + headerSize);
    UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(body.Offset) + body.Size, payload.size());
    UNIT_ASSERT(body.Size);
    TProto parsed;
    UNIT_ASSERT(parsed.ParseFromArray(payload.data() + sizeof(ui32), headerSize));
    UNIT_ASSERT_VALUES_EQUAL(parsed.SerializeAsString(), header.SerializeAsString());
}

std::shared_ptr<arrow::Array> ReadIpc(const TString& payload, const NV2::TPayloadRange& range, const std::shared_ptr<arrow::DataType>& type) {
    const auto schema = arrow::schema({ arrow::field("val", type) });
    const auto batch = Context().GetDefaultSerializer()->Deserialize(TString(payload.data() + range.Offset, range.Size), schema);
    UNIT_ASSERT_C(batch.ok(), batch.status().ToString());
    UNIT_ASSERT_VALUES_EQUAL((*batch)->num_columns(), 1);
    UNIT_ASSERT((*batch)->column(0)->type()->Equals(type));
    return (*batch)->column(0);
}

TString CheckColumnRoundtrip(const TColumnsData& columns, const ui32 denseVersion) {
    TSettings settings;
    settings.SetFormatVersion(2);
    settings.SetDenseEncodingVersion(denseVersion);
    const TSubColumnsArray array(TColumnsData(columns), TOthersData::BuildEmpty(), arrow::binary(), Rows, settings);
    auto serialized = array.SerializeToBlobAndMeta(Context(), settings);
    UNIT_ASSERT_C(serialized.IsSuccess(), serialized.GetErrorMessage());
    auto payload = serialized.DetachResult().Blob;
    UNIT_ASSERT_VALUES_EQUAL(payload.find(ColumnPath), TString::npos);
    const auto header = NV2::TSubColumnPayloadHeader::ReadHeader(payload, payload.size(), Rows);
    UNIT_ASSERT_C(header.IsSuccess(), header.GetErrorMessage());
    CheckFrame(payload, header->GetProto(), header->GetBodyRange());
    const auto& stats = columns.GetStats();
    const auto type = stats.GetValueType(0);
    const auto encoding = stats.GetAccessorType(0);
    const auto& proto = header->GetProto();
    UNIT_ASSERT_VALUES_EQUAL(proto.GetValueType(), static_cast<ui32>(type));
    UNIT_ASSERT_VALUES_EQUAL(proto.GetRecordsCount(), stats.GetColumnRecordsCount(0));
    UNIT_ASSERT_VALUES_EQUAL(proto.GetRawBytes(), stats.GetColumnSize(0));
    UNIT_ASSERT_VALUES_EQUAL(proto.HasPlain(), encoding == TEncoding::Array);
    UNIT_ASSERT_VALUES_EQUAL(proto.HasSparsed(), encoding == TEncoding::SparsedArray);
    UNIT_ASSERT_VALUES_EQUAL(proto.HasDictionary(), encoding == TEncoding::Dictionary);
    const ui32 expectedDense =
        encoding != TEncoding::SparsedArray && (type == EValueType::BinaryJson || type == EValueType::String) ? denseVersion : 0;
    UNIT_ASSERT_VALUES_EQUAL(proto.GetDenseEncodingVersion(), expectedDense);
    const auto& body = header->GetBodyRange();
    const TString v1 = array.SerializeToString(Context());
    const auto v1Header = TSubColumnsHeader::ReadHeader(v1, Context());
    UNIT_ASSERT_C(v1Header.IsSuccess(), v1Header.GetErrorMessage());
    UNIT_ASSERT_VALUES_EQUAL(v1Header->GetColumnStats().GetColumnNameString(0), ColumnPath);
    const auto v1Body = v1Header->GetColumnReadRange(0);
    UNIT_ASSERT_VALUES_EQUAL(v1.substr(v1Body.GetOffset(), v1Body.GetSize()), payload.substr(body.Offset, body.Size));
    if (header->GetProto().HasDictionary()) {
        const auto& sizes = v1Header->GetAddressesProto().GetKeyColumns(0).GetAdditionalAccessorData().GetDictionaryAccessorData();
        UNIT_ASSERT_VALUES_EQUAL(sizes.GetDictionaryBlobSize(), proto.GetDictionary().GetDictionaryBlobSize());
        UNIT_ASSERT_VALUES_EQUAL(sizes.GetPositionsBlobSize(), proto.GetDictionary().GetPositionsBlobSize());
    }
    const auto restored = NV2::DeserializeColumnBody(TString(payload.data() + body.Offset, body.Size), *header, Context());
    UNIT_ASSERT_C(restored.IsSuccess(), restored.GetErrorMessage());
    const auto& expected = columns.GetRecords()->GetColumnVerified(0);
    UNIT_ASSERT((*restored)->GetType() == encoding);
    UNIT_ASSERT_VALUES_EQUAL((*restored)->GetRecordsCount(), Rows);
    UNIT_ASSERT_VALUES_EQUAL((*restored)->GetNullsCount(), Rows - stats.GetColumnRecordsCount(0));
    UNIT_ASSERT((*restored)->GetChunkedArray()->Equals(*expected->GetChunkedArray()));
    if (encoding == TEncoding::Array && !expectedDense) {
        UNIT_ASSERT(ReadIpc(payload, body, expected->GetDataType())->Equals(*expected->GetChunkedArray()->chunk(0)));
    }
    return payload;
}

}

Y_UNIT_TEST_SUITE(TSubColumnsV2Writer) {
    Y_UNIT_TEST(PlainAndSparseValueTypes) {
        const std::vector<std::pair<EValueType, TValues>> valuesByType = {
            { EValueType::BinaryJson, { { 0, "null" }, { 2, R"({"nested":1})" }, { 4, "[2]" } } },
            { EValueType::String, { { 0, R"("alpha")" }, { 2, R"("")" }, { 4, R"("alpha")" } } },
            { EValueType::Double, { { 0, "1.5" }, { 2, "-2" }, { 4, "1.5" } } },
            { EValueType::Bool, { { 0, "true" }, { 2, "false" }, { 4, "true" } } },
        };
        for (const auto& [type, values] : valuesByType) {
            for (const auto encoding : { TEncoding::Array, TEncoding::SparsedArray }) {
                const auto columns = MakeColumn(type, encoding, values);
                for (const ui32 dense : { 0, 1 }) {
                    CheckColumnRoundtrip(columns, dense);
                }
            }
        }
    }

    Y_UNIT_TEST(DictionaryPayloadBoundaries) {
        const std::vector<std::pair<EValueType, TValues>> valuesByType = {
            { EValueType::BinaryJson, { { 0, "null" }, { 2, R"({"nested":1})" }, { 4, "null" } } },
            { EValueType::String, { { 0, R"("alpha")" }, { 2, R"("")" }, { 4, R"("alpha")" } } },
        };
        for (const auto& [type, values] : valuesByType) {
            const auto columns = MakeColumn(type, TEncoding::Dictionary, values);
            const auto dictionary = std::dynamic_pointer_cast<TDictionaryArray>(columns.GetRecords()->GetColumnVerified(0));
            UNIT_ASSERT(dictionary);
            for (const ui32 dense : { 0, 1 }) {
                const auto payload = CheckColumnRoundtrip(columns, dense);
                const auto header = NV2::TSubColumnPayloadHeader::ReadHeader(payload, payload.size(), Rows);
                UNIT_ASSERT_C(header.IsSuccess(), header.GetErrorMessage());
                const auto& sizes = header->GetProto().GetDictionary();
                UNIT_ASSERT(sizes.GetDictionaryBlobSize());
                UNIT_ASSERT(sizes.GetPositionsBlobSize());
                UNIT_ASSERT_VALUES_EQUAL(
                    static_cast<ui64>(sizes.GetDictionaryBlobSize()) + sizes.GetPositionsBlobSize(), header->GetBodyRange().Size);
                if (!dense) {
                    const NV2::TPayloadRange dictionaryRange{ header->GetBodyRange().Offset, sizes.GetDictionaryBlobSize() };
                    const NV2::TPayloadRange positionsRange{ dictionaryRange.Offset + dictionaryRange.Size, sizes.GetPositionsBlobSize() };
                    UNIT_ASSERT(ReadIpc(payload, dictionaryRange, dictionary->GetDictionary()->type())->Equals(*dictionary->GetDictionary()));
                    UNIT_ASSERT(ReadIpc(payload, positionsRange, dictionary->GetPositions()->type())->Equals(*dictionary->GetPositions()));
                }
            }
        }
    }

    Y_UNIT_TEST(AllMissingColumn) {
        for (const auto type : { EValueType::BinaryJson, EValueType::String }) {
            for (const auto encoding : { TEncoding::Array, TEncoding::SparsedArray, TEncoding::Dictionary }) {
                const auto columns = MakeColumn(type, encoding, {});
                for (const ui32 dense : { 0, 1 }) {
                    CheckColumnRoundtrip(columns, dense);
                }
            }
        }
    }

    Y_UNIT_TEST(OthersStreamsAndLocalKeys) {
        const std::vector<std::shared_ptr<const TString>> paths = {
            std::make_shared<const TString>("\"a_path_stored_only_in_the_global_dictionary\""),
            std::make_shared<const TString>("\"z_path_stored_only_in_the_global_dictionary\""),
        };
        const std::array<ui32, 5> rows = { 0, 0, 2, 3, 3 };
        const std::array<ui32, 5> keys = { 0, 1, 1, 0, 1 };
        const std::array<TString, 5> jsons = { "null", R"("x")", "[1,2]", R"({"q":1})", "false" };
        std::array<ui32, 2> counts = {};
        std::array<ui32, 2> rawBytes = {};
        TOthersData::TBuilderWithStats builder;
        for (ui32 i = 0; i < rows.size(); ++i) {
            const auto value = BinaryJson(jsons[i]);
            builder.Add(rows[i], keys[i], std::string_view(value.data(), value.size()));
            ++counts[keys[i]];
            rawBytes[keys[i]] += value.size();
        }
        TDictStats::TBuilder statsBuilder;
        for (ui32 i = 0; i < paths.size(); ++i) {
            statsBuilder.Add(*paths[i], counts[i], rawBytes[i], TEncoding::Array, EValueType::BinaryJson);
        }
        const auto others = builder.Finish(TOthersData::TFinishContext(statsBuilder.Finish()));
        TSettings settings;
        settings.SetFormatVersion(2);
        const TSubColumnsArray array(TColumnsData::BuildEmpty(Rows), TOthersData(others), arrow::binary(), Rows, settings);
        auto serialized = array.SerializeToBlobAndMeta(Context(), settings);
        UNIT_ASSERT_C(serialized.IsSuccess(), serialized.GetErrorMessage());
        const auto payload = serialized.DetachResult().Blob;
        for (const auto& path : paths) {
            UNIT_ASSERT_VALUES_EQUAL(payload.find(*path), TString::npos);
        }
        const auto header = NV2::TOthersPayloadHeader::ReadHeader(payload, payload.size(), Rows, paths.size());
        UNIT_ASSERT_C(header.IsSuccess(), header.GetErrorMessage());
        CheckFrame(payload, header->GetProto(), header->GetBodyRange());
        UNIT_ASSERT_VALUES_EQUAL(header->GetProto().GetRecordsCount(), rows.size());
        UNIT_ASSERT_VALUES_EQUAL(header->GetProto().GetPathStats().size(), paths.size());
        for (ui32 i = 0; i < paths.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(header->GetProto().GetPathStats(i).GetRecordsCount(), counts[i]);
            UNIT_ASSERT_VALUES_EQUAL(header->GetProto().GetPathStats(i).GetRawBytes(), rawBytes[i]);
        }
        const std::array<NV2::TPayloadRange, 3> ranges = { header->GetRecordIndicesRange(), header->GetKeysRange(), header->GetValuesRange() };
        const TString v1 = array.SerializeToString(Context());
        const auto v1Header = TSubColumnsHeader::ReadHeader(v1, Context());
        UNIT_ASSERT_C(v1Header.IsSuccess(), v1Header.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(v1Header->GetAddressesProto().GetOtherRecordsCount(), rows.size());
        ui32 v1Offset = v1Header->GetOthersReadRange().GetOffset();
        for (ui32 i = 0; i < ranges.size(); ++i) {
            UNIT_ASSERT(ranges[i].Size);
            if (i) {
                UNIT_ASSERT_VALUES_EQUAL(ranges[i - 1].Offset + ranges[i - 1].Size, ranges[i].Offset);
            }
            const auto& expected = others.GetRecords()->GetColumnVerified(i);
            UNIT_ASSERT(ReadIpc(payload, ranges[i], expected->GetDataType())->Equals(*expected->GetChunkedArray()->chunk(0)));
            const ui32 v1Size = v1Header->GetAddressesProto().GetOtherColumns(i).GetSize();
            UNIT_ASSERT_VALUES_EQUAL(v1.substr(v1Offset, v1Size), payload.substr(ranges[i].Offset, ranges[i].Size));
            v1Offset += v1Size;
        }
        UNIT_ASSERT_VALUES_EQUAL(v1Offset, v1.size());
        const auto body = header->GetBodyRange();
        const auto restored = NV2::DeserializeOthersBody(TStringBuf(payload.data() + body.Offset, body.Size), *header, paths, Context());
        UNIT_ASSERT_C(restored.IsSuccess(), restored.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(restored->GetStats().GetColumnsCount(), paths.size());
        for (ui32 i = 0; i < paths.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(restored->GetStats().GetColumnNameString(i), *paths[i]);
            UNIT_ASSERT_VALUES_EQUAL(restored->GetStats().GetColumnRecordsCount(i), counts[i]);
            UNIT_ASSERT_VALUES_EQUAL(restored->GetStats().GetColumnSize(i), rawBytes[i]);
        }
        auto it = restored->BuildIterator();
        for (ui32 i = 0; i < rows.size(); ++i, it.Next()) {
            UNIT_ASSERT(it.IsValid());
            UNIT_ASSERT_VALUES_EQUAL(it.GetRecordIndex(), rows[i]);
            UNIT_ASSERT_VALUES_EQUAL(it.GetKeyIndex(), keys[i]);
            const auto expected = BinaryJson(jsons[i]);
            UNIT_ASSERT_VALUES_EQUAL(it.GetRawValue(), std::string_view(expected.data(), expected.size()));
        }
        UNIT_ASSERT(!it.IsValid());
    }

    Y_UNIT_TEST(EmptyOthers) {
        TSettings settings;
        settings.SetFormatVersion(2);
        const TSubColumnsArray array(arrow::binary(), Rows, settings);
        auto serialized = array.SerializeToBlobAndMeta(Context(), settings);
        UNIT_ASSERT_C(serialized.IsSuccess(), serialized.GetErrorMessage());
        const auto payload = serialized.DetachResult().Blob;
        const auto header = NV2::TOthersPayloadHeader::ReadHeader(payload, payload.size(), Rows, 0);
        UNIT_ASSERT_C(header.IsSuccess(), header.GetErrorMessage());
        CheckFrame(payload, header->GetProto(), header->GetBodyRange());
        UNIT_ASSERT_VALUES_EQUAL(header->GetProto().GetRecordsCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(header->GetProto().GetPathStats().size(), 0);
        const std::array<NV2::TPayloadRange, 3> ranges = { header->GetRecordIndicesRange(), header->GetKeysRange(), header->GetValuesRange() };
        for (ui32 i = 0; i < ranges.size(); ++i) {
            UNIT_ASSERT(ranges[i].Size);
            UNIT_ASSERT_VALUES_EQUAL(ReadIpc(payload, ranges[i], TOthersData::GetSchema()->field(i)->type())->length(), 0);
        }
        const auto body = header->GetBodyRange();
        const auto restored = NV2::DeserializeOthersBody(TStringBuf(payload.data() + body.Offset, body.Size), *header, {}, Context());
        UNIT_ASSERT_C(restored.IsSuccess(), restored.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(restored->GetStats().GetColumnsCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(restored->GetRecords()->GetRecordsCount(), 0);
        UNIT_ASSERT(!restored->BuildIterator().IsValid());
    }

    Y_UNIT_TEST(InvalidVersionAndRowCount) {
        const auto columns = MakeColumn(EValueType::String, TEncoding::Array, { { 0, R"("value")" } });
        TSettings settings;
        const TSubColumnsArray array(TColumnsData(columns), TOthersData::BuildEmpty(), arrow::binary(), Rows, settings);
        settings.SetFormatVersion(2);
        settings.SetDenseEncodingVersion(2);
        UNIT_ASSERT(array.SerializeToBlobAndMeta(Context(), settings).IsFail());
        settings.SetDenseEncodingVersion(1);
        UNIT_ASSERT(array.SerializeToBlobAndMeta(Context(Rows - 1), settings).IsFail());
        settings.SetFormatVersion(3);
        UNIT_ASSERT(array.SerializeToBlobAndMeta(Context(), settings).IsFail());
    }

    Y_UNIT_TEST(PendingChunkReadsBytesAndBindsDictionary) {
        const ui64 dictionaryId = (ui64(1) << 40) + 1;
        TSettings settings;
        settings.SetFormatVersion(2);
        settings.SetDenseEncodingVersion(1);
        auto array = MakeMixedArray(settings);
        const auto expected = NTesting::PrintBinaryJsons(array->GetChunkedArray());
        const std::weak_ptr<TSubColumnsArray> source = array;
        const TConstructor constructor(settings);
        const auto serialized = constructor.SerializeToBlobAndMeta(array, Context());
        array.reset();
        UNIT_ASSERT(source.expired());
        const auto pending = std::dynamic_pointer_cast<TSubColumnsAccessorData>(serialized.Meta);
        UNIT_ASSERT(pending && pending->IsDictionaryPending());
        UNIT_ASSERT(pending->GetPathNames());
        const auto withNames = pending->WithPathNames(*pending->GetPathNames());
        UNIT_ASSERT(withNames->IsDictionaryPending() == pending->IsDictionaryPending());
        UNIT_ASSERT(withNames->GetPaths() == pending->GetPaths());
#ifdef NDEBUG
        UNIT_ASSERT_EXCEPTION(pending->SerializeToProto(), NConclusion::TVerifyFailedException);
#endif
        UNIT_ASSERT(pending->GetPaths() == std::vector<TString>({ ColumnPath, R"("a")", R"("z")" }));
        const auto request = serialized.Meta->GetDictionaryRequest();
        UNIT_ASSERT(request);
        UNIT_ASSERT(request->Values == pending->GetPaths());
        UNIT_ASSERT(!pending->GetProto().HasDictionaryId());
        for (const auto& path : pending->GetPaths()) {
            UNIT_ASSERT_VALUES_EQUAL(serialized.Blob.find(path), TString::npos);
        }
        auto local = constructor.DeserializeFromString(serialized.Blob, Context().WithAdditionalAccessorData(pending));
        UNIT_ASSERT_C(local.IsSuccess(), local.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(NTesting::PrintBinaryJsons((*local)->GetChunkedArray()), expected);
        UNIT_ASSERT(constructor.DeserializeFromString(serialized.Blob, Context(2).WithAdditionalAccessorData(pending)).IsFail());
        UNIT_ASSERT(constructor.DeserializeFromString(serialized.Blob.substr(1), Context().WithAdditionalAccessorData(pending)).IsFail());
        UNIT_ASSERT(NV2::TReadLayout::Build(
            std::make_shared<TSubColumnsAccessorData>(pending->GetProto(), pending->GetPathNames()), serialized.Blob.size()).IsFail());
        auto invalidProto = pending->GetProto();
        invalidProto.MutableKeySubColumns(0)->SetGlobalPathId(1);
        const auto invalidPending =
            std::make_shared<TSubColumnsAccessorData>(std::move(invalidProto), pending->GetPathNames(), pending->IsDictionaryPending());
        UNIT_ASSERT(constructor.DeserializeFromString(serialized.Blob, Context().WithAdditionalAccessorData(invalidPending)).IsFail());

        const ui64 pathId = (ui64(1) << 48) + 1;
        UNIT_ASSERT(pending->BindDictionary(0, { pathId, pathId + 1, pathId + 2 }).IsFail());
        UNIT_ASSERT(pending->BindDictionary(dictionaryId, { pathId }).IsFail());
        UNIT_ASSERT(pending->BindDictionary(dictionaryId, { pathId, 0, pathId + 2 }).IsFail());
        UNIT_ASSERT(pending->BindDictionary(dictionaryId, { pathId, pathId, pathId + 2 }).IsFail());
        const auto bound = serialized.Meta->BindDictionary(dictionaryId, { pathId + 2, pathId, pathId + 1 });
        UNIT_ASSERT_C(bound.IsSuccess(), bound.GetErrorMessage());
        const auto boundMetadata = std::dynamic_pointer_cast<TSubColumnsAccessorData>(*bound);
        UNIT_ASSERT(boundMetadata && !boundMetadata->GetPathNames() && !boundMetadata->IsDictionaryPending());
        UNIT_ASSERT(!boundMetadata->GetDictionaryRequest());
        UNIT_ASSERT((*bound)->BindDictionary(dictionaryId, { pathId + 2, pathId, pathId + 1 }).IsFail());
        UNIT_ASSERT_VALUES_EQUAL(boundMetadata->GetProto().GetDictionaryId(), dictionaryId);
        UNIT_ASSERT_VALUES_EQUAL(boundMetadata->GetProto().GetKeySubColumns(0).GetGlobalPathId(), pathId + 2);
        UNIT_ASSERT_VALUES_EQUAL(boundMetadata->GetProto().GetOtherSubColumns(0).GetGlobalPathId(), pathId);
        UNIT_ASSERT_VALUES_EQUAL(boundMetadata->GetProto().GetOtherSubColumns(1).GetGlobalPathId(), pathId + 1);
        UNIT_ASSERT_VALUES_EQUAL(boundMetadata->GetProto().GetKeySubColumns(0).GetSize(), pending->GetProto().GetKeySubColumns(0).GetSize());
        UNIT_ASSERT(!pending->GetProto().HasDictionaryId());
        const auto metadata = (*bound)->SerializeToProto();
        UNIT_ASSERT(metadata && metadata->HasSubColumnsAccessorData());
        auto persisted = std::dynamic_pointer_cast<TSubColumnsAccessorData>(BuildAdditionalAccessorData(*metadata));
        UNIT_ASSERT(persisted && !persisted->GetPathNames() && !persisted->IsDictionaryPending());
        persisted = persisted->WithPathNames(*pending->GetPathNames());
        UNIT_ASSERT(!persisted->IsDictionaryPending());
        const auto restored = constructor.DeserializeFromString(serialized.Blob, Context().WithAdditionalAccessorData(persisted));
        UNIT_ASSERT_C(restored.IsSuccess(), restored.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(NTesting::PrintBinaryJsons((*restored)->GetChunkedArray()), expected);
        const auto pendingAgain =
            std::dynamic_pointer_cast<TSubColumnsAccessorData>(constructor.SerializeToBlobAndMeta(*restored, Context()).Meta);
        UNIT_ASSERT(pendingAgain && pendingAgain->IsDictionaryPending());
        UNIT_ASSERT(pendingAgain->GetPaths() == pending->GetPaths());
    }

    Y_UNIT_TEST(FormatVersionConversionMaterializesLazyColumns) {
        for (const auto encoding : { TEncoding::Array, TEncoding::SparsedArray, TEncoding::Dictionary }) {
            for (const ui32 sourceDense : { 0, 1 }) {
                TSettings sourceSettings;
                sourceSettings.SetDenseEncodingVersion(sourceDense);
                const TConstructor sourceConstructor(sourceSettings);
                const auto original = MakeMixedArray(sourceSettings, encoding);
                const auto source = sourceConstructor.SerializeToBlobAndMeta(original, Context());
                const auto lazy = sourceConstructor.DeserializeFromString(source.Blob, Context());
                UNIT_ASSERT_C(lazy.IsSuccess(), lazy.GetErrorMessage());
                const auto lazyArray = std::static_pointer_cast<TSubColumnsArray>(*lazy);
                UNIT_ASSERT(lazyArray->GetColumnsData().GetRecords()->GetColumnVerified(0)->GetType() == TEncoding::SerializedChunkedArray);

                TSettings targetSettings;
                targetSettings.SetFormatVersion(2);
                targetSettings.SetDenseEncodingVersion(1 - sourceDense);
                const TConstructor targetConstructor(targetSettings);
                const auto converted = targetConstructor.Construct(*lazy, Context());
                UNIT_ASSERT_C(converted.IsSuccess(), converted.GetErrorMessage());
                const auto serialized = targetConstructor.SerializeToBlobAndMeta(*converted, Context());
                const auto pending = std::dynamic_pointer_cast<TSubColumnsAccessorData>(serialized.Meta);
                UNIT_ASSERT(pending && pending->IsDictionaryPending());
                const auto local = targetConstructor.DeserializeFromString(serialized.Blob, Context().WithAdditionalAccessorData(pending));
                UNIT_ASSERT_C(local.IsSuccess(), local.GetErrorMessage());
                UNIT_ASSERT_VALUES_EQUAL_C(NTesting::PrintBinaryJsons((*local)->GetChunkedArray()),
                    NTesting::PrintBinaryJsons(original->GetChunkedArray()),
                    "source dense: " << sourceDense << "; encoding: " << static_cast<ui32>(encoding));

                const auto bound = pending->BindDictionary(1, { 11, 12, 13 });
                UNIT_ASSERT_C(bound.IsSuccess(), bound.GetErrorMessage());
                auto metadata = std::dynamic_pointer_cast<TSubColumnsAccessorData>(*bound);
                UNIT_ASSERT(metadata && !metadata->GetPathNames());
                metadata = metadata->WithPathNames(*pending->GetPathNames());
                const auto v2 = targetConstructor.DeserializeFromString(serialized.Blob, Context().WithAdditionalAccessorData(metadata));
                UNIT_ASSERT_C(v2.IsSuccess(), v2.GetErrorMessage());
                const auto v1 = sourceConstructor.SerializeToBlobAndMeta(*v2, Context());
                UNIT_ASSERT(!std::dynamic_pointer_cast<TSubColumnsAccessorData>(v1.Meta));
                UNIT_ASSERT(!v1.Meta->GetDictionaryRequest());
                UNIT_ASSERT(v1.Meta->BindDictionary(0, {}).IsFail());
                const auto restored = sourceConstructor.DeserializeFromString(v1.Blob, Context());
                UNIT_ASSERT_C(restored.IsSuccess(), restored.GetErrorMessage());
                UNIT_ASSERT_VALUES_EQUAL(
                    NTesting::PrintBinaryJsons((*restored)->GetChunkedArray()), NTesting::PrintBinaryJsons(original->GetChunkedArray()));
            }
        }
    }

    Y_UNIT_TEST(PendingSlicesKeepCurrentPaths) {
        TSettings settings;
        settings.SetFormatVersion(2);
        const TConstructor constructor(settings);
        const auto array = MakeMixedArray(settings);
        const auto serialized = constructor.SerializeToBlobAndMeta(array, Context());
        const auto pending = std::dynamic_pointer_cast<TSubColumnsAccessorData>(serialized.Meta);
        UNIT_ASSERT(pending && pending->IsDictionaryPending());
        const auto loaded = constructor.DeserializeFromString(serialized.Blob, Context().WithAdditionalAccessorData(pending));
        UNIT_ASSERT_C(loaded.IsSuccess(), loaded.GetErrorMessage());
        const auto slice = (*loaded)->ISlice(1, 3);
        const auto sliced = constructor.SerializeToBlobAndMeta(slice, Context(3));
        const auto slicedPending = std::dynamic_pointer_cast<TSubColumnsAccessorData>(sliced.Meta);
        UNIT_ASSERT(slicedPending && slicedPending->IsDictionaryPending());
        UNIT_ASSERT(slicedPending->GetPaths() == std::vector<TString>({ ColumnPath, R"("z")" }));
        const auto localSlice = constructor.DeserializeFromString(sliced.Blob, Context(3).WithAdditionalAccessorData(slicedPending));
        UNIT_ASSERT_C(localSlice.IsSuccess(), localSlice.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(
            NTesting::PrintBinaryJsons((*localSlice)->GetChunkedArray()), NTesting::PrintBinaryJsons(slice->GetChunkedArray()));
        const auto bound = slicedPending->BindDictionary(1, { 11, 12 });
        UNIT_ASSERT_C(bound.IsSuccess(), bound.GetErrorMessage());
        auto metadata = std::dynamic_pointer_cast<TSubColumnsAccessorData>(*bound);
        UNIT_ASSERT(metadata && !metadata->GetPathNames());
        metadata = metadata->WithPathNames(*slicedPending->GetPathNames());
        const auto restored = constructor.DeserializeFromString(sliced.Blob, Context(3).WithAdditionalAccessorData(metadata));
        UNIT_ASSERT_C(restored.IsSuccess(), restored.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(
            NTesting::PrintBinaryJsons((*restored)->GetChunkedArray()), NTesting::PrintBinaryJsons(slice->GetChunkedArray()));
        const auto others = std::static_pointer_cast<TSubColumnsArray>(*restored)->GetOthersData().BuildIterator();
        UNIT_ASSERT(others.IsValid());
        UNIT_ASSERT_VALUES_EQUAL(others.GetRecordIndex(), 2);
        UNIT_ASSERT_VALUES_EQUAL(others.GetKeyIndex(), 0);
    }

    Y_UNIT_TEST(EmptyChunkHasValidatedNonemptyV2Payload) {
        TSettings settings;
        settings.SetFormatVersion(2);
        const TConstructor constructor(settings);
        const auto array = std::make_shared<TSubColumnsArray>(arrow::binary(), Rows, settings);
        const auto serialized = constructor.SerializeToBlobAndMeta(array, Context());
        UNIT_ASSERT(!serialized.Blob.empty());
        const auto pending = std::dynamic_pointer_cast<TSubColumnsAccessorData>(serialized.Meta);
        UNIT_ASSERT(pending && pending->IsDictionaryPending());
        UNIT_ASSERT(pending->GetPaths().empty());
        const auto request = serialized.Meta->GetDictionaryRequest();
        UNIT_ASSERT(request);
        UNIT_ASSERT(request->Values.empty());
        const auto local = constructor.DeserializeFromString(serialized.Blob, Context().WithAdditionalAccessorData(pending));
        UNIT_ASSERT_C(local.IsSuccess(), local.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL((*local)->GetRecordsCount(), Rows);
        UNIT_ASSERT_VALUES_EQUAL(NTesting::PrintBinaryJsons((*local)->GetChunkedArray()), NTesting::PrintBinaryJsons(array->GetChunkedArray()));
        UNIT_ASSERT(pending->BindDictionary(1, {}).IsFail());
        const auto bound = pending->BindDictionary(0, {});
        UNIT_ASSERT_C(bound.IsSuccess(), bound.GetErrorMessage());
        const auto boundMetadata = std::dynamic_pointer_cast<TSubColumnsAccessorData>(*bound);
        UNIT_ASSERT(boundMetadata && !boundMetadata->GetPathNames() && !boundMetadata->IsDictionaryPending());
        UNIT_ASSERT(!boundMetadata->GetDictionaryRequest());
        UNIT_ASSERT_VALUES_EQUAL(boundMetadata->GetProto().GetDictionaryId(), 0);
        UNIT_ASSERT((*bound)->BindDictionary(0, {}).IsFail());
        const auto metadata = (*bound)->SerializeToProto();
        UNIT_ASSERT(metadata && metadata->HasSubColumnsAccessorData());
        const auto persisted = std::dynamic_pointer_cast<TSubColumnsAccessorData>(BuildAdditionalAccessorData(*metadata));
        UNIT_ASSERT(persisted && !persisted->IsDictionaryPending());
        UNIT_ASSERT_VALUES_EQUAL(persisted->GetProto().GetDictionaryId(), 0);
        UNIT_ASSERT(NV2::TReadLayout::Build(persisted, serialized.Blob.size()).IsFail());
        const auto resolved = persisted->WithPathNames(*pending->GetPathNames());
        const auto layout = NV2::TReadLayout::Build(resolved, serialized.Blob.size());
        UNIT_ASSERT_C(layout.IsSuccess(), layout.GetErrorMessage());
        UNIT_ASSERT(layout->GetOthersReadRange());
        UNIT_ASSERT_VALUES_EQUAL(layout->GetOthersReadRange()->Size, serialized.Blob.size());
        const auto context = Context().WithAdditionalAccessorData(resolved);
        const auto restored = constructor.DeserializeFromString(serialized.Blob, context);
        UNIT_ASSERT_C(restored.IsSuccess(), restored.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL((*restored)->GetRecordsCount(), Rows);
        UNIT_ASSERT_VALUES_EQUAL(
            NTesting::PrintBinaryJsons((*restored)->GetChunkedArray()), NTesting::PrintBinaryJsons(array->GetChunkedArray()));
        UNIT_ASSERT(constructor.DeserializeFromString(serialized.Blob + "x", context).IsFail());
        auto corrupt = serialized.Blob;
        corrupt[0] = 0;
        corrupt[1] = 0;
        corrupt[2] = 0;
        corrupt[3] = 0;
        UNIT_ASSERT(constructor.DeserializeFromString(corrupt, context).IsFail());
    }
}

}
