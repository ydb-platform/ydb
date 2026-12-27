#include "accessor.h"
#include <ydb/core/formats/arrow/accessor/common/types.h>
#include "direct_builder.h"
#include "header.h"
#include "signals.h"

#include <util/generic/overloaded.h>
#include <ydb/core/formats/arrow/accessor/composite_serial/accessor.h>
#include <ydb/core/formats/arrow/accessor/dictionary/constructor.h>
#include <ydb/core/formats/arrow/accessor/plain/constructor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/json_value_path.h>
#include <ydb/core/formats/arrow/save_load/loader.h>
#include <ydb/core/formats/arrow/serializer/abstract.h>
#include <ydb/core/formats/arrow/size_calcer.h>
#include <ydb/core/formats/arrow/splitter/simple.h>

#include <ydb/library/formats/arrow/protos/accessor.pb.h>
#include <ydb/library/formats/arrow/simple_arrays_cache.h>

#include <yql/essentials/minikql/jsonpath/parser/parser.h>
#include <yql/essentials/types/binary_json/format.h>
#include <yql/essentials/types/binary_json/write.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor {

TConclusion<std::shared_ptr<TSubColumnsArray>> TSubColumnsArray::Make(
    const std::shared_ptr<IChunkedArray>& sourceArray, const NSubColumns::TSettings& settings, const std::shared_ptr<arrow::DataType>& columnType) {
    YDB_LOG_VERIFY_OR_THROW(sourceArray);
    NSubColumns::TDataBuilder builder(columnType, settings);
    IChunkedArray::TReader reader(sourceArray);
    for (ui32 i = 0; i < reader.GetRecordsCount();) {
        auto address = reader.GetReadChunk(i);
        auto conclusion = settings.GetDataExtractor()->AddDataToBuilders(address.GetArray(), builder);
        if (conclusion.IsFail()) {
            return conclusion;
        }
        i += address.GetArray()->length();
        YDB_LOG_VERIFY_OR_THROW(i <= reader.GetRecordsCount());
    }
    return builder.Finish();
}

TSubColumnsArray::TSubColumnsArray(const std::shared_ptr<arrow::DataType>& type, const ui32 recordsCount, const NSubColumns::TSettings& settings)
    : TBase(recordsCount, EType::SubColumnsArray, type)
    , ColumnsData(NSubColumns::TColumnsData::BuildEmpty(recordsCount))
    , OthersData(NSubColumns::TOthersData::BuildEmpty())
    , Settings(settings) {
    YDB_LOG_VERIFY_OR_THROW(type->id() == arrow::binary()->id(),
        {"type", type->ToString()},
        {"error", "currently supported JsonDocument only"});
}

TSubColumnsArray::TSubColumnsArray(NSubColumns::TColumnsData&& columns, NSubColumns::TOthersData&& others,
    const std::shared_ptr<arrow::DataType>& type, const ui32 recordsCount, const NSubColumns::TSettings& settings)
    : TBase(recordsCount, EType::SubColumnsArray, type)
    , ColumnsData(std::move(columns))
    , OthersData(std::move(others))
    , Settings(settings) {
    YDB_LOG_VERIFY_OR_THROW(type->id() == arrow::binary()->id(),
        {"type", type->ToString()},
        {"error", "currently supported JsonDocument only"});
}

TString TSubColumnsArray::SerializeToString(const TChunkConstructionData& externalInfo) const {
    auto formatV1Settings = Settings;
    formatV1Settings.SetFormatVersion(1);
    return SerializeToBlobAndMeta(externalInfo, formatV1Settings).DetachResult().Blob;
}

TConclusion<TBlobWithAdditionalAccessorData> TSubColumnsArray::SerializeToBlobAndMeta(
    const TChunkConstructionData& externalInfo, const NSubColumns::TSettings& settings) const {
    if (GetRecordsCount() != externalInfo.GetRecordsCount() || !GetDataType()->Equals(externalInfo.GetColumnType())) {
        return TConclusionStatus::Fail("SubColumns array does not match serialization context");
    }
    if (!settings.IsFormatVersionSupported() || !settings.IsDenseEncodingVersionSupported()) {
        return TConclusionStatus::Fail("Unsupported SubColumns format or dense encoding version");
    }
    auto keyBodies = SerializeKeyBodies(externalInfo, settings);
    if (keyBodies.IsFail()) {
        return keyBodies;
    }
    auto otherBodies = SerializeOtherBodies(externalInfo, settings);
    if (otherBodies.IsFail()) {
        return otherBodies;
    }
    return NSubColumns::BuildSubColumnsBlob(
        ColumnsData.GetStats(), OthersData.GetStats(), OthersData.GetRecords()->GetRecordsCount(), settings, *keyBodies, *otherBodies);
}

TConclusion<std::vector<TBlobWithAdditionalAccessorData>> TSubColumnsArray::SerializeKeyBodies(
    const TChunkConstructionData& externalInfo, const NSubColumns::TSettings& settings) const {
    const auto& columnStats = ColumnsData.GetStats();
    std::vector<TBlobWithAdditionalAccessorData> keyBodies;
    keyBodies.reserve(columnStats.GetColumnsCount());
    TMonotonic pred = TMonotonic::Now();
    for (ui32 i = 0; i < columnStats.GetColumnsCount(); ++i) {
        const auto& column = ColumnsData.GetRecords()->GetColumnVerified(i);
        const auto type = columnStats.GetField(i)->type();
        if (columnStats.GetColumnRecordsCount(i) > GetRecordsCount() || column->GetRecordsCount() != GetRecordsCount() ||
            !column->GetDataType()->Equals(type)) {
            return TConclusionStatus::Fail("SubColumns key does not match serialization context");
        }
        const auto accessorType = columnStats.GetAccessorType(i);
        if (accessorType != EType::Array && accessorType != EType::SparsedArray && accessorType != EType::Dictionary) {
            return TConclusionStatus::Fail("Unsupported SubColumns key accessor type");
        }
        const TChunkConstructionData context(GetRecordsCount(), nullptr, type, externalInfo.GetDefaultSerializer());
        const auto constructor = columnStats.GetAccessorConstructor(i, settings.GetEncodingParams());
        auto materialized = constructor->Construct(column, context);
        if (materialized.IsFail()) {
            return materialized;
        }
        keyBodies.emplace_back(constructor.SerializeToBlobAndMeta(*materialized, context));
        const TMonotonic next = TMonotonic::Now();
        NSubColumns::TSignals::GetColumnSignals().OnBlobSize(columnStats.GetColumnSize(i), keyBodies.back().Blob.size(), next - pred);
        pred = next;
    }
    return keyBodies;
}

TConclusion<std::array<TString, 3>> TSubColumnsArray::SerializeOtherBodies(
    const TChunkConstructionData& externalInfo, const NSubColumns::TSettings& settings) const {
    const auto& otherStats = OthersData.GetStats();
    const ui32 otherRecordsCount = OthersData.GetRecords()->GetRecordsCount();
    ui64 statsRecordsCount = 0;
    for (ui32 i = 0; i < otherStats.GetColumnsCount(); ++i) {
        if (otherStats.GetColumnRecordsCount(i) > GetRecordsCount()) {
            return TConclusionStatus::Fail("SubColumns others path records count exceeds chunk rows count");
        }
        statsRecordsCount += otherStats.GetColumnRecordsCount(i);
    }
    if (statsRecordsCount != otherRecordsCount) {
        return TConclusionStatus::Fail("SubColumns others statistics do not match triples count");
    }
    std::array<TString, 3> otherBodies;
    if (otherRecordsCount ||
        (settings.GetFormatVersionResolved() == 2 && (!ColumnsData.GetStats().GetColumnsCount() || otherStats.GetColumnsCount()))) {
        TMonotonic pred = TMonotonic::Now();
        for (ui32 i = 0; i < otherBodies.size(); ++i) {
            const auto& column = OthersData.GetRecords()->GetColumnVerified(i);
            const auto& type = NSubColumns::TOthersData::GetSchema()->field(i)->type();
            if (column->GetRecordsCount() != otherRecordsCount || !column->GetDataType()->Equals(type)) {
                return TConclusionStatus::Fail("SubColumns others array does not match serialization context");
            }
            if (!otherRecordsCount) {
                otherBodies[i] =
                    externalInfo.GetDefaultSerializer()->SerializePayload(NArrow::MakeEmptyBatch(arrow::schema({ arrow::field("val", type) })));
                continue;
            }
            const TChunkConstructionData context(otherRecordsCount, nullptr, type, externalInfo.GetDefaultSerializer());
            const NPlain::TConstructor constructor;
            auto materialized = constructor.Construct(column, context);
            if (materialized.IsFail()) {
                return materialized;
            }
            otherBodies[i] = constructor.SerializeToBlobAndMeta(*materialized, context).Blob;
            const TMonotonic next = TMonotonic::Now();
            NSubColumns::TSignals::GetOtherSignals().OnBlobSize((*materialized)->GetRawSizeVerified(), otherBodies[i].size(), next - pred);
            pred = next;
        }
    }
    return otherBodies;
}

TConclusion<NBinaryJson::TBinaryJson> ToBinaryJson(const TJsonRestorer& restorer) {
    return std::visit(TOverloaded{
        [](TString&& val) -> TConclusion<NBinaryJson::TBinaryJson> {
            return TConclusionStatus::Fail(std::move(val));
        },
        [](NBinaryJson::TBinaryJson&& val) -> TConclusion<NBinaryJson::TBinaryJson> {
            return std::move(val);
        }},
        NBinaryJson::SerializeToBinaryJson(WriteJsonRoundTripSafe(restorer.GetResult())));
}

namespace {

std::vector<NSubColumns::TSplittedJsonPath> BuildResolvedPathsByIndex(const NSubColumns::TDictStats& stats) {
    std::vector<NSubColumns::TSplittedJsonPath> result;
    result.reserve(stats.GetColumnsCount());
    for (ui32 index = 0; index < stats.GetColumnsCount(); ++index) {
        const auto path = stats.GetColumnName(index);
        auto parsedResult = NSubColumns::ParseJsonPathAsSubcolumn(NSubColumns::ToJsonPath(path.empty() ? "\"\"" : path));
        YDB_LOG_VERIFY_OR_THROW(parsedResult.IsSuccess(),
            {"error", parsedResult.GetErrorMessage()},
            {"path", path});
        result.emplace_back(std::move(parsedResult.DetachResult().Items));
    }
    return result;
}

} // namespace

std::shared_ptr<arrow::Array> TSubColumnsArray::BuildBJsonArray(const TColumnConstructionContext& context) const {
    const auto columnsPaths = BuildResolvedPathsByIndex(ColumnsData.GetStats());
    const auto othersPaths = BuildResolvedPathsByIndex(OthersData.GetStats());
    auto it = BuildUnorderedIterator();
    auto builder = NArrow::MakeBuilder(GetDataType());
    const ui32 start = context.GetStartIndex().value_or(0);
    const ui32 finish = start + context.GetRecordsCount().value_or(GetRecordsCount() - start);
    std::optional<std::vector<bool>> simpleFilter;
    if (context.GetFilter()) {
        simpleFilter = context.GetFilter()->BuildSimpleFilter();
    }
    for (ui32 recordIndex = start; recordIndex < finish; ++recordIndex) {
        if (simpleFilter && !(*simpleFilter)[recordIndex]) {
            continue;
        }
        it.SkipRecordTo(recordIndex);
        TJsonRestorer value;
        auto onStartRecord = [&](const ui32 index) {
            YDB_LOG_VERIFY_OR_THROW(recordIndex == index,
                {"count", recordIndex},
                {"index", index});
        };
        auto onFinishRecord = [&]() {
            if (value.IsNull()) {
                TStatusValidator::ValidateOrThrow(builder->AppendNull());
            } else {
                const TConclusion<NBinaryJson::TBinaryJson> bJson = ToBinaryJson(value);
                NArrow::Append<arrow::BinaryType>(*builder, arrow::util::string_view(bJson->data(), bJson->size()));
            }
        };

        const auto addValueToJson = [&](const NSubColumns::TSplittedJsonPath& path, const NJson::TJsonValue& jsonValue) {
            value.SetValueByPath(path, jsonValue);
        };

        auto onRecordKV = [&](const ui32 index, const NJson::TJsonValue& jsonValue, const bool isColumn) {
            if (isColumn) {
                addValueToJson(columnsPaths[index], jsonValue);
            } else {
                addValueToJson(othersPaths[index], jsonValue);
            }
        };
        it.ReadRecord(recordIndex, onStartRecord, onRecordKV, onFinishRecord);
    }
    return NArrow::FinishBuilder(std::move(builder));
}

std::shared_ptr<arrow::ChunkedArray> TSubColumnsArray::DoGetChunkedArray(const TColumnConstructionContext& context) const {
    auto chunk = BuildBJsonArray(context);
    if (chunk->length()) {
        return std::make_shared<arrow::ChunkedArray>(chunk);
    } else {
        return std::make_shared<arrow::ChunkedArray>(arrow::ArrayVector(), GetDataType());
    }
}

IChunkedArray::TLocalDataAddress TSubColumnsArray::DoGetLocalData(
    const std::optional<TCommonChunkAddress>& /*chunkCurrent*/, const ui64 /*position*/) const {
    return TLocalDataAddress(BuildBJsonArray(TColumnConstructionContext()), 0, 0);
}

bool TJsonRestorer::IsNull() const {
    return !Result.IsDefined();
}

const NJson::TJsonValue& TJsonRestorer::GetResult() const {
    return Result;
}

void TJsonRestorer::SetValueByPath(const NSubColumns::TSplittedJsonPath& path, const NJson::TJsonValue& jsonValue) {
    const auto& pathItems = path.PathItems;
    const auto& pathTypes = path.PathTypes;
    YDB_LOG_VERIFY_OR_THROW(pathItems.size() > 0);
    YDB_LOG_VERIFY_OR_THROW(pathItems.size() == pathTypes.size());
    NJson::TJsonValue* current = &Result;
    for (decltype(path.PathItems)::size_type i = 0; i < pathItems.size() - 1; ++i) {
        YDB_LOG_VERIFY_OR_THROW(pathTypes[i] == NYql::NJsonPath::EJsonPathItemType::MemberAccess);
        NJson::TJsonValue* currentNext = nullptr;
        if (current->GetValuePointer(pathItems[i], &currentNext)) {
            current = currentNext;
        } else {
            current = &current->InsertValue(pathItems[i], NJson::JSON_MAP);
        }
    }
    current->InsertValue(pathItems[pathItems.size() - 1], jsonValue);
}

}   // namespace NKikimr::NArrow::NAccessor
