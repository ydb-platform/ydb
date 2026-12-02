#include "info.h"

#include <ydb/core/formats/arrow/accessor/common/const.h>
#include <ydb/core/formats/arrow/accessor/dictionary/constructor.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/column.h>
#include <ydb/core/tx/columnshard/splitter/abstract/chunks.h>

#include <ydb/library/formats/arrow/arrow_helpers.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION

namespace NKikimr::NOlap {

TConclusionStatus TSimpleColumnInfo::DeserializeFromProto(const NKikimrSchemeOp::TOlapColumnDescription& columnInfo) {
    YDB_LOG_VERIFY(columnInfo.GetId() == ColumnId);
    if (columnInfo.HasSerializer()) {
        YDB_LOG_VERIFY(Serializer.DeserializeFromProto(columnInfo.GetSerializer()));
    } else if (columnInfo.HasCompression()) {
        Serializer.DeserializeFromProto(columnInfo.GetCompression()).Validate();
    }
    OwnSerializer = HasOwnSerializer(columnInfo);
    if (columnInfo.HasDefaultValue()) {
        DefaultValue.DeserializeFromProto(columnInfo.GetDefaultValue()).Validate();
        DefaultValue.AlignToColumnType(ArrowField ? ArrowField->type() : nullptr);
    }
    if (columnInfo.HasCreatedDefaultValue()) {
        TColumnDefaultScalarValue created;
        created.DeserializeFromProto(columnInfo.GetCreatedDefaultValue()).Validate();
        created.AlignToColumnType(ArrowField ? ArrowField->type() : nullptr);
        CreatedDefaultValue = std::move(created);
    } else if (DefaultValue.GetValue()) {
        CreatedDefaultValue = DefaultValue;
    }
    if (columnInfo.HasDataAccessorConstructor()) {
        YDB_LOG_VERIFY(DataAccessorConstructor.DeserializeFromProto(columnInfo.GetDataAccessorConstructor()));
    }
    IsNullable = columnInfo.HasNotNull() ? !columnInfo.GetNotNull() : true;
    IsSetNotNullInProgress = columnInfo.GetSetNotNullInProgress();
    FilterNullsOnRead = columnInfo.GetFilterNullsOnRead();
    YDB_LOG_VERIFY(Serializer);
    Loader = std::make_shared<TColumnLoader>(Serializer, DataAccessorConstructor, ArrowField, DefaultValue.GetValue(), ColumnId);
    return TConclusionStatus::Success();
}

void TSimpleColumnInfo::SetDefaultSerializer(const NArrow::NSerialization::TSerializerContainer& serializer) {
    YDB_LOG_VERIFY(!OwnSerializer,
        {"columnId", ColumnId});
    Serializer = serializer;
    Loader = std::make_shared<TColumnLoader>(Serializer, DataAccessorConstructor, ArrowField, DefaultValue.GetValue(), ColumnId);
}

TSimpleColumnInfo::TSimpleColumnInfo(const ui32 columnId, const std::shared_ptr<arrow::Field>& arrowField,
    const NArrow::NSerialization::TSerializerContainer& serializer, const bool needMinMax, const bool isSorted, const bool isNullable,
    const std::shared_ptr<arrow::Scalar>& defaultValue, const std::optional<ui32>& pkColumnIndex, const NScheme::TTypeInfo& typeInfo)
    : ColumnId(columnId)
    , PKColumnIndex(pkColumnIndex)
    , ArrowField(arrowField)
    , TypeInfo(typeInfo)
    , Serializer(serializer)
    , NeedMinMax(needMinMax)
    , IsSorted(isSorted)
    , IsNullable(isNullable)
    , DefaultValue(defaultValue)
{
    ColumnName = ArrowField->name();
    Loader = std::make_shared<TColumnLoader>(Serializer, DataAccessorConstructor, ArrowField, DefaultValue.GetValue(), ColumnId);
}

std::vector<std::shared_ptr<NKikimr::NOlap::IPortionDataChunk>> TSimpleColumnInfo::ActualizeColumnData(
    const std::vector<std::shared_ptr<IPortionDataChunk>>& source, const TSimpleColumnInfo& sourceColumnFeatures) const {
    YDB_LOG_VERIFY(Loader);
    const bool targetIsSparsed = Loader->GetAccessorConstructor()->GetClassName() == NArrow::NAccessor::TGlobalConst::SparsedDataAccessorName;
    const bool sparsedDefaultChanged =
        targetIsSparsed && !NArrow::ScalarIdenticalNullable(DefaultValue.GetValue(), sourceColumnFeatures.DefaultValue.GetValue());
    const auto checkNeedActualize = [&]() {
        if (!Serializer.IsEqualTo(sourceColumnFeatures.Serializer)) {
            YDB_LOG_DEBUG("",
                {"event", "actualization"},
                {"reason", "serializer"},
                {"from", sourceColumnFeatures.Serializer.SerializeToProto().DebugString()},
                {"to", Serializer.SerializeToProto().DebugString()});
            return true;
        }
        if (!Loader->IsEqualTo(*sourceColumnFeatures.Loader)) {
            YDB_LOG_DEBUG("",
                {"event", "actualization"},
                {"reason", "loader"});
            return true;
        }
        if (sparsedDefaultChanged) {
            YDB_LOG_DEBUG("",
                {"event", "actualization"},
                {"reason", "sparsed_default"});
            return true;
        }
        return false;
    };
    if (!checkNeedActualize()) {
        return source;
    }
    const bool targetIsDictionary = Loader->GetAccessorConstructor()->GetClassName() == NArrow::NAccessor::TGlobalConst::DictionaryAccessorName;
    std::vector<std::shared_ptr<IPortionDataChunk>> result;
    for (size_t idx = 0; idx < source.size(); ++idx) {
        auto s = source[idx];
        ui32 rawBytes = s->GetRawBytesVerified();
        std::shared_ptr<NArrow::NAccessor::IAdditionalAccessorData> additionalData;
        if (const auto* chunkPrep = dynamic_cast<const NChunks::TChunkPreparation*>(s.get())) {
            additionalData = chunkPrep->GetRecord().GetMeta().GetAdditionalAccessorData();
        }
        const auto loadContext = Loader->BuildAccessorContext(s->GetRecordsCountVerified(), std::nullopt, additionalData);
        if (!DataAccessorConstructor.IsEqualTo(sourceColumnFeatures.DataAccessorConstructor) || sparsedDefaultChanged) {
            auto chunkedArray =
                sourceColumnFeatures.Loader->ApplyVerified(s->GetData(), s->GetRecordsCountVerified(), std::nullopt, additionalData);
            auto newArray = DataAccessorConstructor->Construct(chunkedArray, loadContext).DetachResult();
            rawBytes = newArray->GetRawSizeVerified();
            auto blobAndMeta = DataAccessorConstructor.SerializeToBlobAndMeta(newArray, loadContext);
            if (targetIsDictionary) {
                result.emplace_back(std::make_shared<NChunks::TChunkPreparation>(
                    std::move(blobAndMeta.Blob), newArray, TChunkAddress(ColumnId, idx), *this, std::move(blobAndMeta.Meta)));
            } else {
                result.emplace_back(s->CopyWithAnotherBlob(std::move(blobAndMeta.Blob), rawBytes, blobAndMeta.Meta, *this));
            }
        } else {
            // Deserialize using the source serializer (blob was written with sourceColumnFeatures.Loader->Serializer),
            // then re-serialize using the target serializer in `loadContext`.
            const auto sourceLoadContext =
                sourceColumnFeatures.Loader->BuildAccessorContext(s->GetRecordsCountVerified(), std::nullopt, additionalData);
            auto arr = DataAccessorConstructor.DeserializeFromString(s->GetData(), sourceLoadContext).DetachResult();
            rawBytes = arr->GetRawSizeVerified();
            auto blobAndMeta = DataAccessorConstructor.SerializeToBlobAndMeta(arr, loadContext);
            if (targetIsDictionary) {
                result.emplace_back(std::make_shared<NChunks::TChunkPreparation>(
                    std::move(blobAndMeta.Blob), arr, TChunkAddress(ColumnId, idx), *this, std::move(blobAndMeta.Meta)));
            } else {
                result.emplace_back(s->CopyWithAnotherBlob(std::move(blobAndMeta.Blob), rawBytes, blobAndMeta.Meta, *this));
            }
        }
    }
    return result;
}

}   // namespace NKikimr::NOlap
