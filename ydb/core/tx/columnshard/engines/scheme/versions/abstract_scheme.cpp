#include "abstract_scheme.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/formats/arrow/accessor/composite/accessor.h>
#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tx/columnshard/engines/portions/write_with_blobs.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/column.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>
#include <ydb/core/tx/columnshard/splitter/batch_slice.h>

#include <ydb/library/actors/core/monotonic.h>
#include <ydb/library/formats/arrow/simple_arrays_cache.h>

#include <util/string/join.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NOlap {

std::shared_ptr<arrow::Field> ISnapshotSchema::GetFieldByIndex(const int index) const {
    auto schema = GetSchema();
    if (!schema || index < 0 || index >= schema->num_fields()) {
        return nullptr;
    }
    return schema->field(index);
}

std::shared_ptr<arrow::Field> ISnapshotSchema::GetFieldByIndexVerified(const int index) const {
    auto schema = GetSchema();
    YDB_LOG_VERIFY(!!schema && index >= 0 && index < schema->num_fields());
    return schema->field(index);
}

std::shared_ptr<arrow::Field> ISnapshotSchema::GetFieldByColumnIdOptional(const ui32 columnId) const {
    return GetFieldByIndex(GetFieldIndex(columnId));
}

std::set<ui32> ISnapshotSchema::GetPkColumnsIds() const {
    std::set<ui32> result;
    for (auto&& field : GetIndexInfo().GetReplaceKey()->fields()) {
        result.emplace(GetColumnId(field->name()));
    }
    return result;
}

TConclusion<std::shared_ptr<NArrow::TGeneralContainer>> ISnapshotSchema::NormalizeBatch(
    const ISnapshotSchema& dataSchema, const std::shared_ptr<NArrow::TGeneralContainer>& batch, const std::set<ui32>& restoreColumnIds) const {
    YDB_LOG_VERIFY(dataSchema.GetSnapshot() <= GetSnapshot());
    if (dataSchema.GetSnapshot() == GetSnapshot()) {
        if (batch->GetColumnsCount() == GetColumnsCount()) {
            return batch;
        }
    }
    const std::shared_ptr<NArrow::TSchemaLite>& resultArrowSchema = GetSchema();

    std::shared_ptr<NArrow::TGeneralContainer> result = std::make_shared<NArrow::TGeneralContainer>(batch->GetRecordsCount());
    for (size_t i = 0; i < resultArrowSchema->fields().size(); ++i) {
        auto& resultField = resultArrowSchema->fields()[i];
        auto columnId = GetIndexInfo().GetColumnIdVerified(resultField->name());
        auto oldField = dataSchema.GetFieldByColumnIdOptional(columnId);
        if (oldField) {
            auto fAccessor = batch->GetAccessorByNameOptional(oldField->name());
            if (fAccessor) {
                auto conclusion = result->AddField(resultField, fAccessor);
                if (conclusion.IsFail()) {
                    return conclusion;
                }
                continue;
            }
        }
        if (restoreColumnIds.contains(columnId)) {
            const auto fill = GetAbsentColumnFill(dataSchema, *this, columnId);
            YDB_LOG_VERIFY(!!fill || GetIndexInfo().IsNullableVerified(columnId),
                {"columnName", GetIndexInfo().GetColumnName(columnId, false)},
                {"id", columnId});
            auto array = NArrow::TThreadSimpleArraysCache::Get(resultField->type(), fill, batch->num_rows());
            result->AddField(resultField, std::make_shared<NArrow::NAccessor::TTrivialArray>(array)).Validate();
        }
    }
    return result;
}

TConclusion<NArrow::TContainerWithIndexes<arrow::RecordBatch>> ISnapshotSchema::PrepareForModification(
    const std::shared_ptr<arrow::RecordBatch>& incomingBatch, const NEvWrite::EModificationType mType) const {
    if (!incomingBatch) {
        YDB_LOG_WARN("",
            {"error", "DeserializeBatch() failed"});
        return TConclusionStatus::Fail("incorrect incoming batch");
    }
    if (incomingBatch->num_rows() == 0) {
        YDB_LOG_WARN("",
            {"error", "empty batch"});
        return TConclusionStatus::Fail("empty incoming batch");
    }

#ifndef NDEBUG
    // its correct (dont check in release) through validation in long tx + validation in kqp streaming
    NArrow::TStatusValidator::Validate(incomingBatch->ValidateFull());
#endif

    NArrow::TSchemaLiteView dstSchema = GetIndexInfo().ArrowSchema();
    if (mType != NEvWrite::EModificationType::Delete) {
        for (const auto columnId : GetIndexInfo().GetSetNotNullColumnIds()) {
            const auto& column = GetIndexInfo().GetColumnFeaturesVerified(columnId);
            const auto values = incomingBatch->GetColumnByName(column.GetColumnName());
            if (!values || values->null_count()) {
                return TConclusionStatus::Fail("SET NOT NULL is in progress for column '" + column.GetColumnName() + "'");
            }

            if (const auto exists = incomingBatch->GetColumnByName("$$EXISTS::" + column.GetColumnName())) {
                if (exists->type_id() != arrow::Type::BOOL ||
                    static_cast<const arrow::BooleanArray&>(*exists).true_count() != incomingBatch->num_rows()) {
                    return TConclusionStatus::Fail("SET NOT NULL requires an unconditional value for column '" + column.GetColumnName() + "'");
                }
            }
        }
    }

    std::vector<std::shared_ptr<arrow::Array>> pkColumns;
    pkColumns.resize(GetIndexInfo().GetReplaceKey()->num_fields());
    ui32 pkColumnsCount = 0;
    const auto pred = [&](const ui32 incomingIdx, const i32 targetIdx) {
        if (targetIdx == -1) {
            return TConclusionStatus::Success();
        }
        const auto& incomingColumn = incomingBatch->column(incomingIdx);
        const bool hasNull = incomingColumn->null_count() != 0;
        const TColumnFeatures& features = GetIndexInfo().GetColumnFeaturesVerifiedByIndex(targetIdx);
        const std::optional<i32> pkFieldIdx = features.GetPKColumnIndex();
        if (!features.GetDataAccessorConstructor()->HasInternalConversion() || !!pkFieldIdx) {
            if (!features.GetArrowField()->type()->Equals(incomingColumn->type())) {
                return TConclusionStatus::Fail("not equal type for column: " + features.GetColumnName() + ": " +
                                               features.GetArrowField()->type()->ToString() + " vs " + incomingColumn->type()->ToString());
            }
        }
        if (hasNull && !GetIndexInfo().IsNullableVerifiedByIndex(targetIdx)) {
            if (pkFieldIdx) {
                return TConclusionStatus::Fail("null data for pk column is impossible for '" + dstSchema.field(targetIdx)->name() + "'");
            }
            switch (mType) {
                case NEvWrite::EModificationType::Replace:
                case NEvWrite::EModificationType::Insert:
                case NEvWrite::EModificationType::Upsert:
                    return TConclusionStatus::Fail("null data for not null column '" + dstSchema.field(targetIdx)->name() + "'");
                case NEvWrite::EModificationType::Delete:
                case NEvWrite::EModificationType::Update:
                case NEvWrite::EModificationType::Increment:
                case NEvWrite::EModificationType::UpsertIncrement:
                    break;
            }
        }
        if (pkFieldIdx) {
            YDB_LOG_VERIFY(*pkFieldIdx < (i32)pkColumns.size());
            YDB_LOG_VERIFY(!pkColumns[*pkFieldIdx]);
            pkColumns[*pkFieldIdx] = incomingBatch->column(incomingIdx);
            ++pkColumnsCount;
        }
        return TConclusionStatus::Success();
    };
    const auto nameResolver = [&](const std::string& fieldName) -> i32 {
        return GetIndexInfo().GetColumnIndexOptional(fieldName).value_or(-1);
    };
    auto batchConclusion = NArrow::TColumnOperator().SkipIfAbsent().IgnoreOnDifferentFieldTypes().AdaptIncomingToDestinationExt(
        incomingBatch, dstSchema, pred, nameResolver);
    if (batchConclusion.IsFail()) {
        return batchConclusion;
    }
    if (pkColumnsCount < pkColumns.size()) {
        return TConclusionStatus::Fail("not enough pk fields");
    }
    auto result = batchConclusion.DetachResult();
    result.MutableContainer() = NArrow::SortBatch(result.GetContainer(), pkColumns, true);
    Y_DEBUG_ABORT_UNLESS(NArrow::IsSortedAndUnique(result.GetContainer(), GetIndexInfo().GetPrimaryKey()));
    return result;
}

std::set<ui32> ISnapshotSchema::GetColumnIdsToDelete(const ISnapshotSchema::TPtr& targetSchema) const {
    if (targetSchema->GetVersion() == GetVersion()) {
        return {};
    }
    std::set<ui32> columnIdxsToDelete;
    for (const auto& columnIdx : GetColumnIds()) {
        const std::optional<ui32> targetColumnId = targetSchema->GetColumnIdOptional(GetFieldByColumnIdOptional(columnIdx)->name());
        if (!targetColumnId || *targetColumnId != columnIdx) {
            columnIdxsToDelete.emplace(columnIdx);
        }
    }
    return columnIdxsToDelete;
}

std::vector<ui32> ISnapshotSchema::ConvertColumnIdsToIndexes(const std::set<ui32>& idxs) const {
    std::vector<ui32> columnIndexes;
    for (const auto& id : idxs) {
        YDB_LOG_VERIFY(HasColumnId(id));
        columnIndexes.emplace_back(GetFieldIndex(id));
    }
    return columnIndexes;
}

ui32 ISnapshotSchema::GetColumnId(const std::string& columnName) const {
    auto id = GetColumnIdOptional(columnName);
    YDB_LOG_VERIFY(id,
        {"columnName", columnName},
        {"schema", JoinSeq(",", GetSchema()->field_names())});
    return *id;
}

std::shared_ptr<arrow::Field> ISnapshotSchema::GetFieldByColumnIdVerified(const ui32 columnId) const {
    auto result = GetFieldByColumnIdOptional(columnId);
    YDB_LOG_VERIFY(result,
        {"event", "unknown_column"},
        {"columnId", columnId},
        {"schema", DebugString()});
    return result;
}

std::shared_ptr<NArrow::NAccessor::TColumnLoader> ISnapshotSchema::GetColumnLoaderVerified(const ui32 columnId) const {
    auto result = GetColumnLoaderOptional(columnId);
    YDB_LOG_VERIFY(result);
    return result;
}

std::shared_ptr<NArrow::NAccessor::TColumnLoader> ISnapshotSchema::GetColumnLoaderVerified(const std::string& columnName) const {
    auto result = GetColumnLoaderOptional(columnName);
    YDB_LOG_VERIFY(result);
    return result;
}

std::shared_ptr<NArrow::NAccessor::TColumnLoader> ISnapshotSchema::GetColumnLoaderOptional(const std::string& columnName) const {
    const std::optional<ui32> id = GetColumnIdOptional(columnName);
    if (id) {
        return GetColumnLoaderOptional(*id);
    } else {
        return nullptr;
    }
}

std::vector<std::string> ISnapshotSchema::GetPKColumnNames() const {
    return GetIndexInfo().GetReplaceKey()->field_names();
}

std::vector<std::shared_ptr<arrow::Field>> ISnapshotSchema::GetAbsentFields(const std::shared_ptr<arrow::Schema>& existsSchema) const {
    std::vector<std::shared_ptr<arrow::Field>> result;
    for (auto&& f : GetIndexInfo().ArrowSchema()) {
        if (!existsSchema->GetFieldByName(f->name())) {
            result.emplace_back(f);
        }
    }
    return result;
}

TConclusionStatus ISnapshotSchema::CheckColumnsDefault(const std::vector<std::shared_ptr<arrow::Field>>& fields) const {
    for (auto&& i : fields) {
        const ui32 colId = GetColumnIdVerified(i->name());
        auto defaultValue = GetExternalDefaultValueVerified(colId);
        if (!defaultValue && !GetIndexInfo().IsNullableVerified(colId)) {
            return TConclusionStatus::Fail("not nullable field with no default: " + i->name());
        }
    }
    return TConclusionStatus::Success();
}

TConclusion<std::shared_ptr<arrow::RecordBatch>> ISnapshotSchema::BuildDefaultBatch(
    const NArrow::TSchemaLiteView& schema, const ui32 rowsCount, const bool force) const {
    std::vector<std::shared_ptr<arrow::Array>> columns;
    for (auto&& i : schema) {
        const ui32 columnId = GetColumnIdVerified(i->name());
        auto defaultValue = GetExternalDefaultValueVerified(columnId);
        if (!defaultValue && !GetIndexInfo().IsNullableVerified(columnId)) {
            if (force) {
                defaultValue = NArrow::DefaultScalar(i->type());
            } else {
                return TConclusionStatus::Fail("not nullable field with no default: " + i->name());
            }
        }
        columns.emplace_back(NArrow::TThreadSimpleArraysCache::Get(i->type(), defaultValue, rowsCount));
    }
    return arrow::RecordBatch::Make(std::make_shared<arrow::Schema>(arrow::FieldVector(schema.begin(), schema.end())), rowsCount, columns);
}

std::shared_ptr<arrow::Scalar> ISnapshotSchema::GetExternalDefaultValueVerified(const std::string& columnName) const {
    return GetIndexInfo().GetColumnExternalDefaultValueVerified(columnName);
}

std::shared_ptr<arrow::Scalar> ISnapshotSchema::GetExternalDefaultValueVerified(const ui32 columnId) const {
    return GetIndexInfo().GetColumnExternalDefaultValueVerified(columnId);
}

std::shared_ptr<arrow::Scalar> ISnapshotSchema::GetAbsentColumnFill(
    const ISnapshotSchema& portionSchema, const ISnapshotSchema& resultSchema, const ui32 columnId) {
    if (portionSchema.HasColumnId(columnId)) {
        return portionSchema.GetIndexInfo().GetColumnFeaturesVerified(columnId).GetDefaultValue().GetValue();
    }
    const auto& created = resultSchema.GetIndexInfo().GetColumnFeaturesVerified(columnId).GetCreatedDefaultValue();
    if (!created) {
        return nullptr;
    }
    return created->GetValue();
}

ui64 ISnapshotSchema::GetAbsentColumnValueBytes(const std::shared_ptr<arrow::DataType>& type, const std::shared_ptr<arrow::Scalar>& fill) {
    static constexpr ui64 UnknownTypeValueBytes = 16;
    if (const auto* fixed = dynamic_cast<const arrow::FixedWidthType*>(type.get())) {
        return std::max<ui64>(1, fixed->bit_width() / 8);
    }
    if (dynamic_cast<const arrow::BaseBinaryType*>(type.get())) {
        ui64 valueBytes = dynamic_cast<const arrow::LargeBinaryType*>(type.get()) ? sizeof(i64) : sizeof(i32);
        if (fill && fill->is_valid) {
            if (const auto* binary = dynamic_cast<const arrow::BaseBinaryScalar*>(fill.get()); binary && binary->value) {
                valueBytes += binary->value->size();
            }
        }
        return valueBytes;
    }
    YDB_LOG_WARN("",
        {"event", "absent_column_value_bytes_unknown_type"},
        {"type", type->ToString()});
    return UnknownTypeValueBytes;
}

ui32 ISnapshotSchema::GetAbsentColumnChunkRecords(
    const std::shared_ptr<arrow::DataType>& type, const std::shared_ptr<arrow::Scalar>& fill, const ui32 recordsCount) {
    static constexpr ui64 MaxChunkBytes = 1 << 20;
    static constexpr ui64 MaxChunksCount = (ui64)std::numeric_limits<ui16>::max() + 1;
    const ui64 valueBytes = GetAbsentColumnValueBytes(type, fill);
    const ui64 minChunkRecords = (recordsCount + MaxChunksCount - 1) / MaxChunksCount;
    return std::max<ui64>({ 1, minChunkRecords, std::min<ui64>(recordsCount, MaxChunkBytes / std::max<ui64>(1, valueBytes)) });
}

std::vector<std::shared_ptr<NArrow::NAccessor::IChunkedArray>> ISnapshotSchema::BuildAbsentColumnChunks(
    const std::shared_ptr<arrow::DataType>& type, const std::shared_ptr<arrow::Scalar>& fill, const ui32 recordsCount) {
    std::vector<std::shared_ptr<NArrow::NAccessor::IChunkedArray>> result;
    if (!recordsCount) {
        return result;
    }
    const ui32 chunkRecords = GetAbsentColumnChunkRecords(type, fill, recordsCount);
    const auto full = NArrow::TThreadSimpleArraysCache::Get(type, fill, chunkRecords);
    for (ui32 pos = 0; pos < recordsCount; pos += chunkRecords) {
        const ui32 count = std::min(chunkRecords, recordsCount - pos);
        result.emplace_back(std::make_shared<NArrow::NAccessor::TTrivialArray>(count == chunkRecords ? full : full->Slice(0, count)));
    }
    return result;
}

std::shared_ptr<NArrow::NAccessor::IChunkedArray> ISnapshotSchema::BuildAbsentColumnArray(
    const std::shared_ptr<arrow::DataType>& type, const std::shared_ptr<arrow::Scalar>& fill, const ui32 recordsCount) {
    auto chunks = BuildAbsentColumnChunks(type, fill, recordsCount);
    if (chunks.size() == 1) {
        return chunks.front();
    }
    return std::make_shared<NArrow::NAccessor::TCompositeChunkedArray>(std::move(chunks), recordsCount, type);
}

TConclusion<std::vector<std::shared_ptr<IPortionDataChunk>>> ISnapshotSchema::BuildAbsentColumnPortionChunks(
    const TIndexInfo& indexInfo, const ui32 columnId, const std::shared_ptr<arrow::Scalar>& fill, const ui32 recordsCount) {
    const auto loader = indexInfo.GetColumnLoaderVerified(columnId);
    const auto& features = indexInfo.GetColumnFeaturesVerified(columnId);
    THashMap<ui32, std::pair<std::shared_ptr<NArrow::NAccessor::IChunkedArray>, NArrow::NAccessor::TBlobWithAdditionalAccessorData>>
        serializedBySize;
    std::vector<std::shared_ptr<IPortionDataChunk>> result;
    ui16 chunkIdx = 0;
    for (auto&& chunk : BuildAbsentColumnChunks(features.GetArrowField()->type(), fill, recordsCount)) {
        auto it = serializedBySize.find(chunk->GetRecordsCount());
        if (it == serializedBySize.end()) {
            const auto loadContext = loader->BuildAccessorContext(chunk->GetRecordsCount());
            auto constructed = loader->GetAccessorConstructor()->Construct(chunk, loadContext);
            if (constructed.IsFail()) {
                return TConclusionStatus::Fail(constructed.GetErrorMessage());
            }
            auto blobAndMeta = loader->GetAccessorConstructor()->SerializeToBlobAndMeta(*constructed, loadContext);
            it = serializedBySize.emplace(chunk->GetRecordsCount(), std::make_pair(*constructed, std::move(blobAndMeta))).first;
        }
        result.emplace_back(std::make_shared<NChunks::TChunkPreparation>(
            it->second.second.Blob, it->second.first, TChunkAddress(columnId, chunkIdx++), features, it->second.second.Meta));
    }
    return result;
}

bool ISnapshotSchema::IsSpecialColumnId(const ui32 columnId) const {
    return GetIndexInfo().IsSpecialColumn(columnId);
}

std::set<ui32> ISnapshotSchema::GetColumnsWithDifferentDefaults(
    const THashMap<ui64, ISnapshotSchema::TPtr>& schemas, const ISnapshotSchema::TPtr& targetSchema) {
    std::set<ui32> result;
    if (!targetSchema) {
        return result;
    }
    for (auto&& columnId : targetSchema->GetIndexInfo().GetColumnIds(false)) {
        const auto resultFill = GetAbsentColumnFill(*targetSchema, *targetSchema, columnId);
        for (auto& [_, blobSchema] : schemas) {
            const auto inputFill = GetAbsentColumnFill(*blobSchema, *targetSchema, columnId);
            if (!NArrow::ScalarIdenticalNullable(inputFill, resultFill)) {
                result.emplace(columnId);
                break;
            }
        }
    }
    return result;
}

class TSchemaIterator {
private:
    std::vector<std::shared_ptr<arrow::Field>> Fields;
    std::vector<std::shared_ptr<arrow::Field>>::const_iterator Current;

public:
    bool IsValid() const {
        return Current != Fields.end();
    }

    const std::shared_ptr<arrow::Field>& GetValue() const {
        YDB_LOG_VERIFY(IsValid());
        return *Current;
    }
};

TConclusion<TWritePortionInfoWithBlobsResult> ISnapshotSchema::PrepareForWrite(const ISnapshotSchema::TPtr& selfPtr,
    const TInternalPathId pathId, const std::shared_ptr<arrow::RecordBatch>& incomingBatch, const NEvWrite::EModificationType mType,
    const std::shared_ptr<IStoragesManager>& storagesManager, const std::shared_ptr<NColumnShard::TSplitterCounters>& splitterCounters,
    TWriteBlobPrepareStats* prepareStats) const {
    YDB_LOG_VERIFY(incomingBatch->num_rows());
    const TMonotonic dataStart = TMonotonic::Now();
    auto itIncoming = incomingBatch->schema()->fields().begin();
    auto itIncomingEnd = incomingBatch->schema()->fields().end();
    auto itIndex = GetIndexInfo().ArrowSchema().begin();
    auto itIndexEnd = GetIndexInfo().ArrowSchema().end();
    THashMap<ui32, std::vector<std::shared_ptr<IPortionDataChunk>>> chunks;

    std::shared_ptr<TDefaultSchemaDetails> schemaDetails(
        new TDefaultSchemaDetails(selfPtr, std::make_shared<NArrow::NSplitter::TSerializationStats>()));

    while (itIncoming != itIncomingEnd && itIndex != itIndexEnd) {
        if ((*itIncoming)->name() == (*itIndex)->name()) {
            const ui32 incomingIndex = itIncoming - incomingBatch->schema()->fields().begin();
            const ui32 columnIndex = itIndex - GetIndexInfo().ArrowSchema().begin();
            const ui32 columnId = GetIndexInfo().GetColumnIdByIndexVerified(columnIndex);
            auto loader = GetIndexInfo().GetColumnLoaderVerified(columnId);
            const auto& columnFeatures = GetIndexInfo().GetColumnFeaturesVerified(columnId);
            const auto& accessorConstructor = loader->GetAccessorConstructor();
            const auto incomingColumn = incomingBatch->column(incomingIndex);
            auto accessor = std::make_shared<NArrow::NAccessor::TTrivialArray>(incomingColumn);

            TConclusion<std::shared_ptr<NArrow::NAccessor::IChunkedArray>> arrToWrite =
                accessorConstructor->Construct(accessor, loader->BuildAccessorContext(accessor->GetRecordsCount()));
            if (arrToWrite.IsFail()) {
                YDB_LOG_ERROR("",
                    {"event", "cannot build accessor"},
                    {"reason", arrToWrite.GetErrorMessage()});
                return arrToWrite;
            }

            const auto loadContext = loader->BuildAccessorContext(accessor->GetRecordsCount());
            // Every accessor reports its own metadata (empty for those with nothing to persist), so
            // the write path is uniform - no need to special-case dictionary encoding here.
            auto blobAndMeta = accessorConstructor->SerializeToBlobAndMeta(*arrToWrite, loadContext);
            std::vector<std::shared_ptr<IPortionDataChunk>> columnChunks = { std::make_shared<NChunks::TChunkPreparation>(
                std::move(blobAndMeta.Blob), *arrToWrite, TChunkAddress(columnId, 0), columnFeatures, std::move(blobAndMeta.Meta)) };
            YDB_LOG_VERIFY(chunks.emplace(columnId, std::move(columnChunks)).second);
            ++itIncoming;
        }
        ++itIndex;
    }
    YDB_LOG_VERIFY(itIncoming == itIncomingEnd);

    TGeneralSerializedSlice slice(chunks, schemaDetails, splitterCounters);
    const auto groups = NSplitter::TEntityGroups(
        NYDBTest::TControllers::GetColumnShardController()->GetBlobSplitSettings(), NBlobOperations::TGlobal::DefaultStorageId);
    const ui64 totalBlobBytes = slice.GetPackedSize();
    THashMap<ui32, std::shared_ptr<IPortionDataChunk>> inplaceChunks;
    std::vector<TSplittedBlob> blobs;
    const bool buildIndexes =
        GetIndexInfo().GetInsertOptions().ShouldBuildIndexesOnInsert(mType, totalBlobBytes) && GetIndexInfo().GetIndexes().size();
    if (buildIndexes) {
        if (prepareStats) {
            prepareStats->DataDuration = TMonotonic::Now() - dataStart;
            prepareStats->DataBytes = totalBlobBytes;
        }
        const TMonotonic indexStart = TMonotonic::Now();
        auto dataWithSecondaryConclusion = GetIndexInfo().AppendIndexes(
            slice.GetPortionChunksToHash(), storagesManager, slice.GetRecordsCount(), IStoragesManager::DefaultStorageId);
        if (dataWithSecondaryConclusion.IsFail()) {
            if (prepareStats) {
                prepareStats->IndexDuration = TMonotonic::Now() - indexStart;
            }
            return dataWithSecondaryConclusion;
        }
        auto secondaryResult = dataWithSecondaryConclusion.DetachResult();
        inplaceChunks = secondaryResult.DetachSecondaryInplaceData();
        TGeneralSerializedSlice sliceWithIndexes(secondaryResult.GetExternalData(), schemaDetails, splitterCounters);
        const ui64 indexedPackedSize = sliceWithIndexes.GetPackedSize();
        const bool grouped = sliceWithIndexes.GroupBlobs(blobs, groups);
        if (prepareStats) {
            prepareStats->IndexDuration = TMonotonic::Now() - indexStart;
            prepareStats->IndexBytes = indexedPackedSize > totalBlobBytes ? indexedPackedSize - totalBlobBytes : 0;
            for (auto&& [_, chunk] : inplaceChunks) {
                prepareStats->IndexBytes += chunk->GetPackedSize();
            }
        }
        if (!grouped) {
            return TConclusionStatus::Fail("cannot split data for appropriate blobs size");
        }
    } else {
        const bool grouped = slice.GroupBlobs(blobs, groups);
        if (prepareStats) {
            prepareStats->DataDuration = TMonotonic::Now() - dataStart;
            prepareStats->DataBytes = totalBlobBytes;
        }
        if (!grouped) {
            return TConclusionStatus::Fail("cannot split data for appropriate blobs size");
        }
    }
    auto constructor = TWritePortionInfoWithBlobsConstructor::BuildByBlobs(
        std::move(blobs), std::move(inplaceChunks), pathId, GetVersion(), GetSnapshot(), storagesManager, EPortionType::Written, GetIndexInfo());

    NArrow::TFirstLastSpecialKeys primaryKeys(slice.GetFirstLastPKBatch(GetIndexInfo().GetReplaceKey()));
    const ui32 deletionsCount = (mType == NEvWrite::EModificationType::Delete) ? incomingBatch->num_rows() : 0;
    constructor.GetPortionConstructor().MutablePortionConstructor().AddMetadata(*this, deletionsCount, primaryKeys, std::nullopt);
    constructor.GetPortionConstructor().MutablePortionConstructor().MutableMeta().SetTierName(IStoragesManager::DefaultStorageId);
    constructor.GetPortionConstructor().MutablePortionConstructor().MutableMeta().SetCompactionLevel(0);
    return TWritePortionInfoWithBlobsResult(std::move(constructor));
}

ui32 ISnapshotSchema::GetIndexesCount() const {
    return GetIndexInfo().GetIndexes().size();
}

NIndexes::TIndexMetaContainer ISnapshotSchema::GetIndexVerified(const ui32 indexId) const {
    return GetIndexInfo().GetIndexVerified(indexId);
}

NIndexes::TIndexMetaContainer ISnapshotSchema::GetIndexOptional(const ui32 indexId) const {
    return GetIndexInfo().GetIndexOptional(indexId);
}

}   // namespace NKikimr::NOlap
