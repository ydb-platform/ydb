#include "meta.h"

#include <ydb/core/formats/arrow/accessor/common/const.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/json_value_path.h>
#include <ydb/core/formats/arrow/size_calcer.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/abstract_scheme.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/data.h>
#include <ydb/core/tx/schemeshard/olap/schema/schema.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NOlap::NIndexes {

TConclusion<std::vector<std::shared_ptr<NChunks::TPortionIndexChunk>>> TIndexByColumns::DoBuildIndexOptional(
    const THashMap<ui32, std::vector<std::shared_ptr<IPortionDataChunk>>>& data, const ui32 recordsCount, const TIndexInfo& indexInfo) const {
    YDB_LOG_VERIFY(Serializer);
    YDB_LOG_VERIFY(data.size());
    std::vector<TChunkedColumnReader> columnReaders;
    for (auto&& i : ColumnIds) {
        auto it = data.find(i);
        if (it == data.end()) {
            YDB_LOG_WARN("",
                {"event", "index_data_absent"},
                {"columnId", i},
                {"indexName", GetIndexName()},
                {"indexId", GetIndexId()});
            // The column was added to the table after these rows were written (compaction of old portions).
            const auto fill = indexInfo.GetColumnExternalDefaultValueVerified(i);
            if (fill) {
                auto constChunks = ISnapshotSchema::BuildAbsentColumnPortionChunks(indexInfo, i, fill, recordsCount);
                if (constChunks.IsFail()) {
                    return TConclusionStatus::Fail(constChunks.GetErrorMessage());
                }
                columnReaders.emplace_back(constChunks.DetachResult(), indexInfo.GetColumnLoaderVerified(i));
                continue;
            }
            const TString indexData = DoBuildAbsentColumnIndexData(i, indexInfo);
            return std::vector<std::shared_ptr<NChunks::TPortionIndexChunk>>(
                { std::make_shared<NChunks::TPortionIndexChunk>(TChunkAddress(GetIndexId(), 0), recordsCount, indexData.size(), indexData) });
        }
        columnReaders.emplace_back(it->second, indexInfo.GetColumnLoaderVerified(i));
    }
    TChunkedBatchReader reader(std::move(columnReaders));
    return DoBuildIndexImpl(reader, recordsCount);
}

TConclusionStatus TIndexByColumns::DoDeserializeFromProto(const NKikimrSchemeOp::TOlapIndexDescription& /*proto*/) {
    Serializer = NArrow::NSerialization::TSerializerContainer::GetDefaultSerializer();
    return TConclusionStatus::Success();
}

TConclusionStatus TIndexByColumns::ValidateForSchema(const NSchemeShard::TOlapSchema& schema) const {
    if (ColumnIds.size() != 1) {
        return TConclusionStatus::Fail("Index must reference exactly one column");
    }
    const auto* column = schema.GetColumns().GetById(*ColumnIds.begin());
    if (!column) {
        return TConclusionStatus::Fail(TStringBuilder() << "Unknown index column id: " << *ColumnIds.begin());
    }
    if (!DataExtractor) {
        return TConclusionStatus::Fail("Index data extractor is missing");
    }
    if (DataExtractor.HasSubColumn()) {
        if (column->GetType().GetTypeId() != NScheme::NTypeIds::JsonDocument) {
            return TConclusionStatus::Fail("Sub-column indexes require a JsonDocument column");
        }
        const auto& accessor = column->GetAccessorConstructor();
        if (!accessor || accessor.GetClassName() != NArrow::NAccessor::TGlobalConst::SubColumnsDataAccessorName) {
            return TConclusionStatus::Fail("Sub-column index on '" + column->GetName() + "' requires sub_columns accessor");
        }
        const auto extractorProto = DataExtractor.SerializeToProto();
        const auto& path = extractorProto.GetSubColumn().GetSubColumnName();
        if (auto status = NArrow::NAccessor::NSubColumns::ValidateSubcolumnPath(NArrow::NAccessor::NSubColumns::ToJsonPath(path));
            status.IsFail()) {
            YDB_LOG_ERROR("", {"key", path}, {"error", status.GetErrorMessage()});
            return TConclusionStatus::Fail("Invalid sub_column_name: " + status.GetErrorMessage());
        }
    }
    return TConclusionStatus::Success();
}

TIndexByColumns::TIndexByColumns(const ui32 indexId, const TString& indexName, const ui32 columnId, const TString& storageId,
    const bool inheritPortionStorage, const TReadDataExtractorContainer& extractor)
    : TBase(indexId, indexName, storageId, inheritPortionStorage)
    , DataExtractor(extractor)
    , ColumnIds({ columnId })
{
    Serializer = NArrow::NSerialization::TSerializerContainer::GetDefaultSerializer();
}

NKikimr::TConclusionStatus TIndexByColumns::CheckSameColumnsForModification(const IIndexMeta& newMeta) const {
    const auto* bMeta = dynamic_cast<const TIndexByColumns*>(&newMeta);
    if (!bMeta) {
        return TConclusionStatus::Fail(
            "cannot read meta as appropriate class: " + GetClassName() + ". Meta said that class name is " + newMeta.GetClassName());
    }
    if (bMeta->ColumnIds.size() != 1) {
        return TConclusionStatus::Fail("one column per index is necessary");
    }
    if (bMeta->ColumnIds.size() != ColumnIds.size()) {
        return TConclusionStatus::Fail("columns count is different");
    }
    for (auto&& i : bMeta->ColumnIds) {
        if (!ColumnIds.contains(i)) {
            return TConclusionStatus::Fail("columns set is different or column was recreated in database");
        }
    }
    return TConclusionStatus::Success();
}

}   // namespace NKikimr::NOlap::NIndexes
