#pragma once
#include "extractor/abstract.h"

#include <ydb/core/tx/columnshard/engines/scheme/abstract/index_info.h>
#include <ydb/core/tx/columnshard/engines/scheme/indexes/abstract/meta.h>
#include <ydb/core/tx/columnshard/splitter/abstract/chunks.h>

namespace NKikimr::NOlap::NIndexes {

class TIndexByColumns: public IIndexMeta {
private:
    using TBase = IIndexMeta;
    std::shared_ptr<NArrow::NSerialization::ISerializer> Serializer;
    TReadDataExtractorContainer DataExtractor;
    std::set<ui32> ColumnIds;

protected:
    const TReadDataExtractorContainer& GetDataExtractor() const {
        return DataExtractor;
    }

    TReadDataExtractorContainer& MutableDataExtractor() {
        return DataExtractor;
    }

    virtual std::vector<std::shared_ptr<NChunks::TPortionIndexChunk>> DoBuildIndexImpl(
        TChunkedBatchReader& reader, const ui32 recordsCount) const = 0;

    // Index payload for rows that hold no value of the indexed column (the column was added to the table after the
    // rows were written and has no default). Every index class has its own binary format, so the payload must be
    // what the class's own reader accepts for "no values". Bit-set filters are all-zero bits: the single zero byte.
    virtual TString DoBuildAbsentColumnIndexData(const ui32 /*columnId*/, const TIndexInfo& /*indexInfo*/) const {
        return TString(1, '\0');
    }

    virtual TConclusion<std::vector<std::shared_ptr<NChunks::TPortionIndexChunk>>> DoBuildIndexOptional(
        const THashMap<ui32, std::vector<std::shared_ptr<IPortionDataChunk>>>& data, const ui32 recordsCount,
        const TIndexInfo& indexInfo) const override final;
    virtual TConclusionStatus DoDeserializeFromProto(const NKikimrSchemeOp::TOlapIndexDescription& proto) override;

    TConclusionStatus CheckSameColumnsForModification(const IIndexMeta& newMeta) const;

public:
    TConclusionStatus ValidateForSchema(const NSchemeShard::TOlapSchema& schema) const override;

    void AddColumnId(const ui32 columnId) {
        YDB_LOG_VERIFY(ColumnIds.emplace(columnId).second);
        YDB_LOG_VERIFY(ColumnIds.size() == 1);
    }

    ui32 GetColumnId() const {
        YDB_LOG_VERIFY(ColumnIds.size() == 1,
            {"size", ColumnIds.size()});
        return *ColumnIds.begin();
    }

    std::optional<ui32> GetSingleColumnId() const override {
        if (ColumnIds.size() == 1) {
            return *ColumnIds.begin();
        }

        return std::nullopt;
    }

    const std::set<ui32>& GetColumnIds() const {
        return ColumnIds;
    }

    TIndexByColumns() = default;
    TIndexByColumns(const ui32 indexId, const TString& indexName, const ui32 columnId, const TString& storageId,
        const bool inheritPortionStorage, const TReadDataExtractorContainer& extractor);
};

}   // namespace NKikimr::NOlap::NIndexes
