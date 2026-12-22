#pragma once
#include <ydb/core/formats/arrow/program/abstract.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>

namespace NKikimr::NOlap::NReader::NCommon {

class TIndexColumnResolver: public NArrow::NSSA::IColumnResolver {
    const NOlap::TIndexInfo& IndexInfo;

public:
    explicit TIndexColumnResolver(const NOlap::TIndexInfo& indexInfo)
        : IndexInfo(indexInfo)
    {
    }

    virtual std::optional<ui32> GetColumnIdOptional(const TString& name) const override {
        return IndexInfo.GetColumnIdOptional(name);
    }

    TString GetColumnName(ui32 id, bool required) const override {
        return IndexInfo.GetColumnName(id, required);
    }

<<<<<<< HEAD
=======
    bool IsColumnNotNull(ui32 id) const override {
        return IndexInfo.HasColumnId(id) && !IndexInfo.IsNullableVerified(id);
    }

    std::optional<ui32> GetBloomNgramSize(const ui32 columnId, const bool caseSensitive) const override {
        return IndexInfo.GetBloomNgramSize(columnId, caseSensitive);
    }

>>>>>>> c499e1fa31b ([YDBBUGS-1479] Use index checks only when false and null are equivalent for its consumer. (#63740))
    NArrow::NSSA::TColumnInfo GetDefaultColumn() const override {
        return NArrow::NSSA::TColumnInfo::Original((ui32)NOlap::TIndexInfo::ESpecialColumn::PLAN_STEP, NOlap::TIndexInfo::SPEC_COL_PLAN_STEP);
    }
};

}   // namespace NKikimr::NOlap::NReader::NCommon
