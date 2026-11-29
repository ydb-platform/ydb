#pragma once

#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>
#include <ydb/core/formats/arrow/accessor/common/const.h>
#include <ydb/core/formats/arrow/accessor/dictionary/accessor.h>
#include <ydb/core/formats/arrow/accessor/sparsed/accessor.h>
#include <ydb/core/tx/columnshard/engines/changes/compaction/abstract/merger.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/column.h>

namespace NKikimr::NOlap::NCompaction::NDictionary {

class TIterator: public IColumnMerger::TBaseIterator<NArrow::NAccessor::TDictionaryArray> {
private:
    using TBase = IColumnMerger::TBaseIterator<NArrow::NAccessor::TDictionaryArray>;
    std::optional<arrow::Type::type> CurrentRecordsType;

    virtual void OnInitArray(const std::shared_ptr<NArrow::NAccessor::TDictionaryArray>& arr) override {
        CurrentRecordsType = arr->GetPositions()->type()->id();
    }

public:
    arrow::Type::type GetCurrentRecordsType() const {
        YDB_LOG_VERIFY(!!CurrentRecordsType);
        return *CurrentRecordsType;
    }

    using TBase::TBase;
};

class TMerger: public IColumnMerger {
private:
    using TBase = IColumnMerger;

    static inline auto Registrator = TFactory::TRegistrator<TMerger>(NArrow::NAccessor::TGlobalConst::DictionaryAccessorName);

    // RemapIndexes[input] concatenates every chunk dictionary of that input.
    // A stored index is local to its chunk, so lookup adds IndexOffset of the chunk that owns the record.
    struct TChunkRemapRange {
        ui32 RecordStart = 0;
        ui32 RecordFinish = 0;
        ui32 IndexOffset = 0;
    };

    std::vector<TIterator> Iterators;
    std::vector<std::vector<ui32>> RemapIndexes;
    std::vector<std::vector<TChunkRemapRange>> ChunkRemapRanges;

    ui32 GetChunkRemapOffset(const ui32 inputIdx, const ui32 recordIdx) const;
    std::shared_ptr<arrow::Array> ArrayVariantsFull;
    std::optional<ui32> NullIndex;

    void EnsureDictionaryNullMarked(std::vector<bool>& mask, ui32& maskSize);

    virtual void DoStart(const std::vector<std::shared_ptr<NArrow::NAccessor::IChunkedArray>>& input, TMergingContext& mergeContext) override;
    virtual TColumnPortionResult DoExecute(const TChunkMergeContext& context, TMergingContext& mergeContext) override;

public:
    using TBase::TBase;
};

}   // namespace NKikimr::NOlap::NCompaction::NDictionary
