#include "columns_storage.h"

#include <ydb/core/formats/arrow/container/filterable/filterable.h>
#include <ydb/core/formats/arrow/filter/filter.h>

#include <yql/essentials/types/binary_json/read.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {
TColumnsData TColumnsData::Slice(const ui32 offset, const ui32 count) const {
    auto records = Records->Slice(offset, count);
    if (records.GetRecordsCount()) {
        TDictStats::TBuilder builder;
        ui32 idx = 0;
        std::vector<ui32> indexesToRemove;
        for (auto&& i : records.GetColumns()) {
<<<<<<< HEAD
            AFL_VERIFY(Stats.GetColumnName(idx) == records.GetSchema()->field(idx)->name());
=======
            YDB_LOG_VERIFY_OR_THROW(Stats.GetColumnName(idx) == records.GetSchema()->field(idx)->name());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            if (i->GetRecordsCount() > i->GetNullsCount()) {
                builder.Add(Stats.GetColumnName(idx), i->GetRecordsCount() - i->GetNullsCount(), i->GetValueRawBytes(), i->GetType(),
                    Stats.GetValueType(idx));
            } else {
                indexesToRemove.emplace_back(idx);
            }
            ++idx;
        }
        records.DeleteFieldsByIndex(indexesToRemove);
        return TColumnsData(builder.Finish(), std::make_shared<TGeneralContainer>(std::move(records)));
    } else {
        return TColumnsData(TDictStats::BuildEmpty(), std::make_shared<TGeneralContainer>(0));
    }
}

TColumnsData TColumnsData::ApplyFilter(const TColumnFilter& filter) const {
    if (!Stats.GetColumnsCount()) {
        return *this;
    }
    auto records = NArrow::ApplyFilter(filter, Records);
    if (records->GetRecordsCount()) {
        TDictStats::TBuilder builder;
        ui32 idx = 0;
        std::vector<ui32> indexesToRemove;
        for (auto&& i : records->GetColumns()) {
<<<<<<< HEAD
            AFL_VERIFY(Stats.GetColumnName(idx) == records->GetSchema()->field(idx)->name());
=======
            YDB_LOG_VERIFY_OR_THROW(Stats.GetColumnName(idx) == records->GetSchema()->field(idx)->name());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            if (i->GetRecordsCount() > i->GetNullsCount()) {
                builder.Add(Stats.GetColumnName(idx), i->GetRecordsCount() - i->GetNullsCount(), i->GetValueRawBytes(), i->GetType(),
                    Stats.GetValueType(idx));
            } else {
                indexesToRemove.emplace_back(idx);
            }
            ++idx;
        }
        records->DeleteFieldsByIndex(indexesToRemove);
        return TColumnsData(builder.Finish(), std::move(records));

    } else {
        return TColumnsData(TDictStats::BuildEmpty(), std::make_shared<TGeneralContainer>(0));
    }
}

void TColumnsData::TIterator::InitArrays() {
    while (CurrentIndex < GlobalChunkedArray->GetRecordsCount()) {
        if (!FullArrayAddress || !FullArrayAddress->GetAddress().Contains(CurrentIndex)) {
            FullArrayAddress = GlobalChunkedArray->GetArray(FullArrayAddress, CurrentIndex, GlobalChunkedArray);
            ChunkAddress = std::nullopt;
        }
        if (FullArrayAddress->GetArray()->GetType() == IChunkedArray::EType::Dictionary) {
            CurrentData = static_cast<const TDictionaryArray*>(FullArrayAddress->GetArray().get());
            if (IsCurrentNull()) {
                Next();
            }
            break;
        }
        ChunkAddress = GlobalChunkedArray->GetChunk(ChunkAddress, CurrentIndex);
        const ui32 localIndex = ChunkAddress->GetAddress().GetLocalIndex(CurrentIndex);
        CurrentData = ChunkAddress->GetArray().get();
        if (FullArrayAddress->GetArray()->GetType() == IChunkedArray::EType::Array) {
            if (IsCurrentNull()) {
                Next();
            }
            break;
        } else if (FullArrayAddress->GetArray()->GetType() == IChunkedArray::EType::SparsedArray) {
<<<<<<< HEAD
            AFL_VERIFY(localIndex < ChunkAddress->GetArray()->length())
                ("localIndex", localIndex)
                ("CurrentArray->length()", ChunkAddress->GetArray()->length())
                ("CurrentArray", ChunkAddress->GetArray()->ToString());
=======
            YDB_LOG_VERIFY_OR_THROW(localIndex < ChunkAddress->GetArray()->length(),
                {"localIndex", localIndex},
                {"currentArrayLength", ChunkAddress->GetArray()->length()},
                {"currentArray", ChunkAddress->GetArray()->ToString()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            if (ChunkAddress->GetArray()->IsNull(localIndex) &&
                std::static_pointer_cast<TSparsedArray>(FullArrayAddress->GetArray())->GetDefaultValue() == nullptr) {
                CurrentIndex = ChunkAddress->GetAddress().GetGlobalFinishPosition();
            } else {
                break;
            }
        } else {
<<<<<<< HEAD
            AFL_VERIFY(false)("type", FullArrayAddress->GetArray()->GetType());
        }
    }
    AFL_VERIFY(CurrentIndex <= GlobalChunkedArray->GetRecordsCount())("index", CurrentIndex)("count", GlobalChunkedArray->GetRecordsCount());
=======
            YDB_LOG_VERIFY_OR_THROW(false,
                {"type", FullArrayAddress->GetArray()->GetType()});
        }
    }
    YDB_LOG_VERIFY_OR_THROW(CurrentIndex <= GlobalChunkedArray->GetRecordsCount(),
        {"index", CurrentIndex},
        {"count", GlobalChunkedArray->GetRecordsCount()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
}

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
