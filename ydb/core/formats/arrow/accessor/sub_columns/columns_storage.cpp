#include "columns_storage.h"

#include <ydb/core/formats/arrow/container/filterable/filterable.h>
#include <ydb/core/formats/arrow/filter/filter.h>

#include <yql/essentials/types/binary_json/read.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {
TColumnsData TColumnsData::Slice(const ui32 offset, const ui32 count) const {
    auto records = Records->Slice(offset, count);
    if (records.GetRecordsCount()) {
        TDictStats::TBuilder builder;
        ui32 idx = 0;
        std::vector<ui32> indexesToRemove;
        for (auto&& i : records.GetColumns()) {
            YDB_LOG_VERIFY(Stats.GetColumnName(idx) == records.GetSchema()->field(idx)->name());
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
            YDB_LOG_VERIFY(Stats.GetColumnName(idx) == records->GetSchema()->field(idx)->name());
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
        {
            // GlobalChunkedArray->GetChunk() would deserialize a lazy key a second time.
            const auto localData =
                FullArrayAddress->GetArray()->GetLocalData(std::nullopt, FullArrayAddress->GetAddress().GetLocalIndex(CurrentIndex));
            auto chain = FullArrayAddress->GetAddress();
            chain.Add(localData.GetAddress());
            ChunkAddress = IChunkedArray::TFullDataAddress(localData.GetArray(), std::move(chain));
        }
        const ui32 localIndex = ChunkAddress->GetAddress().GetLocalIndex(CurrentIndex);
        CurrentData = ChunkAddress->GetArray().get();
        if (FullArrayAddress->GetArray()->GetType() == IChunkedArray::EType::Array) {
            if (IsCurrentNull()) {
                Next();
            }
            break;
        } else if (FullArrayAddress->GetArray()->GetType() == IChunkedArray::EType::SparsedArray) {
            YDB_LOG_VERIFY(localIndex < ChunkAddress->GetArray()->length(),
                {"localIndex", localIndex},
                {"currentArrayLength", ChunkAddress->GetArray()->length()},
                {"currentArray", ChunkAddress->GetArray()->ToString()});
            if (ChunkAddress->GetArray()->IsNull(localIndex) &&
                std::static_pointer_cast<TSparsedArray>(FullArrayAddress->GetArray())->GetDefaultValue() == nullptr) {
                CurrentIndex = ChunkAddress->GetAddress().GetGlobalFinishPosition();
            } else {
                break;
            }
        } else {
            YDB_LOG_VERIFY(false,
                {"type", FullArrayAddress->GetArray()->GetType()});
        }
    }
    YDB_LOG_VERIFY(CurrentIndex <= GlobalChunkedArray->GetRecordsCount(),
        {"index", CurrentIndex},
        {"count", GlobalChunkedArray->GetRecordsCount()});
}

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
