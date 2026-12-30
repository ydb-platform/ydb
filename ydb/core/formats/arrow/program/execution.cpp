#include "execution.h"

#include <ydb/core/formats/arrow/accessor/common/chunk_data.h>
#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/accessor/plain/constructor.h>
#include <ydb/core/formats/arrow/serializer/native.h>

#include <ydb/library/formats/arrow/simple_arrays_cache.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NSSA {

TConclusion<std::shared_ptr<IFetchLogic>> IDataSource::StartFetchHeader(
    const TProcessorContext& context, const TFetchHeaderContext& fetchContext) {
    auto applied = DoApplyPendingFetcher(context, fetchContext.GetColumnId());
    if (applied.IsFail()) {
        return applied;
    }
    if (context.GetResources().GetAccessorOptional(fetchContext.GetColumnId())) {
        return std::shared_ptr<IFetchLogic>();
    }
    return DoStartFetchHeader(context, fetchContext);
}

TConclusion<std::shared_ptr<IFetchLogic>> IDataSource::StartFetchData(const TProcessorContext& context, const TDataAddress& addr) {
    auto applied = DoApplyPendingFetcher(context, addr.GetColumnId());
    if (applied.IsFail()) {
        return applied;
    }
    auto acc = context.GetResources().GetAccessorOptional(addr.GetColumnId());
    THashSet<NAccessor::NSubColumns::TCanonicalSubColumnName> subColumnsToFetch;
    for (auto&& sc : addr.GetSubColumnNames(true)) {
        if (!acc || !acc->HasSubColumnData(sc.GetValue())) {
            if (!sc && acc) {
                context.MutableResources().Remove(addr.GetColumnId());
            }
            subColumnsToFetch.emplace(sc);
        }
    }
    if (subColumnsToFetch.empty()) {
        return std::shared_ptr<IFetchLogic>();
    }
    return DoStartFetchData(context, addr.SelectSubColumns(subColumnsToFetch));
}

TConclusionStatus TSimpleDataSource::DoAssembleAccessor(
    const TProcessorContext& context, const ui32 columnId, const TString& subColumnName) {
    auto itBlob = Blobs.find(TBlobAddress(columnId, subColumnName));
<<<<<<< HEAD
    AFL_VERIFY(itBlob != Blobs.end());
    auto it = Info.find(columnId);
    AFL_VERIFY(it != Info.end());
=======
    YDB_LOG_VERIFY_OR_THROW(itBlob != Blobs.end());
    auto it = Info.find(columnId);
    YDB_LOG_VERIFY_OR_THROW(it != Info.end());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    const auto cData = it->second;
    Info.erase(it);
    if (itBlob->second.empty()) {
        context.MutableResources().AddVerified(
            columnId, std::make_shared<NAccessor::TTrivialArray>(NArrow::TThreadSimpleArraysCache::GetNull(cData.GetColumnType(), 0)), true);
    } else {
        context.MutableResources().AddVerified(
            columnId, NAccessor::NPlain::TConstructor().DeserializeFromString(itBlob->second, cData).DetachResult(), true);
    }
    return TConclusionStatus::Success();
}

void TSimpleDataSource::AddBlob(const ui32 columnId, const TString& subColumnName, const std::shared_ptr<arrow::Array>& data) {
    if (!data->length()) {
        Blobs.emplace(TBlobAddress(columnId, subColumnName), "");
        NAccessor::TChunkConstructionData cData(1, nullptr, data->type(), std::make_shared<NSerialization::TNativeSerializer>());
<<<<<<< HEAD
        AFL_VERIFY(Info.emplace(columnId, cData).second);
        return;
    }
    NAccessor::TChunkConstructionData cData(data->length(), nullptr, data->type(), std::make_shared<NSerialization::TNativeSerializer>());
    AFL_VERIFY(Info.emplace(columnId, cData).second);
=======
        YDB_LOG_VERIFY_OR_THROW(Info.emplace(columnId, cData).second);
        return;
    }
    NAccessor::TChunkConstructionData cData(data->length(), nullptr, data->type(), std::make_shared<NSerialization::TNativeSerializer>());
    YDB_LOG_VERIFY_OR_THROW(Info.emplace(columnId, cData).second);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    Blobs.emplace(TBlobAddress(columnId, subColumnName),
        NAccessor::NPlain::TConstructor().SerializeToBlobAndMeta(std::make_shared<NAccessor::TTrivialArray>(data), cData).Blob);
}

}   // namespace NKikimr::NArrow::NSSA
