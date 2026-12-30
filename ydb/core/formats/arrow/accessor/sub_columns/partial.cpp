#include "constructor.h"
#include "partial.h"
#include <ydb/library/conclusion/verify/verify.h>

#include <ydb/core/formats/arrow/accessor/plain/accessor.h>

#include <ydb/library/formats/arrow/simple_arrays_cache.h>

namespace NKikimr::NArrow::NAccessor {

void TSubColumnsPartialArray::InitOthers(const TString& blob, const TChunkConstructionData& externalInfo,
    const std::shared_ptr<NArrow::TColumnFilter>& applyFilter, const bool deserialize) {
<<<<<<< HEAD
    AFL_VERIFY(!OthersData);
=======
    YDB_LOG_VERIFY_OR_THROW(!OthersData);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    auto container = NSubColumns::TConstructor::BuildOthersContainer(blob, Header.GetAddressesProto(), externalInfo, deserialize);
    OthersData = NSubColumns::TOthersData(Header.GetOtherStats(), container.DetachResult());
    if (applyFilter) {
        OthersData = OthersData->ApplyFilter(*applyFilter, Settings);
    }
    StoreOthersString = blob;
}

TConclusion<std::shared_ptr<NSubColumns::TJsonPathAccessor>> TSubColumnsPartialArray::GetPathAccessor(const std::string_view svPath, const ui32 recordsCount) const {
    auto jsonPathAccessorTrie = std::make_shared<NKikimr::NArrow::NAccessor::NSubColumns::TJsonPathAccessorTrie>();
    auto headerStats = Header.GetColumnStats();
    for (ui32 i = 0; i < headerStats.GetDataNamesCount(); ++i) {
        if (PartialColumnsData.HasColumn(i)) {
            auto insertResult = jsonPathAccessorTrie->Insert(
                NSubColumns::ToJsonPath(headerStats.GetColumnName(i)), PartialColumnsData.GetAccessorVerified(i), headerStats.GetValueType(i));
            AFL_VERIFY(insertResult.IsSuccess())("error", insertResult.GetErrorMessage());
        }
    }

    auto accessorResult = jsonPathAccessorTrie->GetAccessor(svPath);
    if (accessorResult.IsSuccess() && accessorResult.GetResult()->IsValid()) {
        return accessorResult;
    }

    if (OthersData) {
        return OthersData->GetPathAccessor(svPath, recordsCount);
    }
<<<<<<< HEAD

    AFL_VERIFY(!Header.GetOtherStats().GetKeyIndexOptional(svPath));
    return std::make_shared<NSubColumns::TJsonPathAccessor>(
        std::make_shared<TTrivialArray>(TThreadSimpleArraysCache::GetNull(arrow::binary(), recordsCount)), TString{},
        NSubColumns::EValueType::BinaryJson);
=======
    auto headerColumnsResult = Header.GetColumnStats().ResolvePath(parsedPath);
    if (headerColumnsResult.IsFail()) {
        return TConclusionStatus::Fail(headerColumnsResult.GetErrorMessage());
    }
    auto headerOthersResult = Header.GetOtherStats().ResolvePath(parsedPath);
    if (headerOthersResult.IsFail()) {
        return TConclusionStatus::Fail(headerOthersResult.GetErrorMessage());
    }
    // A matching path must be loaded before accessor creation.
    // Fetch planning and lookup use the same canonical path resolution.
    YDB_LOG_VERIFY_OR_THROW(!headerColumnsResult.DetachResult());
    YDB_LOG_VERIFY_OR_THROW(!headerOthersResult.DetachResult());
    return NSubColumns::TOthersData::BuildEmptyPathAccessor(recordsCount);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
}

}   // namespace NKikimr::NArrow::NAccessor
