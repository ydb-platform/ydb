#include "portions.h"

#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>

namespace NKikimr::NColumnShard {

void TPortionCategoryCounters::AddPortion(const std::shared_ptr<const NOlap::TPortionInfo>& p) {
    RecordsCount->Add(p->GetRecordsCount());
    Count->Add(1);
    BlobBytes->Add(p->GetTotalBlobBytes());
    RawBytes->Add(p->GetTotalRawBytes());
    BlobBytesHistogram->Add(p->GetTotalBlobBytes(), 1);
}

void TPortionCategoryCounters::RemovePortion(const std::shared_ptr<const NOlap::TPortionInfo>& p) {
    RecordsCount->Remove(p->GetRecordsCount());
    Count->Remove(1);
    BlobBytes->Remove(p->GetTotalBlobBytes());
    RawBytes->Remove(p->GetTotalRawBytes());
    BlobBytesHistogram->Sub(p->GetTotalBlobBytes(), 1);
}

}   // namespace NKikimr::NColumnShard

namespace NKikimr::NOlap {

void TSimplePortionsGroupInfo::RemovePortion(const TPortionInfo& p) {
    BlobBytes.Sub(p.GetTotalBlobBytes());
    IndexBlobBytes.Sub(p.GetIndexBlobBytes());
    RawBytes.Sub(p.GetTotalRawBytes());
    Count.Sub(1);
    RecordsCount.Sub(p.GetRecordsCount());
}

void TSimplePortionsGroupInfo::AddPortion(const TPortionInfo& p) {
    BlobBytes.Add(p.GetTotalBlobBytes());
    IndexBlobBytes.Add(p.GetIndexBlobBytes());
    RawBytes.Add(p.GetTotalRawBytes());
    Count.Inc();
    RecordsCount.Add(p.GetRecordsCount());
}

}   // namespace NKikimr::NOlap
