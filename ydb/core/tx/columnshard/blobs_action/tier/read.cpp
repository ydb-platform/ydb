#include "object_key.h"
#include "read.h"

namespace NKikimr::NOlap::NBlobOperations::NTier {

void TReadingAction::DoStartReading(THashSet<TBlobRange>&& ranges) {
    for (auto&& r : ranges) {
        DoRetryRead(r);
    }
}

void TReadingAction::DoRetryRead(const TBlobRange& range) {
    auto awsRequest = Aws::S3::Model::GetObjectRequest()
                          .WithKey(TObjectKey(GetStorageId()).Make(range.BlobId.GetLogoBlobId()))
                          .WithRange(TStringBuilder() << "bytes=" << range.Offset << "-" << range.Offset + range.Size - 1);
    auto evPtr = IEventHandle::Downcast<NWrappers::NExternalStorage::TEvGetObjectRequest>(
        IEventHandle::Create(NActors::TActorId(), TActorContext::AsActorContext().SelfID,
            NActors::NewEvent<NWrappers::NExternalStorage::TEvGetObjectRequest>(awsRequest)));
    auto storageOperator = ExternalStorageOperator->Get();
    YDB_LOG_VERIFY(storageOperator);
    storageOperator->Execute(evPtr);
}

}   // namespace NKikimr::NOlap::NBlobOperations::NTier
