#include "datashard_direct_upload.h"

namespace NKikimr {
namespace NDataShard {

TDirectTxUpload::TDirectTxUpload(TEvDataShard::TEvUploadRowsRequest::TPtr& ev,
        std::optional<TIndexBuildUploadTarget> indexBuildUploadTarget)
    : TCommonUploadOps(ev, true, !ev->Get()->Record.GetDisableChangeCollection())
    , IndexBuildUploadTarget(indexBuildUploadTarget)
{
}

bool TDirectTxUpload::Execute(TDataShard* self, TTransactionContext& txc,
        const TRowVersion& mvccVersion, ui64 globalTxId,
        absl::flat_hash_set<ui64>& volatileReadDependencies)
{
    return TCommonUploadOps::Execute(self, txc, mvccVersion, globalTxId,
            &volatileReadDependencies, IndexBuildUploadTarget);
}

TDirectTxResult TDirectTxUpload::GetResult(TDataShard* self) {
    TDirectTxResult res;
    TCommonUploadOps::GetResult(self, res.Target, res.Event, res.Cookie);
    return res;
}

TVector<IDataShardChangeCollector::TChange> TDirectTxUpload::GetCollectedChanges() const {
    return TCommonUploadOps::GetCollectedChanges();
}

} // NDataShard
} // NKikimr
