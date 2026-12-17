#include "utils.h"

#include <ydb/core/persqueue/public/mlp/mlp.h>


namespace NKikimr::NSQS {

TString ToMessageId(const NPQ::NMLP::TMessageId& messageId, ui64 schemeshardId, ui64 pathId) {
    return TStringBuilder() << "m-" << schemeshardId << "-" << pathId << "-" << messageId.PartitionId << "-" << messageId.Offset;
}

} // namespace NKikimr::NSQS
