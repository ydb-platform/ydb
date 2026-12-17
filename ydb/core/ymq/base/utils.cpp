#include "utils.h"

#include <ydb/core/persqueue/public/mlp/mlp.h>


namespace NKikimr::NSQS {

TString ToMessageId(const NPQ::NMLP::TMessageId& messageId, const NPQ::NMLP::TTopicIdentity& topicIdentity) {
    return TStringBuilder() << "m-" << topicIdentity.UniqueId() << "-" << messageId.PartitionId << "-" << messageId.Offset;
}

} // namespace NKikimr::NSQS
