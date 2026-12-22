#include "not_supported.h"

#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_SERVICE

namespace NKikimr::NReplication::NSchemeEvents {

NActors::async<TResponse> TNotSupportedHandler::Handle(
    const NKikimrScheme::TTxEvent& event,
    const THandleContext&) const
{
    YDB_LOG_WARN("Scheme event is not replicated: the operation is not supported yet",
        {"seqNo", event.GetSeqNo()},
        {"txType", event.GetTxType()},
        {"path", event.GetTarget().GetPath()});
    co_return TOk{};
}

}
