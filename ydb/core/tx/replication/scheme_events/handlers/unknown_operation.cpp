#include "unknown_operation.h"

#include <util/string/builder.h>

namespace NKikimr::NReplication::NSchemeEvents {

NActors::async<TResponse> TUnknownOperationHandler::Handle(
    const NKikimrScheme::TTxEvent& event,
    const THandleContext&) const
{
    co_return TError{
        Ydb::StatusIds::UNSUPPORTED,
        TStringBuilder() << "SchemeShard reports operation type " << event.GetTxType()
                         << " unknown to this version",
    };
}

}
