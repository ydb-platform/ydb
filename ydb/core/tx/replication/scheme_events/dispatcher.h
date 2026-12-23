#pragma once

#include "handler.h"

#include <ydb/core/tx/replication/scheme_events/handlers/alter_resource_pool.h>
#include <ydb/core/tx/replication/scheme_events/handlers/create_resource_pool.h>
#include <ydb/core/tx/replication/scheme_events/handlers/drop_resource_pool.h>
#include <ydb/core/tx/replication/scheme_events/handlers/ignore.h>
#include <ydb/core/tx/replication/scheme_events/handlers/not_supported.h>
#include <ydb/core/tx/replication/scheme_events/handlers/unknown_operation.h>

namespace NKikimr::NReplication::NSchemeEvents {

class TSchemeEventControls;

class TDispatcher final : public ISchemeEventHandler {
public:
    explicit TDispatcher(const TSchemeEventControls& controls);

    NActors::async<TResponse> Handle(
        const NKikimrScheme::TTxEvent& event,
        const THandleContext& ctx) const override;

private:
    const ISchemeEventHandler& SelectHandler(ui32 txType) const;

    const TSchemeEventControls& Controls;
    const TCreateResourcePoolHandler CreateResourcePoolHandler{};
    const TAlterResourcePoolHandler AlterResourcePoolHandler{};
    const TDropResourcePoolHandler DropResourcePoolHandler{};
    const TIgnoreHandler IgnoreHandler{};
    const TNotSupportedHandler NotSupportedHandler{};
    const TUnknownOperationHandler UnknownOperationHandler{};
};

}
