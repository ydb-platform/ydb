#pragma once

#include "events_buffer.h"

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/replication/scheme_events/clients/call_result.h>
#include <ydb/core/tx/replication/scheme_events/clients/scheme_cache.h>
#include <ydb/core/tx/replication/scheme_events/clients/schemeshard.h>
#include <ydb/library/actors/async/async.h>

#include <memory>

namespace NKikimr::NReplication::NSchemeEvents {

using TResponse = TCallResult<TOk>;

struct THandleContext {
    std::shared_ptr<const ISchemeCacheClient> SchemeCache;
    std::shared_ptr<const ISchemeShardClient> SchemeShard;
    std::shared_ptr<TEventsBuffer> EventsBuffer;
};

class ISchemeEventHandler {
public:
    virtual ~ISchemeEventHandler() = default;

    virtual NActors::async<TResponse> Handle(
        const NKikimrScheme::TTxEvent& event,
        const THandleContext& ctx) const = 0;
};

}
