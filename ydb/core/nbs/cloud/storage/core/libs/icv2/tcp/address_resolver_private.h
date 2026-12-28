#pragma once

#include "address_resolver.h"

#include <ydb/core/nbs/cloud/storage/core/libs/actors/public.h>

namespace NYdb::NBS::NIcV2::NPrivate {

////////////////////////////////////////////////////////////////////////////////

NActors::IActorPtr CreateAddressResolverActor(
    NYdb::NBS::ITaskQueuePtr completions);

NActors::IEventBasePtr CreateResolveRequest(
    TString host,
    ui16 port,
    TMonotonic deadline,
    NThreading::TPromise<TResolveResult> promise);

}   // namespace NYdb::NBS::NIcV2::NPrivate
