#pragma once

#include "dispatcher.h"
#include "tx_completion.h"

#include <ydb/core/scheme_object_events/external/coro/retry_policy.h>

#include <ydb/library/actors/core/actor.h>

#include <memory>

namespace NKikimr::NSchemeObjectEvents {

NActors::IActor* CreateBuildEventActor(
    const NActors::TActorId& replyTo,
    TSchemeTxCompletion completion,
    std::shared_ptr<const TPublishDispatcher> dispatcher,
    TRetryPolicy retryPolicy = {});

}
