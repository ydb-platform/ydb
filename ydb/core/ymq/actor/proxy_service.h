#pragma once
#include <ydb/core/ymq/actor/cfg/defs.h>
#include "events.h"

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

namespace NKikimr::NSQS {

// Processes the requests that are proxied by the nodes of old versions.
// The nodes of this version process all the requests by themselves.
class TSqsProxyService
    : public TActorBootstrapped<TSqsProxyService>
{
public:
    void Bootstrap();

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SQS_PROXY_SERVICE_ACTOR;
    }

private:
    STATEFN(StateFunc);
    void HandleSqsRequest(TSqsEvents::TEvSqsRequest::TPtr& ev);
};

} // namespace NKikimr::NSQS
