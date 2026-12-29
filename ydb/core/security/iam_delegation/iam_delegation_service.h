#pragma once

#include "settings.h"

#include <ydb/core/base/iam_delegation.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actorid.h>
#include <ydb/library/actors/core/monotonic_provider.h>

namespace NKikimr::NIamDelegation {

NActors::IActor* CreateIamDelegationService(const TIamDelegationSettings& settings,
    TIntrusivePtr<NActors::IMonotonicTimeProvider> timeProvider);

}
