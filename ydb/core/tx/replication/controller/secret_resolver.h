#pragma once

#include <ydb/core/base/defs.h>

#include <util/generic/vector.h>

namespace NKikimr::NReplication::NController {

IActor* CreateSecretResolver(const TActorId& parent, ui64 rid,
    const TPathId& pathId, const TString& secretName, const ui64 cookie, const TString& database, const bool forRemove);

// Replies with TEvResolveSecretsResult.
IActor* CreateSecretsResolver(const TActorId& parent, ui64 rid,
    const TPathId& pathId, const TVector<TString>& secretNames, const ui64 cookie, const TString& database, const bool forRemove);

}
