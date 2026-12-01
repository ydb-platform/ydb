#pragma once

#include <ydb/core/base/defs.h>

#include <util/generic/vector.h>

namespace NKikimr::NReplication::NController {

IActor* CreateSecretResolver(const TActorId& parent, ui64 rid,
    const TPathId& pathId, const TString& secretName, const ui64 cookie, const TString& database);

// Resolves as the replication owner; replies with TEvResolveSecretsResult.
IActor* CreateSecretsResolver(const TActorId& parent, ui64 rid,
    const TPathId& pathId, const TVector<TString>& secretNames, const ui64 cookie, const TString& database);

}
