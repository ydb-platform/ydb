#pragma once

#include <ydb/core/base/defs.h>
#include <ydb/core/scheme/scheme_pathid.h>

namespace NKikimr::NReplication::NService {

IActor* CreateReplicaLocalWriter(const TString& database, const TString& table, const TPathId& pathId, ui64 controllerTabletId);

}
