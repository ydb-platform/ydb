#pragma once

#include "replication.h"

namespace NKikimr::NReplication::NController {

// Tells SchemeShard that the controller fell back from schema sync to fixed targets.
IActor* CreateSchemaSyncFallbackReporter(ui64 rid, ui64 schemeShardId, const TPathId& pathId);

IActor* CreateChangefeedCleanupReporter(ui64 rid, const TPathId& pathId, ui64 revision);

}
