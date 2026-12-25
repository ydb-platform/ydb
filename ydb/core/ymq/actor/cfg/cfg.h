#pragma once
#include "defs.h"
#include <ydb/core/base/defs.h>
#include <ydb/core/protos/config.pb.h>

namespace NKikimr::NSQS {

const NKikimrConfig::TSqsConfig& Cfg();
ui32 GetLeadersDescriberUpdateTimeMs();

// Whether all the requests of a queue are proxied to one node.
bool IsQueueLeaderEnabled(const NKikimrConfig::TSqsConfig& config);

} // namespace NKikimr::NSQS
