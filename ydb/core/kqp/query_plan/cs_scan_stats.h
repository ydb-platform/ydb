#pragma once

#include "query_plan.h"

namespace NKikimr::NColumnShard {
    class TScanStats;
} // namespace NKikimr::NColumnShard

namespace NKikimr::NKqp {
    NJson::TJsonValue SerializeCsScanStats(NColumnShard::TScanStats& scan, const TColumnNameResolver& resolveColumn);
} // namespace NKikimr::NKqp
