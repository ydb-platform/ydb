#pragma once

#include <util/system/types.h>

namespace NKikimr::NColumnShard {
    class TMeasurement;
    class TScanStats;
    class TStep;
} // namespace NKikimr::NColumnShard

namespace NKikimr::NKqp {

    void SetSingleMeasurement(NColumnShard::TMeasurement& measurement, ui64 value);
    void MergeStepDetails(NColumnShard::TStep& target, const NColumnShard::TStep& source);
    void MergeScanStats(NColumnShard::TScanStats& target, const NColumnShard::TScanStats& source);

} // namespace NKikimr::NKqp
