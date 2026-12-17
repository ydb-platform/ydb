#pragma once

namespace NKikimr::NColumnShard {
    class TScanStats;
    class TStep;
} // namespace NKikimr::NColumnShard

namespace NKikimr::NKqp {

    void MergeStepDetails(NColumnShard::TStep& target, const NColumnShard::TStep& source);
    void MergeScanStats(NColumnShard::TScanStats& target, const NColumnShard::TScanStats& source);

} // namespace NKikimr::NKqp
