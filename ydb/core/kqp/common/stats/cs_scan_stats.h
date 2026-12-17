#pragma once

namespace NKikimr::NColumnShard {
    class TScanStats;
} // namespace NKikimr::NColumnShard

namespace NKikimr::NKqp {

    void MergeScanStats(NColumnShard::TScanStats& target, const NColumnShard::TScanStats& source);

} // namespace NKikimr::NKqp
