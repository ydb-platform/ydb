#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>  // for NKikimrTxDataShard::TSplitMergeDescription

#include "schemeshard_subop_state_types.h"  // for ETxType
#include "schemeshard_tx_infly.h"

#include <algorithm>

namespace NKikimr::NSchemeShard {

void TTxState::SortExportDropShards() {
    // TxShardsV2 and MigratedTxShards may be loaded in a different order
    // than table partitions. Group membership must not depend on that order.
    std::sort(Shards.begin(), Shards.end(), [](const auto& a, const auto& b) {
        return a.Idx < b.Idx;
    });
}

TTxId TTxState::ExportDropTxId(TShardIdx shard) const {
    const auto it = std::lower_bound(Shards.begin(), Shards.end(), shard,
        [](const TShardOperation& op, TShardIdx idx) { return op.Idx < idx; });
    if (it == Shards.end() || it->Idx != shard) {
        return InvalidTxId;
    }
    const auto group = (it - Shards.begin()) / ExportDropPlan->GetShardsPerPlan();
    return TTxId(ExportDropPlan->GetTxIds(group));
}

bool TTxState::IsItActuallyMerge() const {
    return (TxType == ETxType::TxSplitTablePartition
        && SplitDescription
        && SplitDescription->SourceRangesSize() > 1
    );
}

}  // namespace NKikimr::NSchemeShard
