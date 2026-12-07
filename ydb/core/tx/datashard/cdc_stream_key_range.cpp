#include "cdc_stream_key_range.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NDataShard {

bool ShouldUseKeyRangePartitioning(
    NKikimrSchemeOp::ECdcStreamPartitioningMode partitioningMode,
    TConstArrayRef<NScheme::TTypeInfo> topicKeySchema)
{
    return partitioningMode == NKikimrSchemeOp::ECdcStreamPartitioningModeKeyRange
        && !topicKeySchema.empty();
}

NPQ::TPartitionKeyRange MakeKeyRange(const TSerializedCellVec& from, const TSerializedCellVec& to) {
    NPQ::TPartitionKeyRange range;
    if (!from.GetCells().empty()) {
        range.FromBound = from;
    }
    if (!to.GetCells().empty()) {
        range.ToBound = to;
    }
    return range;
}

namespace {

NPQ::TPartitionKeyRange MakeShardKeyRange(const NKikimrTxDataShard::TKeyRangeToTablet& shard) {
    return MakeKeyRange(TSerializedCellVec(shard.GetKeyRangeBegin()), TSerializedCellVec(shard.GetKeyRangeEnd()));
}

} // anonymous

TKeyRangeSplit::TKeyRangeSplit(ui64 parentTabletId, const NKikimrTxDataShard::TSplitMergeDescription& splitDescription) {
    const auto& parents = splitDescription.GetSourceRanges();
    const auto parent = FindIf(parents, [&](const auto& range) {
        return range.GetTabletID() == parentTabletId;
    });
    Y_ENSURE(parent != parents.end());
    ParentKeyRange = MakeShardKeyRange(*parent);

    for (const auto& child : splitDescription.GetDestinationRanges()) {
        ChildKeyRanges.emplace(child.GetTabletID(), MakeShardKeyRange(child));
    }
}

TVector<ui64> TKeyRangeSplit::GetChildrenIntersecting(const NPQ::TPartitionKeyRange& partition, TConstArrayRef<NScheme::TTypeInfo> keyTypes) const {
    TVector<ui64> children;
    if (NPQ::Intersects(partition, ParentKeyRange, keyTypes)) {
        for (const auto& [childTabletId, childKeyRange] : ChildKeyRanges) {
            if (NPQ::Intersects(partition, childKeyRange, keyTypes)) {
                children.push_back(childTabletId);
            }
        }
    }
    return children;
}

const NPQ::TPartitionKeyRange& TKeyRangeSplit::GetChildKeyRange(ui64 childTabletId) const {
    return ChildKeyRanges.at(childTabletId);
}

} // namespace NKikimr::NDataShard
