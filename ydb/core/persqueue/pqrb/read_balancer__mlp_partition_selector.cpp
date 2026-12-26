#include "read_balancer__mlp_partition_selector.h"

#include <util/generic/utility.h>

#include <bit>
#include <cmath>

namespace NKikimr::NPQ::NBalancing {

TMLPPartitionSelector::TCoveredKey TMLPPartitionSelector::MakeCoveredKey(ui32 partitionId, const TPartition& partition) {
    return {partition.WaitingRequests, ~partition.DelayedMessages, partition.LastSelection, partitionId};
}

void TMLPPartitionSelector::SetPartitions(const std::vector<ui32>& partitionIds) {
    for (const ui32 partitionId : PartitionIds) {
        Partitions[partitionId].Index.reset();
    }

    PartitionIds = partitionIds;
    UncoveredTree.assign(PartitionIds.size() + 1, 0);
    TotalUncovered = 0;
    Covered.clear();

    for (size_t i = 0; i < PartitionIds.size(); ++i) {
        auto& partition = Partitions[PartitionIds[i]];
        partition.Index = i;
        Include(PartitionIds[i], partition);
    }
}

void TMLPPartitionSelector::UpdateLoad(ui32 partitionId, const TMLPReadLoad& load, TInstant now) {
    auto& partition = Partitions[partitionId];
    Exclude(partitionId, partition);

    // Messages could appear after the requests had started waiting. These requests will take them.
    const ui64 covered = Min(load.ReadyMessages, load.WaitingRequests);
    partition.UncoveredMessages = load.ReadyMessages - covered;
    partition.WaitingRequests = load.WaitingRequests - covered;
    partition.DelayedMessages = load.DelayedMessages;
    partition.ReportedAt = now;

    Include(partitionId, partition);
}

std::optional<ui32> TMLPPartitionSelector::Select(ui64 maxNumberOfMessages, TInstant now) {
    if (PartitionIds.empty()) {
        return std::nullopt;
    }

    ui32 partitionId = SelectCandidate();
    // Each iteration drops an outdated load, so the loop is finite.
    while (true) {
        auto& candidate = Partitions[partitionId];
        if (candidate.UncoveredMessages == 0 || now - candidate.ReportedAt <= LoadTtl) {
            break;
        }
        Exclude(partitionId, candidate);
        candidate.UncoveredMessages = 0;
        candidate.DelayedMessages = 0;
        Include(partitionId, candidate);
        partitionId = SelectCandidate();
    }

    auto& partition = Partitions[partitionId];
    Exclude(partitionId, partition);
    if (partition.UncoveredMessages > 0) {
        partition.UncoveredMessages -= Min(partition.UncoveredMessages, Max<ui64>(maxNumberOfMessages, 1));
    } else {
        ++partition.WaitingRequests;
    }
    partition.LastSelection = ++SelectionCount;
    Include(partitionId, partition);

    return partitionId;
}

void TMLPPartitionSelector::Include(ui32 partitionId, const TPartition& partition) {
    if (!partition.Index) {
        return;
    }
    if (partition.UncoveredMessages > 0) {
        AddUncovered(*partition.Index, partition.UncoveredMessages);
    } else {
        Covered.insert(MakeCoveredKey(partitionId, partition));
    }
}

void TMLPPartitionSelector::Exclude(ui32 partitionId, const TPartition& partition) {
    if (!partition.Index) {
        return;
    }
    if (partition.UncoveredMessages > 0) {
        SubUncovered(*partition.Index, partition.UncoveredMessages);
    } else {
        Covered.erase(MakeCoveredKey(partitionId, partition));
    }
}

ui32 TMLPPartitionSelector::SelectCandidate() {
    return ShouldSelectCovered() ? std::get<ui32>(*Covered.begin()) : SelectUncovered();
}

bool TMLPPartitionSelector::ShouldSelectCovered() {
    if (TotalUncovered == 0) {
        return true;
    }
    if (++UncoveredTurn % IdlePartitionPeriod != 0) {
        return false;
    }
    return !Covered.empty() && std::get<0>(*Covered.begin()) == 0;
}

ui32 TMLPPartitionSelector::SelectUncovered() const {
    // Multiples of the golden ratio modulo 1 cover the range evenly for any number of requests,
    // so the distribution stays proportional even for a small number of them.
    constexpr ui64 goldenRatio = 0x9E3779B97F4A7C15ull;
    const double fraction = std::ldexp(static_cast<double>((UncoveredTurn * goldenRatio) >> 11), -53);
    const ui64 position = Min(static_cast<ui64>(fraction * TotalUncovered), TotalUncovered - 1);
    return PartitionIds[FindUncovered(position)];
}

void TMLPPartitionSelector::AddUncovered(size_t index, ui64 delta) {
    TotalUncovered += delta;
    for (size_t i = index + 1; i < UncoveredTree.size(); i += i & -i) {
        UncoveredTree[i] += delta;
    }
}

void TMLPPartitionSelector::SubUncovered(size_t index, ui64 delta) {
    TotalUncovered -= delta;
    for (size_t i = index + 1; i < UncoveredTree.size(); i += i & -i) {
        UncoveredTree[i] -= delta;
    }
}

size_t TMLPPartitionSelector::FindUncovered(ui64 position) const {
    size_t index = 0;
    for (size_t step = std::bit_floor(PartitionIds.size()); step > 0; step /= 2) {
        const size_t next = index + step;
        if (next < UncoveredTree.size() && UncoveredTree[next] <= position) {
            index = next;
            position -= UncoveredTree[next];
        }
    }
    return index;
}

} // namespace NKikimr::NPQ::NBalancing
