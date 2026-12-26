#pragma once

#include <library/cpp/containers/absl/btree_set.h>
#include <library/cpp/containers/absl/flat_hash_map.h>

#include <util/datetime/base.h>
#include <util/system/types.h>

#include <optional>
#include <tuple>
#include <vector>

namespace NKikimr::NPQ::NBalancing {

struct TMLPReadLoad {
    // Messages that the partition can return to readers.
    ui64 ReadyMessages = 0;
    // Read requests that found nothing and wait for new messages in the partition.
    ui64 WaitingRequests = 0;
    // Messages that become ready later, when their delay expires.
    ui64 DelayedMessages = 0;
};

// Chooses a partition for the next read request of an MLP consumer.
//
// Partitions report their load periodically. Between the reports the selector accounts for the
// requests it has already routed, so that a burst does not go to one partition by stale data.
//
// * A partition with ready messages that are not covered by read requests is chosen with
//   a probability proportional to the number of these messages.
// * If there are no such partitions, the one with the fewest waiting requests is chosen.
//   Among equal ones, the partition with more delayed messages is preferred.
// * While there are uncovered messages, every IdlePartitionPeriod-th request goes to a partition
//   that has neither uncovered messages nor waiting requests, so that it is not left without readers.
// * If a partition has not reported its load for LoadTtl (its tablet is down, for example), its messages
//   are not taken into account until the next report.
class TMLPPartitionSelector {
public:
    static constexpr ui64 IdlePartitionPeriod = 10;
    // Partitions report their load every second.
    static constexpr TDuration LoadTtl = TDuration::Seconds(5);

    // Replaces the set of partitions to choose from. The known load of the partitions is kept.
    void SetPartitions(const std::vector<ui32>& partitionIds);
    // Replaces the estimate for the partition with the reported load.
    void UpdateLoad(ui32 partitionId, const TMLPReadLoad& load, TInstant now);
    // Returns nullopt if there are no partitions to choose from.
    std::optional<ui32> Select(ui64 maxNumberOfMessages, TInstant now);

private:
    struct TPartition {
        // Ready messages that are not covered by read requests.
        ui64 UncoveredMessages = 0;
        ui64 WaitingRequests = 0;
        ui64 DelayedMessages = 0;
        TInstant ReportedAt;
        // Number of the last request routed to the partition.
        ui64 LastSelection = 0;
        // Position in PartitionIds. Empty if the partition does not take part in balancing.
        std::optional<size_t> Index;
    };

    // The fewest waiting requests first, then the most delayed messages, then the partition
    // that was not chosen for the longest time.
    using TCoveredKey = std::tuple<ui64, ui64, ui64, ui32>; // WaitingRequests, ~DelayedMessages, LastSelection, PartitionId

    static TCoveredKey MakeCoveredKey(ui32 partitionId, const TPartition& partition);

    void Include(ui32 partitionId, const TPartition& partition);
    void Exclude(ui32 partitionId, const TPartition& partition);

    ui32 SelectCandidate();
    bool ShouldSelectCovered();
    ui32 SelectUncovered() const;

    // Fenwick tree with UncoveredMessages of PartitionIds.
    void AddUncovered(size_t index, ui64 delta);
    void SubUncovered(size_t index, ui64 delta);
    size_t FindUncovered(ui64 position) const;

private:
    absl::flat_hash_map<ui32, TPartition> Partitions;
    std::vector<ui32> PartitionIds;

    std::vector<ui64> UncoveredTree;
    ui64 TotalUncovered = 0;
    // Partitions from PartitionIds without uncovered messages.
    absl::btree_set<TCoveredKey> Covered;

    ui64 SelectionCount = 0;
    ui64 UncoveredTurn = 0;
};

} // namespace NKikimr::NPQ::NBalancing
