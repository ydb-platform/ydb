#pragma once

#include "read_balancer__balancing.h"

namespace NKikimr::NPQ::NBalancing {

// Owns the disconnected session until every family/index reference is removed.
// Balancing mutations are serialized by TBalancer while this cursor is active.
class TSessionCleanup {
public:
    static constexpr size_t BatchSize = 64;

    TSessionCleanup(TConsumer& consumer, std::unique_ptr<TSession> session);
    bool Continue(const TActorContext& ctx);
    const TString& GetConsumerName() const;
    bool DiscardsConsumer() const { return DiscardConsumer; }

private:
    enum class EPhase {
        PartitionIndex,
        SpecialFamilies,
        StopReading,
        Descendants,
        ResetFamilies,
        DestroyFamilies,
        DestroyPartitions,
        Done,
    };

    struct TGraphCursor {
        const TPartitionGraph::Node* Node;
        size_t NextChild = 0;
        bool Entered = false;
    };

    void Step(const TActorContext& ctx);
    void ResetFamily(TPartitionFamily& family, const TActorContext& ctx);
    void VisitDescendants(const TActorContext& ctx);

private:
    TConsumer& Consumer;
    std::unique_ptr<TSession> Session;
    const bool DiscardConsumer;
    EPhase Phase = EPhase::PartitionIndex;
    decltype(TSession::Partitions)::const_iterator PartitionIt;
    decltype(TSession::Families)::const_iterator FamilyIt;
    size_t NextPartition = 0;
    decltype(TConsumer::Families)::iterator DestroyFamilyIt;
    decltype(TConsumer::Partitions)::iterator DestroyPartitionIt;
    std::deque<TGraphCursor> GraphQueue;
    absl::flat_hash_set<ui32> Visited;
};

} // namespace NKikimr::NPQ::NBalancing
