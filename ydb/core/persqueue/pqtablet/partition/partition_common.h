#pragma once

#include "partition.h"

namespace NKikimr::NPQ {

template<typename T>
std::function<void(bool, T& r)> TPartition::GetResultPostProcessor(const TString& consumer) {
    return [&, this](bool readingFinished, T& r) {
        r.SetReadingFinished(readingFinished);
        if (readingFinished) {
            ui32 partitionId = Partition.OriginalPartitionId;

            auto* node = PartitionGraph.GetPartition(partitionId);
            for (auto* child : node->DirectChildren) {
                r.AddChildPartitionIds(child->Id);

                for (auto* p : child->DirectParents) {
                    if (p->Id != partitionId) {
                        r.AddAdjacentPartitionIds(p->Id);
                    }
                }
            }

            if constexpr (std::is_same_v<T, NKikimrPQ::THasDataInfoResponse>) {
                if (node->DirectChildren.size() == 2 && !r.AdjacentPartitionIdsSize()) {
                    // SchemeShard assigns the first child ID to the lower range.
                    const auto* left = node->DirectChildren[0];
                    const auto* right = node->DirectChildren[1];
                    if (!left->To.empty() && left->To == right->From) {
                        r.SetSplitBoundary(left->To);
                    } else if (!right->To.empty() && right->To == left->From) {
                        r.MutableChildPartitionIds()->SwapElements(0, 1);
                        r.SetSplitBoundary(right->To);
                    }
                }
            }

            if constexpr (std::is_same<T, NKikimrClient::TCmdReadResult>::value) {
                if (consumer) {
                    auto& userInfo = UsersInfoStorage->GetOrCreate(consumer, ActorContext());
                    r.SetCommittedToEnd(LastOffsetHasBeenCommited(userInfo));
                }
            }
        }
    };
}

}
