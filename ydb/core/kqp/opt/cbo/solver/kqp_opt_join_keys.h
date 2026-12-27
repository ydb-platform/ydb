#pragma once

#include "kqp_opt_join_cut.h"

#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <library/cpp/iterator/zip.h>
#include <util/generic/array_ref.h>

#include <algorithm>
#include <optional>

namespace NKikimr::NKqp {

// A group knows just the equalities already enforced inside it. For example,
// A.x = C.z and A.y = C.z do not make A.x and A.y equal before joining C.
// Keep a union-find forest per relation set. A cut works on a local copy.
class TJoinKeys {
public:
    using TEqualities = TVector<ui32>;

    TJoinKeyList Left;
    TJoinKeyList Right;

    // Both search and materialization select independent ON comparisons.
    // Only the winning tree may require a particular edge's literal keys.
    Y_FORCE_INLINE TJoinKeys(const auto& inputs, TConstArrayRef<ui32> left, TConstArrayRef<ui32> right,
                             std::optional<size_t> requiredEdge = std::nullopt) {
        Merge(left, right);
        if (requiredEdge) {
            Require(inputs.Edge(*requiredEdge));
        }
        for (size_t i = 0; i < inputs.EdgeCount(); ++i) {
            if (i != requiredEdge) {
                Add(inputs.Edge(i));
            }
        }
        // A post-join filter is a guarantee for the parent only. Using it
        // to drop an ON key here could change which rows match.
        RecordEqualities(inputs.Filters());
    }

    TEqualities SaveEqualities() const {
        return {Parent_.begin(), Parent_.end()};
    }

private:
    // The children have disjoint columns. Links always point to smaller
    // IDs, so min chooses the link from the child that owns the column.
    void Merge(TConstArrayRef<ui32> left, TConstArrayRef<ui32> right) {
        if (left.size() < right.size()) {
            std::swap(left, right);
        }
        Parent_.assign(left.begin(), left.end());
        for (size_t i = 0; i < right.size(); ++i) {
            Parent_[i] = std::min(Parent_[i], right[i]);
        }
    }

    void RecordEqualities(const auto& keys) {
        for (const auto& [left, right] : keys) {
            if (TrackEquality(left, right)) {
                Unite(*left.EqualityId, *right.EqualityId);
            }
        }
    }

    // DQ requires every hash argument in ON, including repeated arguments.
    // Start with that edge so an equivalent key can drop out.
    void Require(const auto& edge) {
        for (const auto& [left, right] : Zip(edge.LeftJoinKeys, edge.RightJoinKeys)) {
            Left.Add(left);
            Right.Add(right);
        }
        RecordEqualities(Zip(Left, Right));
    }

    // If AB guarantees A.x = B.x, either crossing key connects C.x to
    // that class. Even if a later outer join null-extends AB, the retained
    // ordinary equality still rejects the row.
    void Add(const auto& edge) {
        for (const auto& [left, right] : Zip(edge.LeftJoinKeys, edge.RightJoinKeys)) {
            if (TrackEquality(left, right)) {
                if (!Unite(*left.EqualityId, *right.EqualityId)) {
                    continue;
                }
            } else if (!Left.empty() && ContainsCondition(Zip(Left, Right), left, right)) {
                continue;
            }
            Left.Add(left);
            Right.Add(right);
        }
    }

    static bool TrackEquality(const TJoinColumn& left, const TJoinColumn& right) {
        return left.EqualityId && right.EqualityId && !IsEqualNullsKey(left, right);
    }

    bool Unite(ui32 a, ui32 b) {
        const auto last = std::max(a, b);
        while (Parent_.size() <= last) {
            Parent_.push_back(Parent_.size());
        }
        a = Find(a);
        b = Find(b);
        if (a == b) {
            return false;
        }
        Parent_[std::max(a, b)] = std::min(a, b);
        return true;
    }

    ui32 Find(ui32 id) {
        while (Parent_[id] != id) {
            Parent_[id] = Parent_[Parent_[id]];
            id = Parent_[id];
        }
        return id;
    }

    TStackVec<ui32, 32> Parent_;
};

} // namespace NKikimr::NKqp
