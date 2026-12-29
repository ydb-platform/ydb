#pragma once

#include "kqp_opt_join_cut.h"

#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <library/cpp/iterator/zip.h>
#include <util/generic/array_ref.h>

#include <algorithm>
#include <optional>
#include <utility>

namespace NKikimr::NKqp {

// Left and Right are the ON keys for one join. Filters apply to its output.
// Both search and materialization select comparisons in that order. A filter
// must never justify dropping a key that determines which rows match.
class TJoinKeys {
    // At a union-find root, NonNull distinguishes "equal" from "equal or both NULL".
    // A LEFT JOIN can null-extend an entire class from its right input.
    struct TLink {
        ui32 Parent;
        bool NonNull;
    };

public:
    using TEqualities = TVector<TLink>;

    TJoinKeyList Left;
    TJoinKeyList Right;
    TStackVec<std::pair<const TJoinColumn&, const TJoinColumn&>, 2> Filters;

    Y_FORCE_INLINE TJoinKeys(const auto& inputs, const TEqualities& left, const TEqualities& right,
                             std::optional<size_t> requiredEdge = std::nullopt) {
        const auto& op = inputs.PrimaryEdge();
        Merge(left, right, op.JoinKind);

        // Only the winner needs a particular edge's literal hash arguments.
        // Include them first, even if the hash repeats an argument.
        if (requiredEdge) {
            AddKeys(inputs.Edge(*requiredEdge), true);
        }
        for (size_t i = 0; i < inputs.EdgeCount(); ++i) {
            if (i != requiredEdge) {
                AddKeys(inputs.Edge(i), false);
            }
        }
        for (const auto* edge : inputs.FilterEdges()) {
            AddFilters(*edge, op.JoinKind == InnerJoin && !op.LeftAny && !op.RightAny);
        }
    }

    // The parent inherits only facts actually established in this subtree.
    // A.x = C.z and A.y = C.z do not imply A.x = A.y before joining C.
    TEqualities SaveEqualities() const {
        return {Links_.begin(), Links_.end()};
    }

private:
    // The children have disjoint columns. An unused slot points to itself,
    // so the smaller parent is always the link from the owning child.
    void Merge(TConstArrayRef<TLink> left, TConstArrayRef<TLink> right, EJoinKind kind) {
        const bool full = kind == OuterJoin || kind == Exclusion;
        bool extendLeft = full || kind == RightJoin;
        bool extendRight = full || kind == LeftJoin;
        if (left.size() < right.size()) {
            std::swap(left, right);
            std::swap(extendLeft, extendRight);
        }
        Links_.assign(left.begin(), left.end());
        if (extendLeft) {
            for (auto& link : Links_) {
                link.NonNull = false;
            }
        }
        for (size_t i = 0; i < right.size(); ++i) {
            Links_[i].Parent = std::min(Links_[i].Parent, right[i].Parent);
            Links_[i].NonNull |= !extendRight && right[i].NonNull;
        }
    }

    static bool Contains(const auto& conditions, const TJoinColumn& left, const TJoinColumn& right) {
        for (const auto& [a, b] : conditions) {
            if (a == left && b == right && IsEqualNullsKey(a, b) == IsEqualNullsKey(left, right)) {
                return true;
            }
        }
        return false;
    }

    void AddKeys(const auto& edge, bool required) {
        for (const auto& [left, right] : Zip(edge.LeftJoinKeys, edge.RightJoinKeys)) {
            if (Tracked(left, right)) {
                if (!Enforce(*left.EqualityId, *right.EqualityId) && !required) {
                    continue;
                }
            } else if (!required && !Left.empty() && Contains(Zip(Left, Right), left, right)) {
                continue;
            }
            Left.Add(left);
            Right.Add(right);
        }
    }

    void AddFilters(const auto& edge, bool guaranteesKeys) {
        for (const auto& [left, right] : Zip(edge.LeftJoinKeys, edge.RightJoinKeys)) {
            // Unlike ON keys, a filter can arrive in either orientation.
            const auto contains = [&](const auto& keys) {
                return Contains(keys, left, right) || Contains(keys, right, left);
            };
            if (Tracked(left, right)) {
                if (!Enforce(*left.EqualityId, *right.EqualityId)) {
                    continue;
                }
            } else if (contains(Filters) || (guaranteesKeys && contains(Zip(Left, Right)))) {
                continue;
            }
            Filters.emplace_back(left, right);
        }
    }

    static bool Tracked(const TJoinColumn& left, const TJoinColumn& right) {
        return left.EqualityId && right.EqualityId && !IsEqualNullsKey(left, right);
    }

    // Return true if this ordinary equality adds a restriction. After
    // A LEFT JOIN (B JOIN D ON B.x = D.x), B.x = C.x rejects unmatched
    // rows. A subsequent D.x = C.x adds nothing.
    bool Enforce(ui32 a, ui32 b) {
        const auto last = std::max(a, b);
        while (Links_.size() <= last) {
            Links_.push_back({static_cast<ui32>(Links_.size()), false});
        }
        a = Find(a);
        b = Find(b);
        if (a == b) {
            return !std::exchange(Links_[a].NonNull, true);
        }
        Links_[std::max(a, b)] = {std::min(a, b), false};
        Links_[std::min(a, b)].NonNull = true;
        return true;
    }

    ui32 Find(ui32 id) {
        while (Links_[id].Parent != id) {
            Links_[id].Parent = Links_[Links_[id].Parent].Parent;
            id = Links_[id].Parent;
        }
        return id;
    }

    TStackVec<TLink, 32> Links_;
};

} // namespace NKikimr::NKqp
