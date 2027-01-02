#pragma once

#include <ydb/core/kqp/opt/cbo/kqp_statistics.h>

#include <algorithm>
#include <utility>

namespace NYql { class TExprNode; }

namespace NKikimr::NKqp {

// An EquiJoin becomes several physical joins. Match each one to its
// chosen partitioning by the set of input labels, independent of order.
class TShufflingOrderingsByJoinLabels {
public:
    void Add(TVector<TString> joinLabels, TOrderingsStateMachine::TLogicalOrderings shufflings) {
        std::sort(joinLabels.begin(), joinLabels.end());
        Entries_.emplace_back(std::move(joinLabels), std::move(shufflings));
    }

    TMaybe<TOrderingsStateMachine::TLogicalOrderings> Find(TVector<TString> searchingLabels) const {
        std::sort(searchingLabels.begin(), searchingLabels.end());
        for (const auto& [joinLabels, shufflings] : Entries_) {
            if (searchingLabels == joinLabels) {
                return shufflings;
            }
        }
        return Nothing();
    }

    TString ToString() const;

private:
    TVector<std::pair<TVector<TString>, TOrderingsStateMachine::TLogicalOrderings>> Entries_;
};

// Legacy YQL passes share estimates by expression node ID.
class TKqpStatsStore {
public:
    bool ContainsStats(const NYql::TExprNode* input) const;
    std::shared_ptr<TOptimizerStatistics> GetStats(const NYql::TExprNode* input) const;
    void SetStats(const NYql::TExprNode* input, std::shared_ptr<TOptimizerStatistics> stats);

    // The ordering IDs in the stored estimates refer to these state machines.
    TSimpleSharedPtr<TOrderingsStateMachine> ShufflingsFSM;
    TSimpleSharedPtr<TOrderingsStateMachine> SortingsFSM;
    TShufflingOrderingsByJoinLabels JoinShufflings;

private:
    THashMap<ui64, std::shared_ptr<TOptimizerStatistics>> Map_;
};

} // namespace NKikimr::NKqp
