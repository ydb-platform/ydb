#include "kqp_stats_store.h"

#include <yql/essentials/ast/yql_expr.h>

namespace NKikimr::NKqp {

TString TShufflingOrderingsByJoinLabels::ToString() const {
    TString result;
    for (const auto& [joinLabels, _] : Entries_) {
        result += "[";
        for (const auto& label : joinLabels) {
            result += label + ", ";
        }
        if (!joinLabels.empty()) {
            result.pop_back();
            result.pop_back();
        }
        result += "] ";
    }
    return result;
}

bool TKqpStatsStore::ContainsStats(const NYql::TExprNode* input) const {
    return Map_.contains(input->UniqueId());
}

std::shared_ptr<TOptimizerStatistics> TKqpStatsStore::GetStats(const NYql::TExprNode* input) const {
    auto it = Map_.find(input->UniqueId());
    if (it == Map_.end()) {
        return nullptr;
    }
    return it->second;
}

void TKqpStatsStore::SetStats(const NYql::TExprNode* input, std::shared_ptr<TOptimizerStatistics> stats) {
    Map_[input->UniqueId()] = std::move(stats);
}

} // namespace NKikimr::NKqp
