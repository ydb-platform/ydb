#include "kqp_rules_include.h"

namespace NKikimr::NKqp {

bool TEliminateDuplicateSortKeysRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Sort && CastOperator<TOpSort>(*input).GetSortElements().Items().size() > 1;
}

bool TEliminateDuplicateSortKeysRule::MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext&, TPlanProps&) {
    auto& sort = CastOperator<TOpSort>(*input);
    const auto& keys = sort.GetSortElements();
    if (keys.Unordered().Size() == keys.Items().size()) {
        return false;
    }

    // Only the first occurrence can break a tie, even if a later one has a different direction or NULL ordering.
    TSortIUs unique;
    for (const auto& [id, order] : keys.Items()) {
        if (!unique.Unordered().Contains(id)) {
            unique.Append(id, order);
        }
    }
    sort.SetSortElements(std::move(unique));
    return true;
}

} // namespace NKikimr::NKqp
