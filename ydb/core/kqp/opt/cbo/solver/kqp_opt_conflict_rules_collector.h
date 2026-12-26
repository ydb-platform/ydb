#pragma once

#include <ydb/core/kqp/opt/cbo/cbo_optimizer_new.h>

namespace NKikimr::NKqp {

bool OperatorIsCommutative(EJoinKind);

// Each operator's suffix names the inputs used by its predicate. LASSCOM
// can move a semi join on A and C below a join on A and B.
// ASSOC       (A opAB B) opBC C  =  A opAB (B opBC C)
bool OperatorsAreAssociative(EJoinKind, EJoinKind);

// LASSCOM     (A opAB B) opAC C  =  (A opAC C) opAB B
bool OperatorsAreLeftAsscom(EJoinKind, EJoinKind);

// RASSCOM     A opAC (B opBC C)  =  B opBC (A opAC C)
bool OperatorsAreRightAsscom(EJoinKind, EJoinKind);

// A rule X => Y requires all of Y as soon as any member of X is present.
// In (A LEFT JOIN B) INNER JOIN C ON B.k = C.k, the inner join rejects
// unmatched A rows. A LEFT JOIN (B INNER JOIN C) would keep them.
// ASSOC fails, so the inner join gets the rule B => A.
template <typename TNodeSet>
struct TConflictRule {
    TConflictRule(const TNodeSet& ruleActivationNodes, const TNodeSet& requiredNodes)
        : RuleActivationNodes(ruleActivationNodes)
        , RequiredNodes(requiredNodes)
    {}

    TNodeSet RuleActivationNodes;  // Tables that trigger this constraint
    TNodeSet RequiredNodes;        // Tables that must be present when rule activates
};

// Collect constraints for one join by comparing it with each descendant.
// The algebraic rules use whole subtrees, as in CD-B (Figure 8). CD-C
// (Figure 11) can narrow the required sets using the descendant's predicate.
// See Moerkotte, Fender and Eich (SIGMOD 2013),
// "On the Correct and Complete Enumeration of the Core Search Space".
template<typename TNodeSet>
class TConflictRulesCollector {
public:
    TConflictRulesCollector(
        std::shared_ptr<TJoinOptimizerNode> root,
        std::unordered_map<std::shared_ptr<IBaseOptimizerNode>, TNodeSet>& subtreeNodes
    )
        : Root_(root)
        , ConflictRules_({})
        , SubtreeNodes_(subtreeNodes)
    {}

    // For left descendants the root is the second operator in ASSOC.
    // For right descendants it is the first. The same split determines
    // whether we check LASSCOM or RASSCOM.
    TVector<TConflictRule<TNodeSet>> CollectConflicts() {
        VisitJoinTree(Root_->LeftArg, GetLeftConflictsVisitor());
        VisitJoinTree(Root_->RightArg, GetRightConflictsVisitor());
        return std::move(ConflictRules_);
    }

private:
    auto GetLeftConflictsVisitor() {
        auto visitor = [this](const std::shared_ptr<TJoinOptimizerNode>& child) {
            if (!OperatorsAreAssociative(child->JoinType, Root_->JoinType)) {
                ConflictRules_.emplace_back(
                    SubtreeNodes_[child->RightArg],
                    SubtreeNodes_[child->LeftArg]
                );
            }

            if (!OperatorsAreLeftAsscom(child->JoinType, Root_->JoinType)) {
                ConflictRules_.emplace_back(
                    SubtreeNodes_[child->LeftArg],
                    SubtreeNodes_[child->RightArg]
                );
            }
        };

        return visitor;
    }

    auto GetRightConflictsVisitor() {
        auto visitor = [this](const std::shared_ptr<TJoinOptimizerNode>& child) {
            if (!OperatorsAreAssociative(Root_->JoinType, child->JoinType)) {
                ConflictRules_.emplace_back(
                    SubtreeNodes_[child->LeftArg],
                    SubtreeNodes_[child->RightArg]
                );
            }

            if (!OperatorsAreRightAsscom(Root_->JoinType, child->JoinType)) {
                ConflictRules_.emplace_back(
                    SubtreeNodes_[child->RightArg],
                    SubtreeNodes_[child->LeftArg]
                );
            }
        };

        return visitor;
    }

private:
    // Each ANY side gets a rule requiring the opposite side. A fixed join
    // gets both rules. These constraints apply in either subtree.
    template <typename TFunction>
    void VisitJoinTree(const std::shared_ptr<IBaseOptimizerNode>& child, TFunction visitor) {
        if (child->Kind == EOptimizerNodeKind::RelNodeType) {
            return;
        }

        auto childJoinNode = std::static_pointer_cast<TJoinOptimizerNode>(child);
        VisitJoinTree(childJoinNode->LeftArg, visitor);
        VisitJoinTree(childJoinNode->RightArg, visitor);

        if (childJoinNode->LeftAny || !childJoinNode->IsReorderable) {
            ConflictRules_.emplace_back(
                SubtreeNodes_[childJoinNode->LeftArg],
                SubtreeNodes_[childJoinNode->RightArg]
            );
        }

        if (childJoinNode->RightAny || !childJoinNode->IsReorderable) {
            ConflictRules_.emplace_back(
                SubtreeNodes_[childJoinNode->RightArg],
                SubtreeNodes_[childJoinNode->LeftArg]
            );
        }

        visitor(childJoinNode);
    }

private:
    std::shared_ptr<TJoinOptimizerNode> Root_;
    TVector<TConflictRule<TNodeSet>> ConflictRules_;
    std::unordered_map<std::shared_ptr<IBaseOptimizerNode>, TNodeSet>& SubtreeNodes_;
};

// Grow the syntactic eligibility set (SES) to a fixed point. Each new table
// can trigger another rule. In the example above, B => A expands BC to
// the total eligibility set (TES) ABC. MakeHyperedge splits it into AB and C.
template <typename TNodeSet>
TNodeSet ConvertConflictRulesIntoTES(const TNodeSet& SES, TVector<TConflictRule<TNodeSet>>& conflictRules) {
    auto TES = SES;

    while (true) {
        auto prevTES = TES;

        for (const auto& conflictRule: conflictRules) {
            if (Overlaps(conflictRule.RuleActivationNodes, TES)) {
                TES |= conflictRule.RequiredNodes;
            }
        }

        EraseIf(
            conflictRules,
            [&](const TConflictRule<TNodeSet>& conflictRule){ return IsSubset(conflictRule.RequiredNodes, TES); }
        );

        if (TES == prevTES || conflictRules.empty()) {
            return TES;
        }
    }
}

} // namespace NKikimr::NKqp
