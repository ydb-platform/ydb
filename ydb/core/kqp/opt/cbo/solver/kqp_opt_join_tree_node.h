#pragma once

#include <ydb/core/kqp/opt/cbo/cbo_optimizer_new.h>

const TString& ToString(NKikimr::NKqp::EJoinKind);
const TString& ToString(NKikimr::NKqp::EJoinAlgoType);

namespace NKikimr::NKqp {

bool HaveSameKeyType(const TRelOptimizerNode& left, const TJoinColumn& lhs,
                     const TRelOptimizerNode& right, const TJoinColumn& rhs);

// Candidate joins borrow key vectors from the hypergraph to avoid copying
// column names for every plan. The graph must outlive the internal nodes.
// ConvertFromInternal copies the winner's keys before predicate completion.
struct TJoinOptimizerNodeInternal : public IBaseOptimizerNode {
    TJoinOptimizerNodeInternal(
        const std::shared_ptr<IBaseOptimizerNode>& left,
        const std::shared_ptr<IBaseOptimizerNode>& right,
        const TVector<TJoinColumn>& leftJoinKeys,
        const TVector<TJoinColumn>& rightJoinKeys,
        const EJoinKind joinType,
        const EJoinAlgoType joinAlgo,
        const bool leftAny,
        const bool rightAny
    )
        : IBaseOptimizerNode(JoinNodeType)
        , LeftArg(left)
        , RightArg(right)
        , LeftJoinKeys(leftJoinKeys)
        , RightJoinKeys(rightJoinKeys)
        , JoinType(joinType)
        , JoinAlgo(joinAlgo)
        , LeftAny(leftAny)
        , RightAny(rightAny)
    {
        Y_ENSURE(LeftJoinKeys.size() == RightJoinKeys.size());
    }

    virtual ~TJoinOptimizerNodeInternal() = default;
    virtual TVector<TString> Labels() {
        auto res = LeftArg->Labels();
        auto rightLabels = RightArg->Labels();
        res.insert(res.begin(),rightLabels.begin(),rightLabels.end());
        return res;
    }

    virtual void Print(std::stringstream& stream, int ntabs) {
        for (int i = 0; i < ntabs; ++i){
            stream << "   ";
        }

        stream << ToString(JoinType) << "," << ToString(JoinAlgo) << " ";

        for (size_t i = 0; i < LeftJoinKeys.size(); ++i){
            stream
                << LeftJoinKeys[i].RelName << "." << LeftJoinKeys[i].AttributeName
                << "="
                << RightJoinKeys[i].RelName << "." << RightJoinKeys[i].AttributeName << ",";
        }
        stream << "\n";


        for (int i = 0; i < ntabs; ++i){
            stream << "   ";
        }
        stream << "  ";
        stream << "Shuffled By: ";
        if (ShuffleLeftSideByOrderingIdx == TJoinOptimizerNodeInternal::DontShuffle) {
            stream << "Don't shuffle";
        } else if (ShuffleLeftSideByOrderingIdx == TJoinOptimizerNodeInternal::NoOrdering) {
            stream << "No ordering";
        } else {
            stream << ShuffleLeftSideByOrderingIdx;
        }
        stream << "\n";

        LeftArg->Print(stream, ntabs + 1);

        for (int i = 0; i < ntabs; ++i){
            stream << "   ";
        }
        stream << "  ";
        stream << "Shuffled By: " << ShuffleRightSideByOrderingIdx << "\n";
        RightArg->Print(stream, ntabs + 1);
    }

    std::shared_ptr<IBaseOptimizerNode> LeftArg;
    std::shared_ptr<IBaseOptimizerNode> RightArg;
    std::shared_ptr<TOptimizerStatistics> StatsBeforeFilter;
    const TVector<TJoinColumn>& LeftJoinKeys;
    const TVector<TJoinColumn>& RightJoinKeys;
    EJoinKind JoinType;
    EJoinAlgoType JoinAlgo;
    const bool LeftAny;
    const bool RightAny;

    // For partitioned joins, NoOrdering requests the join's own keys.
    // DontShuffle reuses the input as is. Nonnegative IDs name registered keys.
    enum {
        NoOrdering = -1,
        DontShuffle = -2
    };

    std::int64_t ShuffleLeftSideByOrderingIdx  = NoOrdering;
    std::int64_t ShuffleRightSideByOrderingIdx = NoOrdering;
};

// The provider has already computed the statistics and cost for this plan.
std::shared_ptr<TJoinOptimizerNodeInternal> MakeJoinInternal(
    TOptimizerStatistics&& stats,
    std::shared_ptr<IBaseOptimizerNode> left,
    std::shared_ptr<IBaseOptimizerNode> right,
    const TVector<TJoinColumn>& leftJoinKeys,
    const TVector<TJoinColumn>& rightJoinKeys,
    EJoinKind joinKind,
    EJoinAlgoType joinAlgo,
    bool leftAny,
    bool rightAny,
    const std::optional<TOrderingsStateMachine::TLogicalOrderings>& logicalOrderings
);

// Convert internal nodes to owning nodes. A subtree optimized separately
// may already have owning nodes, in which case we keep it unchanged.
std::shared_ptr<TJoinOptimizerNode> ConvertFromInternal(
    const std::shared_ptr<IBaseOptimizerNode>& internal,
    bool enableShuffleElimination,
    const TFDStorage* fdStorage
);

} // namespace NKikimr::NKqp
