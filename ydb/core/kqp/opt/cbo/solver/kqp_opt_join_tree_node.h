#pragma once

#include <ydb/core/kqp/opt/cbo/cbo_optimizer_new.h>

const TString& ToString(NKikimr::NKqp::EJoinKind);
const TString& ToString(NKikimr::NKqp::EJoinAlgoType);
const TString& ToString(NKikimr::NKqp::EJoinPreparation);

namespace NKikimr::NKqp {

using TJoinPlan = std::shared_ptr<IBaseOptimizerNode>;

bool HaveSameKeyType(const TRelOptimizerNode& left, const TJoinColumn& lhs,
                     const TRelOptimizerNode& right, const TJoinColumn& rhs);

// A partitioned join can exchange either input or both. The chosen
// crossing edge identifies the paired hash arguments in their exact order.
struct TJoinExchange {
    size_t Edge = 0;
    bool Left = false;
    bool Right = false;

    // Cross joins always broadcast, even when using a hash join operator.
    static bool IsPartitioned(EJoinKind kind, EJoinAlgoType algo) {
        return kind != Cross && (algo == EJoinAlgoType::GraceJoin || algo == EJoinAlgoType::ReverseBlockJoin);
    }
};

// A candidate records the operator and its physical decisions. The relation
// sets of its children determine the cut, so no keys need to outlive search.
struct TJoinOptimizerNodeInternal : public IBaseOptimizerNode {
    TJoinOptimizerNodeInternal(
        TOptimizerStatistics&& stats,
        const TJoinPlan& left,
        const TJoinPlan& right,
        const EJoinKind joinType,
        TJoinImplementation implementation,
        const bool leftAny,
        const bool rightAny
    )
        : IBaseOptimizerNode(JoinNodeType, std::move(stats))
        , LeftArg(left)
        , RightArg(right)
        , JoinType(joinType)
        , Implementation(implementation)
        , LeftAny(leftAny)
        , RightAny(rightAny)
    {}

    virtual ~TJoinOptimizerNodeInternal() = default;

    TVector<TString> Labels() override {
        auto res = LeftArg->Labels();
        auto rightLabels = RightArg->Labels();
        res.insert(res.begin(), rightLabels.begin(), rightLabels.end());
        return res;
    }

    void Print(std::stringstream& stream, int ntabs) override;

    TJoinPlan LeftArg;
    TJoinPlan RightArg;
    std::shared_ptr<TOptimizerStatistics> StatsBeforeFilter;
    EJoinKind JoinType;
    TJoinImplementation Implementation;
    const bool LeftAny;
    const bool RightAny;

    // With no distribution rule the executor shuffles both inputs
    // of a partitioned join on the primary edge.
    std::optional<TJoinExchange> Exchange;
};

} // namespace NKikimr::NKqp
