#pragma once

#include <ydb/core/kqp/opt/cbo/cbo_optimizer_new.h>

const TString& ToString(NKikimr::NKqp::EJoinKind);
const TString& ToString(NKikimr::NKqp::EJoinAlgoType);

namespace NKikimr::NKqp {

using TJoinPlan = std::shared_ptr<IBaseOptimizerNode>;

bool HaveSameKeyType(const TRelOptimizerNode& left, const TJoinColumn& lhs,
                     const TRelOptimizerNode& right, const TJoinColumn& rhs);

// One edge bridging the two inputs supplies the ordered hash keys for both
// sides. Each flag requests a shuffle on that side. A clear flag reuses the
// input's existing partitioning. The join still checks the other predicates.
//
// At AB | C with edges A.x = C.x and B.y = C.y, choosing the second edge
// lets us reuse AB partitioned by B.y and shuffle only C by C.y.
struct TJoinShuffle {
    size_t EdgeIndex = 0; // Index among the crossing edges of this cut.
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
        EJoinAlgoType joinAlgo,
        const bool leftAny,
        const bool rightAny
    )
        : IBaseOptimizerNode(JoinNodeType, std::move(stats))
        , LeftArg(left)
        , RightArg(right)
        , JoinType(joinType)
        , JoinAlgo(joinAlgo)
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
    EJoinAlgoType JoinAlgo;
    const bool LeftAny;
    const bool RightAny;

    // If still unset at materialization, a partitioned join defaults to
    // shuffling both inputs on the primary edge.
    std::optional<TJoinShuffle> Shuffle;
};

} // namespace NKikimr::NKqp
