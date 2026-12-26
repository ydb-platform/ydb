#pragma once

#include <util/generic/array_ref.h>
#include <util/generic/function_ref.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include "kqp_statistics.h"

#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <library/cpp/iterator/mapped.h>

#include <unordered_map>
#include <memory>
#include <map>
#include <sstream>
#include <utility>

#include "cbo_interesting_orderings.h"

namespace NYql {
struct TExprContext;
class TTypeAnnotationNode;
}

namespace NKikimr::NKqp {

// Enumerator names must match NYql for FromString/ToString compatibility.
// Boundary conversions use switch/case (see kqp_opt_join.cpp).
enum class EJoinAlgoType {
    Undefined,
    LookupJoin,
    LookupJoinReverse,
    MapJoin,
    GraceJoin,
    ReverseBlockJoin,
    StreamLookupJoin,
    MergeJoin
};

// StreamLookupJoin is not a subject for CBO and not included here.
static constexpr auto AllJoinAlgos = {
    EJoinAlgoType::LookupJoin,
    EJoinAlgoType::LookupJoinReverse,
    EJoinAlgoType::MapJoin,
    EJoinAlgoType::GraceJoin,
    EJoinAlgoType::ReverseBlockJoin,
    EJoinAlgoType::MergeJoin
};

// Extra work scoped to a single join. For A LEFT SEMI JOIN B, a provider
// can broadcast the distinct keys of B. Other uses of B still see all rows.
enum class EJoinPreparation : ui8 {
    None,
    DistinctRightKeys
};

struct TJoinImplementation {
    EJoinAlgoType Algo;
    EJoinPreparation Preparation = EJoinPreparation::None;
};

/**
 * OptimizerNodes are the internal representations of operators inside the
 * Cost-based optimizer. Currently we only support RelOptimizerNode - a node that
 * is an input relation to the equi-join, and JoinOptimizerNode - an inner join
 * that connects two sets of relations.
 */
enum EOptimizerNodeKind: ui32 {
    RelNodeType,
    JoinNodeType
};

/**
 * BaseOptimizerNode is a base class for the internal optimizer nodes
 * It records a pointer to statistics and records the current cost of the
 * operator tree, rooted at this node
 */
class IBaseOptimizerNode {
public:
    EOptimizerNodeKind Kind;
    TOptimizerStatistics Stats;

    explicit IBaseOptimizerNode(EOptimizerNodeKind k)
        : Kind(k)
    {
    }

    IBaseOptimizerNode(EOptimizerNodeKind k, TOptimizerStatistics s)
        : Kind(k)
        , Stats(std::move(s))
    {
    }

    virtual TVector<TString> Labels() = 0;
    virtual void Print(std::stringstream& stream, int ntabs = 0) = 0;
};

enum EJoinKind: ui32 {
    InnerJoin,
    LeftJoin,
    RightJoin,
    OuterJoin,
    LeftOnly /* == LeftAntiJoin */,
    RightOnly /* == RightAntiJoin */,
    LeftSemi,
    RightSemi,
    Cross,
    Exclusion
};

EJoinKind ConvertToJoinKind(const TString& joinString);
TString ConvertToJoinString(const EJoinKind kind);

// A theta join connects the inputs like an inner join, but without an
// equality key it tests the Cartesian product. Price those pairs before
// applying residual predicates, including when search falls back.
inline EJoinKind JoinExecutionKind(EJoinKind kind, size_t keyCount) {
    return kind == InnerJoin && keyCount == 0 ? Cross : kind;
}

inline void ApplyJoinFilterSelectivity(TOptimizerStatistics& stats, double selectivity) {
    stats.Nrows *= selectivity;
    stats.ByteSize *= selectivity;
    stats.Selectivity *= selectivity;
}

struct TCardinalityHints {
    enum ECardOperation: ui32 {
        Add,
        Subtract,
        Multiply,
        Divide,
        Replace
    };

    struct TCardinalityHint {
        TVector<TString> JoinLabels;
        ECardOperation Operation;
        double Value;
        TString StringRepr;
        bool Applied = false;

        double ApplyHint(double originalValue) {
            Applied = true;

            switch (Operation) {
                case Add:      return originalValue + Value;
                case Subtract: return originalValue - Value;
                case Multiply: return originalValue * Value;
                case Divide:   return originalValue / Value;
                case Replace:  return Value;
            }
        }
    };

    TVector<TCardinalityHint> Hints;
    void PushBack(TVector<TString> labels, ECardOperation op, double value, TString stringRepr) {
        Hints.push_back({.JoinLabels = std::move(labels), .Operation = op, .Value = value, .StringRepr = std::move(stringRepr)});
    }
};

struct TJoinAlgoHints {
    struct TJoinAlgoHint {
        TVector<TString> JoinLabels;
        EJoinAlgoType Algo;
        TString StringRepr;
        bool Applied = false;
    };

    TVector<TJoinAlgoHint> Hints;

    void PushBack(TVector<TString> labels, EJoinAlgoType algo, TString stringRepr) {
        Hints.push_back({.JoinLabels = std::move(labels), .Algo = algo, .StringRepr = std::move(stringRepr)});
    }
};

struct TJoinOrderHints {
    class ITreeNode {
    public:
        enum EKind: ui32 {
            Relation,
            Join
        };

        virtual TVector<TString> Labels() = 0;

        bool IsRelation() { return Type == Relation; }
        bool IsJoin()     { return Type == Join; }

        virtual ~ITreeNode() = default;

        ui32 Type;
    };

    struct TJoinNode: public ITreeNode {
        TJoinNode(std::shared_ptr<ITreeNode> lhs, std::shared_ptr<ITreeNode> rhs)
            : Lhs(std::move(lhs))
            , Rhs(std::move(rhs))
        {
            this->Type = ITreeNode::Join;
        }

        TVector<TString> Labels() override {
            auto labels = Lhs->Labels();
            auto rhsLabels = Rhs->Labels();
            labels.insert(labels.end(), std::make_move_iterator(rhsLabels.begin()), std::make_move_iterator(rhsLabels.end()));
            return labels;
        }

        std::shared_ptr<ITreeNode> Lhs;
        std::shared_ptr<ITreeNode> Rhs;
    };

    struct TRelationNode: public ITreeNode {
        explicit TRelationNode(TString label)
            : Label(std::move(label))
        {
            this->Type = ITreeNode::Relation;
        }

        TVector<TString> Labels() override { return {Label}; }

        TString Label;
    };

    struct TJoinOrderHint {
        std::shared_ptr<ITreeNode> Tree;
        TString StringRepr;
        bool Applied = false;
    };

    TVector<TJoinOrderHint> Hints;

    void PushBack(std::shared_ptr<ITreeNode> hintTree, TString stringRepr) {
        Hints.push_back({.Tree = std::move(hintTree), .StringRepr = std::move(stringRepr)});
    }
};

struct TOptimizerHints {
    std::shared_ptr<TCardinalityHints> BytesHints        = std::make_shared<TCardinalityHints>();
    std::shared_ptr<TCardinalityHints> CardinalityHints  = std::make_shared<TCardinalityHints>();
    std::shared_ptr<TJoinAlgoHints>    JoinAlgoHints     = std::make_shared<TJoinAlgoHints>();
    std::shared_ptr<TJoinOrderHints>   JoinOrderHints    = std::make_shared<TJoinOrderHints>();

    TVector<TString> GetUnappliedString();

    /*
     *   The function accepts string with four type of expressions: array of (JoinAlgo | Rows | Bytes | JoinOrder):
     *   1) JoinAlgo(t1 t2 ... tn Map | Grace | Lookup) to change join algo for join, where these labels take part
     *   2) Rows(t1 t2 ... tn (*|/|+|-|#) Number) to change cardinality for join, where these labels take part or labels only
     *   3) Bytes(t1 t2 ... tn (*|/|+|-|#) Number) to change byte size for join, where these labels take part or labels only
     *   4) JoinOrder( (t1 t2) (t3 (t4 ...)) ) - fixate this join subtree in the general join tree
     */
    static TOptimizerHints Parse(const TString&);
};

// A provider reads the keys of a cut synchronously. They may belong to
// several graph edges, so gather references without copying column names.
class TJoinKeyList {
    static constexpr auto Dereference = [](const TJoinColumn* key) -> const TJoinColumn& { return *key; };

public:
    TJoinKeyList() = default;

    TJoinKeyList(const TVector<TJoinColumn>& keys Y_LIFETIME_BOUND) {
        for (const auto& key : keys) {
            Add(key);
        }
    }

    void Add(const TJoinColumn& key) { Keys_.push_back(&key); }
    bool empty() const { return Keys_.empty(); }
    size_t size() const { return Keys_.size(); }
    const TJoinColumn& operator[](size_t i) const { return *Keys_[i]; }
    auto begin() const { return TMappedIterator(Keys_.begin(), Dereference); }
    auto end() const { return TMappedIterator(Keys_.end(), Dereference); }

private:
    TStackVec<const TJoinColumn*, 8> Keys_;
};

struct TJoinInput {
    const IBaseOptimizerNode& Plan;
    const TJoinKeyList& Keys;
};

struct IProviderContext {
    virtual ~IProviderContext() = default;

    // Offer extra implementations after the direct algorithms. Each must
    // preserve the logical join and have a corresponding plan reconstruction.
    virtual TConstArrayRef<TJoinImplementation> AdditionalJoinImplementations(EJoinKind) const {
        return {};
    }

    // For a feasible implementation, visit the effective inputs including
    // preparation costs. Check feasibility here: B may be too large for a
    // map join even when DISTINCT(B.keys) fits. Never modify a memo entry.
    using TVisitInputs = TFunctionRef<void(const TOptimizerStatistics&, const TOptimizerStatistics&)>;
    virtual void WithPreparedInputs(TJoinImplementation, EJoinKind, TJoinInput, TJoinInput, TVisitInputs) const {}

    virtual double ComputeJoinCost(
        const TOptimizerStatistics& leftStats,
        const TOptimizerStatistics& rightStats,
        const double outputRows,
        const double outputByteSize,
        EJoinAlgoType joinAlgo) const = 0;

    virtual TOptimizerStatistics ComputeJoinStats(
        const TOptimizerStatistics& leftStats,
        const TOptimizerStatistics& rightStats,
        const TJoinKeyList& leftJoinKeys,
        const TJoinKeyList& rightJoinKeys,
        EJoinAlgoType joinAlgo,
        EJoinKind joinKind,
        TCardinalityHints::TCardinalityHint* maybeHint = nullptr) const = 0;

    virtual TOptimizerStatistics ComputeJoinStatsV1(
        const TOptimizerStatistics& leftStats,
        const TOptimizerStatistics& rightStats,
        const TJoinKeyList& leftJoinKeys,
        const TJoinKeyList& rightJoinKeys,
        EJoinAlgoType joinAlgo,
        EJoinKind joinKind,
        TCardinalityHints::TCardinalityHint* maybeHint,
        bool shuffleLeftSide,
        bool shuffleRightSide) const = 0;

    virtual TOptimizerStatistics ComputeJoinStatsV2(
        const TOptimizerStatistics& leftStats,
        const TOptimizerStatistics& rightStats,
        const TJoinKeyList& leftJoinKeys,
        const TJoinKeyList& rightJoinKeys,
        EJoinAlgoType joinAlgo,
        EJoinKind joinKind,
        TCardinalityHints::TCardinalityHint* maybeHint,
        bool shuffleLeftSide,
        bool shuffleRightSide,
        TCardinalityHints::TCardinalityHint* maybeBytesHint) const = 0;

    virtual bool IsJoinApplicable(
        const std::shared_ptr<IBaseOptimizerNode>& left,
        const std::shared_ptr<IBaseOptimizerNode>& right,
        const TJoinKeyList& leftJoinKeys,
        const TJoinKeyList& rightJoinKeys,
        EJoinAlgoType joinAlgo,
        EJoinKind joinKind) = 0;
};

/**
 * Default provider context with default cost and stats computation.
 */
struct TBaseProviderContext: public IProviderContext {
    TBaseProviderContext() {}

    double ComputeJoinCost(
        const TOptimizerStatistics& leftStats,
        const TOptimizerStatistics& rightStats,
        const double outputRows,
        const double outputByteSize,
        EJoinAlgoType joinAlgo) const override;

    bool IsJoinApplicable(
        const std::shared_ptr<IBaseOptimizerNode>& leftStats,
        const std::shared_ptr<IBaseOptimizerNode>& rightStats,
        const TJoinKeyList& leftJoinKeys,
        const TJoinKeyList& rightJoinKeys,
        EJoinAlgoType joinAlgo,
        EJoinKind joinKind) override;

    TOptimizerStatistics ComputeJoinStats(
        const TOptimizerStatistics& leftStats,
        const TOptimizerStatistics& rightStats,
        const TJoinKeyList& leftJoinKeys,
        const TJoinKeyList& rightJoinKeys,
        EJoinAlgoType joinAlgo,
        EJoinKind joinKind,
        TCardinalityHints::TCardinalityHint* maybeHint = nullptr) const override;

    TOptimizerStatistics ComputeJoinStatsV1(
        const TOptimizerStatistics& leftStats,
        const TOptimizerStatistics& rightStats,
        const TJoinKeyList& leftJoinKeys,
        const TJoinKeyList& rightJoinKeys,
        EJoinAlgoType joinAlgo,
        EJoinKind joinKind,
        TCardinalityHints::TCardinalityHint* maybeHint,
        bool shuffleLeftSide,
        bool shuffleRightSide) const override;

    TOptimizerStatistics ComputeJoinStatsV2(
        const TOptimizerStatistics& leftStats,
        const TOptimizerStatistics& rightStats,
        const TJoinKeyList& leftJoinKeys,
        const TJoinKeyList& rightJoinKeys,
        EJoinAlgoType joinAlgo,
        EJoinKind joinKind,
        TCardinalityHints::TCardinalityHint* maybeHint,
        bool shuffleLeftSide,
        bool shuffleRightSide,
        TCardinalityHints::TCardinalityHint* maybeBytesHint) const override;

    static const TBaseProviderContext& Instance();
};

/**
 * RelOptimizerNode adds a label to base class
 * This is the label assinged to the input by equi-Join
 */
struct TRelOptimizerNode: public IBaseOptimizerNode {
    TString Label;
    // Model-only relations have no input expression. A supplied null annotation means its type is unknown.
    std::optional<const NYql::TTypeAnnotationNode*> InputType;

    TRelOptimizerNode(TString label, TOptimizerStatistics stats)
        : IBaseOptimizerNode(RelNodeType, std::move(stats))
        , Label(std::move(label))
    {
    }

    virtual ~TRelOptimizerNode() {}

    TVector<TString> Labels() override;
    void Print(std::stringstream& stream, int ntabs = 0) override;
};

// The caller owns the expression. Its ID is stable across orientations
// and implementations. Selectivity estimates the fraction of pairs accepted
// when the expression runs as a scalar filter.
struct TJoinPredicate {
    ui32 Id;
    TVector<TString> Relations;
    double Selectivity;

    // An optional equality implementation, oriented like the original join.
    // For A.x + B.y = C.z the left column names the computed sum. The
    // dependencies still include A, B and C, so A alone cannot supply it.
    struct TKey {
        TJoinColumn Left;
        TJoinColumn Right;
    };
    std::optional<TKey> Key = std::nullopt;
};

/**
 * JoinOptimizerNode records the left and right arguments of the join
 * as well as the set of join conditions.
 * It also has methods to compute the statistics and cost of a join,
 * based on pre-computed costs and statistics of the children.
 */
struct TJoinOptimizerNode: public IBaseOptimizerNode {
    std::shared_ptr<IBaseOptimizerNode> LeftArg;
    std::shared_ptr<IBaseOptimizerNode> RightArg;
    TVector<TJoinColumn> LeftJoinKeys;
    TVector<TJoinColumn> RightJoinKeys;
    TVector<TJoinPredicate> JoinFilters;
    // Predicates evaluated on the join's output, after any null extension.
    TVector<std::pair<TJoinColumn, TJoinColumn>> PostJoinConditions;
    TVector<TJoinPredicate> PostJoinFilters;
    // Stats describes the filtered result consumed by the parent.
    std::shared_ptr<TOptimizerStatistics> StatsBeforeFilter;
    EJoinKind JoinType;
    EJoinAlgoType JoinAlgo;
    EJoinPreparation Preparation = EJoinPreparation::None;
    /////////////////// 'ANY' flag means leaving only one row from the join side.
    bool LeftAny;
    bool RightAny;
    ///////////////////
    bool IsReorderable;

    // Columns the CBO wants each input *re-shuffled by* before this join. Empty means
    // "don't shuffle" (either SE eliminated it, or shuffle is not needed, e.g. MapJoin).
    TVector<TJoinColumn> ShuffleLeftSideBy;
    TVector<TJoinColumn> ShuffleRightSideBy;

    TJoinOptimizerNode(const std::shared_ptr<IBaseOptimizerNode>& left,
                       const std::shared_ptr<IBaseOptimizerNode>& right,
                       TVector<TJoinColumn> leftKeys,
                       TVector<TJoinColumn> rightKeys,
                       const EJoinKind joinType,
                       const EJoinAlgoType joinAlgo,
                       bool leftAny,
                       bool rightAny,
                       bool nonReorderable = false);
    virtual ~TJoinOptimizerNode() {}

    // Both INNER ... ON p and a filtered CROSS JOIN must enforce p.
    // Only a bare Cartesian product can be omitted from a cycle.
    EJoinKind LogicalJoinKind() const {
        return JoinType == Cross && !JoinFilters.empty() ? InnerJoin : JoinType;
    }

    TVector<TString> Labels() override;
    void Print(std::stringstream& stream, int ntabs = 0) override;
};

struct TCBOOptimizerStats {
    // TreesTotal counts CBO candidates that reached the CBO-enabled path.
    // TreesOptimized counts candidates for which join enumeration completed.
    ui64 TreesTotal = 0;
    ui64 TreesOptimized = 0;
};

class IOptimizerNew {
public:
    using TPtr = std::shared_ptr<IOptimizerNew>;
    IProviderContext& Pctx;

    explicit IOptimizerNew(IProviderContext& ctx)
        : Pctx(ctx)
    {
    }

    virtual ui64 CountCC([[maybe_unused]] const std::shared_ptr<TJoinOptimizerNode>& joinTree, [[maybe_unused]] const TOptimizerHints& hints = {}) {  return 0; }

    virtual ~IOptimizerNew() = default;

    virtual std::shared_ptr<TJoinOptimizerNode> JoinSearch(
        const std::shared_ptr<TJoinOptimizerNode>& joinTree,
        const TOptimizerHints& hints = {},
        TCBOOptimizerStats* stats = nullptr) = 0;
};

struct TCBOSettings {
    ui32 CBOTimeout = 1'000ULL; // 1s
    ui32 CBOHardTimeout = UINT32_MAX; // disabled by default
    ui32 ShuffleEliminationJoinNumCutoff = 14;
    bool ShuffleEliminationBothSides = false;
};

class IOptimizerFactory: private TNonCopyable {
public:
    using TPtr = std::shared_ptr<IOptimizerFactory>;
    using TLogger = std::function<void(const TString&)>;

    virtual ~IOptimizerFactory() = default;

    virtual IOptimizerNew::TPtr MakeJoinCostBasedOptimizerNative(IProviderContext& pctx, NYql::TExprContext& ctx, const TCBOSettings& settings) const = 0;

    struct TPGSettings {
        TLogger Logger = [](const TString&) {};
    };
    virtual IOptimizerNew::TPtr MakeJoinCostBasedOptimizerPG(IProviderContext& pctx, NYql::TExprContext& ctx, const TPGSettings& settings) const = 0;
};

} // namespace NKikimr::NKqp
