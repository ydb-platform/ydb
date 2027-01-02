#pragma once

#include "kqp_rbo.h"
#include "kqp_rbo_context.h"

/**
 * Collection of transformation rules
 */

namespace NKikimr {
namespace NKqp {

class TExpandInsertRevertRule final: public IRule {
public:
    TExpandInsertRevertRule()
        : IRule("Expand INSERT OR REVERT", ERuleProperties::RequireOutputIUs) {}

    bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    bool MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

// A Replicate becomes a stage with several outputs, which needs channel spilling.
// Give each non-primary output a copy when separate evaluation is safe; the last
// output reads the producer itself. Enable after logical rewrites and pruning,
// before read pushdown. Stage assignment rejects remaining sharing without spilling.
class TExpandReplicateRule final: public IRule {
public:
    TExpandReplicateRule()
        : IRule("Expand Replicate", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {}

    bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    bool MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Analyzes filter expressions, finds potential join conditions and if they are in the form of
 * expressions (i.e. not just equalities of columns) - creates expressions to generate new columns,
 * rewrites the filter to use these columns and create a map operator below filter that generates these columns
 */
class TExtractJoinExpressionsRule : public IRule {
  public:
    TExtractJoinExpressionsRule() : IRule("Extract join expressions", ERuleProperties::RequireOutputIUs) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual bool MatchAndApply(TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

class TEliminateZeroLimitRule final: public IRule {
public:
    TEliminateZeroLimitRule()
        : IRule("Eliminate zero limit", ERuleProperties::RequireParents | ERuleProperties::RequireTypes | ERuleProperties::RequireLiveness) {}

    bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    bool MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Rewrites scalar subplans into cross join plans
 */
class TInlineScalarSubplanRule : public IRule {
  public:
    TInlineScalarSubplanRule() : IRule("Inline scalar subplan", ERuleProperties::RequireParents | ERuleProperties::RequireTypes | ERuleProperties::RequireMetadata) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input, const TPlanProps& props) const override;
    virtual bool MatchAndApply(TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
 * Rewrites a correlated [NOT] EXISTS or [NOT] IN conjunct into a semi or anti join: the
 * correlated predicates become join keys and join filters, so no dependent join is needed.
 * Runs before the other inlining rules, which decorrelate whatever this rule leaves.
 */
class TPullUpCorrelatedPredicateRule : public ISimplifiedRule {
  public:
    TPullUpCorrelatedPredicateRule() : ISimplifiedRule("Pull up correlated predicate", ERuleProperties::RequireTypes) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input, const TPlanProps& props) const override;
    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

class TInlineSimpleInExistsSubplanRule : public ISimplifiedRule {
  public:
    TInlineSimpleInExistsSubplanRule()
        : ISimplifiedRule("Inline simple in or exists subplan",
                          ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs | ERuleProperties::RequireTypes) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input, const TPlanProps& props) const override;
    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

class TInlineGenericInExistsSubplanRule : public ISimplifiedRule {
  public:
    TInlineGenericInExistsSubplanRule() : ISimplifiedRule("Inline generic in or exists subplan", ERuleProperties::RequireParents | ERuleProperties::RequireTypes | ERuleProperties::RequireMetadata) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input, const TPlanProps& props) const override;
    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
 * Dependent join decorrelation based on Neumann "Unnesting Arbitrary Queries".
 */

class TRewriteDependentJoinToCrossJoinRule: public ISimplifiedRule {
public:
    TRewriteDependentJoinToCrossJoinRule()
        : ISimplifiedRule("Rewrite dependent join into cross join", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

class TRewriteDependentJoinToCrossJoinNoFreeVarsRule: public ISimplifiedRule {
public:
    TRewriteDependentJoinToCrossJoinNoFreeVarsRule()
        : ISimplifiedRule("Rewrite dependent join into cross join when input does not have free vars",
                          ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

class TEliminateDependentJoinDomainRule: public ISimplifiedRule {
public:
    TEliminateDependentJoinDomainRule()
        : ISimplifiedRule("Eliminate dependent join domain", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

class TPushDependentJoinThroughFilterRule: public ISimplifiedRule {
public:
    TPushDependentJoinThroughFilterRule()
        : ISimplifiedRule("Push dependent join through filter", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

class TPushDependentJoinThroughMapRule: public ISimplifiedRule {
public:
    TPushDependentJoinThroughMapRule()
        : ISimplifiedRule("Push dependent join through map", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

class TPushDependentJoinThroughAggregateRule: public ISimplifiedRule {
public:
    TPushDependentJoinThroughAggregateRule()
        : ISimplifiedRule("Push dependent join through aggregate", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

class TPushDependentJoinThroughUnionAllRule: public ISimplifiedRule {
public:
    TPushDependentJoinThroughUnionAllRule()
        : ISimplifiedRule("Push dependent join through union all", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

class TPushDependentJoinThroughJoinRule: public ISimplifiedRule {
public:
    TPushDependentJoinThroughJoinRule()
        : ISimplifiedRule("Push dependent join through join", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

class TPushDependentJoinThroughReplicateRule: public ISimplifiedRule {
public:
    TPushDependentJoinThroughReplicateRule()
        : ISimplifiedRule("Push dependent join through replicate", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

class TPushDependentJoinThroughSortRule: public ISimplifiedRule {
public:
    TPushDependentJoinThroughSortRule()
        : ISimplifiedRule("Push dependent join through sort", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

class TPushDependentJoinThroughLimitRule: public ISimplifiedRule {
public:
    TPushDependentJoinThroughLimitRule()
        : ISimplifiedRule("Push dependent join through limit", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

class TDependentJoinNotSupportedRule: public ISimplifiedRule {
public:
    TDependentJoinNotSupportedRule()
        : ISimplifiedRule("Dependent join not supported", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Inline join filters
 */
class TInlineJoinFiltersRule : public ISimplifiedRule {
  public:
    explicit TInlineJoinFiltersRule(bool fullJoinsOnly = false)
        : ISimplifiedRule("Inline join filters", ERuleProperties::RequireParents | ERuleProperties::RequireTypes | ERuleProperties::RequireMetadata)
        , FullJoinsOnly(fullJoinsOnly)
    {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;

  private:
    const bool FullJoinsOnly;
};

/**
 * Rewrite right join into left join
 * Swap arguments and rearrange join conditions
 */
class TRewriteRightJoinRule : public ISimplifiedRule {
  public:
    TRewriteRightJoinRule() : ISimplifiedRule("Rewrite right join", ERuleProperties::RequireParents ) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
 * Rewrite join into index lookup join if possible.
 */
class TRewriteJoinToIndexLookupJoinRule: public ISimplifiedRule {
public:
    TRewriteJoinToIndexLookupJoinRule()
        : ISimplifiedRule("Rewrite join into index lookup join", ERuleProperties::RequireParents | ERuleProperties::RequireTypes | ERuleProperties::RequireMetadata) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Remove a left join when the right side cannot change left-side row multiplicity
 * and no right-side output is used above the join.
 */
class TEliminateLeftJoinRule : public ISimplifiedRule {
  public:
    TEliminateLeftJoinRule() : ISimplifiedRule("Eliminate left join", ERuleProperties::RequireParents | ERuleProperties::RequireMetadata | ERuleProperties::RequireLiveness) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
 * Compute identical aggregations of an aggregate once, such as COUNT(*) in both SELECT and HAVING.
 * A Map above the aggregate copies the result to the outputs of the others.
 */
class TEliminateDuplicateAggregationsRule : public ISimplifiedRule {
  public:
    TEliminateDuplicateAggregationsRule() : ISimplifiedRule("Eliminate duplicate aggregations", ERuleProperties::RequireParents) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
 * Expand distinct aggregation.
 */
class TExpandDistinctAggregationRule: public ISimplifiedRule {
public:
    TExpandDistinctAggregationRule()
        : ISimplifiedRule("Expand distinct aggregation rule", ERuleProperties::RequireParents | ERuleProperties::RequireTypes) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Expand a logical grouping sets, currently only rollup is supported.
 */
class TExpandGroupingSetsRule: public ISimplifiedRule {
public:
    TExpandGroupingSetsRule()
        : ISimplifiedRule("Expand grouping sets rule", ERuleProperties::RequireParents | ERuleProperties::RequireTypes) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Rewrite aggregates over a whole partition window into an aggregation joined back to the window input.
 */
class TExpandWholePartitionWindowRule: public ISimplifiedRule {
public:
    TExpandWholePartitionWindowRule()
        : ISimplifiedRule("Expand whole partition window rule", ERuleProperties::RequireParents | ERuleProperties::RequireTypes) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/***
 * Fuse two consequtive filters
 */
class TFuseFiltersRule : public ISimplifiedRule {
  public:
    TFuseFiltersRule() : ISimplifiedRule("Fuse filters", ERuleProperties::RequireParents) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

class TEliminateDuplicateSortKeysRule final: public IRule {
public:
    TEliminateDuplicateSortKeysRule()
        : IRule("Eliminate duplicate sort keys", /*props=*/0) {}

    bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    bool MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Push limit into sort operator
 */
class TPushLimitIntoSortRule : public ISimplifiedRule {
  public:
    TPushLimitIntoSortRule() : ISimplifiedRule("Push limit into sort operator", ERuleProperties::RequireParents) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
 * Move Map definitions into the Map below when they use only its input
 */
class TPushMapElementsIntoMapRule : public ISimplifiedRule {
  public:
    TPushMapElementsIntoMapRule() : ISimplifiedRule("Push map elements into map", ERuleProperties::RequireOutputIUs) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
 * Push Map definitions below Filter, Limit, Sort and Join inputs
 */
class TPushMapElementsThroughInputRule : public ISimplifiedRule {
  public:
    TPushMapElementsThroughInputRule() : ISimplifiedRule("Push map elements through input operator", ERuleProperties::RequireOutputIUs) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
 * Push filter though non-projecting map
 */
class TPushFilterUnderMapRule : public ISimplifiedRule {
  public:
    TPushFilterUnderMapRule()
        : ISimplifiedRule("Push filter under map", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
 * Push filter through aggregate.
 */
class TPushFilterThroughAggregateRule : public ISimplifiedRule {
  public:
    TPushFilterThroughAggregateRule() : ISimplifiedRule("Push filter through aggregate", ERuleProperties::RequireParents) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
 * Push filter into every input of union all.
 */
class TPushFilterThroughUnionAllRule : public ISimplifiedRule {
  public:
    TPushFilterThroughUnionAllRule() : ISimplifiedRule("Push filter through union all", ERuleProperties::RequireParents) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Add a top sort to every input of union all, keeping the top sort above it.
 */
class TPushTopSortThroughUnionAllRule : public ISimplifiedRule {
  public:
    TPushTopSortThroughUnionAllRule() : ISimplifiedRule("Push top sort through union all", ERuleProperties::RequireParents) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

class TEliminateTrueConjunctsRule final : public IRule {
public:
    TEliminateTrueConjunctsRule()
        : IRule("Eliminate true conjuncts", 0) {}

    bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    bool MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Extract common conjuncts from OR branches to expose top-level filters.
 */
class TExtractCommonConjunctsRule : public ISimplifiedRule {
  public:
    TExtractCommonConjunctsRule() : ISimplifiedRule("Extract common conjuncts", ERuleProperties::RequireParents) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
 * Push down filter through joins, adding join conditions to the join operator and potentially
 * converting left join into inner join
 */
class TPushFilterIntoJoinRule : public ISimplifiedRule {
  public:
    TPushFilterIntoJoinRule() : ISimplifiedRule("Push filter into join", ERuleProperties::RequireParents | ERuleProperties::RequireTypes) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
 * Push out simple join filter than can go on the left or right side of the join
 */
class TPushSimpleJoinFilterRule : public IRule {
  public:
    TPushSimpleJoinFilterRule() : IRule("Push simple join filter", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual bool MatchAndApply(TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

class TSimplifyJoinFiltersRule final : public IRule {
public:
    TSimplifyJoinFiltersRule()
        : IRule("Simplify constant join filters", 0) {}

    bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    bool MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

// Supply equality keys for joins that cannot run keyless.
class TAddKeylessJoinKeysRule final : public IRule {
public:
    TAddKeylessJoinKeysRule()
        : IRule("Add keys to keyless join", ERuleProperties::RequireOutputIUs) {}

    bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    bool MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Peephole predicate.
 */
class TPeepholePredicate : public ISimplifiedRule {
  public:
      TPeepholePredicate() : ISimplifiedRule("Peephole predicate", ERuleProperties::RequireParents | ERuleProperties::RequireTypes) {}

      virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
      virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Push ranges to read.
 */
class TPushRangesRule: public ISimplifiedRule {
public:
    TPushRangesRule(NYql::EStorageType applicableTableType)
        : ISimplifiedRule("Push ranges", ERuleProperties::RequireParents | ERuleProperties::RequireTypes | ERuleProperties::RequireMetadata
            | (applicableTableType == NYql::EStorageType::RowStorage ? ERuleProperties::RequireLiveness : 0u))
        , ApplicableTableType(applicableTableType) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
    NYql::EStorageType ApplicableTableType;
};

/**
 * Read a row table without ranges through an index whose key order matches the top-N sort over the read.
 */
class TSelectIndexForTopSortRule: public ISimplifiedRule {
public:
    TSelectIndexForTopSortRule()
        : ISimplifiedRule("Select index for top sort", ERuleProperties::RequireParents) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Read the whole index named by VIEW for a read which neither the range pushdown nor a lookup join redirected to it.
 */
class TExpandViewIndexReadRule: public ISimplifiedRule {
public:
    TExpandViewIndexReadRule()
        : ISimplifiedRule("Expand view index read", ERuleProperties::RequireParents) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Apply an unordered LIMIT and OFFSET to the qualifying index keys before fetching the main table rows.
 */
class TPushLimitThroughIndexLookupRule: public ISimplifiedRule {
public:
    TPushLimitThroughIndexLookupRule()
        : ISimplifiedRule("Push limit through index lookup", ERuleProperties::RequireParents) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Push down filter to olap read.
 */
class TPushOlapFilterRule : public ISimplifiedRule {
  public:
      TPushOlapFilterRule() : ISimplifiedRule("Push olap filter", ERuleProperties::RequireParents | ERuleProperties::RequireTypes) {}

      virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
      virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Push down projection to olap read.
 */
class TPushOlapProjectionRule : public ISimplifiedRule {
  public:
      TPushOlapProjectionRule() : ISimplifiedRule("Push olap projection", ERuleProperties::RequireParents | ERuleProperties::RequireTypes | ERuleProperties::RequireLiveness) {}

      virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
      virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Push down an intermediate aggregate to the column table read in its stage.
 */
class TPushOlapAggregateRule : public ISimplifiedRule {
  public:
      TPushOlapAggregateRule() : ISimplifiedRule("Push olap aggregate", ERuleProperties::RequireParents | ERuleProperties::RequireTypes) {}

      virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
      virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Disable blocks on columns limit.
 */
class TDisableBlocksOnColumnsLimitRule : public IRule {
public:
    TDisableBlocksOnColumnsLimitRule()
        : IRule("Disable blocks on columns limit", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {}

    bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    bool MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Create inital CBO Tree
 */
class TBuildInitialCBOTreeRule : public ISimplifiedRule {
  public:
    TBuildInitialCBOTreeRule()
        : ISimplifiedRule("Building initial CBO tree", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
 * Expand CBO Tree
 */
class TExpandCBOTreeRule : public ISimplifiedRule {
  public:
    TExpandCBOTreeRule()
        : ISimplifiedRule("Expand CBO tree", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
* Pull up a map that is stuck above CBO tree
*/
class TPullUpMapOverCBORule : public ISimplifiedRule {
  public:
    TPullUpMapOverCBORule() : ISimplifiedRule("Pull up map over CBO", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {}

    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
 * Optimize CBO Tree
 */
class TOptimizeCBOTreeRule : public ISimplifiedRule {
  public:
    TOptimizeCBOTreeRule()
        : ISimplifiedRule("Optimize CBO tree", ERuleProperties::RequireParents | ERuleProperties::RequireTypes | ERuleProperties::RequireStatistics) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
 * Inline unoptimized CBO tree back into the plan
 */
class TInlineCBOTreeRule : public ISimplifiedRule {
  public:
    TInlineCBOTreeRule() : ISimplifiedRule("Inline unoptimized CBO tree", ERuleProperties::RequireParents) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

class TMaterializeJoinKeyCastsStage final : public IRBOStage {
public:
    TMaterializeJoinKeyCastsStage() : IRBOStage("Materialize join key casts") {
        Props = ERuleProperties::RequireTypes;
    }
    void RunStage(TOpRoot& root, TRBOContext& ctx) override;
};

class TShareTableReadsStage final : public IRBOStage {
public:
    static bool CanFuseWithInput(const IUnaryOperator& op, const TRBOContext& ctx, const TPlanProps& props);

    explicit TShareTableReadsStage(bool allowChannelSpilling)
        : IRBOStage("Share table reads")
        , AllowChannelSpilling(allowChannelSpilling)
    {
        Props = ERuleProperties::RequireParents;
    }
    void RunStage(TOpRoot& root, TRBOContext& ctx) override;

private:
    const bool AllowChannelSpilling;
};

/**
 * Generate a stage graph for the plan and assign stage ids to operators
 */
class TAssignStagesStage final: public IRBOStage {
  public:
    TAssignStagesStage() : IRBOStage("Assign physical stages") {
        Props = ERuleProperties::RequireParents | ERuleProperties::RequireMetadata | ERuleProperties::RequireTypes
            | ERuleProperties::RequireLiveness;
    }
    void RunStage(TOpRoot& root, TRBOContext& ctx) override;
};

class TFuseColumnReadRule final : public IRule {
public:
    TFuseColumnReadRule() : IRule("Fuse a column read with its Map consumer", ERuleProperties::RequireParents) {}

    bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    bool MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Separate global constant folding stage
 */
class TConstantFoldingStage : public IRBOStage {
  public:
    TConstantFoldingStage();
    virtual void RunStage(TOpRoot &root, TRBOContext &ctx) override;
};

/**
 * Merge a nested UnionAll into its parent, turning a chain of binary unions into a single
 * own branches and merging it would hand that guarantee over to the parent.
 */
class TMergeUnionAllRule : public IRule {
  public:
    TMergeUnionAllRule()
        : IRule("Merge nested UnionAll", ERuleProperties::RequireParents | ERuleProperties::RequireOutputIUs) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual bool MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Propagate and assign hash functions on StageGraph connections.
 */
class TPropagateHashFuncStage : public IRBOStage {
  public:
    TPropagateHashFuncStage();
    virtual void RunStage(TOpRoot& root, TRBOContext& ctx) override;
};

/**
 * Propagate aggregate operator.
 */
class TPropagateAggregateThroughStageRule: public ISimplifiedRule {
public:
    TPropagateAggregateThroughStageRule()
        : ISimplifiedRule("Propagate aggregate operator through stages", ERuleProperties::RequireParents | ERuleProperties::RequireTypes | ERuleProperties::RequireMetadata) {
    }

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Propagate topsort operator.
 */
class TPropagateTopSortThroughStageRule : public ISimplifiedRule {
  public:
    TPropagateTopSortThroughStageRule() : ISimplifiedRule("Propagate topsort operator through stages", ERuleProperties::RequireParents | ERuleProperties::RequireTypes) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

class TFuseFilteredRowReadLimitsRule : public ISimplifiedRule {
public:
    TFuseFilteredRowReadLimitsRule() : ISimplifiedRule("Fuse limits over a filtered row read", ERuleProperties::RequireParents) {}

    bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) override;
};

/**
 * Propagate limit operator.
 */
class TPropagateLimitThroughStageRule : public ISimplifiedRule {
  public:
    TPropagateLimitThroughStageRule() : ISimplifiedRule("Propagate limit operator through stages", ERuleProperties::RequireParents) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input) const override;
    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

} // namespace NKqp
} // namespace NKikimr
