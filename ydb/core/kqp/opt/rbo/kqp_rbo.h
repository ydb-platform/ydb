#pragma once

#include <ydb/core/kqp/query_plan/query_plan.h>

#include "kqp_rbo_context.h"
#include <ydb/core/kqp/opt/kqp_opt.h>
#include <ydb/core/kqp/opt/rbo/kqp_operator.h>

#include <functional>
#include <optional>

namespace NKikimr {
namespace NKqp {

using namespace NOpt;

enum ERuleProperties: ui32 {
    RequireParents         = 0x01,
    RequireOutputIUs       = 0x02,
    RequireTypes           = 0x04 | RequireOutputIUs,
    RequireMetadata        = 0x08 | RequireOutputIUs,
    RequireStatistics      = 0x10 | RequireTypes | RequireMetadata,
    RequireLiveness        = 0x20 | RequireOutputIUs
  };

/**
 * Interface for transformation rule:
 *
 * The rule may contain various metadata such as its name and a list of properties it requires to be computed
 * And it currently has a MatchAndApply method that checks if the rule can be applied and makes in-place modifications
 * to the plan. It can also modify the input operator, in this case the optimizer will replace the old version with the new
 * in the updated plan.
 *
 * QuickMatch runs before required properties are computed. MatchAndApply must
 * report every rewrite, including in-place changes. On false the stage keeps
 * walking the current plan and reuses the properties it already computed.
 */
class IRule {
  public:
    IRule(TString name) : RuleName(name) {}
    IRule(TString name, ui32 props, bool logRule = true) : RuleName(name), Props(props), LogRule(logRule) {}

    virtual bool QuickMatch(const TIntrusivePtr<IOperator>&) const {
        return true;
    }
    virtual bool QuickMatch(const TIntrusivePtr<IOperator>& input, const TPlanProps&) const {
        return QuickMatch(input);
    }
    virtual bool MatchAndApply(TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) = 0;

    virtual ~IRule() = default;

    TString RuleName;
    ui32 Props{0x00};
    bool LogRule = false;
};

/**
 * A simplified rule returns the matched operator when not applicable, or its
 * replacement. Only a different pointer signals a match. Use IRule for
 * in-place changes that keep the matched operator.
 */
class ISimplifiedRule : public IRule {
  public:
    ISimplifiedRule(TString name) : IRule(name) {}
    ISimplifiedRule(TString name, ui32 props, bool logRule = true) : IRule(name, props, logRule) {}

    virtual TIntrusivePtr<IOperator> SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) = 0;

    virtual bool MatchAndApply(TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) override;
};

/**
 * Stage Interface
 *
 * A Stage in a rule-based optimizer either applies a collection of rules, until there are no more matches
 * Or instead it runs a global stage.
 */
class IRBOStage : public NNonCopyable::TNonCopyable {
  public:
    IRBOStage(TString&& stageName) : StageName(std::move(stageName)) {}

    virtual void RunStage(TOpRoot &root, TRBOContext &ctx) = 0;

    // If you return true here, then runtime will make sure that all the properties
    // you set in "Props" are up to date when your stage runs.

    // Some stages might want to control this manually instead. For example,
    // TRuleBasedStage recomputes properties lazily, only when a particular rule
    // actually expects them, so it opts out of this system and handles it internally.
    virtual bool NeedsInitialProps() const {
        return true;
    }

    virtual ~IRBOStage() = default;
    ui32 Props = 0x00;

    TString StageName;
};

/**
 * Rule based stage is just a collection of rules.
 */
class TRuleBasedStage : public IRBOStage {
  public:
    TRuleBasedStage(TString&& stageName, TVector<std::unique_ptr<IRule>>&& rules);
    virtual void RunStage(TOpRoot &root, TRBOContext &ctx) override;
    virtual bool NeedsInitialProps() const override {
        return false;
    }

    TVector<std::unique_ptr<IRule>> Rules;
};

// Demand-based pruning is a whole-plan transformation, never an isolated rule.
// Run before stage assignment and outside opaque CBO trees.
class TGlobalPruningStage final: public IRBOStage {
public:
    explicit TGlobalPruningStage(TString stageName, bool pruneKeyColumns = true,
                                 EPruningScope scope = EPruningScope::AllDefinitions);
    void RunStage(TOpRoot& root, TRBOContext& ctx) override;

private:
    const bool PruneKeyColumns;
    const EPruningScope Scope;
};

// Coordinated binding rewrites, before stage assignment and outside CBO trees.
class TGlobalInliningStage final: public IRBOStage {
public:
    explicit TGlobalInliningStage(TString stageName);
    void RunStage(TOpRoot& root, TRBOContext& ctx) override;
};

// Remove sorts without a limit whose order nothing above them uses, such as a sort in a subquery
// whose rows reach an aggregate, a join or a result without ORDER BY. Run before the logical rewrites,
// so filters and aggregates can move to the reads.
class TRemoveRedundantSortsStage final: public IRBOStage {
public:
    explicit TRemoveRedundantSortsStage(TString stageName);
    void RunStage(TOpRoot& root, TRBOContext& ctx) override;
};

/**
 * A rule based optimizer is a collection of rule-based and global stages.
 */
class TRuleBasedOptimizer : public NNonCopyable::TNonCopyable {
public:
    TRuleBasedOptimizer() = default;
    ~TRuleBasedOptimizer() = default;

    // Called when a root reaches the snapshot checkpoint, before the stage there runs.
    // A non-null result replaces the root for the remaining stages.
    using TCheckpointHandler = std::function<TIntrusivePtr<TOpRoot>(size_t rootIndex, TOpRoot& root)>;

    // This function applies RBO optimizations, translates given `root` to physical yql `callables`, applies lightweight (stage based) physical optimizations
    // and returns a root of the physical program. Roots restored from a pre-CBO snapshot start at the checkpoint.
    TExprNode::TPtr Optimize(TVector<TIntrusivePtr<TOpRoot>>& roots, TRBOContext& rboCtx,
                             const TCheckpointHandler& onCheckpoint = {}, bool restoredFromSnapshot = false);

    // Adds a RBO stage to the RBO pipeline.
    void AddStage(std::unique_ptr<IRBOStage>&& stage) {
        Stages.push_back(std::move(stage));
    }

    // The next stage starts the part of the pipeline that runs after a pre-CBO snapshot is restored.
    void AddSnapshotCheckpoint() {
        Y_ENSURE(!SnapshotCheckpoint, "RBO pipeline has a single snapshot checkpoint");
        SnapshotCheckpoint = Stages.size();
    }

    TVector<std::unique_ptr<IRBOStage>> Stages;
    std::optional<size_t> SnapshotCheckpoint;
};

/**
 * After the rule-based optimizer generates a final plan (logical plan with detailed physical properties)
 * we convert it into a final physical representation that directly correpsonds to the execution plan.
 */
TExprNode::TPtr ConvertToPhysical(const TVector<TIntrusivePtr<TOpRoot>>& roots, TRBOContext& ctx);
void ComputeRequiredProps(TOpRoot& root, ui32 props, TRBOContext& ctx, TString stageName);
// Global results may only drive coordinated pruning, never an isolated rewrite.
// Disabling key pruning requires current metadata and seeds Map/Read keys only.
void ComputePlanLiveness(TOpRoot& root, ELivenessMode mode = ELivenessMode::Local, bool pruneKeyColumns = true,
                         EPruningScope scope = EPruningScope::AllDefinitions);
const TUnorderedIUs& GetLiveIn(const IOperator* op, ui32 childIndex);
const TUnorderedIUs& GetLiveOut(const IOperator* op);


} // namespace NKqp
} // namespace NKikimr
