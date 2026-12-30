#pragma once

#include "../kqp_rbo.h"

#include <util/generic/strbuf.h>

namespace NKikimr::NKqp {

class TRuleTraceAttempt {
public:
    TRuleTraceAttempt(TRBOContext& ctx, TStringBuf ruleName)
        : Ctx(ctx.NeedToLog() ? &ctx : nullptr)
    {
        if (Ctx) Ctx->TraceLog.BeginRule(ruleName);
    }

    ~TRuleTraceAttempt() {
        if (Ctx) Ctx->TraceLog.EndRule();
    }

    TRuleTraceAttempt(const TRuleTraceAttempt&) = delete;
    TRuleTraceAttempt& operator=(const TRuleTraceAttempt&) = delete;

    void Submit(TOpRoot& root, TStringBuf stageName, bool applied) {
        if (Ctx) SubmitActive(root, stageName, applied);
    }

private:
    void SubmitActive(TOpRoot& root, TStringBuf stageName, bool applied);

    TRBOContext* const Ctx;
};

void SubmitQueryInputTrace(TRBOContext& ctx, const NYql::TExprNode::TPtr& input);
void SubmitInitialPlanTrace(TOpRoot& root, TRBOContext& ctx, size_t rootIndex);
void SubmitGlobalStageTrace(TOpRoot& root, TRBOContext& ctx, const IRBOStage& stage);
void SubmitFinalPlanTrace(TOpRoot& root, TRBOContext& ctx);
void SubmitPhysicalBodiesTrace(TRBOContext& ctx, const TVector<const TStage*>& stages,
                               const THashMap<ui32, NYql::TExprNode::TPtr>& bodies);
void SubmitPhysicalStagesTrace(TRBOContext& ctx, TStringBuf title, const TVector<NYql::TExprNode::TPtr>& stages);
void SubmitTransactionsTrace(TRBOContext& ctx, const TVector<NYql::TExprNode::TPtr>& transactions);
void SubmitFinalQueryTrace(TRBOContext& ctx, const NYql::TExprNode::TPtr& output);

} // namespace NKikimr::NKqp
