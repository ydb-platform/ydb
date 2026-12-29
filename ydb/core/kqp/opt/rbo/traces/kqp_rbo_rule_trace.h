#pragma once

#include "../html_log/cpp/optimizer_trace.h"
#include "../kqp_rbo.h"

#include <optional>
#include <util/generic/strbuf.h>

namespace NKikimr::NKqp {

class TRuleTraceAttempt {
public:
    TRuleTraceAttempt(TRBOContext& ctx, TStringBuf ruleName);

    ~TRuleTraceAttempt();

    TRuleTraceAttempt(const TRuleTraceAttempt&) = delete;
    TRuleTraceAttempt& operator=(const TRuleTraceAttempt&) = delete;

    void Submit(TOpRoot& root, TStringBuf stageName, bool applied);

private:
    TRBOContext& Ctx;
    std::optional<optimizer_trace::Tile> Tile;
};

void SubmitQueryInputTrace(TRBOContext& ctx, const NYql::TExprNode::TPtr& input);
void SubmitInitialPlanTrace(TOpRoot& root, TRBOContext& ctx, size_t rootIndex);
void SubmitGlobalStageTrace(TOpRoot& root, TRBOContext& ctx, const IRBOStage& stage);
void SubmitFinalPlanTrace(TOpRoot& root, TRBOContext& ctx);
void SubmitFinalQueryTrace(TRBOContext& ctx, const NYql::TExprNode::TPtr& output);

} // namespace NKikimr::NKqp
