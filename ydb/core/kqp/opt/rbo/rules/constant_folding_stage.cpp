#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/opt/cbo/solver/kqp_opt_constant_expr.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_rules.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/utils/log/log.h>
#include <yql/essentials/core/services/yql_transform_pipeline.h>

#include <typeinfo>

using namespace NYql;
using namespace NYql::NNodes;
using namespace NYql::NDq;

namespace NKikimr::NKqp {

namespace {

THashSet<TString> notAllowedDataTypeForSafeCast{"JsonDocument", "DyNumber"};

bool IsSuitableToExtractExpr(const TExprNode::TPtr &input) {
    if (auto maybeSafeCast = TExprBase(input).Maybe<TCoSafeCast>()) {
        auto maybeDataType = maybeSafeCast.Cast().Type().Maybe<TCoDataType>();
        if (!maybeDataType) {
            if (const auto maybeOptionalType = maybeSafeCast.Cast().Type().Maybe<TCoOptionalType>()) {
                maybeDataType = maybeOptionalType.Cast().ItemType().Maybe<TCoDataType>();
            }
        }
        return (maybeDataType && !notAllowedDataTypeForSafeCast.contains(maybeDataType.Cast().Type().Value()));
    }
    return true;
}

// Cache whether each subtree contains a foldable expression. A second operator
// sharing the subtree still needs the replacement, but we only extract it once.
bool ExtractConstantExprs(const TExprNode::TPtr& input, TVector<std::pair<TExprNode::TPtr, TExprNode::TPtr>>& exprs,
                          TExprContext& ctx, bool foldUdfs, const TUdfFoldingCheck& check, TNodeMap<bool>& visited) {
    auto [it, inserted] = visited.try_emplace(input.Get(), false);
    bool& affected = it->second;
    if (!inserted || !IsSuitableToExtractExpr(input)) {
        return affected;
    }

    auto extract = [&](const TExprNode::TPtr& child) {
        affected |= ExtractConstantExprs(child, exprs, ctx, foldUdfs, check, visited);
    };

    if (TCoLambda::Match(input.Get())) {
        extract(TExprBase(input).Cast<TCoLambda>().Body().Ptr());
        return affected;
    }

    if (IsDataOrOptionalOfData(input->GetTypeAnn()) && !NKikimr::NKqp::NeedCalc(TExprBase(input))) {
        return false;
    }

    // EvaluateExpr must serialize its result. A constant UDF can return a
    // callable or resource (for example DateTime::Parse), which cannot be folded on its own.
    if (IsConstantExpr(input, foldUdfs, check) && input->IsPersistable() && !input->IsCallable("PgConst")) {
        TNodeOnNodeOwnedMap deepClones;
        auto inputClone = ctx.DeepCopy(*input, ctx, deepClones, false, true, true);
        exprs.emplace_back(input, inputClone);
        affected = true;
        return true;
    }

    if (TCoAsStruct::Match(input.Get())) {
        for (auto child : TExprBase(input).Cast<TCoAsStruct>()) {
            extract(child.Item(1).Ptr());
        }
        return affected;
    }

    if (input->IsCallable() && !input->IsCallable("EvaluateExpr")) {
        for (const auto& child : input->Children()) {
            extract(child);
        }
    }

    if (input->IsCallable("SqlIn") && input->Child(0)->IsList()) {
        for (const auto& item : input->Child(0)->Children()) {
            extract(item);
        }
    }

    return affected;
}

} // anonymous namespace

TConstantFoldingStage::TConstantFoldingStage() : IRBOStage("Constant folding stage") {
    Props = ERuleProperties::RequireParents |  ERuleProperties::RequireTypes;
}

void TConstantFoldingStage::RunStage(TOpRoot &root, TRBOContext &ctx) {
    const bool foldUdfs = ctx.KqpCtx.Config->GetEnableFoldUdfs();
    const auto check = MakeRboUdfFoldingCheck(ctx.UdfDeterminism);
    TNodeMap<bool> visited;
    TVector<std::pair<TExprNode::TPtr, TExprNode::TPtr>> globalExtractedExprs;
    TVector<IOperator*> affectedOps;

    for (const auto& it : root) {
        bool affected = false;
        for (auto e : it.Current->GetExpressions()) {
            auto lambda = TCoLambda(e.get().Node);
            affected |= ExtractConstantExprs(lambda.Body().Ptr(), globalExtractedExprs, ctx.ExprCtx, foldUdfs, check, visited);
        }
        if (affected) {
            affectedOps.push_back(it.Current);
        }
    }

    if (globalExtractedExprs.empty()) {
        return;
    }

    // Build a list of eval expressions

    TExprNode::TListType lambdaList;
    TExprNode::TListType evalElements;
    for (auto & [k, v] : globalExtractedExprs) {
        lambdaList.push_back(k);
        evalElements.push_back(v);
    }

    // Evaluate all the constant expressions at once
    auto evalList = ctx.ExprCtx.NewList(root.Pos, std::move(evalElements));
    evalList = ctx.ExprCtx.NewCallable(root.Pos, "EvaluateExpr", { evalList });

    auto evaluator = TTransformationPipeline(&ctx.TypeCtx)
        .AddServiceTransformers()
        .AddPreTypeAnnotation()
        .AddExpressionEvaluation(ctx.FuncRegistry).Build(false);

    ctx.ExprCtx.Step.Repeat(TExprStep::ExprEval);
    IGraphTransformer::TStatus status(IGraphTransformer::TStatus::Ok);
    do {
        status = evaluator->Transform(evalList, evalList, ctx.ExprCtx);
    } while (status == IGraphTransformer::TStatus::Repeat);

    Y_ENSURE(status == IGraphTransformer::TStatus::Ok && evalList,
        "RBO constant evaluation failed");

    // Iterate over affected operators and modify their expressions with folded expressions
    TNodeOnNodeOwnedMap replaces;
    for (size_t i = 0; i < lambdaList.size(); i++) {
        replaces[lambdaList[i].Get()] = evalList->Child(i);
    }

    for (auto op : affectedOps) {
        op->ApplyReplaceMap(replaces, ctx);
    }
}

} // namespace NKikimr::NKqp
