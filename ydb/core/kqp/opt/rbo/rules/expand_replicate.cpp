#include "kqp_rules_include.h"

#include <ydb/core/kqp/opt/rbo/copy_logical_subtree.h>
#include <ydb/core/kqp/provider/generated_columns/row_expression_udf_determinism.h>

namespace NKikimr::NKqp {

namespace {

// A copy of the producer that defines the IDs of a non-primary output.
TIntrusivePtr<IOperator> CopyProducer(TOpReplicate& replicateOutput, TExprContext& ctx, TPlanProps& props) {
    auto& producer = *replicateOutput.GetInput();
    const auto& bindings = replicateOutput.GetRebindings();
    TSubstitutions renames;
    for (const auto source : producer.GetOutputIUs()) {
        renames.Add(source, bindings.At(source));
    }
    auto copy = producer.Copy(props, renames);
    if (!copy) {
        return nullptr;
    }
    // A copied read keeps its column names, so it may turn down an output ID.
    TMapIUs copies;
    for (const auto source : producer.GetOutputIUs()) {
        const auto output = bindings.At(source);
        if (const auto copied = renames.At(source); copied != output) {
            copies.Add(output, MakeColumnAccess(copied, replicateOutput.Pos, &ctx, &props));
        }
    }
    if (copies.Keys().Empty()) {
        return copy;
    }
    return MakeIntrusive<TOpMap>(std::move(copy), replicateOutput.Pos, std::move(copies));
}

} // anonymous namespace

bool TExpandReplicateRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Replicate;
}

bool TExpandReplicateRule::MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    if (input->Kind != EOperator::Replicate) {
        return false;
    }
    // The last reachable output reads the producer itself.
    if (TOpReplicate::TryCollapse(input, ctx.ExprCtx, props)) {
        return true;
    }
    // The primary output keeps the producer until the others have their copies.
    auto& replicateOutput = CastOperator<TOpReplicate>(*input);
    NYql::TRowUdfChecks udfs(&ctx.TypeCtx, &ctx.FuncRegistry);
    if (replicateOutput.IsPrimary() || !CanDuplicateSubtree(*replicateOutput.GetInput(), props.Subplans, &udfs)) {
        return false;
    }
    auto copy = CopyProducer(replicateOutput, ctx.ExprCtx, props);
    if (!copy) {
        return false;
    }
    input = std::move(copy);
    return true;
}

} // namespace NKikimr::NKqp
