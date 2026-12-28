#include "kqp_rules_include.h"

namespace NKikimr {
namespace NKqp {

namespace {

// As in the old optimizer, an unsorted datashard read takes the limit right over it. The read actor of each task stops
// at the limit, and the read runs one shard at a time, so it stops reading shards once it has the rows.
bool CanPushLimitToRowRead(const TOpLimit& limit, const TOpRead& read, TRBOContext& ctx) {
    if (read.SortDir != ESortDir::None || read.Parents.size() != 1 || !CanEvaluateRowReadLimit(limit.GetLimitCond(), ctx.UdfDeterminism)) {
        return false;
    }
    const auto& kqpCtx = ctx.KqpCtx;
    // As in the old optimizer, scan queries read row tables without a limit.
    if (kqpCtx.IsScanQuery()) {
        return false;
    }
    // A system view source ignores the limit of the read.
    const auto tablePath = TExprBase(read.GetTable()).Cast<TKqpTable>().Path().StringValue();
    const auto& table = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, tablePath);
    return table.Metadata && table.Metadata->Kind != NYql::EKikimrTableKind::SysView;
}

bool IsFilteredRowRead(TIntrusivePtr<IOperator> input) {
    bool filtered = false;
    while (input->Kind == EOperator::Map || input->Kind == EOperator::Filter) {
        filtered |= input->Kind == EOperator::Filter;
        input = CastOperator<IUnaryOperator>(input)->GetInput();
    }
    return filtered && input->Kind == EOperator::Source &&
        CastOperator<TOpRead>(*input).GetTableStorageType() == NYql::EStorageType::RowStorage;
}

bool CanPushLimitToRead(const TIntrusivePtr<TOpLimit>& limit, const TIntrusivePtr<IOperator>& input, TRBOContext& ctx) {
    if (input->GetKind() != EOperator::Source) {
        return false;
    }
    const auto read = CastOperator<TOpRead>(input);
    if (read->Limit) {
        return false;
    }
    switch (read->GetTableStorageType()) {
        case NYql::EStorageType::ColumnStorage:
            return true;
        case NYql::EStorageType::RowStorage:
            return CanPushLimitToRowRead(*limit, *read, ctx);
        default:
            return false;
    }
}

bool CanPushLimitOverInput(const TIntrusivePtr<TOpLimit>& limit, const TIntrusivePtr<IOperator>& input) {
    const auto kind = input->GetKind();
    return (kind == EOperator::Map && limit->Props.StageId == input->Props.StageId);
}

bool IsSuitableToPropagateLimitThroughStage(const TIntrusivePtr<IOperator>& input) {
    if (input->GetKind() != EOperator::Limit) {
        return false;
    }
    return CastOperator<TOpLimit>(input)->GetLimitPhase() != EOpPhase::Final;
}

TIntrusivePtr<TOpLimit> EmitFinalAndIntermediateLimits(const TIntrusivePtr<TOpLimit>& limit, TExprContext& ctx, TPlanProps& planProps) {
    const auto pos = limit->Pos;
    const auto props = limit->Props;
    const auto input = limit->GetInput();
    // A global limit in the task that gathered the rows needs no local copy. For an offset
    // over a sort or another limit, the input already holds the rows to skip.
    const bool gathered = props.StageId == input->Props.StageId && (input->Kind == EOperator::Limit || input->Kind == EOperator::Aggregate);
    const bool bounded = limit->HasOffset() && (input->Kind == EOperator::Sort || input->Kind == EOperator::Limit);
    if (gathered || bounded) {
        return MakeIntrusive<TOpLimit>(input, pos, props, limit->GetLimitCond(), limit->GetOffsetCond(), EOpPhase::Final);
    }
    // The intermediate limit also keeps the rows that the final limit's offset skips.
    const auto intermediateLimit = MakeIntrusive<TOpLimit>(input, pos, props, limit->GetInputRowsLimit(ctx, planProps), EOpPhase::Intermediate);
    auto finalProps = props;
    finalProps.StageInputEdges.clear();
    return MakeIntrusive<TOpLimit>(intermediateLimit, pos, finalProps, limit->GetLimitCond(), limit->GetOffsetCond(), EOpPhase::Final);
}

} // namespace

bool TFuseFilteredRowReadLimitsRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Limit && input->GetChild(0)->Kind == EOperator::Limit;
}

TIntrusivePtr<IOperator> TFuseFilteredRowReadLimitsRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    const auto& outer = CastOperator<TOpLimit>(*input);
    const auto& inner = CastOperator<TOpLimit>(*outer.GetInput());
    const auto cap = outer.LimitCond.GetUnsignedLiteral();
    if (!ctx.KqpCtx.IsDataQuery() || !cap || outer.HasOffset() || inner.Parents.size() != 1 ||
        !IsFilteredRowRead(inner.GetInput()) || !CanEvaluateRowReadLimit(inner.LimitCond, ctx.UdfDeterminism)) {
        return input;
    }

    // Apply the result cap to qualifying rows on each shard as well as after collection.
    // Keep the offset on the combined limit so the local bound includes the skipped rows.
    auto limit = inner.LimitCond;
    if (const auto count = limit.GetUnsignedLiteral()) {
        if (*count > *cap) {
            limit = outer.LimitCond;
        }
    } else {
        auto min = ctx.ExprCtx.NewCallable(inner.Pos, "Min", {outer.LimitCond.GetExpressionBody(), limit.GetExpressionBody()});
        limit = TExpression(std::move(min), &ctx.ExprCtx, &props);
    }
    auto result = MakeIntrusive<TOpLimit>(inner.GetInput(), inner.Pos, inner.Props, limit, inner.GetOffsetCond(), inner.GetLimitPhase());
    result->OrderedInput = inner.OrderedInput;
    return result;
}

bool TPropagateLimitThroughStageRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Limit;
}

TIntrusivePtr<IOperator> TPropagateLimitThroughStageRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    if (!IsSuitableToPropagateLimitThroughStage(input)) {
        return input;
    }

    const auto limit = CastOperator<TOpLimit>(input);
    // Split one limit on final and intermediate, we will later propagate intermediate through stages.
    if (limit->GetLimitPhase() == EOpPhase::Undefined) {
        return EmitFinalAndIntermediateLimits(limit, ctx.ExprCtx, props);
    }
    Y_ENSURE(limit->GetLimitPhase() == EOpPhase::Intermediate);

    const auto limitInput = limit->GetInput();
    if (CanPushLimitOverInput(limit, limitInput)) {
        // We can push limit over map only.
        const auto map = CastOperator<TOpMap>(limitInput);
        auto limitProps = limit->Props;
        limitProps.StageInputEdges = map->Props.StageInputEdges;
        auto mapProps = map->Props;
        mapProps.StageInputEdges.clear();
        const auto newLimit = MakeIntrusive<TOpLimit>(CastOperator<IUnaryOperator>(limitInput)->GetInput(), limit->Pos, limitProps, limit->GetLimitCond(),
                                                      limit->GetLimitPhase());
        return MakeIntrusive<TOpMap>(newLimit, map->Pos, mapProps, map->GetMapElements());
    } else if (TShareTableReadsStage::CanFuseWithInput(*limit, ctx, props)) {
        // Each task in the input stage can stop at the intermediate limit.
        auto limitProps = limit->Props;
        limitProps.StageId = limitInput->Props.StageId;
        limitProps.StageInputEdges.clear();
        return MakeIntrusive<TOpLimit>(limitInput, limit->Pos, limitProps, limit->GetLimitCond(), limit->GetLimitPhase());
    } else if (CanPushLimitToRead(limit, limitInput, ctx)) {
        const auto read = CastOperator<TOpRead>(limitInput);
        const auto limitCond = limit->GetLimitCond().GetExpressionBody();
        return MakeIntrusive<TOpRead>(read->Alias, read->GetColumns(), read->GetTableStorageType(), read->TableCallable, read->OlapFilterLambda, limitCond,
                                      read->RangeInfo, read->OriginalPredicate, read->SortDir, read->Props, read->Pos, read->RequireSortedRead);
    }
    return input;
}
} // namespace NKqp
} // namespace NKikimr
