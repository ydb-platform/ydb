#include "kqp_rules_include.h"

#include "decorrelation/dependent_join_pushdown.h"

namespace {

using namespace NKikimr::NKqp;

// The null of the Bool type, which the three valued result of an IN needs as a value and not only
// as the absence of a row.
TExprNode::TPtr MakeNullBoolNode(TPositionHandle pos, TExprContext& ctx) {
    auto boolType = ctx.NewCallable(pos, "DataType", {ctx.NewAtom(pos, "Bool")});
    return ctx.NewCallable(pos, "Nothing", {ctx.NewCallable(pos, "OptionalType", {boolType})});
}

void AddDomainColumn(TUnorderedIUs& domain, TInfoUnitId iu) {
    if (!domain.Contains(iu)) {
        domain.Add(iu);
    }
}

// A mark join key must pack into one column. Date types with a time zone use two.
const TDataExprType* GetMarkJoinKeyType(const TTypeAnnotationNode* type) {
    bool isOptional = false;
    const TDataExprType* dataType = nullptr;
    if (!type || !IsDataOrOptionalOfData(type, isOptional, dataType)
        || (NYql::NUdf::GetDataTypeInfo(dataType->GetSlot()).Features & NYql::NUdf::TzDateType)) {
        return nullptr;
    }
    return dataType;
}

bool CanUseMarkJoin(const IOperator& outer, const IOperator& subplan, const TSubplanEntry& entry,
                    const TUnorderedIUs& correlation, TRBOContext& ctx) {
    const auto& config = *ctx.KqpCtx.Config;
    if (!config.GetUseBlockHashJoin() || !config.GetEnableBlockHashJoinMark() || !outer.Type || !subplan.Type) {
        return false;
    }
    auto keyType = [&](const IOperator& input, TInfoUnitId iu) {
        return GetMarkJoinKeyType(input.GetIUType(iu, ctx.ExprCtx));
    };
    // A correlation column is joined with its copy in the domain, of the same type.
    if (!AllOf(correlation, [&](TInfoUnitId iu) { return keyType(outer, iu) != nullptr; })) {
        return false;
    }
    if (entry.Type != ESubplanType::IN_SUBPLAN) {
        return true;
    }
    // A failed cast of a present value would introduce a NULL into the mark comparison.
    // Check the underlying data types, including Decimal precision and scale.
    const auto* lookupType = keyType(outer, entry.Tuple.Items()[0]);
    const auto* resultType = keyType(subplan, *entry.ResultIU);
    return lookupType && resultType && NYql::CastResult<true>(resultType, lookupType) == NYql::NUdf::ECastOptions::Complete;
}

// The correlation columns group the rows of the mark join, and the lookup and the result of an IN are its mark key.
TIntrusivePtr<TOpJoin> BuildMarkJoin(TIntrusivePtr<IOperator> outer, TIntrusivePtr<IOperator> subplan, const TSubplanEntry& entry,
                                     const TUnorderedIUs& correlation, TPositionHandle pos, TRBOContext& ctx, TPlanProps& props) {
    // The subplan runs for each correlation value of the domain and tags its rows with that value.
    // The domain and the mark join read the outer rows through a Replicate, the domain under fresh IDs.
    auto domain = MakeSubplanDomain(outer, correlation, pos, props);
    TJoinIUs groupKeys = domain.Keys;
    subplan = std::move(domain).Bind(std::move(subplan), pos);
    // A row with a null correlation value reads the rows the subplan gave for that null.
    groupKeys = MakeNullSafeJoinKeys(outer, subplan, groupKeys, pos, ctx, props);

    TJoinIUs markKeys;
    if (entry.Type == ESubplanType::IN_SUBPLAN) {
        markKeys.Add(entry.Tuple.Items()[0], *entry.ResultIU);
    }
    return MakeIntrusive<TOpJoin>(std::move(outer), std::move(subplan), pos, std::move(groupKeys), std::move(markKeys),
                                  props.InfoUnitRegistry.AddGenerated("in_mark"));
}

// Rebuild the consumer over the new input that defines the call. The rule framework treats returning the same
// operator as "not applied", so even the map is a new operator.
TIntrusivePtr<IOperator> RebuildConsumer(const TIntrusivePtr<IOperator>& consumer, TIntrusivePtr<IOperator> newInput,
                                         TInfoUnitId call, TRBOContext& ctx, TPlanProps& props) {
    props.Subplans.Remove(call);

    if (consumer->Kind == EOperator::Map) {
        auto map = CastOperator<TOpMap>(consumer);
        return MakeIntrusive<TOpMap>(newInput, map->Pos, map->GetMapElements(), map->NeedToPush);
    }

    auto filter = CastOperator<TOpFilter>(consumer);
    return MakeIntrusive<TOpFilter>(newInput, filter->Pos, TExpression(filter->GetFilterExpression().GetLambda(), &ctx.ExprCtx, &props));
}

}

namespace NKikimr {
namespace NKqp {

bool TInlineGenericInExistsSubplanRule::QuickMatch(const TIntrusivePtr<IOperator>& input, const TPlanProps& props) const {
    if ((input->Kind != EOperator::Filter && input->Kind != EOperator::Map) || props.Subplans.Empty()) {
        return false;
    }

    for (const auto& iu : input->GetSubplanIUs(props.Subplans)) {
        const auto type = props.Subplans.At(iu).Type;
        if (type == ESubplanType::IN_SUBPLAN || type == ESubplanType::EXISTS) {
            return true;
        }
    }

    return false;
}

bool TInlineGenericInExistsSubplanRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Filter || input->Kind == EOperator::Map;
}

TIntrusivePtr<IOperator> TInlineGenericInExistsSubplanRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    if (input->Kind != EOperator::Filter && input->Kind != EOperator::Map) {
        return input;
    }

    // The consumer is a filter (the subplan is in WHERE) or a map (the subplan is in the projection).
    // Check that it reads at least one in/exists subplan.
    auto consumer = CastOperator<IUnaryOperator>(input);
    TVector<TInfoUnitId> inOrExistsSubplans;

    for (const auto& subplanIU : consumer->GetSubplanIUs(props.Subplans)) {
        const auto type = props.Subplans.At(subplanIU).Type;
        if (type == ESubplanType::IN_SUBPLAN || type == ESubplanType::EXISTS) {
            inOrExistsSubplans.push_back(subplanIU);
        }
    }

    if (inOrExistsSubplans.empty()) {
        return input;
    }

    // Now we will pick the first subplan IU and join its subplan below the consumer.
    // Then we'll remove the subplan from subplans list and rebuild the consumer,
    // so the current iu is read as an ordinary column of its new input.

    auto subplanIU = inOrExistsSubplans[0];
    const auto& subplanEntry = props.Subplans.At(subplanIU);
    TIntrusivePtr<IOperator> newInput;
    auto subplan = CastOperator<IOperator>(subplanEntry.Plan);

    const bool useDependentJoin = HasFreeCorrelation(subplan, subplanEntry.DependentIUs);
    if (subplanEntry.Type == ESubplanType::IN_SUBPLAN || useDependentJoin) {
        TIntrusivePtr<IOperator> leftInput = consumer->GetInput();
        auto rightInput = subplan;
        const auto outerIUs = leftInput->GetOutputIUs();
        TVector<TInfoUnitId> originalPlanIUs;
        if (subplanEntry.ResultIU) {
            originalPlanIUs.push_back(*subplanEntry.ResultIU);
        }

        TUnorderedIUs domain;
        if (useDependentJoin) {
            for (const auto& iu : subplanEntry.DependentIUs) {
                AddDomainColumn(domain, iu);
            }
        } else {
            for (const auto& iu : subplanEntry.Tuple.Items()) {
                AddDomainColumn(domain, iu);
            }
        }

        Y_ENSURE(!domain.Empty(), "Cannot decorrelate in/exists subplan without correlated columns");
        for (const auto& iu : domain) {
            Y_ENSURE(outerIUs.Contains(iu),
                     TStringBuilder() << "Correlation column " << props.InfoUnitRegistry.GetDebugName(iu) << " is not produced by the outer plan");
        }

        // For exists we can emulate a mark join with 2 values output (true, false).
        bool markMissingAsFalse = subplanEntry.Type == ESubplanType::EXISTS;
        if (!markMissingAsFalse) {
            bool nullableLookup = false;
            bool nullableValue = false;
            for (size_t i = 0; i < subplanEntry.Tuple.Items().size(); i++) {
                nullableLookup |= IsNullableIU(leftInput, subplanEntry.Tuple.Items()[i], ctx.ExprCtx);
                nullableValue |= IsNullableIU(rightInput, originalPlanIUs[i], ctx.ExprCtx);
            }
            if (input->Kind == EOperator::Map) {
                // A projection returns the result, so it keeps the type the query gave the IN. Without ANSI IN that
                // is Bool for a non-null lookup, and NULLs in the collection do not make the result NULL.
                markMissingAsFalse = !subplanEntry.OptionalResult;
            } else {
                // A filter keeps the three-valued result whenever either side is nullable.
                markMissingAsFalse = !nullableLookup && !nullableValue;
            }
        }

        Y_ENSURE(subplanEntry.Type == ESubplanType::EXISTS || (subplanEntry.Type == ESubplanType::IN_SUBPLAN && subplanEntry.Tuple.Items().size() == 1 && subplanEntry.ResultIU));
        // For in we have to emulate three value result (true, false, null).
        const bool threeValued = !markMissingAsFalse && subplanEntry.Type == ESubplanType::IN_SUBPLAN && subplanEntry.Tuple.Items().size() == 1;

        // Use the runtime mark join to evaluate correlated subqueries.
        if (useDependentJoin && CanUseMarkJoin(*leftInput, *rightInput, subplanEntry, domain, ctx)) {
            auto join = BuildMarkJoin(leftInput, rightInput, subplanEntry, domain, consumer->Pos, ctx, props);
            auto mark = MakeColumnAccess(*join->MarkOutput, consumer->Pos, &ctx.ExprCtx, &props);
            auto falseConst = MakeConstant("Bool", "false", consumer->Pos, &ctx.ExprCtx);
            // The mark is null when a null leaves a match unknown, which a two-valued call reads as false.
            TMapIUs resultElements;
            resultElements.Add(subplanIU, threeValued ? mark : MakeBinaryPredicate("Coalesce", mark, falseConst));
            return RebuildConsumer(input, MakeIntrusive<TOpMap>(join, consumer->Pos, resultElements), subplanIU, ctx, props);
        }

        // The mark join and the domain read leftInput through a Replicate, the domain under fresh IDs.
        auto subplanDomain = MakeSubplanDomain(leftInput, domain, consumer->Pos, props);
        const TSubstitutions domainColumns(subplanDomain.Keys.Items().begin(), subplanDomain.Keys.Items().end());

        TUnorderedIUs markColumns = subplanDomain.Keys.Right();
        TJoinIUs domainJoinKeys = subplanDomain.Keys;
        TJoinIUs tupleJoinKeys;

        TIntrusivePtr<IOperator> statsSource;
        TUnorderedIUs statsKeys;
        TJoinIUs statsJoinKeys;
        TInfoUnitId compareResultIU = 0;

        TIntrusivePtr<IOperator> matchSource;
        if (useDependentJoin) {
            matchSource = std::move(subplanDomain).Bind(rightInput, consumer->Pos);

            for (size_t i = 0; i < subplanEntry.Tuple.Items().size(); i++) {
                AddDomainColumn(markColumns, originalPlanIUs[i]);
                tupleJoinKeys.Add(subplanEntry.Tuple.Items()[i], originalPlanIUs[i]);
            }

            if (threeValued) {
                compareResultIU = originalPlanIUs[0];
            }
        } else {
            // The match join and the statistics read the subplan through a Replicate.
            if (threeValued) {
                auto hub = TReplicate::Create(rightInput, consumer->Pos, props.InfoUnitRegistry);
                rightInput = hub->AddOutput();
                statsSource = hub->AddOutput();
            }

            TJoinIUs joinKeys;
            const auto& planIUs = originalPlanIUs;
            for (size_t i = 0; i < subplanEntry.Tuple.Items().size(); i++) {
                joinKeys.Add(domainColumns.At(subplanEntry.Tuple.Items()[i]), planIUs[i]);
            }
            matchSource = MakeIntrusive<TOpJoin>(subplanDomain.Input, rightInput, input->Pos, "Inner", joinKeys);

            if (threeValued) {
                compareResultIU = CastOperator<TOpReplicate>(statsSource)->GetRebindings().At(planIUs[0]);
            }
        }

        TIntrusivePtr<IOperator> matchedDomain = MakeDomainProjection(matchSource, markColumns, consumer->Pos);
        if (!statsSource && threeValued) {
            // The mark join and the statistics read the matched domain through a Replicate.
            auto hub = TReplicate::Create(matchedDomain, consumer->Pos, props.InfoUnitRegistry);
            matchedDomain = hub->AddOutput();
            auto stats = hub->AddOutput();
            compareResultIU = stats->GetRebindings().At(compareResultIU);
            for (const auto& key : domainJoinKeys.Items()) {
                statsKeys.Add(stats->GetRebindings().At(key.second));
                statsJoinKeys.Add(key.first, stats->GetRebindings().At(key.second));
            }
            statsSource = stats;
        }

        // Here we want to emulate a mark join, rewriting it into:
        // coalesce(leftjoin(left input, map(true, (dependent join(...)), false).
        // So as result we will get true for columns which survive dependent join and false for rest.
        auto markIU = props.InfoUnitRegistry.AddGenerated("in_mark");
        TMapIUs markElements;
        markElements.Add(markIU, MakeConstant("Bool", "true", consumer->Pos, &ctx.ExprCtx));
        auto markMap = MakeIntrusive<TOpMap>(matchedDomain, consumer->Pos, markElements);
        TIntrusivePtr<IOperator> markRight = markMap;
        auto markJoinKeys = useDependentJoin ? MakeNullSafeJoinKeys(leftInput, markRight, domainJoinKeys, consumer->Pos, ctx, props) : domainJoinKeys;
        for (const auto& key : tupleJoinKeys.Items()) {
            markJoinKeys.Add(key);
        }

        TIntrusivePtr<IOperator> markJoin =
            MakeIntrusive<TOpJoin>(leftInput, markRight, consumer->Pos, "Left", markJoinKeys);

        auto column = [&](TInfoUnitId iu) { return MakeColumnAccess(iu, consumer->Pos, &ctx.ExprCtx, &props); };
        auto falseConst = MakeConstant("Bool", "false", consumer->Pos, &ctx.ExprCtx);
        auto matched = MakeBinaryPredicate("Coalesce", column(markIU), falseConst);

        TIntrusivePtr<IOperator> resultInput = markJoin;
        TMapIUs resultElements;

        if (markMissingAsFalse) {
            resultElements.Add(subplanIU, matched);
        } else if (threeValued) {
            // This one is an attempt to emulate three value result. For projection column we need to know does it contain null or not for each binding. So we have a special
            // pipeline with aggregation lets call it statistics. We will count(1) as num_rows, count(projection column) as num_rows_not_null group by domain columns. 
            // Has null if (num_rows > num_rows_not_null).
            auto rowIU = props.InfoUnitRegistry.AddGenerated("row");
            TMapIUs rowElements;
            rowElements.Add(rowIU, MakeConstant("Uint64", "1", consumer->Pos, &ctx.ExprCtx));
            auto rowMap = MakeIntrusive<TOpMap>(statsSource, consumer->Pos, rowElements);

            auto valueCountIU = props.InfoUnitRegistry.AddGenerated("value_count");
            auto rowCountIU = props.InfoUnitRegistry.AddGenerated("row_count");

            // count(projection), count(1)
            TAggregationIUs statsTraits;
            statsTraits.Add(valueCountIU, TOpAggregationTraits{compareResultIU, "count"});
            statsTraits.Add(rowCountIU, TOpAggregationTraits{rowIU, "count"});
            auto statsAggregate = MakeIntrusive<TOpAggregate>(rowMap, statsTraits, TOrderedIUs<>(statsKeys.begin(), statsKeys.end()), EOpPhase::Undefined, /*distinctAll=*/false, consumer->Pos);

            auto hasNullIU = props.InfoUnitRegistry.AddGenerated("in_has_null");
            auto nonEmptyIU = props.InfoUnitRegistry.AddGenerated("in_non_empty");
            TMapIUs statsElements;
            // Does it have null columns?.
            statsElements.Add(hasNullIU, MakeBinaryPredicate(">", column(rowCountIU), column(valueCountIU)));
            if (statsKeys.Empty()) {
                statsElements.Add(nonEmptyIU, MakeBinaryPredicate(">", column(rowCountIU), MakeConstant("Uint64", "0", consumer->Pos, &ctx.ExprCtx)));
            } else {
                // Always has some rows.
                statsElements.Add(nonEmptyIU, MakeConstant("Bool", "true", consumer->Pos, &ctx.ExprCtx));
            }
            auto statsMap = MakeIntrusive<TOpMap>(statsAggregate, consumer->Pos, statsElements);

            TIntrusivePtr<IOperator> statsLeft = markJoin;
            TIntrusivePtr<IOperator> statsRight = statsMap;
            statsJoinKeys = MakeNullSafeJoinKeys(statsLeft, statsRight, statsJoinKeys, consumer->Pos, ctx, props);

            resultInput = MakeIntrusive<TOpJoin>(statsLeft, statsRight, consumer->Pos, statsKeys.Empty() ? "Cross" : "Left", statsJoinKeys);

            TVector<TExpression> unknownTerms;
            unknownTerms.push_back(MakeBinaryPredicate("Coalesce", column(hasNullIU), falseConst));

            // This emulates a three value semantis if lookup column is null.
            if (IsNullableIU(leftInput, subplanEntry.Tuple.Items()[0], ctx.ExprCtx)) {
                auto lookupColumn = column(subplanEntry.Tuple.Items()[0]);
                auto lookupIsNull = MakeNegation(MakeBinaryPredicate("Coalesce", MakeBinaryPredicate("==", lookupColumn, lookupColumn), falseConst));
                unknownTerms.push_back(MakeBinaryPredicate("And", lookupIsNull, MakeBinaryPredicate("Coalesce", column(nonEmptyIU), falseConst)));
            }

            auto unknown = unknownTerms[0];
            for (size_t i = 1; i < unknownTerms.size(); i++) {
                unknown = MakeBinaryPredicate("Or", unknown, unknownTerms[i]);
            }

            auto nullBool = TExpression(MakeNullBoolNode(consumer->Pos, ctx.ExprCtx), &ctx.ExprCtx, &props);
            resultElements.Add(subplanIU, MakeBinaryPredicate("Or", matched, MakeBinaryPredicate("And", unknown, nullBool)));
        } else {
            resultElements.Add(subplanIU, column(markIU));
        }

        newInput = MakeIntrusive<TOpMap>(resultInput, consumer->Pos, resultElements);
    }
    // uncorrelated EXISTS
    else {
        auto zero = MakeConstant("Uint64", "0", consumer->Pos, &ctx.ExprCtx);
        auto limit = MakeIntrusive<TOpLimit>(subplan, consumer->Pos, MakeConstant("Uint64", "1", consumer->Pos, &ctx.ExprCtx), EOpPhase::Undefined);
        // EXISTS only checks that a row exists, so any row will do.
        limit->OrderedInput = false;

        // The counted rows and their count are distinct IUs.
        auto countInput = props.InfoUnitRegistry.AddGenerated("row");
        auto countResult = props.InfoUnitRegistry.AddGenerated("row_count");
        TMapIUs countMapElements;
        countMapElements.Add(countInput, zero);
        auto countMap = MakeIntrusive<TOpMap>(limit, consumer->Pos, countMapElements);

        TAggregationIUs aggs;
        aggs.Add(countResult, TOpAggregationTraits{countInput, "count"});
        TOrderedIUs<> keyColumns;

        auto agg = MakeIntrusive<TOpAggregate>(countMap, aggs, keyColumns, EOpPhase::Final, false, consumer->Pos);

        auto comparePredicate = MakeBinaryPredicate("!=", MakeColumnAccess(countResult, consumer->Pos, &ctx.ExprCtx, &props), zero);
        TMapIUs mapElements;
        mapElements.Add(subplanIU, comparePredicate);

        auto map = MakeIntrusive<TOpMap>(agg, consumer->Pos, mapElements);

        TJoinIUs joinKeys;
        newInput = MakeIntrusive<TOpJoin>(consumer->GetInput(), map, consumer->Pos, "Cross", joinKeys);
    }

    return RebuildConsumer(input, newInput, subplanIU, ctx, props);
}
}
}
