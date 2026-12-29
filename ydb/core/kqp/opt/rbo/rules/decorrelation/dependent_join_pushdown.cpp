#include "dependent_join_pushdown.h"

#include "../kqp_rules_include.h"
#include <ydb/core/kqp/opt/rbo/copy_logical_subtree.h>

namespace NKikimr {
namespace NKqp {

namespace {

// Some helpers.
bool ColumnsIntersect(const TUnorderedIUs& left, const TUnorderedIUs& right) {
    for (const auto iu : left) {
        if (right.Contains(iu)) {
            return true;
        }
    }
    return false;
}

// QuickMatch of a rule with the pattern DependentJoin <- kind.
bool IsDependentJoinOver(const TIntrusivePtr<IOperator>& input, EOperator kind) {
    return input->Kind == EOperator::DependentJoin && CastOperator<TOpDependentJoin>(*input).GetInput()->Kind == kind;
}

bool HasOperatorBelow(const TIntrusivePtr<IOperator>& op, EOperator kind) {
    if (op->Kind == kind) {
        return true;
    }
    for (ui32 i = 0; i < op->GetChildCount(); ++i) {
        if (HasOperatorBelow(op->GetChild(i), kind)) {
            return true;
        }
    }
    return false;
}

TIntrusivePtr<TOpDependentJoin> PushInto(const TIntrusivePtr<TOpDependentJoin>& dependentJoin, const TIntrusivePtr<IOperator>& newInput) {
    return MakeIntrusive<TOpDependentJoin>(dependentJoin->GetDomain(), newInput, dependentJoin->Dependencies, dependentJoin->Pos, dependentJoin->DomainColumns);
}

TIntrusivePtr<IOperator> MakeCrossJoinWithDomain(const TIntrusivePtr<TOpDependentJoin>& dependentJoin, const TIntrusivePtr<IOperator>& input) {
    return MakeIntrusive<TOpJoin>(dependentJoin->GetDomain(), input, dependentJoin->Pos, "Cross", TJoinIUs{});
}

TOrderedIUs<> MissingDomainColumns(const TUnorderedIUs& dependencies, const TUnorderedIUs& present) {
    TOrderedIUs<> result;
    for (const auto iu : dependencies) {
        if (!present.Contains(iu)) {
            result.Append(iu);
        }
    }
    return result;
}

// A binding replaces the captured value in every consumer, including nested
// subqueries. Keep its original type even when the inner column is wider.
const TTypeAnnotationNode* GetDomainBindingType(const TTypeAnnotationNode* source, const TTypeAnnotationNode* target, TExprContext& ctx) {
    if (IsSameAnnotation(*source, *target)) {
        return target;
    }

    const auto& from = RemoveOptionality(*source);
    const auto& to = RemoveOptionality(*target);
    if (from.GetKind() != ETypeAnnotationKind::Data || to.GetKind() != ETypeAnnotationKind::Data) {
        return nullptr;
    }

    // An out-of-range integer cannot equal any value of the captured type.
    // For other conversions only accept a lossless cast of the present values.
    const auto cast = CastResult<true>(&from, &to);
    const bool checkedIntegerCast = cast == NUdf::ECastOptions::MayFail &&
        IsDataTypeIntegral(from.Cast<TDataExprType>()->GetSlot()) && IsDataTypeIntegral(to.Cast<TDataExprType>()->GetSlot());
    if (cast != NUdf::ECastOptions::Complete && !checkedIntegerCast) {
        return nullptr;
    }

    if (!target->IsOptionalOrNull() && (source->IsOptionalOrNull() || checkedIntegerCast)) {
        return ctx.MakeType<TOptionalExprType>(target);
    }
    return target;
}

bool NeedsNullSafeEncoding(const TIntrusivePtr<IOperator>& leftInput, TInfoUnitId leftKey,
                           const TIntrusivePtr<IOperator>& rightInput, TInfoUnitId rightKey, TExprContext& ctx) {
    // Only ok if the keys are domain keys, which always carry the same values.
    const auto* leftInputType = leftInput->Type;
    const auto* rightInputType = rightInput->Type;

    if (leftInputType && rightInputType) {
        return IsNullableIU(leftInput, leftKey, ctx) || IsNullableIU(rightInput, rightKey, ctx);
    }
    if (leftInputType) {
        return IsNullableIU(leftInput, leftKey, ctx);
    }
    if (rightInputType) {
        return IsNullableIU(rightInput, rightKey, ctx);
    }

    // If types are unknown it's safe to keep null, because for non optional column there are no nulls.
    return true;
}

// Add a Replicate output for the operator in `slot`. Each consumer has its own IDs.
// `columns` maps the slot's IDs to those of the new output.
TIntrusivePtr<IOperator> ShareInput(TIntrusivePtr<IOperator>& slot, TPositionHandle pos, TPlanProps& props, TSubstitutions& columns) {
    if (slot->Kind != EOperator::Replicate) {
        auto hub = TReplicate::Create(std::move(slot), pos, props.InfoUnitRegistry);
        slot = hub->AddOutput();
    }
    auto& replicateOutput = CastOperator<TOpReplicate>(*slot);
    auto copy = replicateOutput.GetReplicate().AddOutput();
    for (const auto source : replicateOutput.GetReplicate().GetInput()->GetOutputIUs()) {
        columns.Add(replicateOutput.IsPrimary() ? source : replicateOutput.GetRebindings().At(source), copy->GetRebindings().At(source));
    }
    return copy;
}

// Like PushInto for one more consumer of the domain: the pushed join reads a
// copy of the domain, which carries the same parameters in its own columns.
TIntrusivePtr<TOpDependentJoin> PushIntoCopy(const TIntrusivePtr<IOperator>& pushed, const TIntrusivePtr<IOperator>& newInput, TPlanProps& props) {
    auto dependentJoin = CastOperator<TOpDependentJoin>(pushed);
    TSubstitutions columns;
    auto domain = ShareInput(dependentJoin->GetDomain(), dependentJoin->Pos, props, columns);
    TSubstitutions domainColumns;
    for (const auto iu : dependentJoin->Dependencies) {
        domainColumns.Add(iu, columns.At(dependentJoin->GetDomainColumn(iu)));
    }
    return MakeIntrusive<TOpDependentJoin>(domain, newInput, dependentJoin->Dependencies, dependentJoin->Pos, std::move(domainColumns));
}

TSortIUs SubstituteSortKeys(const TSortIUs& keys, const TSubstitutions& substitutions) {
    TSortIUs result;
    for (const auto& [iu, order] : keys.Items()) {
        result.Append(Substitute(iu, substitutions), order);
    }
    return result;
}

// Copy the producer for this consumer with fresh definitions and new Replicate
// outputs for its inputs. `outputs` maps the original column IDs to the copy's.
TIntrusivePtr<IOperator> CopyForConsumer(TOpReplicate& replicateOutput, TSubstitutions& outputs, TPlanProps& props) {
    auto& producer = replicateOutput.GetReplicate().GetInput();
    const auto pos = producer->Pos;
    // Producer columns -> copy columns: shared inputs first, then definitions.
    TSubstitutions copied;
    TIntrusivePtr<IOperator> copy;
    if (producer->Kind == EOperator::Replicate) {
        copy = ShareInput(producer, pos, props, copied);
    } else {
        TVector<TIntrusivePtr<IOperator>> inputs;
        for (ui32 i = 0; i < producer->GetChildCount(); ++i) {
            inputs.push_back(ShareInput(producer->MutableChild(i), pos, props, copied));
        }
        copy = producer->CopyWithInputs(std::move(inputs), props.InfoUnitRegistry, copied);
        Y_ENSURE(copy, "Cannot copy " << producer->GetExplainName() << " for a correlated consumer");
    }

    for (const auto source : producer->GetOutputIUs()) {
        outputs.Add(replicateOutput.IsPrimary() ? source : replicateOutput.GetRebindings().At(source), Substitute(source, copied));
    }
    return copy;
}

// Here is a special case for count(*). count(*) with empty keys returns 0 on empty input, but with group by keys we can lost those values.
// So, we make left join to restore columns and apply coalesce (column, 0).
TIntrusivePtr<IOperator> RestoreEmptyGroupCounts(const TIntrusivePtr<TOpDependentJoin>& dependentJoin, const TIntrusivePtr<TOpAggregate>& aggregate,
                                                 const TUnorderedIUs& countResults, TRBOContext& ctx, TPlanProps& props) {
    const auto& dependencies = dependentJoin->Dependencies;
    const auto pos = aggregate->Pos;

    // The pushed dependent join keeps the domain; the left side reads a copy.
    TSubstitutions leftRenames;
    auto pushed = CastOperator<TOpDependentJoin>(aggregate->GetInput());
    TIntrusivePtr<IOperator> leftInput = ShareInput(pushed->GetDomain(), pos, props, leftRenames);
    TIntrusivePtr<IOperator> rightInput = aggregate;

    TJoinIUs joinKeys;
    for (const auto iu : dependencies) {
        const auto column = dependentJoin->GetDomainColumn(iu);
        joinKeys.Add(leftRenames.At(column), column);
    }
    joinKeys = MakeNullSafeJoinKeys(leftInput, rightInput, joinKeys, ctx.ExprCtx);

    TSubstitutions renamedCounts;
    for (const auto iu : countResults) {
        renamedCounts.Add(iu, props.InfoUnitRegistry.AddCopy(iu));
    }

    auto join = MakeIntrusive<TOpJoin>(leftInput, rightInput, pos, "Left", joinKeys);

    TMapIUs resultElements;
    for (const auto& [resultIU, renamedIU] : renamedCounts.Items()) {
        resultElements.Add(
            renamedIU, MakeBinaryPredicate("Coalesce", MakeColumnAccess(resultIU, pos, &ctx.ExprCtx, &props), MakeConstant("Uint64", "0", pos, &ctx.ExprCtx)));
    }

    // Consumers read the domain from the left side and the restored counts.
    for (const auto& [resultIU, renamedIU] : renamedCounts.Items()) {
        leftRenames.Add(resultIU, renamedIU);
    }
    RebindConsumers(*dependentJoin, leftRenames, props.Subplans);

    return MakeIntrusive<TOpMap>(join, pos, resultElements);
}

// The keys of the sort that orders the rows a limit takes, under the limit's IDs. Maps, filters and
// Each Replicate output preserves ordering and exposes the sort keys under its own IDs.
TSortIUs FindLimitOrdering(const TIntrusivePtr<IOperator>& input) {
    TVector<TOpReplicate*> replicateOutputs;
    auto* op = input.Get();
    while (op->Kind == EOperator::Map || op->Kind == EOperator::Filter || op->Kind == EOperator::Replicate) {
        if (op->Kind == EOperator::Replicate && !CastOperator<TOpReplicate>(*op).IsPrimary()) {
            replicateOutputs.push_back(&CastOperator<TOpReplicate>(*op));
        }
        op = op->GetChild(0).Get();
    }
    if (op->Kind != EOperator::Sort) {
        return {};
    }

    auto keys = CastOperator<TOpSort>(*op).GetSortElements();
    for (auto it = replicateOutputs.rbegin(); it != replicateOutputs.rend(); ++it) {
        keys = SubstituteSortKeys(keys, (*it)->GetRebindings());
    }
    return keys;
}

// Neumann's limit unnesting: a limit applies to each domain value, so the rows are numbered per domain value.
// D ⋈ limit(k, o, sort(T)) = filter(o < rn <= o + k, window(rn: row_number() over (partition by D order by sort), D ⋈ T)).
TIntrusivePtr<IOperator> LimitPerDomainValue(const TIntrusivePtr<TOpDependentJoin>& dependentJoin, const TIntrusivePtr<IOperator>& input,
                                             const TSortIUs& sortKeys, const TExpression& limit, const std::optional<TExpression>& offset,
                                             TPositionHandle pos, TRBOContext& ctx, TPlanProps& props) {
    const auto rowNumber = props.InfoUnitRegistry.AddGenerated("row_number");
    TWindowIUs functions;
    functions.Add(rowNumber, TOpWindowFunc{"rownumber", EWindowFuncKind::Native, {}});
    const auto domainColumns = dependentJoin->GetDomainColumns();
    auto window = MakeIntrusive<TOpWindow>(PushInto(dependentJoin, input), pos, std::move(functions),
                                           TOrderedIUs<>(domainColumns.begin(), domainColumns.end()), sortKeys, TOpWindowFrame{});

    auto position = MakeColumnAccess(rowNumber, pos, &ctx.ExprCtx, &props);
    TVector<TExpression> conjuncts;
    if (offset) {
        conjuncts.push_back(MakeBinaryPredicate(">", position, *offset));
        // Subtract instead of adding the offset to the limit, which can overflow.
        position = MakeBinaryPredicate("-", position, *offset);
    }
    conjuncts.push_back(MakeBinaryPredicate("<=", position, limit));
    return MakeIntrusive<TOpFilter>(window, pos, MakeConjunction(conjuncts));
}
} // anonymous namespace

// Domain projection is a distinct on free variables.
TIntrusivePtr<TOpAggregate> MakeDomainProjection(const TIntrusivePtr<IOperator>& input, const TUnorderedIUs& columns, TPositionHandle pos) {
    Y_ENSURE(!columns.Empty(), "Domain of a dependent join cannot be empty");

    // Grouping keys keep their IDs, unlike DISTINCT results.
    return MakeIntrusive<TOpAggregate>(input, TAggregationIUs{}, TOrderedIUs<>(columns.begin(), columns.end()), EOpPhase::Undefined, /*distinctAll=*/false, pos);
}

bool IsNullableIU(const TIntrusivePtr<IOperator>& input, TInfoUnitId iu, TExprContext& ctx) {
    if (!input->Type) {
        return true;
    }
    const auto* columnType = input->GetIUType(iu, ctx);
    return !columnType || columnType->IsOptionalOrNull();
}

TJoinIUs MakeNullSafeJoinKeys(const TIntrusivePtr<IOperator>& leftInput, const TIntrusivePtr<IOperator>& rightInput,
                              const TJoinIUs& joinKeys, TExprContext& ctx) {
    TJoinIUs result;
    for (const auto& [leftKey, rightKey, equalNulls] : joinKeys.Items()) {
        result.Add({leftKey, rightKey, equalNulls || NeedsNullSafeEncoding(leftInput, leftKey, rightInput, rightKey, ctx)});
    }
    return result;
}

bool HasFreeCorrelation(const TIntrusivePtr<IOperator>& op, const TUnorderedIUs& correlatedColumns) {
    if (op->Kind == EOperator::AddDependencies) {
        if (ColumnsIntersect(CastOperator<TOpAddDependencies>(op)->GetDependencies().MappedIUs(), correlatedColumns)) {
            return true;
        }
    }

    for (ui32 i = 0; i < op->GetChildCount(); ++i) {
        if (HasFreeCorrelation(op->GetChild(i), correlatedColumns)) {
            return true;
        }
    }

    return false;
}

bool TRewriteDependentJoinToCrossJoinRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return IsDependentJoinOver(input, EOperator::AddDependencies);
}

TIntrusivePtr<IOperator> TRewriteDependentJoinToCrossJoinRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    Y_UNUSED(ctx);

    auto dependentJoin = CastOperator<TOpDependentJoin>(input);
    auto depJoinInput = dependentJoin->GetInput();
    // Check that input is dependencies op.
    if (depJoinInput->Kind != EOperator::AddDependencies) {
        return input;
    }

    auto addDependencies = CastOperator<TOpAddDependencies>(depJoinInput);
    if (!addDependencies->GetDependencies().MappedIUs().IsSubsetOf(dependentJoin->Dependencies)) {
        return input;
    }

    if (HasFreeCorrelation(addDependencies->GetInput(), dependentJoin->Dependencies)) {
        return input;
    }

    // Consumers read the captured columns from the domain.
    TSubstitutions captures;
    for (const auto& [iu, capture] : addDependencies->GetDependencies().Items()) {
        captures.Add(iu, dependentJoin->GetDomainColumn(capture.Outer));
    }
    RebindConsumers(*dependentJoin, captures, props.Subplans);

    return MakeCrossJoinWithDomain(dependentJoin, addDependencies->GetInput());
}

bool TRewriteDependentJoinToCrossJoinNoFreeVarsRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::DependentJoin;
}

// In some cases we can have a situation, when we push dependent join through op, but it does not have a free variables.
// For example for union all we push dependent join for each branch.
TIntrusivePtr<IOperator> TRewriteDependentJoinToCrossJoinNoFreeVarsRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx,
                                                                                             TPlanProps& props) {
    Y_UNUSED(ctx);
    Y_UNUSED(props);

    auto dependentJoin = CastOperator<TOpDependentJoin>(input);
    if (HasFreeCorrelation(dependentJoin->GetInput(), dependentJoin->Dependencies)) {
        return input;
    }

    return MakeCrossJoinWithDomain(dependentJoin, dependentJoin->GetInput());
}

bool TEliminateDependentJoinDomainRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return IsDependentJoinOver(input, EOperator::Filter);
}

// We can eliminate dependent join by rewriting it into map -> filter.
TIntrusivePtr<IOperator> TEliminateDependentJoinDomainRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    auto dependentJoin = CastOperator<TOpDependentJoin>(input);
    auto body = dependentJoin->GetInput();

    // Dependent join <- Filter <- AddDep.
    if (body->Kind != EOperator::Filter) {
        return input;
    }

    auto filter = CastOperator<TOpFilter>(body);
    if (filter->GetInput()->Kind != EOperator::AddDependencies) {
        return input;
    }

    auto addDependencies = CastOperator<TOpAddDependencies>(filter->GetInput());
    auto correlatedInput = addDependencies->GetInput();
    const auto& captures = addDependencies->GetDependencies();
    if (!correlatedInput->Type || !captures.MappedIUs().IsSubsetOf(dependentJoin->Dependencies)) {
        return input;
    }
    if (HasFreeCorrelation(correlatedInput, dependentJoin->Dependencies)) {
        return input;
    }
    const auto innerIUs = correlatedInput->GetOutputIUs();

    THashMap<TInfoUnitId, TInfoUnitId> bindings;
    TVector<TExpression> restConjuncts;
    // Collect eq predicates from each conj.
    for (const auto& conj : filter->GetFilterExpression().SplitConjunct()) {
        std::optional<std::pair<TInfoUnitId, TInfoUnitId>> binding;

        if (conj.MaybeEquiJoinCondition()) {
            TEquiJoinCondition condition(conj);
            const auto left = condition.GetLeftIU();
            const auto right = condition.GetRightIU();

            if (captures.Keys().Contains(left) && innerIUs.Contains(right)) {
                binding = std::make_pair(left, right);
            } else if (captures.Keys().Contains(right) && innerIUs.Contains(left)) {
                binding = std::make_pair(right, left);
            }
        }

        if (binding && bindings.emplace(binding->first, binding->second).second) {
            continue;
        }
        // Keep rest.
        restConjuncts.push_back(conj);
    }

    // Consumers read each bound parameter from its capture instead of the domain.
    TSubstitutions boundColumns;
    TMapIUs bindingElements;
    TVector<std::pair<TInfoUnitId, TExpression>> requiredBindings;
    const auto pos = filter->Pos;
    auto column = [&](TInfoUnitId id) { return MakeColumnAccess(id, pos, &ctx.ExprCtx, &props); };
    for (const auto& [iu, capture] : captures.Items()) {
        const auto domainColumn = dependentJoin->GetDomainColumn(capture.Outer);
        const auto it = bindings.find(iu);
        if (it == bindings.end() || innerIUs.Contains(iu) || boundColumns.Keys().Contains(domainColumn)) {
            return input;
        }
        const auto source = it->second;
        const auto* sourceType = correlatedInput->GetIUType(source, ctx.ExprCtx);
        const auto* bindingType = sourceType ? GetDomainBindingType(sourceType, capture.Type, ctx.ExprCtx) : nullptr;
        if (!bindingType) {
            return input;
        }
        boundColumns.Add(domainColumn, iu);

        auto value = column(source);
        if (!IsSameAnnotation(*sourceType, *bindingType)) {
            auto cast = ctx.ExprCtx.NewCallable(pos, "StrictCast", {value.GetExpressionBody(), ExpandType(pos, *bindingType, ctx.ExprCtx)});
            value = TExpression(std::move(cast), &ctx.ExprCtx, &props);
        }

        // The removed equality rejects NULL inputs and failed casts.
        if (bindingType->IsOptionalOrNull() && !capture.Type->IsOptionalOrNull()) {
            requiredBindings.emplace_back(iu, std::move(value));
            continue;
        }
        bindingElements.Add(iu, std::move(value));
        if (bindingType->IsOptionalOrNull()) {
            restConjuncts.push_back(MakeUnaryCallable("Exists", column(iu)));
        }
    }

    auto remainingDependencies = MissingDomainColumns(dependentJoin->Dependencies, captures.MappedIUs());
    auto domain = dependentJoin->GetDomain();
    if (!remainingDependencies.Items().empty() &&
        (domain->Kind != EOperator::Aggregate || !CastOperator<TOpAggregate>(domain)->GetAggregationTraits().Keys().Empty())) {
        return input;
    }

    // Allocate temporary columns only after all bindings have passed validation.
    // Filter the converted values before unwrapping required captures.
    TMapIUs requiredElements;
    TVector<TExpression> requiredChecks;
    for (auto& [iu, value] : requiredBindings) {
        const auto key = props.InfoUnitRegistry.AddGenerated("domain_key");
        bindingElements.Add(key, std::move(value));
        requiredChecks.push_back(MakeUnaryCallable("Exists", column(key)));
        requiredElements.Add(iu, MakeUnaryCallable("Unwrap", column(key)));
    }

    TIntrusivePtr<IOperator> newBody = MakeIntrusive<TOpMap>(correlatedInput, pos, std::move(bindingElements));
    if (!requiredChecks.empty()) {
        newBody = MakeIntrusive<TOpFilter>(newBody, pos, MakeConjunction(requiredChecks, props.PgSyntax));
        newBody = MakeIntrusive<TOpMap>(newBody, pos, std::move(requiredElements));
    }
    if (!restConjuncts.empty()) {
        newBody = MakeIntrusive<TOpFilter>(newBody, pos, MakeConjunction(restConjuncts, props.PgSyntax));
    }

    if (remainingDependencies.Items().empty()) {
        RebindConsumers(*dependentJoin, boundColumns, props.Subplans);
        return newBody;
    }

    // Reduce domain.
    auto smallerDomain = MakeDomainProjection(CastOperator<TOpAggregate>(domain)->GetInput(), remainingDependencies.Unordered(), domain->Pos);
    RebindConsumers(*dependentJoin, boundColumns, props.Subplans);
    return MakeIntrusive<TOpDependentJoin>(smallerDomain, newBody, remainingDependencies.Unordered(), dependentJoin->Pos);
}

bool TPushDependentJoinThroughFilterRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return IsDependentJoinOver(input, EOperator::Filter);
}

TIntrusivePtr<IOperator> TPushDependentJoinThroughFilterRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx,
                                                                                 TPlanProps& props) {
    auto dependentJoin = CastOperator<TOpDependentJoin>(input);
    auto body = dependentJoin->GetInput();
    if (body->Kind != EOperator::Filter) {
        return input;
    }

    auto filter = CastOperator<TOpFilter>(body);
    auto newInput = PushInto(dependentJoin, filter->GetInput());
    return MakeIntrusive<TOpFilter>(newInput, filter->Pos, TExpression(filter->GetFilterExpression().GetLambda(), &ctx.ExprCtx, &props));
}

bool TPushDependentJoinThroughMapRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return IsDependentJoinOver(input, EOperator::Map);
}

TIntrusivePtr<IOperator> TPushDependentJoinThroughMapRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    Y_UNUSED(ctx);
    Y_UNUSED(props);

    auto dependentJoin = CastOperator<TOpDependentJoin>(input);
    auto body = dependentJoin->GetInput();
    if (body->Kind != EOperator::Map) {
        return input;
    }
    auto map = CastOperator<TOpMap>(body);

    for (const auto iu : map->GetMapElements().Keys()) {
        if (dependentJoin->Dependencies.Contains(iu)) {
            return input;
        }
    }

    auto newInput = PushInto(dependentJoin, map->GetInput());
    return MakeIntrusive<TOpMap>(newInput, map->Pos, map->GetMapElements());
}

bool TPushDependentJoinThroughAggregateRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return IsDependentJoinOver(input, EOperator::Aggregate);
}

TIntrusivePtr<IOperator> TPushDependentJoinThroughAggregateRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx,
                                                                                     TPlanProps& props) {
    auto dependentJoin = CastOperator<TOpDependentJoin>(input);
    auto body = dependentJoin->GetInput();
    if (body->Kind != EOperator::Aggregate) {
        return input;
    }

    auto aggregate = CastOperator<TOpAggregate>(body);
    Y_ENSURE(aggregate->GetAggregationPhase() == EOpPhase::Undefined);

    auto newKeyColumns = MissingDomainColumns(dependentJoin->GetDomainColumns(), aggregate->GetKeyColumns().Unordered());
    for (const auto iu : aggregate->GetKeyColumns().Items()) {
        newKeyColumns.Append(iu);
    }

    auto newTraits = aggregate->GetAggregationTraits();
    if (aggregate->IsDistinctAll()) {
        // DISTINCT ALL outputs only its results: consumers read the domain from new results.
        TSubstitutions domainResults;
        const auto missingDomainColumns = MissingDomainColumns(dependentJoin->GetDomainColumns(), newTraits.Keys());
        for (const auto iu : missingDomainColumns.Items()) {
            domainResults.Add(iu, props.InfoUnitRegistry.AddCopy(iu));
            newTraits.Add(domainResults.At(iu), TOpAggregationTraits{iu, "distinct"});
        }
        RebindConsumers(*dependentJoin, domainResults, props.Subplans);
    }

    auto newInput = PushInto(dependentJoin, aggregate->GetInput());
    auto newAggregate =
        MakeIntrusive<TOpAggregate>(newInput, newTraits, newKeyColumns, aggregate->GetAggregationPhase(), aggregate->IsDistinctAll(), aggregate->Pos);

    if (!aggregate->GetKeyColumns().Items().empty() || aggregate->IsDistinctAll()) {
        return newAggregate;
    }

    // Special case for count.
    TUnorderedIUs countResults;
    for (const auto& [iu, traits] : newTraits.Items()) {
        if (traits.AggFunction == "count") {
            countResults.Add(iu);
        }
    }

    if (countResults.Empty()) {
        return newAggregate;
    }

    return RestoreEmptyGroupCounts(dependentJoin, newAggregate, countResults, ctx, props);
}

bool TPushDependentJoinThroughUnionAllRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return IsDependentJoinOver(input, EOperator::UnionAll);
}

TIntrusivePtr<IOperator> TPushDependentJoinThroughUnionAllRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx,
                                                                                   TPlanProps& props) {
    Y_UNUSED(ctx);

    auto dependentJoin = CastOperator<TOpDependentJoin>(input);
    auto body = dependentJoin->GetInput();
    if (body->Kind != EOperator::UnionAll) {
        return input;
    }
    auto unionAll = CastOperator<TOpUnionAll>(body);

    if (ColumnsIntersect(dependentJoin->GetDomainColumns(), unionAll->GetOutputIUs())) {
        return input;
    }

    // Push on each side.
    TVector<TIntrusivePtr<IOperator>> newInputs;
    newInputs.reserve(unionAll->GetChildCount());
    for (const auto& child : unionAll->GetInputs()) {
        newInputs.push_back(newInputs.empty() ? PushInto(dependentJoin, child) : PushIntoCopy(newInputs.front(), child, props));
    }

    // Each branch carries the domain in its own columns: the union outputs new ones.
    auto newColumns = unionAll->GetColumns();
    TSubstitutions unionColumns;
    for (const auto iu : dependentJoin->Dependencies) {
        TUnionInputRow row;
        for (const auto& newInput : newInputs) {
            row.Inputs.push_back(CastOperator<TOpDependentJoin>(newInput)->GetDomainColumn(iu));
        }
        const auto column = dependentJoin->GetDomainColumn(iu);
        unionColumns.Add(column, props.InfoUnitRegistry.AddCopy(column));
        newColumns.Add(unionColumns.At(column), std::move(row));
    }
    RebindConsumers(*dependentJoin, unionColumns, props.Subplans);

    return MakeIntrusive<TOpUnionAll>(newInputs, unionAll->Pos, newColumns, unionAll->Ordered);
}

bool TPushDependentJoinThroughJoinRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return IsDependentJoinOver(input, EOperator::Join);
}

TIntrusivePtr<IOperator> TPushDependentJoinThroughJoinRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    auto dependentJoin = CastOperator<TOpDependentJoin>(input);
    auto body = dependentJoin->GetInput();
    if (body->Kind != EOperator::Join) {
        return input;
    }
    auto join = CastOperator<TOpJoin>(body);
    const auto& dependencies = dependentJoin->Dependencies;

    const bool leftCorrelated = HasFreeCorrelation(join->GetLeftInput(), dependencies);
    const bool rightCorrelated = HasFreeCorrelation(join->GetRightInput(), dependencies);

    if (!leftCorrelated && !rightCorrelated) {
        return input;
    }

    const auto joinKind = GetValidJoinKind(join->JoinKind);
    const bool innerLike = joinKind == "Inner" || joinKind == "Cross";
    const bool leftPreserving = innerLike || joinKind == "Left" || joinKind == "LeftSemi" || joinKind == "LeftOnly" || joinKind == "LeftMark";

    // Here we want to push the dependent join on the side where we have a free variables.
    if (leftCorrelated && !rightCorrelated && leftPreserving) {
        auto newLeft = PushInto(dependentJoin, join->GetLeftInput());
        return join->WithInputs(newLeft, join->GetRightInput(), join->JoinKeys);
    }

    // Inner or cross.
    if (!leftCorrelated && rightCorrelated && innerLike) {
        auto newRight = PushInto(dependentJoin, join->GetRightInput());
        return MakeIntrusive<TOpJoin>(join->GetLeftInput(), newRight, join->Pos, join->JoinKind, join->JoinKeys, join->JoinFilters);
    }

    // All right joins must be rewritten before to left joins.
    if (!leftPreserving) {
        return input;
    }

    // Otherwise push a dependet join on both sides.
    TIntrusivePtr<IOperator> newLeft = PushInto(dependentJoin, join->GetLeftInput());
    TIntrusivePtr<IOperator> newRight = PushIntoCopy(newLeft, join->GetRightInput(), props);

    // Add a domain keys if both side a correlated.
    TJoinIUs domainKeys;
    for (const auto iu : dependencies) {
        domainKeys.Add(CastOperator<TOpDependentJoin>(newLeft)->GetDomainColumn(iu), CastOperator<TOpDependentJoin>(newRight)->GetDomainColumn(iu));
    }
    domainKeys = MakeNullSafeJoinKeys(newLeft, newRight, domainKeys, ctx.ExprCtx);

    auto joinKeys = join->JoinKeys;
    for (const auto& key : domainKeys.Items()) {
        joinKeys.Add(key);
    }

    // A mark join groups by the domain keys too: a left row reads the right rows of its domain value.
    auto newJoin = join->WithInputs(newLeft, newRight, joinKeys);
    // rewrite cross to inner because it has a join keys based on domain.
    newJoin->JoinKind = joinKind == "Cross" ? "Inner" : joinKind;
    return newJoin;
}

bool TPushDependentJoinThroughReplicateRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return IsDependentJoinOver(input, EOperator::Replicate);
}

// Only Replicate outputs share an operator. Push through an output as through any
// shared operator: this consumer gets its own copy of the producer.
TIntrusivePtr<IOperator> TPushDependentJoinThroughReplicateRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx,
                                                                                    TPlanProps& props) {
    auto dependentJoin = CastOperator<TOpDependentJoin>(input);
    auto body = dependentJoin->GetInput();
    if (body->Kind != EOperator::Replicate || !HasFreeCorrelation(body, dependentJoin->Dependencies)) {
        return input;
    }

    auto replicateOutput = CastOperator<TOpReplicate>(body);
    if (TOpReplicate::TryCollapse(body, ctx.ExprCtx, props)) {
        return PushInto(dependentJoin, body);
    }
    const auto& producer = *replicateOutput->GetReplicate().GetInput();
    // CopyWithInputs does not clone subplan call bindings and their captures.
    // Full subtree copying can handle them; this shallow-copy path cannot.
    if (!producer.GetSubplanIUs(props.Subplans).Empty() || !CanDuplicateOperator(producer, ctx.UdfDeterminism)) {
        return input;
    }

    TSubstitutions outputs;
    auto copy = CopyForConsumer(*replicateOutput, outputs, props);
    RebindConsumers(*dependentJoin, outputs, props.Subplans);
    return PushInto(dependentJoin, copy);
}

bool TPushDependentJoinThroughSortRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return IsDependentJoinOver(input, EOperator::Sort);
}

TIntrusivePtr<IOperator> TPushDependentJoinThroughSortRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx,
                                                                                TPlanProps& props) {
    auto dependentJoin = CastOperator<TOpDependentJoin>(input);
    auto body = dependentJoin->GetInput();
    if (body->Kind != EOperator::Sort) {
        return input;
    }

    auto sort = CastOperator<TOpSort>(body);
    // The output of a dependent join has no order, a limit above already took the sort keys.
    if (!sort->LimitCond) {
        return PushInto(dependentJoin, sort->GetInput());
    }
    if (!sort->LimitCond->GetRawInputIUs().Empty()) {
        return input;
    }
    return LimitPerDomainValue(dependentJoin, sort->GetInput(), sort->GetSortElements(), *sort->LimitCond, std::nullopt, sort->Pos, ctx, props);
}

bool TPushDependentJoinThroughLimitRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return IsDependentJoinOver(input, EOperator::Limit);
}

TIntrusivePtr<IOperator> TPushDependentJoinThroughLimitRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx,
                                                                                 TPlanProps& props) {
    auto dependentJoin = CastOperator<TOpDependentJoin>(input);
    auto body = dependentJoin->GetInput();
    if (body->Kind != EOperator::Limit) {
        return input;
    }

    auto limit = CastOperator<TOpLimit>(body);
    // Row numbers are compared with the same bounds for every domain value.
    if (!limit->GetUniqueRawInputIUs().Empty()) {
        return input;
    }

    // Without a sort a limit takes any rows.
    return LimitPerDomainValue(dependentJoin, limit->GetInput(), FindLimitOrdering(limit->GetInput()), limit->GetLimitCond(),
                               limit->GetOffsetCond(), limit->Pos, ctx, props);
}

bool TDependentJoinNotSupportedRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::DependentJoin;
}

// We should fail if we cannot push dependent join or rewrite it or eliminate it.
TIntrusivePtr<IOperator> TDependentJoinNotSupportedRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    Y_UNUSED(ctx);
    Y_UNUSED(props);

    auto dependentJoin = CastOperator<TOpDependentJoin>(input);
    auto body = dependentJoin->GetInput();

    // Nested one.
    if (HasOperatorBelow(body, EOperator::DependentJoin)) {
        return input;
    }

    Y_ENSURE(false, "Cannot decorrelate the subquery, correlation cannot be pushed through " << body->GetExplainName());
    return input;
}

TSubplanDomain MakeSubplanDomain(TIntrusivePtr<IOperator>& caller, const TUnorderedIUs& parameters,
    TPositionHandle pos, TPlanProps& props)
{
    Y_ENSURE(!parameters.Empty() && parameters.IsSubsetOf(caller->GetOutputIUs()),
        "Correlation parameters must be produced by the caller");
    auto hub = TReplicate::Create(std::move(caller), pos, props.InfoUnitRegistry);
    caller = hub->AddOutput();
    auto replicateOutput = hub->AddOutput();
    TPairedIUs keys;
    for (const auto id : parameters) {
        keys.Add(id, *replicateOutput->GetRebindings().Find(id));
    }
    auto domain = MakeDomainProjection(replicateOutput, keys.Right(), pos);
    return {std::move(domain), std::move(keys)};
}

TIntrusivePtr<IOperator> TSubplanDomain::Bind(TIntrusivePtr<IOperator> body, TPositionHandle pos) && {
    const TSubstitutions substitutions(Keys.Items().begin(), Keys.Items().end());
    for (const auto& item : IterateSubtree(body.get())) {
        if (item.Current->Kind == EOperator::AddDependencies) {
            CastOperator<TOpAddDependencies>(*item.Current).RebindCaptures(substitutions);
        }
    }
    return MakeIntrusive<TOpDependentJoin>(std::move(Input), std::move(body), Keys.Right(), pos);
}

} // namespace NKqp
} // namespace NKikimr
