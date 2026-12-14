#include "kqp_operator.h"
#include "kqp_expression.h"
#include "kqp_rbo_utils.h"
#include <ydb/core/kqp/opt/rbo/kqp_olap_expr_inspection.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider.h>
#include <yql/essentials/core/yql_expr_optimize.h>

#include <util/generic/algorithm.h>

#include <algorithm>
#include <limits>

namespace NKikimr {
namespace NKqp {

using namespace NYql;
using namespace NNodes;

/**
 * Base class Operator methods
 */

const TTypeAnnotationNode* IOperator::GetIUType(TInfoUnitId iu, TExprContext& ctx) const {
    auto structType = Type->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
    return structType->FindItemType(ctx.GetIndexAsString(iu));
}

TUnorderedIUs IOperator::GetSubplanIUs(const TSubplans& subplans) const {
    return subplans.CallsIn(GetUniqueRawInputIUs());
}

void IOperator::ReplaceChild(const TIntrusivePtr<IOperator> oldChild, const TIntrusivePtr<IOperator> newChild) {
    for (size_t i = 0; i < GetChildCount(); i++) {
        if (GetChild(i) == oldChild) {
            SetChild(i, newChild);
            return;
        }
    }
    Y_ENSURE(false, "Did not find a child to replace");
}

// To get output IUs we check whether they're already computed in Props and return them.
// Otherwise we compute and cache missing output IUs for this subtree.
const TUnorderedIUs& IOperator::GetOutputIUs() {
    if (!Props.OutputIUs.has_value()) {
        ComputeOutputIUsSubtree();
        Y_ENSURE(Props.OutputIUs.has_value(), "Computation of output IUs failed for " << GetExplainName());
    }
    return Props.OutputIUs.value();
}

void IOperator::BindExpressionPlanProps(TPlanProps* props) {
    for (const auto& expression : GetExpressions()) {
        expression.get().BindPlanProps(props);
    }
}

void IOperator::ComputeOutputIUsSubtree() {
    for (auto op : GetChildren()) {
        for (const auto& item : IterateSubtree(op)) {
            if (!item.Current->Props.OutputIUs.has_value()) {
                item.Current->ComputeOutputIUs();
            }
        }
    }

    ComputeOutputIUs();
}

/**
 * Replicate and output-port methods
 */

TReplicate::TReplicate(TIntrusivePtr<IOperator> input, TPositionHandle pos, TInfoUnitRegistry& registry)
    : Pos(pos)
    , Input_(std::move(input))
    , Registry_(&registry)
{
    Y_ENSURE(Input_);
}

TIntrusivePtr<TReplicate> TReplicate::Create(TIntrusivePtr<IOperator> input, TPositionHandle pos, TInfoUnitRegistry& registry) {
    return TIntrusivePtr<TReplicate>(new TReplicate(std::move(input), pos, registry));
}

TIntrusivePtr<TOpReplicate> TReplicate::AddOutput() {
    Y_ENSURE(NextOutputIndex_ < std::numeric_limits<ui32>::max(), "Too many Replicate outputs");
    auto output = TIntrusivePtr<TOpReplicate>(new TOpReplicate(this, NextOutputIndex_));
    output->GetOutputIUs();
    ++NextOutputIndex_;
    return output;
}

TOpReplicate::TOpReplicate(TIntrusivePtr<TReplicate> input, ui32 index)
    : IUnaryOperator(EOperator::Replicate, input->Pos)
    , Replicate_(std::move(input))
    , Index_(index)
{
    if (IsPrimary()) {
        Type = GetInput()->Type;
    }
}

bool IsSharedReadPort(const IOperator& op) {
    const auto* producer = &op;
    while (producer->Kind == EOperator::Replicate) {
        producer = CastOperator<TOpReplicate>(*producer).GetInput().Get();
    }
    return producer != &op && producer->Kind == EOperator::Source;
}

std::optional<ui32> GetReplicateOutputIndex(const IOperator& op) {
    const auto* input = &op;
    while (input->Kind != EOperator::Replicate) {
        if (!input->Props.StageId || input->GetChildCount() != 1) {
            return std::nullopt;
        }
        const auto* child = input->GetChild(0).Get();
        if (child->Props.StageId != input->Props.StageId) {
            return std::nullopt;
        }
        input = child;
    }

    const auto& port = CastOperator<TOpReplicate>(*input);
    const auto& outputs = port.GetReplicate().GetOutputs();
    Y_ENSURE(std::find(outputs.begin(), outputs.end(), &port) != outputs.end(), "Expected a reachable Replicate port");
    return std::count_if(outputs.begin(), outputs.end(), [&](const auto* output) {
        return output->GetIndex() < port.GetIndex();
    });
}

bool TOpReplicate::TryCollapse(TIntrusivePtr<IOperator>& slot, TExprContext& ctx, TPlanProps& props) {
    if (slot->Kind != EOperator::Replicate) {
        return false;
    }
    auto& port = CastOperator<TOpReplicate>(*slot);
    auto& hub = port.GetReplicate();
    const auto& outputs = hub.GetOutputs();
    if (outputs.size() != 1 || outputs.front() != &port) {
        return false;
    }
    TMapIUs copies;
    if (!port.IsPrimary()) {
        const auto& bindings = port.GetRebindings();
        for (const auto source : hub.GetInput()->GetOutputIUs()) {
            copies.Add(*bindings.Find(source), MakeColumnAccess(source, port.Pos, &ctx, &props));
        }
    }
    auto replacement = hub.GetInput();
    if (!copies.Keys().Empty()) {
        replacement = MakeIntrusive<TOpMap>(std::move(replacement), port.Pos, std::move(copies));
    }
    slot = std::move(replacement);
    return true;
}

void TOpReplicate::RefreshBindings() {
    if (IsPrimary()) {
        return;
    }
    auto& hub = GetReplicate();
    const auto& inputs = GetInput()->GetOutputIUs();
    if (Props.OutputIUs && InputIUs_ == inputs) {
        return;
    }

    TVector<TInfoUnitId> outputs;
    outputs.reserve(inputs.Size());
    for (const auto input : inputs) {
        auto* output = Rebindings_.Find(input);
        if (!output) {
            // Copy the label before registry growth can invalidate its storage.
            output = &Rebindings_.Add(input, hub.Registry_->AddCopy(input));
        }
        outputs.push_back(*output);
    }
    TUnorderedIUs outputIUs;
    outputIUs.Assign(outputs);
    InputIUs_ = inputs;
    Props.OutputIUs = std::move(outputIUs);
}

const TUnorderedIUs& TOpReplicate::GetOutputIUs() {
    if (IsPrimary()) {
        return GetInput()->GetOutputIUs();
    }
    RefreshBindings();
    return *Props.OutputIUs;
}

const TMappedIUs<TInfoUnitId>& TOpReplicate::GetRebindings() {
    RefreshBindings();
    return Rebindings_;
}

TUnorderedIUs TOpReplicate::MapToInput(const TUnorderedIUs& outputIUs) {
    Y_ENSURE(outputIUs.IsSubsetOf(GetOutputIUs()), "IU is not a current Replicate output");
    if (IsPrimary()) {
        return outputIUs;
    }
    TVector<TInfoUnitId> inputs;
    inputs.reserve(outputIUs.Size());
    for (const auto input : InputIUs_) {
        if (outputIUs.Contains(*Rebindings_.Find(input))) {
            inputs.push_back(input);
        }
    }
    TUnorderedIUs result;
    result.Assign(inputs);
    return result;
}

TSubstitutions TOpReplicate::RebindInputs(const TSubstitutions& substitutions) {
    TSubstitutions result;
    if (IsPrimary() || substitutions.Keys().Empty()) {
        return result; // Producer substitutions already apply to this port.
    }
    // Do not refresh against the partially rewritten producer. Existing entries
    // are the old correspondence, including bindings hidden by earlier pruning.
    TMappedIUs<TInfoUnitId> rebound;
    for (const auto source : Rebindings_.Keys()) {
        const auto input = Substitute(source, substitutions);
        const auto output = *Rebindings_.Find(source);
        auto* representative = rebound.Find(input);
        if (!representative) {
            // Prefer an unchanged source's binding when coalescing. A source
            // that itself moves (e.g. a simultaneous swap) cannot donate its ID.
            const auto* origin = Substitute(input, substitutions) == input ? Rebindings_.Find(input) : nullptr;
            representative = &rebound.Add(input, origin ? *origin : output);
        }
        if (output != *representative) {
            result.Add(output, *representative);
        }
    }
    Rebindings_ = std::move(rebound);
    InputIUs_.Clear();
    Props.OutputIUs.reset();
    return result;
}

/**
 * EmptySource operator methods
 */

/**
 * OpRead operator methods
 */

TIntrusivePtr<TOpRead> TOpRead::FromExpr(TExprNode::TPtr node, TInfoUnitRegistry& registry) {
    const auto opSource = TKqpOpRead(node);
    const auto alias = opSource.Alias().StringValue();

    // Keep each Read's definitions consecutive, then bulk-build the bitset.
    TVector<TInfoUnitId> ids;
    ids.reserve(opSource.Columns().Size());
    for (const auto& column : opSource.Columns()) {
        ids.push_back(registry.Add(TInfoUnit(alias, column.StringValue())));
    }

    TUnorderedIUs columns;
    columns.Assign(ids);
    const auto storageType = opSource.SourceType().StringValue() == "Row" ? NYql::EStorageType::RowStorage : NYql::EStorageType::ColumnStorage;
    auto read = MakeIntrusive<TOpRead>(alias, std::move(columns), storageType, opSource.Table().Ptr(),
        nullptr, nullptr, std::nullopt, std::nullopt, ESortDir::None, TPhysicalOpProps{}, node->Pos());
    if (const auto settings = opSource.Settings()) {
        read->ForcePrimary = TKqpReadTableSettings::Parse(settings.Cast()).ForcePrimary;
    }
    if (const auto index = opSource.Index()) {
        read->ForceIndex = index.Cast().StringValue();
    }
    return read;
}

TOpRead::TOpRead(const TString& alias, TUnorderedIUs columns, const NYql::EStorageType storageType,
                 const TExprNode::TPtr& tableCallable, const TExprNode::TPtr& olapFilterLambda, const TExprNode::TPtr& limit, std::optional<TRangeInfo> ranges,
                 const std::optional<TExpression>& originalPredicate, const ESortDir sortDir, const TPhysicalOpProps& props, TPositionHandle pos,
                 bool requireSortedRead)
    : IOperator(EOperator::Source, pos, props)
    , Alias(alias)
    , StorageType(storageType)
    , TableCallable(tableCallable)
    , OlapFilterLambda(olapFilterLambda)
    , Limit(limit)
    , OriginalPredicate(originalPredicate)
    , SortDir(sortDir)
    , RequireSortedRead(requireSortedRead)
    , RangeInfo(std::move(ranges))
    , Columns_(std::move(columns)) {
}

NYql::EStorageType TOpRead::GetTableStorageType() const {
    return StorageType;
}

TUnorderedIUs TOpRead::GetRequiredColumns(TExprContext& ctx) const {
    TUnorderedIUs required;
    if (OriginalPredicate) {
        required = OriginalPredicate->GetRawInputIUs();
        required.IntersectWith(Columns_);
    }
    if (!OlapFilterLambda) {
        return required;
    }

    const auto inspection = NOpt::InspectOlapProcessLambda(OlapFilterLambda);
    if (inspection.RequiresAllInputColumns) {
        return Columns_;
    }
    // Match canonical ID atoms, not registry labels or storage column names.
    for (const auto id : Columns_) {
        if (inspection.Columns.contains(ctx.GetIndexAsString(id))) {
            required.Add(id);
        }
    }
    return required;
}

TUnorderedIUs TOpRead::GetComputedColumns() const {
    TUnorderedIUs computed;
    if (!OlapFilterLambda) {
        return computed;
    }
    // A projection which overwrites a stored column reads it too.
    const auto inspection = NOpt::InspectOlapProcessLambda(OlapFilterLambda);
    for (const auto id : Columns_) {
        const auto name = ::ToString(id);
        if (!inspection.Columns.contains(name) && IsIn(inspection.ProjectionColumns, name)) {
            computed.Add(id);
        }
    }
    return computed;
}

TInfoUnitId TMapElement::GetColumnAccess() const {
    Y_ENSURE(IsColumnAccess());
    const auto& ids = Expr.GetRawInputIUs();
    Y_ENSURE(ids.Size() == 1);
    return *ids.begin();
}

/**
 * OpMap operator methods
 */
TOpMap::TOpMap(TIntrusivePtr<IOperator> input, TPositionHandle pos, TMapIUs elements, bool needToPush)
    : TOpMap(std::move(input), pos, TPhysicalOpProps{}, std::move(elements))
{
    NeedToPush = needToPush;
}

TOpMap::TOpMap(TIntrusivePtr<IOperator> input, TPositionHandle pos, const TPhysicalOpProps& props,
    TMapIUs elements)
    : IUnaryOperator(EOperator::Map, pos, props, input)
    , MapElements(std::move(elements))
{}

void TOpMap::SetMapElements(TMapIUs elements) {
    MapElements = std::move(elements);
    Props.OutputIUs.reset();
}

void TOpMap::AddMapElement(TInfoUnitId output, TMapElement element) {
    MapElements.Add(output, std::move(element));
    Props.OutputIUs.reset();
}

void TOpMap::RemoveMapElement(TInfoUnitId output) {
    MapElements.Remove(output);
    Props.OutputIUs.reset();
}

void TOpMap::SetMapElementExpression(TInfoUnitId output, TExpression expression) {
    const auto* element = MapElements.Find(output);
    Y_ENSURE(element, "Unknown Map output " << output);
    // Output IDs are unchanged: a definition edit keeps the Map's output set.
    MapElements.Replace(output, std::move(expression));
}

void TOpMap::ComputeOutputIUs() {
    auto result = GetInput()->GetOutputIUs();
    Y_ENSURE(!result.HasAny(MapElements.Keys()), "Map definitions must have fresh IDs");
    result.UnionWith(MapElements.Keys());
    Props.OutputIUs = std::move(result);
}

TUnorderedIUs TOpMap::GetUsedIUs(TPlanProps& props) {
    TUnorderedIUs result;
    for (const auto& [id, element] : MapElements.Items()) {
        element.GetExpression().BindPlanProps(&props);
        result.UnionWith(element.GetExpression().GetInputIUs(false, true));
    }
    return result;
}

TVector<std::reference_wrapper<const TExpression>> TOpMap::GetExpressions() const {
    TVector<std::reference_wrapper<const TExpression>> result;
    result.reserve(MapElements.Items().size());
    for (const auto& [id, element] : MapElements.Items()) {
        result.push_back(std::cref(element.GetExpression()));
    }
    return result;
}

void TOpMap::ApplyReplaceMap(const TNodeOnNodeOwnedMap& replacements, TRBOContext& ctx) {
    // Replacing values keeps the map structure; keys and iterators stay valid.
    for (const auto& [id, element] : MapElements.Items()) {
        SetMapElementExpression(id, element.GetExpression().ApplyReplaceMap(replacements, ctx));
    }
}

/**
 * OpAddDependencies methods
 */
TOpAddDependencies::TOpAddDependencies(TIntrusivePtr<IOperator> input, TPositionHandle pos, TDependencyIUs dependencies)
    : IUnaryOperator(EOperator::AddDependencies, pos, input)
{
    SetDependencies(std::move(dependencies));
}

void TOpAddDependencies::SetDependencies(TDependencyIUs dependencies) {
    Y_ENSURE(!dependencies.Keys().HasAny(dependencies.MappedIUs()), "Captures must have fresh local IDs");
    Dependencies = std::move(dependencies);
    Props.OutputIUs.reset();
}

bool TOpAddDependencies::RebindCaptures(const TSubstitutions& substitutions) {
    bool changed = false;
    auto dependencies = Dependencies;
    for (const auto& [local, capture] : Dependencies.Items()) {
        if (const auto outer = Substitute(capture.Outer, substitutions); outer != capture.Outer) {
            dependencies.Replace(local, TCapturedIU{outer, capture.Type});
            changed = true;
        }
    }
    if (changed) {
        SetDependencies(std::move(dependencies));
    }
    return changed;
}

void TOpAddDependencies::ComputeOutputIUs() {
    auto result = GetInput()->GetOutputIUs();
    Y_ENSURE(!result.HasAny(Dependencies.Keys()), "Captured IDs must be disjoint from the input");
    result.UnionWith(Dependencies.Keys());
    Props.OutputIUs = std::move(result);
}

/**
 * OpFilter operator methods
 */

TOpFilter::TOpFilter(TIntrusivePtr<IOperator> input, TPositionHandle pos, const TExpression& filterExpr)
    : IUnaryOperator(EOperator::Filter, pos, input)
    , FilterExpr(filterExpr) {
}

TOpFilter::TOpFilter(TIntrusivePtr<IOperator> input, TPositionHandle pos, const TPhysicalOpProps& props, const TExpression& filterExpr, bool partiallyPushedDown)
    : IUnaryOperator(EOperator::Filter, pos, props, input)
    , PartiallyPushedDown(partiallyPushedDown)
    , FilterExpr(filterExpr) {
}

TVector<std::reference_wrapper<const TExpression>> TOpFilter::GetExpressions() const {
    return {std::cref(FilterExpr)};
}

void TOpFilter::SetFilterExpression(TExpression filterExpr) {
    FilterExpr = std::move(filterExpr);
}

void TOpFilter::ApplyReplaceMap(const TNodeOnNodeOwnedMap& map, TRBOContext & ctx) {
    SetFilterExpression(FilterExpr.ApplyReplaceMap(map, ctx));
}

TUnorderedIUs TOpFilter::GetFilterIUs(TPlanProps& props) const {
    FilterExpr.BindPlanProps(&props);
    return FilterExpr.GetInputIUs(true, true);
}

TUnorderedIUs TOpFilter::GetUsedIUs(TPlanProps& props) {
    FilterExpr.BindPlanProps(&props);
    return FilterExpr.GetInputIUs(false, true);
}

/**
 * OpJoin operator methods
 */

TOpJoin::TOpJoin(TIntrusivePtr<IOperator> left, TIntrusivePtr<IOperator> right, TPositionHandle pos,
    TString kind, TJoinIUs keys)
    : TOpJoin(std::move(left), std::move(right), pos, std::move(kind), std::move(keys), {})
{}

TOpJoin::TOpJoin(TIntrusivePtr<IOperator> left, TIntrusivePtr<IOperator> right, TPositionHandle pos,
    TString kind, TJoinIUs keys, const TVector<TExpression>& filters)
    : IBinaryOperator(EOperator::Join, pos, std::move(left), std::move(right))
    , JoinKind(std::move(kind))
    , JoinKeys(std::move(keys))
    , JoinFilters(filters)
{
    Y_ENSURE(JoinKind != "LeftMark", "A mark join needs its mark");
}

TOpJoin::TOpJoin(TIntrusivePtr<IOperator> left, TIntrusivePtr<IOperator> right, TPositionHandle pos,
    TJoinIUs keys, TJoinIUs markKeys, TInfoUnitId markOutput)
    : IBinaryOperator(EOperator::Join, pos, std::move(left), std::move(right))
    , JoinKind("LeftMark")
    , JoinKeys(std::move(keys))
    , MarkKeys(std::move(markKeys))
    , MarkOutput(markOutput)
{
    // A null in a mark key is unknown, never equal.
    Y_ENSURE(!HasEqualNullsKey(MarkKeys), "Mark keys cannot use IS NOT DISTINCT FROM");
    Y_ENSURE(!JoinKeys.Items().empty() || !MarkKeys.Items().empty(), "A mark join needs keys");
}

TIntrusivePtr<TOpJoin> TOpJoin::WithInputs(TIntrusivePtr<IOperator> left, TIntrusivePtr<IOperator> right, TJoinIUs keys) const {
    if (IsMarkJoin()) {
        return MakeIntrusive<TOpJoin>(std::move(left), std::move(right), Pos, std::move(keys), MarkKeys, *MarkOutput);
    }
    return MakeIntrusive<TOpJoin>(std::move(left), std::move(right), Pos, JoinKind, std::move(keys), JoinFilters);
}

std::pair<TOrderedIUs<>, TOrderedIUs<>> TOpJoin::GetInputPartitioning(bool allowReuse) const {
    const bool requestLeft = Props.LeftShuffleBy && !Props.LeftShuffleBy->Items().empty();
    const bool requestRight = Props.RightShuffleBy && !Props.RightShuffleBy->Items().empty();
    const TOrderedIUs<> empty;
    const auto& leftInput = allowReuse ? GetLeftInput()->Props.Metadata->ShuffledByColumns : empty;
    const auto& rightInput = allowReuse ? GetRightInput()->Props.Metadata->ShuffledByColumns : empty;
    const auto& left = requestLeft ? *Props.LeftShuffleBy : leftInput;
    const auto& right = requestRight ? *Props.RightShuffleBy : rightInput;

    // CBO can match an equivalent column through an alias. With no requested
    // order on either side, derive the pair from the current join keys below.
    if (Props.LeftShuffleBy && Props.RightShuffleBy && (requestLeft || requestRight) && left.Items().size() == right.Items().size()) {
        return {left, right};
    }

    // Translate all partition columns in order. With multiple equalities for
    // one column, prefer the existing key on the other side, then the first match.
    const auto translate = [&](const TOrderedIUs<>& from, const TOrderedIUs<>& to, bool fromLeft) {
        TOrderedIUs<> result;
        for (size_t i = 0; i < from.Items().size(); ++i) {
            const auto id = from.Items()[i];
            std::optional<TInfoUnitId> other;
            for (const auto& key : JoinKeys.Items()) {
                if ((fromLeft ? key.first : key.second) != id) {
                    continue;
                }
                const auto match = fromLeft ? key.second : key.first;
                if (i < to.Items().size() && to.Items()[i] == match) {
                    other = match;
                    break;
                }
                if (!other) {
                    other = match;
                }
            }
            if (!other) {
                return TOrderedIUs<>{};
            }
            result.Append(*other);
        }
        return result;
    };

    // Prefer a requested order, then an existing left or right partitioning.
    if (!requestRight) {
        if (auto rhs = translate(left, right, true); !rhs.Items().empty()) {
            return {left, std::move(rhs)};
        }
    }
    if (auto lhs = translate(right, left, false); !lhs.Items().empty()) {
        return {std::move(lhs), right};
    }

    TOrderedIUs<> lhs, rhs;
    for (const auto& key : JoinKeys.Items()) {
        lhs.Append(key.first);
        rhs.Append(key.second);
    }
    return {std::move(lhs), std::move(rhs)};
}

TJoinIUs::TPairs TOpJoin::GetAllKeys() const {
    auto keys = JoinKeys.Items();
    keys.insert(keys.end(), MarkKeys.Items().begin(), MarkKeys.Items().end());
    return keys;
}

void TOpJoin::ComputeOutputIUs() {
    Y_ENSURE(!GetLeftInput()->GetOutputIUs().HasAny(GetRightInput()->GetOutputIUs()),
        "Join input IDs overlap: shared producers require distinct Replicate ports");
    TUnorderedIUs result;
    if (JoinOutputsLeft(JoinKind)) {
        result.UnionWith(GetLeftInput()->GetOutputIUs());
    }
    if (JoinOutputsRight(JoinKind)) {
        result.UnionWith(GetRightInput()->GetOutputIUs());
    }
    if (MarkOutput) {
        result.Add(*MarkOutput);
    }
    Props.OutputIUs = std::move(result);
}

const TUnorderedIUs& TOpJoin::GetUniqueRawInputIUs() const {
    RawInputIUs.Clear();
    for (const auto& expression : JoinFilters) {
        RawInputIUs.UnionWith(expression.GetRawInputIUs());
    }
    return RawInputIUs;
}

TUnorderedIUs TOpJoin::GetUsedIUs(TPlanProps& props) {
    auto result = JoinKeys.Left();
    result.UnionWith(JoinKeys.Right());
    result.UnionWith(MarkKeys.Left());
    result.UnionWith(MarkKeys.Right());
    for (const auto& filter : JoinFilters) {
        filter.BindPlanProps(&props);
        result.UnionWith(filter.GetInputIUs(false, true));
    }
    return result;
}

TVector<std::reference_wrapper<const TExpression>> TOpJoin::GetExpressions() const {
    TVector<std::reference_wrapper<const TExpression>> result;
    for (const auto& expr : JoinFilters) {
        result.push_back(std::cref(expr));
    }
    return result;
}

/**
 * OpDependentJoin.
 * Note: it does not have runtime support. We have to eliminate it or to rewrite it.
 */

TOpDependentJoin::TOpDependentJoin(TIntrusivePtr<IOperator> domain, TIntrusivePtr<IOperator> input,
    TUnorderedIUs dependencies, TPositionHandle pos, TSubstitutions domainColumns)
    : IBinaryOperator(EOperator::DependentJoin, pos, std::move(domain), std::move(input))
    , Dependencies(std::move(dependencies))
    , DomainColumns(std::move(domainColumns))
{
    Y_ENSURE(!Dependencies.Empty(), "Dependent join must have correlated columns");
}

TUnorderedIUs TOpDependentJoin::GetDomainColumns() const {
    TUnorderedIUs result;
    result.Assign(Dependencies | std::views::transform([&](TInfoUnitId parameter) { return GetDomainColumn(parameter); }));
    return result;
}

void TOpDependentJoin::ComputeOutputIUs() {
    auto result = GetDomain()->GetOutputIUs();
    result.UnionWith(GetInput()->GetOutputIUs());
    Props.OutputIUs = std::move(result);
}

/**
 * OpUnionAll operator methods
 */

TOpUnionAll::TOpUnionAll(TVector<TIntrusivePtr<IOperator>> inputs, TPositionHandle pos, TUnionAllIUs columns, bool ordered)
    : IVariadicOperator(EOperator::UnionAll, pos, std::move(inputs))
    , Ordered(ordered)
    , Columns(std::move(columns))
{
    Y_ENSURE(GetChildCount() >= 2, "UnionAll must have at least two inputs");
    Y_ENSURE(Columns.Policy().ChildCount == GetChildCount(), "UnionAll mapping arity differs from its inputs");
}

TOpUnionAll::TOpUnionAll(TIntrusivePtr<IOperator> left, TIntrusivePtr<IOperator> right, TPositionHandle pos,
    TUnionAllIUs columns, bool ordered)
    : TOpUnionAll([&] {
        TVector<TIntrusivePtr<IOperator>> inputs;
        inputs.push_back(std::move(left));
        inputs.push_back(std::move(right));
        return inputs;
    }(), pos, std::move(columns), ordered)
{}

/**
 * OpLimit operator methods
 */

TOpLimit::TOpLimit(TIntrusivePtr<IOperator> input, TPositionHandle pos, const TExpression& limitCond, const EOpPhase limitPhase)
    : IUnaryOperator(EOperator::Limit, pos, input)
    , LimitCond(limitCond)
    , LimitPhase(limitPhase) {
}

TOpLimit::TOpLimit(TIntrusivePtr<IOperator> input, TPositionHandle pos, const TExpression& limitCond, const TExpression& offsetCond, const EOpPhase limitPhase)
    : IUnaryOperator(EOperator::Limit, pos, input)
    , LimitCond(limitCond)
    , OffsetCond(offsetCond)
    , LimitPhase(limitPhase) {
}

TOpLimit::TOpLimit(TIntrusivePtr<IOperator> input, TPositionHandle pos, const TPhysicalOpProps& props, const TExpression& limitCond, const EOpPhase limitPhase)
    : IUnaryOperator(EOperator::Limit, pos, props, input)
    , LimitCond(limitCond)
    , LimitPhase(limitPhase) {
}

TOpLimit::TOpLimit(TIntrusivePtr<IOperator> input, TPositionHandle pos, const TPhysicalOpProps& props, const TExpression& limitCond,
                   const std::optional<TExpression> offsetCond, const EOpPhase limitPhase)
    : IUnaryOperator(EOperator::Limit, pos, props, input)
    , LimitCond(limitCond)
    , OffsetCond(offsetCond)
    , LimitPhase(limitPhase) {
}

// Recompute output IUs for now

const TUnorderedIUs& TOpLimit::GetUniqueRawInputIUs() const {
    RawInputIUs = LimitCond.GetRawInputIUs();
    if (OffsetCond) {
        RawInputIUs.UnionWith(OffsetCond->GetRawInputIUs());
    }
    return RawInputIUs;
}

TUnorderedIUs TOpLimit::GetUsedIUs(TPlanProps& props) {
    LimitCond.BindPlanProps(&props);
    auto result = LimitCond.GetInputIUs(false, true);
    if (OffsetCond) {
        OffsetCond->BindPlanProps(&props);
        result.UnionWith(OffsetCond->GetInputIUs(false, true));
    }
    return result;
}

TVector<std::reference_wrapper<const TExpression>> TOpLimit::GetExpressions() const {
    TVector<std::reference_wrapper<const TExpression>> result{std::cref(LimitCond)};
    if (OffsetCond) {
        result.push_back(std::cref(*OffsetCond));
    }
    return result;
}

TExpression TOpLimit::GetInputRowsLimit(TExprContext& ctx, TPlanProps& props) const {
    if (!OffsetCond) {
        return LimitCond;
    }

    // The sum saturates: LIMIT 18446744073709551615 OFFSET 5 still means all rows after the offset.
    constexpr ui64 maxRows = std::numeric_limits<ui64>::max();
    const auto limit = LimitCond.GetExpressionBody();
    const auto offset = OffsetCond->GetExpressionBody();
    ui64 limitValue = 0;
    ui64 offsetValue = 0;
    if (TCoUint64::Match(limit.Get()) && TCoUint64::Match(offset.Get())
        && TryFromString(TCoUint64(limit).Literal().Value(), limitValue)
        && TryFromString(TCoUint64(offset).Literal().Value(), offsetValue)) {
        const ui64 rows = offsetValue > maxRows - limitValue ? maxRows : limitValue + offsetValue;
        return MakeConstant("Uint64", ::ToString(rows), Pos, &ctx);
    }

    // clang-format off
    const auto sum = Build<TCoAdd>(ctx, Pos)
        .Left(limit)
        .Right(offset)
    .Done();
    return TExpression(Build<TCoIf>(ctx, Pos)
        .Predicate<TCoCmpLess>()
            .Left(sum)
            .Right(limit)
        .Build()
        .ThenValue<TCoUint64>()
            .Literal().Build(::ToString(maxRows))
        .Build()
        .ElseValue(sum)
    .Done().Ptr(), &ctx, &props);
    // clang-format on
}

/**
 * Sort operator
 * FIXME: This is temporary, we want to get enforcers working
 */
TOpSort::TOpSort(TIntrusivePtr<IOperator> input, TPositionHandle pos, TSortIUs keys, std::optional<TExpression> limit)
    : TOpSort(std::move(input), pos, TPhysicalOpProps{}, std::move(keys), std::move(limit), EOpPhase::Undefined)
{}

TOpSort::TOpSort(TIntrusivePtr<IOperator> input, TPositionHandle pos, const TPhysicalOpProps& props,
    TSortIUs keys, std::optional<TExpression> limit, EOpPhase phase)
    : IUnaryOperator(EOperator::Sort, pos, props, input)
    , LimitCond(std::move(limit))
    , SortElements(std::move(keys))
    , SortPhase(phase)
{}

const TUnorderedIUs& TOpSort::GetUniqueRawInputIUs() const {
    return LimitCond ? LimitCond->GetRawInputIUs() : IOperator::GetUniqueRawInputIUs();
}

TUnorderedIUs TOpSort::GetUsedIUs(TPlanProps& props) {
    auto result = SortElements.Unordered();
    if (LimitCond) {
        LimitCond->BindPlanProps(&props);
        result.UnionWith(LimitCond->GetInputIUs(false, true));
    }
    return result;
}

TVector<std::reference_wrapper<const TExpression>> TOpSort::GetExpressions() const {
    return LimitCond ? TVector<std::reference_wrapper<const TExpression>>{std::cref(*LimitCond)}
                     : TVector<std::reference_wrapper<const TExpression>>{};
}

TOpTableLookup::TOpTableLookup(TIntrusivePtr<IOperator> input, TPositionHandle pos, const TExprNode::TPtr& table,
    TUnorderedIUs columns, TLookupKeys keys)
    : IUnaryOperator(EOperator::TableLookup, pos, input)
    , Table(table)
    , LookupKeys(std::move(keys))
    , Columns(std::move(columns))
{}

TOpTableLookup::TOpTableLookup(TIntrusivePtr<IOperator> input, TPositionHandle pos, const TExprNode::TPtr& table,
    TUnorderedIUs columns, TLookupKeys keys, const TString& kind, const std::optional<TExpression>& filter,
    const std::optional<TLookupKeyPrefix>& prefix, TJoinIUs residualKeys)
    : TOpTableLookup(std::move(input), pos, table, std::move(columns), std::move(keys))
{
    Y_ENSURE(!LookupKeys.Items().empty(), "Lookup join needs at least one key");
    Y_ENSURE(kind == "Inner" || kind == "Left" || kind == "LeftSemi" || kind == "LeftOnly", "Unsupported lookup join kind");
    if (prefix) {
        Y_ENSURE(prefix->Points && prefix->PointsItemType && !prefix->Columns.empty(), "Invalid lookup key prefix");
    }
    JoinKind = kind;
    FetchedRowFilter = filter;
    Prefix = prefix;
    ResidualJoinKeys = std::move(residualKeys);
    Strategy = ELookupStrategy::LookupJoinRows;
}

TIntrusivePtr<IOperator> TOpTableLookup::GetLeftInput() {
    if (!KeysFromInputLookup) {
        return GetInput();
    }

    Y_ENSURE(GetInput()->Kind == EOperator::TableLookup, "A lookup by keys of the input lookup must be fed by a table lookup");
    auto inputLookup = CastOperator<TOpTableLookup>(GetInput());
    Y_ENSURE(inputLookup->IsJoin(), "A lookup by keys of the input lookup must be fed by a table lookup in join mode");
    return inputLookup->GetLeftInput();
}

void TOpTableLookup::ComputeOutputIUs() {
    auto result = Columns;
    if (IsJoin()) {
        result.UnionWith(GetInput()->GetOutputIUs());
    }
    Props.OutputIUs = std::move(result);
}

const TUnorderedIUs& TOpTableLookup::GetUniqueRawInputIUs() const {
    return FetchedRowFilter ? FetchedRowFilter->GetRawInputIUs() : IOperator::GetUniqueRawInputIUs();
}

TUnorderedIUs TOpTableLookup::GetUsedIUs(TPlanProps& props) {
    Y_UNUSED(props);
    auto result = LookupKeys.Unordered();
    if (Prefix) {
        result.UnionWith(Prefix->Equalities.Unordered());
    }
    return result;
}

TVector<std::reference_wrapper<const TExpression>> TOpTableLookup::GetExpressions() const {
    return FetchedRowFilter ? TVector<std::reference_wrapper<const TExpression>>{std::cref(*FetchedRowFilter)}
                            : TVector<std::reference_wrapper<const TExpression>>{};
}

/**
 * OpIndexLookupJoin operator methods
 */

TOpIndexLookupJoin::TOpIndexLookupJoin(TIntrusivePtr<IOperator> input, TPositionHandle pos, const TString& joinKind,
                                       TJoinIUs joinKeys)
    : IUnaryOperator(EOperator::IndexLookupJoin, pos, input)
    , JoinKind(joinKind)
    , JoinKeys(std::move(joinKeys)) {
}

const TOpTableLookup& TOpIndexLookupJoin::GetTableLookup() const {
    const auto& input = (*GetInput());
    Y_ENSURE(input.Kind == EOperator::TableLookup, "Index lookup join must be fed by a table lookup");
    const auto& lookup = CastOperator<TOpTableLookup>(input);
    Y_ENSURE(lookup.IsJoin(), "Index lookup join must be fed by a table lookup in join mode");
    return lookup;
}

TOpTableLookup& TOpIndexLookupJoin::GetTableLookup() {
    return const_cast<TOpTableLookup&>(std::as_const(*this).GetTableLookup());
}

const TUnorderedIUs& TOpIndexLookupJoin::GetOutputIUs() {
    return JoinOutputsRight(JoinKind) ? GetInput()->GetOutputIUs()
                                     : GetTableLookup().GetInput()->GetOutputIUs();
}

/**
 * OpAggregate operator methods
 */
TOpAggregate::TOpAggregate(TIntrusivePtr<IOperator> input, TAggregationIUs aggregations, TOrderedIUs<> keys,
    EOpPhase phase, bool distinctAll, TPositionHandle pos)
    : TOpAggregate(std::move(input), std::move(aggregations), std::move(keys), phase, distinctAll, TPhysicalOpProps{}, pos)
{}

TOpAggregate::TOpAggregate(TIntrusivePtr<IOperator> input, TAggregationIUs aggregations, TOrderedIUs<> keys,
    EOpPhase phase, bool distinctAll, const TPhysicalOpProps& props, TPositionHandle pos)
    : IUnaryOperator(EOperator::Aggregate, pos, props, input)
    , Aggregations(std::move(aggregations))
    , KeyColumns(std::move(keys))
    , AggregationPhase(phase)
    , DistinctAll(distinctAll)
{}

void TOpAggregate::ComputeOutputIUs() {
    auto result = Aggregations.Keys();
    if (!DistinctAll) {
        result.UnionWith(KeyColumns.Unordered());
    }
    Props.OutputIUs = std::move(result);
}

TUnorderedIUs TOpAggregate::GetUsedIUs(TPlanProps& props) {
    Y_UNUSED(props);
    // Grouping/distinct keys pass through; only aggregation inputs are used.
    return DistinctAll ? TUnorderedIUs{} : Aggregations.MappedIUs();
}

/**
 * OpGroupingSets operator. Logical representation of grouping sets.
 */
TOpGroupingSets::TOpGroupingSets(TIntrusivePtr<TOpAggregate> input, TVector<TUnorderedIUs> groupingSets,
    TMappedIUs<TInfoUnitId> columns, TPositionHandle pos, TMappedIUs<TInfoUnitId> groupingIndicators)
    : IUnaryOperator(EOperator::GroupingSets, pos, input)
    , GroupingSets(std::move(groupingSets))
    , Columns(std::move(columns))
    , GroupingIndicators(std::move(groupingIndicators)) {
    Y_ENSURE(!GroupingSets.empty(), "Grouping sets list must not be empty");
    for (const auto& keys : GroupingSets) {
        Y_ENSURE(keys.IsSubsetOf(CastOperator<TOpAggregate>((*GetInput())).GetKeyColumns().Unordered()), "Unknown grouping-set key");
    }
    Y_ENSURE(!Columns.Keys().HasAny(GetInput()->GetOutputIUs()), "Grouping sets must define fresh output bindings");
    for (const auto& [output, source] : Columns.Items()) {
        Y_ENSURE(GetInput()->GetOutputIUs().Contains(source), "Unknown grouping-set output source");
    }
    Y_ENSURE(!GroupingIndicators.Keys().HasAny(GetInput()->GetOutputIUs()) && !GroupingIndicators.Keys().HasAny(Columns.Keys()),
        "Grouping indicators must define fresh output bindings");
    for (const auto& [output, source] : GroupingIndicators.Items()) {
        Y_ENSURE(CastOperator<TOpAggregate>((*GetInput())).GetKeyColumns().Unordered().Contains(source),
            "Unknown grouping-indicator key");
    }
}

void TOpGroupingSets::ComputeOutputIUs() {
    auto result = Columns.Keys();
    result.UnionWith(GroupingIndicators.Keys());
    Props.OutputIUs = std::move(result);
}

/***
 * OpWindow operator methods
 */
TString ToStringWindowFuncKind(EWindowFuncKind kind) {
    return kind == EWindowFuncKind::Aggregate ? "Aggregate" : "Native";
}

EWindowFuncKind WindowFuncKindFromString(const TString& kind) {
    if (kind == "Aggregate") {
        return EWindowFuncKind::Aggregate;
    }
    Y_ENSURE(kind == "Native", "Unknown window function kind: " << kind);
    return EWindowFuncKind::Native;
}

TString ToStringWindowFrameType(EWindowFrameType type) {
    switch (type) {
        case EWindowFrameType::Rows:
            return "Rows";
        case EWindowFrameType::Range:
            return "Range";
        case EWindowFrameType::Groups:
            return "Groups";
    }
    Y_ENSURE(false, "Unknown window frame type");
}

EWindowFrameType WindowFrameTypeFromString(const TString& type) {
    if (type == "Rows") {
        return EWindowFrameType::Rows;
    } else if (type == "Range") {
        return EWindowFrameType::Range;
    }
    Y_ENSURE(type == "Groups", "Unknown window frame type: " << type);
    return EWindowFrameType::Groups;
}

TString ToStringWindowFrameBound(EWindowFrameBound bound) {
    switch (bound) {
        case EWindowFrameBound::UnboundedPreceding:
            return "UnboundedPreceding";
        case EWindowFrameBound::Preceding:
            return "Preceding";
        case EWindowFrameBound::CurrentRow:
            return "CurrentRow";
        case EWindowFrameBound::Following:
            return "Following";
        case EWindowFrameBound::UnboundedFollowing:
            return "UnboundedFollowing";
    }
    Y_ENSURE(false, "Unknown window frame bound");
}

EWindowFrameBound WindowFrameBoundFromString(const TString& bound) {
    if (bound == "UnboundedPreceding") {
        return EWindowFrameBound::UnboundedPreceding;
    } else if (bound == "Preceding") {
        return EWindowFrameBound::Preceding;
    } else if (bound == "CurrentRow") {
        return EWindowFrameBound::CurrentRow;
    } else if (bound == "Following") {
        return EWindowFrameBound::Following;
    }
    Y_ENSURE(bound == "UnboundedFollowing", "Unknown window frame bound: " << bound);
    return EWindowFrameBound::UnboundedFollowing;
}

TOpWindow::TOpWindow(TIntrusivePtr<IOperator> input, TPositionHandle pos, TWindowIUs functions,
    TOrderedIUs<> partitionKeys, TSortIUs sortKeys, const TOpWindowFrame& frame)
    : IUnaryOperator(EOperator::Window, pos, input)
    , WindowFuncs(std::move(functions))
    , PartitionKeys(std::move(partitionKeys))
    , SortElements(std::move(sortKeys))
    , Frame(frame)
{}

void TOpWindow::ComputeOutputIUs() {
    auto result = GetInput()->GetOutputIUs();
    result.UnionWith(WindowFuncs.Keys());
    Props.OutputIUs = std::move(result);
}

TUnorderedIUs TOpWindow::GetUsedIUs(TPlanProps& props) {
    Y_UNUSED(props);
    auto result = WindowFuncs.MappedIUs();
    result.UnionWith(PartitionKeys.Unordered());
    result.UnionWith(SortElements.Unordered());
    return result;
}

/***
 * OpCBOTree operator methods
 */
TOpCBOTree::TOpCBOTree(TIntrusivePtr<IOperator> treeRoot, TPositionHandle pos) :
    IOperator(EOperator::CBOTree, pos),
    TreeRoot(std::move(treeRoot)),
    TreeNodes({TreeRoot})
{
    RebuildChildren();
}

TOpCBOTree::TOpCBOTree(TIntrusivePtr<IOperator> treeRoot, TVector<TIntrusivePtr<IOperator>> treeNodes, TPositionHandle pos) :
    IOperator(EOperator::CBOTree, pos),
    TreeRoot(std::move(treeRoot)),
    TreeNodes(std::move(treeNodes))
{
    RebuildChildren();
}

void TOpCBOTree::ComputeOutputIUs() {
    // TreeNodes are stored in post-order, so boundary inputs have already been
    // computed and every packed node can be refreshed before its parent.
    for (const auto& node : TreeNodes) {
        node->ComputeOutputIUs();
    }

}

void TOpCBOTree::RebuildChildren() {
    BoundaryInputs_.clear();

    THashSet<IOperator*> treeNodeSet;
    for (const auto& node : TreeNodes) {
        treeNodeSet.insert(node.Get());
    }

    for (const auto& node : TreeNodes) {
        for (size_t index = 0; index < node->GetChildCount(); ++index) {
            if (treeNodeSet.contains(node->GetChild(index).Get())) {
                continue;
            }

            BoundaryInputs_.emplace_back(node.Get(), index);
        }
    }
}

TIntrusivePtr<IOperator>& TOpCBOTree::GetChild(size_t index) {
    const auto& [parent, slot] = BoundaryInputs_.at(index);
    return parent->GetChild(slot);
}

const TIntrusivePtr<IOperator>& TOpCBOTree::GetChild(size_t index) const {
    const auto& [parent, slot] = BoundaryInputs_.at(index);
    return std::as_const(*parent).GetChild(slot);
}

TOpSequencer::TOpSequencer(TIntrusivePtr<IOperator> input, TPositionHandle pos, TExprNode::TPtr table,
    TOrderedIUs<TString> inputColumns, TOrderedIUs<TString> generatedColumns)
    : IUnaryOperator(EOperator::Sequencer, pos, std::move(input))
    , Table(std::move(table))
    , InputColumns_(std::move(inputColumns))
    , GeneratedColumns_(std::move(generatedColumns))
{
    Y_ENSURE(!InputColumns_.Unordered().HasAny(GeneratedColumns_.Unordered()), "Sequence columns must have fresh IUs");
}

void TOpSequencer::ComputeOutputIUs() {
    auto columns = InputColumns_.Unordered();
    columns.UnionWith(GeneratedColumns_.Unordered());
    Props.OutputIUs = std::move(columns);
}

TUnorderedIUs TOpSequencer::GetUsedIUs(TPlanProps& props) {
    Y_UNUSED(props);
    return InputColumns_.Unordered();
}

/**
* Table Effect operator methods: these are inserts/updates/deletes
*/
TOpTableEffect::TOpTableEffect(TIntrusivePtr<IOperator> input, TPositionHandle pos, TExprNode::TPtr table,
    EEffectType type, TEffectOptions options)
    : IUnaryOperator(EOperator::TableEffect, pos, input)
    , Table(std::move(table))
    , EffectType(type)
    , Options(std::move(options))
{
    Y_ENSURE(Options.DefaultColumns.IsSubsetOf(Options.Columns.Unordered()));
}

TUnorderedIUs TOpTableEffect::GetUsedIUs(TPlanProps& props) {
    Y_UNUSED(props);
    auto used = Options.Columns.Unordered();
    used.UnionWith(Options.DefaultColumns);
    return used;
}

namespace {

bool ReadsWriteTarget(const TOpTableEffect& effect, TPlanProps& props, const NOpt::TKqpOptimizeContext& kqpCtx,
    const TKikimrTableDescription& target) {
    const auto targetId = TKqpTable(effect.Table).PathId().Value();
    for (const auto& item : IterateSubtreeWithSubplans(effect.GetInput().Get(), props)) {
        TExprNode::TPtr table;
        if (item.Current->Kind == EOperator::Source) {
            table = CastOperator<TOpRead>(*item.Current).GetTable();
        } else if (item.Current->Kind == EOperator::TableLookup) {
            table = CastOperator<TOpTableLookup>(*item.Current).Table;
        } else {
            continue;
        }
        // A covering index can supply all input columns without a read of the main table.
        const TKqpTable read(table);
        if (read.PathId().Value() == targetId ||
            kqpCtx.Tables->GetMainTableIfTableIsImplTableOfIndex(kqpCtx.Cluster, read.Path().Value()) == &target) {
            return true;
        }
    }
    return false;
}

} // anonymous namespace

TExprNode::TPtr TOpTableEffect::BuildSettings(TRBOContext& rboCtx, TPlanProps& props, ui64 priority) {
    auto& ctx = rboCtx.ExprCtx;
    TString mode;
    
    switch(EffectType) {
        case EEffectType::InsertRows:
        case EEffectType::InsertRowsIndex:
            Y_ENSURE(!Options.OnConflict || *Options.OnConflict == "abort",
                "INSERT conflict handling must be expanded before building sink settings");
            mode = "insert";
            break;
        case EEffectType::UpdateRows:
        case EEffectType::UpdateRowsIndex:
            mode = "update";
            break;
        case EEffectType::UpsertRows:
        case EEffectType::UpsertRowsIndex:
            mode = "upsert";
            break;
        case EEffectType::DeleteRows:
        case EEffectType::DeleteRowsIndex:
            mode = "delete";
            break;
        default:
            Y_ENSURE(false, "Unsupported DML in new optimizer");
    }

    // KqlUpsertRows also represents REPLACE and predicate UPDATE. The
    // frontend's mode determines both main-table and index maintenance.
    bool isConditionalWrite = false;
    if (Options.Settings) {
        for (const auto& setting : *Options.Settings) {
            if (setting->Head().IsAtom(TKqpUpsertRowsSettings::ModeSettingName)) {
                Y_ENSURE(setting->ChildrenSize() == 2 && setting->Child(1)->IsAtom());
                mode = setting->Child(1)->Content();
            } else if (setting->Head().IsAtom({TKqpUpsertRowsSettings::IsConditionalUpdateSettingName,
                                               TKqpDeleteRowsSettings::IsConditionalDeleteSettingName})) {
                isConditionalWrite = true;
            }
        }
    }
    const auto& kqpCtx = rboCtx.KqpCtx;
    const auto& target = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, TKqpTable(Table).Path());
    // Keep an ordinary self-read buffered until its input is consumed. Predicate
    // UPDATE/DELETE carry the same explicit exception as in the YQL optimizer.
    const bool streamWrite = NOpt::CanEnableStreamWrite(target, kqpCtx)
        && (isConditionalWrite || !ReadsWriteTarget(*this, props, kqpCtx, target));

    TString isBatch = "false";
    if (Options.IsBatch.has_value() && Options.IsBatch.value()){
        isBatch = "true";
    }

    TVector<TExprNode::TPtr> defaultColumns;
    // Only the storage boundary needs names; the default-column subset follows
    // input IUs through rewrites, while these destination labels stay fixed.
    for (const auto& [id, name] : Options.Columns.Items()) {
        if (Options.DefaultColumns.Contains(id)) {
            defaultColumns.push_back(ctx.NewAtom(Pos, name));
        }
    }

    TVector<TExprNode::TPtr> settings;
    if (Options.Settings.has_value()) {
        settings = Options.Settings.value();
    }

    TVector<TExprNode::TPtr> returningColumns;
    for (const auto& [id, name] : Options.ReturningColumns.Items()) {
        returningColumns.push_back(ctx.NewAtom(Pos, name));
    }
    // The runtime's row layout follows the struct type's canonical name order;
    // the SQL projection order is restored by the root's result column hints.
    std::sort(returningColumns.begin(), returningColumns.end(),
        [](const auto& lhs, const auto& rhs) { return lhs->Content() < rhs->Content(); });

    return Build<TKqpTableSinkSettings>(ctx, Pos)
            .Table(Table)
            .InconsistentWrite().Build("false")
            .Mode().Build(mode)
            .Priority().Build(::ToString(priority))
            .StreamWrite().Build(streamWrite ? "true" : "false")
            .IsBatch().Build(isBatch)
            .IsIndexImplTable().Build("false")
            .DefaultColumns()
                .Add(defaultColumns)
            .Build()
            .ReturningColumns().Add(returningColumns).Build()
            .Settings()
                .Add(settings)
            .Build()
            .Done().Ptr();
}

/**
 * OpRoot operator methods
 */

namespace {

bool IsEmptyPassthrough(const IOperator& op) {
    switch (op.Kind) {
        case EOperator::Map:
            return CastOperator<TOpMap>(op).GetMapElements().Keys().Empty();
        case EOperator::Window:
            return CastOperator<TOpWindow>(op).GetWindowFuncs().Keys().Empty();
        case EOperator::AddDependencies:
            return CastOperator<TOpAddDependencies>(op).GetDependencies().Keys().Empty();
        default:
            return false;
    }
}

// A scalar aggregate yields exactly one row, even for empty input. Without
// results that row carries nothing, so the input subtree is irrelevant.
bool IsResultlessScalarAggregate(const IOperator& op) {
    if (op.Kind != EOperator::Aggregate) {
        return false;
    }
    const auto& aggregate = CastOperator<TOpAggregate>(op);
    return !aggregate.IsDistinctAll()
        && aggregate.GetAggregationPhase() != EOpPhase::Intermediate
        && aggregate.GetKeyColumns().Items().empty()
        && aggregate.GetAggregationTraits().Keys().Empty();
}

void BypassEmptyOperators(TOpRoot& root, TExprContext& ctx) {
    root.ComputeParents();
    TVector<TIntrusivePtr<IOperator>*> pending{&root.MutableChild(0)};
    for (const auto& [id, subplan] : root.PlanProps.Subplans) {
        pending.push_back(&root.PlanProps.Subplans.MutablePlan(id));
    }
    absl::flat_hash_set<TReplicate*> visited;
    while (!pending.empty()) {
        auto& owner = *pending.back();
        pending.pop_back();
        // No borrowed traversal survives deletion. Descendant slots are queued
        // only after their owner is final.
        while (true) {
            if (IsResultlessScalarAggregate(*owner)) {
                owner = MakeIntrusive<TOpEmptySource>(owner->Pos);
            } else if (IsEmptyPassthrough(*owner)) {
                auto input = CastOperator<IUnaryOperator>(*owner).GetInput();
                owner = std::move(input);
            } else if (!TOpReplicate::TryCollapse(owner, ctx, root.PlanProps)) {
                break;
            }
        }
        if (owner->Kind == EOperator::Replicate) {
            auto& hub = CastOperator<TOpReplicate>(*owner).GetReplicate();
            if (visited.insert(&hub).second) {
                pending.push_back(&hub.GetInput());
            }
        } else {
            for (size_t child = 0; child < owner->GetChildCount(); ++child) {
                pending.push_back(&owner->MutableChild(child));
            }
        }
    }
    // Dropped subtrees may have contained Replicate ports.
    root.ComputeParents();
}

void InvalidateProperties(TOpRoot& root) {
    for (const auto& item : IterateSubtreeWithSubplans(&root, root.PlanProps)) {
        auto& op = *item.Current;
        op.Props.OutputIUs.reset();
        op.Props.Metadata.reset();
        op.Props.Statistics.reset();
        op.Props.ClearLogicalAnalysis();
        op.Type = nullptr;
        op.Parents.clear();
    }
    root.RecomputeOutputIUsSubtree();
}

} // anonymous namespace

void FinishLogicalRewrite(TOpRoot& root, TExprContext& ctx) {
    BypassEmptyOperators(root, ctx);
    InvalidateProperties(root);
}

TOpRoot::TOpRoot(TIntrusivePtr<IOperator> input, TPositionHandle pos, TOrderedIUs<TString> columns,
    TVector<TString> queryColumns)
    : IUnaryOperator(EOperator::Root, pos, input)
    , Columns_(std::move(columns))
    , QueryColumns_(std::move(queryColumns))
{}

void TOpRoot::ComputeOutputIUsSubtree() {
    for (const auto& item : *this) {
        if (!item.Current->Props.OutputIUs.has_value()) {
            item.Current->ComputeOutputIUs();
        }
    }
    if (!Props.OutputIUs.has_value()) {
        ComputeOutputIUs();
    }
}

void TOpRoot::RecomputeOutputIUsSubtree() {
    for (const auto& item : *this) {
        item.Current->ComputeOutputIUs();
    }
    ComputeOutputIUs();
}

void TOpRoot::ComputeParents() {
    // Root postorder visits active operators once and clears every child before its parents add edges.
    absl::flat_hash_set<TReplicate*> replicates;
    for (const auto& item : IterateSubtreeWithSubplans(this, PlanProps)) {
        auto& op = item.Current;
        op->Parents.clear();
        if (op->Kind == EOperator::Replicate) {
            auto* port = CastOperator<TOpReplicate>(op);
            auto& replicate = port->GetReplicate();
            if (replicates.insert(&replicate).second) {
                replicate.Outputs_.clear();
            }
            replicate.Outputs_.push_back(port);
        }
        for (ui32 childIndex = 0; childIndex < op->GetChildCount(); ++childIndex) {
            op->GetChild(childIndex)->Parents.emplace_back(op, childIndex);
        }
    }
}

TOpIterator::TOpIterator(IOperator* op, TPlanProps* props, bool followSubplans, ETraversalOrder order)
    : PlanProps(props)
    , RecurseIntoSubplans(followSubplans)
    , Order(order) {
    Y_ENSURE(!followSubplans || props, "Following subplans requires plan properties");
    // One allocation covers 98.8% of measured TPCH/TPCDS traversals.
    Visited.reserve(96);
    PushFrame(op, nullptr, size_t(0), std::nullopt);
    Advance();
}

TOpIterator::TOpIterator(TOpIterator&& other)
    : Stack(std::make_move_iterator(other.Stack.begin()), std::make_move_iterator(other.Stack.end()))
    , Visited(std::move(other.Visited))
    , Current(std::move(other.Current))
    , PlanProps(other.PlanProps)
    , RecurseIntoSubplans(other.RecurseIntoSubplans)
    , Order(other.Order)
    , AtEnd(other.AtEnd) {
    other.Stack.clear();
    other.Visited.clear();
    other.Current = {};
    other.PlanProps = nullptr;
    other.RecurseIntoSubplans = false;
    other.Order = ETraversalOrder::PostOrder;
    other.AtEnd = true;
}

TOpIterator& TOpIterator::operator=(TOpIterator&& other) {
    if (this != &other) {
        Stack.assign(std::make_move_iterator(other.Stack.begin()), std::make_move_iterator(other.Stack.end()));
        Visited = std::move(other.Visited);
        Current = std::move(other.Current);
        PlanProps = other.PlanProps;
        RecurseIntoSubplans = other.RecurseIntoSubplans;
        Order = other.Order;
        AtEnd = other.AtEnd;

        other.Stack.clear();
        other.Visited.clear();
        other.Current = {};
        other.PlanProps = nullptr;
        other.RecurseIntoSubplans = false;
        other.Order = ETraversalOrder::PostOrder;
        other.AtEnd = true;
    }
    return *this;
}

const TOpIterator::TIteratorItem& TOpIterator::operator*() const {
    return Current;
}

TOpIterator& TOpIterator::operator++() {
    Advance();
    return *this;
}

void TOpIterator::operator++(int) {
    ++(*this);
}

bool TOpIterator::PushFrame(IOperator* op, IOperator* parent, size_t childIdx, std::optional<TInfoUnitId> subplanIU) {
    if (!op || !Visited.insert(op).second) {
        return false;
    }

    Stack.emplace_back(op, parent, childIdx, subplanIU);
    return true;
}

void TOpIterator::Advance() {
    while (!Stack.empty()) {
        auto& frame = Stack.back();

        if (Order == ETraversalOrder::PreOrder && !frame.Emitted) {
            frame.Emitted = true;
            Current = TIteratorItem(frame.Current, frame.Parent, frame.ChildIndex, frame.SubplanIU);
            AtEnd = false;
            return;
        }

        if (RecurseIntoSubplans && !PlanProps->Subplans.Empty()) {
            if (!frame.SubplanIUs) {
                const auto calls = frame.Current->GetSubplanIUs(PlanProps->Subplans);
                frame.SubplanIUs.emplace(calls.begin(), calls.end());
            }
            bool pushedSubplan = false;
            while (frame.NextSubplanIU < frame.SubplanIUs->size()) {
                const auto iu = (*frame.SubplanIUs)[frame.NextSubplanIU++];
                const auto* subplan = PlanProps->Subplans.Find(iu);
                if (!subplan) {
                    continue;
                }
                if (PushFrame(subplan->Plan.Get(), nullptr, size_t(0), iu)) {
                    pushedSubplan = true;
                    break;
                }
            }
            if (pushedSubplan) {
                continue;
            }
        }

        const auto& children = frame.Current->GetChildren();
        if (frame.NextChildIdx < children.size()) {
            const auto childIdx = frame.NextChildIdx++;
            PushFrame(children[childIdx], frame.Current, childIdx, frame.SubplanIU);
            continue;
        }

        if (Order == ETraversalOrder::PostOrder) {
            Current = TIteratorItem(frame.Current, frame.Parent, frame.ChildIndex, frame.SubplanIU);
            Stack.pop_back();
            AtEnd = false;
            return;
        }

        Stack.pop_back();
    }

    Current = TIteratorItem();
    AtEnd = true;
}

TString ToStringPhase(EOpPhase phase) {
    switch (phase) {
#define X(name) case EOpPhase::name: return #name;
        PHASE_ENUM(X)
#undef X
    }
}

} // namespace NKqp
} // namespace NKikimr
