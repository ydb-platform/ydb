#include <ydb/core/kqp/opt/rbo/rules/kqp_rules_include.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_lookup_join.h>
#include <ydb/core/kqp/opt/rbo/copy_logical_subtree.h>

namespace NKikimr {
namespace NKqp {

namespace {

using namespace NYql;
using namespace NYql::NNodes;

std::optional<TExpression> BuildFetchedRowFilter(const TOpRead& read, TOpFilter* filter, bool& supported) {
    TVector<TExpression> conjuncts;
    // Ranges absorb conjuncts of the read predicate, so the fetched rows need the original one. A read with only
    // point prefixes may carry it too (a lookup source read holds its whole predicate there).
    if (read.OriginalPredicate.has_value()) {
        const auto original = read.OriginalPredicate->SplitConjunct();
        conjuncts.insert(conjuncts.end(), original.begin(), original.end());
    } else if (read.HasRanges()) {
        supported = false;
        return std::nullopt;
    }

    if (filter) {
        const auto filters = filter->GetFilterExpression().SplitConjunct();
        conjuncts.insert(conjuncts.end(), filters.begin(), filters.end());
    }

    if (conjuncts.empty()) {
        return std::nullopt;
    }

    // The filter is evaluated on a fetched row, so it can only refer to the fetched columns.
    const auto& readOutputs = read.GetColumns();
    for (const auto& conjunct : conjuncts) {
        if (!conjunct.GetInputIUs(/*includeSubplanVars=*/true, /*includeCorrelatedDeps=*/true).IsSubsetOf(readOutputs)) {
            supported = false;
            return std::nullopt;
        }
        // The filter runs once per fetched row of every probe, so a row matched by several left rows is filtered
        // several times. A volatile filter has to stay on the scan, which filters each row once.
        if (!IsRepeatable(conjunct.Node)) {
            supported = false;
            return std::nullopt;
        }
    }

    return MakeConjunction(conjuncts);
}

const TTypeAnnotationNode* StripOptional(const TTypeAnnotationNode* type) {
    return type && type->GetKind() == ETypeAnnotationKind::Optional ? type->Cast<TOptionalExprType>()->GetItemType() : type;
}

struct TLookupKey {
    TInfoUnitId LeftIU;
    TInfoUnitId RightIU;
    TString Column;
    TVector<TInfoUnitId> EqualLeftKeys = {};

    void RebindLeft(const TSubstitutions& bindings) {
        LeftIU = bindings.At(LeftIU);
        for (auto& other : EqualLeftKeys) {
            other = bindings.At(other);
        }
    }
};

struct TKeyMatch {
    // Represents a constant prefix keys.
    TVector<TLookupKey> PrefixKeys;
    // Represents a lookup keys.
    TVector<TLookupKey> LookupKeys;
    // Represents a join keys which are not present in the right side index.
    TVector<TLookupKey> ResidualKeys;
};

std::optional<TKeyMatch> MatchKeyPrefix(const TJoinIUs& joinKeys, const TOpRead& read, const TVector<TString>& keyColumnNames,
                                        size_t pointPrefixLen, const TInfoUnitRegistry& registry, bool repeatedColumns) {
    Y_ENSURE(pointPrefixLen < keyColumnNames.size());

    THashMap<TString, TLookupKey> keyByColumn;
    TVector<TLookupKey> repeated;
    for (const auto& [leftIU, rightIU, equalNulls] : joinKeys.Items()) {
        Y_ENSURE(read.GetColumns().Contains(rightIU), "Cannot find a join key in input columns.");
        const auto column = registry.Get(rightIU).GetColumnName();
        if (!keyByColumn.emplace(column, TLookupKey{leftIU, rightIU, column}).second) {
            if (!repeatedColumns) {
                return std::nullopt;
            }
            repeated.push_back(TLookupKey{leftIU, rightIU, column});
        }
    }

    TKeyMatch match;
    THashSet<TString> takenKeys;
    const auto end = keyByColumn.end();
    for (size_t i = 0; i < keyColumnNames.size(); ++i) {
        const auto it = keyByColumn.find(keyColumnNames[i]);
        if (i < pointPrefixLen) {
            if (it != end) {
                const auto key = it->second;
                match.PrefixKeys.push_back(key);
                takenKeys.insert(key.Column);
            }
            continue;
        }

        if (it == end) {
            break;
        }

        const auto key = it->second;
        match.LookupKeys.push_back(key);
        takenKeys.insert(key.Column);
    }

    for (const auto& [column, key] : keyByColumn) {
        if (!takenKeys.contains(column)) {
            match.ResidualKeys.push_back(key);
        }
    }
    // Every equality on a fixed prefix can be checked against the point before probing.
    for (auto& key : repeated) {
        if (std::ranges::find(match.PrefixKeys, key.Column, &TLookupKey::Column) != match.PrefixKeys.end()) {
            match.PrefixKeys.push_back(std::move(key));
        } else {
            match.ResidualKeys.push_back(std::move(key));
        }
    }

    if (match.LookupKeys.empty()) {
        return std::nullopt;
    }

    return match;
}

// Prefix and residual keys are compared to the right side by CmpEqual, which compares these types as they are; lookup
// keys are cast to the key column type. Without casts the types have to be equal.
bool KeyTypesMatch(const IOperator& leftInput, const IOperator& rightInput, const TVector<TLookupKey>& keys, bool allowCast,
                   TExprContext& ctx) {
    for (const auto& key : keys) {
        const auto* leftType = StripOptional(leftInput.GetIUType(key.LeftIU, ctx));
        const auto* rightType = StripOptional(rightInput.GetIUType(key.RightIU, ctx));
        if (!leftType || !rightType || (allowCast ? !IsLookupKeyTypeCastable(leftType, rightType) : leftType != rightType)) {
            return false;
        }
    }
    return true;
}

// A null lookup component skips the probe but preserves the left row for Left and LeftOnly.
TExpression GuardRepeatedKey(const TLookupKey& key, const TExpression& value, bool optional, TPositionHandle pos,
                             TExprContext& ctx, TPlanProps& props) {
    TVector<TExpression> equalities;
    for (const auto other : key.EqualLeftKeys) {
        equalities.push_back(MakeBinaryPredicate("==", value, MakeColumnAccess(other, pos, &ctx, &props)));
    }
    const auto matches = MakeBinaryPredicate("Coalesce", MakeConjunction(equalities), MakeConstant("Bool", "false", pos, &ctx));
    return MakeBinaryPredicate(optional ? "FlatOptionalIf" : "OptionalIf", matches, value);
}

TIntrusivePtr<IOperator> PrepareLookupKeys(TIntrusivePtr<IOperator> leftInput, const IOperator& rightInput, TVector<TLookupKey>& keys,
                                           TPositionHandle pos, TExprContext& ctx, TPlanProps& props) {
    // A new lookup output has fresh column IDs but no type annotation yet.
    const auto replicateOutput = IsMaterializedReplicateOutput(*leftInput) ? CastOperator<TOpReplicate>(leftInput) : nullptr;
    const bool rebind = replicateOutput && !replicateOutput->IsPrimary();
    const auto& source = rebind ? replicateOutput->GetInput() : leftInput;
    TMapIUs expressions;
    for (auto& key : keys) {
        const auto* leftType = source->GetIUType(key.LeftIU, ctx);
        if (rebind) {
            key.RebindLeft(replicateOutput->GetRebindings());
        }
        const auto* rightType = StripOptional(rightInput.GetIUType(key.RightIU, ctx));
        const bool needsCast = StripOptional(leftType) != rightType;
        if (!needsCast && key.EqualLeftKeys.empty()) {
            continue;
        }

        auto value = MakeColumnAccess(key.LeftIU, pos, &ctx, &props);
        if (!key.EqualLeftKeys.empty()) {
            value = GuardRepeatedKey(key, value, leftType->GetKind() == ETypeAnnotationKind::Optional, pos, ctx, props);
        }
        if (needsCast) {
            // An out-of-range value must miss the lookup instead of wrapping to another key.
            const auto cast = ctx.NewCallable(pos, "SafeCast", {value.GetExpressionBody(), ExpandType(pos, *rightType, ctx)});
            value = TExpression(cast, &ctx, &props);
        }
        const auto id = props.InfoUnitRegistry.AddGenerated(needsCast ? "lookup_key_cast" : "conditional_lookup_key");
        expressions.Add(id, std::move(value));
        key.LeftIU = id;
    }
    if (expressions.Keys().Empty()) {
        return leftInput;
    }
    return MakeIntrusive<TOpMap>(std::move(leftInput), pos, std::move(expressions));
}

bool SelectLookupKeys(const IOperator& leftInput, const IOperator& rightInput, TKeyMatch& keys, bool allowCast, TExprContext& ctx) {
    const auto typesMatch = [&](const TLookupKey& key, bool allowMixed) {
        const auto* leftType = StripOptional(leftInput.GetIUType(key.LeftIU, ctx));
        const auto* rightType = StripOptional(rightInput.GetIUType(key.RightIU, ctx));
        return leftType && rightType && (allowMixed ? IsLookupKeyTypeCastable(leftType, rightType) : leftType == rightType);
    };

    // Prefer a probe that needs no cast. CmpEqual can check the other equality on the fetched row
    // even at levels where we cannot cast the probe.
    for (auto& residual : keys.ResidualKeys) {
        auto probe = std::ranges::find(keys.LookupKeys, residual.Column, &TLookupKey::Column);
        const bool repeated = probe != keys.LookupKeys.end();
        if (repeated && !typesMatch(*probe, false) && typesMatch(residual, false)) {
            std::swap(*probe, residual);
        }
        if (!typesMatch(residual, repeated || allowCast)) {
            return false;
        }
    }

    const auto valid = [&](const TLookupKey& key) { return typesMatch(key, allowCast); };
    const auto validProbe = [&](const TLookupKey& key) {
        if (valid(key)) {
            return true;
        }
        // A repeated integer probe can use SafeCast below level 4. Overflow gives a null probe.
        const auto* target = StripOptional(rightInput.GetIUType(key.RightIU, ctx));
        const bool repeated = std::ranges::find(keys.ResidualKeys, key.Column, &TLookupKey::Column) != keys.ResidualKeys.end();
        return repeated && target && target->GetKind() == ETypeAnnotationKind::Data
            && IsDataTypeIntegral(target->Cast<TDataExprType>()->GetSlot())
            && typesMatch(key, /*allowMixed=*/true);
    };
    return std::ranges::all_of(keys.LookupKeys, validProbe) && std::ranges::all_of(keys.PrefixKeys, valid);
}

// Multiple equalities on the same lookup column can be checked on the left row alone.
// Keep other join predicates on the fetched row, including comparisons that require coercion.
TJoinIUs ExtractRepeatedKeys(TKeyMatch& keys, const IOperator& left, const IOperator& right, TExprContext& ctx) {
    TJoinIUs residual;
    for (const auto& key : keys.ResidualKeys) {
        auto it = std::ranges::find(keys.LookupKeys, key.RightIU, &TLookupKey::RightIU);
        const auto* type = StripOptional(right.GetIUType(key.RightIU, ctx));
        if (it != keys.LookupKeys.end() && type->GetKind() == ETypeAnnotationKind::Data
            && StripOptional(left.GetIUType(it->LeftIU, ctx)) == StripOptional(left.GetIUType(key.LeftIU, ctx))) {
            it->EqualLeftKeys.push_back(key.LeftIU);
        } else {
            residual.Add(key.LeftIU, key.RightIU);
        }
    }
    return residual;
}

// Only move comparisons of plain key columns with constants. Evaluating a computed expression
// on a probe that would never find a row could introduce a new error.
bool IsSimpleKeyPredicate(const TExprNode& node, const TExprNode& row) {
    if (node.IsCallable({"And", "Or"})) {
        return std::ranges::all_of(node.Children(), [&](const auto& term) { return IsSimpleKeyPredicate(*term, row); });
    }
    if (!node.IsCallable({"==", "!=", "<", ">", "<=", ">="})) {
        return false;
    }
    const auto member = [&row](const TExprNode& arg) { return arg.IsCallable("Member") && &arg.Head() == &row; };
    const auto constant = [](const TExprNode& arg) { return TCoDataCtor::Match(&arg) || TCoParameter::Match(&arg); };
    return (member(node.Head()) && constant(node.Tail())) || (member(node.Tail()) && constant(node.Head()));
}

// Point prefixes can only enforce part of a disjunction over several key columns. Test the
// complete predicate before probing when every column has an equal, same-typed left key.
std::optional<TExpression> GetProbeFilter(const TExpression& filter, const TOpJoin& join, const TOpRead& read, TExprContext& ctx) {
    TSubstitutions keys;
    for (const auto& [left, right, equalNulls] : join.JoinKeys.Items()) {
        if (!keys.Find(right) && join.GetLeftInput()->GetIUType(left, ctx) == read.GetIUType(right, ctx)) {
            keys.Add(right, left);
        }
    }
    TVector<TExpression> predicates;
    for (const auto& term : filter.SplitConjunct()) {
        auto body = term.GetExpressionBody();
        // Range extraction wraps nullable predicates in Coalesce(predicate, false).
        if (body->IsCallable("Coalesce") && body->ChildrenSize() == 2 && body->Tail().IsCallable("Bool")) {
            body = body->HeadPtr();
        }
        if (body->IsCallable("Or") && term.GetRawInputIUs().IsSubsetOf(keys.Keys())
            && IsSimpleKeyPredicate(*body, term.GetLambda()->Head().Head())) {
            predicates.push_back(term.ApplyRenames(keys));
        }
    }
    if (predicates.empty()) {
        return std::nullopt;
    }
    return MakeConjunction(predicates);
}

std::optional<TLookupJoinTarget> FindLookupTarget(const TOpRead& read, const TUnorderedIUs& keys, EJoinKind joinKind,
                                                   TRBOContext& ctx, const TPlanProps& props) {
    const auto joinKeyColumns = GetLookupJoinKeyColumns(read, keys, props.InfoUnitRegistry);
    if (!joinKeyColumns) {
        return std::nullopt;
    }

    TVector<TString> readColumns;
    for (const auto column : read.GetColumns()) {
        readColumns.push_back(props.InfoUnitRegistry.Get(column).GetColumnName());
    }

    // The same column statistics the CBO costed the targets with, so a cost-based choice gives the target the CBO costed
    const TLookupPointsContext pointsCtx{ctx.ExprCtx, ctx.TypeCtx};
    return ChooseLookupJoinTarget(read, readColumns, *joinKeyColumns, joinKind, ctx.KqpCtx, &ctx.TypeCtx, &pointsCtx);
}

// The chooser has already built the points and checked their count for this join kind.
std::optional<TOpTableLookup::TLookupKeyPrefix> GetLookupPrefix(const TLookupJoinTarget& target, TRBOContext& ctx) {
    if (!target.PointPrefix) {
        return std::nullopt;
    }
    const auto points = target.PointPrefix->GetPoints(ctx.ExprCtx, ctx.TypeCtx);
    Y_ENSURE(points);
    return TOpTableLookup::TLookupKeyPrefix{
        .Points = points->List,
        .PointsItemType = points->ItemType,
        .Columns = target.PointPrefix->Columns,
        .ExpectedMaxPoints = points->ExpectedMaxPoints,
        .Selectivity = target.PointPrefix->Selectivity,
    };
}

bool HasReadModifiers(const TOpRead& read, bool allowPointPrefix = false) {
    if (read.Limit || read.RequireSortedRead || read.SortDir != ESortDir::None || !read.ForceIndex.empty()) {
        return true;
    }
    if (allowPointPrefix && read.RangeInfo && read.OriginalPredicate) {
        return false;
    }
    return read.RangeInfo || read.OriginalPredicate;
}

// A separate key transaction needs an independent read. A computed range could depend on that same transaction.
bool CanMaterializeLookupKeys(TIntrusivePtr<IOperator> input, const TPlanProps& props) {
    if (props.WithEffects) {
        return false;
    }
    if (input->Kind == EOperator::Filter && input->Parents.size() == 1) {
        input = CastOperator<TOpFilter>(input)->GetInput();
    }
    if (input->Kind != EOperator::Source || input->Parents.size() > 1) {
        return false;
    }

    const auto& read = CastOperator<TOpRead>(*input);
    return read.GetTableStorageType() == NYql::EStorageType::RowStorage && !read.GetRanges() && read.ForceIndex.empty();
}

bool CanMaterializeLookupStep(const IOperator& op) {
    if (op.Kind == EOperator::Map) {
        return std::ranges::all_of(op.GetExpressions(), [](const auto& expr) { return IsRepeatable(expr.get().Node); });
    }
    return op.Kind == EOperator::Filter || op.Kind == EOperator::Sort || op.Kind == EOperator::Limit;
}

bool CanMaterializeLookupRows(TIntrusivePtr<IOperator> input, const TPlanProps& props) {
    const auto* type = input->GetTypeAnn();
    if (props.WithEffects || !type || !type->IsPersistable()) {
        return false;
    }

    while (input->Parents.size() == 1 && CanMaterializeLookupStep(*input)) {
        input = input->GetChild(0);
    }
    if (input->Kind != EOperator::Source || input->Parents.size() > 1) {
        return false;
    }
    const auto& read = CastOperator<TOpRead>(*input);
    return read.GetTableStorageType() == NYql::EStorageType::RowStorage && read.ForceIndex.empty();
}

std::optional<TKeyMatch> MatchReverseSemiJoinKeys(const TOpJoin& join, const TOpRead& read, const TVector<TString>& keyColumns,
                                                  size_t prefixLen, const TInfoUnitRegistry& registry, TExprContext& ctx) {
    auto reversedKeys = join.JoinKeys;
    reversedKeys.SwapSides();
    auto keys = MatchKeyPrefix(reversedKeys, read, keyColumns, prefixLen, registry, /*repeatedColumns=*/false);
    if (!keys || prefixLen + keys->LookupKeys.size() != keyColumns.size() || !keys->PrefixKeys.empty() || !keys->ResidualKeys.empty()) {
        return std::nullopt;
    }
    if (!KeyTypesMatch(*join.GetRightInput(), read, keys->LookupKeys, /*allowCast=*/true, ctx)) {
        return std::nullopt;
    }
    return keys;
}

// A cast can make a forward lookup possible at the cost of scanning the entire left table.
// Keep the reverse lookup for mixed-type IN keys unless the left read is already restricted.
bool PreferReverseSemiJoin(const TOpJoin& join, TExprContext& ctx) {
    const auto& left = join.GetLeftInput();
    if (left->Kind != EOperator::Source || HasReadModifiers(CastOperator<TOpRead>(*left))) {
        return false;
    }

    for (const auto& [leftIU, rightIU, equalNulls] : join.JoinKeys.Items()) {
        if (StripOptional(left->GetIUType(leftIU, ctx)) != StripOptional(join.GetRightInput()->GetIUType(rightIU, ctx))) {
            return true;
        }
    }
    return false;
}

std::pair<TIntrusivePtr<TOpAggregate>, TOpTableLookup::TLookupKeys> MakeDistinctLookupKeys(
    TIntrusivePtr<IOperator> keyRows, const TVector<TLookupKey>& keys, TPositionHandle pos,
    TExprContext& ctx, TPlanProps& props, EOpPhase phase = EOpPhase::Undefined) {
    TOpTableLookup::TLookupKeys lookupKeys;
    TOrderedIUs<> groupBy;
    TVector<TExpression> nonNull;
    for (const auto& key : keys) {
        lookupKeys.Append(key.LeftIU, key.Column);
        if (groupBy.AppendMissing(key.LeftIU)) {
            const auto column = MakeColumnAccess(key.LeftIU, pos, &ctx, &props);
            nonNull.push_back(MakeUnaryCallable("Exists", column));
        }
    }

    // SQL equality rejects null keys, including failed casts. A plain lookup could match them.
    auto filtered = MakeIntrusive<TOpFilter>(std::move(keyRows), pos, MakeConjunction(nonNull));
    auto distinct = MakeIntrusive<TOpAggregate>(std::move(filtered), TAggregationIUs{}, std::move(groupBy), phase,
                                                /*distinctAll=*/false, pos);
    return {std::move(distinct), std::move(lookupKeys)};
}

// Each distinct right key selects at most one left row by full primary key, preserving LeftSemi semantics.
TIntrusivePtr<IOperator> TryReverseSemiJoinLookup(const TOpJoin& join, bool materializeKeys, TRBOContext& ctx, TPlanProps& props) {
    const auto& left = join.GetLeftInput();
    if (left->Kind != EOperator::Source || left->Parents.size() > 1) {
        return nullptr;
    }
    const auto& read = CastOperator<TOpRead>(*left);
    if (HasReadModifiers(read, /*allowPointPrefix=*/!materializeKeys)) {
        return nullptr;
    }

    if (materializeKeys && !CanMaterializeLookupKeys(join.GetRightInput(), props)) {
        return nullptr;
    }

    const auto target = FindLookupTarget(read, join.JoinKeys.Left(), EJoinKind::LeftSemi, ctx, props);
    if (!target || target->Metadata->Name != TKqpTable(read.GetTable()).Path().Value()) {
        return nullptr;
    }

    // Distinct IN keys must complete the primary key after at most one fixed prefix.
    // Recheck the read predicate on fetched rows, including any parts not used by the prefix.
    auto prefix = GetLookupPrefix(*target, ctx);
    if (read.RangeInfo && !prefix) {
        return nullptr;
    }
    bool supported = true;
    const auto filter = BuildFetchedRowFilter(read, nullptr, supported);
    if (!supported) {
        return nullptr;
    }

    auto keys = MatchReverseSemiJoinKeys(join, read, target->Metadata->KeyColumnNames, prefix ? prefix->Columns.size() : 0,
                                         props.InfoUnitRegistry, ctx.ExprCtx);
    if (!keys) {
        return nullptr;
    }

    auto keyRows = PrepareLookupKeys(join.GetRightInput(), read, keys->LookupKeys, join.Pos, ctx.ExprCtx, props);
    auto [distinct, lookupKeys] = MakeDistinctLookupKeys(std::move(keyRows), keys->LookupKeys, join.Pos, ctx.ExprCtx, props);
    if (prefix) {
        // The key stream has one row per distinct value, so an inner lookup preserves IN semantics.
        auto lookup = MakeIntrusive<TOpTableLookup>(std::move(distinct), join.Pos, read.GetTable(), read.GetColumns(),
                                                    std::move(lookupKeys), "Inner", filter, prefix);
        TJoinIUs reversedKeys;
        for (const auto& key : keys->LookupKeys) {
            reversedKeys.Add(key.LeftIU, key.RightIU);
        }
        return MakeIntrusive<TOpIndexLookupJoin>(std::move(lookup), join.Pos, "Inner", std::move(reversedKeys));
    }

    auto lookup = MakeIntrusive<TOpTableLookup>(std::move(distinct), join.Pos, read.GetTable(), read.GetColumns(), std::move(lookupKeys));
    if (materializeKeys) {
        lookup->Strategy = ELookupStrategy::LookupRowsWithMaterializedKeys;
    }

    YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Rewriting a left semi join into a lookup of "
                                 << target->Metadata->Name << " by distinct right keys";
    return lookup;
}

std::optional<TKeyMatch> MatchMaterializedLookupKeys(const TOpJoin& join, const TOpRead& read,
                                                    const TVector<TString>& keyColumns, const TInfoUnitRegistry& registry,
                                                    TExprContext& ctx) {
    auto keys = MatchKeyPrefix(join.JoinKeys, read, keyColumns, /*pointPrefixLen=*/0, registry, /*repeatedColumns=*/true);
    if (!keys || !KeyTypesMatch(*join.GetLeftInput(), read, keys->LookupKeys, /*allowCast=*/true, ctx)) {
        return std::nullopt;
    }
    return keys;
}

// With streaming joins disabled, collect the left rows once. Only the lookup branch drops nulls and
// duplicates. The ordinary join still sees every left row and checks all equalities, including residual keys.
TIntrusivePtr<IOperator> TryMaterializedLookupJoin(const TOpJoin& join, const TString& joinKind, TRBOContext& ctx, TPlanProps& props) {
    if ((joinKind != "Inner" && joinKind != "Left") || !CanMaterializeLookupRows(join.GetLeftInput(), props)) {
        return nullptr;
    }

    const auto right = MatchLookupJoinRightSide(join.GetRightInput());
    // Keep an existing range or index access. Fetching the entire join prefix and filtering
    // afterwards could read more rows than the original bounded scan.
    if (!right || right->Read->RangeInfo || right->Read->Limit || right->Read->RequireSortedRead) {
        return nullptr;
    }
    const auto& read = *right->Read;
    const auto target = FindLookupTarget(read, join.JoinKeys.Right(), ConvertToJoinKind(joinKind), ctx, props);
    if (!target || target->MainTable) {
        return nullptr;
    }
    auto keys = MatchMaterializedLookupKeys(join, read, target->Metadata->KeyColumnNames, props.InfoUnitRegistry, ctx.ExprCtx);
    if (!keys) {
        return nullptr;
    }
    bool supported = true;
    const auto filter = BuildFetchedRowFilter(read, right->Filter.Get(), supported);
    if (!supported) {
        return nullptr;
    }

    ExtractRepeatedKeys(*keys, *join.GetLeftInput(), read, ctx.ExprCtx);
    // Only the probe needs casts and guarded keys. Keeping them out of the bound rows avoids
    // serializing a second copy of wide keys against the transaction result size limit.
    auto rows = TReplicate::Create(join.GetLeftInput(), join.Pos, props.InfoUnitRegistry);
    rows->Mode = TReplicate::EMode::MaterializeInput;
    auto joinRows = rows->AddOutput();
    auto keyRows = PrepareLookupKeys(rows->AddOutput(), read, keys->LookupKeys, join.Pos, ctx.ExprCtx, props);

    const auto table = BuildTableCallable(*target->Metadata, read.Pos, ctx.ExprCtx);
    auto [distinct, lookupKeys] = MakeDistinctLookupKeys(std::move(keyRows), keys->LookupKeys, join.Pos, ctx.ExprCtx, props, EOpPhase::Final);
    TIntrusivePtr<IOperator> fetched = MakeIntrusive<TOpTableLookup>(std::move(distinct), join.Pos, table, read.GetColumns(), std::move(lookupKeys));
    if (filter) {
        fetched = MakeIntrusive<TOpFilter>(std::move(fetched), join.Pos, *filter);
    }
    auto result = join.WithInputs(std::move(joinRows), std::move(fetched), join.JoinKeys);
    // Both sides meet in the single lookup task. No partitioning casts or shuffle are needed.
    result->Props.JoinAlgo = EJoinAlgoType::MapJoin;
    return result;
}

TIntrusivePtr<IOperator> TryForwardLookupJoin(const TIntrusivePtr<TOpJoin>& join, const TString& joinKind,
                                             TRBOContext& ctx, TPlanProps& props, bool& useMapJoin) {
    // Read, Filter -> Read, or a read already redirected to a non-covering index.
    const auto rightSide = MatchLookupJoinRightSide(join->GetRightInput());
    if (!rightSide) {
        return nullptr;
    }

    auto* read = rightSide->Read.Get();
    auto* rightFilter = rightSide->Filter.Get();
    TIntrusivePtr<TOpRead> rewrittenRead;

    // Only supports row storage tables.
    if (read->GetTableStorageType() != NYql::EStorageType::RowStorage) {
        return nullptr;
    }

    // Built from the original read, so a predicate pushed into it is re-applied to the fetched rows
    // even when the lookup probes a different table.
    bool filterSupported = true;
    const auto fetchedRowFilter = BuildFetchedRowFilter(*read, rightFilter, filterSupported);
    if (!filterSupported) {
        return nullptr;
    }

    const auto target = FindLookupTarget(*read, join->JoinKeys.Right(), ConvertToJoinKind(joinKind), ctx, props);
    if (!target) {
        return nullptr;
    }

    const auto& tableMeta = target->Metadata;
    if (TKqpTable(read->GetTable()).Path().Value() != tableMeta->Name) {
        auto rightOriginalType = read->Type;
        rewrittenRead = MakeIntrusive<TOpRead>(read->Alias, read->GetColumns(), read->GetTableStorageType(),
                                               BuildTableCallable(*tableMeta, read->Pos, ctx.ExprCtx), nullptr, read->Limit,
                                               std::nullopt, std::nullopt, ESortDir::None, read->Props, read->Pos);
        read = rewrittenRead.get();
        read->Type = rightOriginalType;
    }

    const auto table = TKqpTable(read->GetTable());

    auto prefix = GetLookupPrefix(*target, ctx);
    const size_t pointPrefixLen = prefix ? prefix->Columns.size() : 0;

    auto keys = MatchKeyPrefix(join->JoinKeys, *read, tableMeta->KeyColumnNames, pointPrefixLen, props.InfoUnitRegistry, /*repeatedColumns=*/true);
    if (!keys && pointPrefixLen != 0) {
        prefix.reset();
        keys = MatchKeyPrefix(join->JoinKeys, *read, tableMeta->KeyColumnNames, 0, props.InfoUnitRegistry, /*repeatedColumns=*/true);
    }

    if (!keys) {
        return nullptr;
    }

    // Shuffle can send equal values of different types to different partitions.
    // Use a map join when the lookup cannot cast the keys safely.
    const bool allowCast = !join->Props.JoinAlgo || IsCostBasedLookupJoinSelectionEnabled(ctx.KqpCtx);
    if (!SelectLookupKeys(*join->GetLeftInput(), *read, *keys, allowCast, ctx.ExprCtx)) {
        useMapJoin = true;
        return nullptr;
    }

    auto residualJoinKeys = ExtractRepeatedKeys(*keys, *join->GetLeftInput(), *read, ctx.ExprCtx);
    auto leftInput = PrepareLookupKeys(join->GetLeftInput(), *read, keys->LookupKeys, join->Pos, ctx.ExprCtx, props);
    if (joinKind == "Inner" && fetchedRowFilter) {
        if (auto predicate = GetProbeFilter(*fetchedRowFilter, *join, *read, ctx.ExprCtx)) {
            leftInput = MakeIntrusive<TOpFilter>(std::move(leftInput), join->Pos, *predicate);
        }
    }

    TOpTableLookup::TLookupKeys lookupKeys;
    for (const auto& key : keys->LookupKeys) {
        lookupKeys.Append(key.LeftIU, key.Column);
    }

    if (prefix) {
        for (const auto& key : keys->PrefixKeys) {
            prefix->Equalities.Append(key.LeftIU, key.Column);
        }
    }

    YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Rewriting a " << joinKind << " join into an index lookup join of "
                                 << table.Path().StringValue();

    if (target->MainTable) {
        // The index is not covering: the index lookup finds primary keys of the matching rows, and the main table
        // lookup fetches the rows by them and applies the whole read predicate to them.
        Y_ENSURE(joinKind == "Inner" || joinKind == "Left");
        const auto& mainKeyColumns = target->MainTable->KeyColumnNames;
        const auto& mainColumns = target->MainTable->Columns;

        const bool mainKeyNotNull = std::all_of(mainKeyColumns.begin(), mainKeyColumns.end(), [&](const TString& column) {
            const auto it = mainColumns.find(column);
            return it != mainColumns.end() && it->second.NotNull;
        });

        // The index lookup produces the main table primary key; each column gets a fresh definition whose
        // storage name is the primary key column, because that is what the lookup returns.
        TUnorderedIUs indexOutputs;
        TOpTableLookup::TLookupKeys mainLookupKeys;
        for (const auto& column : mainKeyColumns) {
            const auto id = props.InfoUnitRegistry.Add(TInfoUnit(read->Alias, column));
            indexOutputs.Add(id);
            mainLookupKeys.Append(id, column);
        }

        auto indexLookup = MakeIntrusive<TOpTableLookup>(leftInput, join->Pos, read->GetTable(), std::move(indexOutputs),
                                                         std::move(lookupKeys), joinKind, std::nullopt, prefix);

        const auto mainTableCallable = BuildTableCallable(*target->MainTable, read->Pos, ctx.ExprCtx);
        if (mainKeyNotNull || joinKind == "Left") {
            // A left join must preserve index misses until the final join. The optional key
            // distinguishes a miss from a matching index row with nullable PK columns.
            auto mainLookup = MakeIntrusive<TOpTableLookup>(std::move(indexLookup), join->Pos, mainTableCallable,
                                                            read->GetColumns(), std::move(mainLookupKeys), joinKind,
                                                            fetchedRowFilter, std::nullopt, std::move(residualJoinKeys));
            mainLookup->KeysFromInputLookup = true;
            mainLookup->AllowNullKeys = !mainKeyNotNull;
            return MakeIntrusive<TOpIndexLookupJoin>(std::move(mainLookup), join->Pos, joinKind, join->JoinKeys);
        }

        // The inner join can drop index misses before looking up nullable primary keys.
        auto indexLookupJoin = MakeIntrusive<TOpIndexLookupJoin>(std::move(indexLookup), join->Pos, joinKind, TJoinIUs{});

        auto mainLookup = MakeIntrusive<TOpTableLookup>(std::move(indexLookupJoin), join->Pos, mainTableCallable,
                                                        read->GetColumns(), std::move(mainLookupKeys), joinKind,
                                                        fetchedRowFilter, std::nullopt, std::move(residualJoinKeys));
        mainLookup->AllowNullKeys = true;
        return MakeIntrusive<TOpIndexLookupJoin>(std::move(mainLookup), join->Pos, joinKind, join->JoinKeys);
    }

    auto lookup = MakeIntrusive<TOpTableLookup>(leftInput, join->Pos, read->GetTable(), read->GetColumns(),
                                                std::move(lookupKeys), joinKind, fetchedRowFilter, prefix, std::move(residualJoinKeys));
    return MakeIntrusive<TOpIndexLookupJoin>(std::move(lookup), join->Pos, joinKind, join->JoinKeys);
}

// An uncorrelated scalar subquery checks its cardinality before producing a key.
// Keep that check on the input side of the lookup, including for empty and multi-row results.
TIntrusivePtr<IOperator> TryScalarLookupJoin(const TOpJoin& join, TRBOContext& ctx, TPlanProps& props, bool& useMapJoin) {
    const auto& scalar = join.GetRightInput();
    const auto& table = join.GetLeftInput();
    if (scalar->Kind == EOperator::Replicate
        || scalar->Props.Metadata->LogicalCard != ELogicalCardinality::One
        || table->Kind != EOperator::Source || HasReadModifiers(CastOperator<TOpRead>(*table))) {
        return nullptr;
    }

    auto keys = join.JoinKeys;
    keys.SwapSides();
    auto reversed = join.WithInputs(scalar, table, std::move(keys));
    return TryForwardLookupJoin(reversed, "Inner", ctx, props, useMapJoin);
}

} // anonymous namespace

bool TRewriteJoinToIndexLookupJoinRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Join;
}

TIntrusivePtr<IOperator> TRewriteJoinToIndexLookupJoinRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx,
                                                                               TPlanProps& props) {
    if (!ctx.KqpCtx.IsDataQuery() && !ctx.KqpCtx.IsGenericQuery()) {
        return input;
    }

    auto join = CastOperator<TOpJoin>(input);

    if (join->Props.JoinAlgo.has_value() && *join->Props.JoinAlgo != EJoinAlgoType::LookupJoin) {
        return input;
    }

    const auto joinKind = GetValidJoinKind(join->JoinKind);
    if (joinKind != "Inner" && joinKind != "Left" && joinKind != "LeftSemi" && joinKind != "LeftOnly") {
        return input;
    }

    if (HasEqualNullsKey(join->JoinKeys)) {
        return input;
    }

    // Not supported for join with join filters.
    if (join->JoinKeys.Items().empty() || !join->JoinFilters.empty()) {
        return input;
    }

    // We transform left side into special form: tuple(left row, key to lookup).
    if (join->GetLeftInput()->Kind == EOperator::Replicate) {
        return input;
    }

    // Try both eligible lookup directions before falling back to a map join.
    const bool canReverse = joinKind == "LeftSemi" && !join->Props.JoinAlgo;
    const bool streamLookup = ctx.KqpCtx.Config->GetEnableKqpDataQueryStreamIdxLookupJoin();
    const bool reverseFirst = canReverse && streamLookup && PreferReverseSemiJoin(*join, ctx.ExprCtx);
    TIntrusivePtr<IOperator> lookup;
    if (reverseFirst) {
        lookup = TryReverseSemiJoinLookup(*join, /*materializeKeys=*/false, ctx, props);
    }
    bool useMapJoin = false;
    if (!lookup && streamLookup) {
        lookup = TryForwardLookupJoin(join, joinKind, ctx, props, useMapJoin);
        if (!lookup && !useMapJoin && joinKind == "Inner" && !join->Props.JoinAlgo) {
            lookup = TryScalarLookupJoin(*join, ctx, props, useMapJoin);
        }
    } else if (!streamLookup) {
        lookup = TryMaterializedLookupJoin(*join, joinKind, ctx, props);
    }
    if (!lookup && canReverse && !reverseFirst) {
        lookup = TryReverseSemiJoinLookup(*join, /*materializeKeys=*/!streamLookup, ctx, props);
    }
    if (lookup) {
        return lookup;
    }
    if (useMapJoin) {
        auto fallback = join->WithInputs(join->GetLeftInput(), join->GetRightInput(), join->JoinKeys);
        fallback->Props = join->Props;
        fallback->Props.JoinAlgo = EJoinAlgoType::MapJoin;
        return fallback;
    }
    return input;
}

} // namespace NKqp
} // namespace NKikimr
