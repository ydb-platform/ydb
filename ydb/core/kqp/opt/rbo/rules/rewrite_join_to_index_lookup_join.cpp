#include <ydb/core/kqp/opt/rbo/rules/kqp_rules_include.h>

namespace NKikimr {
namespace NKqp {

namespace {

using namespace NYql;
using namespace NYql::NNodes;

bool IsValidIndex(const TIndexDescription& index) {
    return index.Type != TIndexDescription::EType::GlobalAsync
        && index.Type != TIndexDescription::EType::GlobalJson
        && index.Type != TIndexDescription::EType::GlobalJsonCompact
        && index.Type != TIndexDescription::EType::LocalMinMax
        && index.Type != TIndexDescription::EType::LocalBloomFilter
        && index.Type != TIndexDescription::EType::LocalBloomNgramFilter
        && index.State == TIndexDescription::EIndexState::Ready;
}

bool IsCoveringIndex(const TVector<TString>& readColumns, const TVector<TString>& keyColumns, const TVector<TString>& dataColumns) {
    THashSet<TString> indexColumnSet(keyColumns.begin(), keyColumns.end());
    indexColumnSet.insert(dataColumns.begin(), dataColumns.end());
    for (const auto& column : readColumns) {
        if (!indexColumnSet.contains(column)) {
            return false;
        }
    }
    return true;
}

TIntrusivePtr<TKikimrTableMetadata> TryToFindBestIndexForRightSide(const TKikimrTableDescription& mainTableDesc, const TVector<TString>& readColumns,
                                                                   const THashSet<TString>& rightJoinKeys) {
    const auto& meta = *mainTableDesc.Metadata;
    std::optional<TString> bestIndexName;
    ui32 bestPrefix = 0;

    for (const auto& index : meta.Indexes) {
        if (!IsValidIndex(index) || !IsCoveringIndex(readColumns, index.KeyColumns, index.DataColumns)) {
            continue;
        }

        ui32 currentPrefix = 0;
        for (const auto& keyCol : index.KeyColumns) {
            if (!rightJoinKeys.contains(keyCol)) {
                break;
            }
            ++currentPrefix;
        }

        // Better prefix wins and ties broken alphabetically by index name.
        if (currentPrefix > bestPrefix || (currentPrefix == bestPrefix && currentPrefix > 0 && index.Name < *bestIndexName)) {
            bestPrefix = currentPrefix;
            bestIndexName = index.Name;
        }
    }

    if (bestIndexName.has_value()) {
        return meta.GetIndexMetadata(*bestIndexName).first;
    }

    return nullptr;
}

std::optional<TExpression> BuildFetchedRowFilter(const TOpRead& read, TOpFilter* filter, bool& supported) {
    TVector<TExpression> conjuncts;
    if (read.RangeInfo.has_value()) {
        if (!read.OriginalPredicate.has_value()) {
            supported = false;
            return std::nullopt;
        }
        const auto original = read.OriginalPredicate->SplitConjunct();
        conjuncts.insert(conjuncts.end(), original.begin(), original.end());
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
};

struct TKeyMatch {
    // One entry per storage column, including all the equalities on it.
    TVector<TLookupKey> PrefixKeys;
    TVector<TLookupKey> LookupKeys;
    TVector<TLookupKey> ResidualKeys;
};

std::optional<TKeyMatch> MatchKeyPrefix(const TOpJoin& join, const TOpRead& read, const TVector<TString>& keyColumnNames,
                                        size_t pointPrefixLen, const TInfoUnitRegistry& registry) {
    Y_ENSURE(pointPrefixLen < keyColumnNames.size());

    TKeyMatch match;
    THashMap<TString, TLookupKey> keyByColumn;
    for (const auto& [leftIU, rightIU, equalNulls] : join.JoinKeys.Items()) {
        Y_ENSURE(read.GetColumns().Contains(rightIU), "Cannot find a join key in input columns.");
        const auto column = registry.Get(rightIU).GetColumnName();
        auto [it, inserted] = keyByColumn.emplace(column, TLookupKey{leftIU, rightIU, column});
        if (!inserted) {
            it->second.EqualLeftKeys.push_back(leftIU);
        }
    }

    for (size_t i = 0; i < keyColumnNames.size(); ++i) {
        const auto it = keyByColumn.find(keyColumnNames[i]);
        if (it == keyByColumn.end()) {
            if (i >= pointPrefixLen) {
                break;
            }
            continue;
        }
        auto& keys = i < pointPrefixLen ? match.PrefixKeys : match.LookupKeys;
        keys.push_back(std::move(it->second));
        keyByColumn.erase(it);
    }

    for (auto& [column, key] : keyByColumn) {
        match.ResidualKeys.push_back(std::move(key));
    }

    if (match.LookupKeys.empty()) {
        return std::nullopt;
    }

    return match;
}

bool KeyTypesMatch(const IOperator& leftInput, const IOperator& rightInput, const TVector<TLookupKey>& keys, TExprContext& ctx) {
    for (const auto& key : keys) {
        const auto* leftType = StripOptional(leftInput.GetIUType(key.LeftIU, ctx));
        const auto* rightType = StripOptional(rightInput.GetIUType(key.RightIU, ctx));
        // TODO: Add support key with different types.
        if (!leftType || !rightType || leftType != rightType) {
            return false;
        }
        for (const auto other : key.EqualLeftKeys) {
            if (StripOptional(leftInput.GetIUType(other, ctx)) != rightType) {
                return false;
            }
        }
    }
    return true;
}

bool KeyTypesMatch(const IOperator& leftInput, const IOperator& rightInput, const TKeyMatch& keys, TExprContext& ctx) {
    return KeyTypesMatch(leftInput, rightInput, keys.LookupKeys, ctx) && KeyTypesMatch(leftInput, rightInput, keys.PrefixKeys, ctx)
        && KeyTypesMatch(leftInput, rightInput, keys.ResidualKeys, ctx);
}

// A null lookup component skips the probe but preserves the left row for Left and LeftOnly.
TIntrusivePtr<IOperator> PrepareLookupKeys(TIntrusivePtr<IOperator> leftInput, TKeyMatch& keys, TPositionHandle pos,
                                           TExprContext& ctx, TPlanProps& props) {
    const auto column = [&](TInfoUnitId iu) { return MakeColumnAccess(iu, pos, &ctx, &props); };
    TVector<TExpression> equalities;
    const auto addEqualities = [&](const TLookupKey& key) {
        for (const auto other : key.EqualLeftKeys) {
            equalities.push_back(MakeBinaryPredicate("==", column(key.LeftIU), column(other)));
        }
    };

    // A residual still needs one comparison with the fetched row. If its left values disagree,
    // suppress the lookup by making the first probe component null.
    for (const auto& key : keys.ResidualKeys) {
        addEqualities(key);
    }

    TMapIUs expressions;
    for (auto& key : keys.LookupKeys) {
        addEqualities(key);
        if (equalities.empty()) {
            continue;
        }
        const auto matches = MakeBinaryPredicate("Coalesce", MakeConjunction(equalities), MakeConstant("Bool", "false", pos, &ctx));
        // If also handles optional keys when physical-stage peephole lowering is disabled.
        auto guarded = ctx.NewCallable(pos, "If", {
            matches.GetExpressionBody(), column(key.LeftIU).GetExpressionBody(), ctx.NewCallable(pos, "Null", {})});
        const auto id = props.InfoUnitRegistry.AddGenerated("conditional_lookup_key");
        expressions.Add(id, TExpression(guarded, &ctx, &props));
        key.LeftIU = id;
        equalities.clear();
    }
    if (expressions.Keys().Empty()) {
        return leftInput;
    }
    return MakeIntrusive<TOpMap>(std::move(leftInput), pos, std::move(expressions));
}

bool IsUsablePointPrefix(const TOpRead::TRangeInfo& ranges, const TVector<TString>& keyColumnNames, const TString& joinKind,
                         size_t pointsLimit) {
    if (!ranges.Points || !ranges.PointsItemType || ranges.PointColumns.empty()) {
        return false;
    }

    if (ranges.PointColumns.size() >= keyColumnNames.size()) {
        return false;
    }

    for (size_t i = 0; i < ranges.PointColumns.size(); ++i) {
        if (ranges.PointColumns[i] != keyColumnNames[i]) {
            return false;
        }
    }

    // For left, left only, left semi joins we cannot support more than 1 point lookup.
    if (joinKind != "Inner") {
        pointsLimit = std::min<size_t>(pointsLimit, 1);
    }

    return ranges.ExpectedMaxPoints.Defined() && *ranges.ExpectedMaxPoints <= pointsLimit;
}

} // anonymous namespace

bool TRewriteJoinToIndexLookupJoinRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Join;
}

TIntrusivePtr<IOperator> TRewriteJoinToIndexLookupJoinRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx,
                                                                               TPlanProps& props) {
    if (!ctx.KqpCtx.Config->GetEnableKqpDataQueryStreamIdxLookupJoin()) {
        return input;
    }
    if (!ctx.KqpCtx.IsDataQuery() && !ctx.KqpCtx.IsGenericQuery()) {
        return input;
    }

    auto join = CastOperator<TOpJoin>(input);

    if (join->Props.JoinAlgo.has_value() && *join->Props.JoinAlgo != EJoinAlgoType::LookupJoin){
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

    // We want to find Read or Read -> Filter for the right side.
    auto rightInput = join->GetRightInput().Get();
    TOpFilter* rightFilter = nullptr;
    if (rightInput->Kind == EOperator::Filter) {
        rightFilter = CastOperator<TOpFilter>(rightInput);
        rightInput = rightFilter->GetInput().Get();
    }

    if (rightInput->Kind != EOperator::Source) {
        return input;
    }

    auto read = CastOperator<TOpRead>(rightInput);
    TIntrusivePtr<TOpRead> rewrittenRead;
    if (ctx.KqpCtx.Config->IsAutoIndexSelectionForIndexLookupJoinEnabled()) {
        // We cannot change the right side, if predicate was pushed.
        if (!read->RangeInfo.has_value()) {
            const auto table = TKqpTable(read->GetTable());
            const auto& mainTableDesc = ctx.KqpCtx.Tables->ExistingTable(ctx.KqpCtx.Cluster, table.Path().Value());
            THashSet<TString> rightJoinKeys;
            for (const auto rightKey : join->JoinKeys.Right()) {
                rightJoinKeys.insert(props.InfoUnitRegistry.Get(rightKey).GetColumnName());
            }
            TVector<TString> readColumns;
            for (const auto column : read->GetColumns()) {
                readColumns.push_back(props.InfoUnitRegistry.Get(column).GetColumnName());
            }

            if (auto index = TryToFindBestIndexForRightSide(mainTableDesc, readColumns, rightJoinKeys)) {
                // clang-format off
                auto indexTableCallable = Build<TKqpTable>(ctx.ExprCtx, read->Pos)
                    .Path().Build(index->Name)
                    .PathId().Build(index->PathId.ToString())
                    .SysView().Build(index->SysView)
                    .Version().Build(index->SchemaVersion)
                .Done().Ptr();
                // clang-format on

                auto rightOriginalType = read->Type;
                // Update read with choosen index.
                rewrittenRead = MakeIntrusive<TOpRead>(read->Alias, read->GetColumns(), read->GetTableStorageType(), indexTableCallable, nullptr, read->Limit,
                                              std::nullopt, std::nullopt, ESortDir::None, read->Props, read->Pos);
                read = rewrittenRead.get();
                read->Type = rightOriginalType;
            }
        }
    }

    // Only supports row storage tables.
    if (read->GetTableStorageType() != NYql::EStorageType::RowStorage) {
        return input;
    }

    bool filterSupported = true;
    const auto fetchedRowFilter = BuildFetchedRowFilter(*read, rightFilter, filterSupported);
    if (!filterSupported) {
        return input;
    }

    const auto table = TKqpTable(read->GetTable());
    if (table.PathId().Value().empty()) {
        return input;
    }

    const auto& tableMeta = ctx.KqpCtx.Tables->ExistingTable(ctx.KqpCtx.Cluster, table.Path().Value()).Metadata;
    Y_ENSURE(tableMeta);
    if (!table.SysView().Value().empty() || tableMeta->Kind == EKikimrTableKind::SysView) {
        // Can't lookup in system views: a read of one is not a datashard read even though it is
        // described as a row storage read.
        return input;
    }

    if (tableMeta->KeyColumnNames.empty()) {
        return input;
    }

    size_t pointPrefixLen = 0;
    if (read->RangeInfo && IsUsablePointPrefix(*read->RangeInfo, tableMeta->KeyColumnNames, joinKind, ctx.KqpCtx.Config->GetIdxLookupJoinPointsLimit())) {
        pointPrefixLen = read->RangeInfo->PointColumns.size();
    }

    auto keys = MatchKeyPrefix(*join, *read, tableMeta->KeyColumnNames, pointPrefixLen, props.InfoUnitRegistry);
    if (!keys && pointPrefixLen != 0) {
        pointPrefixLen = 0;
        keys = MatchKeyPrefix(*join, *read, tableMeta->KeyColumnNames, 0, props.InfoUnitRegistry);
    }

    if (!keys) {
        return input;
    }

    // Different types for keys are not supported.
    if (!KeyTypesMatch(*join->GetLeftInput(), *read, *keys, ctx.ExprCtx)) {
        // This check is missing in CBO, so we need to change join implementation in this case
        join->Props.JoinAlgo = EJoinAlgoType::MapJoin;
        return input;
    }

    auto leftInput = PrepareLookupKeys(join->GetLeftInput(), *keys, join->Pos, ctx.ExprCtx, props);
    TOpTableLookup::TLookupKeys lookupKeys;
    for (const auto& key : keys->LookupKeys) {
        lookupKeys.Append(key.LeftIU, key.Column);
    }

    std::optional<TOpTableLookup::TLookupKeyPrefix> prefix;
    if (pointPrefixLen != 0) {
        const auto& ranges = *read->RangeInfo;
        TOpTableLookup::TLookupKeyPrefix keyPrefix;
        keyPrefix.Points = ranges.Points;
        keyPrefix.PointsItemType = ranges.PointsItemType;
        keyPrefix.Columns = ranges.PointColumns;
        for (const auto& key : keys->PrefixKeys) {
            keyPrefix.Equalities.Append(key.LeftIU, key.Column);
            for (const auto other : key.EqualLeftKeys) {
                keyPrefix.Equalities.Append(other, key.Column);
            }
        }
        prefix = std::move(keyPrefix);
    }

    TPairedIUs residualJoinKeys;
    for (const auto& key : keys->ResidualKeys) {
        residualJoinKeys.Add(key.LeftIU, key.RightIU);
    }

    YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Rewriting a " << joinKind << " join into an index lookup join of "
                                 << table.Path().StringValue();

    auto lookup = MakeIntrusive<TOpTableLookup>(std::move(leftInput), join->Pos, read->GetTable(), read->GetColumns(),
                                                std::move(lookupKeys), joinKind, fetchedRowFilter, prefix, std::move(residualJoinKeys));
    return MakeIntrusive<TOpIndexLookupJoin>(std::move(lookup), join->Pos, joinKind, join->JoinKeys);
}

} // namespace NKqp
} // namespace NKikimr
