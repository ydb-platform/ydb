#include "kqp_rbo_lookup_join.h"
#include "kqp_rbo_utils.h"

#include <yql/essentials/core/yql_expr_type_annotation.h>

namespace NKikimr::NKqp {

using namespace NYql;
using namespace NYql::NNodes;

std::optional<TExpression> BuildFetchedRowFilter(const TOpRead& read, TOpFilter* filter, TUdfDeterminism& udfs, bool& supported) {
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
        if (!IsRepeatable(conjunct.Node, udfs)) {
            supported = false;
            return std::nullopt;
        }
    }

    return MakeConjunction(conjuncts);
}

namespace {

// Only a synchronous secondary index has one row in its implementation table per row of the main table. The posting
// table of a full-text index, for example, has a row per token, so a lookup into it would duplicate or lose rows.
bool IsValidIndex(const TIndexDescription& index) {
    return (index.Type == TIndexDescription::EType::GlobalSync || index.Type == TIndexDescription::EType::GlobalSyncUnique)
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

TIntrusivePtr<TKikimrTableMetadata> TryToFindBestIndexForRightSide(const TKikimrTableDescription& mainTableDesc,
                                                                   const TVector<TString>& readColumns,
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

bool IsLookupTable(const TKikimrTableMetadata& meta) {
    // Can't lookup in system views: a read of one is not a datashard read even though it is
    // described as a row storage read.
    return meta.SysView.empty() && meta.Kind != EKikimrTableKind::SysView && !meta.KeyColumnNames.empty();
}

bool IsUsablePointPrefix(const TOpRead::TPointPrefix& prefix, const TVector<TString>& keyColumnNames, bool innerJoin,
                         size_t pointsLimit) {
    if (!prefix.HasPoints() || prefix.Columns.empty()) {
        return false;
    }

    if (prefix.Columns.size() >= keyColumnNames.size()) {
        return false;
    }

    for (size_t i = 0; i < prefix.Columns.size(); ++i) {
        if (prefix.Columns[i] != keyColumnNames[i]) {
            return false;
        }
    }

    // For left, left only, left semi joins we cannot support more than 1 point lookup.
    if (!innerJoin) {
        pointsLimit = std::min<size_t>(pointsLimit, 1);
    }

    return prefix.ExpectedMaxPoints.Defined() && *prefix.ExpectedMaxPoints <= pointsLimit;
}

bool IsCoveringTable(const TKikimrTableMetadata& meta, const TVector<TString>& columns) {
    return std::all_of(columns.begin(), columns.end(), [&](const TString& column) { return meta.Columns.contains(column); });
}

// Returns how many leading key columns a lookup fixes: the point prefix and the join keys after it.
size_t GetLookupKeyPrefixLen(const TVector<TString>& keyColumnNames, size_t pointPrefixLen, const THashSet<TString>& joinKeyColumns) {
    size_t len = pointPrefixLen;
    while (len < keyColumnNames.size() && joinKeyColumns.contains(keyColumnNames[len])) {
        ++len;
    }
    return len;
}

std::optional<double> GetDistinctCount(const NYql::TTypeAnnotationContext* typeCtx, const TString& table, const TString& column) {
    if (!typeCtx) {
        return std::nullopt;
    }

    const auto tableIt = typeCtx->ColumnStatisticsByTableName.find(table);
    if (tableIt == typeCtx->ColumnStatisticsByTableName.end() || !tableIt->second) {
        return std::nullopt;
    }

    const auto it = tableIt->second->Data.find(column);
    if (it == tableIt->second->Data.end()) {
        return std::nullopt;
    }

    const auto& stats = it->second;
    if (stats.HyperLogLog && *stats.HyperLogLog > 0) {
        return stats.HyperLogLog;
    }

    if (stats.NumUniqueVals && *stats.NumUniqueVals > 0) {
        return stats.NumUniqueVals;
    }

    return std::nullopt;
}

std::pair<double, double> GetRowsAndBytes(const TKikimrTableMetadata& meta, const TKikimrTableMetadata& mainTableMeta) {
    if (meta.RecordsCount > 0) {
        return {static_cast<double>(meta.RecordsCount), static_cast<double>(meta.DataSize)};
    }
    const double columnShare = mainTableMeta.Columns.empty() ? 1.0
        : std::min(1.0, static_cast<double>(meta.Columns.size()) / static_cast<double>(mainTableMeta.Columns.size()));
    return {static_cast<double>(mainTableMeta.RecordsCount), static_cast<double>(mainTableMeta.DataSize) * columnShare};
}

// Rows under a point prefix of prefixRows rows with one value of the key columns after it, which are spread over the
// prefix as over the table
std::optional<double> EstimateRowsPerJoinKey(const TKikimrTableMetadata& meta, size_t pointPrefixLen, size_t lookupPrefixLen,
                                             double prefixRows, const TString& statsTable, const NYql::TTypeAnnotationContext* typeCtx) {
    double distinct = 1;
    for (size_t i = pointPrefixLen; i < lookupPrefixLen; ++i) {
        const auto ndv = GetDistinctCount(typeCtx, statsTable, meta.KeyColumnNames[i]);
        if (!ndv) {
            return std::nullopt;
        }
        distinct *= *ndv;
    }

    prefixRows = std::max(prefixRows, 0.0);
    return prefixRows / std::max(1.0, std::min(distinct, prefixRows));
}

} // anonymous namespace

double EstimateRowsPerKeyPrefix(const TKikimrTableMetadata& meta, size_t prefixLen, double rows, const TString& statsTable,
                                const NYql::TTypeAnnotationContext* typeCtx) {
    const size_t keyLen = meta.KeyColumnNames.size();
    if (rows <= 1 || keyLen == 0 || prefixLen >= keyLen) {
        return 1;
    }

    double distinct = 1;
    for (size_t i = 0; i < prefixLen; ++i) {
        const auto ndv = GetDistinctCount(typeCtx, statsTable, meta.KeyColumnNames[i]);
        if (!ndv) {
            return std::max(1.0, std::pow(rows, static_cast<double>(keyLen - prefixLen) / static_cast<double>(keyLen)));
        }
        distinct *= *ndv;
    }

    return std::max(1.0, rows / std::min(rows, distinct));
}

double EstimateLookupCostPerLeftRow(const TKikimrTableMetadata& target, const TKikimrTableMetadata& mainTableMeta, bool covering,
                                    size_t lookupPrefixLen, double lookupsPerLeftRow, const NYql::TTypeAnnotationContext* typeCtx,
                                    size_t pointPrefixLen, TMaybe<double> pointPrefixSelectivity) {
    const auto [rows, bytes] = GetRowsAndBytes(target, mainTableMeta);
    const double rowBytes = rows > 0 ? bytes / rows : 0;
    double fetched = lookupsPerLeftRow * EstimateRowsPerKeyPrefix(target, lookupPrefixLen, rows, mainTableMeta.Name, typeCtx);

    // The read's predicate estimates the rows under the point prefix, seeing the skew of its points and the correlation
    // of its columns, which the product of the distinct counts of the key columns does not. It only raises the estimate:
    // the join keys are spread over the prefix by their table-wide distinct counts, and a prefix holding few of their
    // values has more rows per key than that.
    if (pointPrefixSelectivity && pointPrefixLen < lookupPrefixLen && lookupPrefixLen < target.KeyColumnNames.size()) {
        if (const auto perJoinKey = EstimateRowsPerJoinKey(target, pointPrefixLen, lookupPrefixLen, rows * *pointPrefixSelectivity,
                                                           mainTableMeta.Name, typeCtx)) {
            fetched = std::max(fetched, *perJoinKey);
        }
    }

    double cost = 1000.0 * lookupsPerLeftRow + 1.0 * fetched * rowBytes;

    if (!covering) {
        // every row found in the index is looked up in the main table by its primary key
        const double mainRowBytes = mainTableMeta.RecordsCount > 0
            ? static_cast<double>(mainTableMeta.DataSize) / static_cast<double>(mainTableMeta.RecordsCount) : 0;

        cost += fetched * (1000.0 + 1.0 * mainRowBytes);
    }

    return cost;
}

double EstimateLookupJoinCost(const NOpt::TKqpProviderContext& joinCostModel, const TOptimizerStatistics& leftStats,
                              const TOptimizerStatistics& rightStats, double outputRows, double outputByteSize, double costPerLeftRow) {
    // The right side is probed, not read: its cost is replaced by the lookups of every left row
    return joinCostModel.ComputeJoinCost(leftStats, rightStats, outputRows, outputByteSize, EJoinAlgoType::LookupJoin) + leftStats.Cost
        + leftStats.Nrows * costPerLeftRow;
}

bool IsLookupKeyTypeCastable(const TTypeAnnotationNode* keyType, const TTypeAnnotationNode* columnType) {
    if (!keyType || !columnType) {
        return false;
    }
    // Types are interned in the expression context, so equal types are one node
    if (keyType == columnType) {
        return true;
    }
    if (keyType->GetKind() != ETypeAnnotationKind::Data || columnType->GetKind() != ETypeAnnotationKind::Data) {
        return false;
    }
    const auto keySlot = keyType->Cast<TDataExprType>()->GetSlot();
    const auto columnSlot = columnType->Cast<TDataExprType>()->GetSlot();
    return (IsDataTypeIntegral(keySlot) && IsDataTypeIntegral(columnSlot))
        || (keySlot == EDataSlot::Utf8 && columnSlot == EDataSlot::String);
}

std::optional<TLookupJoinRightSide> MatchLookupJoinRightSide(const TIntrusivePtr<IOperator>& input) {
    auto op = input;
    // A filter of the rows a lookup fetches from the main table, e.g. the part of the predicate the index named by
    // VIEW can not evaluate.
    TIntrusivePtr<TOpFilter> lookupFilter;
    if (op->Kind == EOperator::Filter && op->GetChildren().front()->Kind == EOperator::TableLookup) {
        if (op->Parents.size() > 1) {
            return std::nullopt;
        }
        lookupFilter = CastOperator<TOpFilter>(op);
        op = lookupFilter->GetInput();
    }

    TIntrusivePtr<TOpTableLookup> sourceLookup;
    if (op->Kind == EOperator::TableLookup) {
        sourceLookup = CastOperator<TOpTableLookup>(op);
        if (sourceLookup->IsJoin() || !sourceLookup->SourceRead || sourceLookup->Parents.size() > 1) {
            return std::nullopt;
        }
        op = sourceLookup->GetInput();
    }

    TIntrusivePtr<TOpFilter> filter;
    if (op->Kind == EOperator::Filter) {
        if (op->Parents.size() > 1) {
            return std::nullopt;
        }
        filter = CastOperator<TOpFilter>(op);
        op = filter->GetInput();
    }

    if (op->Kind != EOperator::Source || op->Parents.size() > 1) {
        return std::nullopt;
    }

    auto read = CastOperator<TOpRead>(op);
    if (!sourceLookup) {
        return TLookupJoinRightSide{read, filter};
    }

    // The lookup join replaces the whole subtree, so the index read and the filter above it are not needed:
    // the source read predicate contains the whole read predicate.
    const auto& source = *sourceLookup->SourceRead;
    TOpRead::TRangeInfo rangeInfo;
    rangeInfo.PointPrefixes = source.PointPrefixes;
    auto sourceRead = MakeIntrusive<TOpRead>(read->Alias, sourceLookup->GetColumns(), NYql::EStorageType::RowStorage,
                                             sourceLookup->Table, nullptr, nullptr, std::move(rangeInfo), source.Predicate,
                                             ESortDir::None, sourceLookup->Props, sourceLookup->Pos);
    sourceRead->Type = sourceLookup->Type;
    sourceRead->ForceIndex = source.ForceIndex;
    return TLookupJoinRightSide{sourceRead, lookupFilter};
}

std::optional<THashSet<TString>> GetLookupJoinKeyColumns(const TOpRead& read, const TUnorderedIUs& rightJoinKeys,
                                                         const TInfoUnitRegistry& registry) {
    const auto& readColumns = read.GetColumns();
    THashSet<TString> columns;
    for (const auto key : rightJoinKeys) {
        if (!readColumns.Contains(key)) {
            return std::nullopt;
        }
        columns.insert(registry.Get(key).GetColumnName());
    }
    return columns;
}

std::optional<TLookupJoinTarget> ChooseLookupJoinTarget(const TOpRead& read, const TVector<TString>& readColumns,
                                                        const THashSet<TString>& joinKeyColumns, EJoinKind joinKind,
                                                        const NOpt::TKqpOptimizeContext& kqpCtx,
                                                        const NYql::TTypeAnnotationContext* typeCtx,
                                                        const TLookupPointsContext* pointsCtx) {
    // Only supports row storage tables.
    if (read.GetTableStorageType() != NYql::EStorageType::RowStorage) {
        return std::nullopt;
    }

    const auto table = TKqpTable(read.GetTable());
    if (table.PathId().Value().empty()) {
        return std::nullopt;
    }

    const auto& tableDesc = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, table.Path().Value());
    Y_ENSURE(tableDesc.Metadata);

    // A read redirected to an index is not on the main table, but rows found in another index of the main table
    // are still fetched from the main table.
    const bool redirected = read.RangeInfo.has_value() && !read.RangeInfo->MainTable.empty()
        && read.RangeInfo->MainTable != table.Path().Value();
    const auto& mainTableDesc = redirected ? kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, read.RangeInfo->MainTable) : tableDesc;
    Y_ENSURE(mainTableDesc.Metadata);

    // As in the old optimizer, a lookup join probes only the index named by VIEW: the read is either redirected to it
    // already or still on the main table.
    auto readTable = tableDesc.Metadata;
    if (!read.ForceIndex.empty() && !redirected) {
        readTable = tableDesc.Metadata->GetIndexMetadata(read.ForceIndex).first;
        Y_ENSURE(readTable, "No metadata of the index " << read.ForceIndex);
    }

    // VIEW PRIMARY KEY keeps the lookup on the main table, as it keeps the read there
    const bool autoIndexSelection = read.ForceIndex.empty() && !read.ForcePrimary
        && kqpCtx.Config->IsAutoIndexSelectionForIndexLookupJoinEnabled();
    const bool allPointPrefixes = kqpCtx.Config->GetEnableLookupJoinPointPrefixes();
    const bool costBased = IsCostBasedLookupJoinSelectionEnabled(kqpCtx);

    // Without a pushed predicate the read can be redirected to a covering index whose key starts with join keys.
    // The cost-based choice considers those indexes among the other candidates.
    if (autoIndexSelection && !costBased && !read.RangeInfo.has_value()) {
        if (auto index = TryToFindBestIndexForRightSide(tableDesc, readColumns, joinKeyColumns); index && IsLookupTable(*index)) {
            return TLookupJoinTarget{index, nullptr, nullptr};
        }
    }

    const bool innerJoin = joinKind == EJoinKind::InnerJoin;
    const size_t pointsLimit = kqpCtx.Config->GetIdxLookupJoinPointsLimit();
    struct TCandidate {
        TLookupJoinTarget Target;
        // The longest looked up key prefix wins, and a covering table wins a tie, because it needs a single lookup.
        std::pair<size_t, bool> Score;
    };
    TVector<TCandidate> candidates;

    // Candidates are considered in the order of preference, so the first one wins a tie.
    auto consider = [&](const TIntrusivePtr<TKikimrTableMetadata>& meta, const TOpRead::TPointPrefix* prefix) {
        if (!IsLookupTable(*meta)) {
            return;
        }

        if (prefix && !IsUsablePointPrefix(*prefix, meta->KeyColumnNames, innerJoin, pointsLimit)) {
            return;
        }

        TIntrusivePtr<TKikimrTableMetadata> mainTable;
        if (!IsCoveringTable(*meta, readColumns)) {
            // Left joins carry the left row and its sequence through both lookups.
            const auto* index = FindIndexByImplTable(*mainTableDesc.Metadata, meta->Name);
            if ((!innerJoin && joinKind != EJoinKind::LeftJoin) || !IsLookupTable(*mainTableDesc.Metadata)
                || !index || !IsValidIndex(*index)) {
                return;
            }
            mainTable = mainTableDesc.Metadata;
        }

        const size_t pointPrefixLen = prefix ? prefix->Columns.size() : 0;
        const size_t len = GetLookupKeyPrefixLen(meta->KeyColumnNames, pointPrefixLen, joinKeyColumns);

        // At least one join key is needed to lookup by.
        if (len == pointPrefixLen) {
            return;
        }

        double cost = 0;
        if (costBased) {
            const double lookupsPerLeftRow = prefix && prefix->ExpectedMaxPoints ? static_cast<double>(*prefix->ExpectedMaxPoints) : 1.0;
            cost = EstimateLookupCostPerLeftRow(*meta, *mainTableDesc.Metadata, !mainTable, len, lookupsPerLeftRow, typeCtx, pointPrefixLen,
                                                prefix ? prefix->Selectivity : Nothing());
        }
        candidates.push_back(TCandidate{TLookupJoinTarget{meta, prefix, mainTable, cost}, {len, !mainTable}});
    };

    // The read table is preferred, so the read is not redirected without a reason.
    TVector<const TOpRead::TPointPrefix*> otherPrefixes;
    if (read.RangeInfo.has_value()) {
        for (const auto& prefix : read.RangeInfo->PointPrefixes) {
            if (prefix.Table == readTable->Name) {
                consider(readTable, &prefix);
            } else if (autoIndexSelection && allPointPrefixes) {
                otherPrefixes.push_back(&prefix);
            }
        }
    }
    consider(readTable, nullptr);

    // A read redirected to an index can be probed in the main table instead, which covers every column. It gets
    // no point prefix above unless the predicate pins its key.
    if (redirected && autoIndexSelection && (allPointPrefixes || costBased)) {
        consider(mainTableDesc.Metadata, nullptr);
    }

    // Ties are broken deterministically, independently of the order indexes are declared.
    std::sort(otherPrefixes.begin(), otherPrefixes.end(), [](const auto* lhs, const auto* rhs) { return lhs->Table < rhs->Table; });
    for (const auto* prefix : otherPrefixes) {
        const auto& otherTableDesc = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, prefix->Table);
        Y_ENSURE(otherTableDesc.Metadata);
        consider(otherTableDesc.Metadata, prefix);
    }

    // The tables the read predicate restricts need not be the ones the join keys fit
    // So the cost-based choice also considers every index of the main table without a point prefix.
    if (costBased && autoIndexSelection) {
        const auto& mainMeta = *mainTableDesc.Metadata;
        TVector<TString> indexNames;

        for (const auto& index : mainMeta.Indexes) {
            if (IsValidIndex(index)) {
                indexNames.push_back(index.Name);
            }
        }

        std::sort(indexNames.begin(), indexNames.end());
        for (const auto& name : indexNames) {
            if (const auto indexMeta = mainMeta.GetIndexMetadata(name).first; indexMeta && indexMeta->Name != table.Path().Value()) {
                consider(indexMeta, nullptr);
            }
        }
    }

    // The prefix of a target is chosen by its predicted points. The extractor may count more, e.g. one per branch of an Or
    // which the prediction merged, so the points are built for the winner only and checked as the rewrite uses them.
    const size_t joinPointsLimit = innerJoin ? pointsLimit : std::min<size_t>(pointsLimit, 1);
    auto pointsHold = [&](const TOpRead::TPointPrefix* prefix) {
        if (!prefix || !pointsCtx) {
            return true;
        }
        const auto points = prefix->GetPoints(pointsCtx->ExprCtx, pointsCtx->TypeCtx);
        return points && points->ExpectedMaxPoints && *points->ExpectedMaxPoints <= joinPointsLimit;
    };

    TVector<bool> rejected(candidates.size(), false);
    while (true) {
        std::optional<size_t> best;
        for (size_t i = 0; i < candidates.size(); ++i) {
            if (rejected[i]) {
                continue;
            }
            if (!best) {
                best = i;
                continue;
            }
            const auto& candidate = candidates[i];
            const auto& current = candidates[*best];
            // Costs closer than the relative epsilon are a tie, so estimation noise does not flip the choice
            const bool better = costBased ? candidate.Target.CostPerLeftRow < current.Target.CostPerLeftRow * (1 - 1e-9)
                                          : candidate.Score > current.Score;
            if (better) {
                best = i;
            }
        }

        if (!best) {
            return std::nullopt;
        }
        if (pointsHold(candidates[*best].Target.PointPrefix)) {
            return candidates[*best].Target;
        }
        rejected[*best] = true;
    }
}

TExprNode::TPtr BuildTableCallable(const TKikimrTableMetadata& meta, TPositionHandle pos, TExprContext& ctx) {
    // clang-format off
    return Build<TKqpTable>(ctx, pos)
        .Path().Build(meta.Name)
        .PathId().Build(meta.PathId.ToString())
        .SysView().Build(meta.SysView)
        .Version().Build(meta.SchemaVersion)
    .Done().Ptr();
    // clang-format on
}

} // namespace NKikimr::NKqp
