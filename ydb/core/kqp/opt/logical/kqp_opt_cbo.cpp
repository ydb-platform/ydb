#include "kqp_opt_cbo.h"
#include "kqp_opt_log_impl.h"

#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>

#include <yql/essentials/core/histogram/eq_height_histogram_reader.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/utils/log/log.h>

#include <algorithm>
#include <tuple>

namespace NKikimr::NKqp::NOpt {

using namespace NYql;
using namespace NYql::NCommon;
using namespace NYql::NDq;
using namespace NYql::NNodes;

namespace {

TMaybeNode<TKqlKeyInc> GetRightTableKeyPrefix(const TKqlKeyRange& range) {
    if (!range.From().Maybe<TKqlKeyInc>() || !range.To().Maybe<TKqlKeyInc>()) {
        return {};
    }
    auto rangeFrom = range.From().Cast<TKqlKeyInc>();
    auto rangeTo = range.To().Cast<TKqlKeyInc>();

    if (rangeFrom.ArgCount() != rangeTo.ArgCount()) {
        return {};
    }
    for (ui32 i = 0; i < rangeFrom.ArgCount(); ++i) {
        if (rangeFrom.Arg(i).Raw() != rangeTo.Arg(i).Raw()) {
            return {};
        }
    }

    return rangeFrom;
}

/**
 * KQP specific rule to check if a LookupJoin is applicable
*/
bool IsLookupJoinApplicableDetailed(const std::shared_ptr<TRelOptimizerNode>& node, const TVector<TJoinColumn>& joinColumns, const TKqpProviderContext& ctx) {
    auto rel = std::static_pointer_cast<TKqpRelOptimizerNode>(node);
    auto expr = TExprBase(rel->Node);

    if (ctx.KqpCtx.IsScanQuery() && !ctx.KqpCtx.Config->GetEnableKqpScanQueryStreamIdxLookupJoin()) {
        return false;
    }

    if (std::find_if(joinColumns.begin(), joinColumns.end(), [&] (const TJoinColumn& c) { return node->Stats.KeyColumns->Data[0] == c.AttributeName;}) != joinColumns.end()) {
        return true;
    }

    TString tablePath;
    bool baseTableMatch = true;
    auto readMatch = MatchRead<TKqlReadTable>(expr);
    TMaybeNode<TKqlKeyInc> maybeTablePrefix;
    size_t prefixSize;

    if (readMatch) {
        if (readMatch->FlatMap && !IsPassthroughFlatMap(readMatch->FlatMap.Cast(), nullptr)) {
            return false;
        } else {
            auto read = readMatch->Read.Cast<TKqlReadTable>();
            tablePath = read.Table().Path().StringValue();

            maybeTablePrefix = GetRightTableKeyPrefix(read.Range());

            if (!maybeTablePrefix) {
                baseTableMatch = false;
            } else {
                prefixSize = maybeTablePrefix.Cast().ArgCount();

                if (!prefixSize) {
                    baseTableMatch = true;
                }
            }
        }
    } else {
        readMatch = MatchRead<TKqlReadTableRangesBase>(expr);
        if (readMatch) {
            if (readMatch->FlatMap && !IsPassthroughFlatMap(readMatch->FlatMap.Cast(), nullptr)) {
                return false;
            } else {
                auto read = readMatch->Read.Cast<TKqlReadTableRangesBase>();
                tablePath = read.Table().Path().StringValue();

                if (TCoVoid::Match(read.Ranges().Raw())) {
                    baseTableMatch = false;
                } else {
                    auto prompt = TKqpReadTableExplainPrompt::Parse(read);

                    if (prompt.PointPrefixLen != prompt.UsedKeyColumns.size()) {
                        baseTableMatch = false;
                    } else {
                        if (prompt.ExpectedMaxRanges != TMaybe<ui64>(1)) {
                            baseTableMatch = false;
                        } else {
                            prefixSize = prompt.PointPrefixLen;
                        }
                    }
                }
            }
        }
    }
    if (!readMatch) {
        return false;
    }

    if(baseTableMatch) {
        if (prefixSize < node->Stats.KeyColumns->Data.size() && (std::find_if(joinColumns.begin(), joinColumns.end(), [&] (const TJoinColumn& c) {
                return node->Stats.KeyColumns->Data[prefixSize] == c.AttributeName;
            }) == joinColumns.end())) {
                baseTableMatch = false;
            }
        }

    if (baseTableMatch) {
        return true;
    }

    // Secondary-index lookup
    if (!ctx.KqpCtx.Config->IsAutoIndexSelectionForIndexLookupJoinEnabled()) {
        return false;
    }

    // Check indexes
    THashSet<TString> rightJoinKeys;
    for (const auto& col : joinColumns) {
        rightJoinKeys.insert(col.AttributeName);
    }

    const auto& tableData = ctx.KqpCtx.Tables->ExistingTable(ctx.KqpCtx.Cluster, tablePath);
    const auto& meta = *tableData.Metadata;
    for (const auto& index : meta.Indexes) {
        if (index.Type == TIndexDescription::EType::GlobalAsync
            || index.Type == TIndexDescription::EType::GlobalJson
            || index.Type == TIndexDescription::EType::GlobalJsonCompact)
        {
            continue;
        }

        if (index.State != TIndexDescription::EIndexState::Ready) {
            continue;
        }

        if(rightJoinKeys.contains(index.KeyColumns[0])) {
            return true;
        }
    }
    return false;
}

bool IsLookupJoinApplicable(std::shared_ptr<IBaseOptimizerNode> left,
    std::shared_ptr<IBaseOptimizerNode> right,
    const TVector<TJoinColumn>& leftJoinKeys,
    const TVector<TJoinColumn>& rightJoinKeys,
    TKqpProviderContext& ctx
) {
    Y_UNUSED(left, leftJoinKeys);

    if (!(right->Stats.StorageType == EStorageType::RowStorage)) {
        return false;
    }

    auto rightStats = right->Stats;

    if (!rightStats.KeyColumns) {
        return false;
    }

    if (rightStats.Type != EStatisticsType::BaseTable) {
        return false;
    }

    // for (auto rightCol : rightJoinKeys) {
    //     if (find(rightStats.KeyColumns->Data.begin(), rightStats.KeyColumns->Data.end(), rightCol.AttributeName) == rightStats.KeyColumns->Data.end()) {
    //         return false;
    //     }
    // }

    return IsLookupJoinApplicableDetailed(std::static_pointer_cast<TRelOptimizerNode>(right), rightJoinKeys, ctx);
}

} // anonymous namespace

void TKqpProviderContext::SetConstants(const TKikimrConfiguration::TPtr& config) {
    CONSTS_MAX_DEPTH = config->OptCBOConstsMaxDepth.Get().GetOrElse(CONSTS_MAX_DEPTH);

    CONSTS_CROSSJOIN_MULT = config->OptCBOConstsCrossJoinMult.Get().GetOrElse(CONSTS_CROSSJOIN_MULT);
    CONSTS_CROSSJOIN_POW = config->OptCBOConstsCrossJoinPow.Get().GetOrElse(CONSTS_CROSSJOIN_POW);

    CONSTS_SEL_MULT = config->OptCBOConstsSelMult.Get().GetOrElse(CONSTS_SEL_MULT);
    CONSTS_SEL_POW = config->OptCBOConstsSelPow.Get().GetOrElse(CONSTS_SEL_POW);

    CONSTS_SHUFFLE_LEFT_SIDE_MULT = config->OptCBOConstsShuffleLeftSideMult.Get().GetOrElse(CONSTS_SHUFFLE_LEFT_SIDE_MULT);
    CONSTS_SHUFFLE_LEFT_SIDE_POW = config->OptCBOConstsShuffleLeftSidePow.Get().GetOrElse(CONSTS_SHUFFLE_LEFT_SIDE_POW);
    CONSTS_SHUFFLE_RIGHT_SIDE_MULT = config->OptCBOConstsShuffleRightSideMult.Get().GetOrElse(CONSTS_SHUFFLE_RIGHT_SIDE_MULT);
    CONSTS_SHUFFLE_RIGHT_SIDE_POW = config->OptCBOConstsShuffleRightSidePow.Get().GetOrElse(CONSTS_SHUFFLE_RIGHT_SIDE_POW);

    CONSTS_RIGHT_SIDE_COST_MULT = config->OptCBOConstsRightSideCostMult.Get().GetOrElse(CONSTS_RIGHT_SIDE_COST_MULT);
    CONSTS_BYTESIZE_MULT = config->OptCBOConstsByteSizeMult.Get().GetOrElse(CONSTS_BYTESIZE_MULT);

    CONSTS_LEFT_SIDE_BYTESIZE_FACTOR = config->OptCBOConstsLeftSideByteSizeFactor.Get().GetOrElse(CONSTS_LEFT_SIDE_BYTESIZE_FACTOR);
    CONSTS_RIGHT_SIDE_BYTESIZE_FACTOR = config->OptCBOConstsRightSideByteSizeFactor.Get().GetOrElse(CONSTS_RIGHT_SIDE_BYTESIZE_FACTOR);
    CONSTS_OUTPUT_SIDE_BYTESIZE_FACTOR = config->OptCBOConstsOutputSideByteSizeFactor.Get().GetOrElse(CONSTS_OUTPUT_SIDE_BYTESIZE_FACTOR);

    CONSTS_MAPJOIN_LEFT_SIDE_MULT = config->OptCBOConstsMapJoinLeftSideMult.Get().GetOrElse(CONSTS_MAPJOIN_LEFT_SIDE_MULT);
    CONSTS_MAPJOIN_LEFT_SIDE_POW = config->OptCBOConstsMapJoinLeftSidePow.Get().GetOrElse(CONSTS_MAPJOIN_LEFT_SIDE_POW);
    CONSTS_MAPJOIN_RIGHT_SIDE_MULT = config->OptCBOConstsMapJoinRightSideMult.Get().GetOrElse(CONSTS_MAPJOIN_RIGHT_SIDE_MULT);
    CONSTS_MAPJOIN_RIGHT_SIDE_POW = config->OptCBOConstsMapJoinRightSidePow.Get().GetOrElse(CONSTS_MAPJOIN_RIGHT_SIDE_POW);
    CONSTS_MAPJOIN_OUTPUT_MULT = config->OptCBOConstsMapJoinOutputMult.Get().GetOrElse(CONSTS_MAPJOIN_OUTPUT_MULT);
    CONSTS_MAPJOIN_OUTPUT_POW = config->OptCBOConstsMapJoinOutputPow.Get().GetOrElse(CONSTS_MAPJOIN_OUTPUT_POW);

    CONSTS_GRACEJOIN_LEFT_SIDE_MULT = config->OptCBOConstsGraceJoinLeftSideMult.Get().GetOrElse(CONSTS_GRACEJOIN_LEFT_SIDE_MULT);
    CONSTS_GRACEJOIN_LEFT_SIDE_POW = config->OptCBOConstsGraceJoinLeftSidePow.Get().GetOrElse(CONSTS_GRACEJOIN_LEFT_SIDE_POW);
    CONSTS_GRACEJOIN_RIGHT_SIDE_MULT = config->OptCBOConstsGraceJoinRightSideMult.Get().GetOrElse(CONSTS_GRACEJOIN_RIGHT_SIDE_MULT);
    CONSTS_GRACEJOIN_RIGHT_SIDE_POW = config->OptCBOConstsGraceJoinRightSidePow.Get().GetOrElse(CONSTS_GRACEJOIN_RIGHT_SIDE_POW);
    CONSTS_GRACEJOIN_OUTPUT_MULT = config->OptCBOConstsGraceJoinOutputMult.Get().GetOrElse(CONSTS_GRACEJOIN_OUTPUT_MULT);
    CONSTS_GRACEJOIN_OUTPUT_POW = config->OptCBOConstsGraceJoinOutputPow.Get().GetOrElse(CONSTS_GRACEJOIN_OUTPUT_POW);
}

bool TKqpProviderContext::IsJoinApplicable(const std::shared_ptr<IBaseOptimizerNode>& left,
    const std::shared_ptr<IBaseOptimizerNode>& right,
    const TVector<TJoinColumn>& leftJoinKeys,
    const TVector<TJoinColumn>& rightJoinKeys,
    EJoinAlgoType joinAlgo,
    EJoinKind joinKind) {

    switch( joinAlgo ) {
        case EJoinAlgoType::LookupJoin: {
            if ((OptLevel != 3) && (left->Stats.Nrows > 5000)) {
                return false;
            }
            return IsLookupJoinApplicable(left, right, leftJoinKeys, rightJoinKeys, *this);
        }
        case EJoinAlgoType::LookupJoinReverse: {
            if (joinKind != EJoinKind::LeftSemi) {
                return false;
            }
            if ((OptLevel != 3) && (right->Stats.Nrows > 5000)) {
                return false;
            }
            return IsLookupJoinApplicable(right, left, rightJoinKeys, leftJoinKeys, *this);
        }
        case EJoinAlgoType::MapJoin:
            return joinKind != EJoinKind::OuterJoin && joinKind != EJoinKind::Exclusion && right->Stats.ByteSize < 1e6;
        case EJoinAlgoType::GraceJoin:
            return true;
        case EJoinAlgoType::ReverseBlockJoin:
            return BlockJoinEnabled && (joinKind == EJoinKind::LeftJoin | joinKind == EJoinKind::LeftOnly | joinKind == EJoinKind::LeftSemi);
        default:
            return false;
    }
}

double WeightedRowSize(const double rows, const double bytes, const double factor
) {
    double avgRowSize = rows ? (bytes / std::max(rows, 1.0)) : 0.0;
    double rowSize = 1.0 + avgRowSize * factor;
    return rowSize;
}

double TKqpProviderContext::ComputeJoinCost(
    const TOptimizerStatistics& leftStats,
    const TOptimizerStatistics& rightStats,
    const double outputRows,
    const double outputByteSize,
    EJoinAlgoType joinAlgo
) const {
    double leftSideByteSize = leftStats.Nrows * WeightedRowSize(leftStats.Nrows, leftStats.ByteSize, CONSTS_LEFT_SIDE_BYTESIZE_FACTOR);
    double rightSideByteSize = rightStats.Nrows * WeightedRowSize(rightStats.Nrows, rightStats.ByteSize, CONSTS_RIGHT_SIDE_BYTESIZE_FACTOR);
    double estimatedOutputByteSize = outputRows * WeightedRowSize(outputRows, outputByteSize, CONSTS_OUTPUT_SIDE_BYTESIZE_FACTOR);

    switch(joinAlgo) {
        case EJoinAlgoType::LookupJoin: {
            if (OptLevel == 3) {
                return -1;
            }
            return leftSideByteSize;
        }
        case EJoinAlgoType::LookupJoinReverse: {
            if (OptLevel == 3) {
                return -1;
            }
            return rightSideByteSize;
        }
        case EJoinAlgoType::MapJoin: {
            return 1.5 * (CONSTS_MAPJOIN_LEFT_SIDE_MULT * std::pow(leftSideByteSize, CONSTS_MAPJOIN_LEFT_SIDE_POW)
                + CONSTS_MAPJOIN_RIGHT_SIDE_MULT * std::pow(rightSideByteSize, CONSTS_MAPJOIN_RIGHT_SIDE_POW)
                + CONSTS_MAPJOIN_OUTPUT_MULT * std::pow(estimatedOutputByteSize, CONSTS_MAPJOIN_OUTPUT_POW));
        }
        case EJoinAlgoType::GraceJoin: {
            return 1.5 * (CONSTS_GRACEJOIN_LEFT_SIDE_MULT * std::pow(leftSideByteSize, CONSTS_GRACEJOIN_LEFT_SIDE_POW)
                + CONSTS_GRACEJOIN_RIGHT_SIDE_MULT * std::pow(rightSideByteSize, CONSTS_GRACEJOIN_RIGHT_SIDE_POW)
                + CONSTS_GRACEJOIN_OUTPUT_MULT * std::pow(estimatedOutputByteSize, CONSTS_GRACEJOIN_OUTPUT_POW));
        }
        case EJoinAlgoType::ReverseBlockJoin: {
            return 1.5 * (CONSTS_GRACEJOIN_LEFT_SIDE_MULT * std::pow(rightSideByteSize, CONSTS_GRACEJOIN_LEFT_SIDE_POW)
                + CONSTS_GRACEJOIN_RIGHT_SIDE_MULT * std::pow(leftSideByteSize, CONSTS_GRACEJOIN_RIGHT_SIDE_POW)
                + CONSTS_GRACEJOIN_OUTPUT_MULT * std::pow(estimatedOutputByteSize, CONSTS_GRACEJOIN_OUTPUT_POW));
        }
        default:
            return leftStats.ByteSize + 2.0 * rightStats.ByteSize + outputByteSize;
    }
}

double TKqpProviderContext::ComputeTotalJoinCost(
    const TOptimizerStatistics& leftStats,
    const TOptimizerStatistics& rightStats,
    double outputRows,
    double outputByteSize,
    EJoinAlgoType joinAlgo
) const {
    return ComputeJoinCost(leftStats, rightStats, outputRows, outputByteSize, joinAlgo)
        + leftStats.Cost + CONSTS_RIGHT_SIDE_COST_MULT * rightStats.Cost;
}

TOptimizerStatistics TKqpProviderContext::ComputeJoinStatsV1(
    const TOptimizerStatistics& leftStats,
    const TOptimizerStatistics& rightStats,
    const TVector<TJoinColumn>& leftJoinKeys,
    const TVector<TJoinColumn>& rightJoinKeys,
    EJoinAlgoType joinAlgo,
    EJoinKind joinKind,
    TCardinalityHints::TCardinalityHint* maybeHint,
    bool shuffleLeftSide,
    bool shuffleRightSide) const {
    auto stats = ComputeJoinStats(leftStats, rightStats, leftJoinKeys, rightJoinKeys, joinAlgo, joinKind, maybeHint);
    if (shuffleLeftSide) {
        double leftSideByteSize = leftStats.Nrows * WeightedRowSize(leftStats.Nrows, leftStats.ByteSize, CONSTS_LEFT_SIDE_BYTESIZE_FACTOR);
        stats.Cost += CONSTS_SHUFFLE_LEFT_SIDE_MULT * std::pow(leftSideByteSize, CONSTS_SHUFFLE_LEFT_SIDE_POW);
    }
    if (shuffleRightSide) {
        double rightSideByteSize = rightStats.Nrows * WeightedRowSize(rightStats.Nrows, rightStats.ByteSize, CONSTS_RIGHT_SIDE_BYTESIZE_FACTOR);
        stats.Cost += CONSTS_SHUFFLE_RIGHT_SIDE_MULT * std::pow(rightSideByteSize, CONSTS_SHUFFLE_RIGHT_SIDE_POW);
    }

    return stats;
}

TOptimizerStatistics TKqpProviderContext::ComputeJoinStatsV2(
    const TOptimizerStatistics& leftStats,
    const TOptimizerStatistics& rightStats,
    const TVector<TJoinColumn>& leftJoinKeys,
    const TVector<TJoinColumn>& rightJoinKeys,
    EJoinAlgoType joinAlgo,
    EJoinKind joinKind,
    TCardinalityHints::TCardinalityHint* maybeHint,
    bool shuffleLeftSide,
    bool shuffleRightSide,
    TCardinalityHints::TCardinalityHint* maybeBytesHint) const {
    auto stats = ComputeJoinStatsV1(leftStats, rightStats, leftJoinKeys, rightJoinKeys, joinAlgo, joinKind, maybeHint, shuffleLeftSide, shuffleRightSide);

    if (maybeBytesHint) {
        stats.ByteSize = maybeBytesHint->ApplyHint(stats.ByteSize);
    }

    return stats;
}

bool IsPKJoin(const TOptimizerStatistics& stats, const TVector<TJoinColumn>& joinKeys) {
    if (!stats.KeyColumns || stats.KeyColumns->Data.empty()) {
        return false;
    }

    // Keys name bare columns: a key bound to its relation needs the columns of that relation, not a namesake
    const auto& relation = stats.KeyColumns->Relation;
    for (const auto& name : stats.KeyColumns->Data) {
        if (std::find_if(joinKeys.begin(), joinKeys.end(), [&](const TJoinColumn& c) {
                return c.AttributeName == name && (relation.empty() || c.RelName == relation);
            }) == joinKeys.end()) {
            return false;
        }
    }
    return true;
}

// Join keys can name one column several times, e.g. C.id in A.id = C.id and B.id = C.id of a transitive closure
ui32 CountDistinctColumns(const TVector<TJoinColumn>& columns) {
    const auto less = [](const TJoinColumn* a, const TJoinColumn* b) {
        return std::tie(a->RelName, a->AttributeName) < std::tie(b->RelName, b->AttributeName);
    };
    const auto equal = [](const TJoinColumn* a, const TJoinColumn* b) {
        return a->RelName == b->RelName && a->AttributeName == b->AttributeName;
    };
    TVector<const TJoinColumn*> sorted;
    sorted.reserve(columns.size());
    for (const auto& column : columns) {
        sorted.push_back(&column);
    }
    std::sort(sorted.begin(), sorted.end(), less);
    return std::unique(sorted.begin(), sorted.end(), equal) - sorted.begin();
}

const TMultiColumnStatistics* FindJoinKeyTupleStats(const TOptimizerStatistics& stats, const TVector<TJoinColumn>& joinKeys) {
    if (!stats.ColumnStatistics || joinKeys.size() < 2) {
        return nullptr;
    }

    THashSet<TString> keyNames;
    for (const auto& key : joinKeys) {
        keyNames.insert(key.AttributeName);
    }
    if (keyNames.size() != joinKeys.size()) {
        return nullptr;
    }

    for (const auto& [_, multiColumnStats] : stats.ColumnStatistics->MultiData) {
        if (!multiColumnStats.EqHeightHistogram || multiColumnStats.Columns.size() != keyNames.size()) {
            continue;
        }
        if (AllOf(multiColumnStats.Columns, [&keyNames](const TString& column) { return keyNames.contains(column); })) {
            return &multiColumnStats;
        }
    }

    return nullptr;
}

TMaybe<ui64> GetOverlappingCardinality(const NKikimr::TEqHeightHistogram& pkHistogram, const NKikimr::TEqHeightHistogram& fkHistogram) {
    const auto fkBuckets = fkHistogram.GetNumBuckets();
    if (!fkBuckets || !pkHistogram.GetNumBuckets()) {
        return Nothing();
    }

    const auto domainStart = fkHistogram.GetBucket(0).UpperBound;
    const auto domainEnd = fkHistogram.GetBucket(fkBuckets - 1).UpperBound;
    return pkHistogram.EstimateRangeGreaterOrEqualLessOrEqual(domainStart, domainEnd);
}

TMaybe<double> ComputeTupleSelectivityCorrection(
    const TOptimizerStatistics& leftStats, const TOptimizerStatistics& rightStats,
    const TVector<TJoinColumn>& leftJoinKeys, const TVector<TJoinColumn>& rightJoinKeys) {

    if (leftJoinKeys.size() != rightJoinKeys.size() || leftStats.Nrows <= 0.0) {
        return Nothing();
    }

    const auto* leftTuple = FindJoinKeyTupleStats(leftStats, leftJoinKeys);
    const auto* rightTuple = FindJoinKeyTupleStats(rightStats, rightJoinKeys);

    if (!leftTuple || !rightTuple || leftTuple->Types != rightTuple->Types) {
        return Nothing();
    }

    THashMap<TString, TString> rightKeyByLeftKey;
    for (size_t i = 0; i < leftJoinKeys.size(); ++i) {
        rightKeyByLeftKey[leftJoinKeys[i].AttributeName] = rightJoinKeys[i].AttributeName;
    }

    for (size_t i = 0; i < leftTuple->Columns.size(); ++i) {
        const auto it = rightKeyByLeftKey.find(leftTuple->Columns[i]);
        if (it == rightKeyByLeftKey.end() || it->second != rightTuple->Columns[i]) {
            return Nothing();
        }
    }

    auto overlapCard = GetOverlappingCardinality(*leftTuple->EqHeightHistogram, *rightTuple->EqHeightHistogram);
    if (!overlapCard.Defined() || overlapCard.GetRef() == 0) {
        return Nothing();
    }

    auto selectivityCorrection = leftStats.Nrows / std::max(static_cast<double>(overlapCard.GetRef()), 1.0);
    return std::min(selectivityCorrection, 1.0);
}

TMaybe<double> ComputeSelectivityCorrection(
    const TOptimizerStatistics& leftStats,
    const TOptimizerStatistics& rightStats,
    const TVector<TJoinColumn>& leftJoinKeys,
    const TVector<TJoinColumn>& rightJoinKeys
) {
    if (leftStats.Type == EStatisticsType::BaseTable && leftStats.ColumnStatistics && rightStats.ColumnStatistics && !leftJoinKeys.empty() && !rightJoinKeys.empty()) {
        // Equi-height histogram-based correction over the whole key tuple.
        if (auto tupleCorrection = ComputeTupleSelectivityCorrection(leftStats, rightStats, leftJoinKeys, rightJoinKeys)) {
            return tupleCorrection;
        }

        // Note, leftHist is PK and rightHist is FK. For a composite key only the first column is used.
        auto lhs = leftJoinKeys[0].AttributeName;
        auto rhs = rightJoinKeys[0].AttributeName;

        const auto& leftData = leftStats.ColumnStatistics->Data;
        const auto& rightData = rightStats.ColumnStatistics->Data;

        auto lhsIt = leftData.find(lhs);
        auto rhsIt = rightData.find(rhs);

        if (lhsIt == leftData.end() || rhsIt == rightData.end()) {
            return Nothing();
        }

        auto leftHist = lhsIt->second.EqWidthHistogramEstimator;
        auto rightHist = rhsIt->second.EqWidthHistogramEstimator;

        if (leftHist && rightHist) {
            // Note, leftHist is PK and rightHist is FK
            auto overlapCard = leftHist->GetOverlappingCardinality(*rightHist);
            if (!overlapCard.Defined() || overlapCard.GetRef() == 0) {
                YQL_CLOG(TRACE, CoreDq) << "Skipping selectivity correction: no overlap";
            } else {
                // correction = total PK column tuples / overlapping FK column tuples
                auto selectivityCorrection = leftStats.Nrows / std::max(static_cast<double>(overlapCard.GetRef()), 1.0);
                return std::min(selectivityCorrection, 1.0);
            }
        }
    }
    return Nothing();
}

std::pair<TMaybe<double>, TMaybe<double>> GetJoinKeyUniqueVals(
    const TOptimizerStatistics& leftStats,
    const TOptimizerStatistics& rightStats,
    const TVector<TJoinColumn>& leftJoinKeys,
    const TVector<TJoinColumn>& rightJoinKeys
) {
    TMaybe<double> lhsUniqueVals;
    TMaybe<double> rhsUniqueVals;
    if (leftStats.ColumnStatistics && rightStats.ColumnStatistics && !leftJoinKeys.empty() && !rightJoinKeys.empty()) {
        auto lhs = leftJoinKeys[0].AttributeName;
        auto rhs = rightJoinKeys[0].AttributeName;

        const auto& leftData = leftStats.ColumnStatistics->Data;
        const auto& rightData = rightStats.ColumnStatistics->Data;

        auto lhsIt = leftData.find(lhs);
        auto rhsIt = rightData.find(rhs);

        if (lhsIt != leftData.end()) {
            if (const auto ndv = lhsIt->second.GetDistinctCount()) {
                lhsUniqueVals = *ndv;
            }
        }

        if (rhsIt != rightData.end()) {
            if (const auto ndv = rhsIt->second.GetDistinctCount()) {
                rhsUniqueVals = *ndv;
            }
        }
    }

    return {lhsUniqueVals, rhsUniqueVals};
}

double TKqpProviderContext::ComputeBothSidesByteSize(
    double newCardinality,
    const TOptimizerStatistics& leftStats,
    const TOptimizerStatistics& rightStats,
    ui32 commonRightJoinKeys
) const {
    double lhsRowBytes = leftStats.Nrows ? (leftStats.ByteSize / std::max(leftStats.Nrows, 1.0)) : 0.0;
    double rhsRowBytes = rightStats.Nrows ? (rightStats.ByteSize / std::max(rightStats.Nrows, 1.0)) : 0.0;

    /* columns with duplicate names are removed, at most every column of the right side */
    double rhsColBytes = rightStats.Ncols ? (rhsRowBytes / std::max<double>(rightStats.Ncols, 1.0)) : 0.0;
    double duplicateWidth = std::min<double>(commonRightJoinKeys, std::max(rightStats.Ncols, 0)) * rhsColBytes;

    double rowWidth = CONSTS_BYTESIZE_MULT * std::max(0.0, lhsRowBytes + rhsRowBytes - duplicateWidth);
    return rowWidth * newCardinality;
}

double TKqpProviderContext::ComputeOneSideByteSize(
    double newCardinality,
    const TOptimizerStatistics& stats
) const {
    double rowWidth = stats.Nrows ? CONSTS_BYTESIZE_MULT * (stats.ByteSize / std::max(stats.Nrows, 1.0)) : 0.0;
    return rowWidth * newCardinality;
}

/**
 * Compute the cost and output cardinality of a join
 *
 * Currently a very basic computation targeted at GraceJoin
 *
 * The build is on the right side, so we make the build side a bit more expensive than the probe
 */

TOptimizerStatistics TKqpProviderContext::ComputeJoinStats(
    const TOptimizerStatistics& leftStats,
    const TOptimizerStatistics& rightStats,
    const TVector<TJoinColumn>& leftJoinKeys,
    const TVector<TJoinColumn>& rightJoinKeys,
    EJoinAlgoType joinAlgo,
    EJoinKind joinKind,
    TCardinalityHints::TCardinalityHint* maybeHint) const {

    EStatisticsType outputType;
    bool leftKeyColumns = false;
    bool rightKeyColumns = false;
    double newCard{};
    double newByteSize{};
    double selectivity = 1.0;

    /* only columns used within a given query; a right column is dropped once however many keys name it */
    const ui32 commonJoinKeys = CountDistinctColumns(rightJoinKeys);
    int newNCols = std::max(0, leftStats.Ncols + rightStats.Ncols - static_cast<int>(commonJoinKeys));

    bool isAntiOrSemiJoin = (joinKind == EJoinKind::LeftSemi || joinKind == EJoinKind::RightSemi || joinKind == EJoinKind::LeftOnly || joinKind == EJoinKind::RightOnly);
    bool isCrossJoin = (joinKind == EJoinKind::Cross);
    // bool isExclusionJoin = (joinKind == EJoinKind::Exclusion);

    /* it doesn't matter for these joins (semi, anti, cross) to be pk join or not. We process them separately */
    bool isRightPKJoin = !isAntiOrSemiJoin && !isCrossJoin && IsPKJoin(rightStats, rightJoinKeys);
    bool isLeftPKJoin = !isAntiOrSemiJoin && !isCrossJoin && IsPKJoin(leftStats, leftJoinKeys);

    if (isRightPKJoin && isLeftPKJoin) {
        auto rightPKJoinCard = leftStats.Nrows * leftStats.Selectivity;
        auto leftPKJoinCard = rightStats.Nrows * rightStats.Selectivity;
        if (rightPKJoinCard > leftPKJoinCard) {
            isRightPKJoin = false;
        } else {
            isLeftPKJoin = false;
        }
    }

    if (isRightPKJoin) {
        switch (joinKind) {
            case EJoinKind::LeftJoin:
                selectivity = leftStats.Selectivity;
                newCard = leftStats.Nrows * selectivity;
                break;
            default: { // when left side is FK
                TMaybe<double> correction = ComputeSelectivityCorrection(rightStats, leftStats, rightJoinKeys, leftJoinKeys);
                if (correction.Defined()) {
                    selectivity = correction.GetRef();
                } else {
                    selectivity = leftStats.Selectivity * rightStats.Selectivity;
                }
                newCard = leftStats.Nrows * selectivity;
            }
        }

        newByteSize = ComputeBothSidesByteSize(newCard, leftStats, rightStats, commonJoinKeys);

        leftKeyColumns = true;
        if (leftStats.Type == EStatisticsType::BaseTable) {
            outputType = EStatisticsType::FilteredFactTable;
        } else {
            outputType = leftStats.Type;
        }
    } else if (isLeftPKJoin) {
        switch (joinKind) {
            case EJoinKind::RightJoin:
                selectivity = rightStats.Selectivity;
                newCard = rightStats.Nrows * selectivity;
                break;
            default: { // when right side is FK
                TMaybe<double> correction = ComputeSelectivityCorrection(leftStats, rightStats, leftJoinKeys, rightJoinKeys);
                if (correction.Defined()) {
                    selectivity = correction.GetRef();
                } else {
                    selectivity = leftStats.Selectivity * rightStats.Selectivity;
                }
                newCard = rightStats.Nrows * selectivity;
            }
        }

        newByteSize = ComputeBothSidesByteSize(newCard, leftStats, rightStats, commonJoinKeys);

        rightKeyColumns = true;
        if (rightStats.Type == EStatisticsType::BaseTable) {
            outputType = EStatisticsType::FilteredFactTable;
        } else {
            outputType = rightStats.Type;
        }
    } else if (isCrossJoin) {
        selectivity = std::min(1.0, leftStats.Selectivity * rightStats.Selectivity);
        const bool lhsConst = leftStats.Type == EStatisticsType::Constant;
        const bool rhsConst = rightStats.Type == EStatisticsType::Constant;
        if (lhsConst != rhsConst) {
            const auto& largeSide = lhsConst ? rightStats : leftStats;
            newCard = largeSide.Nrows * selectivity;
        } else {
            newCard = leftStats.Nrows * rightStats.Nrows * selectivity;
        }

        newByteSize = ComputeBothSidesByteSize(newCard, leftStats, rightStats, commonJoinKeys);
        outputType = EStatisticsType::ManyManyJoin;
    } else if (isAntiOrSemiJoin) {
        if (joinKind == EJoinKind::LeftSemi || joinKind == EJoinKind::LeftOnly) {
            selectivity = leftStats.Selectivity;
            newCard = leftStats.Nrows * selectivity;

            leftKeyColumns = true;
            newNCols = leftStats.Ncols;
            newByteSize = ComputeOneSideByteSize(newCard, leftStats);
        } else {
            selectivity = rightStats.Selectivity;
            newCard = rightStats.Nrows * selectivity;

            rightKeyColumns = true;
            newNCols = rightStats.Ncols;
            newByteSize = ComputeOneSideByteSize(newCard, rightStats);
        }

        outputType = EStatisticsType::FilteredFactTable;
    } else {
        auto [lhsUniqueVals, rhsUniqueVals] = GetJoinKeyUniqueVals(leftStats, rightStats, leftJoinKeys, rightJoinKeys);

        double effectiveLeft = leftStats.Nrows * leftStats.Selectivity;
        double effectiveRight = rightStats.Nrows * rightStats.Selectivity;

        if (lhsUniqueVals.Defined() && rhsUniqueVals.Defined()) {
            newCard = effectiveLeft * effectiveRight / std::max(std::max(lhsUniqueVals.GetRef(), rhsUniqueVals.GetRef()), 1.0);
        } else if (lhsUniqueVals.Defined()) {
            newCard = effectiveRight * (effectiveLeft / std::max(lhsUniqueVals.GetRef(), 1.0));
        } else if (rhsUniqueVals.Defined()) {
            newCard = effectiveLeft * (effectiveRight / std::max(rhsUniqueVals.GetRef(), 1.0));
        } else if (leftStats.Type == EStatisticsType::Constant || rightStats.Type == EStatisticsType::Constant) {
            const bool lhsConst = leftStats.Type == EStatisticsType::Constant;
            newCard = 0.2 * (lhsConst ? effectiveRight : effectiveLeft);
        } else {
            /* for example, join predicate between a column and a scalar aggregate */
            newCard = 0.2 * effectiveLeft * effectiveRight;
        }

        selectivity = std::min(1.0, newCard / std::max((leftStats.Nrows * rightStats.Nrows), 1.0));

        newByteSize = ComputeBothSidesByteSize(newCard, leftStats, rightStats, commonJoinKeys);
        outputType = EStatisticsType::ManyManyJoin;
    }

    newCard = std::min(newCard, leftStats.Nrows * rightStats.Nrows);

    if (maybeHint) {
        newCard = maybeHint->ApplyHint(newCard);
    }

    double cost = ComputeTotalJoinCost(leftStats, rightStats, newCard, newByteSize, joinAlgo);

    if (isCrossJoin) {
        /* in case of cross join we broadcast the right part to the left */
        double crossJoin = rightStats.Nrows * WeightedRowSize(rightStats.Nrows, rightStats.ByteSize, CONSTS_RIGHT_SIDE_BYTESIZE_FACTOR);
        cost += CONSTS_CROSSJOIN_MULT * std::pow(crossJoin, CONSTS_CROSSJOIN_POW);
    }

    auto result = TOptimizerStatistics(outputType, newCard, newNCols, newByteSize, cost,
                                       leftKeyColumns ? leftStats.KeyColumns : (rightKeyColumns ? rightStats.KeyColumns : TIntrusivePtr<TOptimizerStatistics::TKeyColumns>()));

    result.JoinDepth = std::max(leftStats.JoinDepth, rightStats.JoinDepth) + 1;

    /*
        - avoid selectivity underflow and stop over-propagation,
        - prevent exponential collapse,
        - avoid keeping early joins from dominating plan choice
    */
    const ui32 MAX_DEPTH = CONSTS_MAX_DEPTH;
    if (result.JoinDepth > MAX_DEPTH) {
        result.Selectivity = 1.0;
    } else {
        result.Selectivity = std::min(1.0, CONSTS_SEL_MULT * std::pow(selectivity, CONSTS_SEL_POW));
        result.Selectivity = std::max(result.Selectivity, 1e-4);
    }

    return result;
}


}
