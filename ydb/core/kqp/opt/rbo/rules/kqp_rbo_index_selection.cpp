#include "kqp_rbo_index_selection.h"

#include <ydb/core/kqp/opt/cbo/solver/kqp_opt_predicate_selectivity.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_statistics.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_utils.h>

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/utils/log/log.h>

#include <numeric>

namespace NKikimr::NKqp {

using namespace NYql;
using namespace NYql::NNodes;

namespace {

// Lexicographic on (score, main table, covering, sort match, name), so a strict weak order as std::stable_sort needs
bool IsBetterCandidate(const TReadCandidate& candidate, const TReadCandidate& other) {
    if (other.Score < candidate.Score) {
        return true;
    }
    if (candidate.Score < other.Score) {
        return false;
    }
    // Index never wins a tie against the main table
    if (candidate.IndexName.empty() != other.IndexName.empty()) {
        return candidate.IndexName.empty();
    }
    // Covering index beats non-covering one
    if (candidate.Covering != other.Covering) {
        return candidate.Covering;
    }
    if (candidate.Score.SortMatches != other.Score.SortMatches) {
        return candidate.Score.SortMatches;
    }
    // Lexicographically smallest index name wins
    return candidate.IndexName < other.IndexName;
}

// The members a predicate reads. A leaf which keeps no expression reads columns it does not tell, so it is opaque.
void CollectMembers(const TTreeNode& node, THashSet<TString>& members, bool& opaque) {
    for (const auto& child : node.Children) {
        CollectMembers(*child, members, opaque);
    }
    for (const auto& leaf : node.MergedLeaves) {
        CollectMembers(*leaf, members, opaque);
    }
    if (node.Operator != ELogicalOperator::Leaf || node.Kind == EPredicateKind::MergedRanges) {
        return;
    }

    if (!node.Left && !node.Right) {
        opaque = node.Kind != EPredicateKind::BoolLiteral;
        return;
    }
    for (const auto* expr : {node.Left.Get(), node.Right.Get()}) {
        if (!expr) {
            continue;
        }
        VisitExpr(expr->Ptr(), [&](const TExprNode::TPtr& exprNode) {
            if (auto member = TMaybeNode<TCoMember>(exprNode)) {
                members.insert(TString(member.Cast().Name().Value()));
            }
            return true;
        });
    }
}

// The selectivity of the conjuncts which run on a non-covering index before the lookup: as in the split of the residual,
// those which read columns and only columns of the index.
double ComputeIndexSelectivity(const std::shared_ptr<TTreeNode>& predicate, const THashSet<TString>& indexColumns,
                               TPredicateSelectivityComputer& computer) {
    const auto conjuncts = predicate->Operator == ELogicalOperator::And ? predicate->Children : TVector<std::shared_ptr<TTreeNode>>{predicate};

    auto onIndex = std::make_shared<TTreeNode>();
    onIndex->Operator = ELogicalOperator::And;
    for (const auto& conjunct : conjuncts) {
        THashSet<TString> members;
        bool opaque = false;
        CollectMembers(*conjunct, members, opaque);
        if (!opaque && !members.empty()
            && std::all_of(members.begin(), members.end(), [&](const TString& member) { return indexColumns.contains(member); })) {
            onIndex->Children.push_back(conjunct);
        }
    }

    if (onIndex->Children.empty()) {
        return 1.0;
    }
    return computer.ComputeSelectivity(onIndex->Children.size() == 1 ? onIndex->Children.front() : onIndex);
}

} // anonymous namespace

TIndexScore ScoreKeyOrder(const TKeyRangeMatch& result, size_t keyLen, const TVector<TString>& sortColumns,
                          const TVector<TString>& keyColumns, bool covering) {
    TIndexScore score;
    score.PointCoversKey = keyLen != 0 && result.PointPrefixLen == keyLen;
    score.PointPrefixLen = score.PointCoversKey ? 0 : result.PointPrefixLen;
    score.UsedCoversKey = keyLen != 0 && result.UsedPrefixLen == keyLen;
    score.UsedPrefixLen = score.UsedCoversKey ? 0 : result.UsedPrefixLen;

    if (covering && !sortColumns.empty()) {
        const size_t pointPrefixLen =
            (result.ExpectedMaxRanges && *result.ExpectedMaxRanges == 1) ? std::min(result.PointPrefixLen, keyColumns.size()) : 0;
        score.SortMatches = SortMatchesKeyOrder(sortColumns, keyColumns, pointPrefixLen);
        score.SortMatchesAndNoResidual = score.SortMatches && !result.HasResidual;
    }

    return score;
}

void SetTableSize(TReadCandidate& candidate, const TKikimrTableMetadata& mainMeta) {
    const auto& meta = candidate.IndexMeta ? *candidate.IndexMeta : mainMeta;
    candidate.TableRows = meta.RecordsCount;
    candidate.TableBytes = meta.DataSize;

    // An index of unknown size holds a row per main table row and its share of the columns
    if (candidate.IndexMeta && candidate.TableRows <= 0) {
        candidate.TableRows = mainMeta.RecordsCount;
        const double columnShare = mainMeta.Columns.empty() ? 1.0
            : static_cast<double>(meta.Columns.size()) / static_cast<double>(mainMeta.Columns.size());
        candidate.TableBytes = mainMeta.DataSize * std::min(columnShare, 1.0);
    }
}

double EstimateAccessPathCost(const TReadCandidate& candidate, double mainRows) {
    const double rowsRead = candidate.TableRows * candidate.SelRange;
    const double rowBytes = candidate.TableRows > 0 ? candidate.TableBytes / candidate.TableRows : 0.0;
    const double probes = candidate.Match.ExpectedMaxRanges ? static_cast<double>(*candidate.Match.ExpectedMaxRanges) : 1.0;

    // A non-covering index looks up every row its own conjuncts pass, the others filter the fetched rows
    const double mainLookups = candidate.Covering ? 0.0 : mainRows * candidate.SelIndex;
    const double residualRows = candidate.Match.HasResidual ? rowsRead : 0.0;

    const double traceCost = 5000.0 * probes + 1.0 * rowsRead * rowBytes + 10000.0 * mainLookups + 5.0 * residualRows;
    return traceCost;
}

namespace {

std::shared_ptr<TOptimizerStatistics> BuildAccessPathStatistics(TOpRead& read, double mainRows, TRBOContext& rboCtx, TPlanProps& props) {
    if (mainRows <= 0) {
        return nullptr;
    }

    // The rule does not require plan metadata. A plan-wide pass has usually computed it, and computing it again would map the
    // read's columns in the lineage a second time, so the read's own is computed only when none of them is mapped yet.
    if (!read.Props.Metadata) {
        const auto& columns = read.GetColumns();
        if (std::any_of(columns.begin(), columns.end(), [&](TInfoUnitId id) { return props.ColumnLineage.Find(id) != nullptr; })) {
            return nullptr;
        }
        read.ComputeMetadata(rboCtx, props);
        if (!read.Props.Metadata) {
            return nullptr;
        }
    }

    auto stats = std::make_shared<TOptimizerStatistics>(BuildOptimizerStatistics(read, props.ColumnLineage, false, rboCtx.TypeCtx));
    stats->Nrows = mainRows;
    return stats;
}

} // anonymous namespace

bool EstimateCandidateCosts(TVector<TReadCandidate>& candidates, TOpRead& read, const std::shared_ptr<TTreeNode>& predicate,
                            double mainRows, TRBOContext& rboCtx, TPlanProps& props) {
    if (!predicate) {
        return false;
    }

    const auto stats = BuildAccessPathStatistics(read, mainRows, rboCtx, props);
    if (!stats) {
        return false;
    }

    TPredicateSelectivityComputer computer(stats);
    const double selTotal = computer.ComputeSelectivity(predicate);

    for (auto& candidate : candidates) {
        const auto& consumed = candidate.Match.Consumed;
        candidate.SelTotal = selTotal;
        candidate.SelRange = consumed ? computer.ComputeSelectivity(consumed) : 1.0;
        candidate.SelIndex = selTotal;
        if (!candidate.Covering && candidate.IndexMeta) {
            // The predicate names the columns of the read by their IDs
            THashSet<TString> indexColumns;
            for (const auto id : read.GetColumns()) {
                if (candidate.IndexMeta->Columns.contains(props.InfoUnitRegistry.Get(id).GetColumnName())) {
                    indexColumns.insert(TString(rboCtx.ExprCtx.GetIndexAsString(id)));
                }
            }
            candidate.SelIndex = ComputeIndexSelectivity(predicate, indexColumns, computer);
        }
        candidate.Cost = EstimateAccessPathCost(candidate, mainRows);
    }

    return true;
}

TVector<TMaybe<double>> EstimatePredicateSelectivities(const TVector<std::shared_ptr<TTreeNode>>& predicates, TOpRead& read,
                                                       double mainRows, TRBOContext& rboCtx, TPlanProps& props) {
    TVector<TMaybe<double>> result(predicates.size());

    if (std::none_of(predicates.begin(), predicates.end(), [](const auto& predicate) { return !!predicate; })) {
        return result;
    }

    const auto stats = BuildAccessPathStatistics(read, mainRows, rboCtx, props);
    if (!stats) {
        return result;
    }

    TPredicateSelectivityComputer computer(stats);
    for (size_t i = 0; i < predicates.size(); ++i) {
        if (predicates[i]) {
            result[i] = std::min(1.0, computer.ComputeSelectivity(predicates[i]));
        }
    }

    return result;
}

void LogCandidates(const TVector<TReadCandidate>& candidates, const TVector<size_t>& order, bool costBased) {
    for (size_t rank = 0; rank < order.size(); ++rank) {
        const auto& candidate = candidates[order[rank]];
        const auto& match = candidate.Match;
        const auto& score = candidate.Score;
        TStringBuilder line;
        line << "\n[NEW RBO] Access path #" << rank << " " << (candidate.IndexName.empty() ? "main" : candidate.IndexName)
             << ": score (Sort+NoRes " << score.SortMatchesAndNoResidual << ", PCover " << score.PointCoversKey << ", PPrefix " << score.PointPrefixLen
             << ", UCover " << score.UsedCoversKey << ", UPrefix " << score.UsedPrefixLen << ", SortMatches " << score.SortMatches << ")"
             << ", covering " << candidate.Covering << ", points " << match.PointPrefixLen << ", used " << match.UsedPrefixLen
             << ", ranges " << (match.ExpectedMaxRanges ? ToString(*match.ExpectedMaxRanges) : "?") << ", residual " << match.HasResidual
             << ", key ranges " << RangesToString(match);
        if (costBased) {
            line << ", rows " << candidate.TableRows << ", bytes " << candidate.TableBytes
                 << ", sel range " << candidate.SelRange << ", sel total " << candidate.SelTotal << ", sel index " << candidate.SelIndex << ", cost " << candidate.Cost;
        }
        YQL_CLOG(TRACE, ProviderKqp) << line;
    }
}

TVector<size_t> OrderCandidates(const TVector<TReadCandidate>& candidates, bool costBased) {
    TVector<size_t> order(candidates.size());
    std::iota(order.begin(), order.end(), 0);

    // Stable, so the main table, the first candidate, stays ahead on ties
    std::stable_sort(order.begin(), order.end(), [&](size_t lhs, size_t rhs) {
        if (!costBased) {
            return IsBetterCandidate(candidates[lhs], candidates[rhs]);
        }

        // A read in the order of a consuming TopSort, with no filter between them,
        // takes the TopSort and stops early, so it goes first
        const auto& left = candidates[lhs];
        const auto& right = candidates[rhs];
        if (left.Score.SortMatchesAndNoResidual != right.Score.SortMatchesAndNoResidual) {
            return left.Score.SortMatchesAndNoResidual;
        }
        return left.Cost < right.Cost;
    });

    return order;
}

} // namespace NKikimr::NKqp
