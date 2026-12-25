#include <ydb/core/kqp/opt/cbo/cbo_optimizer_new.h>

#include <library/cpp/iterator/zip.h>

#include <array>
#include <utility>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/string/join.h>
#include <util/string/printf.h>

const TString& ToString(NKikimr::NKqp::EJoinKind);
const TString& ToString(NKikimr::NKqp::EJoinAlgoType);

namespace NKikimr::NKqp {

using namespace NYql;

namespace {

THashMap<TString, EJoinKind> JoinKindMap = {
    {"Inner", EJoinKind::InnerJoin},
    {"Left", EJoinKind::LeftJoin},
    {"Right", EJoinKind::RightJoin},
    {"Full", EJoinKind::OuterJoin},
    {"LeftOnly", EJoinKind::LeftOnly},
    {"RightOnly", EJoinKind::RightOnly},
    {"Exclusion", EJoinKind::Exclusion},
    {"LeftSemi", EJoinKind::LeftSemi},
    {"RightSemi", EJoinKind::RightSemi},
    {"Cross", EJoinKind::Cross}};

THashMap<TString, TCardinalityHints::ECardOperation> HintOpMap = {
    {"+", TCardinalityHints::ECardOperation::Add},
    {"-", TCardinalityHints::ECardOperation::Subtract},
    {"*", TCardinalityHints::ECardOperation::Multiply},
    {"/", TCardinalityHints::ECardOperation::Divide},
    {"#", TCardinalityHints::ECardOperation::Replace}};

} // namespace

EJoinKind ConvertToJoinKind(const TString& joinString) {
    auto maybeKind = JoinKindMap.find(joinString);
    Y_ENSURE(maybeKind != JoinKindMap.end());

    return maybeKind->second;
}

TString ConvertToJoinString(const EJoinKind kind) {
    for (auto [k, v] : JoinKindMap) {
        if (v == kind) {
            return k;
        }
    }

    Y_ENSURE(false, "Unknown join kind");
}

TVector<TString> TRelOptimizerNode::Labels() {
    TVector<TString> res;
    res.emplace_back(Label);
    return res;
}

void TRelOptimizerNode::Print(std::stringstream& stream, int ntabs) {
    for (int i = 0; i < ntabs; i++) {
        stream << "    ";
    }
    stream << "Rel: " << Label << "\n";

    for (int i = 0; i < ntabs; i++) {
        stream << "    ";
    }
    stream << Stats << "\n";
}

TJoinOptimizerNode::TJoinOptimizerNode(
    const std::shared_ptr<IBaseOptimizerNode>& left,
    const std::shared_ptr<IBaseOptimizerNode>& right,
    TVector<TJoinColumn> leftKeys,
    TVector<TJoinColumn> rightKeys,
    const EJoinKind joinType,
    const EJoinAlgoType joinAlgo,
    bool leftAny,
    bool rightAny,
    bool nonReorderable)
    : IBaseOptimizerNode(JoinNodeType)
    , LeftArg(left)
    , RightArg(right)
    , LeftJoinKeys(std::move(leftKeys))
    , RightJoinKeys(std::move(rightKeys))
    , JoinType(joinType)
    , JoinAlgo(joinAlgo)
    , LeftAny(leftAny)
    , RightAny(rightAny)
    , IsReorderable(!nonReorderable)
{
}

TVector<TString> TJoinOptimizerNode::Labels() {
    auto res = LeftArg->Labels();
    auto rightLabels = RightArg->Labels();
    res.insert(res.begin(), rightLabels.begin(), rightLabels.end());
    return res;
}

void TJoinOptimizerNode::Print(std::stringstream& stream, int ntabs) {
    for (int i = 0; i < ntabs; i++) {
        stream << "    ";
    }

    stream << "Join: (" << ToString(JoinType) << "," << ToString(JoinAlgo);
    if (LeftAny) {
        stream << ",LeftAny";
    }
    if (RightAny) {
        stream << ",RightAny";
    }
    stream << ") ";

    for (size_t i = 0; i < LeftJoinKeys.size(); i++) {
        stream << LeftJoinKeys[i].RelName << "." << LeftJoinKeys[i].AttributeName
               << "=" << RightJoinKeys[i].RelName << "."
               << RightJoinKeys[i].AttributeName << ",";
    }
    for (const auto& predicate : JoinFilters) {
        stream << " ON #" << predicate.Id;
    }
    for (const auto& predicate : PostJoinFilters) {
        stream << " Filter #" << predicate.Id;
    }
    for (const auto& [left, right] : PostJoinConditions) {
        stream << " Filter: " << left.RelName << "." << left.AttributeName
               << (IsEqualNullsKey(left, right) ? " IS NOT DISTINCT FROM " : "=")
               << right.RelName << "." << right.AttributeName;
    }
    stream << "\n";

    for (int i = 0; i < ntabs; i++) {
        stream << "    ";
    }
    stream << Stats << "\n";

    LeftArg->Print(stream, ntabs + 1);
    RightArg->Print(stream, ntabs + 1);
}

bool TBaseProviderContext::IsPKJoin(const TOptimizerStatistics& stats, const TJoinKeyList& joinKeys) {
    const auto& key = stats.KeyColumns;
    if (!key || key->Data.empty()) {
        return false;
    }

    for (size_t i = 0; i < key->Data.size(); ++i) {
        if (!AnyOf(joinKeys, [&](const TJoinColumn& column) { return key->Matches(i, column); })) {
            return false;
        }
    }
    return true;
}

// If PS(part, supp) joins S on PS.supp = S.id, a later join on
// (PS.part, S.id) still covers the key of PS. The physical plan may use
// either comparison after removing redundant equalities.
TIntrusivePtr<TOptimizerStatistics::TKeyColumns> TBaseProviderContext::PreserveKey(
    const TOptimizerStatistics& input, const TJoinKeyList& own, const TJoinKeyList& other, EJoinKind kind) {
    const auto& key = input.KeyColumns;
    if (!key || key->Data.empty() || kind != InnerJoin) {
        return key;
    }
    // A single-column id = id join already has the only name it needs.
    if (key->Data.size() == 1 && other.size() == 1 && key->Matches(0, other[0])) {
        return key;
    }

    auto result = key;
    for (const auto& [from, to] : Zip(own, other)) {
        if (IsEqualNullsKey(from, to)) {
            continue;
        }
        for (size_t i = 0; i < key->Data.size(); ++i) {
            if (!key->Matches(i, from) || AnyOf(result->Equivalents, [&](const auto& eq) { return eq.Matches(i, to); })) {
                continue;
            }
            if (result == key) {
                result = MakeIntrusive<TOptimizerStatistics::TKeyColumns>(*key);
            }
            const bool otherRelation = !to.RelName.empty() && to.RelName != from.RelName;
            result->Equivalents.push_back({i, to.RelName, to.AttributeName, otherRelation});
        }
    }
    return result;
}

bool TBaseProviderContext::IsJoinApplicable(const std::shared_ptr<IBaseOptimizerNode>& left,
                                            const std::shared_ptr<IBaseOptimizerNode>& right,
                                            const TJoinKeyList& leftJoinKeys,
                                            const TJoinKeyList& rightJoinKeys,
                                            EJoinAlgoType joinAlgo,
                                            EJoinKind joinKind) {
    Y_UNUSED(left);
    Y_UNUSED(right);
    Y_UNUSED(leftJoinKeys);
    Y_UNUSED(rightJoinKeys);
    Y_UNUSED(joinKind);

    return joinAlgo == EJoinAlgoType::MapJoin;
}

double TBaseProviderContext::ComputeJoinCost(const TOptimizerStatistics& leftStats, const TOptimizerStatistics& rightStats, const double outputRows, const double outputByteSize, EJoinAlgoType joinAlgo) const {
    Y_UNUSED(outputByteSize);
    Y_UNUSED(joinAlgo);
    return leftStats.Nrows + 2.0 * rightStats.Nrows + outputRows;
}

TOptimizerStatistics TBaseProviderContext::ComputeJoinStatsV1(
    const TOptimizerStatistics& leftStats,
    const TOptimizerStatistics& rightStats,
    const TJoinKeyList& leftJoinKeys,
    const TJoinKeyList& rightJoinKeys,
    EJoinAlgoType joinAlgo,
    EJoinKind joinKind,
    TCardinalityHints::TCardinalityHint* maybeHint,
    bool shuffleLeftSide,
    bool shuffleRightSide) const {
    auto stats = ComputeJoinStats(leftStats, rightStats, leftJoinKeys, rightJoinKeys, joinAlgo, joinKind, maybeHint);
    if (shuffleLeftSide) {
        stats.Cost += leftStats.Nrows;
    }
    if (shuffleRightSide) {
        stats.Cost += rightStats.Nrows;
    }

    return stats;
}

TOptimizerStatistics TBaseProviderContext::ComputeJoinStatsV2(
    const TOptimizerStatistics& leftStats,
    const TOptimizerStatistics& rightStats,
    const TJoinKeyList& leftJoinKeys,
    const TJoinKeyList& rightJoinKeys,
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

/**
 * Compute the cost and output cardinality of a join
 *
 * Currently a very basic computation targeted at GraceJoin
 *
 * The build is on the right side, so we make the build side a bit more expensive than the probe
 */

TOptimizerStatistics TBaseProviderContext::ComputeJoinStats(
    const TOptimizerStatistics& leftStats,
    const TOptimizerStatistics& rightStats,
    const TJoinKeyList& leftJoinKeys,
    const TJoinKeyList& rightJoinKeys,
    EJoinAlgoType joinAlgo,
    EJoinKind joinKind,
    TCardinalityHints::TCardinalityHint* maybeHint) const {
    double newCard{};
    EStatisticsType outputType;
    TIntrusivePtr<TOptimizerStatistics::TKeyColumns> keyColumns;
    double selectivity = 1.0;

    bool isAntiOrSemiJoin = (joinKind == EJoinKind::LeftSemi || joinKind == EJoinKind::LeftOnly);
    bool isCrossJoin = (joinKind == EJoinKind::Cross);

    /* it doesn't matter for these joins (semi, anti, cross) to be pk join or not. We process them separately */
    bool isRightPKJoin = !isAntiOrSemiJoin && !isCrossJoin && IsPKJoin(rightStats, rightJoinKeys);
    bool isLeftPKJoin = !isAntiOrSemiJoin && !isCrossJoin && IsPKJoin(leftStats, leftJoinKeys);

    if (isRightPKJoin && isLeftPKJoin) {
        auto rightPKJoinCard = leftStats.Nrows * rightStats.Selectivity;
        auto leftPKJoinCard = rightStats.Nrows * leftStats.Selectivity;
        if (rightPKJoinCard > leftPKJoinCard) {
            isRightPKJoin = false;
        }
    }

    if (isRightPKJoin) {
        switch (joinKind) {
            case EJoinKind::LeftJoin:
                newCard = leftStats.Nrows;
                break;
            default: {
                newCard = leftStats.Nrows * rightStats.Selectivity;
            }
        }

        selectivity = leftStats.Selectivity * rightStats.Selectivity;
        keyColumns = PreserveKey(leftStats, leftJoinKeys, rightJoinKeys, joinKind);
        if (leftStats.Type == EStatisticsType::BaseTable) {
            outputType = EStatisticsType::FilteredFactTable;
        } else {
            outputType = leftStats.Type;
        }
    } else if (isLeftPKJoin) {
        switch (joinKind) {
            case EJoinKind::RightJoin:
                newCard = rightStats.Nrows;
                break;
            default: {
                newCard = leftStats.Selectivity * rightStats.Nrows;
            }
        }

        selectivity = leftStats.Selectivity * rightStats.Selectivity;
        keyColumns = PreserveKey(rightStats, rightJoinKeys, leftJoinKeys, joinKind);
        if (rightStats.Type == EStatisticsType::BaseTable) {
            outputType = EStatisticsType::FilteredFactTable;
        } else {
            outputType = rightStats.Type;
        }
    } else if (isCrossJoin) {
        newCard = leftStats.Nrows * rightStats.Nrows;
        outputType = EStatisticsType::ManyManyJoin;
    } else if (isAntiOrSemiJoin) {
        newCard = leftStats.Nrows;
        outputType = EStatisticsType::FilteredFactTable;
    } else {
        std::optional<double> lhsUniqueVals;
        std::optional<double> rhsUniqueVals;
        if (leftStats.ColumnStatistics && rightStats.ColumnStatistics && !leftJoinKeys.empty() && !rightJoinKeys.empty()) {
            const auto& leftData = leftStats.ColumnStatistics->Data;
            const auto& rightData = rightStats.ColumnStatistics->Data;
            if (const auto it = leftData.find(leftJoinKeys[0].AttributeName); it != leftData.end()) {
                lhsUniqueVals = it->second.GetDistinctCount();
            }
            if (const auto it = rightData.find(rightJoinKeys[0].AttributeName); it != rightData.end()) {
                rhsUniqueVals = it->second.GetDistinctCount();
            }
        }

        if (lhsUniqueVals.has_value() && rhsUniqueVals.has_value()) {
            newCard = leftStats.Nrows * rightStats.Nrows / std::max(std::max(*lhsUniqueVals, *rhsUniqueVals), 1.0);
        } else {
            newCard = 0.2 * leftStats.Nrows * rightStats.Nrows;
        }

        outputType = EStatisticsType::ManyManyJoin;
    }

    if (maybeHint) {
        newCard = maybeHint->ApplyHint(newCard);
    }

    int newNCols = leftStats.Ncols + rightStats.Ncols;
    double lhsBytes = leftStats.Nrows ? (leftStats.ByteSize / leftStats.Nrows) * newCard : 0;
    double rhsBytes = rightStats.Nrows ? (rightStats.ByteSize / rightStats.Nrows) * newCard : 0;
    double newByteSize = lhsBytes + rhsBytes;

    double cost = ComputeJoinCost(leftStats, rightStats, newCard, newByteSize, joinAlgo) + leftStats.Cost + rightStats.Cost;

    if (isCrossJoin /* in case of cross join we broadcast the right part to the left */) {
        cost += rightStats.Nrows;
    }

    auto result = TOptimizerStatistics(outputType, newCard, newNCols, newByteSize, cost, std::move(keyColumns));
    result.Selectivity = selectivity;
    return result;
}

const TBaseProviderContext& TBaseProviderContext::Instance() {
    static TBaseProviderContext StaticContext;
    return StaticContext;
}

TVector<TString> TOptimizerHints::GetUnappliedString() {
    TVector<TString> res;

    for (const auto& hint : JoinAlgoHints->Hints) {
        if (!hint.Applied) {
            res.push_back(hint.StringRepr);
        }
    }

    for (const auto& hint : JoinOrderHints->Hints) {
        if (!hint.Applied) {
            res.push_back(hint.StringRepr);
        }
    }

    for (const auto& hint : CardinalityHints->Hints) {
        if (!hint.Applied) {
            res.push_back(hint.StringRepr);
        }
    }

    for (const auto& hint : BytesHints->Hints) {
        if (!hint.Applied) {
            res.push_back(hint.StringRepr);
        }
    }

    return res;
}

} // namespace NKikimr::NKqp
